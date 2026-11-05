package sources

// Page-level pruning: the row ranges of a row group that can hold a matching
// row, from the Parquet page index, and the seek that reads only those.
//
// A row group's column statistics rule the whole group in or out. The page
// index (a column index with every page's min, max and null count, and an
// offset index with every page's byte range and first row) does the same per
// page, so a selective filter on a clustered column reads a few pages of the
// groups it cannot rule out instead of all of them.
//
// What arrow-go's SeekToRow does (v18.8.0, file/column_reader.go): with the
// page index available it binary-searches the offset index for the page that
// holds the row, repositions the page reader's byte stream at that page's
// offset (a Seek on the section reader, no page between is read or
// decompressed) and then decodes and discards the rows of that one page that
// precede the target. Without an offset index it walks the pages from the
// start of the chunk. So it is a real seek, but only if the byte stream is a
// section reader: by default arrow-go reads each whole column chunk into
// memory when the column is opened (ReaderProperties.GetStream), and the seek
// then moves inside that buffer, saving the decode and decompression but not
// the bytes. A unit that skips pages therefore reads through a second
// file.Reader opened with BufferedStreamEnabled (openFile.buffered), whose
// column streams are section readers over the file: a seek is then a pread
// at the page's offset, and the skipped pages are never read at all.

import (
	"sort"
	"strings"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"

	"github.com/xogtatech/snook-etl/internal/predicate"
)

// pagesSkipped counts the column pages (one per column, per page) that
// page-level pruning let the scan skip, for the tests that prove it happens
// and for the benchmark, beside rowGroupsSkipped.
var pagesSkipped atomic.Int64

// pageBufferBytes is the read-ahead of the buffered reader a pruned unit uses:
// about the compressed size of a few pages, so a run of adjacent surviving
// pages is one pread and a gap costs at most this much over-read.
const pageBufferBytes = 64 << 10

// rowRange is the rows [start, start+n) of a row group.
type rowRange struct{ start, n int64 }

func (r rowRange) end() int64 { return r.start + r.n }

// normalizeRanges sorts and merges overlapping or adjacent ranges.
func normalizeRanges(rs []rowRange) []rowRange {
	if len(rs) < 2 {
		return rs
	}
	sort.Slice(rs, func(i, j int) bool { return rs[i].start < rs[j].start })
	out := rs[:1]
	for _, r := range rs[1:] {
		last := &out[len(out)-1]
		if r.start <= last.end() {
			if r.end() > last.end() {
				last.n = r.end() - last.start
			}
			continue
		}
		out = append(out, r)
	}
	return out
}

func unionRanges(a, b []rowRange) []rowRange {
	all := make([]rowRange, 0, len(a)+len(b))
	all = append(append(all, a...), b...)
	return normalizeRanges(all)
}

// intersectRanges of two normalized lists.
func intersectRanges(a, b []rowRange) []rowRange {
	var out []rowRange
	for i, j := 0, 0; i < len(a) && j < len(b); {
		lo, hi := max(a[i].start, b[j].start), min(a[i].end(), b[j].end())
		if lo < hi {
			out = append(out, rowRange{lo, hi - lo})
		}
		if a[i].end() < b[j].end() {
			i++
		} else {
			j++
		}
	}
	return out
}

func rangeRows(rs []rowRange) int64 {
	var n int64
	for _, r := range rs {
		n += r.n
	}
	return n
}

// segmentRanges cuts ranges into batches of at most batch rows, none crossing
// a range, so that every column of a row group (direct, late, record reader)
// sees the same batch boundaries.
func segmentRanges(rs []rowRange, batch int) []rowRange {
	var out []rowRange
	for _, r := range rs {
		for at := r.start; at < r.end(); at += int64(batch) {
			out = append(out, rowRange{at, min(int64(batch), r.end()-at)})
		}
	}
	return out
}

// pageCols is what planning knows of one row group's pages.
type pageCols struct {
	s    *fastScan
	cols fileColumns
	pir  *metadata.RowGroupPageIndexReader
	rows int64
	// per leaf: the first row of each page, and the typed column index
	first map[int][]int64
	idx   map[int]metadata.ColumnIndex
}

// load fetches a leaf's offset and column index, once. ok is false when
// either is missing or malformed.
func (p *pageCols) load(leaf int) (first []int64, idx metadata.ColumnIndex, ok bool) {
	if f, done := p.first[leaf]; done {
		return f, p.idx[leaf], f != nil
	}
	p.first[leaf] = nil
	defer func() { _ = recover() }() // a malformed index panics in arrow-go: treat as absent
	oi, err := p.pir.GetOffsetIndex(leaf)
	if err != nil || oi == nil {
		return nil, nil, false
	}
	locs := oi.GetPageLocations()
	if len(locs) == 0 {
		return nil, nil, false
	}
	f := make([]int64, len(locs))
	for i, l := range locs {
		f[i] = l.FirstRowIndex
	}
	if f[0] != 0 || !sort.SliceIsSorted(f, func(i, j int) bool { return f[i] < f[j] }) || f[len(f)-1] >= p.rows {
		return nil, nil, false
	}
	p.first[leaf] = f
	ci, err := p.pir.GetColumnIndex(leaf)
	if err == nil && ci != nil && len(ci.GetNullPages()) == len(f) {
		p.idx[leaf] = ci
	}
	return f, p.idx[leaf], true
}

// pageRange is the rows of page i of a leaf.
func (p *pageCols) pageRange(first []int64, i int) rowRange {
	end := p.rows
	if i+1 < len(first) {
		end = first[i+1]
	}
	return rowRange{first[i], end - first[i]}
}

// pageSet is the ranges of the pages of a leaf for which keep(i) is true.
func (p *pageCols) pageSet(first []int64, keep func(i int) bool) []rowRange {
	var out []rowRange
	for i := range first {
		if !keep(i) {
			continue
		}
		r := p.pageRange(first, i)
		if k := len(out) - 1; k >= 0 && out[k].end() == r.start {
			out[k].n += r.n
		} else {
			out = append(out, r)
		}
	}
	return out
}

func (p *pageCols) whole() []rowRange { return []rowRange{{0, p.rows}} }

// intBounds returns the page bounds of an int column index as int64.
func intBounds(idx metadata.ColumnIndex) (lo, hi func(i int) int64, ok bool) {
	switch t := idx.(type) {
	case *metadata.TypedColumnIndex[int64]:
		mn, mx := t.MinValues(), t.MaxValues()
		return func(i int) int64 { return mn[i] }, func(i int) int64 { return mx[i] }, true
	case *metadata.TypedColumnIndex[int32]:
		mn, mx := t.MinValues(), t.MaxValues()
		return func(i int) int64 { return int64(mn[i]) }, func(i int) int64 { return int64(mx[i]) }, true
	}
	return nil, nil, false
}

// leafOf finds the file leaf of a filter's column, for integer columns only
// (the same columns row-group statistics are used for).
func (s *fastScan) leafOf(column string, cols fileColumns) (int, bool) {
	id, ok := s.ids[strings.ToLower(column)]
	if !ok || !s.intIDs[id] {
		return 0, false
	}
	leaf, ok := cols.byID[id]
	return leaf, ok
}

// pagesMatching is the rows of the row group that the page statistics do not
// rule out for the node: a superset of the rows that satisfy it, like
// mayMatch, and the whole group for anything it cannot judge.
func (p *pageCols) pagesMatching(n predicate.FilterNode) []rowRange {
	switch t := n.(type) {
	case *predicate.AndNode:
		return intersectRanges(p.pagesMatching(t.Left), p.pagesMatching(t.Right))
	case *predicate.OrNode:
		return unionRanges(p.pagesMatching(t.Left), p.pagesMatching(t.Right))
	case *predicate.NullNode:
		leaf, ok := p.s.leafOf(t.Column, p.cols)
		if !ok {
			return p.whole()
		}
		first, idx, ok := p.load(leaf)
		if !ok || idx == nil {
			return p.whole()
		}
		nullPage, counts := idx.GetNullPages(), idx.GetNullCounts()
		withCounts := idx.IsSetNullCounts()
		return p.pageSet(first, func(i int) bool {
			if t.Negated {
				return !nullPage[i]
			}
			return nullPage[i] || !withCounts || counts[i] > 0
		})
	case *predicate.CompareNode:
		lit, ok := intLit(t.Lit, t.LitKind)
		if !ok {
			return p.whole()
		}
		return p.intPages(t.Column, func(lo, hi int64, nulls bool) bool {
			switch t.Op {
			case "=":
				return lit >= lo && lit <= hi
			case "!=", "<>":
				return !(lo == hi && lo == lit && !nulls)
			case ">":
				return hi > lit
			case ">=":
				return hi >= lit
			case "<":
				return lo < lit
			case "<=":
				return lo <= lit
			}
			return true
		}, t.Op == "!=" || t.Op == "<>")
	case *predicate.BetweenNode:
		l, ok1 := intLit(t.Low, t.LowKind)
		h, ok2 := intLit(t.High, t.HighKind)
		if !ok1 || !ok2 || t.Negated {
			return p.whole()
		}
		return p.intPages(t.Column, func(lo, hi int64, _ bool) bool { return hi >= l && lo <= h }, false)
	case *predicate.InNode:
		if t.Negated {
			return p.whole()
		}
		lits := make([]int64, len(t.Values))
		for i, v := range t.Values {
			lit, ok := intLit(v, t.Kinds[i])
			if !ok {
				return p.whole()
			}
			lits[i] = lit
		}
		return p.intPages(t.Column, func(lo, hi int64, _ bool) bool {
			for _, l := range lits {
				if l >= lo && l <= hi {
					return true
				}
			}
			return false
		}, false)
	}
	return p.whole()
}

// intPages evaluates an int comparison per page. A page of only nulls fails
// every comparison (a null satisfies none) unless keepNullPages, which is for
// the one operator whose handling of nulls is left to the engine's predicate.
func (p *pageCols) intPages(column string, test func(lo, hi int64, nulls bool) bool, keepNullPages bool) []rowRange {
	leaf, ok := p.s.leafOf(column, p.cols)
	if !ok {
		return p.whole()
	}
	first, idx, ok := p.load(leaf)
	if !ok || idx == nil {
		return p.whole()
	}
	lo, hi, ok := intBounds(idx)
	if !ok {
		return p.whole()
	}
	nullPage, counts, withCounts := idx.GetNullPages(), idx.GetNullCounts(), idx.IsSetNullCounts()
	return p.pageSet(first, func(i int) bool {
		if nullPage[i] {
			return keepNullPages
		}
		nulls := !withCounts || counts[i] > 0
		return test(lo(i), hi(i), nulls)
	})
}

// pageRanges is the rows of a row group worth reading, and how many column
// pages lie wholly outside them. It returns the whole group when the file has
// no page index or no filter can be judged by it.
func (s *fastScan) pageRanges(rdr *file.Reader, rg int, cols fileColumns) (ranges []rowRange, skipped int64) {
	rows := rdr.MetaData().RowGroup(rg).NumRows()
	whole := []rowRange{{0, rows}}
	if !pagePrune || len(s.prune) == 0 {
		return whole, 0
	}
	pir, err := rdr.GetPageIndexReader().RowGroup(rg)
	if err != nil || pir == nil {
		return whole, 0
	}
	p := &pageCols{s: s, cols: cols, pir: pir, rows: rows, first: map[int][]int64{}, idx: map[int]metadata.ColumnIndex{}}
	ranges = whole
	for _, n := range s.prune {
		ranges = intersectRanges(ranges, p.pagesMatching(n))
		if len(ranges) == 0 {
			break
		}
	}
	if len(ranges) == 1 && ranges[0].n == rows {
		return whole, 0
	}
	// Pages of any projected column that no surviving range touches.
	for _, leaf := range cols.byID {
		first, _, ok := p.load(leaf)
		if !ok {
			continue
		}
		for i := range first {
			pr := p.pageRange(first, i)
			if len(intersectRanges([]rowRange{pr}, ranges)) == 0 {
				skipped++
			}
		}
	}
	return ranges, skipped
}

// pageIndexReaderOf is the page index of a row group, nil when it has none.
func pageIndexReaderOf(rdr *file.Reader, rg int) *metadata.RowGroupPageIndexReader {
	pir, err := rdr.GetPageIndexReader().RowGroup(rg)
	if err != nil {
		return nil
	}
	return pir
}

// pageStarts is the first row of each page of a leaf, or nil when the file has
// no offset index for it.
func pageStarts(pir *metadata.RowGroupPageIndexReader, leaf int) (first []int64) {
	defer func() {
		if recover() != nil {
			first = nil
		}
	}()
	if pir == nil {
		return nil
	}
	oi, err := pir.GetOffsetIndex(leaf)
	if err != nil || oi == nil {
		return nil
	}
	for _, l := range oi.GetPageLocations() {
		first = append(first, l.FirstRowIndex)
	}
	return first
}

// samePage says whether two rows of a chunk are in the same page, given the
// first row of each page.
func samePage(first []int64, a, b int64) bool {
	pa := sort.Search(len(first), func(i int) bool { return first[i] > a })
	pb := sort.Search(len(first), func(i int) bool { return first[i] > b })
	return pa == pb
}

// bufferedReadProps are the reader properties of the file's second reader,
// the one whose column streams are section readers (see the file comment).
func bufferedReadProps() *parquet.ReaderProperties {
	p := parquet.NewReaderProperties(memory.NewGoAllocator())
	p.BufferedStreamEnabled = true
	p.BufferSize = pageBufferBytes
	return p
}

// maxSegment is the rows of the largest segment, the size of a batch's buffers.
func maxSegment(segs []rowRange) int {
	m := int64(0)
	for _, s := range segs {
		m = max(m, s.n)
	}
	return int(m)
}
