package frame

import (
	"runtime"
	"sync"
	"sync/atomic"
)

// GatherPart is one run of a gathered column: output rows base..base+len(Idx)
// take their cells from Src at the rows Idx names, in that order. A negative
// index is a null, which is how an outer join pads the side that did not match.
type GatherPart struct {
	Src *Column
	Idx []int32
}

// gatherChunk is how many output rows one gather task covers. It is a multiple
// of 64 so that no two tasks ever write the same word of a null bitmap, which
// is what lets the tasks run without a lock.
const gatherChunk = 1 << 18

// Gather builds a frame of fields whose column c is the concatenation of
// parts[c]. Every column must describe the same number of rows.
//
// This is the join's output path, and it replaces the one that cost half of a
// join's time: a call per cell, each re-reading the source cell's kind and
// null bit, dispatching on it and growing a slice. A gather knows the source
// column's kind once, allocates the output at its final size once, and copies
// the cells in one loop per run of index values — a loop the compiler can
// unroll and the memory system can prefetch, because it is a loop over two
// arrays and nothing else.
//
// The work is split by column and by chunk of output rows and spread over
// workers goroutines, so a wide output does not serialise on one core after a
// parallel probe. A column whose source has widened, or whose cells are
// nested, has no flat storage to copy from and takes the cell-at-a-time path
// instead; it is slower and it is exactly as correct.
func Gather(fields []Field, parts [][]GatherPart, workers int) *Frame {
	if len(parts) != len(fields) {
		panic("frame: Gather needs one part list per field")
	}
	f := &Frame{Fields: fields, cols: make([]*Column, len(fields))}
	if len(fields) == 0 {
		return f
	}
	n := 0
	for _, p := range parts[0] {
		n += len(p.Idx)
	}
	for c := range parts {
		m := 0
		for _, p := range parts[c] {
			m += len(p.Idx)
		}
		if m != n {
			panic("frame: Gather columns describe different numbers of rows")
		}
	}
	f.n = n

	type task struct {
		col    int
		lo, hi int
	}
	var tasks []task
	for c, fl := range fields {
		if !gatherable(fl, parts[c]) {
			f.cols[c] = gatherSlow(fl, parts[c], n)
			continue
		}
		f.cols[c] = newGathered(fl, n)
		for lo := 0; lo < n; lo += gatherChunk {
			hi := min(lo+gatherChunk, n)
			tasks = append(tasks, task{c, lo, hi})
		}
	}

	run := func(t task) {
		dst := f.cols[t.col]
		base := 0
		for _, p := range parts[t.col] {
			end := base + len(p.Idx)
			if end > t.lo && base < t.hi {
				lo, hi := max(base, t.lo), min(end, t.hi)
				fill(dst, p.Src, p.Idx[lo-base:hi-base], lo)
			}
			base = end
			if base >= t.hi {
				break
			}
		}
	}

	workers = min(max(workers, 1), len(tasks))
	if workers <= 1 {
		for _, t := range tasks {
			run(t)
		}
	} else {
		var next atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					i := int(next.Add(1) - 1)
					if i >= len(tasks) {
						return
					}
					run(tasks[i])
				}
			}()
		}
		wg.Wait()
	}
	for c, fl := range fields {
		if gatherable(fl, parts[c]) {
			f.cols[c].trimNulls()
		}
	}
	return f
}

// gatherable reports whether every source of a column is a uniform scalar
// column of the field's own kind, whose storage can be copied directly.
func gatherable(fl Field, parts []GatherPart) bool {
	switch fl.Kind {
	case KindList, KindStruct, KindMap:
		return false
	}
	for _, p := range parts {
		if len(p.Idx) == 0 {
			continue
		}
		s := p.Src
		if s == nil || !s.Uniform() || s.kind != fl.Kind || s.scale != fl.scale {
			return false
		}
		if s.kind == KindString {
			if len(s.text) != s.n {
				return false
			}
		} else if len(s.fixed) != s.n {
			return false
		}
	}
	return true
}

// newGathered is a column of n cells with its storage allocated and zeroed,
// ready to be filled at offsets rather than appended to.
func newGathered(fl Field, n int) *Column {
	c := NewColumnFor(fl, 0)
	if fl.Kind == KindString {
		c.text = make([]string, n)
	} else {
		c.fixed = make([]int64, n)
	}
	c.nulls = make([]uint64, (n+63)/64)
	c.n = n
	return c
}

// trimNulls drops trailing all-zero words so a gathered column's bitmap has the
// shape an appended one has: grown only as far as the last null.
func (c *Column) trimNulls() {
	for len(c.nulls) > 0 && c.nulls[len(c.nulls)-1] == 0 {
		c.nulls = c.nulls[:len(c.nulls)-1]
	}
	if len(c.nulls) == 0 {
		c.nulls = nil
	}
}

// fill copies src's cells at idx into dst starting at output row `at`. dst was
// made by newGathered and src passed gatherable, so both stores are flat.
func fill(dst, src *Column, idx []int32, at int) {
	nulls := src.nulls
	out := dst.nulls
	if src.kind == KindString {
		t := dst.text[at : at+len(idx)]
		st := src.text
		if len(nulls) == 0 {
			for i, j := range idx {
				if j < 0 {
					out[(at+i)>>6] |= 1 << (uint(at+i) & 63)
					continue
				}
				t[i] = st[j]
			}
			return
		}
		for i, j := range idx {
			if j < 0 || (int(j)>>6 < len(nulls) && nulls[j>>6]&(1<<(uint(j)&63)) != 0) {
				out[(at+i)>>6] |= 1 << (uint(at+i) & 63)
				continue
			}
			t[i] = st[j]
		}
		return
	}
	d := dst.fixed[at : at+len(idx)]
	sf := src.fixed
	if len(nulls) == 0 {
		for i, j := range idx {
			if j < 0 {
				out[(at+i)>>6] |= 1 << (uint(at+i) & 63)
				continue
			}
			d[i] = sf[j]
		}
		return
	}
	for i, j := range idx {
		if j < 0 || (int(j)>>6 < len(nulls) && nulls[j>>6]&(1<<(uint(j)&63)) != 0) {
			out[(at+i)>>6] |= 1 << (uint(at+i) & 63)
			continue
		}
		d[i] = sf[j]
	}
}

// gatherSlow is the cell-at-a-time path, for columns whose storage is not a
// flat array: nested kinds, and columns that have widened.
func gatherSlow(fl Field, parts []GatherPart, n int) *Column {
	c := NewColumnFor(fl, n)
	for _, p := range parts {
		for _, j := range p.Idx {
			if j < 0 {
				c.AppendNull()
				continue
			}
			c.AppendFrom(p.Src, int(j))
		}
	}
	return c
}

// DefaultGatherWorkers is the parallelism Gather uses when a caller has no
// opinion: the cores available.
func DefaultGatherWorkers() int { return max(runtime.GOMAXPROCS(0), 1) }

// WithFullNulls returns the data with its null bitmap extended to cover n
// cells, so a caller's per-cell null test is one load and one mask with no
// length check. A column that has never held a null carries an empty bitmap;
// the copy here is one word per 64 cells, taken once per column per operator.
func (d ColumnData) WithFullNulls(n int) ColumnData {
	words := (n + 63) / 64
	if len(d.Nulls) < words {
		padded := make([]uint64, words)
		copy(padded, d.Nulls)
		d.Nulls = padded
	}
	return d
}
