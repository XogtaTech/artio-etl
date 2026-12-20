package targets

import (
	"fmt"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/spill"
)

// Splitting a batch into the key partitions of a spill run, a batch at a time
// rather than a row at a time.
//
// The streamed history merge partitions both sides by key. Done row by row
// (render the key as text, hash the text, append the row cell by cell) it was
// most of the single goroutine that fed the merge. Here a batch is split in one
// pass over its key column and each partition takes its rows as one gather.
//
// The partition of a key must be the same on both sides and on every path:
// a single integer key is placed by its value, everything else by its rendered
// signature (partOf). The choice is made from the value's kind, so a column
// whose cells widened lands where a plain one does.

// partOfInt places a single integer key.
func partOfInt(v int64, parts int) int {
	x := uint64(v) + 0x9e3779b97f4a7c15 // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	x ^= x >> 31
	return int(x % uint64(parts)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
}

// splitByKey lists, per partition, the rows of b that belong to it. A row whose
// key is null or of a kind keys cannot carry goes to partition 0, as it always
// has: the merge ignores it there.
func splitByKey(b *frame.Frame, keys []string, parts int) ([][]int32, error) {
	out := make([][]int32, parts)
	n := b.NumRows()
	if len(keys) == 1 {
		j := indexOfField(b, keys[0])
		if j < 0 {
			return nil, fmt.Errorf("UNKNOWN_KEY_COLUMN: %q is not a column of the batch", keys[0])
		}
		c := b.Col(j)
		for r := 0; r < n; r++ {
			p := 0
			if c.IsNull(r) {
				out[p] = append(out[p], int32(r))
				continue
			}
			if c.Uniform() && c.Kind() == frame.KindInt {
				v, _ := c.Packed(r)
				p = partOfInt(v, parts)
			} else if v := c.At(r); v.Kind == frame.KindInt {
				p = partOfInt(v.I, parts)
			} else if sig, ok := keySignature(v); ok {
				p = partOf(sig+"|", parts)
			}
			out[p] = append(out[p], int32(r))
		}
		return out, nil
	}
	for r := 0; r < n; r++ {
		p := 0
		if sig, ok := rowKey(b, keys, r); ok {
			p = partOf(sig, parts)
		}
		out[p] = append(out[p], int32(r))
	}
	return out, nil
}

// appendByKey adds the batch to the run, each partition taking its rows.
func appendByKey(run *spill.Run, b *frame.Frame, lists [][]int32, base int64) error {
	n := b.NumRows()
	for p, rows := range lists {
		if len(rows) == 0 {
			continue
		}
		idx := make([]int64, len(rows))
		for i, r := range rows {
			idx[i] = base + int64(r)
		}
		part := b
		if len(rows) != n {
			cols := make([][]frame.GatherPart, b.NumCols())
			for c := range cols {
				cols[c] = []frame.GatherPart{{Src: b.Col(c), Idx: rows}}
			}
			part = frame.Gather(b.Fields, cols, 1)
		}
		if err := run.AppendBatch(p, part, idx); err != nil {
			return err
		}
	}
	return nil
}
