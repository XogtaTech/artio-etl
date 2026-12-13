package memory

import (
	"fmt"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// LargestRow is the row of f that retains the most bytes, and what it
// retains. -1 for an empty frame.
func LargestRow(f *frame.Frame) (row int, bytes int64) {
	row = -1
	if f == nil {
		return row, 0
	}
	cols := len(f.Fields)
	for r := 0; r < f.NumRows(); r++ {
		n := sliceHeader
		for c := 0; c < cols; c++ {
			n += f.Col(c).CellBytes(r)
		}
		if n > bytes {
			row, bytes = r, n
		}
	}
	return row, bytes
}

// RefuseOversizeRows passes a source's batches through, refusing the first
// row that does not fit the budget by itself, at the point it is read.
//
// Such a row cannot be held by any operator — nothing divides one row — so
// waiting for a join to try to hold it only means it was read, carried and
// partitioned first. A batch that fits the budget whole cannot hold such a
// row, so the rows are only measured when one does not; with no budget, or
// under the permit policy, the stream is returned unchanged.
func (b Budget) RefuseOversizeRows(s frame.Stream, where string) frame.Stream {
	if b.Unbounded() || b.Policy != Refuse {
		return s
	}
	return func(yield func(*frame.Frame, error) bool) {
		read := 0
		for batch, err := range s {
			if err != nil {
				yield(nil, err)
				return
			}
			if batch != nil && batch.Bytes() > b.Allocated {
				if r, n := LargestRow(batch); n > b.Allocated {
					yield(nil, b.Refusal(ShapeOversizeRow, fmt.Sprintf("%s (row %d read)", where, read+r+1), n,
						"No operator can hold a row larger than the budget: raise --memory, or leave the oversized column out of the block"))
					return
				}
			}
			if batch != nil {
				read += batch.NumRows()
			}
			if !yield(batch, nil) {
				return
			}
		}
	}
}
