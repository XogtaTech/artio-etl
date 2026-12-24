package targets

import (
	"context"
	"fmt"
	"math"

	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
	"github.com/xogtatech/artio-etl/internal/spill"
)

// mergeReplaceStream is MergeIceberg's replace merge for rows that arrive a
// batch at a time: each batch is written as it comes and let go of, and the one
// commit at the end supersedes the keys of all of them. A key arrives once.
//
// The keys are what is held to the end, because the overwrite's row test and
// the equality delete are both made of them. They are measured as they gather,
// and a merge whose keys alone need more than half of the budget is refused
// before it commits anything.
func mergeReplaceStream(ctx context.Context, tbl *icetable.Table, incoming frame.Stream, fields []frame.Field, spec MergeSpec, budget memory.Budget, encoding Encoding, res *MergeResult) (*MergeResult, error) {
	written := func(b *frame.Frame) (*frame.Frame, error) {
		if spec.Deletes == nil {
			return b, nil
		}
		return withoutDeletes(b, spec)
	}
	shape, err := written(frame.New(fields))
	if err != nil {
		return nil, err
	}
	keyAt := make([]int, len(spec.Keys))
	keyFields := make([]frame.Field, len(spec.Keys))
	for i, k := range spec.Keys {
		keyAt[i] = indexOfField(shape, k)
		if keyAt[i] < 0 {
			return nil, fmt.Errorf("UNKNOWN_MERGE_KEY: %q is not a column of the frame being written", k)
		}
		keyFields[i] = shape.Fields[keyAt[i]]
		keyAt[i] = indexOfField(frame.New(fields), k)
	}
	keys := frame.New(keyFields)

	// The rows go to the table's own data files where it can take them as they
	// are, and otherwise to disk, for iceberg-go to write at the commit.
	var (
		pool *filePool
		run  *spill.Run
	)
	plan := fastMergePlan(ctx, tbl, shape.Fields, encoding, spec)
	if plan != nil {
		pool = newFilePool(plan, spec.writers(plan, math.MaxInt))
		defer pool.abort()
	} else {
		if run, err = spill.NewRun(budget.Dir, "replace", 1, shape.Fields, spillBatchFloor); err != nil {
			return nil, err
		}
		defer run.Close()
	}
	for b, err := range incoming {
		if err != nil {
			return nil, err
		}
		if b.NumRows() == 0 {
			continue
		}
		for r := 0; r < b.NumRows(); r++ {
			keys.AppendCells(0, b, r, keyAt)
		}
		if need := keyBytes(keys, encoding); budget.Refuses(2 * need) {
			remedy := "Raise --memory"
			if encoding == CopyOnWrite {
				remedy += ", or give the load strategy \"merge-on-read\", which needs about a quarter as much"
			}
			return nil, budget.Refusal(memory.ShapeOversizeBatch, "the merge keys of one commit to "+res.Table+", which may take half of the budget,", need, remedy)
		}
		out, err := written(b)
		if err != nil {
			return nil, err
		}
		if out.NumRows() == 0 {
			continue
		}
		res.RowsWritten += out.NumRows()
		if pool != nil {
			if err := pool.write(out); err != nil {
				return nil, fmt.Errorf("WRITE_FAILED: %v", err)
			}
			continue
		}
		if err := run.AppendBatch(0, out, make([]int64, out.NumRows())); err != nil {
			return nil, err
		}
		if err := run.Flush(0); err != nil {
			return nil, err
		}
	}

	if res.RowsWritten == 0 {
		switch {
		case keys.NumRows() == 0 && !spec.TruncateFirst:
			return res, onlyProps(ctx, tbl, spec)
		case encoding == MergeOnRead:
			return res, mergeOnRead(ctx, tbl, keys, nil, spec, res)
		default:
			return res, copyOnWrite(ctx, tbl, keys, nil, spec)
		}
	}
	if pool != nil {
		return res, commitMergeFast(ctx, tbl, plan, pool, encoding, keys, spec, res)
	}
	if err := run.Seal(); err != nil {
		return nil, err
	}
	rdr := newSpillBatches(run, shape.Fields)
	defer rdr.Release()
	if encoding == MergeOnRead {
		return res, mergeOnRead(ctx, tbl, keys, rdr, spec, res)
	}
	return res, copyOnWrite(ctx, tbl, keys, rdr, spec)
}

// keyBytes estimates what superseding the keys holds: the keys and the Arrow
// copy the equality delete is written from, and for a copy-on-write the filter
// and the set each row of a rewritten file is looked up in.
func keyBytes(keys *frame.Frame, encoding Encoding) int64 {
	n := 2 * keys.Bytes()
	if encoding == CopyOnWrite {
		n += keys.Bytes() + 80*int64(keys.NumRows())
	}
	return n
}
