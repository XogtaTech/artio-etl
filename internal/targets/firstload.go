package targets

// A historized merge with no open row to close.
//
// That is the first load of a table, or a partition no open row falls in. The
// merge then writes every incoming row that has a usable key, except the rows
// of a key the batch deletes (a delete with nothing to close: counted, and
// harmless). Nothing is rebuilt row by row, so the result is the incoming
// columns gathered, or the incoming frame itself when nothing is left out.
//
// For a first load the streamed merge does not partition anything. The
// incoming batches are held (up to a limit) and written as they arrive by the
// parallel writers, speculatively: the one thing a later batch can change is a
// delete for a key an earlier batch already wrote, and a first load with a
// delete in it is rare. If none turns up the files are committed as written;
// if one does, they are removed and the held batches are written again without
// the deleted keys.

import (
	"context"
	"fmt"
	"os"
	"strconv"

	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

// mergeHold is how many bytes of incoming rows a streamed first load may hold
// before it gives them to the spill and takes the partitioned merge instead.
// An unbounded run holds up to a gibibyte; a bounded one a quarter of its
// budget, which leaves the rest to the writers and the commit. Zero never
// holds. ARTIO_MERGE_HOLD_MB overrides it.
var mergeHold = func(b memory.Budget) int64 {
	if v := os.Getenv("ARTIO_MERGE_HOLD_MB"); v != "" {
		if mb, err := strconv.ParseInt(v, 10, 64); err == nil {
			return mb << 20
		}
	}
	if b.Unbounded() {
		return 1 << 30
	}
	return b.Allocated / 4
}

// incomingKeys marks the rows of b that carry a usable key: every key column
// present, not null and of a kind a key can have. It also refuses a row with
// no start date, as the merge always has.
func incomingKeys(b *frame.Frame, spec MergeSpec) (valid []bool, n int, err error) {
	fromIdx := indexOfField(b, spec.History.EffectiveFrom)
	if fromIdx < 0 {
		return nil, 0, fmt.Errorf(
			"UNKNOWN_EFFECTIVE_FROM: %q is not a column of the frame being written",
			spec.History.EffectiveFrom)
	}
	rows := b.NumRows()
	valid = make([]bool, rows)
	keyCols := make([]*frame.Column, len(spec.Keys))
	for i, k := range spec.Keys {
		j := indexOfField(b, k)
		if j < 0 {
			return valid, 0, nil // no key column: no row has a key
		}
		keyCols[i] = b.Col(j)
	}
	from := b.Col(fromIdx)
	// A column of one kind needs its kind checked once, not per row.
	uniform := true
	for _, c := range keyCols {
		if !c.Uniform() {
			uniform = false
		}
		switch c.Kind() {
		case frame.KindInt, frame.KindString, frame.KindBool:
		default:
			// A kind keySignature has no text for: no row of it has a key.
			return valid, 0, nil
		}
	}
	for r := 0; r < rows; r++ {
		ok := true
		for _, c := range keyCols {
			if c.IsNull(r) {
				ok = false
				break
			}
			if !uniform {
				switch c.KindAt(r) {
				case frame.KindInt, frame.KindString, frame.KindBool:
				default:
					ok = false
				}
				if !ok {
					break
				}
			}
		}
		if !ok {
			continue
		}
		if from.IsNull(r) {
			return nil, 0, fmt.Errorf(
				"NULL_EFFECTIVE_FROM: %q is null on an incoming row; a version with no "+
					"start cannot close the one before it", spec.History.EffectiveFrom)
		}
		valid[r] = true
		n++
	}
	return valid, n, nil
}

// deletedKeys adds to deleted the signature of every usable row of b that
// carries a delete code.
func deletedKeys(b *frame.Frame, valid []bool, spec MergeSpec, deleted map[string]bool) {
	if spec.Deletes == nil {
		return
	}
	opIdx := indexOfField(b, spec.Deletes.OperationColumn)
	if opIdx < 0 {
		return
	}
	op := b.Col(opIdx)
	if op.Uniform() && op.Kind() == frame.KindString {
		text := op.Data().Text
		codes := spec.Deletes.Codes
		for r, ok := range valid {
			if !ok || op.IsNull(r) {
				continue
			}
			s := text[r]
			for _, c := range codes {
				if s == c {
					sig, _ := rowKey(b, spec.Keys, r)
					deleted[sig] = true
					break
				}
			}
		}
		return
	}
	for r, ok := range valid {
		if ok && spec.Deletes.isDelete(b, r) {
			sig, _ := rowKey(b, spec.Keys, r)
			deleted[sig] = true
		}
	}
}

// keptRows is b's usable rows, less those of a deleted key (each counted as a
// missing delete): b itself when that is every row, nil when none.
func keptRows(b *frame.Frame, valid []bool, nValid int, spec MergeSpec, deleted map[string]bool, counts *historyCounts) *frame.Frame {
	rows := b.NumRows()
	if len(deleted) == 0 && nValid == rows {
		return b
	}
	keep := make([]int32, 0, nValid)
	for r, ok := range valid {
		if !ok {
			continue
		}
		if len(deleted) > 0 {
			if sig, _ := rowKey(b, spec.Keys, r); deleted[sig] {
				if counts != nil {
					counts.MissingDeletes++
				}
				continue
			}
		}
		keep = append(keep, int32(r))
	}
	switch len(keep) {
	case rows:
		return b
	case 0:
		return nil
	}
	parts := make([][]frame.GatherPart, b.NumCols())
	for c := range parts {
		parts[c] = []frame.GatherPart{{Src: b.Col(c), Idx: keep}}
	}
	return frame.Gather(b.Fields, parts, 1)
}

// historyIncomingOnly is historyMergeFrames when there is no open row to
// close, for one resident frame.
func historyIncomingOnly(incoming *frame.Frame, openFields []frame.Field, spec MergeSpec) (*frame.Frame, *frame.Frame, historyCounts, error) {
	var counts historyCounts
	supersede := frame.New(openFields)
	valid, n, err := incomingKeys(incoming, spec)
	if err != nil {
		return nil, nil, counts, err
	}
	if n == 0 {
		return frame.New(incoming.Fields), supersede, counts, nil
	}
	deleted := map[string]bool{}
	deletedKeys(incoming, valid, spec, deleted)
	out := keptRows(incoming, valid, n, spec, deleted, &counts)
	if out == nil {
		out = frame.New(incoming.Fields)
	}
	return out, supersede, counts, nil
}

// firstLoad is the speculative write of a first load: batches held and written
// as they arrive.
type firstLoad struct {
	spec    MergeSpec
	tbl     *icetable.Table
	plan    *fastPlan
	pool    *filePool
	held    []*frame.Frame
	valid   [][]bool
	nvalid  []int
	deleted map[string]bool
	bytes   int64
	rows    int
}

func newFirstLoad(tbl *icetable.Table, plan *fastPlan, spec MergeSpec) *firstLoad {
	fl := &firstLoad{spec: spec, tbl: tbl, plan: plan, deleted: map[string]bool{}}
	fl.pool = newFilePool(plan, spec.writers(plan, int(^uint(0)>>1)))
	return fl
}

// add holds a batch and writes its usable rows.
func (fl *firstLoad) add(b *frame.Frame) error {
	valid, n, err := incomingKeys(b, fl.spec)
	if err != nil {
		return err
	}
	fl.held = append(fl.held, b)
	fl.valid = append(fl.valid, valid)
	fl.nvalid = append(fl.nvalid, n)
	fl.bytes += b.Bytes()
	fl.rows += b.NumRows()
	deletedKeys(b, valid, fl.spec, fl.deleted)
	if kept := keptRows(b, valid, n, fl.spec, nil, nil); kept != nil {
		return fl.pool.write(kept)
	}
	return nil
}

// release lets go of everything held, and of the files written so far.
func (fl *firstLoad) release() {
	fl.pool.abort()
	fl.held, fl.valid, fl.nvalid = nil, nil, nil
}

// commit lands the load. fields are the incoming schema.
func (fl *firstLoad) commit(ctx context.Context, encoding Encoding, fields []frame.Field, res *MergeResult) error {
	var counts historyCounts
	pool := fl.pool
	if len(fl.deleted) > 0 {
		// The speculation was wrong: a key was deleted after some of its rows
		// were written. Start the files again from what is held.
		pool.abort()
		pool = newFilePool(fl.plan, fl.spec.writers(fl.plan, int(^uint(0)>>1)))
		defer pool.abort()
		for i, b := range fl.held {
			if kept := keptRows(b, fl.valid[i], fl.nvalid[i], fl.spec, fl.deleted, &counts); kept != nil {
				if err := pool.write(kept); err != nil {
					return fmt.Errorf("WRITE_FAILED: %v", err)
				}
				res.RowsWritten += kept.NumRows()
			}
		}
	} else {
		for _, n := range fl.nvalid {
			res.RowsWritten += n
		}
	}
	res.RowsClosed, res.RowsDeleted = 0, 0
	res.MissingDeletes = counts.MissingDeletes
	res.Held = fl.bytes
	if res.RowsWritten == 0 {
		return onlyProps(ctx, fl.tbl, fl.spec)
	}
	return commitMergeFast(ctx, fl.tbl, fl.plan, pool, encoding, frame.New(fields), fl.spec, res)
}
