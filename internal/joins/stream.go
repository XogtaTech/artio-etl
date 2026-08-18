package joins

import (
	"fmt"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// The streaming join: the probe side arrives a batch at a time and the output
// leaves a batch at a time, so neither is ever whole in memory.
//
// The build side is not streamed, and cannot be. A hash join has to see every
// build row before it can answer anything about the first probe row; that is
// what "blocking" means and no amount of plumbing removes it. What the build
// side *can* do is spill, which `graceJoin` already does — so between the two
// the join's residency is the build table (bounded by `--memory`) plus one
// probe batch plus one output batch, and nothing that grows with the probe
// side or the result.
//
// This is the half of the memory problem that the budget could never reach.
// `docs/MEMORY.md` §4 records the measurement that made it necessary: on a
// realistic wide table the inputs and the output were 4.5GiB while the hash
// table was 40MB, so bounding the table bounded nothing anyone cared about.
//
// Only the probe-driven types stream. Inner, left, semi and anti decide each
// probe row against the table and are done with it. A full join additionally
// owes the build rows that nothing matched, which is knowable only after the
// last probe row, and a right join is that with the sides swapped — both could
// stream with a tail batch at the end, and neither does yet.

// CanStream reports whether a join type can take a streaming probe side.
func CanStream(t Type) bool { return canParallelise(t) }

// ExecuteStream joins a streaming probe side against a materialised build side.
//
// The output schema is taken from the first batch, so an empty stream yields
// nothing at all rather than an empty frame of the right shape. A caller that
// needs the schema regardless should resolve it from the inputs.
func ExecuteStream(left frame.Stream, right *frame.Frame, spec Spec) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		if !Valid(spec.Type) {
			yield(nil, fmt.Errorf("UNSUPPORTED_JOIN: %q", spec.Type))
			return
		}
		if !CanStream(spec.Type) {
			yield(nil, fmt.Errorf(
				"UNSUPPORTED_JOIN: %q needs its whole probe side before it can answer; "+
					"use Execute", spec.Type))
			return
		}
		if len(spec.LeftKeys) == 0 || len(spec.LeftKeys) != len(spec.RightKeys) {
			yield(nil, fmt.Errorf(
				"JOIN_KEYS_INVALID: %s join needs matching left and right keys", spec.Type))
			return
		}
		rIdx, err := resolveKeys(right, spec.RightKeys, "right")
		if err != nil {
			yield(nil, err)
			return
		}

		// The keying and the table are decided once, from the build side and
		// the first probe batch, and reused for every batch after it. Deciding
		// per batch would let one stream take both paths, and the two are only
		// interchangeable because they are chosen from the schema.
		var probe func(*frame.Frame) (*frame.Frame, error)

		for batch, err := range left {
			if err != nil {
				yield(nil, err)
				return
			}
			if probe == nil {
				probe, err = newProber(batch, right, rIdx, spec)
				if err != nil {
					yield(nil, err)
					return
				}
			}
			out, err := probe(batch)
			if err != nil {
				yield(nil, err)
				return
			}
			if !yield(out, nil) {
				return
			}
		}
	}
}

// newProber builds the hash table and returns the per-batch probe.
//
// The generic table is chosen here and hidden behind the returned closure,
// which is what lets the packed and rendered keyings coexist without the
// streaming loop above being written twice.
func newProber(
	first, right *frame.Frame, rIdx []int, spec Spec,
) (func(*frame.Frame) (*frame.Frame, error), error) {
	lIdx, err := resolveKeys(first, spec.LeftKeys, "left")
	if err != nil {
		return nil, err
	}

	var fields []frame.Field
	var keep []int
	if spec.Type == Semi || spec.Type == Anti {
		fields = append([]frame.Field{}, first.Fields...)
	} else {
		fields, keep, err = outputSchema(first, right, rIdx)
		if err != nil {
			return nil, err
		}
	}
	fields = aliasFields(fields, spec.Aliases)

	if canPack(first, right, lIdx, rIdx) {
		p := &prober[int64]{
			right: right, bind: bindPacked, lIdx: lIdx, rIdx: rIdx,
			keep: keep, fields: fields, width: len(first.Fields), typ: spec.Type,
		}
		p.table = newTable(nil, right.NumRows(), bindPacked(right, rIdx))
		return p.probe, nil
	}
	p := &prober[string]{
		right: right, bind: bindString, lIdx: lIdx, rIdx: rIdx,
		keep: keep, fields: fields, width: len(first.Fields), typ: spec.Type,
	}
	p.table = newTable(nil, right.NumRows(), bindString(right, rIdx))
	return p.probe, nil
}

// prober holds everything one streaming join reuses across its batches.
type prober[K comparable] struct {
	right  *frame.Frame
	table  *table[K]
	bind   keyBinder[K]
	lIdx   []int
	rIdx   []int
	keep   []int
	fields []frame.Field
	width  int
	typ    Type
}

// probe joins one batch, returning its output batch.
//
// It is the same body as the resident and spilling paths, which is the point:
// the three differ in where the rows come from, not in what they decide.
func (p *prober[K]) probe(batch *frame.Frame) (*frame.Frame, error) {
	out := frame.NewSized(p.fields, batch.NumRows())
	lkey := p.bind(batch, p.lIdx)

	for i := 0; i < batch.NumRows(); i++ {
		var entry int32
		if k, ok := lkey(i); ok {
			entry = p.table.first(k)
		}

		switch p.typ {
		case Semi, Anti:
			if (p.typ == Semi) == (entry != 0) {
				out.AppendCells(0, batch, i, nil)
			}
		default:
			if entry == 0 {
				if p.typ == Left {
					out.AppendCells(0, batch, i, nil)
					out.AppendNulls(p.width, len(p.keep))
				}
				continue
			}
			for ; entry != 0; entry = p.table.after(entry) {
				out.AppendCells(0, batch, i, nil)
				out.AppendCells(p.width, p.right, p.table.row(entry-1), p.keep)
			}
		}
	}
	return out, nil
}
