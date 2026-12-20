// Package joins implements the eight join types the pipeline contract exposes,
// as hash joins over materialised frames.
//
// Two decisions here carry all the subtlety.
//
// First, a null key never matches — not the other side, and not another null.
// frame.Value.Key() refuses to produce a key for a null, and every code path
// treats that refusal as "this row participates in no pair". That single rule is
// what makes an inner join drop the null-customer order while an anti join keeps
// it, and it is the difference the fixture rows were built to expose.
//
// Second, an equi-join on named keys follows USING semantics: the key column is
// emitted once, from the side that has it. A cross join has no keys, so nothing
// collapses a duplicated name and the caller must alias one side. Rather than
// silently emitting two columns with the same name — which the writers would
// then disagree about — that case is a typed error.
package joins

import (
	"fmt"
	"hash/maphash"
	"math"
	"math/bits"
	"strings"
	"unsafe"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

// Type is a join kind from the contract.
type Type string

const (
	Inner       Type = "inner"
	Left        Type = "left"
	Right       Type = "right"
	Full        Type = "full"
	Semi        Type = "semi"
	Anti        Type = "anti"
	Cross       Type = "cross"
	Passthrough Type = "passthrough"
)

// Valid reports whether t is a join type this engine implements.
func Valid(t Type) bool {
	switch t {
	case Inner, Left, Right, Full, Semi, Anti, Cross, Passthrough:
		return true
	}
	return false
}

// Spec describes one join: the two inputs, the type, and the key columns.
//
// LeftKeys and RightKeys are positionally paired. For Cross and Passthrough
// they are empty.
type Spec struct {
	Type      Type
	LeftKeys  []string
	RightKeys []string
	// Aliases renames an output column, applied after the join. It is how a
	// cross join resolves a name both sides carry.
	Aliases map[string]string
	// Workers caps the partitioned join's goroutines. 0 means GOMAXPROCS; 1
	// forces the serial path, which the tests use to prove the two agree.
	Workers int
	// Budget is the run's memory ceiling. When the build side does not fit
	// inside it the join spills to disk instead of holding the whole table.
	// The zero value is unbounded, which is the behaviour that predates it.
	Budget memory.Budget
	// ShardBytes overrides how much build-side data one shard should hold.
	// Zero uses TargetShardBytes.
	ShardBytes int64
	// BuildRows is the caller's estimate of how many rows the build side holds,
	// used to choose a shard count. Zero means it did not say.
	//
	// A stream cannot know this about itself, but the thing that produced it
	// usually can: an Iceberg manifest carries per-file record counts, a
	// database keeps table statistics, and a materialised node knows exactly.
	// Without it the shard count falls back to what the write buffers can
	// afford, which is a ceiling rather than a fit.
	BuildRows int64
}

// Result is the joined frame.
type Result struct {
	Frame *frame.Frame
	// Spilled records that the join went to disk, and over how many partitions.
	// A run that silently got slower is a support question; a run that reports
	// it spilled is a budget that needs raising.
	Spilled    bool
	Partitions int
	// Held is the most this join held at one time: the largest build-side
	// partition and the table over it on the spilled path, or the returned
	// frame, whichever is bigger. It does not include the input frames, which
	// the caller already held before the join was asked for.
	Held int64
	// OverBudget records that Held exceeded the budget — that the join could
	// not honour it however it was executed.
	//
	// Two shapes reach this, and they are not the same problem. The output can
	// be what does not fit, and partitioning divides the hash table and not the
	// result, so spilling would be slower for nothing. Or one partition can be
	// what does not fit, which is skew: when a single key carries most of the
	// build side, every row hashes to one partition and re-partitioning cannot
	// separate rows that are genuinely equal. A block-nested-loop pass over an
	// oversized partition would keep the budget in that second case and is not
	// implemented; until it is, the honest answer is the one this field gives.
	//
	// This exists because the budget was, for a while, a promise the engine
	// could not keep and did not admit to: a join holding gigabytes would
	// report success under a small `--memory` because the one thing being
	// measured — the build side — was narrow. Spilling divides the hash table
	// and nothing else, so when the *output* is what does not fit, the honest
	// answer is to say so rather than to spill and be slower for nothing.
	OverBudget bool
}

// keyAt builds the composite key for row r of f without materialising the row.
//
// Building a key was the last thing forcing a 80-byte Value into existence per
// probe, and a hash join builds one per row on both sides. The builders are
// carried in by the caller so a whole build or probe loop reuses them: one for
// the whole key, one for the single component being length-prefixed into it.
func keyAt(f *frame.Frame, r int, idx []int, b, part *strings.Builder) (string, bool) {
	b.Reset()
	for n, i := range idx {
		if n > 0 {
			b.WriteByte(0x1f)
		}
		part.Reset()
		if !f.Col(i).WriteKey(part, r) {
			return "", false
		}
		frame.WriteKeyPart(b, part.String())
	}
	return b.String(), true
}

// A join key has to be one comparable value per row, and rendering it as a
// string is the general answer: it works for a composite key over columns of
// mixed types. It is also, once the cells themselves stopped costing 80 bytes,
// the most expensive thing left in a join. Ten million build rows means ten
// million key strings and a map[string] holding them, which outweighs the
// frames being joined.
//
// When the key is a single fixed-width column that both sides declare the same
// way, the int64 the column already stores is itself a usable key and the
// rendering disappears. The condition is that the packed form must be
// one-to-one with the rendered one, or the fast path would find different
// matches from the slow one:
//
//   - int, timestamp and bool are one-to-one, so they take it.
//   - float is not. Finite floats are — the key renders with enough precision
//     to round-trip — but every NaN bit pattern renders as "NaN", so two NaNs
//     that match on the rendered key would not match on their bits.
//   - date is not: its key is the calendar day, so two instants inside one day
//     are equal as strings and differ as microseconds.
//   - string has no packed form at all.
//
// A column that has widened is excluded too, since its cells no longer all
// carry the kind the check was made against.

// keyFn produces a row's join key, returning ok=false for a null — which is the
// rule that keeps a null out of an inner join's output and inside an anti
// join's. A keyFn is bound to one frame and is not safe to share between
// goroutines, so each worker and each spilled partition binds its own.
type keyFn[K comparable] func(row int) (K, bool)

// keyBinder binds a key function to a frame. Passing the binder rather than the
// function is what lets the parallel path give every worker its own, and lets
// the spilling path re-bind to each partition it reads back off disk.
type keyBinder[K comparable] func(f *frame.Frame, idx []int) keyFn[K]

// bindString renders composite and non-packable keys. Each bound function
// carries its own pair of builders, so steady-state key building allocates
// nothing.
func bindString(f *frame.Frame, idx []int) keyFn[string] {
	var b, part strings.Builder
	return func(r int) (string, bool) { return keyAt(f, r, idx, &b, &part) }
}

// bindPacked reads the single key column's stored int64 directly.
func bindPacked(f *frame.Frame, idx []int) keyFn[int64] {
	c := f.Col(idx[0])
	return func(r int) (int64, bool) { return c.Packed(r) }
}

// canPack reports whether both sides qualify for the packed key.
func canPack(left, right *frame.Frame, lIdx, rIdx []int) bool {
	if len(lIdx) != 1 || len(rIdx) != 1 {
		return false
	}
	lc, rc := left.Col(lIdx[0]), right.Col(rIdx[0])
	if !packable(lc) || !packable(rc) || lc.Kind() != rc.Kind() {
		return false
	}
	// Row counts are held as int32 in the hash table's chain, so a build side
	// beyond that would index the wrong row. It is not a reachable size — two
	// billion resident rows is more memory than the keys alone could fit in —
	// but silently joining the wrong rows is not an acceptable way to find out.
	return left.NumRows() <= math.MaxInt32 && right.NumRows() <= math.MaxInt32
}

func packable(c *frame.Column) bool {
	if !c.Uniform() {
		return false
	}
	switch c.Kind() {
	case frame.KindInt, frame.KindTimestamp, frame.KindBool:
		return true
	}
	return false
}

// table indexes the build side by key.
//
// It is a flat open-addressing table: a power-of-two array of keys beside an
// array of positions, linear probing, sized once from the row count so it is
// never more than half full. It replaced a Go map, which is a fine general
// structure and the wrong one here: its buckets are pointers the collector has
// to walk, its hashing is generic over the key, and a probe through it is a
// call. Here a probe is a multiply, a shift, a compare and usually one cache
// line, and the whole table is two slices the collector sees as such.
//
// Rows sharing a key are chained through a single int32 array rather than each
// key owning a []int. A map[K][]int allocates a slice header and a backing
// array per distinct key, which at ten million keys costs more than everything
// else in the join put together; the chain costs four bytes a row and no
// allocations at all.
//
// Entries are stored as position+1 so that an empty slot and "no match" are
// both zero, and no key value has to be reserved as a sentinel.
type table[K comparable] struct {
	keys  []K
	slots []int32
	shift uint
	next  []int32
	// rows maps a position back to a build-side row. It is nil when the table
	// covers every row in order; the partitioned path gives each table a
	// bucket of rows and needs the indirection.
	rows []int
	hash func(K) uint64
}

// hashFor is the hash a table and the partitioning over it both use. The two
// key types this package instantiates are an int64 that the column already
// stores, which gets a finalizer that avalanches in four instructions, and a
// rendered string, which gets the runtime's string hash.
//
// The conversions go through unsafe rather than an interface because an
// interface conversion of an int64 allocates, and this runs once per row on
// both sides. The type switch on the zero value is what makes it sound: inside
// each case the instantiated K is exactly that type.
func hashFor[K comparable]() func(K) uint64 {
	var zero K
	switch any(zero).(type) {
	case int64:
		return func(k K) uint64 { return intBucket(*(*int64)(unsafe.Pointer(&k))) }
	case string:
		return func(k K) uint64 { return stringBucket(*(*string)(unsafe.Pointer(&k))) }
	}
	return func(k K) uint64 { return maphash.Comparable(hashSeed, k) }
}

// newTable indexes n build rows, or the rows listed in `rows` when it is given.
func newTable[K comparable](rows []int, n int, key keyFn[K]) *table[K] {
	if rows != nil {
		n = len(rows)
	}
	capacity := uint64(2)
	for capacity < uint64(n)*2 {
		capacity <<= 1
	}
	t := &table[K]{
		keys:  make([]K, capacity),
		slots: make([]int32, capacity),
		shift: shiftFor(capacity),
		next:  make([]int32, n),
		rows:  rows,
		hash:  hashFor[K](),
	}
	// Built from the last position backwards so that following a chain yields
	// rows in ascending order. A left row that matches several build rows must
	// fan out in build-row order, and the serial, parallel and spilling paths
	// all have to agree on it — two runs of one pipeline produce identical
	// files or the comparison means nothing.
	for p := n - 1; p >= 0; p-- {
		if k, ok := key(t.row(int32(p))); ok { // #nosec G115 -- p < n, a build side that rowsFit has capped at MaxInt32 rows before any table is built
			s := t.slot(k, t.hash(k))
			t.next[p] = t.slots[s]
			t.slots[s] = int32(p) + 1 // #nosec G115 -- p < n, a build side that rowsFit has capped at MaxInt32 rows before any table is built
			t.keys[s] = k
		}
	}
	return t
}

// shiftFor is the right shift that maps a mixed 64-bit hash onto a table of
// the given power-of-two capacity.
func shiftFor(capacity uint64) uint { return uint(64 - bits.Len64(capacity-1)) }

// slot is where k lives, or the empty slot it would take. The hash is already
// well mixed, and the multiply is there so that the bits choosing a slot are
// not the bits that chose the partition: with a power-of-two partition count
// both would otherwise be the low bits, and every key in one table would share
// them.
func (t *table[K]) slot(k K, h uint64) uint64 {
	mask := uint64(len(t.keys) - 1) // #nosec G115 -- capacity is a power of two >= 2 sized from the row count; non-negative, so the mask is exact
	s := (h * 0x9e3779b97f4a7c15) >> t.shift
	for t.slots[s] != 0 && t.keys[s] != k {
		s = (s + 1) & mask
	}
	return s
}

func (t *table[K]) row(pos int32) int {
	if t.rows == nil {
		return int(pos)
	}
	return t.rows[pos]
}

// first is the first matching position+1, or 0 when nothing matches.
func (t *table[K]) first(k K) int32 { return t.firstHashed(k, t.hash(k)) }

// firstHashed is first for a caller that has already hashed the key, which the
// probe has, because the same hash chose the partition.
func (t *table[K]) firstHashed(k K, h uint64) int32 { return t.slots[t.slot(k, h)] }

// after is the next position+1 in the chain, or 0 at its end.
func (t *table[K]) after(entry int32) int32 { return t.next[entry-1] }

func resolveKeys(f *frame.Frame, names []string, side string) ([]int, error) {
	idx := make([]int, len(names))
	for i, n := range names {
		j := f.Index(n)
		if j < 0 {
			return nil, fmt.Errorf("COLUMN_NOT_FOUND: %s side has no column %q", side, n)
		}
		idx[i] = j
	}
	return idx, nil
}

// Execute runs the join and returns the resulting frame.
func Execute(left, right *frame.Frame, spec Spec) (*Result, error) {
	res, err := execute(left, right, spec)
	if err != nil {
		return nil, err
	}
	// The peak, not the last thing standing: a path that reported what it held
	// while running keeps that figure when it is the larger, and every path
	// answers for its output. Overwriting instead of taking the maximum is how
	// a spilled join that held a whole partition resident came back claiming
	// the few hundred bytes its result happened to be.
	if res.Frame != nil && res.Frame.Bytes() > res.Held {
		res.Held = res.Frame.Bytes()
	}
	res.OverBudget = spec.Budget.Exceeds(res.Held)
	if res.OverBudget && spec.Budget.Policy == memory.Refuse {
		// The catch-all. The paths that can see the figure coming refuse
		// before they hold it — a skewed partition is refused after loading
		// one partition and before probing it. This is for the shape that
		// cannot be seen coming: a result larger than the budget is only
		// known once it has been produced, because partitioning divides the
		// hash table and not the output.
		//
		// Refusing here does not un-hold the memory, and saying otherwise
		// would be a lie the operator finds out about at the worst moment.
		// What it does is stop the run before the result is written anywhere,
		// so an over-budget answer never becomes a committed one, and the next
		// operator in the pipeline never adds its own working set on top.
		return nil, spec.Budget.Refusal(memory.ShapeFanOut, "join "+string(spec.Type),
			res.Held,
			"Raise --memory, or narrow the join: a result this size came from the "+
				"rows matching, not from the inputs being large")
	}

	return res, nil
}

func execute(left, right *frame.Frame, spec Spec) (*Result, error) {
	if !Valid(spec.Type) {
		return nil, fmt.Errorf("UNSUPPORTED_JOIN: %q", spec.Type)
	}
	if spec.Type == Passthrough {
		// One input and no second side; filters are applied by the caller.
		return &Result{Frame: cloneFrame(left, spec.Aliases)}, nil
	}
	if spec.Type == Cross {
		return crossJoin(left, right, spec)
	}
	if len(spec.LeftKeys) == 0 || len(spec.LeftKeys) != len(spec.RightKeys) {
		return nil, fmt.Errorf("JOIN_KEYS_INVALID: %s join needs matching left and right keys", spec.Type)
	}

	lIdx, err := resolveKeys(left, spec.LeftKeys, "left")
	if err != nil {
		return nil, err
	}
	rIdx, err := resolveKeys(right, spec.RightKeys, "right")
	if err != nil {
		return nil, err
	}
	if err := rowsFit(left.NumRows(), "left"); err != nil {
		return nil, err
	}
	if err := rowsFit(right.NumRows(), "right"); err != nil {
		return nil, err
	}

	// Spill before parallelising. Both paths partition, but they partition for
	// different reasons and only one of them is a correctness matter: exceeding
	// the budget is what the operator asked to avoid, while running on one core
	// is merely slower. A spilling join that also ran in parallel is the right
	// end state and is not implemented here — see docs/MEMORY.md §4.
	//
	// What is compared against the budget is the hash table, because the hash
	// table is the only thing partitioning divides. It is not the build frame:
	// the columns that are not part of the key never enter the table, so a wide
	// build side is not a large table, and comparing the frame would spill a
	// join that fitted. See tableBytes.
	if table := tableBytes(right, rIdx, canPack(left, right, lIdx, rIdx)); spec.Budget.Exceeds(table) &&
		canSpill(spec.Type) {
		return graceJoin(left, right, lIdx, rIdx, spec, spec.Budget)
	}

	// One engine for the five probe-from-the-left types, serial or parallel
	// by worker count alone. Below the threshold the work does not pay for
	// the goroutines, so it runs on this one.
	w := workerCount(spec.Workers)
	if left.NumRows() < parallelThreshold {
		w = 1
	}
	if spec.Type == Right {
		// A right join is a left join with the sides swapped, then the columns
		// put back in declared order. Implementing it directly would duplicate
		// the outer-padding logic for no benefit.
		return rightJoin(left, right, lIdx, rIdx, spec)
	}
	if canPack(left, right, lIdx, rIdx) {
		return joinPacked(left, right, lIdx, rIdx, spec, w)
	}
	return joinOn(left, right, bindString, bindString, lIdx, rIdx, spec, w)
}

// outputSchema builds the joined schema: every left column, then every right
// column except the ones consumed as keys (USING semantics).
func outputSchema(left, right *frame.Frame, rIdx []int) ([]frame.Field, []int, error) {
	return joinedFields(left.Fields, right.Fields, rIdx)
}

// OutputFields is the schema a join will produce, from the two input schemas
// alone.
//
// A streaming join cannot wait for its first batch to say what it will emit: a
// target has to commit to a CSV header or a Parquet schema before any data is
// written, and a caller has to plan against the shape. Nothing here reads a row.
func OutputFields(left, right []frame.Field, spec Spec) ([]frame.Field, error) {
	if !Valid(spec.Type) {
		return nil, fmt.Errorf("UNSUPPORTED_JOIN: %q", spec.Type)
	}
	switch spec.Type {
	case Passthrough, Semi, Anti:
		// One input's columns, possibly renamed. Semi and anti answer a
		// question about the other side rather than reading from it.
		return aliasFields(append([]frame.Field{}, left...), spec.Aliases), nil
	case Cross:
		fields := aliasFields(append(append([]frame.Field{}, left...), right...), spec.Aliases)
		if err := checkDuplicates(fields); err != nil {
			return nil, err
		}
		return fields, nil
	}
	if len(spec.LeftKeys) == 0 || len(spec.LeftKeys) != len(spec.RightKeys) {
		return nil, fmt.Errorf(
			"JOIN_KEYS_INVALID: %s join needs matching left and right keys", spec.Type)
	}
	rIdx, err := indexFields(right, spec.RightKeys, "right")
	if err != nil {
		return nil, err
	}
	if _, err := indexFields(left, spec.LeftKeys, "left"); err != nil {
		return nil, err
	}
	fields, _, err := joinedFields(left, right, rIdx)
	if err != nil {
		return nil, err
	}
	return aliasFields(fields, spec.Aliases), nil
}

// indexFields resolves key names against a schema.
func indexFields(fields []frame.Field, names []string, side string) ([]int, error) {
	idx := make([]int, len(names))
	for i, n := range names {
		idx[i] = -1
		for j, fl := range fields {
			if fl.Name == n {
				idx[i] = j
				break
			}
		}
		if idx[i] < 0 {
			return nil, fmt.Errorf("COLUMN_NOT_FOUND: %s side has no column %q", side, n)
		}
	}
	return idx, nil
}

func joinedFields(left, right []frame.Field, rIdx []int) ([]frame.Field, []int, error) {
	drop := make(map[int]bool, len(rIdx))
	for _, i := range rIdx {
		drop[i] = true
	}
	fields := make([]frame.Field, 0, len(left)+len(right))
	fields = append(fields, left...)

	keep := make([]int, 0, len(right))
	for i, fl := range right {
		if drop[i] {
			continue
		}
		keep = append(keep, i)
		fields = append(fields, fl)
	}
	if err := checkDuplicates(fields); err != nil {
		return nil, nil, err
	}
	return fields, keep, nil
}

func checkDuplicates(fields []frame.Field) error {
	seen := make(map[string]bool, len(fields))
	for _, fl := range fields {
		if seen[fl.Name] {
			return fmt.Errorf(
				"AMBIGUOUS_COLUMN: %q appears on both sides; alias one of them", fl.Name)
		}
		seen[fl.Name] = true
	}
	return nil
}

func project(row []frame.Value, keep []int) []frame.Value {
	out := make([]frame.Value, len(keep))
	for i, j := range keep {
		out[i] = row[j]
	}
	return out
}

func nullsFor(fields []frame.Field, keep []int) []frame.Value {
	out := make([]frame.Value, len(keep))
	for i, j := range keep {
		out[i] = frame.NullOf(fields[j].Kind)
	}
	return out
}

// hashJoinOn covers inner, left and full on one goroutine, from already-bound
// key functions. The join itself is joinOn; this is the serial door to it.
func hashJoinOn[K comparable](
	left, right *frame.Frame, lkey, rkey keyFn[K], lIdx, rIdx []int, spec Spec,
) (*Result, error) {
	return joinOn(left, right, constBinder(lkey), constBinder(rkey), lIdx, rIdx, spec, 1)
}

// keyCarry maps each left column to the right column whose value it takes when
// a right row arrives unmatched, or -1 when it is padded with a null. The key
// columns live on the left in the output schema, so an unmatched right row has
// to carry its key values across into them rather than leave them null.
func keyCarry(width int, lIdx, rIdx []int) []int {
	carry := make([]int, width)
	for i := range carry {
		carry[i] = -1
	}
	for n, li := range lIdx {
		carry[li] = rIdx[n]
	}
	return carry
}

func appendUnmatchedRight(
	out, left, right *frame.Frame, ri int, carry, keep []int, width int,
) {
	for c := 0; c < width; c++ {
		if carry[c] >= 0 {
			out.Col(c).AppendFrom(right.Col(carry[c]), ri)
		} else {
			out.Col(c).AppendNull()
		}
	}
	out.AppendCells(width, right, ri, keep)
}

// rightJoin emits every right row, padding the left side where there is no
// match. The output schema stays left-then-right so a pipeline can swap the
// join type without its targets changing shape.
func rightJoin(left, right *frame.Frame, lIdx, rIdx []int, spec Spec) (*Result, error) {
	if canPack(left, right, lIdx, rIdx) {
		return rightJoinOn(left, right,
			bindPacked(left, lIdx), bindPacked(right, rIdx), lIdx, rIdx, spec)
	}
	return rightJoinOn(left, right,
		bindString(left, lIdx), bindString(right, rIdx), lIdx, rIdx, spec)
}

func rightJoinOn[K comparable](
	left, right *frame.Frame, lkey, rkey keyFn[K], lIdx, rIdx []int, spec Spec,
) (*Result, error) {
	fields, keep, err := outputSchema(left, right, rIdx)
	if err != nil {
		return nil, err
	}
	out := frame.NewSized(fields, right.NumRows())
	width := len(left.Fields)

	t := newTable(nil, left.NumRows(), lkey)
	carry := keyCarry(width, lIdx, rIdx)

	for ri := 0; ri < right.NumRows(); ri++ {
		var entry int32
		if k, ok := rkey(ri); ok {
			entry = t.first(k)
		}
		if entry == 0 {
			appendUnmatchedRight(out, left, right, ri, carry, keep, width)
			continue
		}
		for ; entry != 0; entry = t.after(entry) {
			out.AppendCells(0, left, t.row(entry-1), nil)
			out.AppendCells(width, right, ri, keep)
		}
	}
	return &Result{Frame: applyAliases(out, spec.Aliases)}, nil
}

// semiAntiOn emits left rows only, with no right-hand columns at all, on one
// goroutine from already-bound key functions.
func semiAntiOn[K comparable](
	left, right *frame.Frame, lkey, rkey keyFn[K], spec Spec,
) (*Result, error) {
	return joinOn(left, right, constBinder(lkey), constBinder(rkey), nil, nil, spec, 1)
}

// crossJoin is the cartesian product. With no key there is nothing to collapse a
// shared column name, so a collision that an alias has not resolved is an error.
func crossJoin(left, right *frame.Frame, spec Spec) (*Result, error) {
	fields := append(append([]frame.Field{}, left.Fields...), right.Fields...)
	fields = aliasFields(fields, spec.Aliases)
	if err := checkDuplicates(fields); err != nil {
		return nil, err
	}
	// The capacity is a product, so two modest sides can overflow int and hand
	// NewSized a negative count — which is a panic, not an error. Refusing
	// loudly beats either.
	total := int64(left.NumRows()) * int64(right.NumRows())
	if total > int64(math.MaxInt32) {
		return nil, fmt.Errorf(
			"JOIN_FAILED: cross join of %d x %d rows does not fit; filter a side first",
			left.NumRows(), right.NumRows())
	}
	out := frame.NewSized(fields, int(total))
	width := len(left.Fields)
	for li := 0; li < left.NumRows(); li++ {
		for ri := 0; ri < right.NumRows(); ri++ {
			out.AppendCells(0, left, li, nil)
			out.AppendCells(width, right, ri, nil)
		}
	}
	return &Result{Frame: out}, nil
}

func aliasFields(fields []frame.Field, aliases map[string]string) []frame.Field {
	if len(aliases) == 0 {
		return fields
	}
	out := make([]frame.Field, len(fields))
	copy(out, fields)
	// An alias applies to the first column with that name, so `cust_id -> o_cust_id`
	// renames the left side and leaves the right side to keep the bare name.
	for name, to := range aliases {
		for i := range out {
			if out[i].Name == name {
				out[i].Name = to
				break
			}
		}
	}
	return out
}

func applyAliases(f *frame.Frame, aliases map[string]string) *frame.Frame {
	if len(aliases) == 0 {
		return f
	}
	f.Fields = aliasFields(f.Fields, aliases)
	return f
}

// cloneFrame is the passthrough path: one input, renamed columns, no copy of
// the data itself.
func cloneFrame(f *frame.Frame, aliases map[string]string) *frame.Frame {
	return f.Clone(aliasFields(append([]frame.Field{}, f.Fields...), aliases))
}

// rowsFit refuses a join input whose row count does not fit the int32 row
// positions that the hash tables, their chains and the probe's index pairs
// hold. Every path checks its frames here before it builds or probes, so a
// position never wraps and pairs a row with another row's match.
func rowsFit(n int, side string) error {
	if n > math.MaxInt32 {
		return fmt.Errorf(
			"JOIN_FAILED: the %s side of a join holds %d rows in one frame; a join indexes at most %d rows a side, so filter it or give the join a memory budget to partition it",
			side, n, math.MaxInt32)
	}
	return nil
}
