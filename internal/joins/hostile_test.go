package joins

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/memory"
)

// The budget under workloads chosen to break it.
//
// The package's other tests feed it data shaped like data: many keys, roughly
// even, rows of a similar size. A budget that holds for those is not a budget
// that holds; the interesting question is what happens at the shapes a real
// estate produces and nobody designs for — one customer with ten million rows
// against everyone else's ten, a join whose output is larger than both its
// inputs, a column holding documents rather than fields.
//
// The bound the engine states is Result.Held against Budget.Allocated, and
// what is asked of it here is not that it always holds — it cannot, and two of
// these shapes prove it — but that when it does not hold, the run says so.
// A budget that is silently exceeded is worse than no budget, because a
// capacity plan was made from it.

// hotKeySides puts almost the whole build side under one key. Partitioning is
// by a hash of the key, so every one of those rows lands in one partition
// however many partitions there are: this is the shape hash partitioning
// cannot help with.
func hotKeySides(t *testing.T, buildRows int) (*frame.Frame, *frame.Frame) {
	t.Helper()
	right := frame.New([]frame.Field{
		{Name: "key", Kind: frame.KindString}, {Name: "pad", Kind: frame.KindString}})
	rrows := make([][]frame.Value, 0, buildRows)
	for i := 0; i < buildRows; i++ {
		rrows = append(rrows, []frame.Value{frame.Str("hot"), frame.Str(fmt.Sprintf("%060d", i))})
	}
	mustSet(right, rrows)

	// A probe side that matches nothing, so the output stays small and the
	// only thing that can be over budget is what the join held while running.
	left := frame.New([]frame.Field{
		{Name: "key", Kind: frame.KindString}, {Name: "x", Kind: frame.KindString}})
	lrows := make([][]frame.Value, 0, 10)
	for i := 0; i < 10; i++ {
		lrows = append(lrows, []frame.Value{frame.Str("cold"), frame.Str("v")})
	}
	mustSet(left, lrows)

	return left, right
}

// One key carrying the build side is over budget, and has to say so.
//
// It used to say the opposite. The grace join computed what each partition
// held, the caller dropped the figure, and Execute overwrote Held with the
// size of the returned frame — so this join reported holding 370 bytes while
// eighteen megabytes sat resident under a 64KiB budget, and reported
// overBudget=false. The number an operator would have planned capacity from
// was off by a factor of nearly three hundred, in the direction that gets a
// host killed.
func TestAHotKeyIsRefusedBeforeItIsHeld(t *testing.T) {
	left, right := hotKeySides(t, 200_000)
	const budget = 64 << 10

	_, err := Execute(left, right, Spec{
		Type: Anti, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
		Budget: memory.Budget{Allocated: budget, Dir: t.TempDir()},
	})

	var exceeded *memory.Exceeded
	if !errors.As(err, &exceeded) {
		t.Fatalf("a build side of %s under one key, against a %s budget, was not refused: %v",
			memory.FormatSize(right.Bytes()), memory.FormatSize(budget), err)
	}
	if exceeded.Shape != memory.ShapeSkew {
		t.Errorf("refused as %q; a single key carrying the build side is skew", exceeded.Shape)
	}
	// Refused before the partition was probed and before a result existed,
	// which is the difference between a bound and a measurement. The figure is
	// one partition's table, not the whole build side: partitioning did what it
	// could and the remainder is rows that share a key.
	if exceeded.Held <= budget {
		t.Errorf("refused at %s, which is inside the %s budget",
			memory.FormatSize(exceeded.Held), memory.FormatSize(budget))
	}
	if exceeded.Remedy == "" {
		t.Error("the refusal does not say what would let the run succeed")
	}
}

// The same shape, permitted. The policy is the only difference, and an
// operator who has asked to exceed the budget gets what the engine used to do
// for everybody: the run finishes, and the figure is reported honestly.
func TestAHotKeyIsStillReportedWhenExceedingIsPermitted(t *testing.T) {
	left, right := hotKeySides(t, 200_000)
	const budget = 64 << 10

	res, err := Execute(left, right, Spec{
		Type: Anti, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
		Budget: forcedSpill(budget, t.TempDir()),
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Frame.NumRows() != 10 {
		t.Fatalf("anti join returned %d rows, want the 10 that matched nothing", res.Frame.NumRows())
	}
	if !res.Spilled {
		t.Fatal("the join did not spill under a 64KiB budget; the fixture is not exercising the grace path")
	}
	if res.Held < right.Bytes()/2 {
		t.Errorf("reported holding %s with a %s build side under one key; "+
			"the partition holding that key was resident and the figure does not show it",
			memory.FormatSize(res.Held), memory.FormatSize(right.Bytes()))
	}
	if !res.OverBudget {
		t.Errorf("held %s under a %s budget and did not report it as over",
			memory.FormatSize(res.Held), memory.FormatSize(budget))
	}
}

// The output being what does not fit — the shape the field was written for.
// A many-to-many join over a handful of keys returns far more rows than either
// side holds, and no amount of partitioning divides a result.
func TestAnExplodingOutputIsRefused(t *testing.T) {
	left, right, _ := fanOutSides()

	const budget = fanOutBudget
	assertOnlyFanOut(t, right, budget)
	_, err := Execute(left, right, Spec{
		Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
		Budget: memory.Budget{Allocated: budget, Dir: t.TempDir()},
	})

	var exceeded *memory.Exceeded
	if !errors.As(err, &exceeded) {
		t.Fatalf("a result far larger than the %s budget was not refused: %v",
			memory.FormatSize(budget), err)
	}
	if exceeded.Shape != memory.ShapeFanOut {
		t.Errorf("refused as %q; a result larger than either input is fan-out", exceeded.Shape)
	}
	// Unlike skew, this one cannot be seen coming: the size of a result is not
	// known until the rows have matched, and partitioning divides the hash
	// table rather than the output. So the memory was held before the refusal,
	// and the refusal's worth is that the result is never returned to the
	// caller, never written, and never has the next operator's working set
	// stacked on top of it. Pretending otherwise would be a promise the
	// operator discovers is false at the worst possible moment.
	if exceeded.Held <= budget {
		t.Errorf("refused at %s, which is inside the %s budget",
			memory.FormatSize(exceeded.Held), memory.FormatSize(budget))
	}
}

// The same shape, permitted: the run finishes and every row is produced.
func TestAnExplodingOutputStillCompletesWhenPermitted(t *testing.T) {
	left, right, wantRows := fanOutSides()

	const budget = fanOutBudget
	assertOnlyFanOut(t, right, budget)
	res, err := Execute(left, right, Spec{
		Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
		Budget: forcedSpill(budget, t.TempDir()),
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Frame.NumRows() != wantRows {
		t.Fatalf("produced %d rows, want %d", res.Frame.NumRows(), wantRows)
	}
	if !res.OverBudget {
		t.Errorf("a result of %s under a %s budget was not reported as over",
			memory.FormatSize(res.Held), memory.FormatSize(budget))
	}
}

// A single cell larger than the whole budget. Nothing can divide one value, so
// the only question is whether the run admits to holding it.
func TestOneCellLargerThanTheBudgetIsRefused(t *testing.T) {
	const budget = 64 << 10
	big := strings.Repeat("x", 4*budget)

	left := frame.New([]frame.Field{
		{Name: "key", Kind: frame.KindString}, {Name: "doc", Kind: frame.KindString}})
	right := frame.New([]frame.Field{
		{Name: "key", Kind: frame.KindString}, {Name: "r", Kind: frame.KindString}})
	mustSet(left, [][]frame.Value{{frame.Str("a"), frame.Str(big)}})
	mustSet(right, [][]frame.Value{{frame.Str("a"), frame.Str("r")}})

	_, err := Execute(left, right, Spec{
		Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
		Budget: memory.Budget{Allocated: budget, Dir: t.TempDir()},
	})

	var exceeded *memory.Exceeded
	if !errors.As(err, &exceeded) {
		t.Fatalf("a single %s cell under a %s budget was not refused: %v",
			memory.FormatSize(int64(len(big))), memory.FormatSize(budget), err)
	}
	// Nothing divides one value, so no execution strategy makes this fit and
	// refusing is the whole of the contract here. What is still missing is
	// refusing it *earlier*: a declared maximum cell size would stop this at
	// the point the value is read rather than at the point a join holds it,
	// and docs/SUPPORTED.md says so rather than implying this is the earliest
	// it could be caught.
	if exceeded.Held <= budget {
		t.Errorf("refused at %s, which is inside the %s budget",
			memory.FormatSize(exceeded.Held), memory.FormatSize(budget))
	}
}

// The shapes that are hostile and are not over budget, so the report means
// something when it appears. A run that cried over-budget at every unusual
// shape would be as useless as one that never did.
func TestTheOrdinaryHostileShapesStayWithinBudget(t *testing.T) {
	const budget = 1 << 20

	t.Run("a large build side spread evenly", func(t *testing.T) {
		// The case partitioning exists for: a build side far larger than the
		// budget, with every key distinct so the hash divides it evenly. The
		// probe side is small, so the output cannot be what is over budget and
		// the figure is about what the join held.
		const n = 60_000
		right := frame.New([]frame.Field{
			{Name: "key", Kind: frame.KindInt}, {Name: "pad", Kind: frame.KindString}})
		var rrows [][]frame.Value
		for i := 0; i < n; i++ {
			rrows = append(rrows, []frame.Value{frame.Int(int64(i)),
				frame.Str(fmt.Sprintf("%060d", i))})
		}
		mustSet(right, rrows)

		left := frame.New([]frame.Field{
			{Name: "key", Kind: frame.KindInt}, {Name: "l", Kind: frame.KindString}})
		var lrows [][]frame.Value
		for i := 0; i < 100; i++ {
			lrows = append(lrows, []frame.Value{frame.Int(int64(i)), frame.Str("l")})
		}
		mustSet(left, lrows)

		if right.Bytes() < budget {
			t.Fatalf("the build side is %s, under the %s budget; nothing is being divided",
				memory.FormatSize(right.Bytes()), memory.FormatSize(budget))
		}
		res, err := Execute(left, right, Spec{
			Type: Semi, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
			Budget: memory.Budget{Allocated: budget, Dir: t.TempDir()},
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.Frame.NumRows() != 100 {
			t.Fatalf("semi join returned %d rows, want 100", res.Frame.NumRows())
		}
		if res.OverBudget {
			t.Errorf("held %s of a %s build side under a %s budget: spread evenly, "+
				"partitioning is supposed to divide it",
				memory.FormatSize(res.Held), memory.FormatSize(right.Bytes()),
				memory.FormatSize(budget))
		}
	})

	t.Run("every key null", func(t *testing.T) {
		// Null keys match nothing, so they never reach a build partition —
		// they stream through the extra partition against an empty table.
		const n = 60_000
		left := frame.New([]frame.Field{
			{Name: "key", Kind: frame.KindString}, {Name: "pad", Kind: frame.KindString}})
		right := frame.New([]frame.Field{
			{Name: "key", Kind: frame.KindString}, {Name: "r", Kind: frame.KindString}})
		var lrows, rrows [][]frame.Value
		for i := 0; i < n; i++ {
			lrows = append(lrows, []frame.Value{frame.NullOf(frame.KindString),
				frame.Str(fmt.Sprintf("%060d", i))})
			rrows = append(rrows, []frame.Value{frame.NullOf(frame.KindString), frame.Str("r")})
		}
		mustSet(left, lrows)
		mustSet(right, rrows)

		// Permitted, because this subcase does not stay within the budget and
		// never did: an anti join where nothing matches returns the whole left
		// side, which is 5MiB against a 1MiB ceiling. The enclosing test's
		// name claimed otherwise and nothing checked it — the old code set
		// OverBudget and no assertion read the field. What this is actually
		// about is null-key semantics, so it says so and exceeds the budget on
		// purpose.
		res, err := Execute(left, right, Spec{
			Type: Anti, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
			Budget: forcedSpill(budget, t.TempDir()),
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.Frame.NumRows() != n {
			t.Fatalf("anti join returned %d rows, want all %d — a null matches nothing", res.Frame.NumRows(), n)
		}
		if !res.OverBudget {
			t.Error("the result is larger than the budget and the join did not say so")
		}
	})

	t.Run("no rows at all", func(t *testing.T) {
		left := frame.New([]frame.Field{{Name: "key", Kind: frame.KindString}})
		right := frame.New([]frame.Field{{Name: "key", Kind: frame.KindString}})
		mustSet(left, nil)
		mustSet(right, nil)
		res, err := Execute(left, right, Spec{
			Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
			Budget: memory.Budget{Allocated: budget, Dir: t.TempDir()},
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.Frame.NumRows() != 0 || res.OverBudget {
			t.Fatalf("empty join returned %d rows, overBudget=%v", res.Frame.NumRows(), res.OverBudget)
		}
	})
}

// The bound across the shapes a build side actually comes in.
//
// One fixture proving a bound proves that fixture. What the budget claims is
// general: whatever the rows look like, the join holds no more than it was
// given, or says that it could not. This sweeps the width of the build side
// over two orders of magnitude against three budgets and asks for exactly
// that — not that Held is under the budget, which is not always possible, but
// that Held is under the budget or OverBudget is set.
//
// It is also where the sizing bug showed. Partitions were counted from what a
// hash table over the build side would cost, and what joinPartition loads is
// the partition's whole frame — every column, not the key. At pad=60 that is
// four times the table, and the join held 2.4MiB under a 1MiB budget while
// reporting it had kept it. The wider the payload, the worse: this row of the
// sweep is the one an ordinary fact table looks like.
func TestTheBudgetHoldsOrSaysWhyAcrossBuildSideShapes(t *testing.T) {
	const n = 40_000
	for _, pad := range []int{0, 8, 60, 400} {
		for _, budget := range []int64{256 << 10, 1 << 20} {
			right := frame.New([]frame.Field{
				{Name: "key", Kind: frame.KindInt}, {Name: "pad", Kind: frame.KindString}})
			rrows := make([][]frame.Value, 0, n)
			for i := 0; i < n; i++ {
				rrows = append(rrows, []frame.Value{frame.Int(int64(i)),
					frame.Str(fmt.Sprintf("%0*d", pad+1, i))})
			}
			mustSet(right, rrows)

			// A small probe side, so the output can never be the thing over
			// budget and the figure is about what the join held to do its work.
			left := frame.New([]frame.Field{
				{Name: "key", Kind: frame.KindInt}, {Name: "l", Kind: frame.KindString}})
			lrows := make([][]frame.Value, 0, 100)
			for i := 0; i < 100; i++ {
				lrows = append(lrows, []frame.Value{frame.Int(int64(i)), frame.Str("l")})
			}
			mustSet(left, lrows)

			res, err := Execute(left, right, Spec{
				Type: Semi, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
				Budget: memory.Budget{Allocated: budget, Dir: t.TempDir()},
			})
			if err != nil {
				t.Fatalf("pad=%d budget=%s: %v", pad, memory.FormatSize(budget), err)
			}
			label := fmt.Sprintf("pad=%d build=%s budget=%s parts=%d",
				pad, memory.FormatSize(right.Bytes()), memory.FormatSize(budget), res.Partitions)

			if res.Held > budget && !res.OverBudget {
				t.Errorf("%s: held %s and did not report it", label, memory.FormatSize(res.Held))
			}
			// Every shape here is divisible: the keys are distinct, so a hash
			// spreads them, and none needs more than the 128 partitions
			// available. Reporting over-budget for one of these would mean the
			// sizing had gone wrong again, in the other direction.
			if res.OverBudget {
				t.Errorf("%s: reported over budget holding %s, though this shape divides evenly",
					label, memory.FormatSize(res.Held))
			}
			if !res.Spilled {
				t.Errorf("%s: did not spill; the fixture is not reaching the partitioned path", label)
			}
		}
	}
}

// The streaming join's plan, as arithmetic.
//
// shardPlan is a pure function, so the shapes that would need a machine with
// eight gigabytes of data on it can be asked directly. What it decides is how
// much of the build side one shard holds, and that shard is resident while it
// is joined — so a plan plotting shards larger than the budget is a run that
// has decided to exceed it before reading a row.
//
// It used to do exactly that: the target was a flat 128MiB, chosen as the size
// a unit of work should be, with no reference to whether the run was allowed
// that much. Under a 16MiB budget it planned 128MiB shards, held one, and
// reported itself over budget — an honest report of a failure it had chosen in
// advance. The size a shard should be, when there is not room for the size it
// should be, is the size that fits.
func TestTheShardPlanFitsTheBudgetWhereItCan(t *testing.T) {
	const rowBytes = 200
	for _, budget := range []int64{16 << 20, 64 << 20, 256 << 20, 1 << 30} {
		for _, build := range []int64{256 << 20, 1 << 30, 8 << 30} {
			parts, batch := shardPlan(build, budget, rowBytes, 0, 4)
			if parts < 2 {
				t.Errorf("build=%s budget=%s: %d shards", memory.FormatSize(build),
					memory.FormatSize(budget), parts)
			}
			if batch < 1 {
				t.Errorf("build=%s budget=%s: batch of %d rows", memory.FormatSize(build),
					memory.FormatSize(budget), batch)
			}
			shard := build / int64(parts)
			// Half the budget is what bufferShare leaves for the shard being
			// joined; the write buffers have the other half.
			allowed := budget / bufferShare
			if shard > allowed && parts < maxParts {
				t.Errorf("build=%s budget=%s: planned %d shards of %s, over the %s a shard may hold, "+
					"with %d partitions still available",
					memory.FormatSize(build), memory.FormatSize(budget), parts,
					memory.FormatSize(shard), memory.FormatSize(allowed), maxParts-parts)
			}
		}
	}
}

// And the other side of it: a budget with room for a whole shard still gets
// one. The cap is a floor-raiser under pressure, not a new default — 128MiB is
// the size the rest of the ecosystem settled on for a unit of work, and a run
// given room for it should not be handed a hundred small shards instead.
func TestAGenerousBudgetStillGetsFullSizedShards(t *testing.T) {
	const rowBytes = 200
	for _, budget := range []int64{256 << 20, 1 << 30, 8 << 30} {
		build := int64(1) << 30
		parts, _ := shardPlan(build, budget, rowBytes, 0, 4)
		if shard := build / int64(parts); shard != TargetShardBytes {
			t.Errorf("budget=%s: shards of %s, want the full %s a budget this size has room for",
				memory.FormatSize(budget), memory.FormatSize(shard),
				memory.FormatSize(TargetShardBytes))
		}
	}
}

// An operator who names a shard size gets it. The budget still reports what
// the choice cost, which is the difference between overriding a default and
// silently overriding the ceiling.
func TestAnExplicitShardSizeIsNotCappedByTheBudget(t *testing.T) {
	const huge = 512 << 20
	parts, _ := shardPlan(8<<30, 16<<20, 200, huge, 4)
	if shard := (int64(8) << 30) / int64(parts); shard < huge/2 {
		t.Errorf("an explicit %s shard size under a 16MiB budget produced shards of %s; "+
			"the override was ignored", memory.FormatSize(huge), memory.FormatSize(shard))
	}
}

// forcedSpill is a budget small enough to drive the spilled path, with the
// refusal turned off.
//
// The equivalence tests use it. They set a tiny budget for one reason — to make
// the join take the partitioned path so its answer can be compared with the
// in-memory one — and under the default policy the same tiny budget now stops
// the run, because a result larger than the ceiling is a fan-out and a fan-out
// is refused. That refusal is the point of the resource contract and these
// tests are not about it: they are about the two paths agreeing, and they
// exceed the budget deliberately in order to have two paths at all.
//
// Naming it here rather than writing memory.Permit at fifteen call sites means
// the reason is written once, and a test that quietly wanted the refusal
// disabled for some other reason has to say so itself.
func forcedSpill(allocated int64, dir string) memory.Budget {
	return memory.Budget{Allocated: allocated, Dir: dir, Policy: memory.Permit}
}

// fanOutSides builds a join whose *result* is what does not fit, and whose
// partitions comfortably do.
//
// The distinction matters because the two hostile shapes are not exclusive and
// a fixture can be both. The first version of this used four keys with 700 rows
// each: the output was indeed enormous, and each key also carried a quarter of
// the build side, so the join was skewed as well. Which refusal fired then
// depended on which check the execution reached first, and the test asserting
// "fan-out" passed standalone and failed in a full-suite run.
//
// So the keys are many and the multiplicity is modest. Each partition holds a
// few dozen build rows and fits any budget; the result is the product summed
// over every key, and is enormous. Only one of the two shapes is present, and
// the test can assert which one it got.
// fanOutBudget is above the whole build side and far below the result, so a
// fan-out fixture cannot also present as skew.
const fanOutBudget = 1 << 20

// assertOnlyFanOut checks the fixture isolates the shape it claims.
//
// The skew refusal fires when one partition's table exceeds the budget. If the
// entire build side fits, no partition can, so the only thing left that can
// exceed the budget is the result — which is the shape under test. Without
// this the fixture drifted back into ambiguity twice, and the failure appeared
// in two runs out of five rather than reliably.
func assertOnlyFanOut(t *testing.T, right *frame.Frame, budget int64) {
	t.Helper()
	if right.Bytes() >= budget {
		t.Fatalf("the build side is %s against a %s budget, so a partition may exceed it too "+
			"and this fixture no longer isolates fan-out from skew",
			memory.FormatSize(right.Bytes()), memory.FormatSize(budget))
	}
}

func fanOutSides() (left, right *frame.Frame, wantRows int) {
	const (
		keys = 400
		each = 45 // 400 x 45 x 45 rows out, from 18,000 rows in
	)
	left = frame.New([]frame.Field{
		{Name: "key", Kind: frame.KindString}, {Name: "l", Kind: frame.KindString}})
	right = frame.New([]frame.Field{
		{Name: "key", Kind: frame.KindString}, {Name: "r", Kind: frame.KindString}})
	var lrows, rrows [][]frame.Value
	for k := 0; k < keys; k++ {
		key := frame.Str(fmt.Sprintf("k%04d", k))
		for i := 0; i < each; i++ {
			lrows = append(lrows, []frame.Value{key, frame.Str("l")})
			rrows = append(rrows, []frame.Value{key, frame.Str("r")})
		}
	}

	return mustSet(left, lrows), mustSet(right, rrows), keys * each * each
}
