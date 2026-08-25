package joins

import (
	"reflect"

	"runtime"
	"strconv"
	"testing"

	"github.com/xogtatech/etl-engine-go/internal/frame"
	"github.com/xogtatech/etl-engine-go/internal/memory"
)

// spillWith runs a join under a budget small enough to force the disk path, and
// insists that it actually took it. A comparison test that silently ran the
// in-memory join twice would pass forever while proving nothing.
func spillWith(t *testing.T, l, r *frame.Frame, typ Type, budget int64) *frame.Frame {
	t.Helper()
	res, err := Execute(l, r, Spec{
		Type:      typ,
		LeftKeys:  []string{"key"},
		RightKeys: []string{"key"},
		Workers:   1,
		Budget:    memory.Budget{Allocated: budget, Dir: t.TempDir()},
	})
	if err != nil {
		t.Fatalf("%s join under a %s budget: %v", typ, memory.FormatSize(budget), err)
	}
	if !res.Spilled {
		t.Fatalf("%s join under a %s budget stayed in memory; the test proves nothing",
			typ, memory.FormatSize(budget))
	}
	if res.Partitions < 2 {
		t.Fatalf("%s join spilled over %d partitions, expected at least 2", typ, res.Partitions)
	}
	return res.Frame
}

func sameFrame(t *testing.T, got, want *frame.Frame, label string) {
	t.Helper()
	if g, w := got.NumRows(), want.NumRows(); g != w {
		t.Fatalf("%s: %d rows, in-memory join gives %d", label, g, w)
	}
	if g, w := len(got.Fields), len(want.Fields); g != w {
		t.Fatalf("%s: %d columns, in-memory join gives %d", label, g, w)
	}
	for i := range want.Fields {
		if !reflect.DeepEqual(got.Fields[i], want.Fields[i]) {
			t.Fatalf("%s: column %d is %v, in-memory join gives %v", label, i, got.Fields[i], want.Fields[i])
		}
	}
	for i := 0; i < want.NumRows(); i++ {
		for c := 0; c < want.NumCols(); c++ {
			a, b := got.At(i, c), want.At(i, c)
			if a.Null != b.Null || (!a.Null && a.String() != b.String()) {
				t.Fatalf("%s: row %d col %d is %q(null=%v), in-memory join gives %q(null=%v)",
					label, i, c, a.String(), a.Null, b.String(), b.Null)
			}
		}
	}
}

// The claim the whole package rests on: spilling changes where the data sits
// and nothing else. Row order is compared, not just the multiset, because a
// spilled join that returned the same rows in a different order would produce
// a different file for the same pipeline depending on how much memory the
// machine happened to have.
func TestSpillingJoinMatchesInMemoryJoinExactly(t *testing.T) {
	l, r := bigSides(60_000)

	// Small enough that the build side cannot fit, large enough that a
	// partition holds many rows.
	const budget = 256 << 10

	for _, typ := range []Type{Inner, Left, Semi, Anti} {
		inMemory := runWith(t, l, r, typ, 1)
		spilled := spillWith(t, l, r, typ, budget)
		sameFrame(t, spilled, inMemory, string(typ))
	}
}

// The rule the fixtures exist to check has to survive the trip through disk:
// a null key is not a value, so it matches nothing on either path.
func TestSpillingJoinNeverMatchesANullKey(t *testing.T) {
	l, r := bigSides(60_000)

	inner := spillWith(t, l, r, Inner, 256<<10)
	key := inner.Index("key")
	for i, row := range inner.Rows() {
		if row[key].Null {
			t.Fatalf("row %d of the spilled inner join carries a null key", i)
		}
	}

	// The complement: every null-keyed left row must appear in the anti join,
	// which is where a partitioning scheme that quietly dropped them would show.
	var nulls int
	for _, row := range l.Rows() {
		if row[1].Null {
			nulls++
		}
	}
	anti := spillWith(t, l, r, Anti, 256<<10)
	var found int
	for _, row := range anti.Rows() {
		if row[1].Null {
			found++
		}
	}
	if found != nulls {
		t.Fatalf("anti join kept %d null-keyed rows, the left side has %d", found, nulls)
	}
}

// A budget that the build side fits inside must leave the join alone, or every
// run pays for disk it did not need.
func TestAJoinInsideItsBudgetDoesNotSpill(t *testing.T) {
	l, r := bigSides(60_000)

	res, err := Execute(l, r, Spec{
		Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"},
		Workers: 1,
		Budget:  memory.Budget{Allocated: 1 << 30, Dir: t.TempDir()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Spilled {
		t.Fatal("a join well inside a 1GiB budget spilled")
	}
}

// The default has to be the behaviour that predates the flag.
func TestAnUnsetBudgetNeverSpills(t *testing.T) {
	l, r := bigSides(60_000)

	res, err := Execute(l, r, Spec{
		Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Spilled {
		t.Fatal("a join with no declared budget spilled")
	}
}

func TestChoosePartsScalesWithTheTable(t *testing.T) {
	cases := []struct {
		name             string
		table, budget    int64
		wantAtLeast, cap int
	}{
		{"unbounded budget never partitions", 1 << 30, 0, 1, 1},
		{"a table ten times the budget needs many", 10 << 20, 1 << 20, 10, maxParts},
		{"an enormous table is capped", 1 << 40, 1 << 20, maxParts, maxParts},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := chooseParts(c.table, c.budget)
			if got < c.wantAtLeast || got > c.cap {
				t.Fatalf("chooseParts(%d, %d) = %d, want between %d and %d",
					c.table, c.budget, got, c.wantAtLeast, c.cap)
			}
		})
	}
}

// compositeSides builds a pair whose join key is two columns, one of them a
// string, so the join cannot pack its key and has to render one.
func compositeSides(n int) (*frame.Frame, *frame.Frame) {
	right := n / 5

	l := frame.NewSized([]frame.Field{
		{Name: "region", Kind: frame.KindString},
		{Name: "key", Kind: frame.KindInt},
		{Name: "id", Kind: frame.KindInt},
	}, n)
	regions := []string{"US", "EU", "APAC"}
	for i := 0; i < n; i++ {
		var k frame.Value
		switch {
		case i%20 == 0:
			k = frame.NullOf(frame.KindInt) // never matches
		case i%37 == 0:
			k = frame.Int(int64(right + i)) // orphan
		default:
			k = frame.Int(int64(i % right))
		}
		if i%29 == 0 {
			l.Col(0).Append(frame.NullOf(frame.KindString)) // a null in the other component
		} else {
			l.Col(0).Append(frame.Str(regions[i%3]))
		}
		l.Col(1).Append(k)
		l.Col(2).Append(frame.Int(int64(i)))
	}

	r := frame.NewSized([]frame.Field{
		{Name: "region", Kind: frame.KindString},
		{Name: "key", Kind: frame.KindInt},
		{Name: "label", Kind: frame.KindString},
	}, right)
	for i := 0; i < right; i++ {
		r.Col(0).Append(frame.Str(regions[i%3]))
		r.Col(1).Append(frame.Int(int64(i)))
		r.Col(2).Append(frame.Str("label-" + strconv.Itoa(i)))
	}
	return l, r
}

// A composite key takes the rendered path, and it has to spill to the same
// answer as the packed one does. It is also the case where a null in *one*
// component of the key makes the whole key match nothing.
func TestSpillingJoinOnACompositeKeyMatchesInMemory(t *testing.T) {
	l, r := compositeSides(60_000)

	for _, typ := range []Type{Inner, Left, Semi, Anti} {
		spec := Spec{
			Type:      typ,
			LeftKeys:  []string{"region", "key"},
			RightKeys: []string{"region", "key"},
			Workers:   1,
		}

		inMemory, err := Execute(l, r, spec)
		if err != nil {
			t.Fatalf("%s in memory: %v", typ, err)
		}

		spec.Budget = memory.Budget{Allocated: 256 << 10, Dir: t.TempDir()}
		spilled, err := Execute(l, r, spec)
		if err != nil {
			t.Fatalf("%s spilled: %v", typ, err)
		}
		if !spilled.Spilled {
			t.Fatalf("%s stayed in memory under a 256KiB budget; the test proves nothing", typ)
		}
		sameFrame(t, spilled.Frame, inMemory.Frame, string(typ)+" composite")
	}
}

// The batch size is the write-side memory the budget does not otherwise account
// for, so it has to scale down with the budget rather than sit at a constant.
func TestBatchRowsScalesWithTheBudget(t *testing.T) {
	if got := batchRowsFor(0, 8, 100); got != defaultBatchRows {
		t.Errorf("an unbounded budget gave %d rows, want the default %d", got, defaultBatchRows)
	}
	if got := batchRowsFor(1<<10, 128, 1000); got != minBatchRows {
		t.Errorf("a tiny budget over many partitions gave %d rows, want the floor %d",
			got, minBatchRows)
	}
	if got := batchRowsFor(1<<40, 2, 100); got != maxBatchRows {
		t.Errorf("an enormous budget gave %d rows, want the ceiling %d", got, maxBatchRows)
	}
	small := batchRowsFor(64<<20, 64, 200)
	large := batchRowsFor(512<<20, 64, 200)
	if !(small < large) {
		t.Errorf("a larger budget gave %d rows against %d for a smaller one", large, small)
	}
}

// Rows have to survive being split across batches on the way out as well as in,
// which a batch size of one row per partition forces at every boundary.
func TestSpillingSurvivesASingleRowBatch(t *testing.T) {
	l, r := bigSides(5_000)

	inMemory := runWith(t, l, r, Left, 1)

	res, err := Execute(l, r, Spec{
		Type: Left, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
		// A budget small enough that batchRowsFor bottoms out at its floor.
		Budget: memory.Budget{Allocated: 4 << 10, Dir: t.TempDir()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Spilled {
		t.Fatal("a 4KiB budget did not spill")
	}
	sameFrame(t, res.Frame, inMemory, "left join at the minimum batch size")
}

// heapDelta is how much the heap grew while build ran, with the result kept
// alive across the second reading.
func heapDelta(build func() any) int64 {
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	keep := build()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(keep)
	if after.HeapAlloc < before.HeapAlloc {
		return 0
	}
	return int64(after.HeapAlloc - before.HeapAlloc)
}

// The per-row constants are measurements, so they have to be checked against
// the thing they measure. The tolerance is wide because a heap reading is not a
// precise instrument; it is narrow enough to catch the failure that mattered,
// which was an estimate wrong by ninety times.
func TestTableCostEstimateMatchesReality(t *testing.T) {
	const n = 1 << 20

	f := frame.NewSized([]frame.Field{{Name: "key", Kind: frame.KindInt}}, n)
	for i := 0; i < n; i++ {
		f.Col(0).Append(frame.Int(int64(i)))
	}
	actual := heapDelta(func() any {
		return newTable(nil, n, bindPacked(f, []int{0}))
	})
	estimate := tableBytes(f, []int{0}, true)
	if ratio := float64(actual) / float64(estimate); ratio < 0.6 || ratio > 1.8 {
		t.Errorf("packed table: estimated %d bytes, measured %d (%.2fx)", estimate, actual, ratio)
	}

	sf := frame.NewSized([]frame.Field{{Name: "key", Kind: frame.KindString}}, n)
	for i := 0; i < n; i++ {
		sf.Col(0).Append(frame.Str("customer-" + strconv.Itoa(i)))
	}
	sActual := heapDelta(func() any {
		return newTable(nil, n, bindString(sf, []int{0}))
	})
	sEstimate := tableBytes(sf, []int{0}, false)
	if ratio := float64(sActual) / float64(sEstimate); ratio < 0.6 || ratio > 1.8 {
		t.Errorf("rendered table: estimated %d bytes, measured %d (%.2fx)", sEstimate, sActual, ratio)
	}
}

// wideSides builds a join whose bytes are all on one side, so the two sizing
// mistakes can be told apart: a wide build side is not a large table, and a
// wide probe side is not something spilling can help with.
func wideSides(rows, leftText, rightText int) (*frame.Frame, *frame.Frame) {
	text := func(name string, n int) []frame.Field {
		f := []frame.Field{{Name: name, Kind: frame.KindInt}}
		for c := 0; c < n; c++ {
			f = append(f, frame.Field{Name: name + "_t" + strconv.Itoa(c), Kind: frame.KindString})
		}
		return f
	}
	l := frame.NewSized(text("key", leftText), rows)
	for i := 0; i < rows; i++ {
		l.Col(0).Append(frame.Int(int64(i)))
		for c := 0; c < leftText; c++ {
			l.Col(1 + c).Append(frame.Str("left-column-value-" + strconv.Itoa(i)))
		}
	}
	r := frame.NewSized(text("key", rightText), rows)
	for i := 0; i < rows; i++ {
		r.Col(0).Append(frame.Int(int64(i)))
		for c := 0; c < rightText; c++ {
			r.Col(1 + c).Append(frame.Str("right-column-value-" + strconv.Itoa(i)))
		}
	}
	return l, r
}

// A hash table holds keys, not rows. A build side that is wide because of
// columns nobody joins on is not a large table, and treating the frame's bytes
// as the table's was what made a join that fitted comfortably spill anyway —
// and then choose the maximum partition count to do it.
func TestAWideBuildSideIsNotMistakenForALargeTable(t *testing.T) {
	const rows = 20_000
	_, wide := wideSides(rows, 0, 24)

	table := tableBytes(wide, []int{0}, true)
	frameBytes := memory.SizeOfFrame(wide)
	if table*10 > frameBytes {
		t.Fatalf("a 25-column build side estimates a %s table against a %s frame; "+
			"the estimate is still tracking row width",
			memory.FormatSize(table), memory.FormatSize(frameBytes))
	}

	// A budget that comfortably holds the table but not the frame must not
	// spill: partitioning divides the table, and the table already fits.
	budget := table * 4
	if budget >= frameBytes {
		t.Fatalf("the fixture is too narrow to tell the two apart")
	}
	narrow := frame.NewSized([]frame.Field{{Name: "key", Kind: frame.KindInt}}, rows)
	for i := 0; i < rows; i++ {
		narrow.Col(0).Append(frame.Int(int64(i)))
	}

	res, err := Execute(narrow, wide, Spec{
		Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
		Budget: memory.Budget{Allocated: budget, Dir: t.TempDir()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Spilled {
		t.Errorf("a join whose table fits in %s spilled over %d partitions",
			memory.FormatSize(budget), res.Partitions)
	}
	if res.Frame.NumRows() != rows {
		t.Errorf("joined %d rows, want %d", res.Frame.NumRows(), rows)
	}
}

// The complement, and the reason the budget needed something to say. When the
// bytes are on the probe side and in the output, the hash table is small, so
// nothing spills and nothing can — but the run holds far more than was asked
// for. Reporting that is the difference between a guarantee and a setting that
// merely appears to have been accepted.
func TestAJoinThatCannotHonourItsBudgetSaysSo(t *testing.T) {
	const rows = 20_000
	wide, _ := wideSides(rows, 24, 0)
	narrow := frame.NewSized([]frame.Field{{Name: "key", Kind: frame.KindInt}}, rows)
	for i := 0; i < rows; i++ {
		narrow.Col(0).Append(frame.Int(int64(i)))
	}

	budget := int64(128 << 10)
	res, err := Execute(wide, narrow, Spec{
		Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
		Budget: memory.Budget{Allocated: budget, Dir: t.TempDir()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Held <= budget {
		t.Fatalf("the fixture holds only %s; it cannot exercise the report",
			memory.FormatSize(res.Held))
	}
	if !res.OverBudget {
		t.Errorf("a join holding %s under a %s budget reported no problem",
			memory.FormatSize(res.Held), memory.FormatSize(budget))
	}

	// And a budget it can honour must not be flagged.
	ok, err := Execute(wide, narrow, Spec{
		Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
		Budget: memory.Budget{Allocated: res.Held * 2, Dir: t.TempDir()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if ok.OverBudget {
		t.Errorf("a join holding %s under a %s budget was flagged",
			memory.FormatSize(ok.Held), memory.FormatSize(res.Held*2))
	}
}
