package joins

import (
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
		if got.Fields[i] != want.Fields[i] {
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

func TestChoosePartsScalesWithTheBuildSide(t *testing.T) {
	cases := []struct {
		name             string
		build, budget    int64
		wantAtLeast, cap int
	}{
		{"unbounded budget never partitions", 1 << 30, 0, 1, 1},
		{"a build side ten times the budget needs many", 10 << 20, 1 << 20, 20, maxParts},
		{"an enormous build side is capped", 1 << 40, 1 << 20, maxParts, maxParts},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := chooseParts(c.build, c.budget)
			if got < c.wantAtLeast || got > c.cap {
				t.Fatalf("chooseParts(%d, %d) = %d, want between %d and %d",
					c.build, c.budget, got, c.wantAtLeast, c.cap)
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
