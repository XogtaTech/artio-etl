package joins

import (
	"fmt"
	"testing"

	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/memory"
)

// A decimal join must give the same answer whichever way it is executed.
//
// Changing a memory budget or a worker count is an operational decision. If it
// changes a total, it is a business decision that nobody made. The paths here
// are genuinely different code: the resident hash join, the grace join that
// partitions to disk, and the sharded join that co-partitions both sides — and
// a spilled join assigns rows to partitions *before* it matches them, so
// partitioning and matching have to agree on what equal means. Reasoning says
// they do, because all three derive their key from Column.WriteKey. Reasoning
// is what missed five sites in this same type today.
func decimalSides(t *testing.T, rows int) (*frame.Frame, *frame.Frame) {
	t.Helper()
	left := frame.New([]frame.Field{
		frame.DecimalField("key", 9, 4),
		frame.DecimalField("amount", 11, 2),
		{Name: "filler", Kind: frame.KindString},
	})
	right := frame.New([]frame.Field{
		frame.DecimalField("key", 9, 2),
		{Name: "label", Kind: frame.KindString},
	})

	lrows := make([][]frame.Value, 0, rows)
	rrows := make([][]frame.Value, 0, rows)
	for i := 0; i < rows; i++ {
		// The left key is at scale 4, the right at scale 2: the same numbers
		// written two ways, which is what a real estate looks like when two
		// systems declared the same rate differently.
		lrows = append(lrows, []frame.Value{
			frame.Decimal(int64(i)*10000, 4),
			frame.Decimal(int64(i), 2),
			frame.Str(fmt.Sprintf("padding-%06d-%s", i, "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")),
		})
		rrows = append(rrows, []frame.Value{
			frame.Decimal(int64(i)*100, 2),
			frame.Str(fmt.Sprintf("label-%06d", i)),
		})
	}
	mustSet(left, lrows)
	mustSet(right, rrows)

	return left, right
}

func TestADecimalJoinAgreesAcrossExecutionPaths(t *testing.T) {
	const rows = 20_000

	// Inner, Left, Semi and Anti are the types with more than one execution
	// path — canParallelise names them, and canSpill follows it. Full and
	// Right have a single resident implementation by design, so there is
	// nothing to compare them against and asking them to spill would be
	// asserting something the engine does not claim.
	for _, typ := range []Type{Inner, Left, Semi, Anti} {
		left, right := decimalSides(t, rows)
		resident, err := Execute(left, right, Spec{
			Type: typ, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
		})
		if err != nil {
			t.Fatalf("%s resident: %v", typ, err)
		}
		if resident.Spilled {
			t.Fatalf("%s: the unbudgeted join spilled; it is not the resident path", typ)
		}
		if typ != Anti && resident.Frame.NumRows() == 0 {
			t.Fatalf("%s: the resident join matched nothing — the scales did not meet", typ)
		}

		// The same join under a budget small enough to force disk.
		spilledLeft, spilledRight := decimalSides(t, rows)
		spilled := spillWith(t, spilledLeft, spilledRight, typ, 96<<10)
		sameFrame(t, spilled, resident.Frame, fmt.Sprintf("%s spilled vs resident", typ))

		// And with more than one worker, which is a different scheduling of
		// the same work.
		parLeft, parRight := decimalSides(t, rows)
		parallel, err := Execute(parLeft, parRight, Spec{
			Type: typ, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 4,
			Budget: memory.Budget{Allocated: 96 << 10, Dir: t.TempDir()},
		})
		if err != nil {
			t.Fatalf("%s parallel: %v", typ, err)
		}
		sameFrame(t, parallel.Frame, resident.Frame, fmt.Sprintf("%s four workers vs resident", typ))
	}
}

// The sums have to agree too, not just the row sets: a join that matched the
// right rows and carried the wrong scale through would pass a row-count
// comparison and still report the wrong money.
func TestADecimalJoinCarriesTheSameTotalWhicheverPathItTakes(t *testing.T) {
	const rows = 20_000
	total := func(f *frame.Frame) string {
		col := f.Col(f.Index("amount"))
		var sum int64
		for i := 0; i < f.NumRows(); i++ {
			if v := col.At(i); !v.Null {
				sum += v.I
			}
		}

		return frame.Decimal(sum, 2).String()
	}

	left, right := decimalSides(t, rows)
	resident, err := Execute(left, right, Spec{
		Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	want := total(resident.Frame)

	spilledLeft, spilledRight := decimalSides(t, rows)
	got := total(spillWith(t, spilledLeft, spilledRight, Inner, 96<<10))
	if got != want {
		t.Fatalf("the spilled join totalled %s, the resident one %s", got, want)
	}
	// A total of zero would make this test vacuous.
	if want == "0.00" {
		t.Fatal("the fixture summed to nothing; the comparison proves nothing")
	}
}
