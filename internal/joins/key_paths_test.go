package joins

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/snook-etl/internal/frame"
	"github.com/xogtatech/snook-etl/internal/memory"
)

// The rule packable() rests on, made executable.
//
// A join has two key representations. The general one renders the key to a
// string; the fast one uses the int64 the column already stores. Which is
// taken is decided from the schema by packable(), so a pipeline's answer would
// depend on the column type it happened to join on if the two ever disagreed.
//
// The condition is that the packed form is one-to-one with the rendered one,
// and today that is argued in a comment above packable(). A comment does not
// fail. This does: it takes sample values of every kind — including the pairs
// each kind is dangerous at — and checks the two notions of equality against
// each other. Any kind where they disagree must not be packable.
//
// The pairs are the point. Every kind here has at least one that a reader
// would have to already know about to test by hand:
//
//	float:     NaN against NaN, and -0.0 against +0.0
//	date:      two instants inside one calendar day
//	decimal:   one number written at two scales, in two columns
//	timestamp: two instants one microsecond apart
type keyProbe struct {
	name string
	// cols are the columns a join might have on either side; a kind whose
	// hazard is between two differently-declared columns needs both.
	cols []*frame.Column
}

func col(f frame.Field, vals ...frame.Value) *frame.Column {
	c := frame.NewColumnFor(f, len(vals))
	for _, v := range vals {
		c.Append(v)
	}
	return c
}

func keyProbes() []keyProbe {
	day := time.Date(2026, 5, 4, 0, 0, 0, 0, time.UTC)
	return []keyProbe{
		{"int", []*frame.Column{col(frame.Field{Kind: frame.KindInt},
			frame.Int(0), frame.Int(1), frame.Int(-1), frame.Int(math.MaxInt64))}},
		{"bool", []*frame.Column{col(frame.Field{Kind: frame.KindBool},
			frame.Bool(false), frame.Bool(true))}},
		{"timestamp", []*frame.Column{col(frame.Field{Kind: frame.KindTimestamp},
			frame.Time(day), frame.Time(day.Add(time.Microsecond)), frame.Time(day.Add(24*time.Hour)))}},
		// Two NaNs with different payloads. Both render as "NaN" and neither
		// bit pattern equals the other, which is the whole reason float is
		// kept off the fast path — and it needs two *different* NaNs to show:
		// math.NaN() twice is one bit pattern and agrees with itself.
		{"float", []*frame.Column{col(frame.Field{Kind: frame.KindFloat},
			frame.Float(0), frame.Float(math.Copysign(0, -1)), frame.Float(1.5),
			frame.Float(math.Float64frombits(0x7FF8000000000001)),
			frame.Float(math.Float64frombits(0x7FF8000000000002)))}},
		{"date", []*frame.Column{col(frame.Field{Kind: frame.KindDate},
			frame.Date(day), frame.Date(day.Add(13*time.Hour)), frame.Date(day.Add(48*time.Hour)))}},
		{"string", []*frame.Column{col(frame.Field{Kind: frame.KindString},
			frame.Str(""), frame.Str("a"), frame.Str("b"))}},
		// One rate at scale 4 and the same rate at scale 2 — the shape of a
		// real estate where two systems declared one column differently. The
		// rendered key reduces both to the same bytes; the stored integers are
		// 10000 and 100.
		{"decimal", []*frame.Column{
			col(frame.DecimalField("k", 9, 4), frame.Decimal(10000, 4), frame.Decimal(15000, 4)),
			col(frame.DecimalField("k", 9, 2), frame.Decimal(100, 2), frame.Decimal(150, 2)),
		}},
	}
}

func renderedKey(t *testing.T, c *frame.Column, row int) string {
	t.Helper()
	var b strings.Builder
	if !c.WriteKey(&b, row) {
		t.Fatalf("row %d produced no key", row)
	}

	return b.String()
}

func TestPackableOnlyAdmitsKindsWherePackedAndRenderedAgree(t *testing.T) {
	for _, probe := range keyProbes() {
		type point struct {
			c   *frame.Column
			row int
		}
		var points []point
		for _, c := range probe.cols {
			for i := 0; i < c.Len(); i++ {
				points = append(points, point{c, i})
			}
		}

		agree := true
		for _, a := range points {
			for _, b := range points {
				ap, aok := a.c.Packed(a.row)
				bp, bok := b.c.Packed(b.row)
				byPacked := aok && bok && ap == bp
				byRendered := renderedKey(t, a.c, a.row) == renderedKey(t, b.c, b.row)
				if byPacked != byRendered {
					agree = false
					t.Logf("%s: %s and %s — packed says equal=%v, the rendered key says equal=%v",
						probe.name, a.c.At(a.row).String(), b.c.At(b.row).String(), byPacked, byRendered)
				}
			}
		}

		// Every column of a kind answers the same way, so asking the first is
		// asking the kind.
		packed := packable(probe.cols[0])
		if packed && !agree {
			t.Errorf("%s is packable and its packed form is not its key: a join on it would find "+
				"different matches on the fast path than on the general one", probe.name)
		}
		if !packed && agree {
			t.Logf("%s is not packable though its packed form would do; correct but slower, "+
				"and worth knowing if the fast path is ever widened", probe.name)
		}
	}
}

// And the paths themselves, for every kind a key can be — not decimal alone.
//
// The resident hash join, the grace join that partitions to disk, and the same
// work over four workers are different code. They agree by construction today
// because all three derive their key from one binder, which is a property of
// how the package is arranged rather than something the compiler holds; the
// day a path grows its own key derivation this is what says so.
func keyedSides(t *testing.T, kind string, rows int) (*frame.Frame, *frame.Frame) {
	t.Helper()
	var keyField frame.Field
	value := func(i int) frame.Value { return frame.Int(int64(i)) }
	switch kind {
	case "int":
		keyField = frame.Field{Name: "key", Kind: frame.KindInt}
	case "string":
		keyField = frame.Field{Name: "key", Kind: frame.KindString}
		value = func(i int) frame.Value { return frame.Str(strings.Repeat("k", 1+i%7) + itoa(i)) }
	case "float":
		keyField = frame.Field{Name: "key", Kind: frame.KindFloat}
		value = func(i int) frame.Value { return frame.Float(float64(i) + 0.5) }
	case "bool":
		keyField = frame.Field{Name: "key", Kind: frame.KindBool}
		value = func(i int) frame.Value { return frame.Bool(i%2 == 0) }
	case "date":
		keyField = frame.Field{Name: "key", Kind: frame.KindDate}
		value = func(i int) frame.Value {
			return frame.Date(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, i%400))
		}
	case "timestamp":
		keyField = frame.Field{Name: "key", Kind: frame.KindTimestamp}
		value = func(i int) frame.Value {
			return frame.Time(time.UnixMicro(int64(i) * 1_000_003).UTC())
		}
	default:
		t.Fatalf("no fixture for %s", kind)
	}

	left := frame.New([]frame.Field{keyField, {Name: "filler", Kind: frame.KindString}})
	right := frame.New([]frame.Field{keyField, {Name: "label", Kind: frame.KindString}})
	lrows := make([][]frame.Value, 0, rows)
	rrows := make([][]frame.Value, 0, rows)
	for i := 0; i < rows; i++ {
		// A null every so often on each side: nulls decide what an inner join
		// leaves out and what an anti join keeps, and they travel through the
		// spill encoding like any other cell.
		k := value(i)
		if i%97 == 0 {
			k = frame.NullOf(keyField.Kind)
		}
		lrows = append(lrows, []frame.Value{k,
			frame.Str("padding-" + itoa(i) + "-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")})
		rrows = append(rrows, []frame.Value{value(i), frame.Str("label-" + itoa(i))})
	}
	mustSet(left, lrows)
	mustSet(right, rrows)

	return left, right
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	n := len(b)
	for i > 0 {
		n--
		b[n] = byte('0' + i%10)
		i /= 10
	}

	return string(b[n:])
}

func TestEveryKeyKindAgreesAcrossExecutionPaths(t *testing.T) {
	// Enough rows that the padded build side is comfortably past the 96KiB
	// budget below and the grace join really partitions to disk — spillWith
	// fails the test if it did not — and no more than that. Twenty-four
	// combinations run here, and a sweep nobody waits for is a sweep nobody
	// runs.
	const rows = 4_000
	for _, kind := range []string{"int", "string", "float", "bool", "date", "timestamp"} {
		for _, typ := range []Type{Inner, Left, Semi, Anti} {
			left, right := keyedSides(t, kind, rows)
			resident, err := Execute(left, right, Spec{
				Type: typ, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
			})
			if err != nil {
				t.Fatalf("%s %s resident: %v", kind, typ, err)
			}
			if resident.Spilled {
				t.Fatalf("%s %s: the unbudgeted join spilled", kind, typ)
			}
			if resident.Frame.NumRows() == 0 {
				t.Fatalf("%s %s: the resident join produced nothing; the fixture proves nothing", kind, typ)
			}

			sl, sr := keyedSides(t, kind, rows)
			sameFrame(t, spillWith(t, sl, sr, typ, 96<<10), resident.Frame,
				kind+" "+string(typ)+" spilled vs resident")

			pl, pr := keyedSides(t, kind, rows)
			parallel, err := Execute(pl, pr, Spec{
				Type: typ, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 4,
				Budget: memory.Budget{Allocated: 96 << 10, Dir: t.TempDir()},
			})
			if err != nil {
				t.Fatalf("%s %s parallel: %v", kind, typ, err)
			}
			sameFrame(t, parallel.Frame, resident.Frame, kind+" "+string(typ)+" four workers vs resident")
		}
	}
}
