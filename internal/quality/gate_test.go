package quality

import (
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/xogtatech/snook-etl/internal/frame"
)

func gateInput(n int) *frame.Frame {
	f := frame.New([]frame.Field{
		{Name: "id", Kind: frame.KindInt},
		{Name: "email", Kind: frame.KindString},
		{Name: "region", Kind: frame.KindString},
		{Name: "score", Kind: frame.KindFloat},
	})
	for i := 0; i < n; i++ {
		email := frame.Str(fmt.Sprintf("u%d@x.io", i))
		if i%7 == 0 {
			email = frame.NullOf(frame.KindString)
		}
		region := frame.Str([]string{"US", "EU", "APAC", "ZZ"}[i%4])
		score := frame.Float(float64(i % 50))
		if i%11 == 0 {
			score = frame.Float(500)
		}
		_ = f.Append([]frame.Value{frame.Int(int64(i)), email, region, score})
	}
	return f
}

// The streaming gate must say what Apply says: the same rows on each side in
// the same order, the same evidence and the same report, however the input is
// cut and however many goroutines split the pieces.
func TestGateAgreesWithApplyAtAwkwardCuts(t *testing.T) {
	min, max := 0.0, 100.0
	spec := &Spec{OnFailure: "quarantine", Columns: []ColumnRule{
		{Column: "email", Kind: "notNull"},
		{Column: "region", Kind: "inSet", Values: []any{"US", "EU", "APAC"}},
		{Column: "score", Kind: "between", Minimum: &min, Maximum: &max, Tolerance: 0.05},
	}}
	in := gateInput(1000)
	now := time.Unix(1700000000, 0).UTC()
	want, err := Apply(in, spec, "n", "r", now)
	if err != nil {
		t.Fatal(err)
	}
	if !Streamable(spec) {
		t.Fatal("spec should stream")
	}
	for _, cuts := range [][]int{{1000}, {1, 999}, {7, 64, 65, 3, 861}, {63, 1, 64, 1, 1, 870}} {
		g, err := NewGate(in.Fields, spec, "n", "r", now)
		if err != nil {
			t.Fatal(err)
		}
		type piece struct{ pass, rej *frame.Frame }
		pieces := make([]piece, len(cuts))
		var wg sync.WaitGroup
		lo := 0
		for i, c := range cuts {
			wg.Add(1)
			go func(i, lo, hi int) {
				defer wg.Done()
				p, r := g.Split(in.Slice(lo, hi))
				pieces[i] = piece{p, r}
			}(i, lo, lo+c)
			lo += c
		}
		wg.Wait()
		var pass, rej [][]frame.Value
		for _, p := range pieces {
			for _, side := range []struct {
				f   *frame.Frame
				out *[][]frame.Value
			}{{p.pass, &pass}, {p.rej, &rej}} {
				if side.f == nil {
					continue
				}
				for _, row := range side.f.Rows() {
					*side.out = append(*side.out, append([]frame.Value(nil), row...))
				}
			}
		}
		rows := func(f *frame.Frame) [][]frame.Value {
			var out [][]frame.Value
			for _, r := range f.Rows() {
				out = append(out, append([]frame.Value(nil), r...))
			}
			return out
		}
		if !reflect.DeepEqual(pass, rows(want.Passing)) {
			t.Errorf("cuts %v: passing rows differ", cuts)
		}
		if !reflect.DeepEqual(rej, rows(want.Rejected)) {
			t.Errorf("cuts %v: rejected rows differ", cuts)
		}
		if !reflect.DeepEqual(g.Violations(), want.Violations) {
			t.Errorf("cuts %v: violations %v, want %v", cuts, g.Violations(), want.Violations)
		}
		if g.Total() != 1000 {
			t.Errorf("total %d", g.Total())
		}
	}
}

func TestGateRefusesWhatNeedsTheWholeFrame(t *testing.T) {
	for _, s := range []*Spec{
		{Columns: []ColumnRule{{Column: "id", Kind: "unique"}}},
		{Rows: []RowRule{{RuleName: "r", Expression: "id > 0"}}},
		{Columns: []ColumnRule{{Column: "id", Kind: "notNull"}, {Column: "id", Kind: "notNull"}}},
	} {
		if Streamable(s) {
			t.Errorf("%+v should not stream", s)
		}
	}
	if _, err := NewGate(gateInput(1).Fields, &Spec{Columns: []ColumnRule{{Column: "nope", Kind: "notNull"}}}, "n", "r", time.Now()); err == nil {
		t.Error("an unknown column is refused up front")
	}
}
