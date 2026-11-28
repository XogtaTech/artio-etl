package sources

import (
	"errors"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/predicate"
)

func engineExprs(t *testing.T, texts ...string) []*predicate.Expr {
	t.Helper()
	var out []*predicate.Expr
	for _, s := range texts {
		e, err := predicate.Compile(s)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, e.ConjunctExprs()...)
	}
	return out
}

func readFrame(t *testing.T, cats Catalogs, cols []contract.Column, opt ReadOptions) (*frame.Frame, error) {
	t.Helper()
	s, err := Open(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "fast.t"}, cols, nil, cats, opt)
	if err != nil {
		return nil, err
	}
	return frame.Collect(s.Batches)
}

func frameLines(f *frame.Frame) []string {
	if f == nil {
		return nil
	}
	var out []string
	row := make([]frame.Value, f.NumCols())
	for r := 0; r < f.NumRows(); r++ {
		f.RowInto(r, row)
		var sb strings.Builder
		for _, v := range row {
			if v.Null {
				sb.WriteString("<null>|")
			} else {
				sb.WriteString(v.String() + "|")
			}
		}
		out = append(out, sb.String())
	}
	return out
}

// The conjuncts only the engine can state (CASE, arithmetic, IS DISTINCT FROM,
// RLIKE), handed to the scan next to the pushed ones, are evaluated in its
// selection pass: the rows that come out are the rows the same conjuncts keep
// when they run on the scan's output, in the same order, at every survival
// rate, and the columns no conjunct reads are still decoded late, for the
// survivors alone.
func TestEngineFiltersFusedIntoTheScanKeepTheSameRows(t *testing.T) {
	cats := fastFixture(t)
	cols := []contract.Column{
		{Name: "id", Type: "bigint", Keep: true}, {Name: "grp", Type: "bigint", Keep: true},
		{Name: "name", Type: "string", Keep: true}, {Name: "score", Type: "double", Keep: true},
		{Name: "tags", Type: "array<string>", Keep: true}, {Name: "at", Type: "timestamp", Keep: true},
		{Name: "n32", Type: "int", Keep: true},
	}
	cases := []struct {
		name    string
		pushed  []string
		engine  []string
		wantAll bool
		wantNil bool
	}{
		{"0 percent", []string{"id >= 0"}, []string{"CASE WHEN id < 0 THEN 1 ELSE 0 END = 1", "score IS DISTINCT FROM 1.5"}, false, true},
		{"2 percent scattered", []string{"id >= 0"}, []string{"(id * 1) % 50 = 7", "name RLIKE '^name-[0-9]+$'"}, false, false},
		{"50 percent alternating", []string{"grp IS NOT NULL OR grp IS NULL"}, []string{"(id % 2) = 0"}, false, false},
		{"mixed engine conjuncts", []string{"id >= 100", "score > 1"}, []string{
			"CASE WHEN grp IS NULL THEN 0 WHEN grp < 3 THEN 1 ELSE 2 END <> 1", "score IS DISTINCT FROM 1.5",
			"(id * grp) % 3 = 0", "name RLIKE '^name-[0-9]*[1-8]$'"}, false, false},
		{"100 percent", []string{"id >= 0"}, []string{"CASE WHEN id >= 0 THEN 1 ELSE 0 END = 1"}, true, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			// reference: the scan with the pushed filters alone, the engine conjuncts
			// applied to what it returns
			ref, err := readFrame(t, cats, cols, ReadOptions{Filters: c.pushed})
			if err != nil {
				t.Fatal(err)
			}
			index := map[string]int{}
			for i, f := range ref.Fields {
				index[f.Name] = i
			}
			want, err := predicate.KeepRows(ref, engineExprs(t, c.engine...), index)
			if err != nil {
				t.Fatal(err)
			}
			before := lateBatches.Load()
			got, err := readFrame(t, cats, cols, ReadOptions{Filters: c.pushed, EngineFilters: engineExprs(t, c.engine...)})
			if err != nil {
				t.Fatal(err)
			}
			if c.wantNil && got != nil && got.NumRows() != 0 {
				t.Fatalf("kept %d rows, want none", got.NumRows())
			}
			if !c.wantNil && (got == nil || got.NumRows() == 0) {
				t.Fatal("kept nothing, so agreeing proves nothing")
			}
			if c.wantAll && got.NumRows() != ref.NumRows() {
				t.Fatalf("kept %d of %d rows, want all", got.NumRows(), ref.NumRows())
			}
			if !c.wantAll && !c.wantNil && got.NumRows() >= ref.NumRows() {
				t.Fatalf("kept every row (%d), the case is about a selective filter", got.NumRows())
			}
			a, b := frameLines(got), frameLines(want)
			if len(a) != len(b) {
				t.Fatalf("fused scan kept %d rows, the scan then the conjuncts %d", len(a), len(b))
			}
			for i := range a {
				if a[i] != b[i] {
					t.Fatalf("row %d differs:\n fused %s\n ref   %s", i, a[i], b[i])
				}
			}
			if !c.wantAll && lateBatches.Load() == before {
				t.Fatal("no batch took the late path: tags, at and n32 should be decoded for the survivors")
			}
		})
	}
}

// A conjunct that raises, fused into the scan, raises the typed error the same
// conjunct raises when it runs after the scan; and when a pushed filter removes
// every row it would raise on, neither raises.
func TestEngineFilterThatRaisesRaisesTheSameTypedError(t *testing.T) {
	cats := fastFixture(t)
	cols := []contract.Column{
		{Name: "id", Type: "bigint", Keep: true}, {Name: "grp", Type: "bigint", Keep: true},
		{Name: "score", Type: "double", Keep: true},
	}
	raising := "10 / (id % 5 - 3) > 0" // id % 5 = 3 divides by zero
	ref, err := readFrame(t, cats, cols, ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	index := map[string]int{"id": 0, "grp": 1, "score": 2}
	_, wantErr := predicate.KeepRows(ref, engineExprs(t, raising), index)
	var want *predicate.EvalError
	if !errors.As(wantErr, &want) || want.Code != "DIVIDE_BY_ZERO" {
		t.Fatalf("the unfused conjunct should raise DIVIDE_BY_ZERO, got %v", wantErr)
	}
	_, gotErr := readFrame(t, cats, cols, ReadOptions{EngineFilters: engineExprs(t, raising)})
	var got *predicate.EvalError
	if !errors.As(gotErr, &got) {
		t.Fatalf("the fused conjunct raised no typed error: %v", gotErr)
	}
	if got.Code != want.Code || got.Detail != want.Detail || got.Expr != want.Expr {
		t.Fatalf("fused raised %+v, unfused %+v", got, want)
	}

	// the filter ahead of it removes the rows it would raise on
	spared := ReadOptions{Filters: []string{"id % 5 <> 3"}, EngineFilters: engineExprs(t, raising)}
	f, err := readFrame(t, cats, cols, spared)
	if err != nil {
		t.Fatalf("raised although id %% 5 <> 3 removes the rows it raises on: %v", err)
	}
	refSpared, err := readFrame(t, cats, cols, ReadOptions{Filters: []string{"id % 5 <> 3"}})
	if err != nil {
		t.Fatal(err)
	}
	wantRows, err := predicate.KeepRows(refSpared, engineExprs(t, raising), index)
	if err != nil {
		t.Fatal(err)
	}
	if f == nil || len(frameLines(f)) != len(frameLines(wantRows)) || f.NumRows() == 0 {
		t.Fatalf("spared run kept %v rows, the reference %d", f, wantRows.NumRows())
	}
}
