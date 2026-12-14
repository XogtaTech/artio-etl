package runner

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/plan"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// A filter after a block that has a part only the engine can state (CASE,
// arithmetic, IS DISTINCT FROM, RLIKE) hands that part to the block's scan, so
// a reader that selects before it materialises evaluates it there. The
// planner routes it exactly where it routes the part that can be written as
// source text, with the same conditions, and not at all where dropping rows
// early would change an answer.
func TestEngineOnlyConjunctsAreRoutedToTheScan(t *testing.T) {
	d := fnFilterHeavy(100000)
	pl, err := plan.Build(d, false)
	if err != nil {
		t.Fatal(err)
	}
	// Every conjunct of the downstream filter went into the scan, and the
	// scan evaluates them exactly, so the node is told not to ask them again.
	if a := pl.ScanApplied["df_filtered"]; len(a) != len(d.Pipeline.Joins[0].Filters) || slices.Contains(a, false) {
		t.Errorf("scanApplied[df_filtered] = %v, want every filter marked applied", a)
	}
	if got := len(pl.EngineOnly["df_events"]); got != 4 {
		t.Fatalf("engine-only conjuncts routed to the scan = %d, want 4 (RLIKE, CASE, IS DISTINCT FROM, arithmetic)", got)
	}
	if got := len(pl.Pushed["df_events"]); got != 3 {
		t.Fatalf("source-text conjuncts routed = %d, want 3 (the OR of LIKEs, IN, BETWEEN)", got)
	}

	// not through a quality gate (it counts rejects), a limit (it keeps the
	// first rows), or a window (it answers about the peers a filter removes)
	for _, tc := range []struct {
		name   string
		mutate func(*contract.Block)
	}{
		{"limit", func(b *contract.Block) { n := 10; b.Limit = &n }},
	} {
		d := fnFilterHeavy(100000)
		tc.mutate(&d.Pipeline.Blocks[0])
		pl, err := plan.Build(d, false)
		if err != nil {
			t.Fatal(err)
		}
		if got := len(pl.EngineOnly["df_events"]); got != 0 {
			t.Errorf("%s: %d conjuncts were routed to the scan", tc.name, got)
		}
	}
	d = fnFilterHeavy(100000)
	d.Pipeline.Blocks[0].Quality = gapsQuality().Pipeline.Blocks[0].Quality
	if pl, err = plan.Build(d, false); err != nil {
		t.Fatal(err)
	}
	if got := len(pl.EngineOnly["df_events"]); got != 0 {
		t.Errorf("gate: %d conjuncts were routed to the scan", got)
	}

	// nor over a column exposed under an alias: the scan resolves names
	// against the source's own columns first, so the name could mean another
	d = fnFilterHeavy(100000)
	d.Pipeline.Blocks[0].Columns = append(d.Pipeline.Blocks[0].Columns,
		contract.Column{Name: "email", Alias: "mail", Type: "string", Keep: true})
	d.Pipeline.Joins[0].Filters = []string{"CASE WHEN mail IS NULL THEN 0 ELSE 1 END = 1"}
	if pl, err = plan.Build(d, false); err != nil {
		t.Fatal(err)
	}
	if got := len(pl.EngineOnly["df_events"]); got != 0 {
		t.Errorf("aliased column: %d conjuncts were routed to the scan", got)
	}

	// a conjunct over a computed column cannot be asked of the source
	d = fnFilterHeavy(100000)
	d.Pipeline.Joins[0].Filters = []string{"CASE WHEN month > 3 THEN 1 ELSE 0 END = 1", "(amount_cents * qty) % 3 = 0"}
	if pl, err = plan.Build(d, false); err != nil {
		t.Fatal(err)
	}
	if got := len(pl.EngineOnly["df_events"]); got != 1 {
		t.Errorf("engine-only conjuncts routed = %d, want 1 (the one over plain columns)", got)
	}
}

// Fused into the scan or run after it, the filter-heavy pipeline writes the
// same rows, at every survival rate.
func TestFusedFilterHeavyWritesTheSameRows(t *testing.T) {
	dir := t.TempDir()
	lake := filepath.Join(dir, "lake")
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: lake, Access: "readwrite"}}
	if err := os.MkdirAll(lake, 0o755); err != nil {
		t.Fatal(err)
	}
	const n = 100000
	writeFnTables(t, cats, n)
	variants := []struct {
		name   string
		filter []string
		rows   func(int) bool
	}{
		{"as benchmarked (about 2 percent)", nil, func(r int) bool { return r > 0 && r < n/10 }},
		{"0 percent", []string{"CASE WHEN qty < 0 THEN 1 ELSE 0 END = 1"}, func(r int) bool { return r == 0 }},
		{"half", []string{"(qty % 2) = 0", "discount IS DISTINCT FROM 7.5"}, func(r int) bool { return r > n/10 }},
		{"everything the block's filters keep", []string{"CASE WHEN qty >= 0 THEN 1 ELSE 0 END = 1", "(qty * 1) % 1 = 0"}, func(r int) bool { return r > n/10 }},
	}
	for _, v := range variants {
		t.Run(v.name, func(t *testing.T) {
			read := func(fuse bool) (map[string][]string, int) {
				prev := plan.FuseEngineFilters
				plan.FuseEngineFilters = fuse
				defer func() { plan.FuseEngineFilters = prev }()
				d := fnFilterHeavy(n)
				if v.filter != nil {
					d.Pipeline.Joins[0].Filters = v.filter
				}
				out := filepath.Join(dir, fmt.Sprintf("out-%v-%s", fuse, strings.ReplaceAll(v.name, " ", "_")))
				res, err := Run(d, Options{Catalogs: cats, Warehouse: out, Format: "parquet"})
				if err != nil {
					t.Fatal(err)
				}
				if res.Status != "succeeded" {
					t.Fatalf("status=%s failure=%+v", res.Status, res.Failure)
				}
				var files []string
				rows := 0
				for _, w := range res.Targets {
					files = append(files, w.Files...)
					rows += w.RowCount
				}
				return readParquetColumns(t, files), rows
			}
			want, wantRows := read(false)
			got, gotRows := read(true)
			if !v.rows(wantRows) {
				t.Fatalf("the unfused run wrote %d rows, outside what the case is about", wantRows)
			}
			if gotRows != wantRows {
				t.Fatalf("fused wrote %d rows, unfused %d", gotRows, wantRows)
			}
			for col, cells := range want {
				g := append([]string(nil), got[col]...)
				w := append([]string(nil), cells...)
				sort.Strings(g)
				sort.Strings(w)
				if strings.Join(g, "\x00") != strings.Join(w, "\x00") {
					t.Fatalf("column %s differs between the fused and unfused runs", col)
				}
			}
			if len(got) != len(want) {
				t.Fatalf("columns: fused %d, unfused %d", len(got), len(want))
			}
		})
	}
}
