package targets

import (
	"context"
	"fmt"
	"sort"
	"testing"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// sinkRows is every row of the sink's table as text, sorted.
func sinkRows(t *testing.T, s *CDCSink) []string {
	t.Helper()
	if err := s.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	f, err := sources.ScanTable(context.Background(), s.Table(), iceberg.AlwaysTrue{})
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for r := range f.NumRows() {
		out = append(out, fmt.Sprint(f.Row(r)))
	}
	sort.Strings(out)
	return out
}

// A batch applied a frame at a time leaves the table the batch applied whole
// leaves, in one snapshot with the offset, in every load and encoding.
func TestAStreamedBatchIsTheBatch(t *testing.T) {
	hist := contract.Target{Block: "b", Format: "iceberg", Catalog: "lake", Table: "cdc.people", Load: contract.Load{
		Mode: "scd2", Keys: []string{"id"}, TrackedColumns: []string{"name"}, EffectiveFrom: "_cdc_ts", DeletedFlag: "is_deleted",
		Deletes: &contract.Deletes{DetectedBy: "operation", OperationColumn: "_cdc_op", Codes: []string{"D"}},
	}}
	histMoR := hist
	histMoR.Load.Strategy = "merge-on-read"
	first := []chg{{1, "ann", "I"}, {2, "bob", "I"}, {3, "cy", "I"}, {4, "dee", "I"}}
	parts := [][]chg{{{1, "ANN", "U"}, {5, "eve", "I"}}, {{2, "", "D"}}, {}, {{6, "", "D"}, {7, "gil", "I"}, {3, "cy", "U"}}}
	onlyDeletes := [][]chg{{{2, "", "D"}}, {{3, "", "D"}}}
	missing := [][]chg{{{90, "", "D"}}, {{91, "", "D"}}}
	for name, tg := range map[string]contract.Target{
		"cow": replaceTarget("copy-on-write", "hard"), "mor": replaceTarget("merge-on-read", "hard"),
		"cow soft": replaceTarget("copy-on-write", "soft"), "mor soft": replaceTarget("merge-on-read", "soft"),
		"scd2": hist, "scd2 mor": histMoR,
	} {
		for what, batch := range map[string][][]chg{"mixed": parts, "only deletes": onlyDeletes, "deletes of missing keys": missing} {
			for _, truncated := range []bool{false, true} {
				for _, slow := range []bool{false, true} { // slow: through iceberg-go's writer
					if truncated && tg.Load.Mode == "scd2" {
						continue // refused, whichever way it comes
					}
					t.Run(fmt.Sprintf("%s/%s/truncated=%v/slow=%v", name, what, truncated, slow), func(t *testing.T) {
						if slow {
							t.Setenv("ARTIO_ICEBERG_FASTWRITE", "0")
						}
						ctx := context.Background()
						open := func() *CDCSink {
							s, err := OpenCDCSink(ctx, cdcCatalog(t), tg, "people", sinkFields)
							if err != nil {
								t.Fatal(err)
							}
							if _, err := s.Apply(ctx, batchFrame(t, first...), false, tpos(1)); err != nil {
								t.Fatal(err)
							}
							return s
						}
						whole, streamed := open(), open()
						// The same rows with the same times: parts of one frame.
						var all []chg
						for _, p := range batch {
							all = append(all, p...)
						}
						f := batchFrame(t, all...)
						if _, err := whole.Apply(ctx, f, truncated, tpos(2)); err != nil {
							t.Fatal(err)
						}
						_, err := streamed.ApplyStream(ctx, sinkFields, func(yield func(*frame.Frame, error) bool) {
							at := 0
							for _, p := range batch {
								one := frame.New(sinkFields)
								for range p {
									one.AppendCells(0, f, at, nil)
									at++
								}
								if !yield(one, nil) {
									return
								}
							}
						}, truncated, tpos(2), memory.Budget{Allocated: 1 << 30, Dir: t.TempDir()})
						if err != nil {
							t.Fatal(err)
						}
						want, got := sinkRows(t, whole), sinkRows(t, streamed)
						if fmt.Sprint(got) != fmt.Sprint(want) {
							t.Errorf("streamed %v\nwhole    %v", got, want)
						}
						if o, ok, err := streamed.Offset(); err != nil || !ok || o.Compare(tpos(2)) != 0 {
							t.Errorf("offset = %v %v %v", o, ok, err)
						}
					})
				}
			}
		}
	}
}

// Keys that do not fit the budget are refused before anything is committed.
func TestAStreamedBatchWhoseKeysDoNotFitIsRefused(t *testing.T) {
	ctx := context.Background()
	s, err := OpenCDCSink(ctx, cdcCatalog(t), replaceTarget("copy-on-write", "hard"), "people", sinkFields)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply(ctx, batchFrame(t, chg{1, "ann", "I"}), false, tpos(1)); err != nil {
		t.Fatal(err)
	}
	many := make([]chg, 5000)
	for i := range many {
		many[i] = chg{int64(i), "x", "U"}
	}
	_, err = s.ApplyStream(ctx, sinkFields, frameStream(batchFrame(t, many...), 1000), false, tpos(2), memory.Budget{Allocated: 256 << 10, Dir: t.TempDir()})
	if err == nil || !contains(err.Error(), "MEMORY_BUDGET_EXCEEDED") || !contains(err.Error(), "merge-on-read") {
		t.Fatalf("err = %v", err)
	}
	if got := table(t, s); !same(got, map[int64]string{1: "ann"}) {
		t.Errorf("the refused batch left %d rows", len(got))
	}
	if o, _, _ := s.Offset(); o.Compare(tpos(1)) != 0 {
		t.Errorf("the refused batch moved the offset to %v", o)
	}
}
