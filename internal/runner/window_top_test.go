package runner

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/execute"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/predicate"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// A block of row_number whose reader keeps the first few of each partition is
// answered for those rows alone, and hands on what the full plan would have:
// the same rows with the same numbers, in the same order when the block keeps
// its input order, whether it is read once or twice, whatever else the reader
// asks. A filter that does not bound the number, or bounds it too loosely to
// save anything, is answered in full.
func TestAWindowBlockNumbersOnlyTheRowsItsReaderKeeps(t *testing.T) {
	const n = 30_000
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: filepath.Join(t.TempDir(), "lake"), Access: "readwrite"}}
	if err := os.MkdirAll(cats["lake"].Warehouse, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFnTables(t, cats, n)
	defer func(w string) { execute.WindowTopWhen = w }(execute.WindowTopWhen)

	recency := win("updated_at", "recency", "row_number", []string{"cust_id"}, []contract.WindowOrder{{Column: "updated_at", Desc: true}})
	blocks := map[string]contract.Block{
		"read once":  fnEvents(nil, keep("event_id"), keep("cust_id"), keep("amount_cents"), recency),
		"read twice": fnEvents(nil, keep("event_id"), keep("cust_id"), keep("amount_cents"), keep("region"), tx("email", "email_lower", "lower"), recency),
	}
	cases := []struct {
		filters []string
		bounded bool
	}{
		{[]string{"recency <= 3"}, true},
		{[]string{"recency < 3"}, true},
		{[]string{"recency = 2"}, true},
		{[]string{"recency <= 2 AND amount_cents < -30000"}, true},
		{[]string{"recency <= 4", "amount_cents < -30000", "recency >= 2", "cust_id > 100"}, true},
		{[]string{"recency <= 32"}, true},
		{[]string{"recency <= 33"}, false},
		{[]string{"recency <= 3 OR amount_cents > -21000"}, false},
		{[]string{"recency > 2", "amount_cents < -30000"}, false},
	}
	for name, block := range blocks {
		for _, c := range cases {
			for _, keepOrder := range []bool{false, true} {
				sub := name + "/" + strings.Join(c.filters, " & ")
				if keepOrder {
					sub += "/preserveOrder"
				}
				t.Run(sub, func(t *testing.T) {
					b := block
					b.PreserveOrder = keepOrder
					doc := fnDoc("fn_window_top", []contract.Block{b},
						[]contract.Join{{Name: "df_recent", Left: "df_events", Type: "passthrough", Filters: c.filters}}, "df_recent")
					doc.Version = "1.11"
					run := func(when string) []string {
						t.Helper()
						execute.WindowTopWhen = when
						out := t.TempDir()
						top, twice := execute.WindowTopBlocks.Load(), execute.TwoPassBlocks.Load()
						res, err := Run(doc, Options{Catalogs: cats, Warehouse: out, Format: "csv", TargetWriters: 1})
						if err != nil || res.Status != "succeeded" {
							t.Fatalf("%v %+v", err, res.Failure)
						}
						if used := execute.WindowTopBlocks.Load() - top; (when == "" && c.bounded) != (used > 0) {
							t.Fatalf("ARTIO_WINDOW_TOP=%q: %d blocks were answered in the bounded form", when, used)
						}
						if used := execute.TwoPassBlocks.Load() - twice; (name == "read twice") != (used > 0) {
							t.Fatalf("%d blocks were read twice", used)
						}
						if keepOrder {
							return outputInOrder(t, out)
						}
						return outputLines(t, out)
					}
					full, bounded := run("never"), run("")
					if len(full) == 0 {
						t.Fatal("the full plan kept no rows")
					}
					if strings.Join(bounded, "\n") != strings.Join(full, "\n") {
						t.Fatalf("the bounded form answers differently from the full plan (%d rows against %d)", len(bounded), len(full))
					}
				})
			}
		}
	}
}

// The bound is read off the conjuncts that compare a window column with a
// whole number from above, and is the tightest of them.
func TestRowNumberBound(t *testing.T) {
	p := &execute.Projection{Fields: []frame.Field{
		{Name: "cust_id", Kind: frame.KindInt},
		{Name: "recency", Kind: frame.KindInt},
		{Name: "ratio", Kind: frame.KindFloat},
	}}
	winAt := map[int]int{1: 0, 2: 1}
	for _, c := range []struct {
		filters []string
		want    int
	}{
		{[]string{"recency <= 3"}, 3},
		{[]string{"recency < 3"}, 2},
		{[]string{"recency = 1"}, 1},
		{[]string{"recency <= 9", "cust_id > 4 AND recency < 5"}, 4},
		{[]string{"recency <= 3 OR cust_id = 7"}, 0},
		{[]string{"recency >= 3", "recency <> 4"}, 0},
		{[]string{"recency <= 0"}, 0},
		{[]string{"recency < 1"}, 0},
		{[]string{"cust_id <= 3"}, 0},
		{[]string{"ratio <= 3"}, 0},
		{[]string{"recency <= 2.5"}, 0},
		{nil, 0},
	} {
		var exprs []*predicate.Expr
		for _, f := range c.filters {
			e, err := predicate.Compile(f)
			if err != nil {
				t.Fatalf("%s: %v", f, err)
			}
			exprs = append(exprs, e)
		}
		if got := p.RowNumberBound(exprs, winAt); got != c.want {
			t.Errorf("%v: bound %d, want %d", c.filters, got, c.want)
		}
	}
}
