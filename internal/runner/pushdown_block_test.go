package runner

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/plan"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// A filter a reader declares over a block's plain column is the block's to
// take at its read only where that cannot change what the block answers: not
// below a limit, and below a window only on the columns every window
// partitions by (dropping whole partitions leaves every other row's answer
// alone). Anything else is applied to the block's output, as declared.
func TestAReadersFilterStaysAboveAWindowAndALimit(t *testing.T) {
	const n = 30_000
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: filepath.Join(t.TempDir(), "lake"), Access: "readwrite"}}
	if err := os.MkdirAll(cats["lake"].Warehouse, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFnTables(t, cats, n)
	byTime := []contract.WindowOrder{{Column: "updated_at", Desc: true}}
	recency := win("updated_at", "recency", "row_number", []string{"cust_id"}, byTime)
	inRegion := win("updated_at", "in_region", "row_number", []string{"region", "cust_id"}, byTime)
	byRegion := win("updated_at", "by_region", "row_number", []string{"region"}, byTime)
	events := func(limit int, cols ...contract.Column) contract.Block {
		b := fnEvents(nil, append([]contract.Column{keep("event_id"), keep("cust_id"), keep("amount_cents")}, cols...)...)
		if limit > 0 {
			b.Limit = &limit
		}
		return b
	}
	filtered := func(b contract.Block, filters ...string) *contract.Document {
		return fnDoc("fn_above", []contract.Block{b},
			[]contract.Join{{Name: "df_kept", Left: "df_events", Type: "passthrough", Filters: filters}}, "df_kept")
	}

	plans := []struct {
		name   string
		doc    *contract.Document
		pushed []string // clauses the events read takes
		held   []string // and ones it must not
	}{
		{"no window", filtered(events(0), "amount_cents < -30000", "cust_id > 100"),
			[]string{"amount_cents < -30000", "cust_id > 100"}, nil},
		{"one window", filtered(events(0, recency), "amount_cents < -30000", "cust_id > 100"),
			[]string{"cust_id > 100"}, []string{"amount_cents"}},
		{"windows that share a partition column", filtered(events(0, recency, inRegion), "amount_cents < -30000", "cust_id > 100"),
			[]string{"cust_id > 100"}, []string{"amount_cents"}},
		{"windows that share none", filtered(events(0, recency, byRegion), "amount_cents < -30000", "cust_id > 100"),
			nil, []string{"amount_cents", "cust_id"}},
		{"a limit", filtered(events(100), "amount_cents < -30000", "cust_id > 100"),
			nil, []string{"amount_cents", "cust_id"}},
		{"a join key the window partitions by", fnDoc("fn_above", []contract.Block{events(0, recency), fnCustomers("cust_id", "home_region")},
			[]contract.Join{{Name: "df_kept", Left: "df_events", Right: "df_customers", Type: "inner", Using: []string{"cust_id"}}}, "df_kept"),
			[]string{"cust_id IS NOT NULL"}, nil},
		{"a join key it does not", fnDoc("fn_above", []contract.Block{events(0, byRegion), fnCustomers("cust_id", "home_region")},
			[]contract.Join{{Name: "df_kept", Left: "df_events", Right: "df_customers", Type: "inner", Using: []string{"cust_id"},
				Filters: []string{"cust_id > 100"}}}, "df_kept"),
			nil, []string{"cust_id"}},
	}
	for _, c := range plans {
		pl, err := plan.Build(c.doc, false)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		got := pl.Pushed["df_events"]
		for _, want := range c.pushed {
			if !mentions(got, want) {
				t.Errorf("%s: the read takes %v, want it to carry %q", c.name, got, want)
			}
		}
		for _, not := range c.held {
			if mentions(got, not) {
				t.Errorf("%s: the read takes %v, and %q is not its to take", c.name, got, not)
			}
		}
	}
	if pl, err := plan.Build(plans[len(plans)-1].doc, false); err != nil || !mentions(pl.Pushed["df_customers"], "cust_id > 100") {
		t.Errorf("the customers read takes %v, want the key's filter (%v)", pl.Pushed["df_customers"], err)
	}

	// And the rows: the filter over the block's answer, not an answer over
	// the filtered rows.
	run := func(doc *contract.Document) []string {
		t.Helper()
		out := t.TempDir()
		res, err := Run(doc, Options{Catalogs: cats, Warehouse: out, Format: "csv", TargetWriters: 1})
		if err != nil || res.Status != "succeeded" {
			t.Fatalf("%v %+v", err, res.Failure)
		}
		return outputLines(t, out)
	}
	// event_id, cust_id, amount_cents, ...
	cheap := func(lines []string) []string {
		var out []string
		for _, l := range lines {
			f := strings.Split(l, ",")
			if v, err := strconv.Atoi(f[2]); err == nil && v < -30000 {
				out = append(out, l)
			}
		}
		return out
	}
	for name, b := range map[string]contract.Block{"window": events(0, recency), "limit": events(2000)} {
		first := "event_id >= 0"
		if name == "window" {
			first = "recency <= 2"
		}
		want := cheap(run(filtered(b, first)))
		got := run(filtered(b, first, "amount_cents < -30000"))
		if len(want) == 0 || len(want) == len(run(filtered(b, first))) {
			t.Fatalf("%s: the filter keeps %d rows, which proves nothing", name, len(want))
		}
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("%s: %d rows with the filter declared, %d filtering the block's answer", name, len(got), len(want))
		}
	}
}
