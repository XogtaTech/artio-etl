package runner

import (
	"encoding/json"
	"fmt"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"os"
	"path/filepath"
	"testing"
	"time"
)

// The multi-batch merge corpus for scripts/engine_diff.py.
//
// The documents TestDumpDiffCorpus writes are single runs into an empty target,
// so they cannot say whether two engines agree about a merge: that needs a
// target that already holds history. Each scenario here is a sequence of
// batches against ONE target, every batch one `artio-etl run` (or, for a cdc
// load, one batch handed to the cdc sink: `run` refuses a cdc load by name and
// a stream needs a live source) and one PySpark run, each engine with its own
// warehouse. scripts/engine_diff.py compares the whole table after every batch.
//
// The batches are generated from a model of the target, so every batch is
// valid for BOTH engines. That matters because the engines are not equally
// strict: the PySpark cdc writer fails an insert for a key that exists and an
// update for one that does not, where artio-etl's replace merge takes either as
// an upsert (docs/PARITY.md section 17). A differential that fed the lenient
// one input the strict one refuses would measure the refusal and nothing else.
//
// Written under ARTIO_DIFF_DIR/merge:
//
//	corpus.json                         the index
//	<scenario>/spec.json                the input tables, one per batch (cmd/difflake -spec)
//	<scenario>/lake/                    where difflake writes them
//	<scenario>/docs/batchN.pipeline.json

type mergeCol struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type mergeBatch struct {
	N        int               `json:"n"`
	Table    string            `json:"table"`
	Document string            `json:"document"`
	Params   map[string]string `json:"params,omitempty"`
	Rows     int               `json:"rows"`
}

type mergeScenario struct {
	Name   string `json:"name"`
	Kind   string `json:"kind"`
	Driver string `json:"driver"` // "run": artio-etl run; "sink": the cdc sink
	Lake   string `json:"lake"`
	Spec   string `json:"spec"`
	Target string `json:"target"`
	// Table is what the PySpark side must create before the first batch: a
	// scd2 or cdc target is governed DDL, not something the writer makes. Nil
	// for append and overwrite, which create the table themselves.
	Table []mergeCol `json:"pysparkTable,omitempty"`
	// Order is the sort key of the comparison, ahead of the remaining columns.
	Order   []string     `json:"order"`
	Batches []mergeBatch `json:"batches"`
}

type specTable struct {
	Name    string     `json:"name"`
	Columns []mergeCol `json:"columns"`
	Rows    [][]any    `json:"rows"`
}

var mergeEpoch = time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)

func stamp(day, second int) string {
	return mergeEpoch.Add(time.Duration(day)*24*time.Hour + time.Duration(second)*time.Second).Format("2006-01-02T15:04:05Z")
}

func money(rnd *rand.Rand) string {
	return fmt.Sprintf("%d.%02d", rnd.Intn(9000), rnd.Intn(100))
}

func inputBlock(table string, cols []mergeCol) map[string]any {
	columns := make([]any, len(cols))
	for i, c := range cols {
		columns[i] = map[string]any{"name": c.Name, "type": c.Type, "keep": true}
	}
	return map[string]any{
		"name":    "df_in",
		"source":  map[string]any{"kind": "iceberg", "catalog": "lake", "table": table},
		"columns": columns,
	}
}

func mergeDoc(name, table string, cols []mergeCol, params []any, target map[string]any) map[string]any {
	pipeline := map[string]any{
		"name":    name,
		"blocks":  []any{inputBlock(table, cols)},
		"targets": []any{target},
	}
	if params != nil {
		pipeline["parameters"] = params
	}
	return map[string]any{"version": "1.6", "pipeline": pipeline}
}

func writeJSON(t *testing.T, path string, v any) {
	t.Helper()
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(raw, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}

// writeMerge lays one scenario out on disk. batches[i] is the rows of batch i+1.
func writeMerge(t *testing.T, dir string, sc mergeScenario, cols []mergeCol, batches [][][]any,
	target func(n int) map[string]any, params func(n int) ([]any, map[string]string)) mergeScenario {
	t.Helper()
	sdir := filepath.Join(dir, sc.Name)
	if err := os.RemoveAll(sdir); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(sdir, "docs"), 0o755); err != nil {
		t.Fatal(err)
	}
	sc.Lake = filepath.Join(sdir, "lake")
	sc.Spec = filepath.Join(sdir, "spec.json")
	var tables []specTable
	for i, rows := range batches {
		n := i + 1
		table := fmt.Sprintf("in.%s_b%d", sc.Name, n)
		tables = append(tables, specTable{Name: table, Columns: cols, Rows: rows})
		decl, values := params(n)
		doc := mergeDoc(fmt.Sprintf("%s_b%d", sc.Name, n), table, cols, decl, target(n))
		path := filepath.Join(sdir, "docs", fmt.Sprintf("batch%d.pipeline.json", n))
		writeJSON(t, path, doc)
		sc.Batches = append(sc.Batches, mergeBatch{N: n, Table: table, Document: path, Params: values, Rows: len(rows)})
	}
	writeJSON(t, sc.Spec, map[string]any{"warehouse": sc.Lake, "tables": tables})
	return sc
}

func noParams(int) ([]any, map[string]string) { return nil, nil }

// ---------------------------------------------------------------------------
// scd2, historized, deletes by an operation column
// ---------------------------------------------------------------------------

type customer struct {
	name, city string
	balance    string
	alive      bool
	seen       bool
}

var cities = []string{"Lyon", "Nice", "Paris", "Lille", "Nantes", "Metz"}

func scd2Scenario(t *testing.T, dir string) mergeScenario {
	rnd := rand.New(rand.NewSource(20260301))
	cols := []mergeCol{
		{"cust_id", "bigint"}, {"name", "string"}, {"city", "string"},
		{"balance", "decimal(12,2)"}, {"updated_at", "timestamp"}, {"op", "string"},
	}
	state := map[int]*customer{}
	row := func(day, id int, op string, c *customer, blank bool) []any {
		var name, city any = c.name, c.city
		if blank {
			// A delete event from a narrow replica identity: the key and nothing else.
			name, city = nil, nil
		}
		return []any{id, name, city, c.balance, stamp(day, id), op}
	}
	fresh := func(id int) *customer {
		return &customer{name: fmt.Sprintf("cust-%d", id), city: cities[rnd.Intn(len(cities))], balance: money(rnd), alive: true, seen: true}
	}
	var batches [][][]any

	// 1: forty customers arrive.
	var b [][]any
	for id := 1; id <= 40; id++ {
		state[id] = fresh(id)
		b = append(b, row(1, id, "I", state[id], false))
	}
	batches = append(batches, b)

	// 2: twelve change a tracked column, six only an untracked one (no new
	// version), six are new. The rest are not mentioned.
	b = nil
	for id := 1; id <= 12; id++ {
		c := state[id]
		if id%2 == 0 {
			c.city = cities[(rnd.Intn(len(cities)-1)+1+indexOf(cities, c.city))%len(cities)]
		} else {
			c.name = c.name + "-v2"
		}
		c.balance = money(rnd)
		b = append(b, row(2, id, "U", c, false))
	}
	for id := 13; id <= 18; id++ {
		state[id].balance = money(rnd)
		b = append(b, row(2, id, "U", state[id], false))
	}
	for id := 41; id <= 46; id++ {
		state[id] = fresh(id)
		b = append(b, row(2, id, "I", state[id], false))
	}
	batches = append(batches, b)

	// 3: eight deletes (some of keys that just changed, one new), five updates,
	// three re-sends of exactly what is already there.
	b = nil
	deleted := []int{3, 4, 7, 20, 21, 30, 41, 44}
	for i, id := range deleted {
		state[id].alive = false
		b = append(b, row(3, id, "D", state[id], i%2 == 0))
	}
	for _, id := range []int{1, 2, 22, 23, 45} {
		c := state[id]
		c.city = cities[(indexOf(cities, c.city)+2)%len(cities)]
		b = append(b, row(3, id, "U", c, false))
	}
	for _, id := range []int{5, 6, 24} {
		b = append(b, row(3, id, "U", state[id], false))
	}
	batches = append(batches, b)

	// 4: five deleted keys come back (three with the very values they had when
	// they went, two with new ones), two deletes name keys that are already
	// gone, one live key is deleted, and four more change.
	b = nil
	for i, id := range []int{3, 7, 20, 41, 44} {
		c := state[id]
		c.alive = true
		if i >= 3 {
			c.name = c.name + "-back"
			c.city = cities[(indexOf(cities, c.city)+1)%len(cities)]
		}
		b = append(b, row(4, id, "I", c, false))
	}
	for _, id := range []int{4, 21} {
		b = append(b, row(4, id, "D", state[id], true))
	}
	state[9].alive = false
	b = append(b, row(4, 9, "D", state[9], true))
	for _, id := range []int{10, 11, 25, 46} {
		c := state[id]
		c.name = c.name + "-v3"
		b = append(b, row(4, id, "U", c, false))
	}
	batches = append(batches, b)

	// 5: three of the keys that came back go again, five change, three arrive.
	b = nil
	for _, id := range []int{3, 20, 44} {
		state[id].alive = false
		b = append(b, row(5, id, "D", state[id], true))
	}
	for _, id := range []int{1, 2, 12, 26, 27} {
		c := state[id]
		c.city = cities[(indexOf(cities, c.city)+3)%len(cities)]
		b = append(b, row(5, id, "U", c, false))
	}
	for id := 47; id <= 49; id++ {
		state[id] = fresh(id)
		b = append(b, row(5, id, "I", state[id], false))
	}
	batches = append(batches, b)

	// 6: a third life for two of them, and a delete of one that has had two.
	b = nil
	for _, id := range []int{3, 44} {
		c := state[id]
		c.alive = true
		c.name = c.name + "-third"
		b = append(b, row(6, id, "I", c, false))
	}
	b = append(b, row(6, 7, "D", state[7], true))
	batches = append(batches, b)

	sc := mergeScenario{
		Name: "scd2_historized", Kind: "scd2", Driver: "run", Target: "out.customer_dim",
		Order: []string{"cust_id", "updated_at"},
		Table: append(append([]mergeCol{}, cols...),
			mergeCol{"effective_to", "timestamp"}, mergeCol{"is_current", "boolean"}, mergeCol{"is_deleted", "boolean"}),
	}
	return writeMerge(t, dir, sc, cols, batches, func(int) map[string]any {
		return map[string]any{
			"block": "df_in", "format": "iceberg", "catalog": "out", "table": "out.customer_dim",
			"load": map[string]any{
				"mode": "scd2", "keys": []any{"cust_id"}, "trackedColumns": []any{"name", "city"},
				"effectiveFrom": "updated_at", "deletedFlag": "is_deleted",
				"deletes": map[string]any{"detectedBy": "operation", "operationColumn": "op", "codes": []any{"D"}},
			},
		}
	}, noParams)
}

func indexOf(list []string, s string) int {
	for i, v := range list {
		if v == s {
			return i
		}
	}
	return 0
}

// ---------------------------------------------------------------------------
// cdc load, replace retention, hard and soft deletes
// ---------------------------------------------------------------------------

func cdcScenario(t *testing.T, dir, deleteMode string) mergeScenario {
	rnd := rand.New(rand.NewSource(20260302))
	cols := []mergeCol{{"id", "bigint"}, {"name", "string"}, {"amount", "decimal(12,2)"}, {"_cdc_op", "string"}, {"_cdc_seq", "bigint"}}
	type order struct {
		name   string
		amount string
		live   bool
		seen   bool
	}
	state := map[int]*order{}
	seq := 0
	ev := func(id int, op string, o *order, blank bool) []any {
		seq++
		var name, amount any = o.name, o.amount
		if blank {
			name, amount = nil, nil
		}
		return []any{id, name, amount, op, seq}
	}
	add := func(b *[][]any, id int) {
		state[id] = &order{name: fmt.Sprintf("order-%d", id), amount: money(rnd), live: true, seen: true}
		*b = append(*b, ev(id, "I", state[id], false))
	}
	update := func(b *[][]any, id int) {
		o := state[id]
		o.name += "'"
		o.amount = money(rnd)
		*b = append(*b, ev(id, "U", o, false))
	}
	remove := func(b *[][]any, id int, blank bool) {
		state[id].live = false
		*b = append(*b, ev(id, "D", state[id], blank))
	}
	revive := func(b *[][]any, id int) {
		o := state[id]
		o.live = true
		o.name = o.name + "-again"
		o.amount = money(rnd)
		*b = append(*b, ev(id, "I", o, false))
	}
	var batches [][][]any
	var b [][]any
	for id := 1; id <= 30; id++ {
		add(&b, id)
	}
	batches = append(batches, b)

	b = nil
	for _, id := range []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10} {
		update(&b, id)
	}
	for id := 31; id <= 36; id++ {
		add(&b, id)
	}
	for i, id := range []int{11, 12, 13, 14, 15} {
		remove(&b, id, i%2 == 0)
	}
	batches = append(batches, b)

	b = nil
	for i, id := range []int{1, 2, 16, 17, 18, 32} {
		remove(&b, id, i%2 == 1)
	}
	for _, id := range []int{3, 4, 5, 19, 20, 33} {
		update(&b, id)
	}
	for _, id := range []int{11, 12, 13} {
		revive(&b, id)
	}
	batches = append(batches, b)

	b = nil
	for _, id := range []int{1, 16} {
		revive(&b, id)
	}
	for _, id := range []int{3, 11, 21} {
		remove(&b, id, true)
	}
	for _, id := range []int{4, 5, 6, 7, 34} {
		update(&b, id)
	}
	for id := 37; id <= 39; id++ {
		add(&b, id)
	}
	batches = append(batches, b)

	// 5: a key is deleted, and a different one that was deleted two batches ago
	// returns, so soft and hard deletes both see a delete after a revival.
	b = nil
	remove(&b, 1, false)
	revive(&b, 2)
	revive(&b, 17)
	update(&b, 8)
	batches = append(batches, b)

	name := "cdc_replace_" + deleteMode
	table := "out.orders_" + deleteMode
	pyCols := []mergeCol{{"id", "bigint"}, {"name", "string"}, {"amount", "decimal(12,2)"}}
	if deleteMode == "soft" {
		pyCols = append(pyCols, mergeCol{"is_deleted", "boolean"})
	}
	sc := mergeScenario{Name: name, Kind: "cdc-" + deleteMode, Driver: "sink", Target: table, Order: []string{"id"}, Table: pyCols}
	return writeMerge(t, dir, sc, cols, batches, func(int) map[string]any {
		return map[string]any{
			"block": "df_in", "format": "iceberg", "catalog": "out", "table": table,
			"load": map[string]any{
				"mode": "cdc", "keys": []any{"id"}, "operationColumn": "_cdc_op", "sequenceColumn": "_cdc_seq",
				"operations": map[string]any{"insert": []any{"I"}, "update": []any{"U"}, "delete": []any{"D"}},
				"deleteMode": deleteMode,
			},
		}
	}, noParams)
}

// ---------------------------------------------------------------------------
// append, and overwrite with and without a filter
// ---------------------------------------------------------------------------

func appendScenario(t *testing.T, dir string) mergeScenario {
	rnd := rand.New(rand.NewSource(20260303))
	cols := []mergeCol{{"event_id", "bigint"}, {"cust_id", "bigint"}, {"amount", "decimal(12,2)"}, {"kind", "string"}, {"at", "timestamp"}}
	var batches [][][]any
	var prev [][]any
	next := 1
	for n := 1; n <= 4; n++ {
		var b [][]any
		for i := 0; i < 20+n*3; i++ {
			b = append(b, []any{next, 1 + rnd.Intn(15), money(rnd), []string{"buy", "sell", "refund"}[rnd.Intn(3)], stamp(n, i*17)})
			next++
		}
		if n == 3 {
			// An append is not a merge: a batch that repeats earlier events
			// repeats them in the table.
			b = append(b, prev[:5]...)
		}
		prev = b
		batches = append(batches, b)
	}
	sc := mergeScenario{Name: "append_events", Kind: "append", Driver: "run", Target: "out.event_log", Order: []string{"event_id", "at"}}
	return writeMerge(t, dir, sc, cols, batches, func(int) map[string]any {
		return map[string]any{"block": "df_in", "format": "iceberg", "catalog": "out", "table": "out.event_log",
			"load": map[string]any{"mode": "append"}}
	}, noParams)
}

func overwriteScenario(t *testing.T, dir string, filtered bool) mergeScenario {
	rnd := rand.New(rand.NewSource(20260304))
	cols := []mergeCol{{"order_id", "bigint"}, {"business_date", "date"}, {"region", "string"}, {"amount", "decimal(12,2)"}}
	dates := []string{"2026-08-01", "2026-08-02", "2026-08-01", "2026-08-03", "2026-08-02"}
	sizes := []int{20, 15, 11, 9, 14}
	var batches [][][]any
	id := 1
	for i, d := range dates {
		var b [][]any
		for j := 0; j < sizes[i]; j++ {
			b = append(b, []any{id, d, []string{"north", "south", "east"}[rnd.Intn(3)], money(rnd)})
			id++
		}
		batches = append(batches, b)
	}
	name, table, kind := "overwrite_table", "out.orders_full", "overwrite"
	load := map[string]any{"mode": "overwrite", "strategy": "table"}
	params := noParams
	if filtered {
		name, table, kind = "overwrite_filter", "out.orders_by_day", "overwrite-filter"
		// The bare placeholder is the spelling both engines accept.
		load["overwriteFilter"] = "business_date = ${business_date}"
		params = func(n int) ([]any, map[string]string) {
			return []any{map[string]any{"name": "business_date", "type": "date"}}, map[string]string{"business_date": dates[n-1]}
		}
	}
	sc := mergeScenario{Name: name, Kind: kind, Driver: "run", Target: table, Order: []string{"order_id"}}
	return writeMerge(t, dir, sc, cols, batches, func(int) map[string]any {
		return map[string]any{"block": "df_in", "format": "iceberg", "catalog": "out", "table": table, "load": load}
	}, params)
}

// dumpMergeCorpus writes every scenario and its index.
func dumpMergeCorpus(t *testing.T, dir string) {
	t.Helper()
	dir = filepath.Join(dir, "merge")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	scenarios := []mergeScenario{
		scd2Scenario(t, dir),
		cdcScenario(t, dir, "hard"),
		cdcScenario(t, dir, "soft"),
		appendScenario(t, dir),
		overwriteScenario(t, dir, false),
		overwriteScenario(t, dir, true),
	}
	writeJSON(t, filepath.Join(dir, "corpus.json"), map[string]any{"scenarios": scenarios})
	t.Logf("wrote %d merge scenarios under %s", len(scenarios), dir)
}
