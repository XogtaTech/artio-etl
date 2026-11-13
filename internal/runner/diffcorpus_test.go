package runner

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/xogtatech/snook-etl/internal/contract"
	"github.com/xogtatech/snook-etl/internal/sources"
	"github.com/xogtatech/snook-etl/internal/targets"
)

// The corpus scripts/engine_diff.py runs through both engines.
//
// The five daily shapes (gaps_test.go) and the function-heavy ones
// (gaps_functions_test.go) are the documents this repository has already
// measured against DuckDB and Polars. This writes the same documents, and the
// small generated lakes they read, into a directory, so the PySpark engine can
// be given exactly what snook-etl is: the generators are reused rather than
// re-implemented, which is the whole point. A second set of generators would be
// a second set of data, and a differential run over different data proves
// nothing.
//
//	SNOOK_DIFF_DIR=/tmp/engine-diff SNOOK_DIFF_ROWS=100000 go test ./internal/runner/ -run DumpDiffCorpus -count=1 -v
//
// It writes, under SNOOK_DIFF_DIR:
//
//	corpus.json                       the index scripts/engine_diff.py reads
//	<group>/catalogs.json             the hadoop catalog the documents name ("lake")
//	<group>/lake/...                  Iceberg tables (bench.events, bench.customers)
//	<group>/docs/<shape>.pipeline.json
//	merge/...                         the multi-batch merge scenarios (diffmerge_test.go)
//
// The documents are written as snook-etl runs them: a target with a table and a
// load mode, no catalog or format, which land as files. scripts/engine_diff.py
// adds the target envelope the shared schema requires for the PySpark side;
// blocks, joins and transforms are not touched.
func TestDumpDiffCorpus(t *testing.T) {
	dir := os.Getenv("SNOOK_DIFF_DIR")
	if dir == "" {
		t.Skip("set SNOOK_DIFF_DIR to write the differential corpus")
	}
	n := 100000
	if v := os.Getenv("SNOOK_DIFF_ROWS"); v != "" {
		var err error
		if n, err = strconv.Atoi(v); err != nil || n < 1 {
			t.Fatalf("SNOOK_DIFF_ROWS=%q is not a row count", v)
		}
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}

	type group struct {
		name   string
		write  func(*testing.T, sources.Catalogs, int)
		shapes []fnShape
	}
	groups := []group{
		{"gaps", writeGapsTables, []fnShape{
			{"copy", gapsCopy()},
			{"transforms", gapsTransforms()},
			{"window", gapsWindow()},
			{"quality", gapsQuality()},
			{"join_agg", gapsJoinAgg()},
		}},
		{"fn", writeFnTables, append(fnShapes(n), fnShape{"generators", diffGenerators()},
			fnShape{"window_aggregates", diffWindowAggregates()},
			fnShape{"window_filtered", diffWindowFiltered()})},
	}

	type entry struct {
		Name     string              `json:"name"`
		Group    string              `json:"group"`
		Document string              `json:"document"`
		Catalogs string              `json:"catalogs"`
		Rows     int                 `json:"rows"`
		Tables   map[string][]string `json:"tables"`
		// InProcess is the same document run through Run with its literals as
		// Go values, as the benchmarks run it. A document read back through the
		// loader (as `snook-etl run` reads it) must give the same answer; the
		// two once differed because the loader read an integer as a double
		// (docs/PARITY.md section 17, G1).
		InProcess inProcess `json:"inProcess"`
	}
	var index []entry
	for _, g := range groups {
		gdir := filepath.Join(dir, g.name)
		lake := filepath.Join(gdir, "lake")
		if err := os.RemoveAll(gdir); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(gdir, "docs"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(lake, 0o755); err != nil {
			t.Fatal(err)
		}
		cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: lake, Access: "readwrite"}}
		g.write(t, cats, n)

		catPath := filepath.Join(gdir, "catalogs.json")
		raw, _ := json.MarshalIndent(cats, "", "  ")
		if err := os.WriteFile(catPath, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		tables := lakeTables(t, lake)
		for _, sh := range g.shapes {
			p := filepath.Join(gdir, "docs", sh.name+".pipeline.json")
			writeDoc(t, p, sh.doc)
			ip := runInProcess(sh.doc, cats, filepath.Join(gdir, "inproc", sh.name))
			index = append(index, entry{sh.name, g.name, p, catPath, n, tables, ip})
		}
	}
	raw, _ := json.MarshalIndent(map[string]any{"rows": n, "shapes": index}, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "corpus.json"), append(raw, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	dumpMergeCorpus(t, dir)
	t.Logf("wrote %d shapes over %d rows under %s", len(index), n, dir)
}

type inProcess struct {
	OK     bool              `json:"ok"`
	Error  string            `json:"error,omitempty"`
	Tables map[string]string `json:"tables,omitempty"`
}

// runInProcess runs a document the way the benchmarks do and reports where each
// table landed. Targets without a format land as Parquet files under dir.
func runInProcess(doc *contract.Document, cats sources.Catalogs, dir string) inProcess {
	_ = os.RemoveAll(dir)
	res, err := Run(doc, Options{Catalogs: cats, Warehouse: dir, Format: "parquet"})
	if err != nil {
		return inProcess{Error: err.Error()}
	}
	if res.Status != "succeeded" {
		return inProcess{Error: fmt.Sprintf("%s: %+v", res.Status, res.Failure)}
	}
	out := inProcess{OK: true, Tables: map[string]string{}}
	for _, w := range append(append([]targets.Written{}, res.Targets...), res.DeadLetter...) {
		if len(w.Files) > 0 {
			out.Tables[w.Table] = filepath.Dir(w.Files[0])
		}
	}
	return out
}

func writeDoc(t *testing.T, path string, d *contract.Document) {
	t.Helper()
	raw, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	// contract.Document marshals every field of a source, empty or not, and a
	// nil join list as null. The shared schema allows none of that, so what is
	// empty is dropped: the document says only what it means.
	var generic any
	if err := json.Unmarshal(raw, &generic); err != nil {
		t.Fatal(err)
	}
	raw, err = json.MarshalIndent(prune(generic), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(raw, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}

// diffGenerators: the generator forms the lake's array column allows, two
// blocks and two targets in one document. explode_outer keeps a row of nulls for
// a null or empty array and a filter naming the generated column runs after the
// expansion; posexplode adds a position and dropInput leaves the array out.
func diffGenerators() *contract.Document {
	outer := fnEvents([]string{"event_id % 3 = 0"}, keep("event_id"), keep("tags"), keep("price"))
	outer.Name = "df_outer"
	outer.Generator = &contract.Generator{Fn: "explode_outer", Column: "tags", As: []string{"tag"}}
	outer.Filters = append(outer.Filters, "tag <> 't3' OR price > 100")
	pos := fnEvents([]string{"event_id % 5 = 1"}, keep("event_id"), keep("tags"))
	pos.Name = "df_pos"
	pos.Generator = &contract.Generator{Fn: "posexplode", Column: "tags", As: []string{"pos", "tag"}, DropInput: true}
	d := gapsDoc("diff_generators", []contract.Block{outer, pos}, nil, []contract.Target{
		{Block: "df_outer", Table: "out.gen_outer", Load: contract.Load{Mode: "overwrite"}},
		{Block: "df_pos", Table: "out.gen_pos", Load: contract.Load{Mode: "overwrite"}},
	})
	d.Version = "1.7"
	return d
}

// diffWindowAggregates: sum, avg, count, min and max over a window, ordered
// (Spark's default frame: a running value, ties sharing it) and unordered (the
// whole partition), with lag and lead beside them.
func diffWindowAggregates() *contract.Document {
	part := []string{"cust_id"}
	cols := []contract.Column{
		keep("event_id"), keep("cust_id"), keep("updated_at"),
		win("amount_cents", "w_sum", "sum", part, fnByTime),
		win("price", "w_avg", "avg", part, fnByTime),
		win("amount_cents", "w_count", "count", part, fnByTime),
		win("price", "w_min", "min", part, fnByTime),
		win("price", "w_max", "max", part, fnByTime),
		win("amount_cents", "t_sum", "sum", part, nil),
		win("price", "t_avg", "avg", part, nil),
		win("amount_cents", "t_count", "count", part, nil),
		win("amount_cents", "w_lag2", "lag", part, fnByTime, lit(2)),
		win("amount_cents", "w_lead", "lead", part, fnByTime, lit(1), lit(-1)),
	}
	j := contract.Join{Name: "df_sampled", Left: "df_events", Type: "passthrough", Filters: []string{"event_id % 7 = 0"}}
	return fnDoc("diff_window_aggregates", []contract.Block{fnEvents(nil, cols...)}, []contract.Join{j}, "df_sampled")
}

// diffWindowFiltered: a reader's filter over a window block that bounds the
// row number, names a plain column the window does not partition by (applied
// to the block's answer, never to its read) and names the one it does.
func diffWindowFiltered() *contract.Document {
	cols := []contract.Column{
		keep("event_id"), keep("cust_id"), keep("amount_cents"), keep("updated_at"),
		win("updated_at", "recency", "row_number", []string{"cust_id"}, []contract.WindowOrder{{Column: "updated_at", Desc: true}}),
	}
	j := contract.Join{Name: "df_recent", Left: "df_events", Type: "passthrough",
		Filters: []string{"recency <= 4", "amount_cents < 10000", "cust_id > 100"}}
	return fnDoc("diff_window_filtered", []contract.Block{fnEvents(nil, cols...)}, []contract.Join{j}, "df_recent")
}

// prune removes empty strings, nulls and empty objects, but keeps `false` and
// zero, which mean something (keep: false; having a threshold of 0).
func prune(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, e := range x {
			e = prune(e)
			if k == "window" {
				// A window's orderBy is required by the schema even when empty:
				// an aggregate with no ordering answers over the whole partition.
				w, _ := e.(map[string]any)
				if w == nil {
					w = map[string]any{}
				}
				if _, ok := w["orderBy"]; !ok {
					w["orderBy"] = []any{}
				}
				e = w
			}
			if e == nil {
				continue
			}
			out[k] = e
		}
		if len(out) == 0 {
			return nil
		}
		return out
	case []any:
		out := make([]any, 0, len(x))
		for _, e := range x {
			out = append(out, prune(e))
		}
		if len(out) == 0 {
			return nil
		}
		return out
	case string:
		if x == "" {
			return nil
		}
	}
	return v
}

// lakeTables maps "namespace.table" to the Parquet data files of a hadoop
// catalog's table. The tables here are written once, by one append, so every
// data file under <table>/data is in the current snapshot; a table that had
// been overwritten or compacted would need its manifest read instead.
func lakeTables(t *testing.T, lake string) map[string][]string {
	t.Helper()
	out := map[string][]string{}
	err := filepath.WalkDir(lake, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(p, ".parquet") {
			return err
		}
		rel, _ := filepath.Rel(lake, p)
		parts := strings.Split(rel, string(filepath.Separator))
		if len(parts) < 4 || parts[2] != "data" {
			return nil
		}
		name := parts[0] + "." + parts[1]
		out[name] = append(out[name], p)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for k := range out {
		sort.Strings(out[k])
	}
	return out
}
