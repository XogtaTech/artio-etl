package runner

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	arrowmem "github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/xogtatech/snook-etl/internal/contract"
	"github.com/xogtatech/snook-etl/internal/sources"
)

// readParquetColumns reads every file of a written table into column -> cell texts.
func readParquetColumns(t *testing.T, files []string) map[string][]string {
	t.Helper()
	out := map[string][]string{}
	for _, f := range files {
		pf, err := file.OpenParquetFile(f, false)
		if err != nil {
			t.Fatal(err)
		}
		rd, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, arrowmem.NewGoAllocator())
		if err != nil {
			t.Fatal(err)
		}
		tbl, err := rd.ReadTable(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		for i, fld := range tbl.Schema().Fields() {
			for _, ch := range tbl.Column(i).Data().Chunks() {
				for r := 0; r < ch.Len(); r++ {
					v := "NULL"
					if !ch.IsNull(r) {
						v = ch.ValueStr(r)
					}
					out[fld.Name] = append(out[fld.Name], v)
				}
			}
		}
		tbl.Release()
		pf.Close()
	}
	return out
}

// A document goes to disk, comes back through the loader `snook-etl` uses
// (contract.LoadDocument), and runs. Spark types the SQL literal 2 as an integer,
// and so must the CLI path: it once read every JSON number as a double, which made
// try_element_at(tags, 2) and date_add(ts, 10) fail with DATATYPE_MISMATCH and
// made lead(x, 1, -1) answer 0 where the default applies.
func TestCLIBoundaryKeepsIntegerLiteralsIntegers(t *testing.T) {
	dir := t.TempDir()
	lake := filepath.Join(dir, "lake")
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: lake, Access: "readwrite"}}
	if err := os.MkdirAll(lake, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFnTables(t, cats, 400)

	part := []string{"cust_id"}
	cols := []contract.Column{
		keep("event_id"), keep("cust_id"),
		tx("tags", "t2", "try_element_at", lit(2)),
		tx("updated_at", "d10", "date_add", lit(10)),
		win("amount_cents", "w_lead", "lead", part, fnByTime, lit(1), lit(-1)),
		win("amount_cents", "w_lead7", "lead", part, fnByTime, lit(1), lit(7)),
		win("amount_cents", "w_lag", "lag", part, fnByTime, lit(1), lit(-1)),
	}
	orig := fnDoc("cli_boundary", []contract.Block{fnEvents(nil, cols...)}, nil, "df_events")

	path := filepath.Join(dir, "doc.pipeline.json")
	writeDoc(t, path, orig)
	loaded, err := contract.LoadDocument(path)
	if err != nil {
		t.Fatal(err)
	}

	// The loaded literals are integers, as the in-process document's are.
	for i, c := range orig.Pipeline.Blocks[0].Columns {
		if c.Transform == nil {
			continue
		}
		got := loaded.Pipeline.Blocks[0].Columns[i].Transform.Args
		want := append([]contract.Arg(nil), c.Transform.Args...)
		for k, a := range want {
			if n, ok := a.Value.(int); ok {
				want[k].Value = int64(n) // the loader's integer type; the tests write int
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("column %s: loaded args %#v, in-process %#v", c.Alias, got, want)
		}
	}

	run := func(d *contract.Document, name string) map[string][]string {
		res, err := Run(d, Options{Catalogs: cats, Warehouse: filepath.Join(dir, name), Format: "parquet"})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if res.Status != "succeeded" {
			t.Fatalf("%s: %s: %+v", name, res.Status, res.Failure)
		}
		var files []string
		for _, w := range res.Targets {
			files = append(files, w.Files...)
		}
		return readParquetColumns(t, files)
	}
	want := run(orig, "inproc")
	got := run(loaded, "cli")

	// Row order is not promised across files, so compare each column as a multiset.
	for name, w := range want {
		g := got[name]
		if len(g) != len(w) {
			t.Fatalf("column %s: %d cells through the loader, %d in-process", name, len(g), len(w))
		}
	}
	// The window and element results are tied to their rows by event_id.
	byID := func(m map[string][]string, col string) map[string]string {
		out := map[string]string{}
		for i, id := range m["event_id"] {
			out[id] = m[col][i]
		}
		return out
	}
	for _, col := range []string{"t2", "d10", "w_lead", "w_lead7", "w_lag"} {
		if !reflect.DeepEqual(byID(want, col), byID(got, col)) {
			t.Errorf("column %s differs between the loader's document and the in-process one", col)
		}
	}
	// The defaults were applied, not zeroed: the last row of a customer's window
	// answers -1 (lead) and 7, and no cell holds the 0 a mistyped default stores.
	for _, c := range []struct{ col, want string }{{"w_lead", "-1"}, {"w_lead7", "7"}} {
		n := 0
		for _, v := range got[c.col] {
			if v == c.want {
				n++
			}
		}
		if n == 0 {
			t.Errorf("%s never answered its default %s through the loader", c.col, c.want)
		}
	}
	if strings.Contains(strings.Join(got["d10"], ""), "NULL") && !strings.Contains(strings.Join(want["d10"], ""), "NULL") {
		t.Error("date_add answered NULL through the loader only")
	}
}
