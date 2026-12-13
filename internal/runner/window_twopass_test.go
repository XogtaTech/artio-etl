package runner

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/execute"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// outputLines is every data line of every file a run landed under dir, sorted,
// so two runs can be compared whatever order their writers finished in.
func outputLines(t *testing.T, dir string) []string {
	t.Helper()
	var lines []string
	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || !strings.HasSuffix(path, ".csv") {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		all := strings.Split(strings.TrimSpace(string(b)), "\n")
		lines = append(lines, all[1:]...)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(lines)
	return lines
}

// longFraction is a number printed with more fractional digits than a sum of
// doubles keeps steady when its addends arrive in another order.
var longFraction = regexp.MustCompile(`-?\d+\.\d{7,}`)

// steadyDigits rounds every such number in the lines to six places and sorts
// them again.
func steadyDigits(lines []string) []string {
	out := make([]string, len(lines))
	for i, l := range lines {
		out[i] = longFraction.ReplaceAllStringFunc(l, func(s string) string {
			f, err := strconv.ParseFloat(s, 64)
			if err != nil {
				return s
			}
			return strconv.FormatFloat(f, 'f', 6, 64)
		})
	}
	sort.Strings(out)
	return out
}

// A window block over an Iceberg table is read twice (the columns the windows
// need, then everything for the surviving rows) or once, and every way gives
// the same answer: with and without the early filter, through the row-group
// reader and through iceberg-go's, for the three shapes that put a window in a
// pipeline.
//
// Asked to keep its input order the block hands on the same rows in the same
// order however it is read, and the answers are the same to the bit. Left
// free, a block read once hands its rows on by window partition and one read
// twice as they were read; the rows and every window answer are the same, and
// an average of doubles taken downstream is the same to the digits a sum
// keeps when its addends are reordered.
func TestAWindowBlockOverIcebergGivesOneAnswerHoweverItIsRead(t *testing.T) {
	const n = 30_000
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: filepath.Join(t.TempDir(), "lake"), Access: "readwrite"}}
	if err := os.MkdirAll(cats["lake"].Warehouse, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFnTables(t, cats, n)
	// Every shape left free takes the partition-ordered form here, the ones
	// the engine would answer in input order because that moves less too.
	defer func(w string) { execute.WindowOrderedWhen = w }(execute.WindowOrderedWhen)
	execute.WindowOrderedWhen = "always"

	shapes := map[string]*contract.Document{
		"everything":      fnEverything(n),
		"window_wide":     fnWindowWide(),
		"join_window_agg": fnJoinWindowAgg(),
	}
	modes := []struct {
		name string
		env  map[string]string
	}{
		{"two-pass", nil},
		{"one-pass", map[string]string{"ARTIO_NO_TWOPASS": "1"}},
		{"iceberg-go", map[string]string{"ARTIO_ICEBERG_FASTSCAN": "0"}},
	}
	for name, doc := range shapes {
		for _, keep := range []bool{true, false} {
			for i := range doc.Pipeline.Blocks {
				doc.Pipeline.Blocks[i].PreserveOrder = keep
			}
			sub := name
			if keep {
				sub += "/preserveOrder"
			}
			t.Run(sub, func(t *testing.T) {
				var base []string
				for i, m := range modes {
					for _, k := range []string{"ARTIO_NO_TWOPASS", "ARTIO_ICEBERG_FASTSCAN"} {
						t.Setenv(k, m.env[k])
					}
					out := t.TempDir()
					before := execute.TwoPassBlocks.Load()
					res, err := Run(doc, Options{Catalogs: cats, Warehouse: out, Format: "csv", TargetWriters: 2})
					if err != nil || res.Status != "succeeded" {
						t.Fatalf("%s: %v %+v", m.name, err, res.Failure)
					}
					if used := execute.TwoPassBlocks.Load() - before; (m.name == "two-pass" && name == "everything") != (used > 0) {
						t.Fatalf("%s: %d blocks were read twice", m.name, used)
					}
					lines := outputLines(t, out)
					if !keep {
						lines = steadyDigits(lines)
					}
					if len(lines) == 0 {
						t.Fatalf("%s wrote no rows", m.name)
					}
					if i == 0 {
						base = lines
						continue
					}
					if strings.Join(lines, "\n") != strings.Join(base, "\n") {
						t.Fatalf("%s answers differently from %s (%d rows against %d)", m.name, modes[0].name, len(lines), len(base))
					}
				}
			})
		}
	}
}

// outputInOrder is every data line a single-writer run landed under dir, in
// the order it was written.
func outputInOrder(t *testing.T, dir string) []string {
	t.Helper()
	var files []string
	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && strings.HasSuffix(path, ".csv") {
			files = append(files, path)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(files)
	var lines []string
	for _, path := range files {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		all := strings.Split(strings.TrimSpace(string(b)), "\n")
		lines = append(lines, all[1:]...)
	}
	return lines
}

// A window block asked to keep its input order hands its rows on as a block
// with no window hands them on, whatever the chunk. Not asked, it hands on the
// same rows with the same answers a partition at a time: every customer's rows
// together, in the window's order.
func TestAWindowBlockKeepsItsInputOrderOnlyWhenAsked(t *testing.T) {
	const n = 30_000
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: filepath.Join(t.TempDir(), "lake"), Access: "readwrite"}}
	if err := os.MkdirAll(cats["lake"].Warehouse, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFnTables(t, cats, n)
	t.Setenv("ARTIO_NO_TWOPASS", "1")
	run := func(doc *contract.Document) []string {
		t.Helper()
		out := t.TempDir()
		res, err := Run(doc, Options{Catalogs: cats, Warehouse: out, Format: "csv", TargetWriters: 1})
		if err != nil || res.Status != "succeeded" {
			t.Fatalf("%v %+v", err, res.Failure)
		}
		return outputInOrder(t, out)
	}
	windowed := func(keepOrder bool) *contract.Document {
		doc := fnWindowWide()
		doc.Version = "1.11"
		doc.Pipeline.Blocks[0].PreserveOrder = keepOrder
		doc.Pipeline.Joins = nil
		doc.Pipeline.Targets[0].Block = "df_events"
		return doc
	}
	ids := func(lines []string) []string {
		out := make([]string, len(lines))
		for i, l := range lines {
			out[i], _, _ = strings.Cut(l, ",")
		}
		return out
	}
	plain := ids(run(fnDoc("fn_plain", []contract.Block{fnEvents(nil, keep("event_id"), keep("cust_id"))}, nil, "df_events")))
	if len(plain) != n {
		t.Fatalf("the plain block wrote %d rows, want %d", len(plain), n)
	}

	defer func(a, b int) { execute.WindowChunkRows, execute.WindowOrderedRows = a, b }(execute.WindowChunkRows, execute.WindowOrderedRows)
	var kept []string
	for _, rows := range []int{1 << 17, 1 << 9} {
		execute.WindowChunkRows = rows
		kept = run(windowed(true))
		if strings.Join(ids(kept), ",") != strings.Join(plain, ",") {
			t.Fatalf("chunk %d: preserveOrder did not hand the rows on as they were read", rows)
		}
	}
	want := append([]string{}, kept...)
	sort.Strings(want)
	for _, rows := range []int{1 << 15, 300, 1} {
		execute.WindowOrderedRows = rows
		free := run(windowed(false))
		// event_id, cust_id, amount_cents, updated_at, w_row_number, ...
		seen, cur, rn := map[string]bool{}, "", 0
		for _, l := range free {
			f := strings.Split(l, ",")
			if f[1] != cur {
				if seen[f[1]] {
					t.Fatalf("piece %d: customer %s leaves the block in two runs", rows, f[1])
				}
				seen[f[1]], cur, rn = true, f[1], 0
			}
			rn++
			if f[4] != strconv.Itoa(rn) {
				t.Fatalf("piece %d: customer %s row_number %s at position %d of its run", rows, cur, f[4], rn)
			}
		}
		sort.Strings(free)
		if strings.Join(free, "\n") != strings.Join(want, "\n") {
			t.Fatalf("piece %d: the free order answers differently from preserveOrder (%d rows against %d)", rows, len(free), len(want))
		}
	}
	if strings.Join(ids(run(windowed(false))), ",") == strings.Join(plain, ",") {
		t.Fatal("the free order came out in input order: the partition-ordered form did not run")
	}

	// Free of its input order is not bound to the other one. A block with one
	// ranking over two columns has four bytes of answers a row to put back
	// against sixteen bytes of row to move: it is answered in input order,
	// and by partition only when told to be.
	narrow := func() *contract.Document {
		doc := fnDoc("fn_narrow", []contract.Block{fnEvents(nil, keep("event_id"), keep("cust_id"),
			win("updated_at", "w_row_number", "row_number", []string{"cust_id"}, fnByTime))}, nil, "df_events")
		doc.Version = "1.11"
		return doc
	}
	left := run(narrow())
	if strings.Join(ids(left), ",") != strings.Join(plain, ",") {
		t.Fatal("a block with one ranking left its input order, which costs it more than keeping it")
	}
	defer func(w string) { execute.WindowOrderedWhen = w }(execute.WindowOrderedWhen)
	execute.WindowOrderedWhen = "always"
	moved := run(narrow())
	if strings.Join(ids(moved), ",") == strings.Join(plain, ",") {
		t.Fatal("always: the partition-ordered form did not run")
	}
	sort.Strings(left)
	sort.Strings(moved)
	if strings.Join(left, "\n") != strings.Join(moved, "\n") {
		t.Fatal("the two forms answer a one-ranking block differently")
	}
	execute.WindowOrderedWhen = "never"
	if strings.Join(ids(run(windowed(false))), ",") != strings.Join(plain, ",") {
		t.Fatal("never: the wide block still left its input order")
	}
}
