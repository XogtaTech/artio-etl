package runner

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/xogtatech/snook-etl/internal/contract"
	"github.com/xogtatech/snook-etl/internal/sources"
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

// A window block over an Iceberg table is read twice (the columns the windows
// need, then everything for the surviving rows) or once, and every way gives
// the same answer: with and without the early filter, through the row-group
// reader and through iceberg-go's, for the three shapes that put a window in a
// pipeline.
func TestAWindowBlockOverIcebergGivesOneAnswerHoweverItIsRead(t *testing.T) {
	const n = 30_000
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: filepath.Join(t.TempDir(), "lake"), Access: "readwrite"}}
	if err := os.MkdirAll(cats["lake"].Warehouse, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFnTables(t, cats, n)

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
		{"one-pass", map[string]string{"SNOOK_NO_TWOPASS": "1"}},
		{"iceberg-go", map[string]string{"SNOOK_ICEBERG_FASTSCAN": "0"}},
	}
	for name, doc := range shapes {
		t.Run(name, func(t *testing.T) {
			var base []string
			for i, m := range modes {
				for _, k := range []string{"SNOOK_NO_TWOPASS", "SNOOK_ICEBERG_FASTSCAN"} {
					t.Setenv(k, m.env[k])
				}
				out := t.TempDir()
				before := twoPassBlocks.Load()
				res, err := Run(doc, Options{Catalogs: cats, Warehouse: out, Format: "csv", TargetWriters: 2})
				if err != nil || res.Status != "succeeded" {
					t.Fatalf("%s: %v %+v", m.name, err, res.Failure)
				}
				if used := twoPassBlocks.Load() - before; (m.name == "two-pass" && name == "everything") != (used > 0) {
					t.Fatalf("%s: %d blocks were read twice", m.name, used)
				}
				lines := outputLines(t, out)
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
