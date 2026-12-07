package maintain

// Writes the tables the cross-reader check (scripts/maintain_readers.py) reads.
// Skipped unless ARTIO_MAINTAIN_FIXTURE_DIR names a directory:
//
//	ARTIO_MAINTAIN_FIXTURE_DIR=/tmp/fx go test ./internal/maintain -run TestWriteReaderFixture -v
//	.bench-venv/bin/python scripts/maintain_readers.py /tmp/fx/fixture.json
//
// Each table is built through the CDC sink as merge-on-read, so it holds
// equality delete files; its head is recorded, it is compacted, and the head is
// recorded again. The expected rows of both snapshots come from the engine's own
// reader, which the other tests in this package hold equal to copy-on-write.

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
	"github.com/xogtatech/artio-etl/internal/targets"
)

type fixtureTable struct {
	Name          string     `json:"name"`
	Metadata      string     `json:"metadata"`
	PreSnapshot   int64      `json:"preSnapshot"`
	PostSnapshot  int64      `json:"postSnapshot"`
	Columns       []string   `json:"columns"`
	Pre           [][]string `json:"pre,omitempty"`
	Post          [][]string `json:"post,omitempty"`
	Count         int        `json:"count"`
	SumScore      int64      `json:"sumScore"`
	DataBefore    int        `json:"dataFilesBefore"`
	DeleteBefore  int        `json:"deleteFilesBefore"`
	DataAfter     int        `json:"dataFilesAfter"`
	DeleteAfter   int        `json:"deleteFilesAfter"`
	CompactMs     int64      `json:"compactMs"`
	EngineReadPre int64      `json:"engineReadPreMs"`
	EngineReadPos int64      `json:"engineReadPostMs"`
	BytesRead     int64      `json:"bytesRead"`
	BytesWritten  int64      `json:"bytesWritten"`
}

func render(f *frame.Frame) ([]string, [][]string) {
	cols := make([]string, len(f.Fields))
	for i, fl := range f.Fields {
		cols[i] = fl.Name
	}
	var rows [][]string
	for r := 0; r < f.NumRows(); r++ {
		row := make([]string, len(cols))
		for c := range cols {
			v := f.At(r, c)
			switch {
			case v.Null:
				row[c] = "NULL"
			case v.Kind == frame.KindTimestamp:
				row[c] = v.T.UTC().Format("2006-01-02T15:04:05.000000")
			default:
				row[c] = v.String()
			}
		}
		rows = append(rows, row)
	}
	sort.Slice(rows, func(i, j int) bool { return strings.Join(rows[i], "\x00") < strings.Join(rows[j], "\x00") })
	return cols, rows
}

func timedScan(t *testing.T, tbl *icetable.Table) (*frame.Frame, int64) {
	t.Helper()
	start := time.Now()
	f, err := sources.ScanTable(context.Background(), tbl, iceberg.AlwaysTrue{})
	if err != nil {
		t.Fatal(err)
	}
	return f, time.Since(start).Milliseconds()
}

func TestWriteReaderFixture(t *testing.T) {
	dir := os.Getenv("ARTIO_MAINTAIN_FIXTURE_DIR")
	if dir == "" {
		t.Skip("ARTIO_MAINTAIN_FIXTURE_DIR is not set")
	}
	ctx := context.Background()
	wh := filepath.Join(dir, "warehouse")
	_ = os.RemoveAll(dir)
	if err := os.MkdirAll(wh, 0o755); err != nil {
		t.Fatal(err)
	}
	cat := catalogAt(t, wh)
	var out []fixtureTable
	for _, name := range []string{"replace", "historized"} {
		table := "fx." + name
		var s *targets.CDCSink
		if name == "replace" {
			s = open(t, cat, replaceTarget(table, "merge-on-read"))
		} else {
			s = open(t, cat, histTarget(table, "merge-on-read"))
		}
		for i, b := range randomScript(5, 40, 30) {
			if len(b) > 0 {
				apply(t, s, int64(i+1), i+1, b...)
			}
		}
		out = append(out, compactAndRecord(t, cat, table, name, true))
	}
	_ = ctx

	// The size case: about 200 small data files and 200 delete files over a
	// table of 200k rows, written the way a stream writes them.
	if os.Getenv("ARTIO_MAINTAIN_FIXTURE_SKIP_PERF") == "" {
		table := "fx.perf"
		s := open(t, cat, replaceTarget(table, "merge-on-read"))
		const seedRows, batches = 200_000, 200
		seed := make([]chg, 0, seedRows)
		for k := int64(1); k <= seedRows; k++ {
			seed = append(seed, chg{k, fmt.Sprintf("name-%d", k), k % 1000, "I"})
		}
		apply(t, s, 1, 1, seed...)
		next := int64(seedRows)
		for b := 0; b < batches; b++ {
			var cs []chg
			for j := int64(0); j < 400; j++ {
				k := (int64(b)*7919+j*104729)%seedRows + 1
				cs = append(cs, chg{k, fmt.Sprintf("name-%d-%d", k, b), (k + int64(b)) % 1000, "U"})
			}
			for j := int64(0); j < 40; j++ {
				next++
				cs = append(cs, chg{next, fmt.Sprintf("name-%d", next), next % 1000, "I"})
			}
			// Updates and inserts above never repeat a key within a batch: the
			// update keys step by a prime across a range far larger than 400.
			apply(t, s, int64(b+2), b+2, cs...)
		}
		out = append(out, compactAndRecord(t, cat, table, "perf", false))
	}
	raw, _ := json.MarshalIndent(out, "", " ")
	if err := os.WriteFile(filepath.Join(dir, "fixture.json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote %s", filepath.Join(dir, "fixture.json"))
	for _, ft := range out {
		t.Logf("%-10s data %d -> %d, deletes %d -> %d, compact %dms (%d B read, %d B written), engine read %dms -> %dms, %d rows",
			ft.Name, ft.DataBefore, ft.DataAfter, ft.DeleteBefore, ft.DeleteAfter, ft.CompactMs, ft.BytesRead, ft.BytesWritten, ft.EngineReadPre, ft.EngineReadPos, ft.Count)
	}
}

func compactAndRecord(t *testing.T, cat catalogT, table, name string, withRows bool) fixtureTable {
	t.Helper()
	ctx := context.Background()
	ft := fixtureTable{Name: name}
	tbl, err := cat.LoadTable(ctx, ident(table))
	if err != nil {
		t.Fatal(err)
	}
	ft.PreSnapshot = tbl.CurrentSnapshot().SnapshotID
	// Read twice and keep the second: the first pays for a cold file cache.
	f, ms := timedScan(t, tbl)
	f, ms = timedScan(t, tbl)
	ft.EngineReadPre = ms
	cols, rows := render(f)
	ft.Columns, ft.Count = cols, f.NumRows()
	if withRows {
		ft.Pre = rows
	}
	rep, err := Compact(ctx, cat, ident(table), Options{})
	if err != nil {
		t.Fatal(err)
	}
	ft.DataBefore, ft.DeleteBefore, ft.DataAfter, ft.DeleteAfter = rep.DataFilesBefore, rep.DeleteFilesBefore, rep.DataFilesAfter, rep.DeleteFilesAfter
	ft.CompactMs, ft.BytesRead, ft.BytesWritten = rep.DurationMs, rep.BytesRead, rep.BytesWritten
	tbl, err = cat.LoadTable(ctx, ident(table))
	if err != nil {
		t.Fatal(err)
	}
	ft.PostSnapshot = tbl.CurrentSnapshot().SnapshotID
	ft.Metadata = tbl.MetadataLocation()
	f, ms = timedScan(t, tbl)
	f, ms = timedScan(t, tbl)
	ft.EngineReadPos = ms
	_, rowsPost := render(f)
	if fmt.Sprint(rowsPost) != fmt.Sprint(rows) {
		t.Fatalf("%s: compaction changed what the engine reads", name)
	}
	if withRows {
		ft.Post = rowsPost
	}
	si := -1
	for i, c := range cols {
		if c == "score" {
			si = i
		}
	}
	for r := 0; r < f.NumRows(); r++ {
		ft.SumScore += f.At(r, si).I
	}
	return ft
}
