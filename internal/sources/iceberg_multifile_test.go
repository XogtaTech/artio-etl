package sources

import (
	"context"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// writeMultiFileTable builds lake.bench.events through the repo's writer the
// way the fifth-round prep does (one large Append of 1Mi-row chunks), with a
// small target file size so the writer rolls to several data files, each
// holding several row groups.
func writeMultiFileTable(t *testing.T, rows, target, split int) (Catalogs, *icetable.Table) {
	t.Helper()
	ctx := context.Background()
	cats := Catalogs{"lake": {Kind: "hadoop", Warehouse: t.TempDir()}}
	cat, err := openCatalog(ctx, "lake", cats["lake"])
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"bench"}, nil); err != nil {
		t.Fatal(err)
	}
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "event_id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String},
	)
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"bench", "events"}, schema,
		icecatalog.WithProperties(iceberg.Properties{"write.target-file-size-bytes": itoa(target), "read.split.target-size": itoa(split)}))
	if err != nil {
		t.Fatal(err)
	}
	as := arrow.NewSchema([]arrow.Field{
		{Name: "event_id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "region", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	const chunk = 1 << 16
	var recs []arrow.Record
	for lo := 0; lo < rows; lo += chunk {
		hi := min(lo+chunk, rows)
		b := array.NewRecordBuilder(memory.DefaultAllocator, as)
		for i := lo; i < hi; i++ {
			b.Field(0).(*array.Int64Builder).Append(int64(i))
			b.Field(1).(*array.StringBuilder).Append("region-" + itoa(i%97))
		}
		recs = append(recs, b.NewRecord())
		b.Release()
	}
	rdr, err := array.NewRecordReader(as, recs)
	if err != nil {
		t.Fatal(err)
	}
	txn := tbl.NewTransaction()
	if err := txn.Append(ctx, rdr, nil); err != nil {
		t.Fatal(err)
	}
	if tbl, err = txn.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return cats, tbl
}

func itoa(n int) string { return string(appendInt(nil, n)) }
func appendInt(b []byte, n int) []byte {
	if n >= 10 {
		b = appendInt(b, n/10)
	}
	return append(b, byte('0'+n%10))
}

// The bug this guards: iceberg-go cuts a Parquet file larger than
// read.split.target-size into byte-range tasks that all name the same file. The
// engine's reader treated the task with Start 0 as the whole file, so at 50M
// rows (files of 22 row groups, over 128 MiB) it returned the leading row
// groups twice, and a copy-on-write replace listed one path twice.
func TestMultiFileMultiRowGroupIcebergTableIsReadOnce(t *testing.T) {
	const rows = 3_500_000
	// split size 1 KiB: every file with two or more row groups is split.
	cats, tbl := writeMultiFileTable(t, rows, 20<<10, 1<<10)
	ctx := context.Background()

	raw, err := tbl.Scan().PlanFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	perFile := map[string]int{}
	for _, tk := range raw {
		perFile[tk.File.FilePath()]++
	}
	if len(perFile) < 3 {
		t.Fatalf("fixture wrote %d files, want >= 3", len(perFile))
	}
	if len(raw) == len(perFile) {
		t.Fatalf("fixture precondition: iceberg-go split no file (%d tasks)", len(raw))
	}

	tasks, err := PlanWholeFiles(ctx, tbl.Scan())
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != len(perFile) {
		t.Fatalf("plan has %d tasks for %d files", len(tasks), len(perFile))
	}
	seen := map[string]bool{}
	var planned int64
	for _, tk := range tasks {
		p := tk.File.FilePath()
		if seen[p] {
			t.Errorf("data file %s planned twice", p)
		}
		seen[p] = true
		if tk.Start != 0 || tk.Length != tk.File.FileSizeBytes() {
			t.Errorf("%s: task covers [%d,+%d), file is %d bytes", p, tk.Start, tk.Length, tk.File.FileSizeBytes())
		}
		planned += tk.File.Count()
	}
	if planned != rows {
		t.Fatalf("planned rows = %d, want %d", planned, rows)
	}

	// the copy-on-write side: every path once
	tr, ok, err := OpenFiles(ctx, tbl, iceberg.AlwaysTrue{})
	if err != nil || !ok {
		t.Fatalf("OpenFiles: ok=%v err=%v", ok, err)
	}
	files := map[string]bool{}
	for _, p := range tr.Files {
		if files[p] {
			t.Errorf("OpenFiles lists %s twice", p)
		}
		files[p] = true
	}
	var n int
	for f, err := range tr.Batches {
		if err != nil {
			t.Fatal(err)
		}
		n += f.NumRows()
	}
	if n != rows {
		t.Errorf("OpenFiles rows = %d, want %d", n, rows)
	}

	cols := []contract.Column{{Name: "event_id", Type: "bigint", Keep: true}, {Name: "region", Type: "string", Keep: true}}
	for _, off := range []string{"", "0"} {
		t.Setenv("ARTIO_PQ_PAGE_PARALLEL", off)
		f, _, err := Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "bench.events"}, cols, nil, cats)
		if err != nil {
			t.Fatal(err)
		}
		if f.NumRows() != rows {
			t.Fatalf("page-parallel=%q: rows = %d, want %d", off, f.NumRows(), rows)
		}
		c, seenID := f.Col(0), make([]bool, rows)
		for i := 0; i < rows; i++ {
			id := c.At(i).I
			if seenID[id] {
				t.Fatalf("page-parallel=%q: event_id %d read twice", off, id)
			}
			seenID[id] = true
		}
	}
}

func TestWholeFileTasksMergesRangesOfOneFile(t *testing.T) {
	// the plan of a table whose big file iceberg-go split in two; PlanWholeFiles
	// is covered end to end above, this pins the merge on a hand-built plan.
	ctx := context.Background()
	_, tbl := writeMultiFileTable(t, 3_500_000, 20<<10, 1<<10)
	raw, _ := tbl.Scan().PlanFiles(ctx)
	rev := make([]icetable.FileScanTask, len(raw))
	for i, tk := range raw {
		rev[len(raw)-1-i] = tk // later ranges first: the earliest must still win
	}
	got := wholeFileTasks(rev)
	for _, tk := range got {
		if tk.Start != 0 || tk.Length != tk.File.FileSizeBytes() {
			t.Errorf("%s: [%d,+%d) of %d", tk.File.FilePath(), tk.Start, tk.Length, tk.File.FileSizeBytes())
		}
	}
}
