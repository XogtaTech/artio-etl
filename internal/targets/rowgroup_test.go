package targets

import (
	"context"
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

// rgInts is n rows of two integer columns, 16 bytes a row in memory, so a byte
// target converts to a row count that is easy to reason about.
func rgInts(t *testing.T, n int) *frame.Frame {
	t.Helper()
	f := frame.NewSized([]frame.Field{{Name: "a", Kind: frame.KindInt}, {Name: "b", Kind: frame.KindInt}}, n)
	for i := 0; i < n; i++ {
		if err := f.Append([]frame.Value{frame.Int(int64(i)), frame.Int(int64(i) * 3)}); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

// groupRows is the row count of every row group of a Parquet file.
func groupRows(t *testing.T, path string) []int64 {
	t.Helper()
	r, err := file.OpenParquetFile(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var out []int64
	for i := 0; i < r.NumRowGroups(); i++ {
		out = append(out, r.RowGroup(i).NumRows())
	}
	return out
}

func sum(v []int64) (n int64) {
	for _, x := range v {
		n += x
	}
	return
}

// Many small batches land as a few row groups of about the target, and the
// last, short one is what is left.
func TestRowGroupsFollowTheByteTargetNotTheBatch(t *testing.T) {
	t.Setenv("ARTIO_PQ_ROW_GROUP_BYTES", itoa(2<<20)) // ~131K rows of 16 bytes
	const rows = 400_000
	f := rgInts(t, rows)
	got, err := WriteStream(frame.Batches(f, 1000), f.Fields, "t.rg", "overwrite",
		Options{Warehouse: t.TempDir(), Format: "parquet"})
	if err != nil {
		t.Fatal(err)
	}
	g := groupRows(t, got.Files[0])
	if sum(g) != rows {
		t.Fatalf("row groups hold %d rows, want %d: %v", sum(g), rows, g)
	}
	if len(g) < 3 || len(g) > 4 {
		t.Fatalf("%d row groups for 400K rows at a 2 MiB target, want 3 or 4: %v", len(g), g)
	}
	for _, n := range g[:len(g)-1] {
		if n < 100_000 || n > 160_000 {
			t.Errorf("a row group holds %d rows, want about 131K: %v", n, g)
		}
	}
}

// A batch bigger than the target is still one whole group, never split or lost.
func TestBatchLargerThanTheRowGroupTargetStillWrites(t *testing.T) {
	t.Setenv("ARTIO_PQ_ROW_GROUP_BYTES", itoa(1<<20))
	const rows = 300_000
	f := rgInts(t, rows)
	got, err := WriteStream(frame.Batches(f, rows), f.Fields, "t.big", "overwrite",
		Options{Warehouse: t.TempDir(), Format: "parquet"})
	if err != nil {
		t.Fatal(err)
	}
	if g := groupRows(t, got.Files[0]); len(g) != 1 || g[0] != rows {
		t.Fatalf("row groups %v, want one of %d", g, rows)
	}
}

// The bigger the target, the fewer the groups; the env override is the A/B knob.
func TestRowGroupBytesOverrideAndPrecedence(t *testing.T) {
	if got := rowGroupTargetBytes(0); got != RowGroupBytes {
		t.Fatalf("default %d, want %d", got, RowGroupBytes)
	}
	if got := rowGroupTargetBytes(1 << 20); got != 1<<20 {
		t.Fatalf("table property %d, want 1 MiB", got)
	}
	t.Setenv("ARTIO_PQ_ROW_GROUP_BYTES", "4096")
	if got := rowGroupTargetBytes(1 << 20); got != 4096 {
		t.Fatalf("env %d, want it to win over the table", got)
	}
	t.Setenv("ARTIO_PQ_ROW_GROUP_BYTES", "junk")
	if got := rowGroupTargetBytes(0); got != RowGroupBytes {
		t.Fatalf("unparsable env gave %d, want the default", got)
	}
}

// The Iceberg table's write.parquet.row-group-size-bytes sets the cut when the
// table has one, and write.parquet.row-group-size-limit stays a row ceiling.
func TestIcebergTableRowGroupProperties(t *testing.T) {
	ctx := context.Background()
	cat, err := icecatalog.Load(ctx, "lake", iceberg.Properties{"type": "hadoop", "warehouse": t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	f := rgInts(t, 300_000)
	tgt := contract.Target{Block: "b", Format: "iceberg", Catalog: "lake", Table: "gold.rg", Load: contract.Load{Mode: "overwrite"}}
	write := func(mode string) {
		t.Helper()
		tgt.Load.Mode = mode
		if _, err := WriteIcebergStream(ctx, cat, tgt, frame.Batches(f, 1000), f.Fields, nil, memory.Budget{}, 0, 1); err != nil {
			t.Fatal(err)
		}
	}
	setProps := func(p iceberg.Properties) {
		t.Helper()
		tbl, err := cat.LoadTable(ctx, identifier(tgt.Table))
		if err != nil {
			t.Fatal(err)
		}
		txn := tbl.NewTransaction()
		if err := txn.SetProperties(p); err != nil {
			t.Fatal(err)
		}
		if _, err := txn.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	groups := func() []int64 {
		t.Helper()
		tbl, err := cat.LoadTable(ctx, identifier(tgt.Table))
		if err != nil {
			t.Fatal(err)
		}
		tasks, err := tbl.Scan().PlanFiles(ctx)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("plan: %v, %d files", err, len(tasks))
		}
		return groupRows(t, tasks[0].File.FilePath())
	}

	write("overwrite")
	if g := groups(); sum(g) != 300_000 || len(g) > 2 {
		t.Fatalf("default target: %v, want at most two groups (the row cap is %d)", g, MaxRowGroupRows)
	}
	setProps(iceberg.Properties{icetable.ParquetRowGroupSizeBytesKey: itoa(1 << 20)}) // ~65K rows
	write("overwrite")
	g := groups()
	if sum(g) != 300_000 || len(g) < 4 || len(g) > 5 {
		t.Fatalf("1 MiB table target: %v, want 4 or 5 groups", g)
	}
	setProps(iceberg.Properties{icetable.ParquetRowGroupLimitKey: "50000"})
	write("overwrite")
	g = groups()
	if sum(g) != 300_000 {
		t.Fatalf("row limit lost rows: %v", g)
	}
	for _, n := range g[:len(g)-1] {
		if n > 50_000+1000 {
			t.Fatalf("row limit 50000 exceeded: %v", g)
		}
	}
	// the data round-trips
	if got := scan(t, cat, tgt.Table); got.NumRows() != 300_000 {
		t.Fatalf("scan reads %d rows", got.NumRows())
	}
}

func itoa(n int) string { return strconv.Itoa(n) }
