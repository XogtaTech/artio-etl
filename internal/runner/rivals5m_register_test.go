package runner

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/sources"
)

// TestRivals5mRegister is the hand-off of the EBCDIC shape's second stage: it
// registers the Parquet files artio-extract wrote as an Iceberg table
// (lake.bench.txn_extract) without copying a row. The engine reads Parquet only
// through an Iceberg catalog, so this is how the round presents the extract's
// output to it, the same way the other shapes' lake is presented.
//
//	R5M_REGISTER=<dir of *.parquet> R5M_DIR=/tmp/rivals5m/lake-extract go test ./internal/runner -run Rivals5mRegister
func TestRivals5mRegister(t *testing.T) {
	src, dir := os.Getenv("R5M_REGISTER"), os.Getenv("R5M_DIR")
	if src == "" || dir == "" {
		t.Skip("set R5M_REGISTER (a directory of Parquet files) and R5M_DIR (the warehouse to create)")
	}
	files, err := filepath.Glob(filepath.Join(src, "*.parquet"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no Parquet files in %s (%v)", src, err)
	}
	sort.Strings(files)
	for i, f := range files {
		if files[i], err = filepath.Abs(f); err != nil {
			t.Fatal(err)
		}
	}
	rdr, err := file.OpenParquetFile(files[0], false)
	if err != nil {
		t.Fatal(err)
	}
	fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	as, err := fr.Schema()
	if err != nil {
		t.Fatal(err)
	}
	rdr.Close()
	schema, err := icetable.ArrowSchemaToIcebergWithFreshIDs(as, false)
	if err != nil {
		t.Fatal(err)
	}
	os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	cat, _, err := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: dir, Access: "readwrite"}}.OpenForWrite(ctx, "lake")
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"bench"}, nil); err != nil {
		t.Fatal(err)
	}
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"bench", "txn_extract"}, schema)
	if err != nil {
		t.Fatal(err)
	}
	txn := tbl.NewTransaction()
	if err := txn.AddDataFilesByPath(ctx, files, iceberg.Properties{}, false); err != nil {
		t.Fatalf("add files: %v", err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	t.Logf("registered %d files as bench.txn_extract (%s)", len(files), schema)
}
