package targets

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"

	"github.com/xogtatech/artio-etl/internal/contract"
)

func codecsOf(t *testing.T, glob string) map[compress.Compression]bool {
	t.Helper()
	files, _ := filepath.Glob(glob)
	if len(files) == 0 {
		t.Fatalf("no files match %s", glob)
	}
	out := map[compress.Compression]bool{}
	for _, f := range files {
		r, err := file.OpenParquetFile(f, false)
		if err != nil {
			t.Fatal(err)
		}
		md := r.MetaData()
		for g := 0; g < md.NumRowGroups(); g++ {
			rg := md.RowGroup(g)
			for c := 0; c < rg.NumColumns(); c++ {
				ch, _ := rg.ColumnChunk(c)
				out[ch.Compression()] = true
			}
		}
		r.Close()
	}
	return out
}

// stringDictOf reports whether any file matching glob holds column col (a
// string) as a dictionary.
func stringDictOf(t *testing.T, glob string, col int) bool {
	t.Helper()
	files, _ := filepath.Glob(glob)
	if len(files) == 0 {
		t.Fatalf("no files match %s", glob)
	}
	for _, f := range files {
		r, err := file.OpenParquetFile(f, false)
		if err != nil {
			t.Fatal(err)
		}
		md := r.MetaData()
		for g := 0; g < md.NumRowGroups(); g++ {
			if ch, _ := md.RowGroup(g).ColumnChunk(col); ch.HasDictionaryPage() {
				r.Close()
				return true
			}
		}
		r.Close()
	}
	return false
}

// versionsOf reports the format versions recorded in the footers of the files
// matching glob.
func versionsOf(t *testing.T, glob string) map[parquet.Version]bool {
	t.Helper()
	files, _ := filepath.Glob(glob)
	if len(files) == 0 {
		t.Fatalf("no files match %s", glob)
	}
	out := map[parquet.Version]bool{}
	for _, f := range files {
		r, err := file.OpenParquetFile(f, false)
		if err != nil {
			t.Fatal(err)
		}
		out[r.MetaData().Version()] = true
		r.Close()
	}
	return out
}

// An Iceberg table's data files are Snappy, Parquet format 1.0, by default,
// whichever path wrote them (the direct writers, a merge through iceberg-go);
// so are a Parquet target's. That is the floor of Cloudera CDP 7.1.9 (see
// icebergParquetProps). A table's own codec property overrides.
func TestDefaultCodecs(t *testing.T) {
	ctx := context.Background()
	wh := t.TempDir()
	cat, err := icecatalog.Load(ctx, "lake", iceberg.Properties{"type": "hadoop", "warehouse": wh})
	if err != nil {
		t.Fatal(err)
	}
	f := profileFrame(t, [][3]any{{int64(1), "Toronto", "d1"}, {int64(2), "Ottawa", "d1"}})
	fast := contract.Target{Block: "b", Format: "iceberg", Catalog: "lake", Table: "gold.fast", Load: contract.Load{Mode: "overwrite"}}
	if _, err := WriteIceberg(ctx, cat, fast, f, nil); err != nil {
		t.Fatal(err)
	}
	fastFiles := filepath.Join(wh, "gold", "fast", "data", "*.parquet")
	if got := codecsOf(t, fastFiles); len(got) != 1 || !got[compress.Codecs.Snappy] {
		t.Fatalf("direct-written Iceberg files: codecs %v, want snappy only", got)
	}
	if got := versionsOf(t, fastFiles); len(got) != 1 || !got[parquet.V1_0] {
		t.Fatalf("direct-written Iceberg files: footer versions %v, want 1.0 (Impala 4.0 reads no other)", got)
	}
	// Under snappy a string dictionary shrinks the file, so it is kept.
	if !stringDictOf(t, fastFiles, 1) {
		t.Fatal("snappy Iceberg files have no string dictionary")
	}
	// The table records the encoding, for iceberg-go's own writer.
	tbl, err := cat.LoadTable(ctx, identifier("gold.fast"))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range CreateProperties() {
		if k == "format-version" {
			if got := tbl.Metadata().FormatVersion(); got != 2 {
				t.Errorf("created at format version %d, want 2 (Iceberg 1.3 reads up to 2)", got)
			}
			continue
		}
		if got := tbl.Properties()[k]; got != v {
			t.Errorf("created table: %s = %q, want %q", k, got, v)
		}
	}
	// The merge writes through the same direct writers.
	scd := contract.Target{Block: "b", Format: "iceberg", Catalog: "lake", Table: "gold.scd",
		Load: contract.Load{Mode: "scd2", Keys: []string{"cust_id"}, EffectiveFrom: "updated_ts", TrackedColumns: []string{"city"}}}
	if _, err := WriteIceberg(ctx, cat, scd, f, nil); err != nil {
		t.Fatal(err)
	}
	if got := codecsOf(t, filepath.Join(wh, "gold", "scd", "data", "*.parquet")); len(got) != 1 || !got[compress.Codecs.Snappy] {
		t.Fatalf("merge-written Iceberg files: codecs %v, want snappy only", got)
	}
	// A table property wins.
	txn := tbl.NewTransaction()
	if err := txn.SetProperties(iceberg.Properties{"write.parquet.compression-codec": "zstd"}); err != nil {
		t.Fatal(err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := WriteIceberg(ctx, cat, fast, f, nil); err != nil {
		t.Fatal(err)
	}
	if got := codecsOf(t, fastFiles); !got[compress.Codecs.Zstd] {
		t.Fatalf("table codec property ignored: %v", got)
	}

	pq := t.TempDir()
	if _, err := Write(f, "out.plain", "overwrite", Options{Warehouse: pq, Format: "parquet"}); err != nil {
		t.Fatal(err)
	}
	plain := filepath.Join(pq, "out", "plain", "*.parquet")
	if got := codecsOf(t, plain); len(got) != 1 || !got[compress.Codecs.Snappy] {
		t.Fatalf("Parquet target files: codecs %v, want snappy only", got)
	}
	if got := versionsOf(t, plain); len(got) != 1 || !got[parquet.V1_0] {
		t.Fatalf("Parquet target files: footer versions %v, want 1.0", got)
	}
	if !stringDictOf(t, plain, 1) {
		t.Fatal("Parquet target files have no string dictionary")
	}
}
