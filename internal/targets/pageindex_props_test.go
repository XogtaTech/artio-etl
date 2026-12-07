package targets

import (
	"testing"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func TestWriterPropsCarryPageIndex(t *testing.T) {
	fields := []frame.Field{{Name: "a", Kind: frame.KindInt}}
	p := parquetProps(fields)
	if !p.PageIndexEnabled() || p.DataPageSize() != defaultPageBytes {
		t.Fatalf("plain parquet props: index=%v page=%d", p.PageIndexEnabled(), p.DataPageSize())
	}
	ip, ok := icebergParquetProps(fields, iceberg.Properties{})
	if !ok || !ip.PageIndexEnabled() || ip.DataPageSize() != defaultPageBytes {
		t.Fatalf("iceberg props: ok=%v index=%v page=%d", ok, ip.PageIndexEnabled(), ip.DataPageSize())
	}
	ip, _ = icebergParquetProps(fields, iceberg.Properties{icetable.ParquetPageSizeBytesKey: "4096"})
	if ip.DataPageSize() != 4096 {
		t.Fatalf("the table's page size is ignored: %d", ip.DataPageSize())
	}
	t.Setenv("ARTIO_PQ_PAGE_INDEX", "0")
	if p := parquetProps(fields); p.PageIndexEnabled() {
		t.Fatal("ARTIO_PQ_PAGE_INDEX=0 left the page index on")
	}
	if p, _ := icebergParquetProps(fields, iceberg.Properties{}); p.PageIndexEnabled() {
		t.Fatal("ARTIO_PQ_PAGE_INDEX=0 left the page index on (iceberg)")
	}
}
