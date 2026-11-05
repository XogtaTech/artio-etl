package sources

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// writeStringFile writes one nullable string column, two row groups, with the
// writer properties given, and returns the file's bytes and the values (nil =
// null). The values mix a few repeated words, empty strings, nulls, and (when
// distinct is set) values that are all different, which is what makes a
// dictionary page outgrow its size limit and the chunk fall back to plain.
func writeStringFile(t *testing.T, rows int, distinct bool, opts ...parquet.WriterProperty) ([]byte, []*string) {
	t.Helper()
	sch := arrow.NewSchema([]arrow.Field{{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true}}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, sch)
	defer b.Release()
	sb := b.Field(0).(*array.StringBuilder)
	want := make([]*string, rows)
	for i := 0; i < rows; i++ {
		var v string
		switch {
		case i%11 == 3:
			sb.AppendNull()
			continue
		case i%7 == 0:
			v = ""
		case distinct && i > rows/3:
			v = fmt.Sprintf("distinct-value-%d-%d", i, i*7919)
		default:
			v = []string{"north", "south", "east", "west", "x"}[i%5]
		}
		sb.Append(v)
		want[i] = &v
	}
	rec := b.NewRecord()
	defer rec.Release()
	props := parquet.NewWriterProperties(append([]parquet.WriterProperty{
		parquet.WithCompression(compress.Codecs.Zstd), parquet.WithBatchSize(64),
		parquet.WithMaxRowGroupLength(int64(rows/2 + 1)),
	}, opts...)...)
	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(sch, &buf, props, pqarrow.NewArrowWriterProperties())
	if err != nil {
		t.Fatal(err)
	}
	tbl := array.NewTableFromRecords(sch, []arrow.RecordBatch{rec})
	defer tbl.Release()
	if err := w.WriteTable(tbl, int64(rows/2+1)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes(), want
}

// The direct string decode returns, cell for cell, what the values written
// are (the Arrow reader reads the same bytes back as the reference), for plain
// pages, dictionary pages, and a chunk whose dictionary outgrows its page limit
// and continues in plain pages, with nulls and empty strings, in batches
// smaller than, spanning, and larger than a page, and across a seek.
func TestDirectStringDecodeMatchesTheArrowPath(t *testing.T) {
	const rows = 6000
	for _, c := range []struct {
		name     string
		distinct bool
		opts     []parquet.WriterProperty
		dict     bool // some page of the chunk is dictionary-encoded
		plain    bool // some data page is plain
	}{
		{"plain pages", false, []parquet.WriterProperty{parquet.WithDictionaryDefault(false), parquet.WithDataPageSize(1024)}, false, true},
		{"dictionary pages", false, []parquet.WriterProperty{parquet.WithDictionaryDefault(true), parquet.WithDataPageSize(1024)}, true, false},
		{"dictionary falling back to plain", true, []parquet.WriterProperty{parquet.WithDictionaryDefault(true), parquet.WithDictionaryPageSizeLimit(512), parquet.WithDataPageSize(1024)}, true, true},
		{"one big page", false, []parquet.WriterProperty{parquet.WithDictionaryDefault(false), parquet.WithDataPageSize(1 << 24)}, false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			data, want := writeStringFile(t, rows, c.distinct, c.opts...)
			rdr, err := file.NewParquetReader(bytes.NewReader(data))
			if err != nil {
				t.Fatal(err)
			}
			defer rdr.Close()
			enc := map[parquet.Encoding]bool{}
			for g := 0; g < rdr.NumRowGroups(); g++ {
				cm, _ := rdr.MetaData().RowGroup(g).ColumnChunk(0)
				for _, e := range cm.Encodings() {
					enc[e] = true
				}
			}
			isDict := enc[parquet.Encodings.RLEDict] || enc[parquet.Encodings.PlainDict]
			if isDict != c.dict {
				t.Fatalf("dictionary encoding present = %v, want %v (%v)", isDict, c.dict, enc)
			}
			if c.plain && !enc[parquet.Encodings.Plain] {
				t.Fatalf("no plain pages written (%v)", enc)
			}
			// The Arrow reader, the reference, agrees with what was written.
			fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{BatchSize: 500}, memory.DefaultAllocator)
			if err != nil {
				t.Fatal(err)
			}
			tbl, err := fr.ReadTable(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer tbl.Release()
			at := 0
			for _, chunk := range tbl.Column(0).Data().Chunks() {
				sa := chunk.(*array.String)
				for i := 0; i < sa.Len(); i++ {
					if (want[at] == nil) != sa.IsNull(i) || (want[at] != nil && sa.Value(i) != *want[at]) {
						t.Fatalf("reference row %d differs", at)
					}
					at++
				}
			}
			if at != rows {
				t.Fatalf("reference has %d rows, want %d", at, rows)
			}
			contig0, scat0 := strContigPages.Load(), strScatteredPages.Load()
			defer func() {
				if c.plain && strContigPages.Load() == contig0 {
					t.Error("the contiguous-page copy was never taken")
				}
				if c.dict && strScatteredPages.Load() == scat0 {
					t.Error("the dictionary-page path was never taken")
				}
			}()
			for _, batch := range []int{1, 7, 100, 1000, 1 << 17} {
				rowBase := 0
				for g := 0; g < rdr.NumRowGroups(); g++ {
					rgr := rdr.RowGroup(g)
					n := int(rgr.NumRows())
					segs := segmentRanges([]rowRange{{0, int64(n)}}, batch)
					if g == 1 && batch == 100 {
						// leave gaps, so streamStrings seeks
						segs = segmentRanges([]rowRange{{3, 40}, {500, 300}, {int64(n - 20), 20}}, batch)
					}
					ch := make(chan strBatch, 4)
					go streamStrings(context.Background(), rgr, 0, segs, ch)
					si := 0
					for sb := range ch {
						if sb.err != nil {
							t.Fatal(sb.err)
						}
						start := int(segs[si].start)
						si++
						for i, cell := range sb.cells {
							w := want[rowBase+start+i]
							isNull := sb.nulls != nil && sb.nulls[i>>6]>>(uint(i)&63)&1 == 1
							if (w == nil) != isNull {
								t.Fatalf("batch %d rg %d row %d: null = %v, want %v", batch, g, start+i, isNull, w == nil)
							}
							if w != nil && cell != *w {
								t.Fatalf("batch %d rg %d row %d: %q, want %q", batch, g, start+i, cell, *w)
							}
						}
					}
					if si != len(segs) {
						t.Fatalf("got %d batches, want %d", si, len(segs))
					}
					rowBase += n
				}
			}
		})
	}
}

// BenchmarkDirectStrings decodes 1M cells of a dictionary column (a dozen
// short values) and of a plain column (25-byte distinct values), in memory.
func BenchmarkDirectStrings(b *testing.B) {
	for _, c := range []struct {
		name string
		dict bool
		val  func(i int) string
	}{
		{"dictionary", true, func(i int) string { return fmt.Sprintf("r%d", i*7%13) }},
		{"plain", false, func(i int) string { return fmt.Sprintf("user%08d@example.com", i*7919) }},
	} {
		b.Run(c.name, func(b *testing.B) {
			const rows = 1 << 20
			sch := arrow.NewSchema([]arrow.Field{{Name: "s", Type: arrow.BinaryTypes.String}}, nil)
			bld := array.NewRecordBuilder(memory.DefaultAllocator, sch)
			for i := 0; i < rows; i++ {
				bld.Field(0).(*array.StringBuilder).Append(c.val(i))
			}
			rec := bld.NewRecord()
			tbl := array.NewTableFromRecords(sch, []arrow.RecordBatch{rec})
			var buf bytes.Buffer
			props := parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Zstd), parquet.WithDictionaryDefault(c.dict))
			w, err := pqarrow.NewFileWriter(sch, &buf, props, pqarrow.NewArrowWriterProperties())
			if err != nil {
				b.Fatal(err)
			}
			if err := w.WriteTable(tbl, rows); err != nil {
				b.Fatal(err)
			}
			w.Close()
			rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
			if err != nil {
				b.Fatal(err)
			}
			defer rdr.Close()
			segs := segmentRanges([]rowRange{{0, rows}}, 1<<17)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				ch := make(chan strBatch, 2)
				go streamStrings(context.Background(), rdr.RowGroup(0), 0, segs, ch)
				for sb := range ch {
					if sb.err != nil {
						b.Fatal(sb.err)
					}
				}
			}
		})
	}
}
