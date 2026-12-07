package targets

import (
	"io"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// sinkFrame is 16 columns of ints, floats, strings and timestamps, the shape
// of the window_wide benchmark's output.
func sinkFrame(rows int) *frame.Frame {
	fields := make([]frame.Field, 16)
	for i := range fields {
		k := [4]frame.Kind{frame.KindInt, frame.KindFloat, frame.KindString, frame.KindTimestamp}[i%4]
		fields[i] = frame.Field{Name: "c" + strconv.Itoa(i), Kind: k}
	}
	f := frame.NewSized(fields, rows)
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for r := 0; r < rows; r++ {
		for c := range fields {
			switch fields[c].Kind {
			case frame.KindInt:
				f.Col(c).Append(frame.Int(int64(r)*int64(c+1) ^ int64(r>>3)))
			case frame.KindFloat:
				f.Col(c).Append(frame.Float(float64(r%100003) * 1.37))
			case frame.KindString:
				f.Col(c).Append(frame.Str("value-" + strconv.Itoa((r*7+c)%5000)))
			default:
				f.Col(c).Append(frame.Time(t0.Add(time.Duration(r) * time.Second)))
			}
		}
	}
	return f
}

// writeSinkFile writes f through the Iceberg writer's properties and the
// async sink to one file at path, and returns once the file is closed.
func writeSinkFile(f *frame.Frame, path string, batch int) error {
	props, _ := icebergParquetProps(f.Fields, iceberg.Properties{})
	w, err := openWriterSpec(f.Fields, "", "", "append", Options{Format: "parquet"}, &parquetSpec{
		schema: arrowSchemaOf(f.Fields), props: props, rowGroupBytes: rowGroupTargetBytes(0), path: path,
		create: func(p string) (io.WriteCloser, error) { return os.Create(p) },
	})
	if err != nil {
		return err
	}
	_, err = landStream(w, frame.Batches(f, batch))
	return err
}

// BenchmarkSinkWrite800Kx16 is the write of one file of 800K rows by 16
// columns, which is what each of window_wide's four files is, including the
// Close that flushes the last row group.
func BenchmarkSinkWrite800Kx16(b *testing.B) {
	f := sinkFrame(800_000)
	dir := b.TempDir()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := writeSinkFile(f, filepath.Join(dir, "b.parquet"), 65536); err != nil {
			b.Fatal(err)
		}
	}
}
