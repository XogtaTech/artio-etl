package targets

import (
	"io"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// JSONValue renders a value as the jsonl target writes it: containers as
// JSON arrays and objects, scalars as their own JSON types, null as nil. A
// Kafka delivery renders each message with it, so a message and a jsonl line
// of the same row are the same object.
func JSONValue(v frame.Value) any { return jsonValueOf(v) }

// OpenParquetTo is the Parquet target's writer over a file the caller
// opened: a delivery stages its file under a name of its own, on a local
// disk or over SFTP, and commits it by renaming. The schema, encodings and
// row groups are the Parquet target's. Close finishes the file and closes
// w; the Written it returns names path.
func OpenParquetTo(fields []frame.Field, path string, w io.WriteCloser) (*Writer, error) {
	return openWriterSpec(fields, path, "", "deliver", Options{Format: "parquet"}, &parquetSpec{
		schema: arrowSchemaOf(fields),
		props:  parquetProps(fields),
		path:   path,
		create: func(string) (io.WriteCloser, error) { return w, nil },
	})
}
