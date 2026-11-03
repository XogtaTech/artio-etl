package targets

import (
	"io"

	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/snappy"
)

// fastSnappy is the Snappy codec with the fast encoder.
//
// arrow-go registers a Snappy codec whose Encode is klauspost's "better" mode:
// a few percent smaller pages for about half the speed, and on a
// twenty-million-row Parquet write it was the largest single cost on the
// encoding goroutine, which is the one the whole pipeline waits for. The
// standard-speed encoder produces ordinary Snappy that every reader decodes
// the same way; only the ratio changes. Measured on the streaming benchmark's
// output the files grew nine percent (246 to 269 MiB for 19M rows of three
// integers and a string) and the write got a quarter faster end to end,
// which is the trade a pipeline bounded by its writer wants.
//
// Registered for the whole process in init, so the Iceberg and Parquet
// targets and the benchmark all write the same way. Decoding is unchanged.
type fastSnappy struct{}

func (fastSnappy) Encode(dst, src []byte) []byte { return s2.EncodeSnappy(dst, src) }

func (fastSnappy) EncodeLevel(dst, src []byte, _ int) []byte { return s2.EncodeSnappy(dst, src) }

func (fastSnappy) Decode(dst, src []byte) []byte {
	out, err := snappy.Decode(dst, src)
	if err != nil {
		panic(err)
	}
	return out
}

func (fastSnappy) NewReader(r io.Reader) io.ReadCloser { return io.NopCloser(snappy.NewReader(r)) }

func (fastSnappy) CompressBound(n int64) int64 { return int64(s2.MaxEncodedLen(int(n))) }

func (fastSnappy) NewWriter(w io.Writer) io.WriteCloser { return snappy.NewBufferedWriter(w) }

func (c fastSnappy) NewWriterLevel(w io.Writer, _ int) (io.WriteCloser, error) {
	return c.NewWriter(w), nil
}

func init() {
	compress.RegisterCodec(compress.Codecs.Snappy, fastSnappy{})
}
