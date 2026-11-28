package targets

import (
	"os"
	"sync"

	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/klauspost/compress/zstd"
)

// The zstd codec Parquet pages are compressed with.
//
// arrow-go's own codec builds its encoders with klauspost's
// WithAllLitEntropyCompression, which tries an entropy pass over every
// literal block whether or not it pays. Measured on 1 MiB pages of what the
// events lake holds (sequential ids, random cents, timestamps, short and long
// strings), the option costs 11% of encode throughput (315 against 350 MB/s
// on one thread) and buys nothing: the compressed size is the same to the
// byte on every one of the five pages. zstd is 36% of quality_gate's CPU, so
// the codec is replaced at start with one that differs in that option alone;
// decoding, the compress bound and the streaming forms are arrow-go's own.
// ARTIO_PQ_ZSTD_ALLLIT=1 keeps arrow-go's encoder for comparison.

type fullCodec interface {
	compress.ErrorCodec
	compress.StreamingCodec
}

// fastZstd is arrow-go's zstd codec with its own encoders.
type fastZstd struct {
	fullCodec
	pools [zstd.SpeedBestCompression + 1]sync.Pool
}

func init() {
	if os.Getenv("ARTIO_PQ_ZSTD_ALLLIT") == "1" {
		return
	}
	base, err := compress.GetCodec(compress.Codecs.Zstd)
	if err != nil {
		return
	}
	full, ok := base.(fullCodec)
	if !ok {
		return
	}
	compress.RegisterCodec(compress.Codecs.Zstd, &fastZstd{fullCodec: full})
}

// Decoding. arrow-go decodes every page through one process-wide zstd.Decoder
// built with klauspost's default concurrency, min(4, GOMAXPROCS): DecodeAll
// takes one of that many internal decoders and waits when they are in use. On
// the 48-thread box a scan of a 50M-row zstd lake therefore ran four page
// decodes at a time (the scan held 6.5 cores busy for 250 ms of
// join_window_agg while 41 sat idle). Here every caller draws a single-use
// decoder from a pool, so decoding scales with the callers; the bytes decoded
// are the same.
var zstdDecoders = sync.Pool{New: func() any {
	d, _ := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	return d
}}

func (c *fastZstd) Decode(dst, src []byte) []byte {
	out, err := c.DecodeWithError(dst, src)
	if err != nil {
		panic(err)
	}
	return out
}

func (c *fastZstd) DecodeWithError(dst, src []byte) ([]byte, error) {
	d := zstdDecoders.Get().(*zstd.Decoder)
	out, err := d.DecodeAll(src, dst[:0])
	zstdDecoders.Put(d)
	return out, err
}

func (c *fastZstd) encoder(level zstd.EncoderLevel) *zstd.Encoder {
	if level < zstd.SpeedFastest || level > zstd.SpeedBestCompression {
		level = zstd.SpeedDefault
	}
	if enc, ok := c.pools[level].Get().(*zstd.Encoder); ok {
		return enc
	}
	enc, _ := zstd.NewWriter(nil, zstd.WithZeroFrames(true), zstd.WithEncoderLevel(level), zstd.WithEncoderConcurrency(1))
	return enc
}

func (c *fastZstd) Encode(dst, src []byte) []byte {
	return c.EncodeLevel(dst, src, compress.DefaultCompressionLevel)
}

func (c *fastZstd) EncodeLevel(dst, src []byte, level int) []byte {
	// the level mapping arrow-go uses: Parquet's default means klauspost's
	compressLevel := zstd.EncoderLevelFromZstd(level)
	if level == compress.DefaultCompressionLevel {
		compressLevel = zstd.SpeedDefault
	}
	if compressLevel < zstd.SpeedFastest || compressLevel > zstd.SpeedBestCompression {
		compressLevel = zstd.SpeedDefault
	}
	enc := c.encoder(compressLevel)
	out := enc.EncodeAll(src, dst[:0])
	c.pools[compressLevel].Put(enc)
	return out
}
