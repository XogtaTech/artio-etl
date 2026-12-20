package targets

import (
	"bytes"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"testing"

	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/klauspost/compress/zstd"
)

// The registered zstd codec is ours, what it encodes decodes through arrow-go's
// own decoder to the input, at the default level and at an explicit one, and
// it is the fast-encoder variant (its frames differ from arrow-go's only in
// the literal-entropy choice, so sizes are within a hair of each other).
func TestFastZstdRoundTrips(t *testing.T) {
	codec, err := compress.GetCodec(compress.Codecs.Zstd)
	if err != nil {
		t.Fatal(err)
	}
	fast, ok := codec.(*fastZstd)
	if !ok {
		t.Fatalf("registered zstd codec is %T, want *fastZstd", codec)
	}
	rng := rand.New(rand.NewSource(7))
	var src []byte
	for i := 0; i < 200000; i++ {
		src = append(src, byte('a'+rng.Intn(6)))
	}
	for _, level := range []int{compress.DefaultCompressionLevel, 1, 3, 9} {
		enc := fast.EncodeLevel(nil, src, level)
		dec, err := compress.Decode(fast, make([]byte, len(src)), enc)
		if err != nil {
			t.Fatalf("level %d: %v", level, err)
		}
		if !bytes.Equal(dec, src) {
			t.Fatalf("level %d: round trip differs", level)
		}
		// arrow-go's decoder, independently
		d, _ := zstd.NewReader(nil)
		got, err := d.DecodeAll(enc, nil)
		d.Close()
		if err != nil || !bytes.Equal(got, src) {
			t.Fatalf("level %d: klauspost decoder: %v", level, err)
		}
		if int64(len(enc)) > fast.CompressBound(int64(len(src))) {
			t.Fatalf("level %d: %d bytes over the compress bound", level, len(enc))
		}
	}
	if len(fast.Encode(nil, nil)) == 0 {
		t.Fatal("an empty input still has a frame")
	}
}
