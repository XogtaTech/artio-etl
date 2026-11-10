package targets

import (
	"bytes"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/compress"
)

// The pooled decoder returns what the encoder was given, from many goroutines
// at once, into a destination that is reused.
func TestZstdPooledDecodeRoundTrips(t *testing.T) {
	codec, err := compress.GetCodec(compress.Codecs.Zstd)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := codec.(*fastZstd); !ok {
		t.Skip("the fast codec is not registered")
	}
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var dst []byte
			for i := 0; i < 50; i++ {
				src := bytes.Repeat([]byte{byte(g), byte(i), 7, 9}, 1000+g*37+i)
				enc := codec.Encode(nil, src)
				var err error
				dst, err = codec.(compress.ErrorCodec).DecodeWithError(dst, enc)
				if err != nil || !bytes.Equal(dst, src) {
					t.Errorf("goroutine %d round %d: err=%v equal=%v", g, i, err, bytes.Equal(dst, src))
					return
				}
			}
		}()
	}
	wg.Wait()
}
