package transforms

// Spark's keyed hashing: hash(expr, ...) and xxhash64(expr, ...).
//
// These exist in pipelines for bucketing, surrogate keys and salted joins,
// where the whole point is that the same row hashes the same everywhere — so
// "roughly like Murmur3" would be worse than nothing. The rules below follow
// Spark's catalyst encodings exactly:
//
//   - the seed starts at 42 and each argument folds into it in turn;
//   - integers are hashed as their 8-byte little-endian form (this engine's
//     ints are always 64-bit — a document written against an INT column will
//     differ, everything else matches);
//   - dates are the 4-byte day count since the epoch, timestamps the 8-byte
//     microsecond count;
//   - doubles go through float64bits with NaN canonicalised;
//   - booleans are a single byte, strings their raw UTF-8 bytes;
//   - nulls are skipped, and hashing nothing answers the bare seed (42),
//     which is what Spark's own accumulator does.

import (
	"encoding/binary"
	"fmt"
	"math"
	"time"

	"github.com/cespare/xxhash/v2"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

const sparkHashSeed = 42

// sparkEncode renders one value the way Spark's hashers consume it.
func sparkEncode(v frame.Value) ([]byte, error) {
	if v.Null {
		return nil, fmt.Errorf("SPARK_HASH_INTERNAL: null reached the encoder")
	}
	switch v.Kind {
	case frame.KindInt:
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(v.I))
		return b[:], nil
	case frame.KindFloat:
		bits := math.Float64bits(v.F)
		if math.IsNaN(v.F) {
			bits = 0x7ff8000000000000 // canonical NaN, as Java's doubleToLongBits
		}
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], bits)
		return b[:], nil
	case frame.KindBool:
		if v.B {
			return []byte{1}, nil
		}
		return []byte{0}, nil
	case frame.KindDate:
		days := int64(v.T.UTC().Truncate(24 * time.Hour).Sub(time.Unix(0, 0).UTC()).Hours() / 24)
		var b [4]byte
		binary.LittleEndian.PutUint32(b[:], uint32(days))
		return b[:], nil
	case frame.KindTimestamp:
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(v.T.UTC().UnixMicro()))
		return b[:], nil
	default:
		return []byte(v.S), nil
	}
}

// sparkHashValues collects the owning column followed by the declared
// arguments — the fold order Spark's multi-argument hashing uses.
func sparkHashValues(o frame.Value, args []resolved) []frame.Value {
	values := make([]frame.Value, 0, len(args)+1)
	values = append(values, o)
	for _, a := range args {
		values = append(values, a.asValue())
	}
	return values
}

func init() {
	fold := func(step func(seed uint64, data []byte) uint64) func(frame.Value, []resolved) (frame.Value, error) {
		return func(o frame.Value, args []resolved) (frame.Value, error) {
			values := make([]frame.Value, 0, len(args)+1)
			values = append(values, o)
			for _, a := range args {
				values = append(values, a.asValue())
			}
			var seed uint64 = sparkHashSeed
			for _, v := range values {
				if v.Null {
					continue // nulls contribute nothing, as in Spark
				}
				data, err := sparkEncode(v)
				if err != nil {
					return frame.Value{}, err
				}
				seed = step(seed, data)
			}
			return frame.Int(int64(seed)), nil
		}
	}

	// Spark's hash() returns an INT, so the folded 32-bit state is read as a
	// signed integer; xxhash64 returns the full 64-bit state as a long.
	register("hash", "hash", frame.KindInt, false,
		func(o frame.Value, args []resolved) (frame.Value, error) {
			seed := int32(sparkHashSeed)
			for _, v := range sparkHashValues(o, args) {
				data, err := sparkEncode(v)
				if err != nil {
					return frame.Value{}, err
				}
				switch len(data) {
				case 4:
					seed = sparkHashInt(seed, int32(binary.LittleEndian.Uint32(data)))
				case 8:
					seed = sparkHashLong(seed, int64(binary.LittleEndian.Uint64(data)))
				default:
					seed = sparkHashBytes(seed, data)
				}
			}
			return frame.Int(int64(seed)), nil
		})
	register("xxhash64", "hash", frame.KindInt, false,
		fold(func(seed uint64, data []byte) uint64 {
			d := xxhash.NewWithSeed(seed)
			_, _ = d.Write(data)
			return d.Sum64()
		}))
}
