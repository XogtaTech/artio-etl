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
//   - doubles go through float64bits with NaN canonicalised and -0.0 as 0.0;
//   - booleans are the integer 1 or 0, decimals of up to 18 digits their
//     unscaled long and wider ones the big-endian two's-complement bytes of
//     their unscaled value (Java's BigInteger.toByteArray), strings their raw
//     UTF-8 bytes;
//   - nulls are skipped, and hashing nothing answers the bare seed (42),
//     which is what Spark's own accumulator does.

import (
	"crypto/sha1" // #nosec G505 -- implements Spark SQL's sha1() function, not used for security
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"

	"github.com/cespare/xxhash/v2"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

const sparkHashSeed = 42

// Encodings, by the width Spark hashes them at: hashInt for the four-byte ones,
// hashLong for the eight-byte ones, hashUnsafeBytes for the rest. The width
// is carried beside the bytes because a four-byte string and an integer have
// the same length and are hashed differently.
const (
	encBytes = 0
	encInt   = 4
	encLong  = 8
)

// sparkEncode renders one value the way Spark's hashers consume it.
func sparkEncode(v frame.Value) ([]byte, int, error) {
	if v.Null {
		return nil, 0, fmt.Errorf("SPARK_HASH_INTERNAL: null reached the encoder")
	}
	le64 := func(u uint64) ([]byte, int, error) {
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], u)
		return b[:], encLong, nil
	}
	le32 := func(u uint32) ([]byte, int, error) {
		var b [4]byte
		binary.LittleEndian.PutUint32(b[:], u)
		return b[:], encInt, nil
	}
	switch v.Kind {
	case frame.KindInt:
		return le64(uint64(v.I)) // #nosec G115 -- Spark hashes a long by its 64-bit two's-complement pattern
	case frame.KindDecimal:
		// The type decides, not the value: a decimal(38,2) holding 1.50
		// hashes as bytes. A value whose type is not known stands in with
		// its digits, as a literal's precision is.
		n := v.DecimalNumber()
		if n.Prec <= decimal.NarrowPrecision {
			return le64(uint64(v.I)) // #nosec G115 -- a decimal of precision <= 18 hashes as its unscaled long's 64-bit pattern, as in Spark
		}
		return twosComplementBytes(n.U), encBytes, nil
	case frame.KindFloat:
		bits := math.Float64bits(v.F)
		switch {
		case math.IsNaN(v.F):
			bits = 0x7ff8000000000000 // canonical NaN, as Java's doubleToLongBits
		case v.F == 0:
			bits = 0 // -0.0 hashes as 0.0
		}
		return le64(bits)
	case frame.KindBool:
		// A boolean is hashed as the integer 1 or 0.
		if v.B {
			return le32(1)
		}
		return le32(0)
	case frame.KindDate:
		// Floor division of Unix seconds: a time.Duration (Sub) saturates
		// about 292 years from 1970, which flattened every later or earlier
		// date to one day count.
		days := floorDiv(v.T.Unix(), 86400)
		if days < math.MinInt32 || days > math.MaxInt32 {
			return nil, 0, fmt.Errorf("DATETIME_OVERFLOW: date %s is outside the INT day range Spark hashes", v.T.UTC().Format("2006-01-02"))
		}
		return le32(uint32(days)) // #nosec G115 -- days is within int32, checked above; Spark hashes a date as its int32 day count
	case frame.KindTimestamp:
		return le64(uint64(v.T.UTC().UnixMicro()))
	default:
		return []byte(v.S), encBytes, nil
	}
}

// twosComplementBytes is the shortest big-endian two's-complement form of u,
// which is what java.math.BigInteger.toByteArray documents returning.
func twosComplementBytes(u decimal.Int128) []byte {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], uint64(u.Hi)) // #nosec G115 -- high word of the 128-bit two's-complement unscaled value, as BigInteger.toByteArray lays it out
	binary.BigEndian.PutUint64(b[8:], u.Lo)
	i := 0
	// Drop a leading byte while the next one carries the same sign.
	for i < 15 && ((b[i] == 0 && b[i+1]&0x80 == 0) || (b[i] == 0xff && b[i+1]&0x80 != 0)) {
		i++
	}
	return append([]byte(nil), b[i:]...)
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
				data, _, err := sparkEncode(v)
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
	register("hash", "hash", frame.KindInt, true,
		func(o frame.Value, args []resolved) (frame.Value, error) {
			seed := int32(sparkHashSeed)
			for _, v := range sparkHashValues(o, args) {
				if v.Null {
					continue // a null leaves the running hash as it is
				}
				data, width, err := sparkEncode(v)
				if err != nil {
					return frame.Value{}, err
				}
				switch width {
				case encInt:
					seed = sparkHashInt(seed, int32(binary.LittleEndian.Uint32(data))) // #nosec G115 -- the 4 bytes sparkEncode wrote for an INT-width value, read back as Spark's signed int
				case encLong:
					seed = sparkHashLong(seed, int64(binary.LittleEndian.Uint64(data))) // #nosec G115 -- the 8 bytes sparkEncode wrote for a LONG-width value, read back as Spark's signed long
				default:
					seed = sparkHashBytes(seed, data)
				}
			}
			return frame.Int(int64(seed)), nil
		})
	register("xxhash64", "hash", frame.KindInt, true,
		fold(func(seed uint64, data []byte) uint64 {
			d := xxhash.NewWithSeed(seed)
			_, _ = d.Write(data)
			return d.Sum64()
		}))
}

func init() {
	// ---- hash ---------------------------------------------------------------
	// Spark spells the SHA-1 digest both sha(expr) and sha1(expr).
	sha1Hex := func(o frame.Value, _ []resolved) (frame.Value, error) {
		sum := sha1.Sum([]byte(o.String())) // #nosec G401 -- implements Spark SQL's md5()/sha1() functions, not used for security // nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-sha1 -- implements Spark SQL's sha1() function, not used for security
		return frame.Str(hex.EncodeToString(sum[:])), nil
	}
	register("sha", "hash", frame.KindString, false, sha1Hex)
	register("sha1", "hash", frame.KindString, false, sha1Hex)
	register("sha256", "hash", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		sum := sha256.Sum256([]byte(o.String()))
		return frame.Str(hex.EncodeToString(sum[:])), nil
	})
}
