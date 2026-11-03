package transforms

// The remaining scalar functions Spark SQL documents that this engine's value
// model can carry: conditionals, regex extraction, URL parsing, bitwise shifts
// and the nondeterministic generators.
//
// The boundary is deliberate: functions that return an array or a map — split,
// regexp_extract_all, collect_list, every higher-order function — need kinds
// this columnar frame does not have, and pretending with delimited strings
// would make their results ambiguous to read back. They stay unregistered,
// which means declaring one is a typed refusal rather than a wrong answer.

import (
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/xogtatech/snook-etl/internal/frame"
)

func init() {

	// format_string's owning column is the format; the declared arguments are
	// what it renders. Literals keep their native kind so %d/%f behave.
	register("format_string", "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		native := make([]any, len(args))
		for i, a := range args {
			v := a.asValue()
			switch v.Kind {
			case frame.KindInt:
				native[i] = v.I
			case frame.KindFloat:
				native[i] = v.F
			case frame.KindBool:
				native[i] = v.B
			case frame.KindDate, frame.KindTimestamp:
				native[i] = v.T.UTC().Format(time.RFC3339Nano)
			default:
				native[i] = v.String()
			}
		}
		return frame.Str(fmt.Sprintf(o.String(), native...)), nil
	})

	// ---- hash ---------------------------------------------------------------
	// Spark spells the SHA-1 digest both sha(expr) and sha1(expr).
	sha1Hex := func(o frame.Value, _ []resolved) (frame.Value, error) {
		sum := sha1.Sum([]byte(o.String()))
		return frame.Str(hex.EncodeToString(sum[:])), nil
	}
	register("sha", "hash", frame.KindString, false, sha1Hex)
	register("sha1", "hash", frame.KindString, false, sha1Hex)
	register("sha256", "hash", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		sum := sha256.Sum256([]byte(o.String()))
		return frame.Str(hex.EncodeToString(sum[:])), nil
	})

	// ---- math: integer operations ------------------------------------------
	binaryInt := func(name string, f func(a, b int64) int64) {
		register(name, "math", frame.KindInt, false, func(o frame.Value, args []resolved) (frame.Value, error) {
			a, ok := o.AsFloat()
			if !ok || len(args) == 0 {
				return frame.NullOf(frame.KindInt), nil
			}
			b, ok := args[0].asFloat()
			if !ok {
				return frame.NullOf(frame.KindInt), nil
			}
			return frame.Int(f(int64(a), int64(b))), nil
		})
	}
	binaryInt("shiftleft", func(a, b int64) int64 { return a << uint(b&63) })
	binaryInt("shiftright", func(a, b int64) int64 { return a >> uint(b&63) })
	// shiftrightunsigned is logical: the sign bit shifts like any other.
	binaryInt("shiftrightunsigned", func(a, b int64) int64 {
		return int64(uint64(a) >> uint(b&63))
	})

	// ---- generators ---------------------------------------------------------
	// These are nondeterministic by nature: two runs of one pipeline produce
	// different values where they are used, which is their purpose. A document
	// chasing byte-identical output must not call them.
	register("uuid", "generator", frame.KindString, true, func(_ frame.Value, _ []resolved) (frame.Value, error) {
		var b [16]byte
		if _, err := rand.Read(b[:]); err != nil {
			return frame.NullOf(frame.KindString), nil
		}
		b[6] = (b[6] & 0x0f) | 0x40 // version 4
		b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant
		return frame.Str(fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])), nil
	})
}

// The try_ family answers null where the plain form would raise — Spark added
// them so an edge case becomes a filterable null instead of a failed run.
func init() {

	register("timestamp_seconds", "datetime", frame.KindTimestamp, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		n, ok := o.AsFloat()
		if !ok {
			return frame.NullOf(frame.KindTimestamp), nil
		}
		return frame.Time(time.Unix(int64(n), 0).UTC()), nil
	})

	// The session zone is pinned by design, so this is constant here — but it
	// answers honestly about *this* engine rather than inheriting the host's.
	register("current_timezone", "datetime", frame.KindString, true, func(_ frame.Value, _ []resolved) (frame.Value, error) {
		return frame.Str("UTC"), nil
	})

}
