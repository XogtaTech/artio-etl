package runner

import (
	"crypto/rand"
	"encoding/hex"
	"time"
)

// newRunID returns a UUIDv7.
//
// The id is not decoration: run-manifest.schema.json requires a UUIDv7 or a
// ULID because both sort by creation time as strings, so the API can page
// runs in order without a secondary sort. The engine used to emit
// "go-<unix nanos>", which sorts correctly by luck — it is the same width
// until the year 2286 — and validates against nothing.
//
// The same id is written into quarantined rows as _dq_run_id, so changing its
// shape changes nothing about what it links: it is opaque on both sides.
//
// Layout, per RFC 9562: 48 bits of Unix milliseconds, 4 bits of version, 12
// bits of random, 2 bits of variant, 62 bits of random.
func newRunID(at time.Time) string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand does not fail on any supported platform, and a run that
		// cannot name itself has nothing useful left to do.
		panic("runner: no randomness for a run id: " + err.Error())
	}

	ms := at.UTC().UnixMilli()
	b[0] = byte(ms >> 40)       // #nosec G115 -- UUIDv7 big-endian 48-bit ms timestamp: bits 40-47 of ms, truncation to the byte intended
	b[1] = byte(ms >> 32)       // #nosec G115 -- UUIDv7 big-endian 48-bit ms timestamp: bits 32-39 of ms, truncation to the byte intended
	b[2] = byte(ms >> 24)       // #nosec G115 -- UUIDv7 big-endian 48-bit ms timestamp: bits 24-31 of ms, truncation to the byte intended
	b[3] = byte(ms >> 16)       // #nosec G115 -- UUIDv7 big-endian 48-bit ms timestamp: bits 16-23 of ms, truncation to the byte intended
	b[4] = byte(ms >> 8)        // #nosec G115 -- UUIDv7 big-endian 48-bit ms timestamp: bits 8-15 of ms, truncation to the byte intended
	b[5] = byte(ms)             // #nosec G115 -- UUIDv7 big-endian 48-bit ms timestamp: bits 0-7 of ms, truncation to the byte intended
	b[6] = (b[6] & 0x0f) | 0x70 // version 7
	b[8] = (b[8] & 0x3f) | 0x80 // variant 10

	s := hex.EncodeToString(b[:])

	return s[0:8] + "-" + s[8:12] + "-" + s[12:16] + "-" + s[16:20] + "-" + s[20:32]
}
