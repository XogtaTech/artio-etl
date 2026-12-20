// Spark's Murmur3_x86_32, ported from catalyst's copy of the Hive variant.
//
// Source: Apache Spark (org.apache.spark.unsafe.hash.Murmur3_x86_32,
// hashInt/hashLong/hashUnsafeBytes), matched against Spark 4.2. Licensed under
// the Apache License, Version 2.0; see NOTICE.
//
// It is NOT the reference Murmur3: the tail bytes past the last full
// four-byte block are mixed one at a time through mixK1/mixH1 — where the
// reference packs them into a single partial word — so a standard library
// implementation disagrees on any input whose length is not a multiple of
// four. Every string of length 3 mod 4 was wrong until this was ported.
// The integer forms (hashInt, hashLong) do agree with the reference; they
// are spelled out here anyway because they are three lines each and keep the
// whole algorithm auditable in one place.
//
// The mixing runs on unsigned words because the constants exceed int32;
// the caller sees signed results, which is what Spark's integer hashes are.

package transforms

import "math/bits"

var (
	c1 = uint32(0xcc9e2d51)
	c2 = uint32(0x1b873593)
)

func mixK1(k int32) int32 {
	u := uint32(k) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	u *= c1
	u = bits.RotateLeft32(u, 15)
	return int32(u * c2) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
}

func mixH1(h, k int32) int32 {
	u := uint32(h) ^ uint32(k) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	u = bits.RotateLeft32(u, 13)
	return int32(u*5 + 0xe6546b64) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
}

func fmix(h int32, length int) int32 {
	u := uint32(h) ^ uint32(length) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	u ^= u >> 16
	u *= 0x85ebca6b
	u ^= u >> 13
	u *= 0xc2b2ae35
	u ^= u >> 16
	return int32(u) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
}

// sparkHashInt hashes one 32-bit value.
func sparkHashInt(seed int32, input int32) int32 {
	return fmix(mixH1(seed, mixK1(input)), 4)
}

// sparkHashLong hashes one 64-bit value as two little-endian words.
func sparkHashLong(seed int32, input int64) int32 {
	h := mixH1(seed, mixK1(int32(input))) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	h = mixH1(h, mixK1(int32(input>>32))) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	return fmix(h, 8)
}

// sparkHashBytes hashes a byte sequence: whole words little-endian, then any
// trailing bytes singly, as signed bytes.
func sparkHashBytes(seed int32, data []byte) int32 {
	n := len(data)
	aligned := n - n%4
	h := seed
	for i := 0; i < aligned; i += 4 {
		k := int32(data[i]) | int32(data[i+1])<<8 | int32(data[i+2])<<16 | int32(data[i+3])<<24
		h = mixH1(h, mixK1(k))
	}
	for i := aligned; i < n; i++ {
		h = mixH1(h, mixK1(int32(int8(data[i])))) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	}
	return fmix(h, n)
}
