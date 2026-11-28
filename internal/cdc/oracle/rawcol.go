package oracle

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// Redo written under an older definition of the table (before an ADD COLUMN,
// say) cannot be named by the online catalog LogMiner mines with, so it
// prints positional columns, "COL 3", and each value as HEXTORAW of the bytes
// the database stores. decodeStored turns those bytes back into the literal
// the named form would have had, by the column's type: the stored formats are
// Oracle's own and stable (NUMBER is base-100 with an exponent byte, DATE is
// seven bytes, BINARY_DOUBLE is a transformed IEEE 754, ...).

// decodeStored reads one column's stored bytes. charset is the database
// character set; national text is UTF-16.
func decodeStored(b []byte, c colInfo, charset string) (redoValue, error) {
	if len(b) == 0 {
		return redoValue{}, nil
	}
	bad := func(what string) (redoValue, error) {
		return redoValue{}, cdc.Errorf(cdc.ErrBadValue, "the stored bytes of column %q (%s) in redo written before the table was altered do not read: %s", c.Name, c.Type, what)
	}
	switch c.base() {
	case bNumber, bFloat:
		s, ok := decodeNumber(b)
		if !ok {
			return bad("a malformed NUMBER")
		}
		return redoValue{Kind: vString, S: s}, nil
	case bBinaryDouble:
		if len(b) != 8 {
			return bad("a BINARY_DOUBLE is 8 bytes")
		}
		u := binary.BigEndian.Uint64(b)
		if b[0]&0x80 != 0 {
			u &^= 1 << 63
		} else {
			u = ^u
		}
		return redoValue{Kind: vString, S: strconv.FormatFloat(math.Float64frombits(u), 'g', -1, 64)}, nil
	case bBinaryFloat:
		if len(b) != 4 {
			return bad("a BINARY_FLOAT is 4 bytes")
		}
		u := binary.BigEndian.Uint32(b)
		if b[0]&0x80 != 0 {
			u &^= 1 << 31
		} else {
			u = ^u
		}
		return redoValue{Kind: vString, S: strconv.FormatFloat(float64(math.Float32frombits(u)), 'E', 7, 32)}, nil
	case bVarchar, bChar, bRowid:
		s, err := fromCharset(b, charset)
		if err != nil {
			return redoValue{}, err
		}
		return redoValue{Kind: vString, S: s}, nil
	case bNVarchar, bNChar:
		if len(b)%2 != 0 {
			return bad("national text is UTF-16")
		}
		u := make([]uint16, len(b)/2)
		for i := range u {
			u[i] = binary.BigEndian.Uint16(b[2*i:])
		}
		return redoValue{Kind: vString, S: string(utf16.Decode(u))}, nil
	case bRaw:
		return redoValue{Kind: vRaw, B: b}, nil
	case bDate:
		if len(b) != 7 {
			return bad("a DATE is 7 bytes")
		}
		return redoValue{Kind: vTime, T: storedTime(b, 0)}, nil
	case bTimestamp:
		if len(b) != 7 && len(b) != 11 {
			return bad("a TIMESTAMP is 7 or 11 bytes")
		}
		ns := 0
		if len(b) == 11 {
			ns = int(binary.BigEndian.Uint32(b[7:11]))
		}
		return redoValue{Kind: vTime, T: storedTime(b, ns)}, nil
	case bTimestampTZ:
		if len(b) != 13 {
			return bad("a TIMESTAMP WITH TIME ZONE is 13 bytes")
		}
		// The first eleven bytes are the instant in UTC; the last two are the
		// zone, which the instant does not need (a region id has no table here).
		return redoValue{Kind: vTime, T: storedTime(b, int(binary.BigEndian.Uint32(b[7:11]))), Zoned: true}, nil
	}
	return bad("a type this form is not read for")
}

func storedTime(b []byte, ns int) time.Time {
	year := (int(b[0])-100)*100 + (int(b[1]) - 100)
	return time.Date(year, time.Month(b[2]), int(b[3]), int(b[4])-1, int(b[5])-1, int(b[6])-1, ns, time.UTC)
}

// decodeNumber reads Oracle's NUMBER storage: an exponent byte, then base-100
// digits. Positive numbers have the high bit of the first byte set, the
// exponent is byte-193 and each digit byte is digit+1. Negative numbers store
// the complement: exponent 62-byte, digit 101-byte, and a trailing 102.
func decodeNumber(b []byte) (string, bool) {
	if len(b) == 1 && b[0] == 0x80 {
		return "0", true
	}
	if len(b) < 2 {
		return "", false
	}
	neg := b[0]&0x80 == 0
	var exp int
	digits := b[1:]
	if neg {
		exp = 62 - int(b[0])
		if n := len(digits); n > 0 && digits[n-1] == 102 {
			digits = digits[:n-1]
		}
	} else {
		exp = int(b[0]) - 193
	}
	var sb strings.Builder
	for _, d := range digits {
		v := int(d) - 1
		if neg {
			v = 101 - int(d)
		}
		if v < 0 || v > 99 {
			return "", false
		}
		fmt.Fprintf(&sb, "%02d", v)
	}
	ds := sb.String()
	point := 2 * (exp + 1)
	var out string
	switch {
	case point <= 0:
		out = "0." + strings.Repeat("0", -point) + ds
	case point >= len(ds):
		out = ds + strings.Repeat("0", point-len(ds))
	default:
		out = ds[:point] + "." + ds[point:]
	}
	if strings.Contains(out, ".") {
		out = strings.TrimRight(out, "0")
		out = strings.TrimSuffix(out, ".")
	}
	out = strings.TrimLeft(out, "0")
	if out == "" || out[0] == '.' {
		out = "0" + out
	}
	if neg {
		out = "-" + out
	}
	return out, true
}

// fromCharset converts stored bytes to UTF-8. The database character sets
// that are UTF-8 or a byte-per-character subset of Latin-1 are read; others
// are refused by name.
func fromCharset(b []byte, charset string) (string, error) {
	switch strings.ToUpper(charset) {
	case "", "AL32UTF8", "UTF8":
		if !utf8.Valid(b) {
			return "", cdc.Errorf(cdc.ErrCharset, "stored text in redo written before the table was altered is not valid %s", charset)
		}
		return string(b), nil
	case "US7ASCII", "WE8ISO8859P1":
		r := make([]rune, len(b))
		for i, c := range b {
			r[i] = rune(c)
		}
		return string(r), nil
	}
	return "", cdc.Errorf(cdc.ErrCharset, "the database character set %s is not one the connector converts to UTF-8 (AL32UTF8, UTF8, US7ASCII and WE8ISO8859P1 are)", charset)
}
