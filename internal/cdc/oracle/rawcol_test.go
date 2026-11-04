package oracle

import (
	"encoding/hex"
	"testing"
	"time"

	"github.com/xogtatech/snook-etl/internal/cdc"
)

// The byte strings are Oracle's stored forms, recorded with DUMP() from a
// table on Oracle Free 23ai (and the same bytes LogMiner prints as HEXTORAW in
// redo written before an ALTER TABLE).
func raw(t *testing.T, h string) []byte {
	t.Helper()
	b, err := hex.DecodeString(h)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestDecodeNumber(t *testing.T) {
	for h, want := range map[string]string{
		"80":                               "0",
		"c102":                             "1",
		"c103":                             "2",
		"c10d23":                           "12.34",
		"c0":                               "", // malformed: below
		"c033":                             "0.5",
		"bf0a":                             "0.0009",
		"c202":                             "100",
		"c20b05":                           "1004",
		"3e6466":                           "-1",
		"3e594366":                         "-12.34",
		"3f6066":                           "-0.05",
		"bc02":                             "0.0000000001",
		"d002":                             "1000000000000000000000000000000",
		"cf0d23394f5b0d23394f5b0d23394f5b": "123456789012345678901234567890",
	} {
		got, ok := decodeNumber(raw(t, h))
		if want == "" {
			if ok {
				t.Errorf("%s decoded to %q", h, got)
			}
			continue
		}
		if !ok || got != want {
			t.Errorf("%s = %q %v, want %q", h, got, ok, want)
		}
	}
}

func TestDecodeStoredByType(t *testing.T) {
	num := colInfo{Name: "N", Type: "NUMBER", Precision: 12, Scale: 2}
	vc := colInfo{Name: "V", Type: "VARCHAR2"}
	nv := colInfo{Name: "NV", Type: "NVARCHAR2"}
	dt := colInfo{Name: "D", Type: "DATE"}
	ts := colInfo{Name: "TS", Type: "TIMESTAMP(6)"}
	tz := colInfo{Name: "TZ", Type: "TIMESTAMP(6) WITH TIME ZONE"}
	bd := colInfo{Name: "BD", Type: "BINARY_DOUBLE"}
	bf := colInfo{Name: "BF", Type: "BINARY_FLOAT"}
	rw := colInfo{Name: "R", Type: "RAW"}
	for name, tc := range map[string]struct {
		hex  string
		col  colInfo
		want redoValue
	}{
		"number":    {"3e594366", num, redoValue{Kind: vString, S: "-12.34"}},
		"varchar":   {"68c3a96c6c6f", vc, redoValue{Kind: vString, S: "héllo"}},
		"nvarchar":  {"006800e9006c006c006f", nv, redoValue{Kind: vString, S: "héllo"}},
		"date":      {"78780203050607", dt, redoValue{Kind: vTime, T: time.Date(2020, 2, 3, 4, 5, 6, 0, time.UTC)}},
		"timestamp": {"78780203050607" + "075bca00", ts, redoValue{Kind: vTime, T: time.Date(2020, 2, 3, 4, 5, 6, 123456000, time.UTC)}},
		"tstz":      {"78780202172407" + "075bca00" + "195a", tz, redoValue{Kind: vTime, Zoned: true, T: time.Date(2020, 2, 2, 22, 35, 6, 123456000, time.UTC)}},
		"double":    {"c00c000000000000", bd, redoValue{Kind: vString, S: "3.5"}},
		"double -":  {"3ff3ffffffffffff", bd, redoValue{Kind: vString, S: "-3.5"}},
		"float":     {"bfa00000", bf, redoValue{Kind: vString, S: "1.2500000E+00"}},
		"raw":       {"00ff10", rw, redoValue{Kind: vRaw, B: []byte{0, 0xff, 0x10}}},
		"empty":     {"", num, redoValue{}},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := decodeStored(raw(t, tc.hex), tc.col, "AL32UTF8")
			if err != nil {
				t.Fatal(err)
			}
			if got.Kind != tc.want.Kind || got.S != tc.want.S || string(got.B) != string(tc.want.B) || !got.T.Equal(tc.want.T) || got.Zoned != tc.want.Zoned {
				t.Errorf("got %+v, want %+v", got, tc.want)
			}
		})
	}
	// Refusals are typed and say which column.
	if _, err := decodeStored(raw(t, "ff"), colInfo{Name: "X", Type: "TIMESTAMP(6) WITH LOCAL TIME ZONE"}, "AL32UTF8"); cdc.CodeOf(err) != cdc.ErrBadValue {
		t.Errorf("ltz: %v", err)
	}
	if _, err := decodeStored(raw(t, "ff"), vc, "AL32UTF8"); cdc.CodeOf(err) != cdc.ErrCharset {
		t.Errorf("invalid utf-8: %v", err)
	}
	if _, err := decodeStored(raw(t, "41"), vc, "JA16SJIS"); cdc.CodeOf(err) != cdc.ErrCharset {
		t.Errorf("charset: %v", err)
	}
	if v, err := decodeStored(raw(t, "e9"), vc, "WE8ISO8859P1"); err != nil || v.S != "é" {
		t.Errorf("latin-1: %v %v", v, err)
	}
}
