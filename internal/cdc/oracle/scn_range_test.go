package oracle

import "testing"

// An SCN is bound into LogMiner queries as a signed int64; one past
// math.MaxInt64 would wrap negative there, so the parser refuses it.
func TestParseSCNRefusesValuesPastInt64(t *testing.T) {
	for _, s := range []string{
		"9223372036854775808",                     // 2^63
		"18446744073709551615",                    // 2^64-1
		"2149537@9223372036854775808",             // floor past 2^63
		"9223372036854775808@9223372036854775807", // commit past 2^63
	} {
		if _, err := ParseSCN(s); err == nil {
			t.Errorf("ParseSCN(%q) accepted an SCN past 2^63-1", s)
		}
	}
	if got, err := ParseSCN("9223372036854775807"); err != nil || got.Commit != 1<<63-1 {
		t.Errorf("ParseSCN(MaxInt64) = %v, %v; want it accepted", got, err)
	}
}
