package predicate

import (
	"strings"
	"testing"
)

// A DECIMAL precision or scale that is not a 32-bit integer is refused, not
// wrapped: 4294967306 is 2^32+10, which int32() used to turn into 10.
func TestCastDecimalPrecisionDoesNotWrap(t *testing.T) {
	for _, raw := range []string{
		"decimal(4294967306,0)",
		"decimal(10,4294967298)",
		"decimal(99999999999999999999,0)",
		"decimal(x,0)",
	} {
		if c, err := parseCastType(raw); err == nil {
			t.Errorf("%s was accepted as precision %d scale %d", raw, c.p, c.s)
		} else if !strings.Contains(err.Error(), "UNSUPPORTED_FILTER") {
			t.Errorf("%s: %v", raw, err)
		}
	}
	c, err := parseCastType("decimal(12,2)")
	if err != nil || c.p != 12 || c.s != 2 {
		t.Fatalf("decimal(12,2): %+v %v", c, err)
	}
}
