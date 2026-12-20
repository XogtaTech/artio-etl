package postgres

import (
	"math"
	"testing"
)

// An LSN past math.MaxInt64 (a hand-written offset) saturates rather than
// turning into a negative sequence or distance.
func TestLSNSequenceAndDistanceSaturate(t *testing.T) {
	if got := LSN(math.MaxUint64).Sequence(); got != math.MaxInt64 {
		t.Errorf("Sequence of the largest LSN = %d, want %d", got, int64(math.MaxInt64))
	}
	if got := LSN(1 << 62).Sequence(); got != 1<<62 {
		t.Errorf("Sequence(2^62) = %d", got)
	}
	var c conn
	if got := c.Distance(LSN(0), LSN(math.MaxUint64)); got != math.MaxInt64 {
		t.Errorf("Distance(0, max) = %d, want %d", got, int64(math.MaxInt64))
	}
	if got := c.Distance(LSN(10), LSN(25)); got != 15 {
		t.Errorf("Distance(10, 25) = %d, want 15", got)
	}
}
