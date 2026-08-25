package transforms

import (
	"testing"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

func TestDebugMax3(t *testing.T) {
	nums := apply(t, "split", frame.Str("3,1,2"), lit(","))
	t.Logf("A nums kind=%v len=%d null=%v", nums.Kind, nums.ListLen(), nums.Null)
	got := apply(t, "array_max", nums)
	t.Logf("B max null=%v val=%+v", got.Null, got)
}
