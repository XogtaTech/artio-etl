package transforms

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func TestToBinaryFormats(t *testing.T) {
	if got := apply(t, "to_binary", frame.Str("616263"), lit("hex")); got.S != "abc" {
		t.Errorf("hex = %q", got.S)
	}
	if got := apply(t, "try_to_binary", frame.Str("zz"), lit("hex")); !got.Null {
		t.Error("try_to_binary of malformed hex should be null")
	}
	if _, err := Apply(Call{Fn: "to_binary", Args: []Arg{lit("ascii")}}, frame.Str("a"), nil, map[string]int{}); err == nil {
		t.Error("an unknown format must be refused")
	}
}
