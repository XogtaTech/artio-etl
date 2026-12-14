package transforms

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func TestCSVRoundTrip(t *testing.T) {
	st := apply(t, "from_csv", frame.Str(`1,"a,b",2.50`), lit("a INT, b STRING, c DECIMAL(5,2)"))
	if b, _ := st.StructGet("b"); b.S != "a,b" {
		t.Errorf("b = %q", b.S)
	}
	if got := apply(t, "to_csv", st); got.S != `1,"a,b",2.50` {
		t.Errorf("to_csv = %q", got.S)
	}
}
