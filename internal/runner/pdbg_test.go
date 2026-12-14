package runner

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/plan"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/predicate"
)

func TestDebugPushSides(t *testing.T) {
	d := pushdownDoc(nil)
	pl, err := plan.Build(d, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("pushed: %v", pl.Pushed)
	e, _ := predicate.Compile("amount_cents > 100")
	t.Logf("cols: %v", e.Columns())
	_ = frame.Field{}
}
