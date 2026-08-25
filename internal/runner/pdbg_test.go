package runner

import (
	"testing"

	"github.com/xogtatech/etl-engine-go/internal/frame"
	"github.com/xogtatech/etl-engine-go/internal/predicate"
)

func TestDebugPushSides(t *testing.T) {
	d := pushdownDoc(nil)
	pl, err := planRun(d, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("pushed: %v", pl.pushed)
	e, _ := predicate.Compile("amount_cents > 100")
	t.Logf("cols: %v", e.Columns())
	_ = frame.Field{}
}
