package cdcserve

import (
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// A connector's transport, an unverified TLS choice included, is in the
// block's report: the run's evidence.
func TestTheBlockReportCarriesTheTransport(t *testing.T) {
	m := &CDCMetrics{pipeline: "p", started: time.Now(), blocks: map[string]*blockMetrics{}}
	m.add("plain", "t", "postgres")
	bm := m.add("b", "app.t", "mysql")
	bm.setTransport(cdc.Transport{TLS: cdc.TLSUnverified, Note: "not verified"})
	r := m.Report()
	if len(r.Blocks) != 2 || r.Blocks[0].Transport == nil || r.Blocks[0].Transport.TLS != cdc.TLSUnverified || r.Blocks[1].Transport != nil {
		t.Fatalf("%+v", r.Blocks)
	}
}
