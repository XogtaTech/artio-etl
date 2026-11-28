package runner

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// The fifth round's documents (docs/COMPARISON-20261104.md).
//
// The function-heavy shapes and the quality shape are built in Go
// (gaps_functions_test.go, gaps_test.go); the round runs them from JSON, the
// same file for every engine, so this writes them once with the target
// envelope the shared schema requires (an Iceberg table in the catalog "out")
// and the result is committed under bench/rivals5m/docs. The other shapes
// (ebcdic_ingest, postgres_ingest, postgres_join_agg, scd2_initial, scd2_merge)
// are written by hand in that directory and are not generated.
//
//	R5M_DOCS_DIR=bench/rivals5m/docs go test ./internal/runner/ -run Rivals5mDocs -count=1
func TestRivals5mDocs(t *testing.T) {
	dir := os.Getenv("R5M_DOCS_DIR")
	if dir == "" {
		t.Skip("set R5M_DOCS_DIR to write the fifth round's generated documents")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	shapes := append(fnShapes(5_000_000), fnShape{"quality_gate", gapsQuality()})
	for _, sh := range shapes {
		d := sh.doc
		for i := range d.Pipeline.Targets {
			tg := &d.Pipeline.Targets[i]
			tg.Format, tg.Catalog = "iceberg", "out"
			tg.Load = contract.Load{Mode: "overwrite", Strategy: "table"}
		}
		for i := range d.Pipeline.Blocks {
			if q := d.Pipeline.Blocks[i].Quality; q != nil {
				q.DeadLetter.Format, q.DeadLetter.Catalog = "iceberg", "out"
			}
		}
		writeDoc(t, filepath.Join(dir, sh.name+".pipeline.json"), d)
	}
}
