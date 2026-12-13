package runner

import (
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/execute"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// TestGapsProjectionCost reads a function shape's source once into memory and
// then times the projection alone: every transformed column of the block on its
// own, in serial, and then the whole block through the parallel stage. It is
// the profile a scan and a write cannot blur.
//
//	ARTIO_GAPS_DIR=/tmp/gaps-proj ARTIO_GAPS_PROJ=scalar_wide go test ./internal/runner/ -run GapsProjectionCost -v -count=1
func TestGapsProjectionCost(t *testing.T) {
	dir, shape := os.Getenv("ARTIO_GAPS_DIR"), os.Getenv("ARTIO_GAPS_PROJ")
	if dir == "" || shape == "" {
		t.Skip("set ARTIO_GAPS_DIR and ARTIO_GAPS_PROJ (a function shape over a lake the round built)")
	}
	var doc *contract.Document
	for _, s := range fnShapes(1000000) {
		if s.name == shape {
			doc = s.doc
		}
	}
	if doc == nil {
		t.Fatalf("no shape %q", shape)
	}
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: filepath.Join(dir, "lake"), Access: "readwrite"}}
	b := doc.Pipeline.Blocks[0]
	src, err := sources.Open(b.Source, b.Columns, nil, cats, sources.ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var batches []*frame.Frame
	rows := 0
	for f, err := range src.Batches {
		if err != nil {
			t.Fatal(err)
		}
		batches = append(batches, f)
		rows += f.NumRows()
	}
	t.Logf("%d batches, %d rows", len(batches), rows)
	p, err := execute.NewProjection(src.Fields, b.Columns)
	if err != nil {
		t.Fatal(err)
	}

	type cost struct {
		name string
		d    time.Duration
	}
	var costs []cost
	for i, c := range p.Kept {
		if c.Transform == nil {
			continue
		}
		one := &execute.Projection{Fields: p.Fields[i : i+1], Kept: p.Kept[i : i+1], Index: p.Index, Src: p.Src[i : i+1]}
		start := time.Now()
		for _, f := range batches {
			if _, err := one.Apply(f); err != nil {
				t.Fatalf("%s: %v", c.Output(), err)
			}
		}
		costs = append(costs, cost{c.Output() + "=" + c.Transform.Fn, time.Since(start)})
	}
	sort.Slice(costs, func(i, j int) bool { return costs[i].d > costs[j].d })
	var total time.Duration
	for _, c := range costs {
		total += c.d
	}
	t.Logf("serial total %v over %d transformed columns", total.Round(time.Millisecond), len(costs))
	for _, c := range costs {
		t.Logf("  %-40s %8v  %4.1f%%", c.name, c.d.Round(time.Millisecond), 100*float64(c.d)/float64(total))
	}
	for rep := 0; rep < 3; rep++ {
		start := time.Now()
		n := 0
		for f, err := range execute.ParallelMap(frame.Stream(func(yield func(*frame.Frame, error) bool) {
			for _, f := range batches {
				if !yield(f, nil) {
					return
				}
			}
		}), execute.ProjectWorkers(), p.Apply) {
			if err != nil {
				t.Fatal(err)
			}
			n += f.NumRows()
		}
		t.Logf("parallel projection: %d rows in %v", n, time.Since(start).Round(time.Millisecond))
	}
}
