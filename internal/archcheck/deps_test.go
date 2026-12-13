package archcheck

import (
	"go/build"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

const module = "github.com/xogtatech/artio-etl/"

// engine is the driving stack, lowest first. Each layer may import the ones
// before it and never the ones after: execute runs nodes, plan decides them
// from the document, runner drives a batch run, cdcserve a resident one.
var engine = []string{
	"internal/execute",
	"internal/plan",
	"internal/runner",
	"internal/cdcserve",
}

// reporters read a finished run's Result, so they sit above runner.
var reporters = map[string]bool{
	"internal/manifest": true,
	"internal/observe":  true,
}

// forbidden lists the edges the layering alone does not rule out.
var forbidden = map[string][]string{
	// The function library answers for window function names (its catalogue)
	// but their evaluation sits above it and imports it.
	"internal/transforms": {"internal/window"},
}

// imports reads every internal package's non-test imports from source, with
// go/build rather than the go command, so the test needs nothing but the tree.
func imports(t *testing.T) map[string][]string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]string{}
	err = filepath.WalkDir(filepath.Join(root, "internal"), func(path string, d os.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return err
		}
		p, err := build.ImportDir(path, 0)
		if err != nil {
			if _, ok := err.(*build.NoGoError); ok {
				return nil
			}
			return err
		}
		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)
		for _, imp := range p.Imports {
			if strings.HasPrefix(imp, module) {
				out[rel] = append(out[rel], strings.TrimPrefix(imp, module))
			}
		}
		if _, ok := out[rel]; !ok {
			out[rel] = nil
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestDependenciesPointDown(t *testing.T) {
	graph := imports(t)
	for _, p := range engine {
		if _, ok := graph[p]; !ok {
			t.Fatalf("%s is not in the tree; update the layer list in this test and docs/ARCHITECTURE.md", p)
		}
	}
	rank := map[string]int{}
	for i, p := range engine {
		rank[p] = i + 1
	}
	var bad []string
	for pkg, deps := range graph {
		for _, dep := range deps {
			r, ok := rank[dep]
			if !ok {
				continue
			}
			switch mine, inEngine := rank[pkg]; {
			case inEngine && mine <= r:
				bad = append(bad, pkg+" imports "+dep+", which is at or above it")
			case !inEngine && !(reporters[pkg] && dep == "internal/runner"):
				bad = append(bad, pkg+" imports "+dep+"; only the engine layers above it may")
			}
		}
		for _, no := range forbidden[pkg] {
			for _, dep := range deps {
				if dep == no {
					bad = append(bad, pkg+" imports "+dep)
				}
			}
		}
	}
	sort.Strings(bad)
	for _, b := range bad {
		t.Error(b)
	}
}
