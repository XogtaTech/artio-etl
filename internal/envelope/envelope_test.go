package envelope

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/xogtatech/artio-etl/internal/aggregate"
	"github.com/xogtatech/artio-etl/internal/transforms"
)

// The document in the tree is the document this package produces.
//
// A generated file that nobody regenerates is a stale file with extra steps,
// so the gate runs this. It is the mechanism that makes the support statement
// a claim about the engine rather than a claim beside it: a function added to
// a registry, a provider whose capability entry changes, a boundary that stops
// being merely detected — each of those changes what Document returns, and
// this fails until the file agrees.
func TestTheCheckedInDocumentIsWhatThisPackageRenders(t *testing.T) {
	path := filepath.Join("..", "..", "docs", "SUPPORTED.md")
	onDisk, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("docs/SUPPORTED.md is missing; run `go run ./cmd/supported`: %v", err)
	}
	if got := Document(); got != string(onDisk) {
		t.Errorf("docs/SUPPORTED.md is not what internal/envelope renders.\n"+
			"Run `go run ./cmd/supported`.\nrendered %d bytes, on disk %d bytes",
			len(got), len(onDisk))
	}
}

// What the engine declares it can do, and what it can actually do, are the
// same set.
//
// schemas/transform-registry.json is read by the authoring UI to decide what a
// pipeline may ask for; the Go registries are what the planner resolves
// against at execution. Nothing connected the two, so an operation could be
// offered to an author and then refused at run time, or implemented and never
// offered. This is the join between them, and it is the reason the envelope
// counts operations by asking the registries rather than by reading the JSON:
// a declaration that counts itself proves nothing.
func TestTheDeclaredOperationsAreTheExecutableOnes(t *testing.T) {
	var declared struct {
		Functions []struct {
			Name    string `json:"name"`
			Enabled bool   `json:"enabled"`
		} `json:"functions"`
		Aggregates []struct {
			Name    string `json:"name"`
			Enabled bool   `json:"enabled"`
		} `json:"aggregates"`
	}
	data, err := os.ReadFile(filepath.Join("..", "..", "schemas", "transform-registry.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &declared); err != nil {
		t.Fatal(err)
	}

	executable := map[string]bool{}
	for _, n := range transforms.Names() {
		executable[n] = true
	}
	for _, n := range transforms.WindowNames() {
		executable[n] = true
	}
	for n, ok := range aggregate.Supported {
		if ok {
			executable[n] = true
		}
	}

	var offeredButAbsent []string
	declaredNames := map[string]bool{}
	for _, f := range declared.Functions {
		declaredNames[f.Name] = true
		if f.Enabled && !executable[f.Name] {
			offeredButAbsent = append(offeredButAbsent, f.Name)
		}
	}
	for _, a := range declared.Aggregates {
		declaredNames[a.Name] = true
		if a.Enabled && !executable[a.Name] {
			offeredButAbsent = append(offeredButAbsent, a.Name)
		}
	}
	var executableButUndeclared []string
	for n := range executable {
		if !declaredNames[n] {
			executableButUndeclared = append(executableButUndeclared, n)
		}
	}
	sort.Strings(offeredButAbsent)
	sort.Strings(executableButUndeclared)

	if len(offeredButAbsent) > 0 {
		t.Errorf("the registry offers %d operations the engine cannot execute, so an author can "+
			"build a pipeline that is refused at run time: %v", len(offeredButAbsent), offeredButAbsent)
	}
	if len(executableButUndeclared) > 0 {
		t.Errorf("the engine executes %d operations the registry does not declare, so they are "+
			"unreachable from the authoring UI and unsupported by the contract: %v",
			len(executableButUndeclared), executableButUndeclared)
	}
}

// Every boundary says which side of the line it is on, and a boundary that is
// only measured says what would make it a bound.
//
// An entry that claims neither is the failure this package exists to prevent:
// a support statement that reads as a promise and is not one.
func TestEveryBoundaryDeclaresHowItIsHeld(t *testing.T) {
	for _, b := range Boundaries() {
		if b.Dimension == "" || b.Name == "" || b.Inside == "" || b.Outside == "" {
			t.Errorf("incomplete boundary: %+v", b)
		}
		if b.How == Detected && b.Missing == "" {
			t.Errorf("%s/%s is only detected but does not say what would make it a bound",
				b.Dimension, b.Name)
		}
		if b.How == Refused && b.Missing != "" {
			t.Errorf("%s/%s is refused, so it should not name anything missing", b.Dimension, b.Name)
		}
	}
}

// The two workload boundaries that used to be measured are refused: the bytes
// between a producer and its writers (targets.byteGate) and an oversized row
// at read time (memory.Budget.RefuseOversizeRows).
func TestTheQueuedBytesAndTheOversizedRowAreBounds(t *testing.T) {
	want := map[string]bool{"the bytes of queued batches": false, "an oversized row": false}
	for _, b := range Boundaries() {
		if _, ok := want[b.Name]; ok && b.Dimension == DimWorkload {
			if b.How != Refused {
				t.Errorf("%s is %s, want refused", b.Name, b.How)
			}
			want[b.Name] = true
		}
	}
	for name, found := range want {
		if !found {
			t.Errorf("no workload boundary named %q", name)
		}
	}
	if u := Unbounded(); len(u) != 0 {
		t.Errorf("%d boundaries are still only detected: %v", len(u), u)
	}
}
