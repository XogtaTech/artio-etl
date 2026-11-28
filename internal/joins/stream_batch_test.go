package joins

import (
	"errors"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

// One output batch is resident even though the total streams past.
//
// The sharded path accounts for the build side and the table it hashes into,
// and stops there. But a many-to-many join turns an input batch of n rows into
// n x m output rows in a single frame, and that frame exists whole while the
// consumer takes it: a 64KiB budget saw a 3.7MiB batch go by with the reported
// figure stuck at the build side's 14KiB and nothing refused.
//
// This is not the cumulative output, which streams and is deliberately
// unbounded. It is the one frame that exists at a time, and it is as resident
// as anything the resident path holds.
func TestASingleOutputBatchIsBounded(t *testing.T) {
	const budget = 64 << 10

	// Integer columns only, so the size is the row count and nothing else. Few
	// keys with high multiplicity: one input batch explodes into one large
	// output frame, which is the shape being tested — not a large total.
	left := frame.New([]frame.Field{
		{Name: "key", Kind: frame.KindInt}, {Name: "l", Kind: frame.KindInt}})
	right := frame.New([]frame.Field{
		{Name: "key", Kind: frame.KindInt}, {Name: "r", Kind: frame.KindInt}})
	var lr, rr [][]frame.Value
	for i := 0; i < 400; i++ {
		lr = append(lr, []frame.Value{frame.Int(1), frame.Int(int64(i))})
		rr = append(rr, []frame.Value{frame.Int(1), frame.Int(int64(i))})
	}
	mustSet(left, lr)
	mustSet(right, rr)

	// Both worker counts: the serial loop and streamParallel are two yield
	// sites, and the check went in at one of them first. It lives at the point
	// they converge now, and this is what keeps it there.
	for _, workers := range []int{1, 2} {
		spec := Spec{Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"},
			Workers: workers, Budget: memory.Budget{Allocated: budget, Dir: t.TempDir()}}
		var biggest int64
		var got error
		for f, err := range ExecuteStream(frame.Batches(left, 400), right, spec) {
			if err != nil {
				got = err
				break
			}
			if f.Bytes() > biggest {
				biggest = f.Bytes()
			}
		}
		var exceeded *memory.Exceeded
		if !errors.As(got, &exceeded) {
			t.Errorf("workers=%d: a single %s output batch went past a %s budget without refusing",
				workers, memory.FormatSize(biggest), memory.FormatSize(budget))
		}
	}
}

// And the enforcement must not depend on the caller wanting statistics.
//
// refuse() was a method on *Stats beginning `if s == nil || ...`, so
// ExecuteSharded with a nil Stats kept no budget at all: the same fixture
// refused with statistics and succeeded without them. The runner passes them,
// which is why this sat in the operator API rather than in a pipeline — the
// kind of hole that waits for a second caller.
func TestTheBudgetIsKeptWithoutStatistics(t *testing.T) {
	const budget = 2 << 20
	left, right, _ := fanOutSides()
	b := memory.Budget{Allocated: budget, Dir: t.TempDir()}
	spec := Spec{Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"},
		Workers: 1, Budget: b}

	var got error
	for _, err := range ExecuteSharded(frame.Batches(left, 500), frame.Batches(right, 500),
		spec, b, nil) {
		if err != nil {
			got = err
			break
		}
	}
	var exceeded *memory.Exceeded
	if !errors.As(got, &exceeded) {
		t.Errorf("with a nil Stats the join kept no budget: %v", got)
	}
}
