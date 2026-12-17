package joins

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// The performance floors, and why they are shaped the way they are.
//
// A release gate that checks performance has one hard problem: the machine. A
// wall-clock number pinned on one host means nothing on another, and on a
// shared laptop it means nothing on the *same* host an hour later — another
// build, a thermal limit, a browser. A gate that fails for those reasons stops
// being read, and a gate nobody reads is worse than none, because it still
// costs the time and now also carries the authority of having passed.
//
// So these floors do not measure speed. They measure *shape*: the operation is
// run at n and at 2n, and the assertion is on the ratio between the two. A
// linear algorithm takes about twice as long on twice the work whether the
// host is fast or slow, busy or idle, so the ratio survives everything an
// absolute number does not. What it catches is the regression that matters at
// release time — an accidental quadratic, a lookup that became a scan, a
// per-row allocation inside a loop that used to hoist — because those change
// the ratio to 4 and not to 1.1.
//
// What it deliberately does not catch is a uniform slowdown: an operation that
// got 30% slower at every size has the same ratio and passes. That is the
// trade, taken on purpose. A floor tight enough to see 30% on this hardware
// would flap, and a flapping gate is re-run until it goes green, which selects
// for luck rather than for correctness. The numbers are recorded on every run
// so a drift of that kind is visible to somebody reading them, and is not
// pretended to be enforced.
//
// The step is a quadrupling rather than a doubling, and that detail is the
// difference between a floor that works and one that looks like it does. At
// twice the input a linear operation costs ~2x and a quadratic ~4x, which
// sounds like plenty of room until fixed overheads are added to both: a
// deliberate quadratic measured 2.66x here, under a 3x threshold, and passed.
// Startup cost, allocation and cache behaviour do not double with n, so they
// drag every ratio toward 1 and squeeze the two cases together.
//
// Quadrupling pulls them apart: linear goes to ~4x and quadratic to ~16x, and
// a threshold of 8 sits in the middle of a gap wide enough that noise cannot
// cross it. The same overheads are still there and still drag downward, which
// is the direction that costs sensitivity rather than the one that causes
// false failures.
const (
	// linearGrowth is the most a linear operation may cost for four times the
	// work.
	//
	// Set from measurement rather than from the theory. Repeated runs on an
	// otherwise-busy laptop gave 4.4 to 5.4 for the inner join and 5.0 to 7.2
	// for the semi join. Both sit above the theoretical 4x because the output
	// grows with the input, so allocation and collection grow with it too, and
	// the high end is what that looks like when something else on the machine
	// wants memory at the same time.
	//
	// A threshold of 8 would have failed that run. 10 leaves the worst
	// observed ratio about a third of the way clear and still catches a
	// quadratic at ~16 with room to spare. The gap between a linear operation
	// and a broken one is large; spending part of it on never crying wolf is
	// the trade this gate is for.
	linearGrowth = 10.0

	// growthStep is how much bigger the large fixture is than the small one.
	growthStep = 4

	// samples is how many times each size is run. The *minimum* is taken, not
	// the mean: the minimum is the run least disturbed by whatever else the
	// machine was doing, and on a noisy host it is far more stable than an
	// average that every interruption drags upward.
	samples = 5
)

// A hash join is linear in its inputs, and has to stay that way.
//
// The failure this exists for is structural: a hash lookup that becomes a scan
// makes the join quadratic, and the pipeline still produces exactly the right
// answer. Every correctness test passes. It is only at some larger customer's
// data volume that a job which took four minutes takes four hours, and by then
// the change that caused it is fifty commits back.
func TestAHashJoinStaysLinear(t *testing.T) {
	if testing.Short() {
		t.Skip("times a join at two sizes")
	}
	measure(t, "inner join", 120_000, func(n int) func() {
		left, right := joinSides(n)

		return func() {
			res, err := Execute(left, right, Spec{
				Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
			})
			if err != nil {
				t.Fatal(err)
			}
			if res.Frame.NumRows() != n {
				t.Fatalf("joined %d rows, want %d — the fixture is not doing the work it claims",
					res.Frame.NumRows(), n)
			}
		}
	})
}

// A semi join reads the build side once and probes it once.
func TestASemiJoinStaysLinear(t *testing.T) {
	if testing.Short() {
		t.Skip("times a join at two sizes")
	}
	measure(t, "semi join", 150_000, func(n int) func() {
		left, right := joinSides(n)

		return func() {
			if _, err := Execute(left, right, Spec{
				Type: Semi, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 1,
			}); err != nil {
				t.Fatal(err)
			}
		}
	})
}

// joinSides builds two frames of n rows that match one-to-one on a distinct
// key, so the output is n rows and the join is doing lookup work rather than
// producing a cross product.
func joinSides(n int) (left, right *frame.Frame) {
	left = frame.New([]frame.Field{
		{Name: "key", Kind: frame.KindInt}, {Name: "l", Kind: frame.KindString}})
	right = frame.New([]frame.Field{
		{Name: "key", Kind: frame.KindInt}, {Name: "r", Kind: frame.KindString}})
	lrows := make([][]frame.Value, 0, n)
	rrows := make([][]frame.Value, 0, n)
	for i := 0; i < n; i++ {
		lrows = append(lrows, []frame.Value{frame.Int(int64(i)), frame.Str("l")})
		rrows = append(rrows, []frame.Value{frame.Int(int64(i)), frame.Str("r")})
	}

	return mustSet(left, lrows), mustSet(right, rrows)
}

// measure runs build(n) and build(growthStep*n) and fails if the larger cost
// more than linearGrowth times the smaller.
//
// build returns a closure so the fixture is constructed outside the timed
// region: building two frames of n rows is itself linear work, and including
// it would measure the fixture as much as the operation.
func measure(t *testing.T, what string, n int, build func(int) func()) {
	t.Helper()

	small := fastest(build(n))
	large := fastest(build(growthStep * n))

	// A run too short to time is a run whose ratio is noise. Rather than
	// assert on it, say so: a fixture that has become too small for the
	// machine it is on needs raising, and silently passing would leave a floor
	// in the tree that cannot fail.
	const floor = 2 * time.Millisecond
	if small < floor {
		t.Skipf("%s at n=%d took %v, below the %v needed to time it; raise the fixture",
			what, n, small, floor)
	}

	ratio := float64(large) / float64(small)
	t.Logf("%s: n=%d %v, n=%d %v, ratio %.2f (linear is ~%d, quadratic is ~%d)",
		what, n, small, growthStep*n, large, ratio, growthStep, growthStep*growthStep)
	if ratio > linearGrowth {
		t.Errorf("%s cost %.2fx as much for %dx the work, over the %.1fx floor. "+
			"A linear operation costs about %dx and a quadratic one about %dx, so this is the "+
			"shape of the regression rather than a slow machine",
			what, ratio, growthStep, linearGrowth, growthStep, growthStep*growthStep)
	}
}

// fastest runs fn a few times and returns the shortest, which is the run least
// disturbed by anything else on the machine.
//
// A run is timed in the CPU time the process spends on it, not on the wall
// clock. On a machine busy with other work the wall clock also counts the time
// spent waiting for a CPU, and that wait does not grow with n as the work
// does: with twice as many busy processes as cores, wall-clock ratios for the
// semi join ran from 2.7 to 20, the top of that inside the quadratic range,
// and 34 runs in 60 crossed the floor. Each run starts from a collected heap,
// so the garbage of building the fixture is not charged to the join.
func fastest(fn func()) time.Duration {
	best := time.Duration(1<<63 - 1)
	for i := 0; i < samples; i++ {
		runtime.GC()
		start := processCPU()
		fn()
		if d := processCPU() - start; d < best {
			best = d
		}
	}

	return best
}

var _ = fmt.Sprint
