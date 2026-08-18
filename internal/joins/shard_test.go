package joins

import (
	"errors"
	"fmt"
	"testing"

	"github.com/xogtatech/etl-engine-go/internal/frame"
	"github.com/xogtatech/etl-engine-go/internal/memory"
)

// The claim: co-partitioning both sides on the way in changes where the rows
// are and nothing else. Row order is compared, not just the multiset, because
// the shards are joined in hash order and only the merge puts them back — an
// error there would reorder the file for the same pipeline depending on how
// much memory the machine happened to have.
func TestShardedJoinMatchesTheResidentJoin(t *testing.T) {
	// Small enough that a one-row batch over 128 shards is still a quick test,
	// large enough that a shard holds many rows.
	l, r := bigSides(12_000)

	for _, typ := range []Type{Inner, Left, Semi, Anti} {
		resident := runWith(t, l, r, typ, 1)

		for _, batch := range []int{1, 997, 1 << 20} {
			var stats Stats
			got, err := frame.Collect(ExecuteSharded(
				frame.Batches(l, batch), frame.Batches(r, batch),
				Spec{Type: typ, LeftKeys: []string{"key"}, RightKeys: []string{"key"}},
				memory.Budget{Allocated: 64 << 10, Dir: t.TempDir()},
				&stats,
			))
			if err != nil {
				t.Fatalf("%s in %d-row batches: %v", typ, batch, err)
			}
			if !stats.Sharded {
				t.Fatalf("%s in %d-row batches stayed resident under a 64KiB budget; "+
					"the test proves nothing", typ, batch)
			}
			if stats.BuildRows != r.NumRows() {
				t.Errorf("%s: sharded %d build rows, the build side has %d",
					typ, stats.BuildRows, r.NumRows())
			}
			sameFrame(t, got, resident, string(typ))
		}
	}
}

// The rule the fixtures exist to check has to survive being sharded: a null key
// is not a value, so it matches nothing on either side.
func TestShardedJoinNeverMatchesANullKey(t *testing.T) {
	l, r := bigSides(40_000)
	budget := memory.Budget{Allocated: 64 << 10, Dir: t.TempDir()}
	spec := func(typ Type) Spec {
		return Spec{Type: typ, LeftKeys: []string{"key"}, RightKeys: []string{"key"}}
	}

	inner, err := frame.Collect(ExecuteSharded(
		frame.Batches(l, 512), frame.Batches(r, 512), spec(Inner), budget, nil))
	if err != nil {
		t.Fatal(err)
	}
	key := inner.Index("key")
	for i := 0; i < inner.NumRows(); i++ {
		if inner.IsNull(i, key) {
			t.Fatalf("row %d of the sharded inner join carries a null key", i)
		}
	}

	// The complement: every null-keyed probe row must survive into the anti
	// join, which is where a sharding scheme that dropped them would show.
	var want int
	for i := 0; i < l.NumRows(); i++ {
		if l.IsNull(i, 1) {
			want++
		}
	}
	anti, err := frame.Collect(ExecuteSharded(
		frame.Batches(l, 512), frame.Batches(r, 512), spec(Anti), budget, nil))
	if err != nil {
		t.Fatal(err)
	}
	var got int
	for i := 0; i < anti.NumRows(); i++ {
		if anti.IsNull(i, 1) {
			got++
		}
	}
	if got != want {
		t.Fatalf("the sharded anti join kept %d null-keyed rows, the probe side has %d", got, want)
	}
}

// The fast path that makes this safe to use by default: a build side that fits
// is never written to disk, so a dimension joined to a fact pays nothing.
func TestABuildSideThatFitsIsNeverSharded(t *testing.T) {
	l, r := bigSides(40_000)

	for _, budget := range []memory.Budget{
		{Allocated: 1 << 30, Dir: t.TempDir()}, // comfortably larger than the table
		{},                                     // unbounded, the default
	} {
		var stats Stats
		got, err := frame.Collect(ExecuteSharded(
			frame.Batches(l, 512), frame.Batches(r, 512),
			Spec{Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}},
			budget, &stats,
		))
		if err != nil {
			t.Fatal(err)
		}
		if stats.Sharded {
			t.Errorf("a build side well inside a %s budget was sharded over %d",
				memory.FormatSize(budget.Allocated), stats.Partitions)
		}
		sameFrame(t, got, runWith(t, l, r, Inner, 1), "resident fast path")
	}
}

// A composite key takes the rendered path, and both sides have to be sharded by
// the same rendering or shard p of one would stop lining up with shard p of the
// other.
func TestShardedJoinOnACompositeKeyMatchesTheResidentJoin(t *testing.T) {
	l, r := compositeSides(20_000)
	spec := Spec{
		Type:      Inner,
		LeftKeys:  []string{"region", "key"},
		RightKeys: []string{"region", "key"},
		Workers:   1,
	}
	resident, err := Execute(l, r, spec)
	if err != nil {
		t.Fatal(err)
	}
	var stats Stats
	got, err := frame.Collect(ExecuteSharded(
		frame.Batches(l, 256), frame.Batches(r, 256), spec,
		memory.Budget{Allocated: 32 << 10, Dir: t.TempDir()}, &stats))
	if err != nil {
		t.Fatal(err)
	}
	if !stats.Sharded {
		t.Fatal("a 32KiB budget did not shard a composite-key join")
	}
	sameFrame(t, got, resident.Frame, "composite sharded")
}

// A build side that produces nothing is a real case — an upstream filter that
// matched nothing — and each join type reads it differently.
func TestAnEmptyBuildSideIsAnsweredPerType(t *testing.T) {
	l, _ := bigSides(1_000)
	empty := func(yield func(*frame.Frame, error) bool) {}
	budget := memory.Budget{Allocated: 64 << 10, Dir: t.TempDir()}

	for _, c := range []struct {
		typ  Type
		rows int
	}{
		{Inner, 0},
		{Semi, 0},
		{Anti, l.NumRows()}, // nothing matched, so everything survives
	} {
		got, err := frame.Rows(ExecuteSharded(
			frame.Batches(l, 128), empty,
			Spec{Type: c.typ, LeftKeys: []string{"key"}, RightKeys: []string{"key"}},
			budget, nil))
		if err != nil {
			t.Fatalf("%s against an empty build side: %v", c.typ, err)
		}
		if got != c.rows {
			t.Errorf("%s against an empty build side gave %d rows, want %d", c.typ, got, c.rows)
		}
	}

	// A left join has to pad with the build side's columns, and a stream that
	// yielded no batches never said what they are. Guessing the output's shape
	// is worse than refusing.
	var failed error
	for _, err := range ExecuteSharded(
		frame.Batches(l, 128), empty,
		Spec{Type: Left, LeftKeys: []string{"key"}, RightKeys: []string{"key"}},
		budget, nil) {
		if err != nil {
			failed = err
		}
	}
	if failed == nil {
		t.Error("a left join padded against a build side of unknown shape")
	}
}

// An empty probe side produces nothing, and must not read the build side to
// find that out.
func TestAnEmptyProbeSideShardsNothing(t *testing.T) {
	_, r := bigSides(1_000)
	empty := func(yield func(*frame.Frame, error) bool) {}

	var stats Stats
	got, err := frame.Rows(ExecuteSharded(
		empty, frame.Batches(r, 128),
		Spec{Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}},
		memory.Budget{Allocated: 1, Dir: t.TempDir()}, &stats))
	if err != nil {
		t.Fatal(err)
	}
	if got != 0 {
		t.Fatalf("an empty probe side produced %d rows", got)
	}
	if stats.Sharded {
		t.Error("an empty probe side still sharded the build side to disk")
	}
}

// Shards are joined concurrently, so the answer must not depend on how many at
// a time. Row order is compared, not just the multiset: shards are joined in
// whatever order workers pick them up, and only the merge by input index puts
// the result back — an error there would make the output depend on scheduling.
func TestShardsJoinedConcurrentlyGiveTheSameAnswer(t *testing.T) {
	l, r := bigSides(12_000)

	for _, typ := range []Type{Inner, Left, Semi, Anti} {
		resident := runWith(t, l, r, typ, 1)

		for _, w := range []int{1, 2, 4, 16} {
			var stats Stats
			got, err := frame.Collect(ExecuteSharded(
				frame.Batches(l, 256), frame.Batches(r, 256),
				Spec{Type: typ, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: w},
				memory.Budget{Allocated: 64 << 10, Dir: t.TempDir()},
				&stats,
			))
			if err != nil {
				t.Fatalf("%s on %d workers: %v", typ, w, err)
			}
			if !stats.Sharded {
				t.Fatalf("%s on %d workers stayed resident; the test proves nothing", typ, w)
			}
			sameFrame(t, got, resident, fmt.Sprintf("%s sharded on %d workers", typ, w))
		}
	}
}

// An error in one shard has to reach the caller rather than being lost among the
// workers, and must not leave the others running.
func TestAFailingShardStopsTheJoin(t *testing.T) {
	l, r := bigSides(4_000)
	boom := errors.New("the probe side gave up")

	// The failure arrives while the build side is being read, so the shards are
	// never reached; what matters is that the error is what comes out.
	failing := func(yield func(*frame.Frame, error) bool) {
		n := 0
		for batch, err := range frame.Batches(l, 256) {
			if n == 2 {
				yield(nil, boom)
				return
			}
			if !yield(batch, err) {
				return
			}
			n++
		}
	}

	var got error
	for _, err := range ExecuteSharded(failing, frame.Batches(r, 256),
		Spec{Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 8},
		memory.Budget{Allocated: 64 << 10, Dir: t.TempDir()}, nil) {
		if err != nil {
			got = err
			break
		}
	}
	if !errors.Is(got, boom) {
		t.Fatalf("the stream ended with %v, want the source's error", got)
	}
}

// The shard count was a constant, and the constant was wrong in a way that cost
// four times the budget in memory nobody was counting.
func TestShardCountRespectsWhatTheBuffersCost(t *testing.T) {
	const budget = 64 << 20

	// A wide row: 128 shards of it would hold ~250MB of write buffers against a
	// 64MiB budget, so the count has to come down.
	wide := int64(10 << 10)
	got := shardsFor(0, budget, wide)
	if got >= maxParts {
		t.Errorf("a %d-byte row gave %d shards, the maximum; the buffers alone "+
			"would be %s", wide, got, memory.FormatSize(writeBufferBytes(got, minBatchRows, wide)))
	}
	if b := writeBufferBytes(got, minBatchRows, wide); b > budget {
		t.Errorf("%d shards of a %d-byte row cost %s of buffers against a %s budget",
			got, wide, memory.FormatSize(b), memory.FormatSize(int64(budget)))
	}

	// A narrow row can afford far more shards.
	if narrow := shardsFor(0, budget, 32); narrow <= got {
		t.Errorf("a 32-byte row gave %d shards, no more than the %d a %d-byte row gets",
			narrow, got, wide)
	}

	// A known build side that fits in few shards should not be split further.
	if n := shardsFor(80<<20, budget, 32); n > 8 {
		t.Errorf("an 80MB table under a 64MiB budget gave %d shards, want a handful", n)
	}

	// And the floor holds however hostile the numbers.
	for _, rb := range []int64{1, 1 << 20, 1 << 30} {
		if n := shardsFor(0, budget, rb); n < 2 {
			t.Errorf("a %d-byte row gave %d shards, below the floor of 2", rb, n)
		}
	}
}

// A sharded join has to say what it held, or a budget it could not honour looks
// like one it did.
func TestAShardedJoinReportsWhatItHeld(t *testing.T) {
	l, r := bigSides(12_000)

	var stats Stats
	if _, err := frame.Collect(ExecuteSharded(
		frame.Batches(l, 256), frame.Batches(r, 256),
		Spec{Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}, Workers: 4},
		memory.Budget{Allocated: 64 << 10, Dir: t.TempDir()}, &stats,
	)); err != nil {
		t.Fatal(err)
	}
	if !stats.Sharded {
		t.Fatal("the fixture did not shard")
	}
	if stats.Held <= 0 {
		t.Error("a sharded join reported holding nothing")
	}

	// The resident path reports too.
	var resident Stats
	if _, err := frame.Collect(ExecuteSharded(
		frame.Batches(l, 256), frame.Batches(r, 256),
		Spec{Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"}},
		memory.Budget{Allocated: 1 << 30, Dir: t.TempDir()}, &resident,
	)); err != nil {
		t.Fatal(err)
	}
	if resident.Sharded {
		t.Fatal("a 1GiB budget sharded")
	}
	if resident.Held <= 0 {
		t.Error("the resident path reported holding nothing")
	}
	if resident.OverBudget {
		t.Errorf("holding %s was called over a 1GiB budget", memory.FormatSize(resident.Held))
	}
}
