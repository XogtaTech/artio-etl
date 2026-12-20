package aggregate

import (
	"math"
	"math/rand/v2" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"strconv"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// randomWideFrame is benchWideFrame's schema filled from a seeded generator:
// prices with ties, negatives, both zeros and the odd NaN, so the median and
// the sketch see the runs where sorting order is observable; nulls in amount,
// price and qty; and a dozen customers per hundred rows.
func randomWideFrame(n int, seed uint64) *frame.Frame {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	regions := []string{"NA", "EMEA", "APAC", "LATAM", "MEA", "ANZ", "NORDIC", "DACH"}
	f := frame.NewSized([]frame.Field{
		{Name: "event_id", Kind: frame.KindInt}, {Name: "cust_id", Kind: frame.KindInt},
		{Name: "amount_cents", Kind: frame.KindInt}, {Name: "region", Kind: frame.KindString},
		{Name: "qty", Kind: frame.KindInt}, {Name: "price", Kind: frame.KindFloat},
		{Name: "flag", Kind: frame.KindBool}, {Name: "code", Kind: frame.KindString},
		{Name: "updated_at", Kind: frame.KindTimestamp}, {Name: "day", Kind: frame.KindDate},
	}, 0)
	ev, cu, am := make([]int64, n), make([]int64, n), make([]int64, n)
	rg, cd := make([]string, n), make([]string, n)
	qt, pr, fl, ts, dy := make([]int64, n), make([]int64, n), make([]int64, n), make([]int64, n), make([]int64, n)
	for i := 0; i < n; i++ {
		ev[i] = int64(i)
		cu[i] = int64(rng.IntN(max(n/8, 1)))
		am[i] = int64(rng.IntN(100000)) - 50000
		rg[i] = regions[rng.IntN(len(regions))]
		qt[i] = int64(rng.IntN(20) + 1)
		var p float64
		switch rng.IntN(40) {
		case 0:
			p = math.Copysign(0, -1)
		case 1:
			p = 0
		case 2:
			p = math.NaN()
		default:
			p = float64(rng.IntN(20000)-5000) / 8
		}
		pr[i] = frame.PackFloat(p)
		fl[i] = b2i(rng.IntN(3) != 0)
		cd[i] = strconv.Itoa(rng.IntN(1000))
		secs := int64(1_767_225_600) + int64(rng.IntN(40*86400))
		ts[i] = secs * 1_000_000
		dy[i] = secs / 86400 * 86400 * 1_000_000
	}
	f.Col(0).AppendFixed(ev, nil)
	f.Col(1).AppendFixed(cu, nil)
	f.Col(2).AppendFixed(am, func(i int) bool { return i%40 == 0 })
	f.Col(3).AppendText(rg, nil)
	f.Col(4).AppendFixed(qt, func(i int) bool { return i%97 == 0 })
	f.Col(5).AppendFixed(pr, func(i int) bool { return i%53 == 0 })
	f.Col(6).AppendFixed(fl, nil)
	f.Col(7).AppendText(cd, nil)
	f.Col(8).AppendFixed(ts, nil)
	f.Col(9).AppendFixed(dy, nil)
	return f
}

// byKey renders every row as its cells, indexed by the first nkeys cells, so
// two frames can be compared without regard to the order of their groups.
func byKey(t *testing.T, f *frame.Frame, nkeys int) map[string]string {
	t.Helper()
	out := make(map[string]string, f.NumRows())
	for r := 0; r < f.NumRows(); r++ {
		cells := make([]string, f.NumCols())
		for c := range cells {
			v := f.At(r, c)
			cells[c] = v.String()
			if v.Null {
				cells[c] = "<null>"
			}
		}
		k := strings.Join(cells[:nkeys], "|")
		if _, dup := out[k]; dup {
			t.Fatalf("group %q appears twice", k)
		}
		out[k] = strings.Join(cells[nkeys:], "|")
	}
	return out
}

// The finish shares one sort between the median and the sketch of a column
// and reuses the sketch's arrays from group to group; the answer must not
// depend on either, nor on how many workers hold the groups. The aggregate
// list is aggregate_wide's, over a random frame, by the benchmark's keys and
// by a flag whose two groups are larger than the sketch's buffer (so the
// sketch folds in pieces and takes its own sort).
func TestWideAggregatesIdenticalAcrossWorkersAndPaths(t *testing.T) {
	f := randomWideFrame(200_000, 7)
	specs := wideSpecs()
	for _, keys := range [][]string{{"region", "day"}, {"flag"}} {
		// The row path has its own quantile sketch and sorts, so it is the
		// reference the shared and reused vector code is held to.
		var want *frame.Frame
		withRowPath(t, func() {
			var err error
			if want, err = Apply(f, keys, specs); err != nil {
				t.Fatal(err)
			}
		})
		ref := byKey(t, want, len(keys))
		compare := func(what string, got *frame.Frame) {
			t.Helper()
			g := byKey(t, got, len(keys))
			if len(g) != len(ref) {
				t.Fatalf("%v %s: %d groups, want %d", keys, what, len(g), len(ref))
			}
			for k, v := range ref {
				if g[k] != v {
					t.Fatalf("%v %s: group %q\n got %s\nwant %s", keys, what, k, g[k], v)
				}
			}
		}
		for _, workers := range []int{1, 4, 12} {
			got, err := ApplyWith(f, keys, specs, workers)
			if err != nil {
				t.Fatal(err)
			}
			compare("frame path workers="+strconv.Itoa(workers), got)
		}
		for _, workers := range []int{1, 4, 12} {
			got, err := streamApply(t, cut(f, []int{8192}), f.Fields, keys, specs, workers, false)
			if err != nil {
				t.Fatal(err)
			}
			compare("streaming workers="+strconv.Itoa(workers), got)
		}
	}
}
