package predicate

import (
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// The ten filters of the filter_heavy block, read at the Parquet scan.
var blockFilters = []string{
	"event_id >= 1000", "event_id < 4999000", "amount_cents > -40000", "amount_cents <= 45000",
	"region <> 'MEA'", "region IN ('US','EU','APAC','LATAM','UK','CA')",
	"updated_at >= '2026-01-15'", "updated_at < '2026-12-01'",
	"cust_id BETWEEN 10 AND 249990", "qty >= 2",
}

// blockFrame is a batch shaped like the events table: sequential ids, a dozen
// regions, timestamps over 2026 in microseconds, a few nulls.
func blockFrame(n int) (*frame.Frame, map[string]int) {
	rng := rand.New(rand.NewSource(1))
	fields := []frame.Field{
		{Name: "event_id", Kind: frame.KindInt}, {Name: "cust_id", Kind: frame.KindInt},
		{Name: "amount_cents", Kind: frame.KindInt}, {Name: "qty", Kind: frame.KindInt},
		{Name: "region", Kind: frame.KindString}, {Name: "updated_at", Kind: frame.KindTimestamp},
	}
	regions := []string{"US", "EU", "APAC", "LATAM", "UK", "CA", "MEA", "BR", "AU", "JP", "IN", "MX"}
	ev, cu, am, qt, ts := make([]int64, n), make([]int64, n), make([]int64, n), make([]int64, n), make([]int64, n)
	rg := make([]string, n)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
	for i := 0; i < n; i++ {
		ev[i] = int64(i)
		cu[i] = int64(rng.Intn(260000))
		am[i] = int64(rng.Intn(100000) - 50000)
		qt[i] = int64(rng.Intn(6))
		rg[i] = regions[rng.Intn(len(regions))]
		ts[i] = base + int64(rng.Intn(365*86400))*1_000_000
	}
	nulls := make([]uint64, (n+63)/64)
	nulls[3] |= 1 << 5 // a null region
	nulls[7] |= 1 << 9
	f := frame.NewFromColumns(fields, []*frame.Column{
		frame.AdoptFixed(fields[0], ev, nil), frame.AdoptFixed(fields[1], cu, nil),
		frame.AdoptFixed(fields[2], am, nil), frame.AdoptFixed(fields[3], qt, nil),
		frame.AdoptText(fields[4], rg, nulls), frame.AdoptFixed(fields[5], ts, nulls),
	})
	idx := map[string]int{}
	for i, fl := range fields {
		idx[fl.Name] = i
	}
	return f, idx
}

// TestBlockFiltersVectorised pins that none of the block's filters falls to
// the per-row path: with rw off, selectAll declines if any of them would.
func TestBlockFiltersVectorised(t *testing.T) {
	f, idx := blockFrame(4096)
	for _, s := range blockFilters {
		e, err := Compile(s)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := selectAll([]*Expr{e}, f, idx, false); !ok {
			t.Errorf("%s: no column kernel", s)
		}
	}
}

func BenchmarkBlockFilters(b *testing.B) {
	f, idx := blockFrame(1 << 16)
	var exprs []*Expr
	for _, s := range blockFilters {
		e, _ := Compile(s)
		exprs = append(exprs, e.ConjunctExprs()...)
	}
	b.SetBytes(int64(f.NumRows()))
	for i := 0; i < b.N; i++ {
		if _, ok := selectAll(exprs, f, idx, true); !ok {
			b.Fatal("declined")
		}
	}
}

// TestFusedMatchesRowPath holds the fused conjunct kernels to Eval, row by
// row, over data with nulls, empty strings, extreme integers and members that
// collide in the string set's slots, alone and chained.
func TestFusedMatchesRowPath(t *testing.T) {
	n := 5000
	rng := rand.New(rand.NewSource(7))
	fields := []frame.Field{
		{Name: "a", Kind: frame.KindInt}, {Name: "s", Kind: frame.KindString}, {Name: "t", Kind: frame.KindTimestamp},
	}
	av, tv := make([]int64, n), make([]int64, n)
	sv := make([]string, n)
	words := []string{"", "US", "EU", "UK", "UE", "APAC", "MEA", "a", "ab", "ba", "zzzzzzzzzzzz"}
	ints := []int64{-1 << 63, -5, -1, 0, 1, 2, 10, 11, 100, 1<<63 - 1}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
	nulls, tnulls := make([]uint64, (n+63)/64), make([]uint64, (n+63)/64)
	for i := 0; i < n; i++ {
		av[i], sv[i] = ints[rng.Intn(len(ints))], words[rng.Intn(len(words))]
		tv[i] = base + int64(rng.Intn(400))*86400*1_000_000
		if rng.Intn(10) == 0 {
			nulls[i>>6] |= 1 << (i & 63)
		}
		if rng.Intn(10) == 0 {
			tnulls[i>>6] |= 1 << (i & 63)
		}
	}
	f := frame.NewFromColumns(fields, []*frame.Column{
		frame.AdoptFixed(fields[0], av, nulls), frame.AdoptText(fields[1], sv, tnulls), frame.AdoptFixed(fields[2], tv, nulls),
	})
	idx := map[string]int{"a": 0, "s": 1, "t": 2}
	filters := []string{
		"a = 1", "a <> 1", "a > -5", "a >= 0", "a < 10", "a <= -1", "a >= -9223372036854775808", "a <= 9223372036854775807",
		"a BETWEEN 0 AND 10", "a BETWEEN 10 AND 0", "a NOT BETWEEN 0 AND 10", "a NOT BETWEEN 10 AND 0",
		"a BETWEEN -9223372036854775808 AND 9223372036854775807", "a NOT BETWEEN -5 AND -5",
		"a IN (1, 2, 3)", "a NOT IN (1, 2, 3)", "a IN (1,2,3,4,5,6,7,8,10)", "a NOT IN (1,2,3,4,5,6,7,8,10)", "a IN (1, 1.5)",
		"s = 'US'", "s <> ''", "s > 'EU'", "s <= 'a'", "s IN ('US','EU','APAC','UK')", "s NOT IN ('US','EU','APAC','UK')",
		"s IN ('US','UE')", "s IN ('US')", "s IN ('', 'a')", "s NOT IN ('', 'ab', 'ba')", "s IN ('US', 'US', 'EU')",
		"t >= '2026-03-01'", "t < '2026-06-15'", "t = '2026-02-01'", "t > '2026-02-01 00:00:00.5'", "t >= '2026-02-01T10:00:00'",
		"a IS NULL", "s IS NOT NULL", "NOT a > 1", "a > 1 OR s = 'US'",
	}
	var exprs []*Expr
	for _, s := range filters {
		e, err := Compile(s)
		if err != nil {
			t.Fatalf("%s: %v", s, err)
		}
		exprs = append(exprs, e)
	}
	check := func(label string, es []*Expr) {
		got, ok := selectAll(es, f, idx, true)
		if !ok {
			t.Fatalf("%s: declined", label)
		}
		var want []int32
		for i, row := range f.Rows() {
			keep := true
			for _, e := range es {
				k, err := e.Eval(row, idx)
				if err != nil {
					t.Fatalf("%s: row %d: %v", label, i, err)
				}
				keep = keep && k
			}
			if keep {
				want = append(want, int32(i))
			}
		}
		if len(got) != len(want) {
			t.Fatalf("%s: %d rows, row path %d", label, len(got), len(want))
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("%s: row %d differs", label, i)
			}
		}
	}
	for i, e := range exprs {
		check(filters[i], []*Expr{e})
	}
	for k := 0; k < 300; k++ {
		var es []*Expr
		label := ""
		for j := 0; j < 1+rng.Intn(4); j++ {
			i := rng.Intn(len(exprs))
			es = append(es, exprs[i])
			label += filters[i] + " AND "
		}
		check(label, es)
	}
}
