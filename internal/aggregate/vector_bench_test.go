package aggregate

import (
	"os"
	"slices"
	"strconv"
	"testing"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// The two shapes docs/RIVALS.md's fourth round measured, as frames built the
// way the gaps generator builds its events, so the aggregation can be timed
// without the scan in front of it:
//
//	AGG_ROWS=5000000 go test ./internal/aggregate/ -run xxx -bench 'AggregateWide|ExplodeAgg' -benchtime 3x
func benchRows() int {
	if s := os.Getenv("AGG_ROWS"); s != "" {
		if n, err := strconv.Atoi(s); err == nil {
			return n
		}
	}
	return 1_000_000
}

// AGG_ROWPATH=1 times the row path, the reference, on the same frame.
func benchPath(b *testing.B) {
	if os.Getenv("AGG_ROWPATH") != "" {
		vectorised = false
		b.Cleanup(func() { vectorised = true })
	}
}

func benchWideFrame(n int) *frame.Frame {
	regions := []string{"NA", "EMEA", "APAC", "LATAM", "MEA", "ANZ", "NORDIC", "DACH"}
	codes := make([]string, 1000)
	for i := range codes {
		codes[i] = strconv.Itoa(i)
	}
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
	customers := max(n/20, 1)
	base := int64(1_767_225_600) // 2026-01-01
	for i := 0; i < n; i++ {
		ev[i] = int64(i)
		cu[i] = int64((i * 7919) % customers)
		am[i] = int64(i%100000) - 50000
		rg[i] = regions[i%len(regions)]
		qt[i] = int64(i%20 + 1)
		pr[i] = frame.PackFloat(float64(i%9973) / 8)
		fl[i] = b2i(i%3 != 0)
		cd[i] = codes[i%1000]
		secs := base + int64((i*7919)%(365*86400))
		ts[i] = secs * 1_000_000
		dy[i] = secs / 86400 * 86400 * 1_000_000
	}
	isNull := func(i int) bool { return i%40 == 0 }
	f.Col(0).AppendFixed(ev, nil)
	f.Col(1).AppendFixed(cu, nil)
	f.Col(2).AppendFixed(am, isNull)
	f.Col(3).AppendText(rg, nil)
	f.Col(4).AppendFixed(qt, nil)
	f.Col(5).AppendFixed(pr, nil)
	f.Col(6).AppendFixed(fl, nil)
	f.Col(7).AppendText(cd, nil)
	f.Col(8).AppendFixed(ts, nil)
	f.Col(9).AppendFixed(dy, nil)
	return f
}

func BenchmarkAggregateWide(b *testing.B) {
	n := benchRows()
	f := benchWideFrame(n)
	specs := wideSpecs()
	if !vectorTakes(&testing.T{}, f, []string{"region", "day"}, specs) {
		b.Fatal("aggregate_wide is not on the vector path")
	}
	benchPath(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := Apply(f, []string{"region", "day"}, specs)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportMetric(float64(out.NumRows()), "groups")
	}
}

func BenchmarkExplodeAgg(b *testing.B) {
	n := benchRows() * 2 // the generator makes two tags a row on average
	pool := make([]string, 16)
	for i := range pool {
		pool[i] = "tag" + strconv.Itoa(i)
	}
	f := frame.NewSized([]frame.Field{
		{Name: "tag", Kind: frame.KindString}, {Name: "event_id", Kind: frame.KindInt}, {Name: "price", Kind: frame.KindFloat},
	}, 0)
	tg, ev, pr := make([]string, n), make([]int64, n), make([]int64, n)
	for i := 0; i < n; i++ {
		e := i / 2
		tg[i] = pool[(e*3+(i%2)*7)%16]
		ev[i] = int64(e)
		pr[i] = frame.PackFloat(float64(e%9973) / 8)
	}
	f.Col(0).AppendText(tg, nil)
	f.Col(1).AppendFixed(ev, nil)
	f.Col(2).AppendFixed(pr, nil)
	specs := []Spec{
		{Column: "event_id", Fn: "count", Alias: "n"}, {Column: "event_id", Fn: "count", Distinct: true, Alias: "n_events"},
		{Column: "price", Fn: "sum", Alias: "sum_price"},
	}
	benchPath(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := Apply(f, []string{"tag"}, specs); err != nil {
			b.Fatal(err)
		}
	}
}

// DISTINCT's two candidate shapes over a group's run: the epoch-stamped hash
// set the vector path uses, and sorting a copy and counting the changes. Both
// count the distinct values of `groups` runs of `size` cells (each run holds
// size/2 distinct ones, as an event_id seen under two tags does).
func BenchmarkDistinctCount(b *testing.B) {
	for _, c := range []struct {
		name         string
		groups, size int
	}{
		{"1M_groups_of_1", 1_000_000, 1}, {"100k_groups_of_8", 100_000, 8},
		{"2920_groups_of_1700", 2920, 1700}, {"16_groups_of_600k", 16, 600_000},
	} {
		runs := make([][]int64, c.groups)
		for g := range runs {
			r := make([]int64, c.size)
			for i := range r {
				r[i] = int64((g*7919 + i/2*104729) % 5_000_000)
			}
			runs[g] = r
		}
		b.Run(c.name+"/hash", func(b *testing.B) {
			var set fixedSet
			var buf []int64
			for i := 0; i < b.N; i++ {
				total := 0
				for _, r := range runs {
					buf = firstSeenFixed(&set, false, r, buf[:0], 0)
					total += len(buf)
				}
				_ = total
			}
		})
		b.Run(c.name+"/sort", func(b *testing.B) {
			var scratch []int64
			for i := 0; i < b.N; i++ {
				total := 0
				for _, r := range runs {
					scratch = append(scratch[:0], r...)
					slices.Sort(scratch)
					n := 0
					for j := range scratch {
						if j == 0 || scratch[j] != scratch[j-1] {
							n++
						}
					}
					total += n
				}
				_ = total
			}
		})
	}
}

// wideSpecs is the aggregate list of the aggregate_wide shape.
func wideSpecs() []Spec {
	by := func(c string) []Arg { return []Arg{colArg(c)} }
	return []Spec{
		{Column: "event_id", Fn: "count", Alias: "n_rows"}, {Column: "amount_cents", Fn: "count", Alias: "n_amount"},
		{Column: "cust_id", Fn: "count", Distinct: true, Alias: "n_cust"}, {Column: "amount_cents", Fn: "sum", Alias: "sum_amount"},
		{Column: "price", Fn: "avg", Alias: "avg_price"}, {Column: "amount_cents", Fn: "min", Alias: "min_amount"},
		{Column: "price", Fn: "max", Alias: "max_price"}, {Column: "price", Fn: "stddev_samp", Alias: "sd_price"},
		{Column: "price", Fn: "var_pop", Alias: "var_price"}, {Column: "price", Fn: "median", Alias: "med_price"},
		{Column: "price", Fn: "percentile_approx", Args: []Arg{lit(0.5)}, Alias: "p50_price"},
		{Column: "qty", Fn: "collect_set", Alias: "set_qty"}, {Column: "region", Fn: "any_value", Alias: "any_region"},
		{Column: "price", Fn: "max_by", Args: by("event_id"), Alias: "price_at_last"},
		{Column: "cust_id", Fn: "min_by", Args: by("updated_at"), Alias: "cust_at_first"},
		{Column: "flag", Fn: "count_if", Alias: "n_flag"}, {Column: "code", Fn: "listagg", Args: []Arg{lit(",")}, Alias: "codes"},
		{Column: "price", Fn: "corr", Args: by("amount_cents"), Alias: "corr_price_amount"},
		{Column: "flag", Fn: "bool_and", Alias: "all_flag"}, {Column: "flag", Fn: "bool_or", Alias: "any_flag"},
		{Column: "cust_id", Fn: "approx_count_distinct", Alias: "approx_cust"},
		{Column: "price", Fn: "covar_pop", Args: by("qty"), Alias: "cov_price_qty"},
	}
}
