package predicate

import (
	"fmt"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// A 1M-row frame shaped like the filter_heavy events table: emails
// "User<i>@Example.COM", an int qty, double price and discount, int cents.
const benchRows = 1_000_000

func benchFrame() (*frame.Frame, map[string]int) {
	f := frame.NewSized([]frame.Field{
		{Name: "email", Kind: frame.KindString},
		{Name: "region", Kind: frame.KindString},
		{Name: "qty", Kind: frame.KindInt},
		{Name: "amount_cents", Kind: frame.KindInt},
		{Name: "price", Kind: frame.KindFloat},
		{Name: "discount", Kind: frame.KindFloat},
	}, benchRows)
	regions := []string{"US", "EU", "APAC", "LATAM", "UK", "CA", "MEA", "BR", "AU", "JP", "IN", "MX", "ZA", "SE", "NO", "DK", "FI", "PL", "CZ", "TR", "AE", "SA", "KR", "SG"}
	for i := 0; i < benchRows; i++ {
		f.Col(0).Append(frame.Str("User" + fmt.Sprint(i) + "@Example.COM"))
		f.Col(1).Append(frame.Str(regions[i%len(regions)]))
		f.Col(2).Append(frame.Int(int64(i%24 + 1)))
		f.Col(3).Append(frame.Int(int64((i*7919)%100000 - 50000)))
		f.Col(4).Append(frame.Float(float64((i*31)%2000) / 1.7))
		f.Col(5).Append(frame.Float(float64(i%10) / 100))
	}
	index := map[string]int{}
	for i, fl := range f.Fields {
		index[fl.Name] = i
	}
	return f, index
}

func BenchmarkFilter(b *testing.B) {
	f, index := benchFrame()
	cases := []struct {
		name    string
		filters []string
	}{
		{"like_prefix", []string{"email LIKE 'User12%'"}},
		{"like_infix", []string{"email LIKE '%ser12%'"}},
		{"like_glob", []string{"email LIKE '%s_r1%'"}},
		{"like_suffix", []string{"email LIKE '%1@Example.COM'"}},
		{"ilike", []string{"email ILIKE '%1@example.com'"}},
		{"rlike_literal", []string{"email RLIKE 'ser12'"}},
		{"rlike_pattern", []string{"email RLIKE '^User[0-9]*[1-8]@'"}},
		{"in_20_strings", []string{"region IN ('US','EU','APAC','LATAM','UK','CA','MEA','BR','AU','JP','IN','MX','ZA','SE','NO','DK','FI','PL','CZ','TR')"}},
		{"filter_heavy_residual", []string{
			"email LIKE 'User%9@example.com' OR email LIKE '%1@Example.COM' OR email LIKE '%3@Example.COM'",
			"email RLIKE '^User[0-9]*[1-8]@'",
			"qty IN (2, 4, 6, 8, 10, 12, 14, 16, 18, 20)",
			"price BETWEEN 100 AND 1100",
			"CASE WHEN amount_cents IS NULL THEN 0 WHEN amount_cents < 0 THEN 1 ELSE 2 END <> 1",
			"discount IS DISTINCT FROM 0.05",
			"(amount_cents * qty) % 3 = 0",
		}},
	}
	for _, c := range cases {
		exprs := make([]*Expr, len(c.filters))
		for i, s := range c.filters {
			e, err := Compile(s)
			if err != nil {
				b.Fatalf("%s: %v", s, err)
			}
			exprs[i] = e
		}
		b.Run(c.name, func(b *testing.B) {
			var kept int
			for i := 0; i < b.N; i++ {
				out, err := KeepRows(f, exprs, index)
				if err != nil {
					b.Fatal(err)
				}
				kept = out.NumRows()
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/benchRows, "ns/row")
			b.ReportMetric(float64(kept), "kept")
		})
	}
}
