package predicate

import (
	"fmt"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"regexp"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// refLike is the regexp the LIKE matcher replaced, kept as the oracle.
func refLike(pattern string, fold bool, esc rune) (*regexp.Regexp, error) {
	if esc == 0 {
		esc = '\\'
	}
	var b strings.Builder
	b.WriteString("(?s")
	if fold {
		b.WriteString("i")
	}
	b.WriteString(")^")
	runes := []rune(pattern)
	for i := 0; i < len(runes); i++ {
		switch r := runes[i]; {
		case r == esc:
			if i+1 >= len(runes) {
				return nil, fmt.Errorf("end")
			}
			i++
			if n := runes[i]; n != '%' && n != '_' && n != esc {
				return nil, fmt.Errorf("middle")
			}
			b.WriteString(regexp.QuoteMeta(string(runes[i])))
		case r == '%':
			b.WriteString(".*")
		case r == '_':
			b.WriteString(".")
		default:
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	b.WriteString("$")
	return regexp.Compile(b.String())
}

func TestLikeMatcherAgreesWithRegexp(t *testing.T) {
	r := rand.New(rand.NewSource(11))
	alpha := []string{"a", "b", "A", "B", "k", "K", "K", "s", "ſ", "é", "É", "\n", "x", "%", "%", "_", "_", "\\", "!", "\xff", "世"}
	gen := func(max int, wild bool) string {
		var b strings.Builder
		for i, n := 0, r.Intn(max+1); i < n; i++ {
			a := alpha[r.Intn(len(alpha))]
			if !wild && (a == "%" || a == "_") {
				a = "a"
			}
			b.WriteString(a)
		}
		return b.String()
	}
	checked := 0
	for it := 0; it < 6000; it++ {
		pat := gen(7, true)
		fold := r.Intn(2) == 0
		esc := rune(0)
		if r.Intn(4) == 0 {
			esc = '!'
		}
		re, rerr := refLike(pat, fold, esc)
		m, merr := compileLike(pat, fold, esc)
		if (rerr != nil) != (merr != nil) {
			t.Fatalf("%q fold=%v esc=%q: regexp err %v, matcher err %v", pat, fold, esc, rerr, merr)
		}
		if rerr != nil {
			continue
		}
		for k := 0; k < 40; k++ {
			s := gen(9, false)
			if k%5 == 0 && len(pat) > 0 { // values near the pattern
				s = strings.NewReplacer("%", gen(3, false), "_", "a", "\\", "", "!", "").Replace(pat)
			}
			if got, want := m.match(s), re.MatchString(s); got != want {
				t.Fatalf("LIKE %q fold=%v esc=%q on %q: matcher %v, regexp %v (kind %d)", pat, fold, esc, s, got, want, m.kind)
			}
			checked++
		}
	}
	t.Logf("%d pairs agree", checked)
}

// The cheap RLIKE routes must answer as the backtracking engine does.
func TestRlikeFastPathsAgreeWithRegexp2(t *testing.T) {
	r := rand.New(rand.NewSource(5))
	atoms := []string{"a", "b", "ab", "User", "@", "1", "9", ".", `\.`, `\d`, `\w`, `\s`, "[0-9]", "[a-c]", "[^a]", "(ab)", "(a|b)", ".*", "x", "é", " "}
	quants := []string{"", "", "", "*", "+", "?", "{2}", "{1,2}", "*?"}
	vals := []string{"", "a", "ab", "abab", "User12@x", "xx.1", "1\n", "a\r\n", "b ", "a1_ b", "éa", "zzz", "aab", "ba", "User", "@", "\xffab"}
	pats, nf, ng, nr := 0, 0, 0, 0
	for it := 0; it < 3000; it++ {
		var b strings.Builder
		if r.Intn(3) == 0 {
			b.WriteString("^")
		} else if r.Intn(4) == 0 {
			b.WriteString(".*")
		}
		for i, n := 0, 1+r.Intn(4); i < n; i++ {
			b.WriteString(atoms[r.Intn(len(atoms))] + quants[r.Intn(len(quants))])
		}
		if r.Intn(3) == 0 {
			b.WriteString("$")
		} else if r.Intn(4) == 0 {
			b.WriteString(".*")
		}
		p := b.String()
		jr, err := rlikeRegexp(p)
		if err != nil {
			continue
		}
		pats++
		if jr.fast != rlikeNone {
			nf++
		}
		if jr.goRe != nil {
			ng++
		}
		if jr.required != "" {
			nr++
		}
		for _, v := range append(vals, p, strings.ReplaceAll(p, "\\", "")) {
			want, err := jr.re.MatchString(v)
			if err != nil {
				t.Fatal(err)
			}
			got, err := jr.match(v)
			if err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Fatalf("%q on %q: fast %v (fast=%d lit=%q req=%q go=%v), regexp2 %v", p, v, got, jr.fast, jr.lit, jr.required, jr.goRe != nil, want)
			}
		}
	}
	t.Logf("%d patterns agree (%d literal routes, %d on the Go engine, %d with a required literal)", pats, nf, ng, nr)
	if nf < 50 || ng < 200 || nr < 200 {
		t.Fatalf("the generator no longer reaches the fast routes")
	}
}

// KeepRows over columns, with the row fallback, must keep what the row path keeps.
func TestKeepRowsAgreesWithRowPath(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	const n = 3000
	f := frame.NewSized([]frame.Field{
		{Name: "email", Kind: frame.KindString}, {Name: "qty", Kind: frame.KindInt},
		{Name: "price", Kind: frame.KindFloat}, {Name: "cents", Kind: frame.KindInt},
		{Name: "disc", Kind: frame.KindFloat}, {Name: "region", Kind: frame.KindString},
	}, n)
	regions := []string{"US", "EU", "APAC", "LATAM", "UK", "CA", "MEA", "BR", "AU", "JP"}
	for i := 0; i < n; i++ {
		app := func(c int, v frame.Value) {
			if r.Intn(8) == 0 {
				f.Col(c).AppendNull()
			} else {
				f.Col(c).Append(v)
			}
		}
		app(0, frame.Str(fmt.Sprintf("User%d@Example.COM", r.Intn(500))))
		app(1, frame.Int(int64(r.Intn(24))))
		app(2, frame.Float(float64(r.Intn(2000))/1.7))
		app(3, frame.Int(int64(r.Intn(1000)-500)))
		app(4, frame.Float(float64(r.Intn(10))/100))
		app(5, frame.Str(regions[r.Intn(len(regions))]))
	}
	index := map[string]int{}
	for i, fl := range f.Fields {
		index[fl.Name] = i
	}
	sets := [][]string{
		{"email LIKE 'User%9@example.com' OR email LIKE '%1@Example.COM' OR email LIKE '%3@Example.COM'",
			"email RLIKE '^User[0-9]*[1-8]@'", "qty IN (2, 4, 6, 8, 10, 12, 14, 16, 18, 20)",
			"price BETWEEN 100 AND 1100", "CASE WHEN cents IS NULL THEN 0 WHEN cents < 0 THEN 1 ELSE 2 END <> 1",
			"disc IS DISTINCT FROM 0.05", "(cents * qty) % 3 = 0"},
		{"NOT (email ILIKE '%e_ample%') AND region NOT IN ('US','EU','APAC','LATAM','UK','CA','MEA','BR')"},
		{"region IN ('US','EU','APAC','LATAM','UK','CA','MEA','BR', NULL) OR qty NOT BETWEEN 3 AND 9"},
		{"qty NOT IN (1,2,3,4,5,6,7,8,9,10) OR email RLIKE 'ser1' AND disc IS NOT DISTINCT FROM 0.05"},
		{"email RLIKE 'ser1$' OR NOT (cents + 1 > 3)", "price IS NOT NULL"},
		{"email LIKE '%' OR email LIKE ''", "email NOT LIKE '%1_%'"},
	}
	for _, filters := range sets {
		exprs := make([]*Expr, len(filters))
		for i, s := range filters {
			e, err := Compile(s)
			if err != nil {
				t.Fatalf("%s: %v", s, err)
			}
			exprs[i] = e
		}
		got, err := KeepRows(f, exprs, index)
		if err != nil {
			t.Fatal(err)
		}
		var want []int
		for i, row := range f.Rows() {
			keep := true
			for _, e := range exprs {
				ok, err := e.Eval(row, index)
				if err != nil {
					t.Fatal(err)
				}
				if !ok {
					keep = false
					break
				}
			}
			if keep {
				want = append(want, i)
			}
		}
		if got.NumRows() != len(want) {
			t.Fatalf("%v: KeepRows kept %d, row path %d", filters, got.NumRows(), len(want))
		}
		for k, i := range want {
			if a, b := got.Col(0).At(k), f.Col(0).At(i); a.Null != b.Null || a.S != b.S {
				t.Fatalf("%v: row %d differs", filters, k)
			}
		}
	}
}
