package predicate

import (
	"fmt"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// Select is Eval over a whole frame, and the two have to agree on every row
// for every shape Select accepts: comparisons of each column kind with numeric
// and text literals, null tests, and AND, OR and NOT over them.
func TestSelectAgreesWithEvalRowByRow(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	const n = 5000
	f := frame.NewSized([]frame.Field{
		{Name: "i", Kind: frame.KindInt},
		{Name: "f", Kind: frame.KindFloat},
		{Name: "s", Kind: frame.KindString},
		frame.DecimalField("d", 18, 2),
		{Name: "t", Kind: frame.KindTimestamp},
		{Name: "b", Kind: frame.KindBool},
		{Name: "j", Kind: frame.KindInt},
		frame.DecimalField("d2", 18, 2),
		{Name: "dt", Kind: frame.KindDate},
		{Name: "n", Kind: frame.KindString}, // numbers and non-numbers as text
	}, n)
	base := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < n; i++ {
		app := func(c int, v frame.Value) {
			if r.Intn(9) == 0 {
				f.Col(c).AppendNull()
			} else {
				f.Col(c).Append(v)
			}
		}
		app(0, frame.Int(int64(r.Intn(200)-100)))
		app(1, frame.Float((r.Float64()-0.5)*100))
		app(2, frame.Str(fmt.Sprintf("%c%d", 'a'+rune(r.Intn(5)), r.Intn(50))))
		cents, secs := int64(r.Intn(20000)-10000), r.Intn(100000)
		if i%50 == 0 {
			cents = 1234 // so equality against a decimal literal has rows to find
		}
		if i%97 == 0 {
			secs = 12 * 3600
		}
		app(3, frame.Decimal(cents, 2))
		app(4, frame.Time(base.Add(time.Duration(secs)*time.Second)))
		app(5, frame.Bool(r.Intn(2) == 0))
		app(6, frame.Int(int64(r.Intn(200)-100)))
		app(7, frame.Decimal(int64(r.Intn(20000)-10000), 2))
		app(8, frame.Date(base.AddDate(0, 0, r.Intn(10)-5)))
		app(9, frame.Str([]string{"5", "-3", "12.5", "abc", "7"}[r.Intn(5)]))
	}
	index := map[string]int{}
	for i, fl := range f.Fields {
		index[fl.Name] = i
	}
	exprs := []string{
		"i > 10", "i <= 5", "i = 7", "i != 7",
		"f < 0.5", "f >= 12.25",
		"s > 'c'", "s = 'b7'", "s != 'a1'", "s < 'b'",
		"d > 10", "d = 12.34",
		"t > '2026-05-01T12:00:00Z'",
		"b = 'true'",
		"i IS NULL", "s IS NOT NULL",
		// negative literals, decimals against numbers of every type, exact
		"i <= -5", "-5 < i", "f > -2.5", "d < -1.5", "d > 10.5", "d <= 12.345", "d <> 12.34", "d = 12.340",
		"d >= i", "d > 1e1", "d2 > d", "d = d2", "i > j", "i = j", "f > i", "f <= d", "s < s",
		// temporal against text, as instants
		"t > '2026-05-01'", "t >= '2026-05-01 12:00:00'", "t < '2026-05-01T12:00:00'", "t = '2026-05-01 12:00:00.000'",
		"dt = '2026-05-01'", "dt > '2026-05-01 23:00:00'", "dt < t", "t > dt", "t > 'not a time'", "NOT (t > 'not a time')",
		// booleans
		"b", "NOT b", "b = true", "b <> false", "b = 'false'", "b AND i > 0", "b OR s IS NULL",
		// NULL is never equal to anything, and negation does not change that
		"i = NULL", "i <> NULL", "NOT (i = NULL)", "NOT (i <> NULL)", "i > NULL OR i IS NULL",
		// a string against a number is read as a number; one that is not is UNKNOWN
		"n > 5", "NOT (n > 5)", "n = 7", "n IN (7, 12.5)", "n BETWEEN -5 AND 8", "i = '5'",
		// IN, BETWEEN, LIKE
		"i IN (1, 2, 3)", "i NOT IN (1, 2, NULL)", "s IN ('a1', 'b2')", "d IN (12.34, 1)", "i IN (1, 2.5, 3)",
		"i BETWEEN 10 AND 1", "i BETWEEN -10 AND 10", "i NOT BETWEEN -10 AND 10", "d BETWEEN 1 AND 2",
		"f BETWEEN -1 AND 1", "s BETWEEN 'a' AND 'b'", "t BETWEEN '2026-05-01' AND '2026-05-02'", "i BETWEEN NULL AND 0",
		"s LIKE 'a%'", "s NOT LIKE '_1'", "s LIKE '%1%'", "s ILIKE 'A%'", "i LIKE '1%'",
		"i > 10 AND f < 0", "s > 'c' OR i < 50", "NOT (i > 0)", "NOT s IS NULL AND i >= 0",
	}
	for _, text := range exprs {
		e, err := Compile(text)
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		sel, ok := e.Select(f, index)
		if !ok {
			t.Fatalf("%s: Select declined a shape it should cover", text)
		}
		if len(sel) == 0 && !emptyByDesign[text] {
			t.Errorf("%s: kept nothing, so agreeing proves nothing", text)
		}
		var want []int32
		for i, row := range f.Rows() {
			keep, err := e.Eval(row, index)
			if err != nil {
				t.Fatalf("%s: %v", text, err)
			}
			if keep {
				want = append(want, int32(i))
			}
		}
		if fmt.Sprint(sel) != fmt.Sprint(want) {
			t.Fatalf("%s: Select kept %d rows, Eval kept %d; first differences around %v vs %v",
				text, len(sel), len(want), head(sel), head(want))
		}
	}
	// A shape Select does not cover declines rather than guessing — and the
	// row path still answers it (integer + - * % and a CASE over column
	// kernels have kernels now: select_arith.go; / is a double, and stays here).
	for _, text := range []string{"lower(s) = 'a1'", "i / 2 > 5", "CASE WHEN lower(s) = 'a' THEN 1 ELSE 0 END = 1"} {
		e, err := Compile(text)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := e.Select(f, index); ok {
			t.Errorf("%s: should go to the row path", text)
		}
	}
}

// emptyByDesign: the filters whose right answer is no rows.
var emptyByDesign = map[string]bool{
	"i = NULL": true, "i <> NULL": true, "NOT (i = NULL)": true, "NOT (i <> NULL)": true,
	"i BETWEEN 10 AND 1": true, "i BETWEEN NULL AND 0": true, "s < s": true, "i NOT IN (1, 2, NULL)": true,
	"t > 'not a time'": true, "NOT (t > 'not a time')": true,
}

func head(s []int32) []int32 {
	if len(s) > 8 {
		return s[:8]
	}
	return s
}
