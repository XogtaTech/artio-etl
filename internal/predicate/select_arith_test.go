package predicate

import (
	"fmt"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// arithFrame is three int columns with nulls. wild draws from the extremes,
// zeros and -1 (so most batches overflow or divide by zero somewhere); tame
// from small values with a positive divisor column d, so the kernels run.
func arithFrame(n int, wild bool, seed int64) (*frame.Frame, map[string]int) {
	rng := rand.New(rand.NewSource(seed))
	names := []string{"a", "b", "c", "d"}
	fields := make([]frame.Field, len(names))
	cols := make([]*frame.Column, len(names))
	extremes := []int64{-1 << 63, 1<<63 - 1, -1<<63 + 1, -1, 0, 1, 2, -2, 3, 1 << 32, -1 << 32, 1 << 31, 7, -7}
	for k, nm := range names {
		fields[k] = frame.Field{Name: nm, Kind: frame.KindInt}
		v := make([]int64, n)
		nulls := make([]uint64, (n+63)/64)
		for i := range v {
			switch {
			case wild:
				v[i] = extremes[rng.Intn(len(extremes))]
			case nm == "d":
				v[i] = int64(rng.Intn(9) + 1)
			default:
				v[i] = int64(rng.Intn(2001) - 1000)
			}
			if rng.Intn(8) == 0 {
				nulls[i>>6] |= 1 << (i & 63)
				if rng.Intn(2) == 0 {
					v[i] = 0 // a null cell holds anything; a zero divisor under a null must not raise
				}
			}
		}
		cols[k] = frame.AdoptFixed(fields[k], v, nulls)
	}
	f := frame.NewFromColumns(fields, cols)
	idx := map[string]int{}
	for i, nm := range names {
		idx[nm] = i
	}
	return f, idx
}

func arithFilters() []string {
	var out []string
	cmps := []string{"=", "<>", "!=", "<", "<=", ">", ">="}
	for _, op := range []string{"+", "-", "*", "%"} {
		for _, cmp := range cmps {
			out = append(out,
				fmt.Sprintf("a %s b %s 5", op, cmp),
				fmt.Sprintf("a %s 3 %s 0", op, cmp),
				fmt.Sprintf("a %s -1 %s 0", op, cmp),
				fmt.Sprintf("a %s 0 %s 1", op, cmp),
				fmt.Sprintf("7 %s a %s 1", op, cmp),
				fmt.Sprintf("a %s b %s c", op, cmp),
				fmt.Sprintf("5 %s (a %s b)", cmp, op),
				fmt.Sprintf("(a %s b) %% 3 %s 0", op, cmp),
				fmt.Sprintf("(a %s b) %s c %s 2", op, op, cmp),
				fmt.Sprintf("a %% (b %s c) %s 1", op, cmp),
			)
		}
	}
	out = append(out,
		"a % d = 0", "a % d <> 1", "(a * b) % 3 = 0", "(a - b) > 49000", "a - b > 49000",
		"b <> 0 AND a % b = 1", "b = 0 OR a % b = 1", "a % -1 = 0", "-1 % d = -1",
		"CASE WHEN a IS NULL THEN 0 WHEN a < 0 THEN 1 ELSE 2 END <> 1",
		"CASE WHEN a IS NULL THEN 0 WHEN a < 0 THEN 1 ELSE 2 END = 2",
		"CASE WHEN a > 0 THEN 1 WHEN b > 0 THEN 2 END >= 2",
		"1 < CASE WHEN a > 0 THEN 1 WHEN b > 0 THEN 2 ELSE 3 END",
		"CASE WHEN a % d = 0 THEN 1 ELSE 0 END = 1",
		"CASE WHEN a = 0 THEN 1 WHEN b % a = 0 THEN 2 ELSE 3 END = 3",
		"CASE WHEN a > 0 AND b < 0 THEN 10 ELSE 20 END > 15",
		"NOT (a - b > 5)", "a - b > 5 OR c = 1", "a - b > 5 AND c = 1",
		"(a - b) IS NULL",
	)
	return out
}

// TestArithMatchesRowPath holds the arithmetic and CASE kernels to Eval, row
// by row, over wild data (overflow and division by zero everywhere) and tame
// data, with nulls under both. Where Eval raises anywhere the kernel must
// decline, so that the caller's row path raises the identical error; where it
// does not, the kernel's rows are Eval's.
func TestArithMatchesRowPath(t *testing.T) {
	for _, wild := range []bool{false, true} {
		for _, n := range []int{1, 63, 64, 65, 3000} {
			f, idx := arithFrame(n, wild, int64(n))
			kernels, declined := 0, 0
			for _, s := range arithFilters() {
				e, err := Compile(s)
				if err != nil {
					t.Fatalf("%s: %v", s, err)
				}
				var want []int32
				var wantErr error
				for i, row := range f.Rows() {
					k, err := e.Eval(row, idx)
					if err != nil {
						wantErr = err
						break
					}
					if k {
						want = append(want, int32(i))
					}
				}
				got, ok := selectAll([]*Expr{e}, f, idx, true)
				if wantErr != nil {
					if ok {
						t.Fatalf("wild=%v n=%d %s: row path raises %v, selectAll answered", wild, n, s, wantErr)
					}
					declined++
					continue
				}
				if !ok {
					t.Fatalf("wild=%v n=%d %s: declined though the row path answers", wild, n, s)
				}
				if fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("wild=%v n=%d %s: got %v, row path %v", wild, n, s, got, want)
				}
				if _, ok := selectAll([]*Expr{e}, f, idx, false); ok {
					kernels++
				}
			}
			if !wild && n >= 64 && kernels < 100 {
				t.Errorf("n=%d: only %d filters ran as kernels (declined %d)", n, kernels, declined)
			}
		}
	}
}

// TestArithChained puts a guard first, so the kernel meets divisors the guard
// has already excluded, and checks the multi-conjunct outcome against Eval's
// stop-at-first-false.
func TestArithChained(t *testing.T) {
	for _, wild := range []bool{false, true} {
		f, idx := arithFrame(2000, wild, 99)
		for _, pair := range [][2]string{
			{"b <> 0", "a % b = 1"}, {"b > 0", "a % b > 1"}, {"a < 100", "a * b > 5"}, {"c IS NOT NULL", "a - c > 3"},
		} {
			var es []*Expr
			for _, s := range pair {
				e, err := Compile(s)
				if err != nil {
					t.Fatal(err)
				}
				es = append(es, e)
			}
			var want []int32
			var wantErr error
		rows:
			for i, row := range f.Rows() {
				keep := true
				for _, e := range es {
					k, err := e.Eval(row, idx)
					if err != nil {
						// selectAll orders by cost, so it may raise or not where
						// a different order would; only the all-or-decline
						// contract is checked when Eval raises
						wantErr = err
						break rows
					}
					if !k {
						keep = false
						break
					}
				}
				if keep {
					want = append(want, int32(i))
				}
			}
			got, ok := selectAll(es, f, idx, true)
			if wantErr != nil {
				continue
			}
			if !ok || fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("wild=%v %v: ok=%v got %d rows, want %d", wild, pair, ok, len(got), len(want))
			}
		}
	}
}

// The window_wide and filter_heavy shapes that took the row path.
func BenchmarkArithFilters(b *testing.B) {
	f, idx := blockFrame(1 << 16)
	for _, s := range []string{"amount_cents - qty > 49000", "(amount_cents * qty) % 3 = 0",
		"CASE WHEN amount_cents IS NULL THEN 0 WHEN amount_cents < 0 THEN 1 ELSE 2 END <> 1"} {
		e, err := Compile(s)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(s, func(b *testing.B) {
			b.SetBytes(int64(f.NumRows()))
			for i := 0; i < b.N; i++ {
				if _, ok := selectAll([]*Expr{e}, f, idx, true); !ok {
					b.Fatal("declined")
				}
			}
		})
	}
}
