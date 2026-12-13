package transforms

import "testing"

// Column functions over a decimal(18,2): the narrow path of the functions
// that keep a decimal a decimal.
func BenchmarkDecimal18Functions(b *testing.B) {
	vals := make([]int64, 65536)
	for i := range vals {
		vals[i] = int64(i)*7919 - 200_000_000
	}
	fr, col, fld := decimalOwner(vals, 0, 18, 2)
	for _, c := range []struct {
		name string
		call Call
	}{
		{"round", Call{Fn: "round", Args: lit1(int64(1))}},
		{"abs", Call{Fn: "abs"}},
		{"floor", Call{Fn: "floor"}},
		{"cast_string", Call{Fn: "cast", Args: lit1("string")}},
		{"cast_double", Call{Fn: "cast", Args: lit1("double")}},
		{"cast_decimal_wider", Call{Fn: "cast", Args: lit1("decimal(18,4)")}},
		{"try_add", Call{Fn: "try_add", Args: []Arg{{Kind: ArgColumn, Value: "x"}}}},
		{"try_multiply", Call{Fn: "try_multiply", Args: []Arg{{Kind: ArgColumn, Value: "x"}}}},
	} {
		out, err := FieldFor(c.call.Fn, fld, c.call.Args, nil)
		if err != nil {
			b.Fatal(c.name, err)
		}
		b.Run(c.name, func(b *testing.B) {
			b.SetBytes(int64(len(vals)))
			for i := 0; i < b.N; i++ {
				if _, err := EvalColumn(c.call, col, fr, map[string]int{"x": 0}, out); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
