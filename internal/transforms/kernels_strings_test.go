package transforms

import (
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func TestKernelsStrings(t *testing.T) {
	r := rand.New(rand.NewSource(21))
	alpha := []string{"a", "b", "C", "Z", "0", "9", " ", "-", "@", ".", "|", "ab", "é", "日", "ß", "İ", "Σ", "\x00", "x y", "||", "@@", "cd"}
	vals := randStrings(r, 4000, alpha, 12)
	vals = append(vals, "", " ", "a", "User1@Example.COM", "  padded  ", "hello world foo", "ÉVE", "ab|cd|ef", "|||", "a@b@c")
	f, _ := stringFrame(vals, 10)
	one := func(fn string, args ...any) { compareCols(t, fn, fn, lit1(args...), f) }
	for _, fn := range []string{"upper", "lower", "initcap", "length", "char_length", "reverse", "ascii", "hex", "base64", "md5", "sha1", "crc32"} {
		compareCols(t, fn, fn, nil, f)
	}
	for _, b := range []int{0, 224, 256, 384, 512} {
		one("sha2", b)
	}
	for _, w := range []int{-1, 0, 1, 3, 8, 20} {
		for _, fill := range []string{"*", "ab", " ", "xyz"} {
			one("lpad", w, fill)
			one("rpad", w, fill)
		}
		one("lpad", w)
		one("rpad", w)
		one("left", w)
		one("right", w)
		one("repeat", w)
	}
	for _, p := range [][]int{{1, 3}, {2, 5}, {0, 2}, {-3, 2}, {-3}, {5}, {100, 1}, {1, 0}, {1, -1}} {
		if len(p) == 2 {
			one("substring", p[0], p[1])
		} else {
			one("substring", p[0])
		}
	}
	for _, c := range [][2]string{{"aeiou", "AEIOU"}, {"ab", "x"}, {"aa", "xy"}, {"a", ""}, {"é", "e"}, {"", "x"}, {"ab", "é"}} {
		lbl := "translate " + c[0]
		if c[0] == "é" || c[1] == "é" {
			lbl += " fallback"
		}
		compareCols(t, lbl, "translate", lit1(c[0], c[1]), f)
	}
	for _, c := range [][2]string{{"a", "X"}, {"ab", ""}, {"@", "@@"}, {"", "x"}, {"é", "e"}, {"|", "-"}} {
		one("replace", c[0], c[1])
	}
	one("replace", "a")
	for _, d := range []string{"|", "@", "ab", "", ".", "||"} {
		for _, n := range []int{1, 2, 3, -1, -2, -5, 7} {
			one("split_part", d, n)
			one("substring_index", d, n)
		}
		compareCols(t, "split_part0 fallback", "split_part", lit1(d, 0), f)
		one("substring_index", d, 0)
		one("instr", d)
		one("contains", d)
		one("startswith", d)
		one("endswith", d)
	}
	// concat and concat_ws over columns
	g := frame.New([]frame.Field{{Name: "x", Kind: frame.KindString}, {Name: "y", Kind: frame.KindString}, {Name: "z", Kind: frame.KindString}})
	for i := range vals {
		row := make([]frame.Value, 3)
		for c := range row {
			s := vals[(i*(c+3)+c)%len(vals)]
			if (i+c)%9 == 0 {
				row[c] = frame.NullOf(frame.KindString)
			} else {
				row[c] = frame.Str(s)
			}
		}
		_ = g.Append(row)
	}
	fields := []frame.Field{{Name: "x", Kind: frame.KindString}, {Name: "y", Kind: frame.KindString}, {Name: "z", Kind: frame.KindString}}
	cy, cz := Arg{Kind: ArgColumn, Value: "y"}, Arg{Kind: ArgColumn, Value: "z"}
	for _, fn := range []string{"concat_ws", "concat"} {
		compareCols(t, fn+" yz", fn, []Arg{cy, cz}, g, fields...)
		compareCols(t, fn+" y", fn, []Arg{cy}, g, fields...)
		compareCols(t, fn+" lit y", fn, []Arg{{Kind: ArgLiteral, Value: "-"}, cy}, g, fields...)
		compareCols(t, fn+" y lit z", fn, []Arg{cy, {Kind: ArgLiteral, Value: "+"}, cz}, g, fields...)
	}
}

func TestKernelsLevenshtein(t *testing.T) {
	r := rand.New(rand.NewSource(8))
	vals := randStrings(r, 3000, []string{"a", "b", "c", "kitten", "sit", "é", "x"}, 6)
	g := frame.New([]frame.Field{{Name: "x", Kind: frame.KindString}, {Name: "y", Kind: frame.KindString}})
	for i, s := range vals {
		o := vals[(i*7+1)%len(vals)]
		row := []frame.Value{frame.Str(s), frame.Str(o)}
		if i%11 == 0 {
			row[0] = frame.NullOf(frame.KindString)
		}
		if i%13 == 0 {
			row[1] = frame.NullOf(frame.KindString)
		}
		_ = g.Append(row)
	}
	fs := []frame.Field{{Name: "x", Kind: frame.KindString}, {Name: "y", Kind: frame.KindString}}
	compareCols(t, "lev col", "levenshtein", []Arg{{Kind: ArgColumn, Value: "y"}}, g, fs...)
	compareCols(t, "lev col th", "levenshtein", []Arg{{Kind: ArgColumn, Value: "y"}, {Kind: ArgLiteral, Value: 2}}, g, fs...)
	compareCols(t, "lev lit", "levenshtein", lit1("kitten"), g, fs...)
	compareCols(t, "lev lit th", "levenshtein", lit1("sit", 1), g, fs...)
}
