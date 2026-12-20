package transforms

import (
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"testing"

	"github.com/xogtatech/artio-etl/internal/frame"
)

var textAlpha = []string{"a", "b", "A", "Z", "0", "1", "9", "5", " ", "-", "=", "#", "é", "日", "ref=", "AB-", "@", ".", "_", "\n", "x", "xx"}

func TestKernelsRegex(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	vals := randStrings(r, 3000, textAlpha, 24)
	vals = append(vals, "", "ref=AB-1234", "  order #12 SHIPPED to Lima; ref=AB-0042  ", "ref=AB-", "ref=ab-12", "abc\n", "日本12語")
	f, _ := stringFrame(vals, 9)
	patterns := []string{
		"[0-9]+", "[0-9]", `\d+`, `\d{2,3}`, `\d{2}`, "ref=([A-Z]+-[0-9]+)", "ref=AB-[0-4]", "ref=", "AB", "a+b", "a*b", "ab*", "x+",
		"^a", "^[a-z]+", "[0-9]+$", "a$", "(a)(b)?", "(a+)(b+)", `[A-Z][A-Z]-`, "a?b?", "(?i)ab", "[^a]+", ".", "a.b", "a|b", "(ab)+",
		`\s+`, `\w+`, "[a-c]+[b-d]", "é", "[a-z]{1,2}-", "-+", "=+", `\.`, `a\.b`, "x*", "(", "[a-", "a{2}b", "b{0,2}A", "(?:ab)", "(AB)-([0-9])",
	}
	for _, pat := range patterns {
		fallback := ""
		if pat == "(" || pat == "[a-" {
			fallback = " fallback"
		}
		compareCols(t, "regexp_count "+pat+fallback, "regexp_count", lit1(pat), f)
		compareCols(t, "regexp_like "+pat+fallback, "regexp_like", lit1(pat), f)
		compareCols(t, "rlike "+pat+fallback, "rlike", lit1(pat), f)
		for _, rep := range []string{"#", "", "<$1>", `\$`, "xx"} {
			compareCols(t, "regexp_replace "+pat+" "+rep+fallback, "regexp_replace", lit1(pat, rep), f)
		}
		for _, idx := range []int{0, 1, 2, 3} {
			compareCols(t, "regexp_extract "+pat+fallback, "regexp_extract", lit1(pat, idx), f)
		}
		compareCols(t, "regexp_extract default "+pat+fallback, "regexp_extract", lit1(pat), f)
	}
}

// noteFrame is a column shaped like the benchmark's note: padded order text
// with digits and a reference, one null in seventeen.
func noteFrame(n int) *frame.Frame {
	cities := []string{"berlin", "Paris", "tokyo", "Lima", "cairo", "Oslo"}
	vals := make([]string, n)
	for i := range vals {
		d := func(k int) string { return string(rune('0' + (i/k)%10)) }
		vals[i] = "  order #" + itoa(i) + " SHIPPED to " + cities[i%6] + "; ref=AB-" + d(1000) + d(100) + d(10) + d(1) + "  "
	}
	f, _ := stringFrame(vals, 17)
	return f
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	p := len(b)
	for ; i > 0; i /= 10 {
		p--
		b[p] = byte('0' + i%10)
	}
	return string(b[p:])
}

func BenchmarkRegex(b *testing.B) {
	f := noteFrame(100000)
	for _, c := range []struct {
		name, fn string
		args     []Arg
	}{
		{"replace_class", "regexp_replace", lit1("[0-9]+", "#")},
		{"replace_literal", "regexp_replace", lit1("SHIPPED", "sent")},
		{"extract_group", "regexp_extract", lit1(`ref=([A-Z]+-[0-9]+)`, 1)},
		{"count_class", "regexp_count", lit1("[0-9]")},
		{"like_prefix_class", "regexp_like", lit1("ref=AB-[0-4]")},
		{"like_literal", "regexp_like", lit1("Lima")},
		{"count_nonplan", "regexp_count", lit1("(a|e)")},
	} {
		b.Run(c.name, func(b *testing.B) { benchKernel(b, c.fn, c.args, f) })
	}
}
