package transforms

import (
	"bufio"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/clipperhouse/uax29/v2/sentences"
	"github.com/clipperhouse/uax29/v2/words"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// The answers here that are also Spark's were observed from Spark 4.2.0 and
// are pinned in testdata/conformance; the rest are UAX #29's own.
func TestSentences(t *testing.T) {
	cases := []struct {
		in   string
		args []any
		want string
	}{
		{"Hi there! Good morning.", nil, `[["Hi","there"],["Good","morning"]]`},
		{"", nil, "[]"},
		{"   ", nil, `[[]]`},
		{"Hi there", []any{nil}, `[["Hi","there"]]`},
		{"Hi there", []any{"en", nil}, `[["Hi","there"]]`},
		{"Hi there", []any{nil, "US"}, `[["Hi","there"]]`},
		{"Hello world", []any{"de", "DE"}, `[["Hello","world"]]`},
		{"Mr. Smith went to Washington. He arrived at 3.30 p.m. today.", nil,
			`[["Mr"],["Smith","went","to","Washington"],["He","arrived","at","3.30","p.m","today"]]`},
		{"Hello.World. hello. world", nil, `[["Hello.World","hello","world"]]`},
		{"O'Brien's dog", nil, `[["O'Brien's","dog"]]`},
		// UAX #29 rather than Spark: see docs/SPARK-DIFFERENCES.md.
		{"first line\nsecond line", nil, `[["first","line"],["second","line"]]`},
		{"baz-qux", nil, `[["baz","qux"]]`},
		{"_foo", nil, `[["_foo"]]`},
	}
	for _, c := range cases {
		got, err := applyFn(t, "sentences", frame.Str(c.in), c.args...)
		if err != nil {
			t.Errorf("sentences(%q, %v): %v", c.in, c.args, err)
			continue
		}
		if s := got.String(); s != c.want {
			t.Errorf("sentences(%q, %v) = %s, want %s", c.in, c.args, s, c.want)
		}
	}

	if got, err := applyFn(t, "sentences", frame.NullOf(frame.KindString)); err != nil || !got.Null {
		t.Errorf("sentences(NULL) = %v, %v; want null", got, err)
	}
	if got, err := applyFn(t, "sentences", frame.Int(123)); err != nil || got.String() != `[["123"]]` {
		t.Errorf("sentences(123) = %v, %v", got, err)
	}
	if _, err := applyFn(t, "sentences", frame.Str("a"), "en", "US", "x"); err == nil {
		t.Error("four arguments must be refused")
	}
	f, err := FieldFor("sentences", frame.Field{Kind: frame.KindString}, nil, nil)
	if err != nil || f.Kind != frame.KindList || f.Elem == nil || f.Elem.Kind != frame.KindList ||
		f.Elem.Elem == nil || f.Elem.Elem.Kind != frame.KindString {
		t.Errorf("FieldFor(sentences) = %+v, %v; want array<array<string>>", f, err)
	}
}

// The segmenter against the Unicode Consortium's own break tests. A subset
// is kept in testdata/uax29; ARTIO_UAX29_DIR names a directory holding the
// full SentenceBreakTest.txt and WordBreakTest.txt to run every line.
func TestUAX29BreakTests(t *testing.T) {
	type seg func(string) []string
	sentenceSeg := func(s string) []string {
		var out []string
		it := sentences.FromString(s)
		for it.Next() {
			out = append(out, it.Value())
		}
		return out
	}
	wordSeg := func(s string) []string {
		var out []string
		it := words.FromString(s)
		for it.Next() {
			out = append(out, it.Value())
		}
		return out
	}
	for _, tc := range []struct {
		name string
		fn   seg
	}{{"SentenceBreakTest", sentenceSeg}, {"WordBreakTest", wordSeg}} {
		path := filepath.Join("testdata", "uax29", tc.name+"-subset.txt")
		if dir := os.Getenv("ARTIO_UAX29_DIR"); dir != "" {
			path = filepath.Join(dir, tc.name+".txt")
		}
		n := runBreakTest(t, path, tc.fn)
		if n == 0 {
			t.Errorf("%s: no test lines read", path)
		}
		t.Logf("%s: %d lines", path, n)
	}
}

// runBreakTest reads the Unicode break-test format: code points in hex,
// separated by ÷ (a boundary) or × (none), with a comment after #.
func runBreakTest(t *testing.T, path string, fn func(string) []string) int {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	n := 0
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if i := strings.IndexByte(line, '#'); i >= 0 {
			line = line[:i]
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var want []string
		var cur strings.Builder
		for _, tok := range strings.Fields(line) {
			switch tok {
			case "÷":
				if cur.Len() > 0 {
					want = append(want, cur.String())
					cur.Reset()
				}
			case "×":
			default:
				cp, err := strconv.ParseUint(tok, 16, 32)
				if err != nil {
					t.Fatalf("%s: %q: %v", path, line, err)
				}
				cur.WriteRune(rune(cp))
			}
		}
		got := fn(strings.Join(want, ""))
		if strings.Join(got, "|") != strings.Join(want, "|") || len(got) != len(want) {
			t.Errorf("%s: %s\n got %q\nwant %q", filepath.Base(path), line, got, want)
		}
		n++
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return n
}
