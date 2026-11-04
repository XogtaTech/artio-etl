package contract

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func decodeArg(t *testing.T, text string) Arg {
	t.Helper()
	var a Arg
	if err := json.Unmarshal([]byte(text), &a); err != nil {
		t.Fatal(err)
	}
	return a
}

func TestLiteralTyping(t *testing.T) {
	cases := []struct {
		in   string
		want any
	}{
		{`2`, int64(2)},
		{`2.0`, float64(2)},
		{`2e3`, float64(2000)},
		{`-1`, int64(-1)},
		{`-1.5`, float64(-1.5)},
		{`9007199254740993`, int64(9007199254740993)}, // 2^53+1: a float64 would round it to ...992
		{`18446744073709551616`, float64(18446744073709551616)},
		{`"x"`, "x"},
		{`true`, true},
	}
	for _, c := range cases {
		a := decodeArg(t, `{"kind":"literal","value":`+c.in+`}`)
		if a.Value != c.want {
			t.Errorf("%s decoded as %T(%v), want %T(%v)", c.in, a.Value, a.Value, c.want, c.want)
		}
	}
	if a := decodeArg(t, `{"kind":"literal","value":null}`); a.Value != nil {
		t.Errorf("null decoded as %v", a.Value)
	}
	if a := decodeArg(t, `{"kind":"column","value":"x"}`); a.Kind != "column" || a.Value != "x" {
		t.Errorf("column arg: %+v", a)
	}
}

func TestNestedLiteralsAreTyped(t *testing.T) {
	a := decodeArg(t, `{"kind":"literal","value":[1,2.5,{"k":3}]}`)
	l := a.Value.([]any)
	if l[0] != int64(1) || l[1] != float64(2.5) || l[2].(map[string]any)["k"] != int64(3) {
		t.Errorf("nested literal typed %#v", l)
	}
}

func TestFileLayoutDecodesAndValidates(t *testing.T) {
	doc := func(src string) string {
		return `{"version":"1.9","pipeline":{"name":"p","blocks":[{"name":"b","source":` + src +
			`,"columns":[{"name":"a","type":"string","keep":true}]}],"targets":[{"block":"b","format":"delta","catalog":"lake","table":"s.t","load":{"mode":"append"}}]}}`
	}
	ok := doc(`{"kind":"file","connection":"c","format":"ebcdic","path":"a/*.dat","layout":{"kind":"copybook","ref":"l.cpy"}}`)
	d, err := Parse([]byte(ok))
	if err != nil {
		t.Fatal(err)
	}
	if l := d.Pipeline.Blocks[0].Source.FileLayout; l == nil || l.Kind != "copybook" || l.Ref != "l.cpy" {
		t.Fatalf("layout = %+v", l)
	}
	out, _ := json.Marshal(d.Pipeline.Blocks[0].Source)
	if !strings.Contains(string(out), `"layout":{"kind":"copybook","ref":"l.cpy"}`) {
		t.Errorf("layout lost on re-encode: %s", out)
	}
	bad := map[string]string{
		`{"kind":"file","connection":"c","format":"ebcdic","path":"p"}`:                                                    "MISSING_LAYOUT",
		`{"kind":"file","connection":"c","format":"ebcdic","path":"p","layout":{"kind":"file-layout","ref":"x"}}`:          "INVALID_LAYOUT",
		`{"kind":"file","connection":"c","format":"fixed","path":"p","layout":{"kind":"file-layout"}}`:                     "MISSING_LAYOUT_REF",
		`{"kind":"file","connection":"c","format":"parquet","path":"p","layout":{"kind":"extracted","ref":"x"}}`:           "INVALID_LAYOUT",
		`{"kind":"file","connection":"c","format":"csv","path":"p","layout":{"kind":"copybook","ref":"x"}}`:                "INVALID_LAYOUT",
		`{"kind":"file","connection":"c","format":"fixed","path":"p","layout":{"kind":"file-layout","ref":"x","extra":1}}`: "MALFORMED_DOCUMENT",
		`{"kind":"file","connection":"c","format":"fixed","path":"p","layout":"generic"}`:                                  "INVALID_LAYOUT",
	}
	for src, code := range bad {
		_, err := Parse([]byte(doc(src)))
		var e *Error
		if err == nil || !errors.As(err, &e) || e.Code != code {
			t.Errorf("%s: got %v, want %s", src, err, code)
		}
	}
	good := doc(`{"kind":"file","connection":"c","format":"parquet","path":"p","layout":{"kind":"extracted"}}`)
	if _, err := Parse([]byte(good)); err != nil {
		t.Errorf("extracted layout: %v", err)
	}
}
