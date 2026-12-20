package transforms

import (
	"encoding/json"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"strings"
	"testing"
)

func TestJSONValidFastNeverOvershoots(t *testing.T) {
	r := rand.New(rand.NewSource(5))
	atoms := []string{"{", "}", "[", "]", ",", ":", `"`, `"a"`, `"k"`, "1", "-", "0", "01", "1.5", "1e5", "1e", ".", "true", "tru", "null", "false", " ", "\n", `\`, `é`, `\u00g9`, `\n`, "\t", `"a\"b"`, "é", "\x00", "+", "E", "-0", "2.", `{"k":1}`, `[1,2]`}
	n, valid := 0, 0
	for i := 0; i < 400000; i++ {
		var b strings.Builder
		for j, m := 0, r.Intn(10); j < m; j++ {
			b.WriteString(atoms[r.Intn(len(atoms))])
		}
		s := b.String()
		n++
		if jsonValidFast(s) {
			valid++
			if !json.Valid([]byte(s)) {
				t.Fatalf("jsonValidFast accepts %q that json.Valid rejects", s)
			}
		}
	}
	for _, s := range []string{`{"id":1,"k":"gold","v":3.25,"n":{"d":2}}`, `[]`, `{}`, ` [1 , {"a" : [null,true,false]}] `, `"x"`, `-0.5e-3`, strings.Repeat("[", 70) + strings.Repeat("]", 70)} {
		if jsonValidFast(s) && !json.Valid([]byte(s)) {
			t.Fatalf("accepts %q", s)
		}
	}
	if valid == 0 {
		t.Fatal("random corpus never produced a valid document")
	}
}
