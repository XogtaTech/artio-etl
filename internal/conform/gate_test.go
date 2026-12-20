package conform_test

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// The cross-engine comparison, as a gate.
//
// docs/CONFORMANCE.md described a procedure: install Spark, run two scripts,
// read a diff. A procedure is run when somebody remembers to run it, and this
// one was not in ci/check.sh at all — so "the two engines agree" was a claim
// with no mechanism behind it, and it stayed a claim through every release.
//
// Spark cannot run inside an ordinary test: it needs a JVM, a Python
// environment and thirty seconds of startup. So Spark's answers are pinned.
// testdata/conformance/spark.golden.json is what a real Spark 4.2.0 produced
// for testdata/conformance/cases.json, and this test runs the same cases
// through the Go engine and compares. scripts/refresh_conformance.sh
// regenerates the golden against a live Spark, which is how the pinned answers
// stay true; the gate itself needs nothing but Go.
//
// Divergences are pinned too, in known-divergences.json, and the test fails in
// both directions: a divergence that is not on the list fails, and a listed
// divergence that has stopped diverging fails as well. The second half is what
// stops the list rotting into a place where problems go to be forgotten —
// fixing something forces you to strike it off.
func TestGoMatchesPinnedSpark(t *testing.T) {
	dir := filepath.Join("..", "..", "testdata", "conformance")
	golden := load[[]outcome](t, filepath.Join(dir, "spark.golden.json"))
	known := load[[]divergence](t, filepath.Join(dir, "known-divergences.json"))

	// The Go side comes from the same binary the live harness drives, so the
	// gate and the procedure cannot disagree about what a case means.
	bin := filepath.Join(t.TempDir(), "conformance")
	build := exec.Command("go", "build", "-o", bin, "../../cmd/conformance")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building cmd/conformance: %v\n%s", err, out)
	}
	raw, err := exec.Command(bin, filepath.Join(dir, "cases.json")).Output() // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
	if err != nil {
		t.Fatalf("running cmd/conformance: %v", err)
	}
	var mine []outcome
	if err := json.Unmarshal(raw, &mine); err != nil {
		t.Fatal(err)
	}

	// Membership before comparison. The loop below walks the answers that came
	// back and looks each one up, so a case that disappears is a case nobody
	// asks about: drop one from cases.json and the gate compares 176 results
	// happily and passes. A comparison over whatever turned up is not a
	// comparison over the suite.
	//
	// Three sets have to agree: the cases asked, the answers pinned, and the
	// answers produced. Any of them drifting is a hole, and the direction
	// matters — a missing case is silent where a wrong one is loud.
	var cases []struct {
		Fn   string `json:"fn"`
		Args []any  `json:"args,omitempty"`
	}
	asked := load[[]json.RawMessage](t, filepath.Join(dir, "cases.json"))
	_ = cases
	exprsOf := func(os []outcome) map[string]bool {
		m := map[string]bool{}
		for _, o := range os {
			if m[o.Expr] {
				t.Errorf("%s appears more than once; the suite has a duplicate", o.Expr)
			}
			m[o.Expr] = true
		}

		return m
	}
	goSet, sparkSet := exprsOf(mine), exprsOf(golden)
	if len(asked) != len(mine) {
		t.Errorf("cases.json holds %d cases and the engine answered %d; a case that is not "+
			"asked about is not compared", len(asked), len(mine))
	}
	for expr := range goSet {
		if !sparkSet[expr] {
			t.Errorf("%s was answered here and has no pinned Spark answer", expr)
		}
	}
	for expr := range sparkSet {
		if !goSet[expr] {
			t.Errorf("%s is pinned and was not answered here; the case has gone missing", expr)
		}
	}

	allowed := map[string]divergence{}
	for _, d := range known {
		allowed[d.Expr] = d
	}
	spark := map[string]outcome{}
	for _, o := range golden {
		spark[o.Expr] = o
	}

	stillDiverging := map[string]bool{}
	var unexpected []string
	for _, got := range mine {
		want, ok := spark[got.Expr]
		if !ok {
			t.Errorf("%s: no pinned Spark answer; regenerate the golden", got.Expr)
			continue
		}
		// Both refusing is comparable and fine: the messages differ across
		// engines and there is nothing to compare beyond the refusal itself.
		// One refusing where the other answered is a divergence, and skipping
		// it was a hole big enough to drive a regression through — an
		// injected error on a previously passing case slipped by unnoticed.
		// A crash is not a refusal. Spark erroring and this engine panicking
		// would otherwise pass as "both refused", which is exactly the case
		// where the engine most needs to be told.
		if strings.HasPrefix(got.Error, "PANIC") {
			unexpected = append(unexpected, got.Expr+": go crashed ("+got.Error+")")
			continue
		}
		if got.Error != "" && want.Error != "" {
			continue
		}
		if (got.Error == "") != (want.Error == "") {
			unexpected = append(unexpected, got.Expr+
				": go="+outcomeWord(got)+", spark="+outcomeWord(want))
			continue
		}
		if got.Value == want.Value && got.IsNull == want.IsNull && got.Type == want.Type {
			continue
		}
		if d, listed := allowed[got.Expr]; listed {
			stillDiverging[got.Expr] = true
			// A listed divergence has to still be the one that was listed. If
			// it has changed shape it is a new divergence wearing an old name.
			if d.GoType != got.Type || d.SparkType != want.Type {
				t.Errorf("%s: the listed divergence changed shape — was go=%s spark=%s, "+
					"now go=%s spark=%s", got.Expr, d.GoType, d.SparkType, got.Type, want.Type)
			}
			// A segmentation difference is pinned value for value: both
			// answers are written down, and either one moving is a failure.
			if fn, ok := valueClasses[d.Class]; ok && fn == got.Fn {
				if got.Value != d.GoValue || want.Value != d.SparkValue || got.IsNull != want.IsNull {
					t.Errorf("%s: the listed %s difference changed — was go=%q spark=%q, now go=%q spark=%q",
						got.Expr, d.Class, d.GoValue, d.SparkValue, got.Value, want.Value)
				}
				continue
			}
			// Otherwise the list permits a difference of *type*, never of value. That
			// was not enforced, and the hole was exactly the size of the thing
			// the list exists to prevent: abs(-5) could answer 999 instead of 5,
			// keep its listed bigint-against-int difference, and pass. A wrong
			// answer is not a known divergence whatever else is true about it.
			if got.Value != want.Value || got.IsNull != want.IsNull {
				t.Errorf("%s is listed as a type difference and the values now differ too: "+
					"go=%q spark=%q. Only the type may differ",
					got.Expr, got.Value, want.Value)
			}
			continue
		}
		unexpected = append(unexpected, got.Expr+
			": go="+got.Type+" "+quoteVal(got.Value)+
			", spark="+want.Type+" "+quoteVal(want.Value))
	}

	sort.Strings(unexpected)
	for _, u := range unexpected {
		t.Errorf("the engines disagree and it is not a known divergence — %s", u)
	}

	var fixed []string
	for expr := range allowed {
		if !stillDiverging[expr] {
			fixed = append(fixed, expr)
		}
	}
	sort.Strings(fixed)
	for _, f := range fixed {
		t.Errorf("%s no longer diverges: strike it from "+
			"testdata/conformance/known-divergences.json so the list keeps meaning something", f)
	}
}

// valueClasses are the only classes of known divergence that may differ in
// value, each confined to the one function it describes. sentences() follows
// Unicode UAX #29 where Spark follows the JVM's locale break iterators: the
// two are different specifications of where words and sentences end, both
// deterministic, and the differences are documented one by one in
// docs/SPARK-DIFFERENCES.md. Each such entry pins both answers (goValue and
// sparkValue), so it cannot become a place where a wrong answer hides.
var valueClasses = map[string]string{
	"uax29-segmentation": "sentences",
}

// Nothing on the known list may be a difference in a value, outside the
// segmentation class above.
//
// A type difference can be benign — Go has one integer width where Spark has
// four, and both answer the same exact integer. A value difference never is:
// it means the two engines computed different answers, and pinning that as
// "known" would be using the list to hide the thing it exists to surface. The
// one exception is a documented difference of specification, and it is held
// to more than a type difference is: both values are pinned and compared.
func TestNoKnownDivergenceIsAValueDifference(t *testing.T) {
	dir := filepath.Join("..", "..", "testdata", "conformance")
	golden := load[[]outcome](t, filepath.Join(dir, "spark.golden.json"))
	known := load[[]divergence](t, filepath.Join(dir, "known-divergences.json"))

	spark := map[string]outcome{}
	for _, o := range golden {
		spark[o.Expr] = o
	}
	for _, d := range known {
		if d.Class == "" || d.Why == "" {
			t.Errorf("%s is on the known list with no class or no reason", d.Expr)
		}
		want, ok := spark[d.Expr]
		if !ok {
			t.Errorf("%s is on the known list but has no pinned Spark answer", d.Expr)
			continue
		}
		if fn, ok := valueClasses[d.Class]; ok {
			if d.Fn != fn {
				t.Errorf("%s: class %s is only for %s", d.Expr, d.Class, fn)
			}
			if d.SparkValue != want.Value || d.GoValue == "" || d.GoValue == d.SparkValue {
				t.Errorf("%s: a %s entry must pin both answers, and Spark's must be the golden one", d.Expr, d.Class)
			}
		} else if d.GoValue != "" || d.SparkValue != "" {
			t.Errorf("%s: only a %v class may pin values", d.Expr, valueClasses)
		}
	}
}

type outcome struct {
	Fn     string `json:"fn"`
	Expr   string `json:"expr"`
	Type   string `json:"type"`
	Value  string `json:"value"`
	IsNull bool   `json:"isNull"`
	Error  string `json:"error,omitempty"`
}

type divergence struct {
	Fn        string `json:"fn"`
	Expr      string `json:"expr"`
	Class     string `json:"class"`
	GoType    string `json:"goType"`
	SparkType string `json:"sparkType"`
	// GoValue and SparkValue are set only for a class in valueClasses.
	GoValue    string `json:"goValue,omitempty"`
	SparkValue string `json:"sparkValue,omitempty"`
	Why        string `json:"why"`
}

func load[T any](t *testing.T, path string) T {
	t.Helper()
	var v T
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &v); err != nil {
		t.Fatalf("%s: %v", path, err)
	}

	return v
}

func quoteVal(s string) string { return "\"" + s + "\"" }

// outcomeWord describes an outcome for the success-versus-error message, where
// quoting a value that does not exist would read as an empty answer rather
// than as no answer.
func outcomeWord(o outcome) string {
	if o.Error != "" {
		return "error(" + o.Error + ")"
	}

	return "answered " + quoteVal(o.Value)
}
