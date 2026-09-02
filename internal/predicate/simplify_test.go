package predicate

import "testing"

func simplifyText(t *testing.T, text string) (string, Tri) {
	t.Helper()
	e, err := Compile(text)
	if err != nil {
		t.Fatalf("compile %q: %v", text, err)
	}
	root, err := e.Root()
	if err != nil {
		t.Fatalf("root %q: %v", text, err)
	}
	n, tri := Simplify(root)
	if tri != Unknown {
		return "", tri
	}
	got, err := RenderNode(n)
	if err != nil {
		t.Fatalf("render %q: %v", text, err)
	}
	return got, tri
}

// A NOT around a subtree is often unrenderable, where a negated leaf is a
// comparison with a flipped operator. Pushing it inward is what makes the
// filter pushable at all.
func TestNotIsPushedToTheLeaves(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"NOT (a > 5)", "a <= 5"},
		{"NOT (a = 1)", "a != 1"},
		{"NOT (a <= 5)", "a > 5"},
		{"NOT (NOT (a = 1))", "a = 1"},
		{"NOT (a IS NULL)", "a IS NOT NULL"},
	} {
		if got, tri := simplifyText(t, c.in); got != c.want || tri != Unknown {
			t.Errorf("%s -> %q (%v), want %q", c.in, got, tri, c.want)
		}
	}
}

// De Morgan holds under three-valued logic: a null operand answers UNKNOWN on
// both sides, so neither form changes which rows survive.
func TestDeMorganDistributesNot(t *testing.T) {
	got, tri := simplifyText(t, "NOT (a = 1 AND b = 2)")
	if tri != Unknown {
		t.Fatalf("tri = %v, want Unknown", tri)
	}
	if got != "(a != 1 OR b != 2)" {
		t.Errorf("NOT(a = 1 AND b = 2) -> %q", got)
	}
	got, _ = simplifyText(t, "NOT (a = 1 OR b = 2)")
	if got != "(a != 1 AND b != 2)" {
		t.Errorf("NOT(a = 1 OR b = 2) -> %q", got)
	}
}

// A filter keeps a row only when the predicate answers TRUE, so a conjunction
// that can never be TRUE means the read can be skipped — even where the
// predicate is strictly UNKNOWN rather than FALSE for a null column.
func TestUnsatisfiableConjunctionsAreDecidedWithoutARow(t *testing.T) {
	for _, in := range []string{
		"a = 1 AND a = 2",
		"a = 1 AND a != 1",
		"a IS NULL AND a IS NOT NULL",
		"a > 5 AND a < 3",
		"a > 5 AND a < 5",
		"a >= 5 AND a < 5",
		"a = 1 AND a = 2 AND b = 3",
	} {
		if _, tri := simplifyText(t, in); tri != AlwaysFalse {
			t.Errorf("%s: tri = %v, want AlwaysFalse", in, tri)
		}
	}
}

// The cases that look similar and are satisfiable. A rule that skips a read is
// only safe if it never fires here.
func TestSatisfiableConjunctionsAreLeftAlone(t *testing.T) {
	for _, in := range []string{
		"a = 1 AND b = 2",   // different columns
		"a > 5 AND a > 3",   // same direction
		"a >= 5 AND a <= 5", // meets at one inclusive point
		"a > 5 AND a < 9",
		"a = 1 AND b != 1",
		"a IS NULL AND b IS NOT NULL",
		"a != 1 AND a != 2",
	} {
		if _, tri := simplifyText(t, in); tri != Unknown {
			t.Errorf("%s: tri = %v, want Unknown", in, tri)
		}
	}
}

// A contradiction inside one branch of an OR collapses that branch, not the
// whole filter.
func TestAContradictionInOneOrBranchLeavesTheOther(t *testing.T) {
	got, tri := simplifyText(t, "(a = 1 AND a = 2) OR b = 3")
	if tri != Unknown {
		t.Fatalf("tri = %v, want Unknown", tri)
	}
	if got != "b = 3" {
		t.Errorf("got %q, want %q", got, "b = 3")
	}
}
