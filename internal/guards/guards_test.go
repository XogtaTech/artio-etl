package guards

import "testing"

func TestParameterGuardComparesText(t *testing.T) {
	g := &Guard{Kind: "parameter", Parameter: "load_mode", Operator: "equals", Value: "full"}
	for _, c := range []struct {
		mode string
		want bool
	}{{"full", true}, {"delta", false}} {
		got, err := Evaluate(g, Params{"load_mode": c.mode}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got != c.want {
			t.Errorf("load_mode=%s: got %v, want %v", c.mode, got, c.want)
		}
	}
}

// A row count arrives as an integer and the literal as a JSON number, so both
// sides must compare arithmetically rather than as text — otherwise "10" < "9".
func TestRowCountGuardComparesNumerically(t *testing.T) {
	g := &Guard{Kind: "rowCount", Dataframe: "df_c", Operator: "greaterThan", Value: float64(9)}
	got, err := Evaluate(g, nil, RowCounts{"df_c": 10})
	if err != nil {
		t.Fatal(err)
	}
	if !got {
		t.Error("10 > 9 should hold; the comparison fell back to text")
	}
}

func TestRowCountGuardOnAnEmptyFrame(t *testing.T) {
	g := &Guard{Kind: "rowCount", Dataframe: "df_c", Operator: "greaterThan", Value: float64(0)}
	got, err := Evaluate(g, nil, RowCounts{"df_c": 0})
	if err != nil {
		t.Fatal(err)
	}
	if got {
		t.Error("an empty frame must not pass a `> 0` guard")
	}
}

func TestInAndNotIn(t *testing.T) {
	list := []any{"full", "reconcile"}
	in := &Guard{Kind: "parameter", Parameter: "m", Operator: "in", Value: list}
	notIn := &Guard{Kind: "parameter", Parameter: "m", Operator: "notIn", Value: list}

	got, _ := Evaluate(in, Params{"m": "full"}, nil)
	if !got {
		t.Error("`in` should match a listed value")
	}
	got, _ = Evaluate(notIn, Params{"m": "full"}, nil)
	if got {
		t.Error("`notIn` should reject a listed value")
	}
	got, _ = Evaluate(notIn, Params{"m": "delta"}, nil)
	if !got {
		t.Error("`notIn` should admit an unlisted value")
	}
}

// A guard that cannot be resolved must fail rather than default. Defaulting to
// true runs work the author asked to skip; defaulting to false skips work they
// asked to run. Both are silent.
func TestAnUnresolvableGuardIsAnError(t *testing.T) {
	missing := &Guard{Kind: "parameter", Parameter: "absent", Operator: "equals", Value: "x"}
	if _, err := Evaluate(missing, Params{}, nil); err == nil {
		t.Error("a guard naming an unsupplied parameter must error")
	}

	unknown := &Guard{Kind: "rowCount", Dataframe: "nope", Operator: "equals", Value: float64(1)}
	if _, err := Evaluate(unknown, nil, RowCounts{}); err == nil {
		t.Error("a guard counting an unproduced node must error")
	}

	badKind := &Guard{Kind: "weather", Operator: "equals", Value: "sunny"}
	if _, err := Evaluate(badKind, nil, nil); err == nil {
		t.Error("an unknown guard kind must error")
	}
}

func TestOrderingOnNonNumbersIsRefused(t *testing.T) {
	g := &Guard{Kind: "parameter", Parameter: "m", Operator: "greaterThan", Value: "full"}
	if _, err := Evaluate(g, Params{"m": "delta"}, nil); err == nil {
		t.Error("ordering two non-numeric values should be refused, not guessed")
	}
}

func TestNoGuardMeansRun(t *testing.T) {
	got, err := Evaluate(nil, nil, nil)
	if err != nil || !got {
		t.Errorf("a node without a guard runs: got %v, %v", got, err)
	}
}
