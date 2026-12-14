package quality

import (
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func customers() *frame.Frame {
	f := frame.New([]frame.Field{
		{Name: "cust_id", Kind: frame.KindInt},
		{Name: "email", Kind: frame.KindString},
		{Name: "region", Kind: frame.KindString},
		{Name: "balance", Kind: frame.KindFloat},
	})
	mustSet(f, [][]frame.Value{
		{frame.Int(1), frame.Str("ada@example.com"), frame.Str("US"), frame.Float(1250)},
		{frame.Int(2), frame.Str("bo@example.com"), frame.Str("US"), frame.Float(99)},
		{frame.Int(3), frame.Str("cy@example.com"), frame.Str("EU"), frame.Float(42000.50)},
		{frame.Int(4), frame.NullOf(frame.KindString), frame.Str("EU"), frame.Float(0)},
		{frame.Int(5), frame.Str("eve@example.com"), frame.Str("APAC"), frame.Float(-17.25)},
	})
	return f
}

func apply(t *testing.T, spec *Spec) *Result {
	t.Helper()
	r, err := Apply(customers(), spec, "df_c", "run-1", time.Unix(0, 0).UTC())
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	return r
}

func TestNotNullRejectsOnlyTheNullRow(t *testing.T) {
	r := apply(t, &Spec{Columns: []ColumnRule{{Column: "email", Kind: "notNull"}}})
	if r.Passing.NumRows() != 4 {
		t.Errorf("passing = %d, want 4", r.Passing.NumRows())
	}
	if r.Rejected.NumRows() != 1 {
		t.Fatalf("rejected = %d, want 1", r.Rejected.NumRows())
	}
	if got := r.Rejected.At(0, r.Rejected.Index("cust_id")).I; got != 4 {
		t.Errorf("rejected customer %d, want 4", got)
	}
}

// The evidence is the point of a dead-letter table.
func TestARejectedRowCarriesItsEvidence(t *testing.T) {
	r := apply(t, &Spec{Columns: []ColumnRule{{Column: "email", Kind: "notNull"}}})
	row := r.Rejected.Row(0)
	if got := row[r.Rejected.Index(FailuresColumn)].String(); got != "email_notNull" {
		t.Errorf("%s = %q", FailuresColumn, got)
	}
	if got := row[r.Rejected.Index(FromColumn)].String(); got != "df_c" {
		t.Errorf("%s = %q, want the source node", FromColumn, got)
	}
	if got := row[r.Rejected.Index(RunColumn)].String(); got != "run-1" {
		t.Errorf("%s = %q", RunColumn, got)
	}
	if r.Rejected.Index(AtColumn) < 0 {
		t.Errorf("a rejected row must carry %s", AtColumn)
	}
}

// inSet must not become an implicit notNull: a null is not a set member, but it
// is notNull's business, not inSet's.
func TestInSetIgnoresNulls(t *testing.T) {
	r := apply(t, &Spec{Columns: []ColumnRule{
		{Column: "email", Kind: "inSet", Values: []any{"ada@example.com", "bo@example.com",
			"cy@example.com", "eve@example.com"}},
	}})
	if r.Rejected.NumRows() != 0 {
		t.Errorf("inSet rejected %d rows; the null should have been left to notNull",
			r.Rejected.NumRows())
	}
}

func TestARowBreakingTwoRulesRecordsBoth(t *testing.T) {
	r := apply(t, &Spec{Columns: []ColumnRule{
		{Column: "email", Kind: "notNull"},
		{Column: "email", Kind: "maxLength", Length: 3},
	}})
	// Row 4 is null so it fails notNull; maxLength ignores nulls, so it should
	// carry exactly one rule while the others carry maxLength.
	for _, row := range r.Rejected.Rows() {
		id := row[r.Rejected.Index("cust_id")].I
		got := row[r.Rejected.Index(FailuresColumn)].String()
		if id == 4 && got != "email_notNull" {
			t.Errorf("customer 4 evidence = %q", got)
		}
		if id != 4 && !strings.Contains(got, "email_maxLength") {
			t.Errorf("customer %d evidence = %q", id, got)
		}
	}
}

func TestBetweenBoundsTheBalance(t *testing.T) {
	min := 0.0
	r := apply(t, &Spec{Columns: []ColumnRule{
		{Column: "balance", Kind: "between", Minimum: &min},
	}})
	// Only customer 5's balance is negative.
	if r.Rejected.NumRows() != 1 {
		t.Fatalf("rejected = %d, want 1", r.Rejected.NumRows())
	}
	if got := r.Rejected.At(0, r.Rejected.Index("cust_id")).I; got != 5 {
		t.Errorf("rejected customer %d, want 5", got)
	}
}

// Every member of a duplicated group is rejected. Keeping the first would make
// the outcome depend on row order.
func TestUniqueRejectsEveryMemberOfADuplicate(t *testing.T) {
	r := apply(t, &Spec{Columns: []ColumnRule{{Column: "region", Kind: "unique"}}})
	if r.Rejected.NumRows() != 4 {
		t.Errorf("rejected = %d, want 4 (two US and two EU)", r.Rejected.NumRows())
	}
	if r.Passing.NumRows() != 1 {
		t.Errorf("passing = %d, want 1 (APAC)", r.Passing.NumRows())
	}
}

func TestToleranceAdmitsAFailingFractionBelowIt(t *testing.T) {
	// One row of five fails: 0.2. A tolerance of 0.25 admits it; the rows are
	// still separated, but the rule is not a violation.
	r := apply(t, &Spec{Columns: []ColumnRule{
		{Column: "email", Kind: "notNull", Tolerance: 0.25},
	}})
	if len(r.Violations) != 0 {
		t.Errorf("0.2 failing under a 0.25 tolerance should not be a violation: %v", r.Violations)
	}
	if r.Rejected.NumRows() != 1 {
		t.Errorf("the row is still rejected: got %d", r.Rejected.NumRows())
	}

	strict := apply(t, &Spec{Columns: []ColumnRule{{Column: "email", Kind: "notNull"}}})
	if len(strict.Violations) != 1 {
		t.Errorf("a zero tolerance makes one bad row a violation: %v", strict.Violations)
	}
}

func TestRowRuleIsAPredicateOverTheRow(t *testing.T) {
	r := apply(t, &Spec{Rows: []RowRule{
		{RuleName: "positive_balance", Expression: "balance > 0"},
	}})
	// Customer 4 has exactly zero and customer 5 is negative.
	if r.Rejected.NumRows() != 2 {
		t.Errorf("rejected = %d, want 2", r.Rejected.NumRows())
	}
}

func TestAnUnknownColumnIsATypedError(t *testing.T) {
	_, err := Apply(customers(), &Spec{Columns: []ColumnRule{{Column: "nope", Kind: "notNull"}}},
		"df_c", "run-1", time.Now())
	if err == nil {
		t.Fatal("expected COLUMN_NOT_FOUND")
	}
}

// mustSet loads a fixture into a frame.
//
// A frame stores columns, so rows are handed to it rather than assigned into
// it. A fixture whose rows do not match its schema is a broken test rather than
// a failing one, and most of these fixtures are built outside a test function
// where there is no *testing.T to report to, so it panics.
func mustSet(f *frame.Frame, rows [][]frame.Value) *frame.Frame {
	if err := f.SetRows(rows); err != nil {
		panic(err)
	}
	return f
}

// An unrecognised on-failure policy used to fall into the quarantine branch,
// silently dropping failing rows from the output. A spec that says something
// the engine does not understand is refused before a row is read.
func TestValidateRefusesWhatItCannotHonour(t *testing.T) {
	good := func() *Spec {
		return &Spec{
			DeadLetter: DeadLetter{Table: "dl"},
			Columns:    []ColumnRule{{Column: "email", Kind: "notNull"}},
		}
	}

	if err := good().Validate(); err != nil {
		t.Fatalf("a well-formed spec was refused: %v", err)
	}
	for _, policy := range []string{"", "warn", "fail", "quarantine"} {
		s := good()
		s.OnFailure = policy
		if err := s.Validate(); err != nil {
			t.Errorf("policy %q should be accepted: %v", policy, err)
		}
	}
	s := good()
	s.OnFailure = "drop"
	if err := s.Validate(); err == nil {
		t.Error("an unknown on-failure policy must be refused, not quarantined")
	}

	s = good()
	s.DeadLetter.Table = "  "
	if err := s.Validate(); err == nil {
		t.Error("an empty dead-letter table must be refused")
	}

	s = good()
	s.Columns = []ColumnRule{{Column: "email", Kind: "maxLength"}}
	if err := s.Validate(); err == nil {
		t.Error("maxLength without a positive length must be refused")
	}

	s = good()
	s.Columns = []ColumnRule{{Column: "email", Kind: "matches"}}
	if err := s.Validate(); err == nil {
		t.Error("matches without a pattern must be refused")
	}
}

func TestValidateDeadLetterFormat(t *testing.T) {
	cases := []struct {
		dl   DeadLetter
		want string // substring of the error; empty means valid
	}{
		{DeadLetter{Table: "dl"}, ""},
		{DeadLetter{Format: "parquet", Table: "dl"}, ""},
		{DeadLetter{Format: "iceberg", Catalog: "out", Table: "dq.dl"}, ""},
		{DeadLetter{Format: "iceberg", Table: "dq.dl"}, "needs a catalog"},
		{DeadLetter{Format: "avro", Table: "dl"}, `"avro" is not a dead-letter format`},
	}
	for _, c := range cases {
		err := (&Spec{DeadLetter: c.dl}).Validate()
		switch {
		case c.want == "" && err != nil:
			t.Errorf("%+v: unexpected error %v", c.dl, err)
		case c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)):
			t.Errorf("%+v: error = %v, want it to contain %q", c.dl, err, c.want)
		}
	}
}

// The passing and rejected frames must not share a schema's backing array.
// The rejected schema was the passing one with the evidence fields appended,
// which writes them into the passing slice's spare capacity whenever the
// allocator rounded it up: an append to one frame's schema would then rename
// the other's columns. Every width up to eighty, so some are rounded by four or more.
func TestPassingAndRejectedSchemasDoNotShareStorage(t *testing.T) {
	for width := 1; width <= 80; width++ {
		fields := make([]frame.Field, width)
		for i := range fields {
			fields[i] = frame.Field{Name: "c" + strings.Repeat("x", i), Kind: frame.KindInt}
		}
		f := frame.New(fields)
		row := make([]frame.Value, width)
		for r := 0; r < 2; r++ {
			for i := range row {
				row[i] = frame.Int(int64(r))
			}
			if r == 1 {
				row[0] = frame.NullOf(frame.KindInt)
			}
			mustSet(f, append(f.AllRows(), append([]frame.Value(nil), row...)))
		}
		res, err := Apply(f, &Spec{Columns: []ColumnRule{{Column: "c", Kind: "notNull"}}}, "n", "r", time.Unix(0, 0).UTC())
		if err != nil {
			t.Fatal(err)
		}
		p, rj := res.Passing.Fields, res.Rejected.Fields
		if cap(p) > len(p) && &p[:len(p)+1][len(p)] == &rj[len(p)] {
			t.Fatalf("width %d: the rejected schema's evidence fields sit in the passing schema's spare capacity", width)
		}
	}
}
