// Package quality evaluates data-quality rules and separates the rows that fail.
//
// The dead-letter destination is mandatory in the contract, and the reason is
// worth restating: a rule that rejects rows without saying where they went turns
// a data problem into an invisible one, and the row that broke a load is exactly
// the row an operator needs.
//
// Two behaviours here are deliberate and easy to get wrong.
//
// A rejected row carries its evidence. It is stamped with which rules it failed,
// which node it came from, which run rejected it and when — under the same
// `_dq_*` column names the PySpark engine uses, so the two engines' dead-letter
// tables are comparable rather than merely similar.
//
// The dead-letter **appends**. Rejected rows accumulate across runs on purpose:
// overwriting would erase the evidence from the previous failure, which is the
// evidence someone is most likely to come looking for.
package quality

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/xogtatech/etl-engine-go/internal/frame"
	"github.com/xogtatech/etl-engine-go/internal/predicate"
)

// Column names carrying a rejected row's evidence. These match the PySpark
// engine's constants exactly.
const (
	PassedColumn   = "_dq_passed"
	FailuresColumn = "_dq_failures"
	FromColumn     = "_dq_dataframe"
	RunColumn      = "_dq_run_id"
	AtColumn       = "_dq_rejected_at"
)

// Spec is a `quality` block from the contract.
type Spec struct {
	DeadLetter DeadLetter   `json:"deadLetter"`
	OnFailure  string       `json:"onFailure,omitempty"`
	Columns    []ColumnRule `json:"columns,omitempty"`
	Rows       []RowRule    `json:"rows,omitempty"`
}

// DeadLetter is where rejected rows go.
type DeadLetter struct {
	Format  string `json:"format"`
	Catalog string `json:"catalog"`
	Table   string `json:"table"`
}

// Validate checks a spec's configuration before any row is examined.
//
// An unrecognised on-failure policy used to fall into the quarantine branch,
// which silently drops failing rows from the output — the exact failure mode
// this package exists to prevent. An unnamed dead-letter table would write its
// evidence to a garbage path, and a maxLength of zero rejects every
// non-empty value while looking like a rule that was merely left small.
func (s *Spec) Validate() error {
	if s == nil {
		return nil
	}
	switch s.OnFailure {
	case "", "warn", "fail", "quarantine":
	default:
		return fmt.Errorf(
			"%q is not an on-failure policy; it is warn, fail or quarantine", s.OnFailure)
	}
	if strings.TrimSpace(s.DeadLetter.Table) == "" {
		return fmt.Errorf("rejected rows need somewhere to go; name the dead-letter table")
	}
	for _, r := range s.Columns {
		if r.Kind == "maxLength" && r.Length <= 0 {
			return fmt.Errorf(
				"maxLength %d on %q rejects every non-empty value; give it a positive length",
				r.Length, r.Column)
		}
		if r.Kind == "matches" && r.Pattern == "" {
			return fmt.Errorf("a matches rule on %q needs a pattern", r.Column)
		}
	}
	return nil
}

// ColumnRule constrains one column's values.
type ColumnRule struct {
	Column    string   `json:"column"`
	Kind      string   `json:"kind"`
	Values    []any    `json:"values,omitempty"`
	Minimum   *float64 `json:"minimum,omitempty"`
	Maximum   *float64 `json:"maximum,omitempty"`
	Pattern   string   `json:"pattern,omitempty"`
	Length    int      `json:"length,omitempty"`
	Tolerance float64  `json:"tolerance,omitempty"`
}

// Name identifies the rule in a report and in a rejected row's evidence.
func (r ColumnRule) Name() string { return fmt.Sprintf("%s_%s", r.Column, r.Kind) }

// RowRule is a predicate every row must satisfy.
type RowRule struct {
	RuleName   string  `json:"name"`
	Expression string  `json:"expression"`
	Tolerance  float64 `json:"tolerance,omitempty"`
}

// Result is the outcome of applying a spec.
type Result struct {
	Passing    *frame.Frame
	Rejected   *frame.Frame
	Violations []Violation
}

// Violation records one rule that failed beyond its tolerance.
type Violation struct {
	Rule       string  `json:"rule"`
	FailedRows int     `json:"failedRows"`
	TotalRows  int     `json:"totalRows"`
	Tolerance  float64 `json:"tolerance"`
}

func (v Violation) String() string {
	return fmt.Sprintf("%s (%d of %d rows)", v.Rule, v.FailedRows, v.TotalRows)
}

// Apply evaluates every rule and splits the frame.
func Apply(f *frame.Frame, spec *Spec, node, runID string, now time.Time) (*Result, error) {
	index := map[string]int{}
	for i, fl := range f.Fields {
		index[fl.Name] = i
	}

	// failures[row] lists the rules that row broke, in declaration order.
	failures := make([][]string, f.NumRows())
	counts := map[string]int{}

	for _, rule := range spec.Columns {
		col, ok := index[rule.Column]
		if !ok {
			return nil, fmt.Errorf("COLUMN_NOT_FOUND: quality rule names unknown column %q", rule.Column)
		}
		check, err := columnChecker(rule)
		if err != nil {
			return nil, err
		}
		if rule.Kind == "unique" {
			// Uniqueness is a property of the column, not of a row in
			// isolation, so every member of a duplicated group is rejected —
			// keeping the first would make the result depend on row order.
			seen := map[string]int{}
			for _, row := range f.Rows() {
				if k, ok := row[col].Key(); ok {
					seen[k]++
				}
			}
			for i, row := range f.Rows() {
				k, ok := row[col].Key()
				if ok && seen[k] > 1 {
					failures[i] = append(failures[i], rule.Name())
					counts[rule.Name()]++
				}
			}
			continue
		}
		for i, row := range f.Rows() {
			if !check(row[col]) {
				failures[i] = append(failures[i], rule.Name())
				counts[rule.Name()]++
			}
		}
	}

	for _, rule := range spec.Rows {
		expr, err := predicate.Compile(rule.Expression)
		if err != nil {
			return nil, fmt.Errorf("INVALID_RULE: %s: %v", rule.RuleName, err)
		}
		for _, c := range expr.Columns() {
			if _, ok := index[c]; !ok {
				return nil, fmt.Errorf(
					"COLUMN_NOT_FOUND: rule %s references unknown column %q", rule.RuleName, c)
			}
		}
		for i, row := range f.Rows() {
			ok, err := expr.Eval(row, index)
			if err != nil {
				return nil, err
			}
			if !ok {
				failures[i] = append(failures[i], rule.RuleName)
				counts[rule.RuleName]++
			}
		}
	}

	// A rule fails only when its failing fraction exceeds its tolerance. The
	// default tolerance of 0 means a single bad row fails the rule.
	total := f.NumRows()
	var violations []Violation
	// Violations are reported in the spec's declaration order, not in map
	// order: two runs of one input produce byte-identical reports, and a diff
	// between them means something.
	for _, r := range spec.Columns {
		if failed := counts[r.Name()]; failed > 0 && total > 0 &&
			float64(failed)/float64(total) > r.Tolerance {
			violations = append(violations, Violation{
				Rule: r.Name(), FailedRows: failed, TotalRows: total, Tolerance: r.Tolerance,
			})
		}
	}
	for _, r := range spec.Rows {
		if failed := counts[r.RuleName]; failed > 0 && total > 0 &&
			float64(failed)/float64(total) > r.Tolerance {
			violations = append(violations, Violation{
				Rule: r.RuleName, FailedRows: failed, TotalRows: total, Tolerance: r.Tolerance,
			})
		}
	}

	passing := frame.New(append([]frame.Field{}, f.Fields...))
	rejected := frame.New(append(append([]frame.Field{}, f.Fields...),
		frame.Field{Name: FailuresColumn, Kind: frame.KindString},
		frame.Field{Name: FromColumn, Kind: frame.KindString},
		frame.Field{Name: RunColumn, Kind: frame.KindString},
		frame.Field{Name: AtColumn, Kind: frame.KindTimestamp},
	))

	for i, row := range f.Rows() {
		if len(failures[i]) == 0 {
			if err := passing.Append(append([]frame.Value{}, row...)); err != nil {
				return nil, err
			}
			continue
		}
		out := append([]frame.Value{}, row...)
		out = append(out,
			frame.Str(strings.Join(failures[i], ",")),
			frame.Str(node),
			frame.Str(runID),
			frame.Time(now.UTC()),
		)
		if err := rejected.Append(out); err != nil {
			return nil, err
		}
	}

	return &Result{Passing: passing, Rejected: rejected, Violations: violations}, nil
}

// columnChecker builds the predicate for one column rule. It returns true when
// the value is acceptable.
func columnChecker(r ColumnRule) (func(frame.Value) bool, error) {
	switch r.Kind {
	case "notNull":
		return func(v frame.Value) bool { return !v.Null }, nil

	case "inSet":
		allowed := make(map[string]bool, len(r.Values))
		for _, v := range r.Values {
			allowed[literal(v)] = true
		}
		return func(v frame.Value) bool {
			// A null is not a member of any set, but neither is it a value the
			// set rule is about; notNull is the rule that catches it. Treating
			// null as a violation here would make every inSet rule an implicit
			// notNull.
			if v.Null {
				return true
			}
			return allowed[v.String()]
		}, nil

	case "between":
		if r.Minimum == nil && r.Maximum == nil {
			return nil, fmt.Errorf("INVALID_RULE: between needs a minimum or a maximum")
		}
		return func(v frame.Value) bool {
			if v.Null {
				return true
			}
			f, ok := v.AsFloat()
			if !ok {
				return false
			}
			if r.Minimum != nil && f < *r.Minimum {
				return false
			}
			if r.Maximum != nil && f > *r.Maximum {
				return false
			}
			return true
		}, nil

	case "matches":
		re, err := regexp.Compile(r.Pattern)
		if err != nil {
			return nil, fmt.Errorf("INVALID_PATTERN: %q: %v", r.Pattern, err)
		}
		return func(v frame.Value) bool {
			if v.Null {
				return true
			}
			return re.MatchString(v.String())
		}, nil

	case "maxLength":
		return func(v frame.Value) bool {
			if v.Null {
				return true
			}
			return len([]rune(v.String())) <= r.Length
		}, nil

	case "unique":
		// Handled by the caller, which can see the whole column.
		return func(frame.Value) bool { return true }, nil
	}
	return nil, fmt.Errorf("UNSUPPORTED_RULE: %q is not a column rule kind", r.Kind)
}

func literal(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case float64:
		if t == float64(int64(t)) {
			return fmt.Sprintf("%d", int64(t))
		}
		return fmt.Sprintf("%v", t)
	default:
		return fmt.Sprint(t)
	}
}
