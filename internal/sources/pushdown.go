package sources

// Which parts of a block filter a source may evaluate, and which the engine
// must.
//
// A block's `filters` are handed to its source. A source may only take a
// conjunct whose answer it would give exactly as the engine does: the engine
// follows Spark (a string against a number is read as a number, a decimal is
// compared exactly, a timestamp against ISO text is compared as an instant),
// and a database follows its own rules — Postgres refuses `varchar > 5`,
// MySQL compares strings case-insensitively, a SQL Server BIT has no TRUE.
// Where the two could differ the conjunct is not pushed; it stays in the
// engine and runs on the rows the source returns. Nothing is lost by that but
// the saving, and nothing wrong is returned.
//
// The filter is split at its top-level ANDs, so one awkward conjunct does not
// keep its neighbours from being pushed.

import (
	"fmt"
	"strings"
	"time"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/predicate"
)

// declaredKinds maps a declared column's lower-cased source name to its kind.
// A database knows a column by its source name only, so JDBC passes
// withAlias false and a filter written in alias terms is left to the engine;
// an Iceberg read resolves an alias to the source column itself.
func declaredKinds(cols []contract.Column, withAlias bool) map[string]frame.Kind {
	kinds := map[string]frame.Kind{}
	for _, c := range cols {
		k := frame.FieldFromContract(c.Name, c.Type).Kind
		kinds[strings.ToLower(c.Name)] = k
		if withAlias && c.Alias != "" {
			kinds[strings.ToLower(c.Alias)] = k
		}
	}
	return kinds
}

// ---- Iceberg ----------------------------------------------------------------

// splitIcebergFilters turns block filters into an Iceberg row filter for the
// conjuncts Iceberg can evaluate exactly, and returns the rest for the engine.
func splitIcebergFilters(filters []string, cols []contract.Column) (expr iceberg.BooleanExpression, residual []*predicate.Expr, err error) {
	kinds := declaredKinds(cols, true)
	vocab := filterVocabulary(cols)
	var combined iceberg.BooleanExpression
	for i, text := range filters {
		e, err := predicate.Compile(text)
		if err != nil {
			return nil, nil, fmt.Errorf("READ_FAILED: filter %d (%q): %v", i+1, text, err)
		}
		for _, part := range e.ConjunctExprs() {
			expr, ok := icebergConjunct(part, kinds, vocab)
			if !ok {
				residual = append(residual, part)
				continue
			}
			if combined == nil {
				combined = expr
			} else {
				combined = iceberg.NewAnd(combined, expr)
			}
		}
	}
	return combined, residual, nil
}

// icebergConjunct translates one conjunct, or says it cannot be done exactly.
func icebergConjunct(part *predicate.Expr, kinds map[string]frame.Kind, vocab filterVocab) (iceberg.BooleanExpression, bool) {
	root, err := part.Root()
	if err != nil {
		return nil, false
	}
	// NOT pushed to the leaves: a negated leaf is a flipped operator or a
	// Negated flag, which is something Iceberg can state; a NOT around a
	// subtree is not something it states with SQL's null behaviour.
	simplified, tri := predicate.Simplify(root)
	if tri != predicate.Unknown {
		return nil, false
	}
	if !icebergPushable(simplified, kinds) {
		return nil, false
	}
	expr, err := toIcebergExpr(simplified, vocab.kinds, vocab.resolve)
	if err != nil {
		return nil, false
	}
	return expr, true
}

// icebergPushable is the semantic gate: Iceberg compares a long to a long, a
// double to a number, a string to a string — and nothing else is trusted to
// mean what the engine means. Decimals, dates and timestamps are not pushed:
// an Iceberg literal for them is built from text with its own parsing rules.
func icebergPushable(n predicate.FilterNode, kinds map[string]frame.Kind) bool {
	switch t := n.(type) {
	case *predicate.AndNode:
		return icebergPushable(t.Left, kinds) && icebergPushable(t.Right, kinds)
	case *predicate.OrNode:
		return icebergPushable(t.Left, kinds) && icebergPushable(t.Right, kinds)
	case *predicate.NotNode:
		return false
	case *predicate.NullNode:
		_, ok := kinds[strings.ToLower(t.Column)]
		return ok
	case *predicate.CompareNode:
		k, ok := kinds[strings.ToLower(t.Column)]
		return ok && icebergLiteralFits(k, t.LitKind)
	case *predicate.InNode:
		k, ok := kinds[strings.ToLower(t.Column)]
		if !ok || k == frame.KindBool {
			return false
		}
		for _, lk := range t.Kinds {
			if !icebergLiteralFits(k, lk) {
				return false
			}
		}
		return true
	case *predicate.BetweenNode:
		k, ok := kinds[strings.ToLower(t.Column)]
		return ok && icebergLiteralFits(k, t.LowKind) && icebergLiteralFits(k, t.HighKind)
	case *predicate.LikeNode:
		// Iceberg has a starts-with predicate, but the scan this engine links
		// does not implement it (the read fails with "not implemented:
		// starts_with"), so a prefix LIKE is evaluated by the engine.
		return false
	}
	return false
}

func icebergLiteralFits(col frame.Kind, lit predicate.LitKind) bool {
	switch col {
	case frame.KindInt:
		return lit == predicate.LitInt
	case frame.KindFloat:
		return lit.IsNumeric()
	case frame.KindBool:
		return lit == predicate.LitBool
	case frame.KindString:
		return lit == predicate.LitString
	}
	return false
}

// ---- JDBC -------------------------------------------------------------------

// caseSensitiveText: databases whose text equality and LIKE are bytewise by
// default. MySQL and SQL Server compare case-insensitively under their default
// collations, so `name = 'Smith'` would match 'SMITH' there and not here.
func caseSensitiveText(driver string) bool {
	switch driver {
	case "pgx", "clickhouse", "trino", "snowflake", "databricks":
		return true
	}
	return false
}

// binaryTextOrder: databases whose `<` and BETWEEN on text order bytes. A
// Postgres database orders by its locale's collation, where 'a' < 'B'.
func binaryTextOrder(driver string) bool {
	switch driver {
	case "clickhouse", "trino", "snowflake", "databricks":
		return true
	}
	return false
}

// splitJDBCFilters keeps the conjuncts a database would answer exactly as the
// engine does, returned as filter text for the query, and the rest for the
// engine. A mode "sql" read has its own WHERE and takes no filters at all.
func splitJDBCFilters(src contract.Source, cols []contract.Column, driver string, filters []string) (pushed []string, residual []*predicate.Expr, err error) {
	return splitJDBCFiltersTyped(src, cols, driver, filters, nil)
}

// splitJDBCFiltersTyped is splitJDBCFilters with what the database says about
// its temporal columns (see pgTemporalTypes). Without that a timestamp or date
// comparison is never pushed: the engine's reading of '2026-03-01' against a
// column depends on the column's real type, which the document does not carry.
func splitJDBCFiltersTyped(src contract.Source, cols []contract.Column, driver string, filters []string, temporal map[string]string) (pushed []string, residual []*predicate.Expr, err error) {
	if src.Mode == "sql" {
		return filters, nil, nil
	}
	kinds := declaredKinds(cols, false)
	for i, text := range filters {
		e, err := predicate.Compile(text)
		if err != nil {
			return nil, nil, fmt.Errorf("READ_FAILED: filter %d (%q): %v", i+1, text, err)
		}
		for _, part := range e.ConjunctExprs() {
			root, err := part.Root()
			if err != nil || !jdbcPushable(root, kinds, driver, temporal) {
				residual = append(residual, part)
				continue
			}
			rendered, err := predicate.RenderNode(root)
			if err != nil {
				residual = append(residual, part)
				continue
			}
			pushed = append(pushed, rendered)
		}
	}
	return pushed, residual, nil
}

func jdbcPushable(n predicate.FilterNode, kinds map[string]frame.Kind, driver string, temporal map[string]string) bool {
	known := func(col string) (frame.Kind, bool) {
		k, ok := kinds[strings.ToLower(col)]
		return k, ok
	}
	switch t := n.(type) {
	case *predicate.AndNode:
		return jdbcPushable(t.Left, kinds, driver, temporal) && jdbcPushable(t.Right, kinds, driver, temporal)
	case *predicate.OrNode:
		return jdbcPushable(t.Left, kinds, driver, temporal) && jdbcPushable(t.Right, kinds, driver, temporal)
	case *predicate.NotNode:
		return jdbcPushable(t.Child, kinds, driver, temporal)
	case *predicate.NullNode:
		_, ok := known(t.Column)
		return ok
	case *predicate.CompareNode:
		k, ok := known(t.Column)
		if !ok || !jdbcLiteralFits(k, t.LitKind, t.Lit, driver, temporalOf(temporal, t.Column)) {
			return false
		}
		if k == frame.KindString {
			if t.Op == "=" || t.Op == "!=" {
				return caseSensitiveText(driver)
			}
			return binaryTextOrder(driver)
		}
		return true
	case *predicate.InNode:
		k, ok := known(t.Column)
		if !ok || (k == frame.KindString && !caseSensitiveText(driver)) {
			return false
		}
		for i, lk := range t.Kinds {
			if !jdbcLiteralFits(k, lk, t.Values[i], driver, temporalOf(temporal, t.Column)) {
				return false
			}
		}
		return true
	case *predicate.BetweenNode:
		k, ok := known(t.Column)
		if !ok || !jdbcLiteralFits(k, t.LowKind, t.Low, driver, temporalOf(temporal, t.Column)) || !jdbcLiteralFits(k, t.HighKind, t.High, driver, temporalOf(temporal, t.Column)) {
			return false
		}
		return k != frame.KindString || binaryTextOrder(driver)
	case *predicate.LikeNode:
		k, ok := known(t.Column)
		// A backslash is an escape in some databases and a character in
		// others, and `_` and `%` are the same everywhere.
		return ok && k == frame.KindString && caseSensitiveText(driver) && !t.Escaped &&
			!strings.Contains(t.Pattern, `\`)
	}
	return false
}

// jdbcLiteralFits: the literal's type is one the column's type and the database
// agree how to compare. Text that a database reads as an escape is never sent.
//
// pgType is the database's own type for a timestamp or date column ("" when it
// was not looked up). Only Postgres takes a temporal comparison, and only where
// the engine's answer and Postgres's are the same: the declared and the real
// type agree, the literal is an ISO date or zone-less date-time (a zone in the
// text means different things against timestamp and timestamptz), and the
// session is pinned to UTC, as the engine says its own are (see openWithGrace).
func jdbcLiteralFits(col frame.Kind, lit predicate.LitKind, text, driver, pgType string) bool {
	switch col {
	case frame.KindTimestamp:
		return driver == "pgx" && lit == predicate.LitString &&
			(pgType == "timestamptz" || pgType == "timestamp") && isoZonelessTimestamp(text)
	case frame.KindDate:
		return driver == "pgx" && lit == predicate.LitString && pgType == "date" && isoDateOnly(text)
	case frame.KindInt:
		return lit == predicate.LitInt || lit == predicate.LitDecimal
	case frame.KindFloat:
		return lit.IsNumeric()
	case frame.KindDecimal:
		return lit == predicate.LitInt || lit == predicate.LitDecimal
	case frame.KindBool:
		return lit == predicate.LitBool && driver != "sqlserver" && driver != "oracle" && driver != "odbc"
	case frame.KindString:
		return lit == predicate.LitString && !strings.ContainsAny(text, "\\\x00")
	}
	return false
}

func temporalOf(m map[string]string, col string) string {
	return m[strings.ToLower(col)]
}

var zonelessTimestampLayouts = []string{
	"2006-01-02", "2006-01-02T15:04:05", "2006-01-02 15:04:05", "2006-01-02T15:04", "2006-01-02 15:04",
}

// isoZonelessTimestamp: text the engine reads as a UTC instant and Postgres
// reads the same way in a UTC session.
func isoZonelessTimestamp(s string) bool {
	for _, layout := range zonelessTimestampLayouts {
		if _, err := time.Parse(layout, s); err == nil {
			return true
		}
	}
	return false
}

func isoDateOnly(s string) bool {
	_, err := time.Parse("2006-01-02", s)
	return err == nil && len(s) == 10
}

// ---- the engine's share -----------------------------------------------------

// keepResidual puts the conjuncts a source did not take in front of its
// batches: every batch is filtered before anything downstream sees it, so
// to the rest of the run the source simply returned the right rows.
//
// Filter text names columns the way the document does — by declared name or
// alias, in whatever case — while the stream's fields carry the source's own
// spelling; the index maps all of them to the field.
func keepResidual(fields []frame.Field, batches frame.Stream, cols []contract.Column, residual []*predicate.Expr) (frame.Stream, error) {
	if len(residual) == 0 {
		return batches, nil
	}
	index, err := filterIndex(fields, cols, residual)
	if err != nil {
		return nil, err
	}
	return func(yield func(*frame.Frame, error) bool) {
		for batch, err := range batches {
			if err != nil {
				yield(nil, err)
				return
			}
			out, err := predicate.KeepRows(batch, residual, index)
			if err != nil {
				yield(nil, err)
				return
			}
			if !yield(out, nil) {
				return
			}
		}
	}, nil
}

// filterIndex maps every column name the expressions use, in whatever spelling
// the document gave it, to the stream's field.
func filterIndex(fields []frame.Field, cols []contract.Column, exprs []*predicate.Expr) (map[string]int, error) {
	index := map[string]int{}
	byLower := map[string]int{}
	for i, f := range fields {
		index[f.Name] = i
		byLower[strings.ToLower(f.Name)] = i
	}
	for _, c := range cols {
		if i, ok := byLower[strings.ToLower(c.Name)]; ok && c.Alias != "" {
			byLower[strings.ToLower(c.Alias)] = i
		}
	}
	for _, e := range exprs {
		for _, name := range e.Columns() {
			if _, ok := index[name]; ok {
				continue
			}
			i, ok := byLower[strings.ToLower(name)]
			if !ok {
				return nil, fmt.Errorf("COLUMN_NOT_FOUND: filter references unknown column %q", name)
			}
			index[name] = i
		}
	}
	return index, nil
}
