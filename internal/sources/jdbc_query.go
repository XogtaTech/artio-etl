package sources

import (
	"fmt"
	"strings"
	"unicode"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/predicate"
)

// whereOrAnd is the keyword that adds a condition to a query: WHERE when it
// has none, AND when the pushed filters already opened the clause.
// describeQuery is the statement that learns a read's columns without reading
// a row: the query itself for a single connection, the query closed with a
// false condition for a partitioned read, whose real statements belong to the
// readers. The condition is joined with a space on both sides.
func describeQuery(query string, hasWhere, partitioned bool) string {
	if !partitioned {
		return query
	}
	return partQuery(query, whereOrAnd(hasWhere), "false")
}

// partQuery appends one reader's condition to the query.
func partQuery(query, joiner, where string) string {
	return query + " " + joiner + " " + where
}

func whereOrAnd(hasWhere bool) string {
	if hasWhere {
		return "AND"
	}
	return "WHERE"
}

// buildQueryWithFilters composes the read query with any declared block
// filters as its WHERE clause — the pushdown that makes a filtered read cost
// only what survives.
func buildQueryWithFilters(
	src contract.Source, cols []contract.Column, conn contract.Connection,
	filters []string, driver string, limit int,
) (string, Dataset, error) {
	ds := datasetOf(src, conn)
	if src.Mode == "sql" {
		if len(filters) > 0 {
			return "", ds, fmt.Errorf(
				"UNSUPPORTED_SOURCE: mode \"sql\" carries its own WHERE clause; " +
					"declare block filters on table reads instead")
		}
		// A document's own query is returned untouched: appending a clause to
		// arbitrary SQL is wrong for a UNION, for a query that already limits,
		// and for anything with a trailing comment. The stream cap covers it.
		return src.SQL, ds, nil
	}
	names := make([]string, 0, len(cols))
	for _, c := range cols {
		quoted, err := quoteIdent(c.Name)
		if err != nil {
			return "", ds, err
		}
		names = append(names, quoted)
	}
	if len(names) == 0 {
		names = append(names, "*")
	}
	table, err := safeTable(driver, src.Table)
	if err != nil {
		return "", ds, err
	}
	top, tail := limitSyntax(driver, limit)
	query := fmt.Sprintf("SELECT %s%s FROM %s", top, strings.Join(names, ", "), table)
	if len(filters) == 0 {
		return query + tail, ds, nil
	}
	clauses := make([]string, 0, len(filters))
	for _, text := range filters {
		e, err := predicate.Compile(text)
		if err != nil {
			return "", ds, err
		}
		sql, err := e.SQL()
		if err != nil {
			return "", ds, err
		}
		clauses = append(clauses, sql)
	}
	return query + " WHERE " + strings.Join(clauses, " AND ") + tail, ds, nil
}

// limitSyntax renders a row cap for one dialect, as a SELECT prefix or a
// trailing clause.
//
// Six of the seven dialects this engine speaks take a trailing LIMIT. SQL
// Server has none and wants TOP (n) after the SELECT instead; its OFFSET/FETCH
// form is not used because it wants an ORDER BY, which a block read has no
// reason to carry.
func limitSyntax(driver string, limit int) (top, tail string) {
	if limit <= 0 {
		return "", ""
	}
	switch driver {
	case "sqlserver":
		return fmt.Sprintf("TOP (%d) ", limit), ""
	case "oracle":
		// 12c's row-limiting clause; ROWNUM would need a wrapping query.
		return "", fmt.Sprintf(" FETCH FIRST %d ROWS ONLY", limit)
	case "odbc":
		// DB2 says FETCH FIRST, Teradata says TOP, and the driver name is
		// "odbc" for both; the cap is enforced over the stream instead.
		return "", ""
	}
	return "", fmt.Sprintf(" LIMIT %d", limit)
}

// limitStream stops a stream once it has yielded limit rows, truncating the
// batch that crosses the line.
func limitStream(s frame.Stream, limit int) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		seen := 0
		for f, err := range s {
			if err != nil {
				yield(nil, err)
				return
			}
			if seen >= limit {
				return
			}
			if f != nil && seen+f.NumRows() > limit {
				f = headRows(f, limit-seen)
			}
			if f != nil {
				seen += f.NumRows()
			}
			if !yield(f, nil) {
				return
			}
		}
	}
}

// headRows copies the first n rows of a frame into a new one.
func headRows(f *frame.Frame, n int) *frame.Frame {
	out := f.CloneEmpty(n)
	for r := 0; r < n; r++ {
		out.AppendCells(0, f, r, nil)
	}
	return out
}

// The identifier grammar for what a document names in a table read: the
// table, and each column. A plain identifier is a letter or underscore, then
// letters, digits, underscores and dollar signs; it goes into the statement
// bare, so the database folds its case the way it always has (Postgres to
// lower, Oracle and DB2 to upper) and an existing document reads the same
// table. Anything else in a table name must be quoted the way the dialect
// quotes, and is re-quoted on output in the dialect's own style with an
// embedded closing quote doubled. Everything outside the grammar — a comma,
// a comment, an operator, a fourth part, a control character — is refused:
// it is SQL, not a name, and interpolating it would join in a second table or
// comment away the WHERE and LIMIT that bound the read.

// identQuotes is how a dialect quotes an identifier: the (open, close) pairs
// it accepts, the first being the one written on output.
func identQuotes(driver string) [][2]rune {
	switch driver {
	case "mysql", "databricks":
		return [][2]rune{{'`', '`'}}
	case "clickhouse":
		return [][2]rune{{'`', '`'}, {'"', '"'}}
	case "sqlserver":
		return [][2]rune{{'[', ']'}, {'"', '"'}}
	}
	// Postgres, Oracle, Trino, Snowflake, DB2 and Teradata: ANSI double quotes.
	return [][2]rune{{'"', '"'}}
}

func plainIdentRune(r rune, first bool) bool {
	if r == '_' || unicode.IsLetter(r) {
		return true
	}
	return !first && (r == '$' || unicode.IsDigit(r))
}

// isPlainIdent reports whether s is a plain (unquoted) identifier.
func isPlainIdent(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		if !plainIdentRune(r, i == 0) {
			return false
		}
	}
	return true
}

// parseIdentParts splits a qualified name into its parts under the grammar
// above, each returned as it will be written into the statement. ok is false
// for anything outside it.
func parseIdentParts(driver, name string, maxParts int) (parts []string, ok bool) {
	quotes := identQuotes(driver)
	outOpen, outClose := string(quotes[0][0]), string(quotes[0][1])
	rs := []rune(name)
	i := 0
	for {
		if len(parts) == maxParts || i >= len(rs) {
			return nil, false
		}
		var pair *[2]rune
		for k := range quotes {
			if rs[i] == quotes[k][0] {
				pair = &quotes[k]
			}
		}
		if pair != nil {
			var b strings.Builder
			i++
			closed := false
			for i < len(rs) {
				r := rs[i]
				if r == pair[1] {
					if i+1 < len(rs) && rs[i+1] == pair[1] {
						b.WriteRune(r)
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				if unicode.IsControl(r) {
					return nil, false
				}
				b.WriteRune(r)
				i++
			}
			body := b.String()
			if !closed || strings.TrimSpace(body) == "" {
				return nil, false
			}
			parts = append(parts, outOpen+strings.ReplaceAll(body, outClose, outClose+outClose)+outClose)
		} else {
			start := i
			for i < len(rs) && plainIdentRune(rs[i], i == start) {
				i++
			}
			if i == start {
				return nil, false
			}
			parts = append(parts, string(rs[start:i]))
		}
		if i == len(rs) {
			return parts, true
		}
		if rs[i] != '.' {
			return nil, false
		}
		i++
	}
}

// quoteIdent checks a column a document names before it reaches the SELECT
// list. A column is one plain identifier; a name this engine will not
// interpolate is an error, never a quiet substitute. This used to return
// "/* rejected */ NULL", which is valid SQL: the read succeeded, the column
// came back null for every row, and a document with a mistyped name produced
// a run that looked like it had worked.
func quoteIdent(name string) (string, error) {
	if strings.TrimSpace(name) == "" {
		return "", fmt.Errorf("UNSUPPORTED_SOURCE: a column with no name cannot be selected")
	}
	if !isPlainIdent(name) {
		return "", fmt.Errorf(
			"UNSUPPORTED_SOURCE: %q is not a column name this engine will select; "+
				"a column is a letter or underscore followed by letters, digits, "+
				"underscores or dollar signs", name)
	}
	return name, nil
}

// safeTable checks the table a document names before it reaches a FROM
// clause: table, schema.table or catalog.schema.table, each part a plain
// identifier or one quoted the dialect's way (re-quoted on output).
func safeTable(driver, name string) (string, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return "", fmt.Errorf("UNSUPPORTED_SOURCE: the source names no table")
	}
	parts, ok := parseIdentParts(driver, trimmed, 3)
	if !ok {
		q := identQuotes(driver)[0]
		return "", fmt.Errorf(
			"UNSUPPORTED_SOURCE: %q is not a table name; name it as table, "+
				"schema.table or catalog.schema.table, each part a plain identifier "+
				"(a letter or underscore, then letters, digits, underscores or dollar "+
				"signs) or quoted as %c...%c — commas, comments, operators and spaces "+
				"outside quotes are not part of one", name, q[0], q[1])
	}
	return strings.Join(parts, "."), nil
}
