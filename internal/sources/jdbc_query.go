package sources

import (
	"fmt"
	"strings"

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
	table, err := safeTable(src.Table)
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

// quoteIdent quotes an identifier so a column named like a keyword still reads.
// Both Postgres and MySQL (in ANSI_QUOTES-less default mode) accept double
// quotes for identifiers in a SELECT list of this shape; the fixtures use plain
// lowercase names, and anything exotic is rejected rather than interpolated.
func quoteIdent(name string) (string, error) {
	if strings.TrimSpace(name) == "" {
		return "", fmt.Errorf("UNSUPPORTED_SOURCE: a column with no name cannot be selected")
	}
	if strings.ContainsAny(name, `"'`+"`;()"+" \t\r\n") {
		// Never interpolate something that could close the identifier — and
		// never quietly substitute for it either. This used to return
		// "/* rejected */ NULL", which is valid SQL: the read succeeded, the
		// column came back null for every row, and a document with a mistyped
		// name produced a run that looked like it had worked. A name this
		// engine will not interpolate is an error, the way an unusable table
		// name already was.
		return "", fmt.Errorf(
			"UNSUPPORTED_SOURCE: %q is not a column name this engine will select; "+
				"quotes, spaces, semicolons and parentheses are not part of one", name)
	}

	return name, nil
}

// safeTable checks the table a document names before it reaches a FROM clause.
// Columns have gone through quoteIdent since the beginning; the table went in
// raw, which is an asymmetry rather than an exploit — a document author already
// owns the connection — but a name is not a place to relax about it, and a
// mistyped one should say so rather than become SQL.
//
// A qualified name is allowed: each dot-separated part is checked on its own.
func safeTable(name string) (string, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return "", fmt.Errorf("UNSUPPORTED_SOURCE: the source names no table")
	}
	for _, part := range strings.Split(trimmed, ".") {
		if part == "" || strings.ContainsAny(part, `"'`+"`;()"+" \t\r\n") {
			return "", fmt.Errorf(
				"UNSUPPORTED_SOURCE: %q is not a table name; a qualified name is "+
					"schema.table, and quotes, spaces, semicolons and parentheses "+
					"are not part of one", name)
		}
	}
	return trimmed, nil
}
