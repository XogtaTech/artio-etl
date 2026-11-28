package sources

import (
	"context"
	"database/sql"
	"fmt"
	"runtime"
	"strconv"
	"strings"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// A table read is one connection, one server backend and one core on each side,
// and measuring it showed that is the whole of the cost: decoding 2M rows of a
// 100-column table took 15.4s through database/sql and 15.4s through pgx's
// native API, while the server produced the same bytes in 5.7s. The client was
// never the constraint — the single connection was.
//
// Splitting the read needs a way to cut a table into disjoint pieces. The usual
// one, a numeric key with min/max bounds, needs an indexed column, a prior pass
// to find the bounds, and a special case for rows whose key is null. Postgres
// gives every row a ctid instead — its physical (page, slot) address — so a
// table divides into page ranges that are disjoint by construction, cover every
// row including null-keyed ones, and let each reader scan only its own pages.
const (
	// Below this the connections cost more than the split saves.
	minPagesToSplit = 1024 // 8MiB at the default 8KiB page
	// The read saturated at 4 connections in benchmarking on a 12-core
	// machine and 8 gave nothing more there. On 48 threads against a local
	// server it does not: 50M rows over 8, 16 and 24 readers took 3.4, 2.3 and
	// 2.2 s (before the native read; 2.9, 1.9 and 1.6 s after), because one
	// server backend produces about 2.5M rows a second. The cap is therefore
	// the machine's thread count, between 8 and 64.
	minReaderCap = 8
	maxReaderCap = 64
)

// readerCap is the most connections one table is read over.
func readerCap() int {
	return min(max(runtime.GOMAXPROCS(0), minReaderCap), maxReaderCap)
}

// declaredReaders is the reader count for a source: the caller's when it gave
// one, else the document's numPartitions, which is what Spark's JDBC reader
// takes as its parallelism, so the two engines read a declared table over the
// same number of connections. Neither sets it: one connection.
func declaredReaders(src contract.Source, callers int) int {
	if callers > 0 {
		return callers
	}
	if v, ok := src.Options["numPartitions"]; ok {
		switch n := v.(type) {
		case string:
			if i, err := strconv.Atoi(strings.TrimSpace(n)); err == nil && i > 1 {
				return i
			}
		case float64:
			if n > 1 {
				return int(n)
			}
		}
	}
	return 0
}

// planPartitions returns one WHERE clause per reader, or nil when the source
// should be read on a single connection.
//
// A nil result is the normal answer for most sources, not a failure: only a
// Postgres table large enough to be worth splitting qualifies. "sql" mode never
// does, because that query is the caller's and appending to it would change
// what it means.
func planPartitions(
	ctx context.Context, db *sql.DB, driver string, src contract.Source, readers int,
) []string {
	if readers <= 1 || driver != "pgx" || src.Mode == "sql" || src.Table == "" {
		return nil
	}
	if limit := readerCap(); readers > limit {
		readers = limit
	}

	// relpages is maintained by VACUUM and ANALYZE, so it is an estimate. That
	// only affects how evenly the work divides: the last range is left open
	// above, so pages added since the last analyze are still read.
	var pages int64
	err := db.QueryRowContext(ctx,
		`SELECT relpages FROM pg_class WHERE oid = to_regclass($1)`, src.Table).Scan(&pages)
	if err != nil || pages < minPagesToSplit {
		return nil
	}

	return pageRanges(pages, readers)
}

// pageRanges cuts a table of the given page count into one predicate per
// reader. The ranges are contiguous and half-open, the first is unbounded
// below and the last unbounded above, so together they select every row of the
// table whatever the page count turns out to be.
func pageRanges(pages int64, readers int) []string {
	parts := make([]string, 0, readers)
	for p := 0; p < readers; p++ {
		lo := int64(p) * pages / int64(readers)
		hi := int64(p+1) * pages / int64(readers)
		if lo == hi {
			// More readers than pages to give them; the ones that would get
			// nothing are dropped rather than made to run empty queries.
			continue
		}
		switch {
		case len(parts) == 0:
			parts = append(parts, fmt.Sprintf("ctid < '(%d,0)'::tid", hi))
		case p == readers-1:
			parts = append(parts, fmt.Sprintf("ctid >= '(%d,0)'::tid", lo))
		default:
			parts = append(parts, fmt.Sprintf(
				"ctid >= '(%d,0)'::tid AND ctid < '(%d,0)'::tid", lo, hi))
		}
	}
	if len(parts) < 2 {
		return nil
	}
	return parts
}

// pgTemporalTypes asks Postgres for the real type of the table's timestamp,
// timestamptz and date columns, keyed by lower-cased name. It returns nil when
// there is nothing to ask (no filters, not Postgres, a mode "sql" query) or the
// answer is unavailable, and a filter on a temporal column then stays in the
// engine.
func pgTemporalTypes(
	ctx context.Context, db *sql.DB, driver string, src contract.Source, cols []contract.Column, filters []string,
) map[string]string {
	if driver != "pgx" || src.Mode == "sql" || src.Table == "" || len(filters) == 0 {
		return nil
	}
	temporal := false
	for _, c := range cols {
		switch declaredKindName(c.Type) {
		case "timestamp", "date":
			temporal = true
		}
	}
	if !temporal {
		return nil
	}
	rows, err := db.QueryContext(ctx,
		`SELECT lower(a.attname), t.typname FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
		  WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped
		    AND t.typname IN ('timestamp', 'timestamptz', 'date')`, src.Table)
	if err != nil {
		return nil
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var name, typ string
		if rows.Scan(&name, &typ) != nil {
			return nil
		}
		out[name] = typ
	}
	return out
}

func declaredKindName(t string) string {
	switch k := frame.FieldFromContract("", t).Kind; k {
	case frame.KindTimestamp:
		return "timestamp"
	case frame.KindDate:
		return "date"
	}
	return ""
}
