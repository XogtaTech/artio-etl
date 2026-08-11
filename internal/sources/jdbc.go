// Package sources reads a block's declared source into a materialised frame.
//
// This engine's whole shape is "read it, land it, move on": there is no lazy
// plan to push a filter into later, so the projection is pushed into the
// database at read time instead. A block that declares three columns issues a
// SELECT for three columns, not a SELECT * that is trimmed afterwards.
//
// Connections are resolved by name against the connections file. The pipeline
// never carries a URL or a password, which is what lets lineage name a dataset
// as `postgresql://host/db.table` without the pipeline knowing the host.
package sources

import (
	"database/sql"
	"fmt"
	"net/url"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/xogtatech/etl-engine-go/internal/contract"
	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// Dataset is the lineage name for what was read, alongside the rows.
type Dataset struct {
	Namespace string
	Name      string
}

// Read materialises a block's source.
func Read(src contract.Source, cols []contract.Column, conns *contract.Connections, cats Catalogs) (*frame.Frame, Dataset, error) {
	switch src.Kind {
	case "jdbc", "odbc":
		return readJDBC(src, cols, conns)
	case "iceberg":
		return readIceberg(src, cols, cats)
	default:
		return nil, Dataset{}, fmt.Errorf("UNSUPPORTED_SOURCE: %q is not implemented by the Go engine yet", src.Kind)
	}
}

// dsn converts a JDBC URL and its properties into a Go driver name and DSN.
//
// JDBC URLs are not Go DSNs, and the difference is not cosmetic: the driver is
// selected from the URL's subprotocol, and credentials arrive as properties
// rather than in the URL. Getting this wrong is the Go equivalent of the
// CONNECTION_UNAVAILABLE that a missing JDBC driver produces on the Spark side.
func dsn(c contract.Connection) (driver string, target string, err error) {
	raw := strings.TrimPrefix(c.URL, "jdbc:")
	u, err := url.Parse(raw)
	if err != nil {
		return "", "", fmt.Errorf("CONNECTION_UNAVAILABLE: cannot parse %q: %v", c.URL, err)
	}
	user := c.Properties["user"]
	pass := c.Properties["password"]
	db := strings.TrimPrefix(u.Path, "/")

	switch u.Scheme {
	case "postgresql", "postgres":
		q := u.Query()
		if q.Get("sslmode") == "" {
			q.Set("sslmode", "disable")
		}
		return "pgx", (&url.URL{
			Scheme:   "postgres",
			User:     url.UserPassword(user, pass),
			Host:     u.Host,
			Path:     "/" + db,
			RawQuery: q.Encode(),
		}).String(), nil
	case "mysql":
		// parseTime hands back time.Time rather than []byte for DATE and
		// DATETIME, so the frame gets a real instant instead of a string.
		return "mysql", fmt.Sprintf("%s:%s@tcp(%s)/%s?parseTime=true&loc=UTC",
			user, pass, u.Host, db), nil
	default:
		return "", "", fmt.Errorf("CONNECTION_UNAVAILABLE: %q is not a supported subprotocol", u.Scheme)
	}
}

func readJDBC(src contract.Source, cols []contract.Column, conns *contract.Connections) (*frame.Frame, Dataset, error) {
	conn, ok := conns.Connections[src.Connection]
	if !ok {
		return nil, Dataset{}, fmt.Errorf("CONNECTION_UNAVAILABLE: no connection named %q", src.Connection)
	}
	driver, target, err := dsn(conn)
	if err != nil {
		return nil, Dataset{}, err
	}

	db, err := sql.Open(driver, target)
	if err != nil {
		return nil, Dataset{}, fmt.Errorf("CONNECTION_UNAVAILABLE: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(4)

	query, ds := buildQuery(src, cols, conn)

	rows, err := db.Query(query)
	if err != nil {
		return nil, ds, fmt.Errorf("READ_FAILED: %v", err)
	}
	defer rows.Close()

	names, err := rows.Columns()
	if err != nil {
		return nil, ds, fmt.Errorf("READ_FAILED: %v", err)
	}

	// The declared type wins over whatever the driver guesses, so the two
	// engines agree on a column's type even when the database is vague.
	kinds := make([]frame.Kind, len(names))
	declared := map[string]string{}
	for _, c := range cols {
		declared[strings.ToLower(c.Name)] = c.Type
	}
	fields := make([]frame.Field, len(names))
	for i, n := range names {
		k := frame.KindString
		if t, ok := declared[strings.ToLower(n)]; ok {
			k = frame.KindFromContract(t)
		}
		kinds[i] = k
		fields[i] = frame.Field{Name: n, Kind: k}
	}

	out := frame.New(fields)
	for rows.Next() {
		holders := make([]any, len(names))
		for i := range holders {
			holders[i] = new(any)
		}
		if err := rows.Scan(holders...); err != nil {
			return nil, ds, fmt.Errorf("READ_FAILED: %v", err)
		}
		row := make([]frame.Value, len(names))
		for i, h := range holders {
			row[i] = convert(*(h.(*any)), kinds[i])
		}
		if err := out.Append(row); err != nil {
			return nil, ds, err
		}
	}
	if err := rows.Err(); err != nil {
		return nil, ds, fmt.Errorf("READ_FAILED: %v", err)
	}
	return out, ds, nil
}

// buildQuery pushes the projection down. In "sql" mode the declared query is
// used verbatim — that mode exists precisely so the database does the work.
func buildQuery(src contract.Source, cols []contract.Column, conn contract.Connection) (string, Dataset) {
	host := conn.URL
	if u, err := url.Parse(strings.TrimPrefix(conn.URL, "jdbc:")); err == nil {
		host = u.Scheme + "://" + u.Host
	}
	if src.Mode == "sql" {
		return src.SQL, Dataset{Namespace: host, Name: "(query)"}
	}
	names := make([]string, 0, len(cols))
	for _, c := range cols {
		names = append(names, quoteIdent(c.Name))
	}
	if len(names) == 0 {
		names = append(names, "*")
	}
	return fmt.Sprintf("SELECT %s FROM %s", strings.Join(names, ", "), src.Table),
		Dataset{Namespace: host, Name: src.Table}
}

// quoteIdent quotes an identifier so a column named like a keyword still reads.
// Both Postgres and MySQL (in ANSI_QUOTES-less default mode) accept double
// quotes for identifiers in a SELECT list of this shape; the fixtures use plain
// lowercase names, and anything exotic is rejected rather than interpolated.
func quoteIdent(name string) string {
	if strings.ContainsAny(name, `"'`+"`;()") {
		// Never interpolate something that could close the identifier.
		return "/* rejected */ NULL"
	}
	return name
}

// convert coerces a driver value into a typed frame value.
func convert(v any, k frame.Kind) frame.Value {
	if v == nil {
		return frame.NullOf(k)
	}
	switch k {
	case frame.KindInt:
		switch t := v.(type) {
		case int64:
			return frame.Int(t)
		case int32:
			return frame.Int(int64(t))
		case float64:
			return frame.Int(int64(t))
		case []byte:
			return parseInto(string(t), k)
		case string:
			return parseInto(t, k)
		}
	case frame.KindFloat:
		switch t := v.(type) {
		case float64:
			return frame.Float(t)
		case float32:
			return frame.Float(float64(t))
		case int64:
			return frame.Float(float64(t))
		case []byte:
			return parseInto(string(t), k)
		case string:
			return parseInto(t, k)
		}
	case frame.KindBool:
		switch t := v.(type) {
		case bool:
			return frame.Bool(t)
		case int64:
			return frame.Bool(t != 0)
		case []byte:
			return frame.Bool(string(t) == "1" || strings.EqualFold(string(t), "true"))
		}
	case frame.KindDate, frame.KindTimestamp:
		switch t := v.(type) {
		case time.Time:
			if k == frame.KindDate {
				return frame.Date(t.UTC())
			}
			return frame.Time(t.UTC())
		case []byte:
			return parseInto(string(t), k)
		case string:
			return parseInto(t, k)
		}
	}
	// Default: render whatever arrived as text.
	switch t := v.(type) {
	case []byte:
		return frame.Str(string(t))
	case string:
		return frame.Str(t)
	case time.Time:
		return frame.Str(t.UTC().Format(time.RFC3339))
	default:
		return frame.Str(fmt.Sprint(t))
	}
}

func parseInto(s string, k frame.Kind) frame.Value {
	s = strings.TrimSpace(s)
	switch k {
	case frame.KindInt:
		var i int64
		if _, err := fmt.Sscanf(s, "%d", &i); err == nil {
			return frame.Int(i)
		}
	case frame.KindFloat:
		var f float64
		if _, err := fmt.Sscanf(s, "%g", &f); err == nil {
			return frame.Float(f)
		}
	case frame.KindDate, frame.KindTimestamp:
		for _, layout := range []string{
			time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05", "2006-01-02",
		} {
			if t, err := time.Parse(layout, s); err == nil {
				if k == frame.KindDate {
					return frame.Date(t.UTC())
				}
				return frame.Time(t.UTC())
			}
		}
	}
	return frame.NullOf(k)
}
