package mysql

import (
	"strings"
)

// DDL arrives in the log as a QUERY event holding the statement's text. The
// connector reads it for one purpose: to know what happened to the watched
// table. It is not a SQL parser. It recognises the statements that change a
// table's columns, rename it, drop it or truncate it, and treats every other
// clause of an ALTER (indexes, options, partitions) as one that leaves the
// columns alone.

type ddlKind int

const (
	ddlNone ddlKind = iota
	ddlAlter
	ddlDropTable
	ddlRenameTable
	ddlTruncate
)

type clauseKind int

const (
	clauseOther clauseKind = iota
	clauseAdd
	clauseDrop
	clauseModify
	clauseChange
	clauseRenameColumn
	// clausePrimaryKey is ADD PRIMARY KEY or DROP PRIMARY KEY: the key changes.
	clausePrimaryKey
	// clauseConvert is CONVERT TO CHARACTER SET: every text column changes.
	clauseConvert
)

type alterClause struct {
	Kind clauseKind
	// Old is the column a DROP, MODIFY, CHANGE or RENAME COLUMN names.
	Old string
	// Col is the column an ADD, MODIFY or CHANGE defines.
	Col colDesc
	// First and After place an ADD, MODIFY or CHANGE.
	First bool
	After string
	// Unparsed says the column definition used a type the parser does not know.
	Unparsed string
}

type ddlAction struct {
	Kind ddlKind
	// DB and Table are the statement's table, the default database filled in.
	DB, Table string
	// To is the new name of a rename.
	ToDB, ToTable string
	Clauses       []alterClause
}

type token struct {
	s      string
	quoted bool // a `name` or 'string': never a keyword
}

func (t token) is(kw string) bool { return !t.quoted && strings.EqualFold(t.s, kw) }

// lexSQL splits a statement into tokens, dropping comments. Version comments
// (/*!50100 ... */) are kept as code, as MySQL runs them.
func lexSQL(q string) []token {
	var out []token
	i := 0
	for i < len(q) {
		c := q[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '#' || (c == '-' && strings.HasPrefix(q[i:], "-- ")):
			for i < len(q) && q[i] != '\n' {
				i++
			}
		case strings.HasPrefix(q[i:], "/*"):
			end := strings.Index(q[i+2:], "*/")
			if end < 0 {
				return out
			}
			body := q[i+2 : i+2+end]
			if strings.HasPrefix(body, "!") {
				j := 1
				for j < len(body) && body[j] >= '0' && body[j] <= '9' {
					j++
				}
				out = append(out, lexSQL(body[j:])...)
			}
			i += 2 + end + 2
		case c == '`':
			j := i + 1
			var sb strings.Builder
			for j < len(q) {
				if q[j] == '`' {
					if j+1 < len(q) && q[j+1] == '`' {
						sb.WriteByte('`')
						j += 2
						continue
					}
					break
				}
				sb.WriteByte(q[j])
				j++
			}
			out = append(out, token{s: sb.String(), quoted: true})
			i = j + 1
		case c == '\'' || c == '"':
			j := i + 1
			for j < len(q) {
				if q[j] == '\\' {
					j += 2
					continue
				}
				if q[j] == c {
					if j+1 < len(q) && q[j+1] == c {
						j += 2
						continue
					}
					break
				}
				j++
			}
			if j > len(q) {
				j = len(q)
			}
			end := j + 1
			if end > len(q) {
				end = len(q)
			}
			out = append(out, token{s: q[i:end], quoted: true})
			i = end
		case strings.ContainsRune("(),;=.", rune(c)):
			out = append(out, token{s: string(c)})
			i++
		default:
			j := i
			for j < len(q) && !strings.ContainsRune(" \t\n\r(),;=.`'\"#", rune(q[j])) {
				j++
			}
			if j == i {
				j = i + 1
			}
			out = append(out, token{s: q[i:j]})
			i = j
		}
	}
	return out
}

// qualified reads [db.]name at toks[0:], returning the parts and the tokens used.
func qualified(toks []token, defaultDB string) (db, name string, n int) {
	if len(toks) == 0 {
		return "", "", 0
	}
	if len(toks) >= 3 && toks[1].s == "." && !toks[1].quoted {
		return toks[0].s, toks[2].s, 3
	}
	return defaultDB, toks[0].s, 1
}

// parseDDL reads one statement. defaultDB is the database the statement ran in.
// It returns the actions that concern a table; a statement it does not know is
// none.
func parseDDL(query, defaultDB string) []ddlAction {
	toks := lexSQL(query)
	// A trailing semicolon, and anything after the first statement.
	for i, t := range toks {
		if t.s == ";" && !t.quoted {
			toks = toks[:i]
			break
		}
	}
	if len(toks) == 0 {
		return nil
	}
	switch {
	case toks[0].is("alter"):
		return parseAlter(toks[1:], defaultDB)
	case toks[0].is("drop"):
		rest := toks[1:]
		if len(rest) > 0 && rest[0].is("temporary") {
			return nil // a temporary table is never replicated by its name
		}
		if len(rest) > 1 && (rest[0].is("database") || rest[0].is("schema")) {
			rest = rest[1:]
			if len(rest) >= 3 && rest[0].is("if") && rest[1].is("exists") {
				rest = rest[2:]
			}
			return []ddlAction{{Kind: ddlDropTable, DB: rest[0].s}}
		}
		if len(rest) == 0 || !rest[0].is("table") {
			return nil
		}
		rest = rest[1:]
		if len(rest) >= 3 && rest[0].is("if") && rest[1].is("exists") {
			rest = rest[2:]
		}
		var out []ddlAction
		for len(rest) > 0 {
			db, name, n := qualified(rest, defaultDB)
			if n == 0 {
				break
			}
			out = append(out, ddlAction{Kind: ddlDropTable, DB: db, Table: name})
			rest = rest[n:]
			if len(rest) > 0 && rest[0].s == "," {
				rest = rest[1:]
			} else {
				break
			}
		}
		return out
	case toks[0].is("truncate"):
		rest := toks[1:]
		if len(rest) > 0 && rest[0].is("table") {
			rest = rest[1:]
		}
		db, name, n := qualified(rest, defaultDB)
		if n == 0 {
			return nil
		}
		return []ddlAction{{Kind: ddlTruncate, DB: db, Table: name}}
	case toks[0].is("rename"):
		rest := toks[1:]
		if len(rest) == 0 || !rest[0].is("table") {
			return nil
		}
		rest = rest[1:]
		var out []ddlAction
		for len(rest) > 0 {
			db, name, n := qualified(rest, defaultDB)
			rest = rest[n:]
			if n == 0 || len(rest) == 0 || !rest[0].is("to") {
				break
			}
			tdb, tname, m := qualified(rest[1:], defaultDB)
			rest = rest[1+m:]
			out = append(out, ddlAction{Kind: ddlRenameTable, DB: db, Table: name, ToDB: tdb, ToTable: tname})
			if len(rest) > 0 && rest[0].s == "," {
				rest = rest[1:]
			} else {
				break
			}
		}
		return out
	}
	return nil
}

func parseAlter(toks []token, defaultDB string) []ddlAction {
	for len(toks) > 0 && (toks[0].is("online") || toks[0].is("offline") || toks[0].is("ignore")) {
		toks = toks[1:]
	}
	if len(toks) == 0 || !toks[0].is("table") {
		return nil
	}
	db, name, n := qualified(toks[1:], defaultDB)
	if n == 0 {
		return nil
	}
	act := ddlAction{Kind: ddlAlter, DB: db, Table: name}
	out := []ddlAction{}
	for _, cl := range splitClauses(toks[1+n:]) {
		if len(cl) == 0 {
			continue
		}
		// RENAME [TO|AS] new_name is a rename of the table, not a clause on its columns.
		if cl[0].is("rename") && len(cl) > 1 {
			x := cl[1:]
			switch {
			case x[0].is("column"):
				if len(x) >= 4 && x[2].is("to") {
					act.Clauses = append(act.Clauses, alterClause{Kind: clauseRenameColumn, Old: x[1].s, Col: colDesc{Name: x[3].s}})
				}
				continue
			case x[0].is("index") || x[0].is("key"):
				continue
			case x[0].is("to") || x[0].is("as"):
				x = x[1:]
			}
			tdb, tname, m := qualified(x, defaultDB)
			if m > 0 {
				out = append(out, ddlAction{Kind: ddlRenameTable, DB: db, Table: name, ToDB: tdb, ToTable: tname})
			}
			continue
		}
		act.Clauses = append(act.Clauses, parseClause(cl)...)
	}
	return append([]ddlAction{act}, out...)
}

// splitClauses cuts the text after the table name at top-level commas.
func splitClauses(toks []token) [][]token {
	var out [][]token
	depth, start := 0, 0
	for i, t := range toks {
		if t.quoted {
			continue
		}
		switch t.s {
		case "(":
			depth++
		case ")":
			depth--
		case ",":
			if depth == 0 {
				out = append(out, toks[start:i])
				start = i + 1
			}
		}
	}
	return append(out, toks[start:])
}

func parseClause(cl []token) []alterClause {
	switch {
	case cl[0].is("add"):
		x := cl[1:]
		if len(x) == 0 {
			return nil
		}
		switch {
		case x[0].is("primary"):
			return []alterClause{{Kind: clausePrimaryKey}}
		case x[0].is("index") || x[0].is("key") || x[0].is("unique") || x[0].is("fulltext") || x[0].is("spatial") ||
			x[0].is("foreign") || x[0].is("constraint") || x[0].is("check") || x[0].is("partition") || x[0].is("vector"):
			if x[0].is("constraint") && len(x) > 1 {
				// ADD CONSTRAINT [name] PRIMARY KEY (...)
				for _, t := range x {
					if t.is("primary") {
						return []alterClause{{Kind: clausePrimaryKey}}
					}
				}
			}
			return nil
		}
		if x[0].is("column") {
			x = x[1:]
		}
		// ADD COLUMN (a int, b int)
		if len(x) > 0 && x[0].s == "(" && !x[0].quoted {
			inner := x[1:]
			if n := len(inner); n > 0 && inner[n-1].s == ")" && !inner[n-1].quoted {
				inner = inner[:n-1]
			}
			var out []alterClause
			for _, def := range splitClauses(inner) {
				if c, ok := columnDef(def); ok {
					c.Kind = clauseAdd
					out = append(out, c)
				}
			}
			return out
		}
		if c, ok := columnDef(x); ok {
			c.Kind = clauseAdd
			return []alterClause{c}
		}
	case cl[0].is("drop"):
		x := cl[1:]
		if len(x) == 0 {
			return nil
		}
		switch {
		case x[0].is("primary"):
			return []alterClause{{Kind: clausePrimaryKey}}
		case x[0].is("index") || x[0].is("key") || x[0].is("foreign") || x[0].is("constraint") || x[0].is("check") || x[0].is("partition"):
			return nil
		case x[0].is("column"):
			x = x[1:]
		}
		if len(x) > 0 {
			return []alterClause{{Kind: clauseDrop, Old: x[0].s}}
		}
	case cl[0].is("modify"):
		x := cl[1:]
		if len(x) > 0 && x[0].is("column") {
			x = x[1:]
		}
		if c, ok := columnDef(x); ok {
			c.Kind, c.Old = clauseModify, c.Col.Name
			return []alterClause{c}
		}
	case cl[0].is("change"):
		x := cl[1:]
		if len(x) > 0 && x[0].is("column") {
			x = x[1:]
		}
		if len(x) >= 2 {
			if c, ok := columnDef(x[1:]); ok {
				c.Kind, c.Old = clauseChange, x[0].s
				return []alterClause{c}
			}
		}
	case cl[0].is("convert"):
		return []alterClause{{Kind: clauseConvert}}
	}
	return nil
}

// columnDef reads "name type [attributes] [FIRST | AFTER col]".
func columnDef(x []token) (alterClause, bool) {
	if len(x) < 2 {
		return alterClause{}, false
	}
	c := alterClause{}
	name := x[0].s
	body := x[1:]
	// FIRST / AFTER at the end.
	for i := 0; i < len(body); i++ {
		if body[i].is("first") && i == len(body)-1 {
			c.First = true
			body = body[:i]
			break
		}
		if body[i].is("after") && i == len(body)-2 {
			c.After = body[i+1].s
			body = body[:i]
			break
		}
	}
	// The type is the words up to the first attribute keyword.
	end := len(body)
	depth := 0
loop:
	for i, t := range body {
		if t.quoted {
			continue
		}
		switch t.s {
		case "(":
			depth++
			continue
		case ")":
			depth--
			continue
		}
		if depth > 0 {
			continue
		}
		switch strings.ToLower(t.s) {
		case "not", "null", "default", "auto_increment", "primary", "unique", "key", "comment", "collate", "references",
			"check", "generated", "as", "visible", "invisible", "on", "storage", "column_format", "srid", "constraint", "engine_attribute":
			end = i
			break loop
		}
	}
	var sb strings.Builder
	for _, t := range body[:end] {
		if sb.Len() > 0 && t.s != "(" && t.s != ")" && t.s != "," {
			sb.WriteByte(' ')
		}
		sb.WriteString(t.s)
	}
	d, ok := parseTypeText(name, sb.String())
	if !ok {
		c.Unparsed = sb.String()
		c.Col = colDesc{Name: name}
		return c, true
	}
	c.Col = d
	return c, true
}
