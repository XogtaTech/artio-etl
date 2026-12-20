package oracle

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// This file reads the SQL text LogMiner reconstructs for a change
// (V$LOGMNR_CONTENTS.SQL_REDO). With NO_ROWID_IN_STMT and NO_SQL_DELIMITER
// that is one of
//
//	insert into "OWNER"."TABLE"("A","B") values ('1',NULL)
//	update "OWNER"."TABLE" set "A" = '2' where "A" = '1' and "B" IS NULL
//	delete from "OWNER"."TABLE" where "A" = '1' and "B" IS NULL
//
// An update's where clause is the BEFORE image of the row (every column,
// when the table has ALL COLUMN supplemental logging) and its set list only
// the columns that changed. Values are SQL literals: quoted text (a quote is
// doubled; a newline is a raw newline), numbers as quoted text or bare, and
// function calls for what a literal cannot spell: TO_DATE, TO_TIMESTAMP,
// TO_TIMESTAMP_TZ, HEXTORAW, UNISTR (UTF-16 escapes, \005C for a backslash),
// EMPTY_CLOB, TO_YMINTERVAL, TO_DSINTERVAL; pieces joined with ||.
//
// When the table's definition has changed since the redo was written LogMiner
// cannot name the columns and prints "COL 1", "COL 2" and the stored bytes as
// HEXTORAW; rawcol.go decodes those by position.

type valKind uint8

const (
	vNull   valKind = iota
	vString         // quoted text or a bare number: S
	vRaw            // HEXTORAW: B
	vTime           // TO_DATE, TO_TIMESTAMP, TO_TIMESTAMP_TZ: T
	vLOB            // EMPTY_CLOB(), EMPTY_BLOB(): the value is not in the redo
	vOther          // any other function (intervals): S is its first argument
)

// redoValue is one literal of a statement.
type redoValue struct {
	Kind valKind
	S    string
	B    []byte
	T    time.Time
	// Zoned says T carries an offset or a region (TO_TIMESTAMP_TZ); otherwise
	// its wall clock is read as UTC.
	Zoned bool
}

// assignment is a column and its value; in a where clause "IS NULL" is the
// null value.
type assignment struct {
	Col string
	// ColNo is n of a "COL n" name, 0 for a named column.
	ColNo int
	Val   redoValue
}

// redoStmt is a parsed change.
type redoStmt struct {
	Op           cdc.Op
	Owner, Table string
	Insert       []assignment
	Set          []assignment
	Where        []assignment
}

// colNo reads the n of "COL n".
func colNo(name string) int {
	rest, ok := strings.CutPrefix(name, "COL ")
	if !ok {
		return 0
	}
	n, err := strconv.Atoi(rest)
	if err != nil || n < 1 {
		return 0
	}
	return n
}

type scanner struct {
	s string
	i int
}

func (p *scanner) fail(want string) error {
	// Never the statement's text: it holds the row.
	return cdc.Errorf(cdc.ErrProtocol, "LogMiner's SQL_REDO does not read as a change: expected %s at offset %d of %d", want, p.i, len(p.s))
}

func (p *scanner) ws() {
	for p.i < len(p.s) {
		switch p.s[p.i] {
		case ' ', '\t', '\r', '\n':
			p.i++
		default:
			return
		}
	}
}

func (p *scanner) eof() bool { p.ws(); return p.i >= len(p.s) }

// peek is the next non-blank byte, or 0.
func (p *scanner) peek() byte {
	p.ws()
	if p.i < len(p.s) {
		return p.s[p.i]
	}
	return 0
}

func (p *scanner) eat(c byte) bool {
	if p.peek() == c {
		p.i++
		return true
	}
	return false
}

func isWordByte(c byte) bool {
	return c == '_' || c == '$' || c == '#' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

// word is the next bare word, upper-cased, or "".
func (p *scanner) word() string {
	p.ws()
	j := p.i
	for j < len(p.s) && isWordByte(p.s[j]) {
		j++
	}
	w := strings.ToUpper(p.s[p.i:j])
	p.i = j
	return w
}

// peekWord is the next word without consuming it.
func (p *scanner) peekWord() string {
	i := p.i
	w := p.word()
	p.i = i
	return w
}

func (p *scanner) keyword(kw string) error {
	if p.word() != kw {
		return p.fail(strings.ToLower(kw))
	}
	return nil
}

// ident reads "QUOTED" (a doubled quote is one) or a bare identifier.
func (p *scanner) ident() (string, error) {
	p.ws()
	if p.i < len(p.s) && p.s[p.i] == '"' {
		p.i++
		var b strings.Builder
		for p.i < len(p.s) {
			c := p.s[p.i]
			if c == '"' {
				if p.i+1 < len(p.s) && p.s[p.i+1] == '"' {
					b.WriteByte('"')
					p.i += 2
					continue
				}
				p.i++
				return b.String(), nil
			}
			b.WriteByte(c)
			p.i++
		}
		return "", p.fail("a closing quote on an identifier")
	}
	w := p.word()
	if w == "" {
		return "", p.fail("an identifier")
	}
	return w, nil
}

// qualified reads OWNER.TABLE.
func (p *scanner) qualified() (owner, table string, err error) {
	if owner, err = p.ident(); err != nil {
		return
	}
	if !p.eat('.') {
		return "", "", p.fail("owner.table")
	}
	table, err = p.ident()
	return
}

// text reads a quoted literal; the opening quote is next.
func (p *scanner) text() (string, error) {
	p.ws()
	if p.i >= len(p.s) || p.s[p.i] != '\'' {
		return "", p.fail("a quoted string")
	}
	p.i++
	start := p.i
	// Fast path: no doubled quote.
	for j := p.i; j < len(p.s); j++ {
		if p.s[j] != '\'' {
			continue
		}
		if j+1 < len(p.s) && p.s[j+1] == '\'' {
			var b strings.Builder
			b.WriteString(p.s[start:j])
			b.WriteByte('\'')
			p.i = j + 2
			for p.i < len(p.s) {
				c := p.s[p.i]
				if c == '\'' {
					if p.i+1 < len(p.s) && p.s[p.i+1] == '\'' {
						b.WriteByte('\'')
						p.i += 2
						continue
					}
					p.i++
					return b.String(), nil
				}
				b.WriteByte(c)
				p.i++
			}
			return "", p.fail("a closing quote on a string")
		}
		p.i = j + 1
		return p.s[start:j], nil
	}
	return "", p.fail("a closing quote on a string")
}

// number reads a bare numeric literal.
func (p *scanner) number() (string, bool) {
	p.ws()
	j := p.i
	if j < len(p.s) && (p.s[j] == '-' || p.s[j] == '+') {
		j++
	}
	digits := 0
	for j < len(p.s) && (p.s[j] >= '0' && p.s[j] <= '9' || p.s[j] == '.') {
		j++
		digits++
	}
	if digits == 0 {
		return "", false
	}
	if j < len(p.s) && (p.s[j] == 'e' || p.s[j] == 'E') {
		k := j + 1
		if k < len(p.s) && (p.s[k] == '-' || p.s[k] == '+') {
			k++
		}
		if k < len(p.s) && p.s[k] >= '0' && p.s[k] <= '9' {
			for k < len(p.s) && p.s[k] >= '0' && p.s[k] <= '9' {
				k++
			}
			j = k
		}
	}
	out := p.s[p.i:j]
	p.i = j
	return out, true
}

// value reads one value expression: terms joined by ||.
func (p *scanner) value() (redoValue, error) {
	v, err := p.term()
	if err != nil {
		return v, err
	}
	for {
		p.ws()
		if !strings.HasPrefix(p.s[p.i:], "||") {
			return v, nil
		}
		p.i += 2
		w, err := p.term()
		if err != nil {
			return v, err
		}
		switch {
		case v.Kind == vString && w.Kind == vString:
			v.S += w.S
		case v.Kind == vRaw && w.Kind == vRaw:
			v.B = append(v.B, w.B...)
		case v.Kind == vNull: // NULL || x is x, as in SQL
			v = w
		case w.Kind == vNull:
		default:
			return v, p.fail("two strings or two raws around ||")
		}
	}
}

func (p *scanner) term() (redoValue, error) {
	switch c := p.peek(); {
	case c == '\'':
		s, err := p.text()
		return redoValue{Kind: vString, S: s}, err
	case c == '-' || c == '+' || c == '.' || (c >= '0' && c <= '9'):
		if n, ok := p.number(); ok {
			return redoValue{Kind: vString, S: n}, nil
		}
		return redoValue{}, p.fail("a number")
	case c == '(':
		p.i++
		v, err := p.value()
		if err != nil {
			return v, err
		}
		if !p.eat(')') {
			return v, p.fail(")")
		}
		return v, nil
	}
	w := p.word()
	if w == "" {
		return redoValue{}, p.fail("a value")
	}
	if !p.eat('(') {
		switch w {
		case "NULL":
			return redoValue{}, nil
		case "TRUE":
			return redoValue{Kind: vString, S: "true"}, nil
		case "FALSE":
			return redoValue{Kind: vString, S: "false"}, nil
		}
		return redoValue{}, p.fail("a value (got the word " + strings.ToLower(w) + ")")
	}
	var args []redoValue
	if !p.eat(')') {
		for {
			a, err := p.value()
			if err != nil {
				return redoValue{}, err
			}
			args = append(args, a)
			if p.eat(',') {
				continue
			}
			if !p.eat(')') {
				return redoValue{}, p.fail(", or ) in the arguments of " + strings.ToLower(w))
			}
			break
		}
	}
	return p.call(w, args)
}

func (p *scanner) call(fn string, args []redoValue) (redoValue, error) {
	arg0 := func() (string, error) {
		if len(args) == 0 || args[0].Kind != vString {
			return "", p.fail("a string argument to " + strings.ToLower(fn))
		}
		return args[0].S, nil
	}
	switch fn {
	case "TO_DATE", "TO_TIMESTAMP", "TO_TIMESTAMP_TZ", "TO_TIMESTAMP_LTZ":
		s, err := arg0()
		if err != nil {
			return redoValue{}, err
		}
		if len(args) > 1 && args[1].Kind == vString && !knownTimeFormat(args[1].S) {
			return redoValue{}, cdc.Errorf(cdc.ErrProtocol, "LogMiner printed a %s with the format %q, which the connector does not read; the session must use the default formats", strings.ToLower(fn), args[1].S)
		}
		t, zoned, err := parseOraTime(s)
		if err != nil {
			return redoValue{}, err
		}
		return redoValue{Kind: vTime, T: t, Zoned: zoned}, nil
	case "HEXTORAW":
		s, err := arg0()
		if err != nil {
			return redoValue{}, err
		}
		b, err := hex.DecodeString(s)
		if err != nil {
			return redoValue{}, cdc.Errorf(cdc.ErrProtocol, "LogMiner printed a HEXTORAW that is not hex")
		}
		return redoValue{Kind: vRaw, B: b}, nil
	case "UNISTR":
		s, err := arg0()
		if err != nil {
			return redoValue{}, err
		}
		out, err := unistr(s)
		if err != nil {
			return redoValue{}, err
		}
		return redoValue{Kind: vString, S: out}, nil
	case "EMPTY_CLOB", "EMPTY_BLOB":
		return redoValue{Kind: vLOB}, nil
	case "CHR", "NCHR":
		if len(args) == 1 && args[0].Kind == vString {
			if n, err := strconv.Atoi(args[0].S); err == nil && n >= 0 && n < utf8.MaxRune {
				return redoValue{Kind: vString, S: string(rune(n))}, nil
			}
		}
		return redoValue{}, p.fail("a code point for " + strings.ToLower(fn))
	}
	// TO_YMINTERVAL, TO_DSINTERVAL and what we do not know: kept as text.
	v := redoValue{Kind: vOther}
	if len(args) > 0 {
		v.S = args[0].S
	}
	return v, nil
}

// knownTimeFormat: the formats LogMiner prints a date or timestamp with.
func knownTimeFormat(f string) bool {
	switch strings.ToLower(strings.TrimSpace(f)) {
	case "yyyy-mm-dd hh24:mi:ss", "syyyy-mm-dd hh24:mi:ss", "yyyy-mm-dd hh24:mi:ss.ff", "yyyy-mm-dd hh24:mi:ss.ff tzh:tzm":
		return true
	}
	return false
}

// unistr decodes UNISTR's argument: \XXXX is a UTF-16 code unit, \\ a
// backslash, anything else itself.
func unistr(s string) (string, error) {
	if !strings.ContainsRune(s, '\\') {
		return s, nil
	}
	units := make([]uint16, 0, len(s))
	for i := 0; i < len(s); {
		c := s[i]
		if c != '\\' {
			r, n := utf8.DecodeRuneInString(s[i:])
			if r >= 0x10000 {
				r1, r2 := utf16.EncodeRune(r)
				units = append(units, uint16(r1), uint16(r2)) // #nosec G115 -- a field the source database's protocol defines at this width (ids, offsets, typmods, SCNs below 2^63)
			} else {
				units = append(units, uint16(r)) // #nosec G115 -- a field the source database's protocol defines at this width (ids, offsets, typmods, SCNs below 2^63)
			}
			i += n
			continue
		}
		if i+1 < len(s) && s[i+1] == '\\' {
			units = append(units, '\\')
			i += 2
			continue
		}
		if i+5 > len(s) {
			return "", cdc.Errorf(cdc.ErrProtocol, "LogMiner printed a UNISTR with a truncated escape")
		}
		n, err := strconv.ParseUint(s[i+1:i+5], 16, 16)
		if err != nil {
			return "", cdc.Errorf(cdc.ErrProtocol, "LogMiner printed a UNISTR with a bad escape")
		}
		units = append(units, uint16(n))
		i += 5
	}
	return string(utf16.Decode(units)), nil
}

// parseOraTime reads "YYYY-MM-DD[ HH24:MI:SS[.FFFFFFFFF]][ zone]". The result
// is the wall clock read as UTC when there is no zone, and the instant when
// there is one (+HH:MM, Z, UTC or a region name).
func parseOraTime(s string) (t time.Time, zoned bool, err error) {
	bad := func() (time.Time, bool, error) {
		return time.Time{}, false, cdc.Errorf(cdc.ErrBadValue, "LogMiner printed a date or timestamp the connector cannot read (%d characters); the session's NLS date formats must be the ISO ones", len(s))
	}
	str := strings.TrimSpace(s)
	i := 0
	num := func(n int) (int, bool) {
		if i+n > len(str) {
			return 0, false
		}
		v := 0
		for _, c := range []byte(str[i : i+n]) {
			if c < '0' || c > '9' {
				return 0, false
			}
			v = v*10 + int(c-'0')
		}
		i += n
		return v, true
	}
	sign := 1
	if strings.HasPrefix(str, "-") {
		sign, i = -1, 1
	}
	j := i
	for j < len(str) && str[j] >= '0' && str[j] <= '9' {
		j++
	}
	if j-i < 1 || j-i > 5 || j >= len(str) || str[j] != '-' {
		return bad()
	}
	year, _ := strconv.Atoi(str[i:j])
	year *= sign
	i = j + 1
	mo, ok1 := num(2)
	if !ok1 || i >= len(str) || str[i] != '-' {
		return bad()
	}
	i++
	d, ok2 := num(2)
	if !ok2 {
		return bad()
	}
	h, mi, sec, nsec := 0, 0, 0, 0
	if i < len(str) && str[i] == ' ' && i+3 < len(str) && str[i+1] >= '0' && str[i+1] <= '9' && str[i+3] == ':' {
		i++
		var a, b, c bool
		h, a = num(2)
		if !a || i >= len(str) || str[i] != ':' {
			return bad()
		}
		i++
		mi, b = num(2)
		if !b || i >= len(str) || str[i] != ':' {
			return bad()
		}
		i++
		sec, c = num(2)
		if !c {
			return bad()
		}
		if i < len(str) && str[i] == '.' {
			i++
			k := i
			for k < len(str) && str[k] >= '0' && str[k] <= '9' {
				k++
			}
			if k-i > 9 {
				return bad()
			}
			// LogMiner prints a zero fraction as a bare point ("05:00:00.").
			frac := str[i:k]
			nsec, _ = strconv.Atoi(frac + strings.Repeat("0", 9-len(frac)))
			i = k
		}
	}
	if mo < 1 || mo > 12 || d < 1 || d > 31 || h > 23 || mi > 59 || sec > 59 {
		return bad()
	}
	zone := strings.TrimSpace(str[i:])
	if zone == "" {
		return time.Date(year, time.Month(mo), d, h, mi, sec, nsec, time.UTC), false, nil
	}
	loc, ok := zoneOf(zone)
	if !ok {
		return bad()
	}
	return time.Date(year, time.Month(mo), d, h, mi, sec, nsec, loc).UTC(), true, nil
}

// zoneOf reads +HH:MM, -HH:MM, Z, UTC or a region name.
func zoneOf(z string) (*time.Location, bool) {
	switch strings.ToUpper(z) {
	case "Z", "UTC", "GMT":
		return time.UTC, true
	}
	if z[0] == '+' || z[0] == '-' {
		hh, mm, found := strings.Cut(z[1:], ":")
		if !found {
			mm = "00"
		}
		h, err1 := strconv.Atoi(hh)
		m, err2 := strconv.Atoi(mm)
		if err1 != nil || err2 != nil || h > 23 || m > 59 {
			return nil, false
		}
		off := h*3600 + m*60
		if z[0] == '-' {
			off = -off
		}
		return time.FixedZone("", off), true
	}
	loc, err := time.LoadLocation(z)
	if err != nil {
		return nil, false
	}
	return loc, true
}

// parseRedo parses one statement.
func parseRedo(sql string) (redoStmt, error) {
	p := &scanner{s: strings.TrimRight(strings.TrimSpace(sql), "; \t\r\n")}
	var st redoStmt
	var err error
	switch w := p.word(); w {
	case "INSERT":
		st.Op = cdc.Insert
		if err = p.keyword("INTO"); err != nil {
			return st, err
		}
		if st.Owner, st.Table, err = p.qualified(); err != nil {
			return st, err
		}
		if !p.eat('(') {
			return st, p.fail("(")
		}
		var cols []string
		for {
			c, err := p.ident()
			if err != nil {
				return st, err
			}
			cols = append(cols, c)
			if p.eat(',') {
				continue
			}
			if !p.eat(')') {
				return st, p.fail(", or ) in the column list")
			}
			break
		}
		if err = p.keyword("VALUES"); err != nil {
			return st, err
		}
		if !p.eat('(') {
			return st, p.fail("(")
		}
		for i := range cols {
			v, err := p.value()
			if err != nil {
				return st, err
			}
			st.Insert = append(st.Insert, assignment{Col: cols[i], ColNo: colNo(cols[i]), Val: v})
			if i < len(cols)-1 && !p.eat(',') {
				return st, p.fail("one value for each column")
			}
		}
		if !p.eat(')') {
			return st, p.fail("), fewer values than columns")
		}
	case "UPDATE":
		st.Op = cdc.Update
		if st.Owner, st.Table, err = p.qualified(); err != nil {
			return st, err
		}
		if err = p.keyword("SET"); err != nil {
			return st, err
		}
		for {
			c, err := p.ident()
			if err != nil {
				return st, err
			}
			if !p.eat('=') {
				return st, p.fail("=")
			}
			v, err := p.value()
			if err != nil {
				return st, err
			}
			st.Set = append(st.Set, assignment{Col: c, ColNo: colNo(c), Val: v})
			if !p.eat(',') {
				break
			}
		}
		if err = p.where(&st); err != nil {
			return st, err
		}
	case "DELETE":
		st.Op = cdc.Delete
		if err = p.keyword("FROM"); err != nil {
			return st, err
		}
		if st.Owner, st.Table, err = p.qualified(); err != nil {
			return st, err
		}
		if err = p.where(&st); err != nil {
			return st, err
		}
	default:
		return st, p.fail("insert, update or delete")
	}
	if !p.eof() {
		return st, p.fail("the end of the statement")
	}
	return st, nil
}

// where reads an optional where clause: conditions joined by and, each
// "COL" = value or "COL" IS NULL. ROWID conditions are dropped.
func (p *scanner) where(st *redoStmt) error {
	if p.eof() {
		return nil
	}
	if err := p.keyword("WHERE"); err != nil {
		return err
	}
	for {
		c, err := p.ident()
		if err != nil {
			return err
		}
		var v redoValue
		if p.peek() == '=' {
			p.i++
			if v, err = p.value(); err != nil {
				return err
			}
		} else if p.word() == "IS" {
			neg := p.peekWord() == "NOT"
			if neg {
				p.word()
			}
			if err := p.keyword("NULL"); err != nil {
				return err
			}
			if neg {
				return p.fail("= or IS NULL (IS NOT NULL does not occur in redo)")
			}
		} else {
			return p.fail("= or IS NULL")
		}
		if !strings.EqualFold(c, "ROWID") {
			st.Where = append(st.Where, assignment{Col: c, ColNo: colNo(c), Val: v})
		}
		if p.peekWord() == "AND" {
			p.word()
			continue
		}
		return nil
	}
}

func (s redoStmt) String() string {
	return fmt.Sprintf("%s %s.%s", s.Op, s.Owner, s.Table)
}
