package transforms

// from_csv and to_csv.
//
// from_csv(text, ddl [, options]) reads one CSV record into a struct whose
// fields are declared by a DDL string, in Spark's PERMISSIVE mode: a field
// that does not convert is null, missing fields are null, extra fields are
// dropped. to_csv(struct [, options]) is the writer.
//
// Spark's CSV reader and writer (Univocity underneath) have many corners. The
// ones verified against Spark 4.2 are implemented; the rest are refused with a
// typed error instead of being approximated, so a document either gets
// Spark's answer or an error that names the feature:
//
//   - schema: flat, primitive fields only — string, tinyint..bigint, float,
//     double, decimal(p<=18,s), boolean, date, timestamp. Nested types,
//     binary, intervals, varchar/char and NOT NULL/COMMENT clauses are refused.
//   - options: sep (alias delimiter), nullValue, emptyValue, and mode set to
//     PERMISSIVE. Option names are case-insensitive, as in Spark. Anything else
//     is UNSUPPORTED_OPTION, although Spark would ignore an unknown name.
//   - input: a record with a line break or a backslash is refused; a double
//     quote is accepted only as a field's opening and closing delimiter (no
//     doubled or escaped quotes inside); a quoted field needs a one-character
//     separator.
//   - to_csv values: scalar fields only. Strings are trimmed of surrounding
//     spaces, and refused when they start or end with another whitespace
//     character, or when they need quoting and contain a backslash. Float is
//     written as a double (the frame has no 32-bit kind).

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"unicode"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

type csvCol struct {
	name  string
	field frame.Field
	t     castTarget
	float bool // float32: rounded to single precision on the way in
}

var ddlTypeRE = regexp.MustCompile(`^(?i)([a-z_]+)\s*(?:\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\))?$`)

// splitTop splits on commas outside backticks and parentheses.
func splitTop(s string) []string {
	var parts []string
	depth, inTick, start := 0, false, 0
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '`':
			inTick = !inTick
		case inTick:
		case c == '(' || c == '<':
			depth++
		case c == ')' || c == '>':
			depth--
		case c == ',' && depth == 0:
			parts = append(parts, s[start:i])
			start = i + 1
		}
	}
	return append(parts, s[start:])
}

// parseDDLSchema reads "a INT, b STRING" into columns.
func parseDDLSchema(fn, ddl string) ([]csvCol, error) {
	trim := strings.TrimSpace(ddl)
	if trim == "" {
		return nil, fmt.Errorf("PARSE_SYNTAX_ERROR: %s was given an empty schema", fn)
	}
	var cols []csvCol
	for _, part := range splitTop(trim) {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("PARSE_SYNTAX_ERROR: syntax error in the schema %q", ddl)
		}
		var name, rest string
		if part[0] == '`' {
			end := -1
			for i := 1; i < len(part); i++ {
				if part[i] == '`' {
					if i+1 < len(part) && part[i+1] == '`' {
						i++
						continue
					}
					end = i
					break
				}
			}
			if end < 0 {
				return nil, fmt.Errorf("PARSE_SYNTAX_ERROR: unterminated backtick in the schema %q", ddl)
			}
			name, rest = strings.ReplaceAll(part[1:end], "``", "`"), strings.TrimSpace(part[end+1:])
		} else {
			i := 0
			for i < len(part) && (part[i] == '_' || part[i] >= 'a' && part[i] <= 'z' || part[i] >= 'A' && part[i] <= 'Z' || part[i] >= '0' && part[i] <= '9') {
				i++
			}
			name, rest = part[:i], strings.TrimSpace(part[i:])
		}
		if name == "" || rest == "" {
			if len(cols) == 0 && !strings.ContainsAny(trim, " ,") {
				if _, ok := parseCastTarget(trim); ok {
					return nil, fmt.Errorf("INVALID_SCHEMA: the input schema %q is not a valid schema string; it should evaluate to a struct type", ddl)
				}
			}
			return nil, fmt.Errorf("PARSE_SYNTAX_ERROR: syntax error in the schema %q", ddl)
		}
		if up := strings.ToUpper(rest); strings.HasSuffix(up, " NOT NULL") {
			rest = strings.TrimSpace(rest[:len(rest)-len(" NOT NULL")]) // nullability does not change what Spark reads
		}
		upper := strings.ToUpper(rest)
		if strings.Contains(upper, "NOT NULL") || strings.Contains(upper, "COMMENT") {
			return nil, fmt.Errorf("UNSUPPORTED_DATATYPE: NOT NULL and COMMENT clauses in %s's schema are not supported by this engine", fn)
		}
		m := ddlTypeRE.FindStringSubmatch(rest)
		if m == nil {
			return nil, fmt.Errorf("UNSUPPORTED_DATATYPE: unsupported data type %q in %s's schema", rest, fn)
		}
		switch strings.ToLower(m[1]) {
		case "varchar", "char":
			return nil, fmt.Errorf("UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING: the char/varchar type can't be used in the table schema")
		case "array", "map", "struct", "void", "interval", "variant":
			return nil, fmt.Errorf("UNSUPPORTED_DATATYPE: unsupported data type %q in %s's schema", strings.ToUpper(rest), fn)
		}
		t, ok := parseCastTarget(rest)
		if !ok {
			return nil, fmt.Errorf("UNSUPPORTED_DATATYPE: unsupported data type %q in %s's schema", strings.ToUpper(rest), fn)
		}
		c := csvCol{name: name, t: t, float: strings.EqualFold(m[1], "float") || strings.EqualFold(m[1], "real")}
		if t.kind == frame.KindDecimal {
			if t.prec > decimal.MaxPrecision {
				return nil, fmt.Errorf("UNSUPPORTED_DATATYPE: decimal precision above %d is beyond this engine's decimals", decimal.MaxPrecision)
			}
			c.field = frame.DecimalField(name, t.prec, t.scale)
		} else {
			c.field = frame.Field{Name: name, Kind: t.kind}
		}
		cols = append(cols, c)
	}
	return cols, nil
}

type csvOpts struct {
	sep, nullValue, emptyValue string
}

// csvOptions reads the options argument: a non-empty map of strings, with only
// the option names this implementation honours.
func csvOptions(fn string, a resolved) (csvOpts, error) {
	o := csvOpts{sep: ","}
	v := a.asValue()
	if v.Kind != frame.KindMap || v.Null {
		return o, fmt.Errorf("INVALID_OPTIONS: NON_MAP_FUNCTION: options must be given with the map() function")
	}
	if v.MapLen() == 0 {
		return o, fmt.Errorf("INVALID_OPTIONS: NON_STRING_TYPE: the keys and values of map() must be strings, but got an empty map")
	}
	seen := map[string]bool{}
	sepSet := false
	for i := 0; i < v.MapLen(); i++ {
		k, val := v.MapKey(i), v.MapValue(i)
		if k.Kind != frame.KindString || val.Kind != frame.KindString || k.Null || val.Null {
			return o, fmt.Errorf("INVALID_OPTIONS: NON_STRING_TYPE: the keys and values of map() must be strings")
		}
		name := strings.ToLower(k.S)
		if seen[name] {
			return o, fmt.Errorf("DUPLICATED_MAP_KEY: duplicate option %s was found", k.S)
		}
		seen[name] = true
		switch name {
		case "sep", "delimiter":
			if sepSet {
				return o, fmt.Errorf("UNSUPPORTED_OPTION: %s: sep and delimiter together", fn)
			}
			sepSet = true
			if val.S == "" {
				return o, fmt.Errorf("INVALID_OPTIONS: delimiter cannot be empty")
			}
			o.sep = val.S
		case "nullvalue":
			o.nullValue = val.S
		case "emptyvalue":
			o.emptyValue = val.S
		case "mode":
			if fn != "from_csv" || !strings.EqualFold(val.S, "PERMISSIVE") {
				return o, fmt.Errorf("UNSUPPORTED_OPTION: %s: mode %q is not implemented by this engine", fn, val.S)
			}
		default:
			return o, fmt.Errorf("UNSUPPORTED_OPTION: %s: the option %q is not implemented by this engine", fn, k.S)
		}
	}
	return o, nil
}

type csvTok struct {
	text   string
	quoted bool
}

// csvSplit cuts one record into tokens, refusing the syntax it does not model.
func csvSplit(text, sep string) ([]csvTok, error) {
	if strings.ContainsAny(text, "\r\n") {
		return nil, fmt.Errorf("UNSUPPORTED_CSV_SYNTAX: a record with a line break is not read by this engine")
	}
	if strings.Contains(text, `\`) {
		return nil, fmt.Errorf("UNSUPPORTED_CSV_SYNTAX: a backslash in a record is not read by this engine")
	}
	if !strings.Contains(text, `"`) {
		parts := strings.Split(text, sep)
		toks := make([]csvTok, len(parts))
		for i, p := range parts {
			toks[i] = csvTok{text: p}
		}
		return toks, nil
	}
	if len(sep) != 1 {
		return nil, fmt.Errorf("UNSUPPORTED_CSV_SYNTAX: quoted fields need a one-character separator")
	}
	var toks []csvTok
	i := 0
	for {
		if i < len(text) && text[i] == '"' {
			j := strings.IndexByte(text[i+1:], '"')
			if j < 0 {
				return nil, fmt.Errorf("UNSUPPORTED_CSV_SYNTAX: an unterminated quote is not read by this engine")
			}
			end := i + 1 + j
			if end+1 < len(text) && text[end+1] != sep[0] {
				return nil, fmt.Errorf("UNSUPPORTED_CSV_SYNTAX: a quote that does not end its field is not read by this engine")
			}
			toks = append(toks, csvTok{text: text[i+1 : end], quoted: true})
			i = end + 1
		} else {
			j := strings.IndexByte(text[i:], sep[0])
			field := text[i:]
			if j >= 0 {
				field = text[i : i+j]
			}
			if strings.Contains(field, `"`) {
				return nil, fmt.Errorf("UNSUPPORTED_CSV_SYNTAX: a quote inside an unquoted field is not read by this engine")
			}
			toks = append(toks, csvTok{text: field})
			if j < 0 {
				return toks, nil
			}
			i += j
		}
		if i >= len(text) {
			return toks, nil
		}
		i++ // the separator
		if i >= len(text) {
			return append(toks, csvTok{}), nil
		}
	}
}

var csvFloatRE = regexp.MustCompile(`^[+-]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][+-]?[0-9]+)?$`)
var csvIntRE = regexp.MustCompile(`^[+-]?[0-9]+$`)

// csvConvert reads one token as a column's type; ok false is "malformed",
// which PERMISSIVE mode turns into null.
func csvConvert(c csvCol, tok string) (frame.Value, bool, error) {
	null := frame.NullOf(c.field.Kind)
	switch c.t.kind {
	case frame.KindString:
		return frame.Str(tok), true, nil
	case frame.KindInt:
		if !csvIntRE.MatchString(tok) {
			return null, false, nil
		}
		n, err := strconv.ParseInt(strings.TrimPrefix(tok, "+"), 10, 64)
		lo, hi := intRange(c.t.bits)
		if err != nil || n < lo || n > hi {
			return null, false, nil
		}
		return frame.Int(n), true, nil
	case frame.KindBool:
		switch strings.ToLower(tok) {
		case "true":
			return frame.Bool(true), true, nil
		case "false":
			return frame.Bool(false), true, nil
		}
		return null, false, nil
	case frame.KindFloat:
		switch tok {
		case "NaN":
			return frame.Float(math.NaN()), true, nil
		case "Inf":
			return frame.Float(math.Inf(1)), true, nil
		case "-Inf", "-Infinity":
			return frame.Float(math.Inf(-1)), true, nil
		case "Infinity", "+Infinity":
			return frame.Float(math.Inf(1)), true, nil
		}
		// Double.parseDouble trims, and takes a trailing d or f.
		tok = trimAll(tok)
		if n := len(tok); n > 1 && strings.ContainsRune("dDfF", rune(tok[n-1])) && csvFloatRE.MatchString(tok[:n-1]) {
			tok = tok[:n-1]
		}
		if !csvFloatRE.MatchString(tok) {
			if strings.Contains(strings.ToLower(tok), "0x") {
				return null, false, fmt.Errorf("UNSUPPORTED_CSV_VALUE: %q is a number form Java reads and this engine does not", tok)
			}
			return null, false, nil
		}
		f, err := strconv.ParseFloat(tok, 64)
		if err != nil {
			if ne, ok := err.(*strconv.NumError); !ok || ne.Err != strconv.ErrRange {
				return null, false, nil
			}
		}
		if c.float {
			f = float64(float32(f))
		}
		return frame.Float(f), true, nil
	case frame.KindDecimal:
		if tok != strings.TrimSpace(tok) || tok == "" {
			return null, false, nil
		}
		v, err := castToDecimal(frame.Str(tok), c.t)
		if err != nil {
			return null, false, nil
		}
		return v, true, nil
	case frame.KindDate:
		v, err := castToDate(frame.Str(tok), c.t)
		if err != nil {
			return null, false, nil
		}
		return v, true, nil
	case frame.KindTimestamp:
		v, err := castToTimestamp(frame.Str(tok), c.t)
		if err != nil {
			return null, false, nil
		}
		return v, true, nil
	}
	return null, false, nil
}

func init() {
	register("from_csv", "csv", frame.KindStruct, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 || len(args) > 2 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: from_csv takes the text, a schema and optional options")
		}
		ddl := args[0].asValue()
		if args[0].isNull() || !args[0].lit || ddl.Kind != frame.KindString {
			return frame.Value{}, fmt.Errorf("INVALID_SCHEMA: NON_STRING_LITERAL: the input schema must be a non-null string literal")
		}
		opts := csvOpts{sep: ","}
		if len(args) == 2 {
			var err error
			if opts, err = csvOptions("from_csv", args[1]); err != nil {
				return frame.Value{}, err
			}
		}
		cols, err := parseDDLSchema("from_csv", ddl.S)
		if err != nil {
			return frame.Value{}, err
		}
		if o.Kind != frame.KindString {
			return frame.Value{}, mismatch("from_csv", fmt.Sprintf(
				"UNEXPECTED_INPUT_TYPE: the first parameter requires the STRING type, however the value has the type %s", kindWordWide(o)))
		}
		toks, err := csvSplit(o.S, opts.sep)
		if err != nil {
			return frame.Value{}, err
		}
		fields := make([]frame.Field, len(cols))
		vals := make([]frame.Value, len(cols))
		for i, c := range cols {
			fields[i] = c.field
			vals[i] = frame.NullOf(c.field.Kind)
			if i >= len(toks) {
				continue
			}
			tok := toks[i]
			text := tok.text
			switch {
			case !tok.quoted && text == "":
				continue // an unquoted empty field is null whatever nullValue says
			case tok.quoted && text == "":
				text = opts.emptyValue
			}
			if text == opts.nullValue {
				continue
			}
			v, _, err := csvConvert(c, text)
			if err != nil {
				return frame.Value{}, err
			}
			vals[i] = v
		}
		return structValueFields(fields, vals)
	})

	register("to_csv", "csv", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) > 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: to_csv takes the struct and optional options")
		}
		opts := csvOpts{sep: ","}
		if len(args) == 1 {
			var err error
			if opts, err = csvOptions("to_csv", args[0]); err != nil {
				return frame.Value{}, err
			}
			if len(opts.sep) != 1 {
				return frame.Value{}, fmt.Errorf("UNSUPPORTED_OPTION: to_csv: a separator of more than one character is not implemented by this engine")
			}
		}
		if o.Kind != frame.KindStruct {
			return frame.Value{}, mismatch("to_csv", fmt.Sprintf("UNSUPPORTED_INPUT_TYPE: the input of to_csv can't be %s type data", kindWord(o)))
		}
		names := o.StructNames()
		parts := make([]string, len(names))
		for i := range names {
			p, err := csvWrite(o.StructAt(i), opts)
			if err != nil {
				return frame.Value{}, err
			}
			parts[i] = p
		}
		row := strings.Join(parts, opts.sep)
		if row == "" {
			// Univocity writes nothing for a row that is empty, and Spark
			// answers null for it.
			return frame.NullOf(frame.KindString), nil
		}
		return frame.Str(row), nil
	})
}

// csvWrite renders one field, with its quoting.
func csvWrite(v frame.Value, opts csvOpts) (string, error) {
	if v.Null {
		return opts.nullValue, nil
	}
	var text string
	switch v.Kind {
	case frame.KindString:
		text = v.S
		trimmed := strings.Trim(text, " ")
		if trimmed != "" {
			first, last := []rune(trimmed)[0], []rune(trimmed)[len([]rune(trimmed))-1]
			if unicode.IsSpace(first) || unicode.IsControl(first) || unicode.IsSpace(last) || unicode.IsControl(last) {
				return "", fmt.Errorf("UNSUPPORTED_CSV_VALUE: a value that starts or ends with a whitespace or control character other than a space is not written by this engine")
			}
		}
		text = trimmed
		if text == "" {
			return csvQuoteEmpty(opts), nil
		}
	case frame.KindInt:
		text = strconv.FormatInt(v.I, 10)
	case frame.KindBool:
		text = strconv.FormatBool(v.B)
	case frame.KindFloat:
		text = javaDoubleString(v.F)
	case frame.KindDecimal:
		text = decimal.Format(v.I, v.Scale)
	case frame.KindDate:
		text = v.T.UTC().Format("2006-01-02")
	case frame.KindTimestamp:
		text = v.T.UTC().Format("2006-01-02T15:04:05.000") + "Z"
	default:
		return "", fmt.Errorf("UNSUPPORTED_DATATYPE: a %s field is not written by this engine's to_csv", v.Kind)
	}
	if strings.Contains(text, opts.sep) || strings.ContainsAny(text, "\"\r\n") || strings.HasPrefix(text, "#") {
		if strings.Contains(text, `\`) {
			return "", fmt.Errorf("UNSUPPORTED_CSV_VALUE: a value that needs quoting and contains a backslash is not written by this engine")
		}
		return `"` + strings.ReplaceAll(text, `"`, `\"`) + `"`, nil
	}
	return text, nil
}

func csvQuoteEmpty(opts csvOpts) string {
	if opts.emptyValue != "" {
		return opts.emptyValue
	}
	return `""`
}
