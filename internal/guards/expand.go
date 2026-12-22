package guards

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/xogtatech/artio-etl/internal/predicate"
)

var placeholder = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// Expand substitutes every ${name} in s with the run parameter of that name,
// as text. It is for a value that is not SQL (a snapshot id, a delivery
// path, each checked where it is used); a predicate takes ExpandFilter.
//
// A placeholder without a parameter is an error rather than an empty string:
// a filter that read `UPDATED_TS >= ”` would pass every row, which is the
// opposite of what the author wrote, and a snapshot id of "" would silently
// read the current table instead of the one the run was pinned to.
func Expand(s string, params Params) (string, error) {
	var missing []string
	out := placeholder.ReplaceAllStringFunc(s, func(m string) string {
		name := m[2 : len(m)-1]
		v, ok := params[name]
		if !ok {
			missing = append(missing, name)
			return m
		}
		return v
	})
	if len(missing) > 0 {
		return "", fmt.Errorf(
			"MISSING_PARAMETER: %q names parameter(s) %s; supply them with --param name=value or declare a default",
			s, strings.Join(missing, ", "))
	}
	return out, nil
}

// ExpandFilter is Expand for a predicate the engine compiles: a block filter
// or a target's overwriteFilter. A parameter becomes one value of the
// predicate, never predicate text, wherever the placeholder sits:
//
//   - Outside quotes, it is a literal of its declared type, as the PySpark
//     engine renders it: a string, date or timestamp is quoted; an int or
//     bigint must be an integer, a decimal a decimal number, a boolean true
//     or false. A parameter with no declared type may only be literals
//     (numbers, quoted strings, true, false, null, separated by commas), so
//     `id IN (${ids})` takes "1, 2, 3". `business_date = ${business_date}`
//     becomes `business_date = '2026-12-01'`.
//   - Inside a quoted string, its text is escaped for that string: a quote
//     doubled and a backslash doubled, because the engine (like Spark) reads a
//     backslash as an escape, and a value ending in one would otherwise escape
//     the closing quote and run on into the predicate.
//     `business_date = '${business_date}'` reads as before.
//     A value that would be the first thing in the string and starts with a
//     quote is refused: the doubled quote after the opening one reads to the
//     engine's compiler as a triple-quoted string, and the filter could not
//     be compiled.
//   - In a quoted name, in a comment, or joined to a name or number (`x${p}`)
//     it cannot be one value, and is refused.
//
// The text is read by the engine's own tokenizer (predicate.Tokenize), so a
// string, quoted name and comment here are the ones Compile will see. An
// error names the parameter, never its value. types maps a parameter's name
// to its declared type.
func ExpandFilter(s string, params Params, types map[string]string) (string, error) {
	if _, err := Expand(s, params); err != nil {
		return "", err
	}
	matches := placeholder.FindAllStringSubmatchIndex(s, -1)
	if len(matches) == 0 {
		return s, nil
	}
	toks, err := predicate.Tokenize(s)
	if err != nil {
		return "", fmt.Errorf("%w: the filter %q cannot be read to place its parameters: %v", ErrInvalidParameter, s, err)
	}
	var out strings.Builder
	last := 0
	// started records, per single-quoted string (by its offset), whether
	// what is placed in it so far has content: one whose content would start
	// with a quote reads as ''' to the engine's compiler, which takes it for
	// a triple-quoted string and cannot read the filter.
	started := map[int]bool{}
	for _, m := range matches {
		name := s[m[2]:m[3]]
		v := params[name]
		var lit string
		switch t := tokenAt(toks, m[0]); {
		case t == nil:
			return "", invalid(name, "sits in a comment")
		case t.Kind == predicate.TokenString:
			lit = escapeInString(v)
			if s[t.Start] == '\'' {
				from := t.Start + 1
				if last > from {
					from = last
				}
				if m[0] > from {
					started[t.Start] = true
				}
				if !started[t.Start] && strings.HasPrefix(lit, "'") {
					return "", invalid(name, "opens a quoted string and its value starts with a quote, which the engine would read as the start of a triple-quoted string; "+
						"put text before the placeholder in the string, or pass the value without its leading quote")
				}
				if lit != "" {
					started[t.Start] = true
				}
			}
		case t.Kind == predicate.TokenQuoted:
			return "", invalid(name, "sits in a quoted name; a parameter is a value, never a name")
		case t.Kind == predicate.TokenOperator && t.Start == m[0] && t.Text == "$":
			if joined(s, m[0]-1) || joined(s, m[1]) {
				return "", invalid(name, "is joined to a name, number or quote; write it as a value of its own")
			}
			if lit, err = paramLiteral(name, v, types[name]); err != nil {
				return "", err
			}
		default:
			return "", invalid(name, "is not where a value goes")
		}
		out.WriteString(s[last:m[0]])
		out.WriteString(lit)
		last = m[1]
	}
	out.WriteString(s[last:])
	return out.String(), nil
}

// ErrInvalidParameter is what every refusal of ExpandFilter wraps.
var ErrInvalidParameter = errors.New("INVALID_PARAMETER")

func invalid(name, why string) error {
	return fmt.Errorf("%w: the placeholder ${%s} %s", ErrInvalidParameter, name, why)
}

// tokenAt is the token covering byte offset at, or nil (whitespace or a
// comment).
func tokenAt(toks []predicate.Token, at int) *predicate.Token {
	for i := range toks {
		if toks[i].Start <= at && at < toks[i].End {
			return &toks[i]
		}
	}
	return nil
}

// joined reports whether the byte at i would join a value to its neighbour.
func joined(s string, i int) bool {
	if i < 0 || i >= len(s) {
		return false
	}
	c := s[i]
	return c == '_' || c == '.' || c == '\'' || c == '"' || c == '`' || c == '$' ||
		('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z') || ('0' <= c && c <= '9') || c >= 0x80
}

// escapeInString is v as the inside of a single-quoted string.
func escapeInString(v string) string {
	return strings.ReplaceAll(strings.ReplaceAll(v, `\`, `\\`), "'", "''")
}

var (
	integerText = regexp.MustCompile(`^-?[0-9]+$`)
	decimalText = regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?$`)
	numberText  = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?([eE][-+]?[0-9]+)?$`)
)

// paramLiteral is v as a literal of type t outside quotes.
func paramLiteral(name, v, t string) (string, error) {
	v = strings.TrimSpace(v)
	switch strings.ToLower(t) {
	case "string", "date", "timestamp":
		return "'" + escapeInString(v) + "'", nil
	case "int", "bigint":
		if !integerText.MatchString(v) {
			return "", invalid(name, "is declared "+t+" and its value is not an integer")
		}
		return v, nil
	case "decimal":
		if !decimalText.MatchString(v) {
			return "", invalid(name, "is declared decimal and its value is not a decimal number")
		}
		return v, nil
	case "boolean":
		switch strings.ToLower(v) {
		case "true", "false":
			return strings.ToLower(v), nil
		}
		return "", invalid(name, "is declared boolean and its value is not true or false")
	}
	if !literalList(v) {
		return "", invalid(name, "has no declared type and its value is not literals (numbers, quoted strings, true, false, null, separated by commas); declare its type")
	}
	return v, nil
}

// literalList reports whether v is one or more literals separated by commas.
func literalList(v string) bool {
	toks, err := predicate.Tokenize(v)
	if err != nil || len(toks) == 0 {
		return false
	}
	want := true // a literal is due
	for i := 0; i < len(toks); i++ {
		t := toks[i]
		if !want {
			if t.Kind != predicate.TokenComma {
				return false
			}
			want = true
			continue
		}
		if t.Kind == predicate.TokenOperator && (t.Text == "-" || t.Text == "+") && i+1 < len(toks) &&
			toks[i+1].Kind == predicate.TokenNumber && toks[i+1].Start == t.End {
			i++
			t = toks[i]
		}
		switch {
		case t.Kind == predicate.TokenNumber && numberText.MatchString(t.Text):
		case t.Kind == predicate.TokenString:
		case t.Kind == predicate.TokenWord && (strings.EqualFold(t.Text, "true") || strings.EqualFold(t.Text, "false") || strings.EqualFold(t.Text, "null")):
		default:
			return false
		}
		want = false
	}
	return !want
}
