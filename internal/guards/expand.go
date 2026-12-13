package guards

import (
	"fmt"
	"regexp"
	"strings"
)

var placeholder = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// Expand substitutes every ${name} in s with the run parameter of that name.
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

// ExpandFilter is Expand for a predicate, such as a target's overwriteFilter,
// that the PySpark engine renders too. It accepts both engines' spellings so
// one document runs on both:
//
//   - A placeholder outside a quoted string is rendered as a literal of its
//     declared type, which is how the PySpark engine reads it: a string, date
//     or timestamp parameter is quoted (an embedded quote doubled), and any
//     other type is its text. `business_date = ${business_date}` becomes
//     `business_date = '2026-12-01'`.
//   - A placeholder inside a quoted string is substituted as text, as Expand
//     does: `business_date = '${business_date}'` reads the same as before.
//
// types maps a parameter's name to its declared type; a placeholder whose
// parameter has no declared type is substituted as text wherever it is.
func ExpandFilter(s string, params Params, types map[string]string) (string, error) {
	if _, err := Expand(s, params); err != nil {
		return "", err
	}
	var out strings.Builder
	inString := false
	for i := 0; i < len(s); {
		c := s[i]
		if c == '\'' {
			// A doubled quote inside a string is an escaped quote, not its end.
			if inString && i+1 < len(s) && s[i+1] == '\'' {
				out.WriteString("''")
				i += 2
				continue
			}
			inString = !inString
			out.WriteByte(c)
			i++
			continue
		}
		if loc := placeholder.FindStringSubmatchIndex(s[i:]); loc != nil && loc[0] == 0 {
			name := s[i+loc[2] : i+loc[3]]
			v := params[name]
			if !inString && quotedType(types[name]) {
				v = "'" + strings.ReplaceAll(v, "'", "''") + "'"
			}
			out.WriteString(v)
			i += loc[1]
			continue
		}
		out.WriteByte(c)
		i++
	}

	return out.String(), nil
}

// quotedType reports whether a parameter of this declared type is a quoted
// literal in a predicate.
func quotedType(t string) bool {
	switch strings.ToLower(t) {
	case "string", "date", "timestamp":
		return true
	}

	return false
}
