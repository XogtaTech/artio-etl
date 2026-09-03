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
// a filter that read `UPDATED_TS >= ''` would pass every row, which is the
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
