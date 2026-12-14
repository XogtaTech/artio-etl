package transforms

import "github.com/xogtatech/artio-etl/internal/frame"

// pendingAliases are the names declared with alias() below, as {alias, target}
// pairs. They are resolved in this file because its init functions run last: an
// alias copies the target's group, kind and null handling, and those only exist
// once the target has been registered.
var pendingAliases [][2]string

func init() {
	// ---- aliases: one name, one existing implementation -------------------
	alias := func(name, of string) {
		// Resolved by the next init, after every file has registered. Go runs
		// a package's init functions in file-name order; an alias resolved in a
		// file that sorts before transforms.go read an empty entry for anything
		// that file registers: day, dateadd, date_diff and try_to_date were
		// planned as strings with no group.
		pendingAliases = append(pendingAliases, [2]string{name, of})
	}
	// Spark's day is dayofmonth; dateadd is date_add.
	alias("day", "dayofmonth")
	alias("dateadd", "date_add")
	// date_diff(end, start) is datediff under a newer name.
	alias("date_diff", "datediff")
	// printf is format_string with a familiar name: the owning column is the
	// format, the declared arguments are what it renders.
	alias("printf", "format_string")
}

func init() {
	for _, p := range pendingAliases {
		name, of := p[0], p[1]
		target, ok := registry[of]
		if !ok {
			panic("transforms: alias " + name + " names unregistered function " + of)
		}
		register(name, target.group, target.kind, target.nullSafe,
			func(o frame.Value, args []resolved) (frame.Value, error) {
				return registry[of].fn(o, args)
			})
	}
}
