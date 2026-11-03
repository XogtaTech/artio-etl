package transforms

import "github.com/xogtatech/snook-etl/internal/frame"

// pendingAliases are the names registered with alias() in tier_one.go, as
// {alias, target} pairs. They are resolved here because this file's init runs
// last: an alias copies the target's group, kind and null handling, and those
// only exist once the target has been registered.
var pendingAliases [][2]string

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
