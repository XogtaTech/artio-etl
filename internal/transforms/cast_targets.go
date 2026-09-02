package transforms

import "github.com/xogtatech/snook-etl/internal/frame"

// castTargets names every type a cast may name, and the conversion each one
// routes to.
//
// The spellings are Spark's, including the pairs it treats as one type: `int`
// and `integer`, `bigint` and `long`, `boolean` and `bool`. Each routes to the
// same conversion the equivalent named function uses, so cast(x, 'bigint') and
// bigint(x) cannot answer differently.
//
// Every conversion here answers null rather than raising on input it cannot
// read, which is what makes try_cast an alias of cast in this engine rather
// than a second implementation.
var castTargets = map[string]string{
	"string":    "string",
	"boolean":   "boolean",
	"bool":      "boolean",
	"int":       "int",
	"integer":   "int",
	"bigint":    "bigint",
	"long":      "bigint",
	"double":    "double",
	"float":     "float",
	"decimal":   "decimal",
	"date":      "to_date",
	"timestamp": "to_timestamp",
}

// CastTargetKind reports the kind a cast to typeName produces.
//
// This exists because a cast's result type is its argument, not its name. The
// registry records one kind per function, which is right for every other
// function and wrong for this one: registered as a string function, cast would
// have every target reported as a string, so a document casting to bigint got
// an integer value in a column the schema called a string.
func CastTargetKind(typeName string) (frame.Kind, bool) {
	target, ok := castTargets[typeName]
	if !ok {
		return frame.KindString, false
	}
	return registry[target].kind, true
}
