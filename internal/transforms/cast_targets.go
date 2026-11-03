package transforms

import "github.com/xogtatech/snook-etl/internal/frame"

// CastTargetKind reports the kind a cast to typeName produces.
//
// This exists because a cast's result type is its argument, not its name. The
// registry records one kind per function, which is right for every other
// function and wrong for this one: registered as a string function, cast would
// have every target reported as a string, so a document casting to bigint got
// an integer value in a column the schema called a string. The spellings are
// Spark's, decimal(p,s) included; see parseCastTarget.
func CastTargetKind(typeName string) (frame.Kind, bool) {
	t, ok := parseCastTarget(typeName)
	if !ok {
		return frame.KindString, false
	}
	return t.kind, true
}
