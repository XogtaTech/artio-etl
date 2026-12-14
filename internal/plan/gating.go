package plan

import (
	"github.com/xogtatech/artio-etl/internal/quality"
)

// GateStreams reports whether a block's gate can run as a stage of the stream.
//
// Quarantine is the policy whose answer for each row does not depend on the
// rest: a passing row continues, a failing row is written aside. Under warn
// and fail every row continues or none does, and which of the two is not known
// until the last row has been counted, so those hold the frame as before. A
// rule that needs the whole column (unique) or reports errors by whole-frame
// row number (a row expression) is left to quality.Apply too.
// StreamGates is the benchmark harness's switch, like execute.StreamAggregates.
var StreamGates = true

func GateStreams(spec *quality.Spec) bool {
	return StreamGates && spec != nil && spec.OnFailure == "quarantine" && quality.Streamable(spec)
}
