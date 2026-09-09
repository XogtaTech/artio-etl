// Package envelope states what this engine supports, in the form the engine
// can be checked against.
//
// The claim a platform makes about itself is usually prose, and prose drifts
// away from code silently. Everything here is derived from the executing code
// or checked against it, so the statement and the behaviour cannot disagree
// for long: the operations come from the function and aggregate registries the
// planner actually resolves against, the decimal bound is the constant the
// arithmetic actually overflows at, the providers come from the capability
// table the loader actually consults, and docs/SUPPORTED.md is rendered from
// this package rather than written beside it.
//
// The second thing this records is how each boundary is held, which is not the
// same question as where it is. A boundary that is refused before a row is
// read is a bound. A boundary that is noticed afterwards and written into a
// report is a measurement — useful, and not the same promise. Saying which is
// which is the difference between a support envelope and a wish; the entries
// below say so per dimension, and the ones that are only measured name what
// would have to be built to make them bounds.
package envelope

import (
	"fmt"
	"sort"

	"github.com/XogtaTech/snook-catalog"
	"github.com/xogtatech/snook-etl/internal/aggregate"
	"github.com/xogtatech/snook-etl/internal/decimal"
	"github.com/xogtatech/snook-etl/internal/transforms"
)

// Enforcement is how a boundary is held.
type Enforcement int

const (
	// Refused: a pipeline outside this boundary is rejected before any data is
	// read. The boundary is a bound.
	Refused Enforcement = iota

	// Detected: a pipeline outside this boundary runs, and the run reports
	// afterwards that it was outside. This is a measurement, not a bound. Each
	// entry carrying it names what is missing to make it one.
	Detected
)

func (e Enforcement) String() string {
	if e == Refused {
		return "refused"
	}

	return "detected"
}

// A Boundary is one edge of the envelope: what is inside it, what happens
// outside it, and how that is held.
type Boundary struct {
	// Dimension groups boundaries into the four things a buyer asks about.
	Dimension string
	// Name identifies this boundary within its dimension.
	Name string
	// Inside is what is supported.
	Inside string
	// Outside is what happens to a pipeline that exceeds it.
	Outside string
	// How the boundary is held.
	How Enforcement
	// Missing names what would have to exist for a Detected boundary to
	// become a Refused one. Empty for boundaries that are already bounds.
	Missing string
}

// Dimensions, in the order SUPPORTED.md presents them.
const (
	DimOperations = "operations"
	DimNumbers    = "numeric precision"
	DimProviders  = "providers"
	DimWorkload   = "workload shapes"
)

// Boundaries is the whole envelope, derived where it can be derived and
// declared where it cannot.
func Boundaries() []Boundary {
	out := []Boundary{
		{
			Dimension: DimOperations,
			Name:      "scalar functions",
			Inside: fmt.Sprintf("%d functions, resolved through the same registry the planner uses",
				len(transforms.Names())),
			Outside: "a function this engine does not implement is refused at plan time, naming " +
				"what was available instead",
			How: Refused,
		},
		{
			Dimension: DimOperations,
			Name:      "window functions",
			Inside: fmt.Sprintf("%d: the ranking family, the navigational three, and ntile",
				len(transforms.WindowNames())),
			Outside: "a window function outside that set is refused at plan time",
			How:     Refused,
		},
		{
			Dimension: DimOperations,
			Name:      "aggregates",
			Inside: fmt.Sprintf("%d aggregates, the scalar-compatible slice of Spark's list plus "+
				"the two collectors", len(aggregate.Supported)),
			Outside: "the regression, covariance and histogram families are refused rather than " +
				"approximated: they read two columns where a Spec names one",
			How: Refused,
		},
		{
			Dimension: DimNumbers,
			Name:      "exact decimals",
			Inside: fmt.Sprintf("decimal(p,s) to %d significant digits, held as an unscaled int64 "+
				"and a scale", decimal.MaxPrecision),
			Outside: "a wider decimal is refused rather than rounded, at the point the type is " +
				"resolved",
			How: Refused,
		},
		{
			Dimension: DimNumbers,
			Name:      "approximate numbers",
			Inside:    "float32 and float64 execute, and are never used to carry an exact decimal",
			Outside: "a target declaring the exact-numbers guarantee refuses an approximate " +
				"column before a row is read",
			How: Refused,
		},
	}
	out = append(out, providerBoundaries()...)

	return append(out, workloadBoundaries()...)
}

// providerBoundaries reads the capability table rather than restating it, so a
// provider whose support changes changes here too.
func providerBoundaries() []Boundary {
	var out []Boundary
	for _, c := range catalog.Capabilities() {
		restricted := catalog.Restricted(c)
		if len(restricted) == 0 {
			continue
		}
		sort.Strings(restricted)
		out = append(out, Boundary{
			Dimension: DimProviders,
			Name:      string(c),
			Inside:    "the providers whose capability table entry says this is available",
			Outside: fmt.Sprintf("refused for %v, which cannot hold such a table; the refusal "+
				"names the provider and why", restricted),
			How: Refused,
		})
	}

	return out
}

// workloadBoundaries are the four hostile shapes.
//
// Three of the four are measured rather than bounded today, and each says what
// is missing. This is the honest position: a join that exceeds its budget
// reports that it did, which is strictly better than the engine's older
// behaviour of reporting success while holding gigabytes, and strictly worse
// than not exceeding it.
func workloadBoundaries() []Boundary {
	return []Boundary{
		{
			Dimension: DimWorkload,
			Name:      "skew (a hot key)",
			Inside:    "a build side whose largest partition and its hash table fit the memory budget",
			Outside: "the join runs and reports that it held more than the budget: rows that are " +
				"genuinely equal hash to one partition, and re-partitioning cannot separate them",
			How: Detected,
			Missing: "a block-nested-loop pass over an oversized partition, which would keep the " +
				"budget at the cost of a scan per block",
		},
		{
			Dimension: DimWorkload,
			Name:      "fan-out (an exploding output)",
			Inside:    "a result that fits the memory budget",
			Outside: "the join runs and reports that it held more than the budget: partitioning " +
				"divides the hash table and not the result, so spilling would be slower for nothing",
			How:     Detected,
			Missing: "a streaming result the caller consumes as it is produced, rather than a frame",
		},
		{
			Dimension: DimWorkload,
			Name:      "an oversized row",
			Inside:    "a row whose cells each fit the memory budget",
			Outside:   "the join runs and reports that one cell alone exceeded the budget",
			How:       Detected,
			Missing:   "a declared maximum cell size, refused at read time rather than at join time",
		},
		{
			Dimension: DimWorkload,
			Name:      "a slow consumer",
			Inside:    "not characterised",
			Outside: "not characterised: nothing today bounds what accumulates when a destination " +
				"accepts rows more slowly than the source produces them",
			How: Detected,
			Missing: "a bounded queue between producer and consumer, and a declared behaviour when " +
				"it fills — block the producer, or refuse the run",
		},
	}
}

// Unbounded lists the boundaries that are measured rather than enforced.
//
// This exists so the shortfall is a value a test and a report can read, rather
// than something a reader has to notice in a table.
func Unbounded() []Boundary {
	var out []Boundary
	for _, b := range Boundaries() {
		if b.How == Detected {
			out = append(out, b)
		}
	}

	return out
}
