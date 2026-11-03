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
			Inside: fmt.Sprintf("%d: the ranking family, the navigational three, ntile, and sum, avg, count, min, max over a window",
				len(transforms.WindowNames())),
			Outside: "a window function outside that set is refused at plan time",
			How:     Refused,
		},
		{
			Dimension: DimOperations,
			Name:      "aggregates",
			Inside: fmt.Sprintf("%d aggregates (with their Spark aliases), the scalar-compatible "+
				"slice of Spark's list plus the collectors, DISTINCT, max_by/min_by, listagg, "+
				"try_sum/try_avg and corr/covar", len(aggregate.Supported)),
			Outside: "the regression family beyond corr and covariance, the histogram family and " +
				"WITHIN GROUP ordering are refused rather than approximated",
			How: Refused,
		},
		{
			Dimension: DimOperations,
			Name:      "generators",
			Inside: "explode, explode_outer, posexplode, posexplode_outer, inline and inline_outer " +
				"over one projected array or map column of a block (contract 1.7), with Spark's default " +
				"column names, aliases of Spark's arity, null and empty inputs producing no row (or one " +
				"row of nulls for the _outer forms), and the expansion streamed a batch at a time. " +
				"Filters on a generated column and the block limit apply after the expansion",
			Outside: "a generator over anything but an array or map (an array of structs for inline) is " +
				"DATATYPE_MISMATCH, an alias list of the wrong length is UDTF_ALIAS_NUMBER_MISMATCH, a " +
				"second generator in a block is MULTIPLE_GENERATORS, a generated name that is already " +
				"a column is DUPLICATE_COLUMN, and a window function in the same block is " +
				"GENERATOR_WITH_WINDOW (Spark computes it over the expanded rows; this engine does not yet)",
			How: Refused,
		},
		{
			Dimension: DimOperations,
			Name:      "filter expressions",
			Inside: "a strict subset of Spark SQL (ANSI mode): comparisons, arithmetic, AND/OR/NOT, IN, BETWEEN, " +
				"[NOT] LIKE with ESCAPE (a literal or a per-row pattern), [NOT] RLIKE/REGEXP, IS [NOT] DISTINCT FROM and <=> " +
				"(grouped as Spark groups them: `i = a IS DISTINCT FROM b` is `(i = a) IS DISTINCT FROM b`), " +
				"null tests, CASE, CAST to Spark's type names (VARCHAR(n) and CHAR(n) read as STRING, as in Spark), " +
				"string literals decoded as Spark's lexer decodes them (`'x\\y%'` is `'xy%'`), and registered scalar " +
				"functions. A document that runs here runs on Spark. RLIKE runs Java regular expressions " +
				"(pure-Go backtracking engine, with a translation that pins Java's meaning for `.`, `$`, `\\d \\w \\s`, " +
				"(?i), nested classes such as [[:alpha:]], \\p{Alpha}, lookahead and lookbehind, atomic groups, " +
				"possessive quantifiers and backreferences); a pattern outside that set is a typed error, never a " +
				"different answer",
			Outside: "anything Spark rejects is rejected with a typed error rather than answered: a bare NULL or " +
				"non-boolean filter, an IN list mixing literal types, a CAST to bare VARCHAR or another name Spark does not " +
				"accept, a boolean compared with a number (DATATYPE_MISMATCH), a LIKE escape before an ordinary character " +
				"(INVALID_FORMAT), division by zero (DIVIDE_BY_ZERO) and integer overflow (ARITHMETIC_OVERFLOW) at run time. " +
				"A filter subquery (IN (SELECT ...), EXISTS, ANY) is refused at compile time: in this contract it is " +
				"expressed as a semi join (keep rows with a match) or an anti join (keep rows without one) on the block. " +
				"Aggregates and window functions are refused at compile time. Java regular expressions the engine does not " +
				"spell are refused as UNSUPPORTED_FILTER: the inline flags (?m) (?d) (?u) (?U) (?x), the class intersection " +
				"&& and a negated class nested in a class, \\h \\v \\R \\X \\G \\cX, octal escapes, " +
				"\\p{Is...}/\\p{In...}/\\p{java...} names, a numbered backreference in a pattern that has named groups, " +
				"a backreference under (?i) or inside a lookbehind, and a quantifier on an anchor or lookaround. " +
				"RLIKE still differs from Spark in three ways: \\b and \\B treat non-ASCII letters as word characters " +
				"(JDK 17; JDK 19 and later treat only ASCII so), \\p{L}-style categories follow Go's Unicode tables rather " +
				"than the JDK's, and a pattern that backtracks without bound stops after 3 seconds with a typed REGEX_TIMEOUT",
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
	out = append(out, workloadBoundaries()...)

	return append(out, notYetBound()...)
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
			Outside: "refused after one partition is loaded and before it is probed, so the run " +
				"stops rather than holding it. Partitioning has already divided the build side " +
				"as far as it can — rows that share a key hash together — so a partition that " +
				"does not fit will not fit however many more there are",
			How: Refused,
		},
		{
			Dimension: DimWorkload,
			Name:      "fan-out, held (the resident join)",
			Inside:    "a result that fits the memory budget",
			Outside: "refused, and the result is never returned, written, or built on by the next " +
				"operator. Unlike skew this cannot be seen coming: the size of a result is not " +
				"known until the rows have matched, and partitioning divides the hash table " +
				"rather than the output, so the memory is held before the refusal",
			How: Refused,
		},
		{
			Dimension: DimWorkload,
			Name:      "fan-out, streamed (the sharded join a pipeline takes)",
			Inside: "any result size. Batches pass through to whoever is consuming them and " +
				"are never all resident, so the budget does not apply to the answer's size",
			Outside: "there is no outside for the result. What is bounded is the working set — " +
				"the shards held at once and the write buffers behind them — and exceeding " +
				"that is refused before the result is merged and handed out",
			How: Refused,
		},
		{
			Dimension: DimWorkload,
			Name:      "an oversized row",
			Inside:    "a row whose cells each fit the memory budget",
			Outside: "refused when a join holds it. Nothing divides one value, so no execution " +
				"strategy makes it fit",
			How: Refused,
		},
		{
			Dimension: DimWorkload,
			Name:      "a slow consumer",
			Inside: "any destination speed: the queue between a producer and each writer holds " +
				"two batches, and the producer blocks when it is full, so at most " +
				"writers x 3 batches are resident between them",
			Outside: "there is no outside. A slow destination slows the source down instead of " +
				"accumulating behind it — a bound by construction rather than one that has to " +
				"be measured",
			How: Refused,
		},
	}
}

// notYetBound are the limits that are stated but not enforced against the
// run's memory budget.
//
// These are not shapes with a boundary somewhere else; they are the parts of
// the four boundaries above that are held in the wrong unit. Keeping them here
// rather than in a comment means docs/SUPPORTED.md carries them and the gate
// notices when the list changes.
func notYetBound() []Boundary {
	return []Boundary{
		{
			Dimension: DimWorkload,
			Name:      "the size of a queued batch",
			Inside:    "a bounded number of batches between a producer and each writer",
			Outside: "the count is bounded and the bytes are not: how much writers x 3 batches " +
				"comes to depends on the batch size and the row width, and that product is " +
				"not checked against the budget",
			How:     Detected,
			Missing: "sizing the queue in bytes against the budget rather than in batches",
		},
		{
			Dimension: DimWorkload,
			Name:      "when an oversized row is caught",
			Inside:    "a row whose cells each fit the budget",
			Outside: "refused at the point a join holds the value, which is later than it could " +
				"be: the value was read, carried and partitioned first",
			How:     Detected,
			Missing: "a declared maximum cell size, refused at read time",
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
