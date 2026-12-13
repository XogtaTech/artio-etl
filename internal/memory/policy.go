package memory

import "fmt"

// What the engine does when it finds it cannot honour the budget.
//
// It used to do one thing: carry on, and record afterwards that it had gone
// over. That is worth having — it replaced an engine that went over silently —
// but it is a measurement and not a bound, and the difference matters at
// exactly the moment the budget was declared for. An operator who says
// `--memory 2g` on a machine shared with four databases is not asking to be
// told, after the host started swapping, that the run used six.
//
// So a run that declares a budget now gets one of three outcomes, and never a
// fourth:
//
//   - it completes inside the budget;
//   - it spills, and completes inside the budget more slowly;
//   - it refuses, before holding the memory where the engine can see the
//     figure in advance, and stops the run either way.
//
// A run that declares no budget is unaffected. Nothing is guessed: with no
// ceiling stated there is nothing to enforce, and inventing one would either
// be too small for a real workload or too large to mean anything.

// Policy is what to do when the budget cannot be honoured.
type Policy int

const (
	// Refuse stops the run rather than exceeding the budget. This is the zero
	// value, so a caller that states a ceiling gets it enforced without having
	// to ask twice.
	Refuse Policy = iota

	// Permit continues and records the excess, which is what the engine did
	// before there was a choice. It stays reachable because some workloads are
	// worth finishing over budget on a machine with room, but it has to be
	// asked for: exceeding a stated ceiling should be a decision somebody
	// made, not a default nobody noticed.
	Permit
)

func (p Policy) String() string {
	if p == Permit {
		return "permit"
	}

	return "refuse"
}

// Refuses reports whether holding n bytes should stop the run.
func (b Budget) Refuses(n int64) bool { return b.Policy == Refuse && b.Exceeds(n) }

// Exceeded is the refusal, and says enough to act on.
//
// The shape matters more than the number. "Held 4.1 GiB against 2 GiB" tells an
// operator that something was too big; "a single join key carries most of the
// build side" tells them which of four different problems they have, and the
// remedy differs for each — more memory helps a fan-out and does nothing for a
// row that is bigger than the budget by itself.
type Exceeded struct {
	// Shape is which of the hostile shapes this is, in the vocabulary
	// docs/SUPPORTED.md uses.
	Shape string
	// Where names the operator that could not stay inside the budget.
	Where string
	// Held is what it would have had to hold; Budget is the ceiling.
	Held, Budget int64
	// Remedy is what would let the same run succeed.
	Remedy string
}

func (e *Exceeded) Error() string {
	msg := fmt.Sprintf("MEMORY_BUDGET_EXCEEDED: %s would hold %s against a budget of %s (%s)",
		e.Where, FormatSize(e.Held), FormatSize(e.Budget), e.Shape)
	if e.Remedy != "" {
		msg += ". " + e.Remedy
	}

	return msg
}

// Refuse builds the refusal for a budget that cannot be met.
func (b Budget) Refusal(shape, where string, held int64, remedy string) error {
	return &Exceeded{
		Shape: shape, Where: where, Held: held, Budget: b.Allocated, Remedy: remedy,
	}
}

// The shapes, named once so the engine, the refusal and docs/SUPPORTED.md say
// the same words.
const (
	ShapeSkew          = "skew: one join key carries most of the build side"
	ShapeFanOut        = "fan-out: the result is larger than the budget"
	ShapeOversizeRow   = "an oversized row: one value exceeds the budget by itself"
	ShapeOversizeBatch = "an oversized batch: one batch exceeds the budget by itself"
	ShapeSlowConsume   = "a slow consumer: rows arrive faster than the destination takes them"
)
