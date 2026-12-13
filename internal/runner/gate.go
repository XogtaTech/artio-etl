package runner

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/quality"
	"github.com/xogtatech/artio-etl/internal/targets"
)

func violationList(vs []quality.Violation) string {
	parts := make([]string, len(vs))
	for i, v := range vs {
		parts[i] = v.String()
	}
	return strings.Join(parts, "; ")
}

// gateFailure tags a quality-gate error with the code its caller reports,
// because one gate can fail three different ways and each has its own name.
type gateFailure struct {
	code string
	err  error
}

func (e *gateFailure) Error() string { return e.err.Error() }
func (e *gateFailure) Unwrap() error { return e.err }

func failGate(res *Result, started time.Time, err error) (*Result, error) {
	code := "QUALITY_FAILED"
	var gf *gateFailure
	if errors.As(err, &gf) {
		code = gf.code
	}
	return fail(res, started, code, "", err)
}

// runQualityGate evaluates a spec against a whole frame — a block's or a
// target's — and enforces the spec's on-failure policy.
//
// The dead-letter is written first and always, whatever the policy. Even `fail`
// stops *after* the evidence has landed: a run that halts because a rule failed
// is exactly the run whose rejected rows someone needs to look at. A dry run
// evaluates every rule and reports every violation but writes nothing — "dry"
// would otherwise be a lie told only where rejected rows exist.
//
// It returns the rows that may continue downstream: everything under `warn`,
// only the passing rows under quarantine.
func runQualityGate(f *frame.Frame, spec *quality.Spec, node, runID string,
	started time.Time, opt targets.Options, ro Options, res *Result, dryRun bool,
) (*frame.Frame, error) {
	q, err := quality.Apply(f, spec, node, runID, started)
	if err != nil {
		return nil, &gateFailure{"QUALITY_FAILED", err}
	}
	res.Violations = append(res.Violations, q.Violations...)

	if q.Rejected.NumRows() > 0 && !dryRun {
		dl, err := newDeadLetterWriter(spec.DeadLetter, opt, ro).writeFrame(q.Rejected)
		if err != nil {
			return nil, &gateFailure{"WRITE_FAILED", err}
		}
		res.DeadLetter = append(res.DeadLetter, *dl)
	}

	switch spec.OnFailure {
	case "warn":
		// Everything continues; the violations are recorded on the result.
		return f, nil
	case "fail", "":
		if len(q.Violations) > 0 {
			return nil, &gateFailure{"QUALITY_VIOLATION",
				fmt.Errorf("%s: rejected rows are in %s",
					violationList(q.Violations), spec.DeadLetter.Table)}
		}
		return f, nil
	default: // quarantine
		return q.Passing, nil
	}
}
