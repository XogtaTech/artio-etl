package runner

import (
	"testing"
	"time"

	"github.com/xogtatech/snook-etl/internal/contract"
	"github.com/xogtatech/snook-etl/internal/transforms"
)

// current_timestamp is the instant the run began, not the instant the process
// did: each Run pins the clock, so two runs back to back disagree about "now"
// and one run never does.
func TestRunPinsTheClockFunctionsToTheRunStart(t *testing.T) {
	transforms.SetRunStart(time.Unix(0, 0))
	stamp := func() time.Time {
		before := time.Now().UTC().Add(-time.Microsecond)
		res, _ := Run(&contract.Document{}, Options{})
		after := time.Now().UTC()
		got := transforms.RunStart()
		if got.Before(before) || got.After(after) {
			t.Fatalf("RunStart %v is outside the run [%v, %v]", got, before, after)
		}
		started, err := time.Parse("2006-01-02T15:04:05.000Z", res.StartedAt)
		if err != nil {
			t.Fatalf("StartedAt %q: %v", res.StartedAt, err)
		}
		if d := got.Sub(started); d < -time.Millisecond || d > time.Millisecond {
			t.Errorf("RunStart %v and StartedAt %v are not the same instant", got, started)
		}
		return got
	}
	first := stamp()
	time.Sleep(2 * time.Millisecond)
	if second := stamp(); !second.After(first) {
		t.Errorf("a second run saw the first run's instant: %v then %v", first, second)
	}
}
