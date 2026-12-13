package runner

import (
	"fmt"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/memory"
)

// A budget refusal is reported as MEMORY_BUDGET_EXCEEDED, not retryable,
// whichever stage's error carried it out of a stream.
func TestABudgetRefusalFailsTheRunAsMemoryBudgetExceeded(t *testing.T) {
	b := memory.Budget{Allocated: 1 << 20}
	refusal := b.Refusal(memory.ShapeOversizeRow, "block raw (row 1 read)", 2<<20, "")
	for _, code := range []string{"READ_FAILED", "WRITE_FAILED"} {
		res := &Result{}
		_, err := fail(res, time.Now(), code, "", fmt.Errorf("WRITE_FAILED: append: %w", refusal))
		if err == nil || res.Failure == nil {
			t.Fatalf("%s: no failure recorded", code)
		}
		if res.Failure.Code != "MEMORY_BUDGET_EXCEEDED" || res.Failure.Retryable {
			t.Fatalf("%s: failure = %+v", code, res.Failure)
		}
	}
	res := &Result{}
	fail(res, time.Now(), "READ_FAILED", "", fmt.Errorf("connection reset"))
	if res.Failure.Code != "READ_FAILED" || !res.Failure.Retryable {
		t.Fatalf("an ordinary read failure = %+v", res.Failure)
	}
}
