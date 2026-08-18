package sources

import (
	"strconv"
	"testing"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

func schema(cols int, kind frame.Kind) []frame.Field {
	f := make([]frame.Field, cols)
	for i := range f {
		f[i] = frame.Field{Name: "c" + strconv.Itoa(i), Kind: kind}
	}
	return f
}

// The batch is sized so that a wide table and a narrow one produce batches of
// roughly the same weight, which is the whole point of not counting rows.
func TestBatchRowsShrinkAsTheRowGrows(t *testing.T) {
	narrow := BatchRowsFor(schema(6, frame.KindInt))
	wide := BatchRowsFor(schema(333, frame.KindString))

	if narrow != MaxBatchRows {
		t.Errorf("a six-column row gave %d rows a batch, want the ceiling of %d",
			narrow, MaxBatchRows)
	}
	if wide >= narrow {
		t.Errorf("a 333-column row gave %d rows a batch, no fewer than the %d "+
			"a six-column row gets", wide, narrow)
	}

	// Whatever the schema, a batch stays within an order of magnitude of the
	// target — that is the property a row count cannot give.
	for _, cols := range []int{1, 6, 30, 100, 333, 2000} {
		for _, k := range []frame.Kind{frame.KindInt, frame.KindString} {
			fields := schema(cols, k)
			bytes := int64(BatchRowsFor(fields)) * frame.RowBytes(fields)
			if bytes > TargetBatchBytes*10 && BatchRowsFor(fields) > MinBatchRows {
				t.Errorf("%d columns of %v: a batch weighs %d against a target of %d",
					cols, k, bytes, TargetBatchBytes)
			}
		}
	}
}

// The bounds hold even for schemas at the extremes, because a batch of one row
// is all overhead and a batch of a million is the memory problem again.
func TestBatchRowsStayWithinBounds(t *testing.T) {
	for _, cols := range []int{0, 1, 10, 500, 5000} {
		got := BatchRowsFor(schema(cols, frame.KindString))
		if got < MinBatchRows || got > MaxBatchRows {
			t.Errorf("%d columns gave %d rows a batch, outside [%d, %d]",
				cols, got, MinBatchRows, MaxBatchRows)
		}
	}
}
