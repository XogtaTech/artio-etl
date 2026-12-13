package runner

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/plan"

	"github.com/xogtatech/artio-etl/internal/execute"

	"github.com/xogtatech/artio-etl/internal/aggregate"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// ARTIO_NO_STREAM_AGG=1 and ARTIO_NO_STREAM_GATE=1 run grouping nodes and
// quality gates on the frame path, so a benchmark can measure the two in one
// session.
func init() {
	if os.Getenv("ARTIO_NO_STREAM_AGG") != "" {
		execute.StreamAggregates = false
	}
	if os.Getenv("ARTIO_NO_STREAM_GATE") != "" {
		plan.StreamGates = false
	}
}

// A batch the streaming aggregator refuses early (a column that holds cells
// of two kinds, or a date key that is not a midnight) is answered by the
// frame path over the same rows, filter included. Past retainBatches the
// rows are no longer held, so the refusal is a typed failure instead; see
// TestStreamAggregateRefusalPastFallbackFails.
func TestStreamAggregateFallsBackMidStream(t *testing.T) {
	for _, kind := range []string{"mixed", "date"} {
		fields := []frame.Field{{Name: "k", Kind: frame.KindString}, {Name: "v", Kind: frame.KindInt}}
		if kind == "date" {
			fields[0] = frame.Field{Name: "k", Kind: frame.KindDate}
		}
		var batches []*frame.Frame
		for b := 0; b < 5; b++ {
			f := frame.New(fields)
			for i := 0; i < 1000; i++ {
				key := frame.Str(fmt.Sprint("g", i%7))
				if kind == "date" {
					key = frame.Date(time.Date(2026, 1, 1+i%7, 0, 0, 0, 0, time.UTC))
					if b == 3 && i == 10 {
						key = frame.Time(time.Date(2026, 1, 2, 5, 0, 0, 0, time.UTC))
					}
				}
				val := frame.Int(int64(i + b))
				if kind == "mixed" && b == 3 && i == 10 {
					val = frame.Float(2.5) // widens the column
				}
				if err := f.Append([]frame.Value{key, val}); err != nil {
					t.Fatal(err)
				}
			}
			batches = append(batches, f)
		}
		stream := func(yield func(*frame.Frame, error) bool) {
			for _, b := range batches {
				if !yield(b, nil) {
					return
				}
			}
		}
		j := contract.Join{Name: "g", Filters: []string{"v >= 3"}, GroupBy: []string{"k"},
			Aggregates: []contract.Aggregate{{Column: "v", Fn: "sum", Alias: "s"}, {Column: "v", Fn: "count", Alias: "n"}}}
		gotStream, _, code, err := execute.StreamAggregate(stream, fields, j)
		if err != nil {
			t.Fatalf("%s: %s %v", kind, code, err)
		}
		got, err := frame.Collect(gotStream)
		if err != nil {
			t.Fatalf("%s: %v", kind, err)
		}
		all, _ := frame.Collect(stream)
		keep, _ := execute.FilterFunc(fields, j.Filters)
		kept, _ := keep(all)
		want, err := aggregate.ApplyWith(kept, j.GroupBy, []aggregate.Spec{
			execute.AggregateSpec(j.Aggregates[0]), execute.AggregateSpec(j.Aggregates[1])}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if got.NumRows() != want.NumRows() {
			t.Fatalf("%s: %d groups, want %d", kind, got.NumRows(), want.NumRows())
		}
		// The streamed groups come out a partition at a time, so rows are
		// matched by key rather than by position.
		rowOf := func(f *frame.Frame, r int) string {
			var sb strings.Builder
			for c := 0; c < f.NumCols(); c++ {
				sb.WriteString(f.At(r, c).String())
				sb.WriteByte('|')
			}
			return sb.String()
		}
		byKey := map[string]string{}
		for r := 0; r < got.NumRows(); r++ {
			byKey[got.At(r, 0).String()] = rowOf(got, r)
		}
		for r := 0; r < want.NumRows(); r++ {
			if g, ok := byKey[want.At(r, 0).String()]; !ok || g != rowOf(want, r) {
				t.Fatalf("%s: group %s: %s, want %s", kind, want.At(r, 0), g, rowOf(want, r))
			}
		}
	}
}

// A refusal after the recorder has let go cannot be answered, and says so
// rather than grouping a partial input.
func TestStreamAggregateRefusalPastFallbackFails(t *testing.T) {
	fields := []frame.Field{{Name: "k", Kind: frame.KindString}, {Name: "v", Kind: frame.KindInt}}
	stream := func(yield func(*frame.Frame, error) bool) {
		for b := 0; b < 40; b++ {
			f := frame.New(fields)
			for i := 0; i < 100; i++ {
				val := frame.Int(int64(i))
				if b == 30 && i == 5 {
					val = frame.Float(2.5)
				}
				if err := f.Append([]frame.Value{frame.Str(fmt.Sprint("g", i%7)), val}); err != nil {
					t.Fatal(err)
				}
			}
			if !yield(f, nil) {
				return
			}
		}
	}
	j := contract.Join{Name: "g", GroupBy: []string{"k"},
		Aggregates: []contract.Aggregate{{Column: "v", Fn: "sum", Alias: "s"}}}
	_, _, code, err := execute.StreamAggregate(stream, fields, j)
	if err == nil || code != "AGGREGATE_FAILED" || !errors.Is(err, aggregate.ErrNotStreamable) {
		t.Fatalf("want a typed AGGREGATE_FAILED wrapping ErrNotStreamable, got %q %v", code, err)
	}
}
