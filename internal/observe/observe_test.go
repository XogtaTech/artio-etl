package observe

import (
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/runner"
	"github.com/xogtatech/artio-etl/internal/targets"
)

func TestExpositionIsAllGaugesWithOneTypeLineEach(t *testing.T) {
	res := &runner.Result{
		Pipeline: "customer_dim_scd2", RunID: "go-1", StartedAt: "2026-09-03T19:00:43Z", Duration: "121000", Status: "succeeded",
		Nodes: map[string]int{"df_profile": 10}, RowsRead: map[string]int64{"df_profile": 10},
		Targets: []targets.Written{{Table: "gold.customer_dim", Mode: "scd2", RowCount: 10}},
		Merges:  []targets.MergeResult{{Table: "customer_dim", RowsWritten: 10, RowsClosed: 4, RowsUnchanged: 1}},
	}
	text := Exposition(Gauges(res))
	for _, want := range []string{
		"# TYPE artio_etl_last_succeeded gauge\n",
		`artio_etl_last_succeeded{pipeline="customer_dim_scd2"} 1`,
		`artio_etl_last_duration_seconds{pipeline="customer_dim_scd2"} 121`,
		`artio_etl_last_rows_written{mode="scd2",pipeline="customer_dim_scd2",table="gold.customer_dim"} 10`,
		`artio_etl_last_merge_rows{outcome="closed",pipeline="customer_dim_scd2",table="customer_dim"} 4`,
		`artio_etl_info{pipeline="customer_dim_scd2",run_id="go-1",status="succeeded"} 1`,
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("missing %q in\n%s", want, text)
		}
	}
	if strings.Count(text, "# TYPE artio_etl_last_merge_rows gauge") != 1 {
		t.Fatalf("one TYPE line per name, got\n%s", text)
	}
	if strings.Contains(text, "counter") || strings.Contains(text, "histogram") {
		t.Fatal("everything pushed is a gauge")
	}
}

func TestFailedRunReportsZero(t *testing.T) {
	text := Exposition(Gauges(&runner.Result{Pipeline: "p", Status: "failed", Duration: "47000"}))
	if !strings.Contains(text, `artio_etl_last_succeeded{pipeline="p"} 0`) {
		t.Fatalf("got\n%s", text)
	}
}

func TestSkippedRecordsAreAGaugePerBlockAndAbsentWhenNone(t *testing.T) {
	res := &runner.Result{Pipeline: "p", Status: "succeeded",
		SkippedRecords: []runner.SkippedRecords{{Block: "df_txn", Count: 2, FirstRecord: 11, Reason: "bad digit"}}}
	text := Exposition(Gauges(res))
	if !strings.Contains(text, `artio_etl_last_rows_skipped{pipeline="p",source="df_txn"} 2`) {
		t.Fatalf("missing the skipped gauge in\n%s", text)
	}
	if strings.Contains(Exposition(Gauges(&runner.Result{Pipeline: "p"})), "rows_skipped") {
		t.Fatal("a run that skipped nothing pushed the gauge")
	}
}
