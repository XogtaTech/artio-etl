package oracle

import (
	"strings"
	"testing"

	"github.com/xogtatech/snook-etl/internal/cdc"
)

func lg(thread int, seq int64, first, next uint64) logFile {
	return logFile{Name: "/arch/t" + string(rune('0'+thread)) + "_" + string(rune('0'+seq%10)) + ".arc", Thread: thread, Sequence: seq, FirstSCN: first, NextSCN: next}
}

func TestPlanLogsPicksTheOverlap(t *testing.T) {
	logs := []logFile{lg(1, 10, 100, 200), lg(1, 11, 200, 300), lg(1, 12, 300, 400), lg(1, 13, 400, currentNext)}
	plan, err := planLogs(logs, 250, 450)
	if err != nil || len(plan) != 3 || plan[0].Sequence != 11 || plan[2].Sequence != 13 {
		t.Fatalf("%v %v", plan, err)
	}
	// A position at the exact start of a log, and one inside the current log.
	if plan, err = planLogs(logs, 400, 500); err != nil || len(plan) != 1 || plan[0].Sequence != 13 {
		t.Fatalf("%v %v", plan, err)
	}
	// Nothing between the ends is an empty plan, not an error.
	if plan, err = planLogs(nil, 1, 2); err != nil || len(plan) != 0 {
		t.Fatalf("%v %v", plan, err)
	}
}

func TestPlanLogsRefusesAPurgedStartAndAHole(t *testing.T) {
	logs := []logFile{lg(1, 12, 300, 400), lg(1, 13, 400, currentNext)}
	_, err := planLogs(logs, 250, 450)
	if cdc.CodeOf(err) != cdc.ErrPositionUnavailable || !strings.Contains(err.Error(), "SCN 250 is before the oldest redo log") || !strings.Contains(err.Error(), "sequence 12 starts at SCN 300") {
		t.Fatalf("purged: %v", err)
	}
	hole := []logFile{lg(1, 10, 100, 200), lg(1, 12, 300, 400), lg(1, 13, 400, currentNext)}
	_, err = planLogs(hole, 150, 450)
	if cdc.CodeOf(err) != cdc.ErrPositionUnavailable || !strings.Contains(err.Error(), "hole between sequence 10") {
		t.Fatalf("hole: %v", err)
	}
	// A hole in SCNs with consecutive sequences (a log from another incarnation).
	scn := []logFile{lg(1, 10, 100, 200), lg(1, 11, 250, 400)}
	if _, err = planLogs(scn, 150, 300); cdc.CodeOf(err) != cdc.ErrPositionUnavailable {
		t.Fatalf("scn gap: %v", err)
	}
	// A hole behind the position does not matter.
	if _, err = planLogs(hole, 300, 450); err != nil {
		t.Fatalf("behind the position: %v", err)
	}
}

func TestPlanLogsPerThread(t *testing.T) {
	// Two instances (RAC): each thread is judged on its own.
	logs := []logFile{lg(1, 10, 100, 300), lg(1, 11, 300, currentNext), lg(2, 20, 120, 280), lg(2, 21, 280, currentNext)}
	plan, err := planLogs(logs, 150, 400)
	if err != nil || len(plan) != 4 {
		t.Fatalf("%v %v", plan, err)
	}
	logs[2].FirstSCN = 200 // thread 2's oldest log starts after the position
	if _, err = planLogs(logs, 150, 400); cdc.CodeOf(err) != cdc.ErrPositionUnavailable || !strings.Contains(err.Error(), "thread 2") {
		t.Fatalf("thread 2 purged: %v", err)
	}
}

func TestOldestAvailable(t *testing.T) {
	if _, ok := oldestAvailable(nil); ok {
		t.Error("no logs")
	}
	if n, _ := oldestAvailable([]logFile{lg(1, 10, 100, 200), lg(1, 11, 200, 300)}); n != 100 {
		t.Errorf("oldest = %d", n)
	}
	if n, _ := oldestAvailable([]logFile{lg(1, 10, 100, 200), lg(2, 20, 150, 250)}); n != 150 {
		t.Errorf("a position must be inside every thread's logs: %d", n)
	}
}

func TestAddLogsBlock(t *testing.T) {
	got := addLogsBlock([]logFile{{Name: "/a/one.arc"}, {Name: "/a/it's.arc"}})
	want := "BEGIN\nDBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => '/a/one.arc', OPTIONS => DBMS_LOGMNR.NEW);\n" +
		"DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => '/a/it''s.arc', OPTIONS => DBMS_LOGMNR.ADDFILE);\nEND;"
	if got != want {
		t.Errorf("%s", got)
	}
}
