package targets

import (
	"strings"
	"testing"
)

var (
	v1 = TargetCapability{FormatVersion: 1}
	v2 = TargetCapability{FormatVersion: 2}
	v3 = TargetCapability{FormatVersion: 3}
)

// A load spec that says nothing about encoding must still write, and must get
// the safe default rather than an error about a field it never set.
func TestAnUnsetStrategyMeansAuto(t *testing.T) {
	for _, cap := range []TargetCapability{v1, v2} {
		unset, err := SelectEncoding("", cap)
		if err != nil {
			t.Fatalf("v%d: %v", cap.FormatVersion, err)
		}
		auto, err := SelectEncoding(EncodingAuto, cap)
		if err != nil {
			t.Fatalf("v%d: %v", cap.FormatVersion, err)
		}
		if unset != auto {
			t.Fatalf("v%d: unset gave %q, auto gave %q", cap.FormatVersion, unset, auto)
		}
	}
}

// Copy-on-write is the default at every format version, including the ones
// that could hold delete files. A table that takes one merge-on-read snapshot
// can no longer be replicated into a catalog that requires format version 3
// for deletes, and the refusal is of the whole table, so the cheap write is
// opt-in and never arrives by default.
func TestAutoIsCopyOnWriteAtEveryFormatVersion(t *testing.T) {
	for _, cap := range []TargetCapability{v1, v2, v3} {
		got, err := SelectEncoding(EncodingAuto, cap)
		if err != nil {
			t.Fatal(err)
		}
		if got != CopyOnWrite {
			t.Fatalf("v%d auto = %q, want copy-on-write", cap.FormatVersion, got)
		}
	}
}

// Merge-on-read is still reachable: it is a choice, not a default.
func TestMergeOnReadIsStillAvailableWhenAskedFor(t *testing.T) {
	for _, cap := range []TargetCapability{v2, v3} {
		got, err := SelectEncoding(EncodingMergeOnRead, cap)
		if err != nil {
			t.Fatal(err)
		}
		if got != MergeOnRead {
			t.Fatalf("v%d merge-on-read = %q", cap.FormatVersion, got)
		}
	}
}

// Copy-on-write is the floor: it holds on every format version, so pinning it
// can never fail for lack of support.
func TestCopyOnWriteIsAvailableAtEveryFormatVersion(t *testing.T) {
	for _, cap := range []TargetCapability{v1, v2, v3} {
		got, err := SelectEncoding(EncodingCopyOnWrite, cap)
		if err != nil {
			t.Fatalf("v%d: %v", cap.FormatVersion, err)
		}
		if got != CopyOnWrite {
			t.Fatalf("v%d = %q", cap.FormatVersion, got)
		}
	}
}

// Detection narrows toward safety but must never silently widen: an explicit
// merge-on-read on a v1 table is refused, because copy-on-write would rewrite
// matched files and an operator who asked for the cheap encoding is planning
// around its cost, not just its name.
func TestAnExplicitMergeOnReadIsRefusedNotDowngraded(t *testing.T) {
	got, err := SelectEncoding(EncodingMergeOnRead, v1)
	if err == nil {
		t.Fatalf("merge-on-read on v1 must be refused, got %q", got)
	}
	for _, want := range []string{"UNSUPPORTED_MERGE_ENCODING", "v1", "copy-on-write"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q missing %q", err, want)
		}
	}
}

func TestMergeOnReadIsHonouredWhereSupported(t *testing.T) {
	got, err := SelectEncoding(EncodingMergeOnRead, v2)
	if err != nil {
		t.Fatal(err)
	}
	if got != MergeOnRead {
		t.Fatalf("= %q", got)
	}
}

// A misspelled strategy must name the alternatives rather than falling through
// to a default, which would apply an encoding the document did not ask for.
func TestAnUnknownStrategyIsRefusedAndNamesTheAlternatives(t *testing.T) {
	_, err := SelectEncoding("mor", v2)
	if err == nil {
		t.Fatal(`"mor" must be refused; the spelling is "merge-on-read"`)
	}
	for _, want := range []string{"UNSUPPORTED_MERGE_ENCODING", "auto", "merge-on-read"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q missing %q", err, want)
		}
	}
}

func TestFormatVersionDecidesDeleteFileSupport(t *testing.T) {
	if v1.SupportsDeleteFiles() {
		t.Fatal("v1 cannot hold delete files")
	}
	if !v2.SupportsDeleteFiles() || !v3.SupportsDeleteFiles() {
		t.Fatal("v2 and later can hold delete files")
	}
}
