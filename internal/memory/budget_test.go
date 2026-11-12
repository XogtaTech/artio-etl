package memory

import (
	"strings"
	"testing"

	"github.com/xogtatech/snook-etl/internal/frame"
)

func TestParseSizeReadsBothConventions(t *testing.T) {
	cases := []struct {
		in   string
		want int64
	}{
		{"1024", 1024},
		{"1B", 1},
		{"1KiB", 1 << 10},
		{"1MiB", 1 << 20},
		{"4GiB", 4 << 30},
		{"1TiB", 1 << 40},
		// The decimal units are genuinely different numbers, not synonyms.
		{"1KB", 1000},
		{"1MB", 1000 * 1000},
		{"1GB", 1000 * 1000 * 1000},
		// A bare letter is binary, matching -Xmx and spark.executor.memory.
		{"2G", 2 << 30},
		{"512M", 512 << 20},
		// Case and surrounding space are an operator's, not a parser's, concern.
		{"  8g  ", 8 << 30},
		{"1.5GiB", 1610612736},
	}
	for _, c := range cases {
		got, err := ParseSize(c.in)
		if err != nil {
			t.Errorf("ParseSize(%q): %v", c.in, err)
			continue
		}
		if got != c.want {
			t.Errorf("ParseSize(%q) = %d, want %d", c.in, got, c.want)
		}
	}
}

func TestParseSizeRefusesWhatItCannotRead(t *testing.T) {
	for _, in := range []string{"", "   ", "GiB", "-4GiB", "lots", "4 giga", "4GiBB"} {
		if got, err := ParseSize(in); err == nil {
			t.Errorf("ParseSize(%q) = %d, expected a refusal", in, got)
		}
	}
}

// ParseFloat reads "inf" happily, and an int64 conversion of it is
// implementation-defined — often negative. Since a non-positive budget means
// *unbounded*, a typo like `--memory infb` would silently switch the ceiling
// off rather than fail the run. The same arithmetic lets "1e9TiB" overflow.
func TestParseSizeRefusesInfinityAndOverflow(t *testing.T) {
	for _, in := range []string{"infb", "infGiB", "INFB", "1e9TiB", "1e19B"} {
		if got, err := ParseSize(in); err == nil {
			t.Errorf("ParseSize(%q) = %d, expected a refusal; this value would have corrupted the budget", in, got)
		}
	}
}

// The rule the caller stated: allocated must not exceed available.
func TestResolveRefusesMoreThanTheHostHas(t *testing.T) {
	avail := Available()
	if avail <= 0 {
		t.Skip("host memory is not readable on this platform")
	}
	if _, err := Resolve("1024TiB", ""); err == nil {
		t.Fatal("expected a refusal for an allocation larger than the host")
	} else if !strings.Contains(err.Error(), "MEMORY_OVER_AVAILABLE") {
		t.Fatalf("expected MEMORY_OVER_AVAILABLE, got %v", err)
	}

	// And the boundary is allowed: asking for exactly the machine is a strange
	// choice but not an incoherent one, and refusing it would make the check
	// about taste rather than arithmetic.
	if _, err := Resolve(FormatSize(avail), ""); err != nil {
		t.Fatalf("allocating exactly the host total was refused: %v", err)
	}
}

func TestResolveTreatsAnEmptyRequestAsUnbounded(t *testing.T) {
	b, err := Resolve("", "")
	if err != nil {
		t.Fatal(err)
	}
	if !b.Unbounded() {
		t.Fatal("no --memory should mean no ceiling")
	}
	if b.Exceeds(1 << 60) {
		t.Fatal("an unbounded budget cannot be exceeded")
	}
}

func TestSizeOfRowCountsStringContents(t *testing.T) {
	short := []frame.Value{frame.Str("a"), frame.Int(1)}
	long := []frame.Value{frame.Str(strings.Repeat("a", 1000)), frame.Int(1)}

	if SizeOfRow(long)-SizeOfRow(short) != 999 {
		t.Fatalf("a 999-byte longer string changed the estimate by %d",
			SizeOfRow(long)-SizeOfRow(short))
	}
}

// Sampling must not change the answer's order of magnitude, which is all the
// partition count needs from it.
func TestSizeOfRowsSamplesLargeInputsCloseEnough(t *testing.T) {
	rows := make([][]frame.Value, 100_000)
	for i := range rows {
		rows[i] = []frame.Value{frame.Str("abcdefghij"), frame.Int(int64(i))}
	}
	estimated := SizeOfRows(rows)

	var exact int64
	for _, r := range rows {
		exact += SizeOfRow(r)
	}
	if estimated != exact {
		t.Fatalf("uniform rows should sample exactly: got %d, want %d", estimated, exact)
	}
}

func TestDefaultGCPercentFollowsMemory(t *testing.T) {
	const gib = 1 << 30
	for _, c := range []struct {
		avail int64
		want  int
	}{{0, 100}, {16 * gib, 100}, {32 * gib, 200}, {64 * gib, 200}, {128 * gib, 200}, {755 * gib, 200}} {
		if got := DefaultGCPercent(c.avail); got != c.want {
			t.Errorf("DefaultGCPercent(%d GiB) = %d, want %d", c.avail/gib, got, c.want)
		}
	}
}
