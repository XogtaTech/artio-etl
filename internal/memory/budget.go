// Package memory gives the engine a stated memory ceiling and the arithmetic to
// stay under it.
//
// The PySpark engine inherits a budget from the cluster: `spark.executor.memory`
// is declared, YARN enforces it, and a stage that needs more than it was given
// spills to disk rather than dying. A single Go process has none of that. Left
// alone it allocates until the host refuses, and on a machine shared with the
// Spark engine and four databases that refusal is what the operator notices
// first.
//
// So the budget is a parameter, not a discovery. The operator says how much of
// the machine this run may use, the engine measures what it is holding against
// that figure, and the operators that can spill do so before the number is
// reached. A run that would have exhausted the host instead gets slower, which
// is the trade the cluster engine already makes.
package memory

import (
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
)

// Budget is the memory ceiling for one run.
//
// Allocated of 0 means unbounded: every operator behaves exactly as it did
// before this package existed. That is the default because a bound that is
// guessed rather than stated would either be too small for a real run or too
// large to mean anything.
type Budget struct {
	// Allocated is the ceiling in bytes. 0 is unbounded.
	Allocated int64
	// Dir is where spill files are written. Empty means the OS temp dir.
	Dir string
	// Policy is what to do when the ceiling cannot be honoured. The zero
	// value refuses, so a stated ceiling is enforced without being asked for
	// twice. See policy.go.
	Policy Policy
}

// Unbounded reports whether this budget imposes any limit at all.
func (b Budget) Unbounded() bool { return b.Allocated <= 0 }

// Exceeds reports whether n bytes is over the ceiling.
func (b Budget) Exceeds(n int64) bool { return !b.Unbounded() && n > b.Allocated }

func (b Budget) String() string {
	if b.Unbounded() {
		return "unbounded"
	}
	return FormatSize(b.Allocated)
}

// units are ordered longest-suffix-first so "MiB" is matched before "B".
var units = []struct {
	suffix string
	scale  int64
}{
	{"KIB", 1 << 10}, {"MIB", 1 << 20}, {"GIB", 1 << 30}, {"TIB", 1 << 40},
	{"KB", 1000}, {"MB", 1000 * 1000}, {"GB", 1000 * 1000 * 1000},
	{"TB", 1000 * 1000 * 1000 * 1000},
	{"K", 1 << 10}, {"M", 1 << 20}, {"G", 1 << 30}, {"T", 1 << 40},
	{"B", 1},
}

// ParseSize reads a human-written size into bytes.
//
// Both conventions are accepted and they are not the same number: `MiB` is
// 2^20 and `MB` is 10^6, as the units themselves say. A bare `M` is binary,
// matching how `-Xmx` and `spark.executor.memory` are written, because that is
// the habit an operator arrives with.
func ParseSize(s string) (int64, error) {
	text := strings.ToUpper(strings.TrimSpace(s))
	if text == "" {
		return 0, fmt.Errorf("MEMORY_INVALID: empty size")
	}
	for _, u := range units {
		if !strings.HasSuffix(text, u.suffix) {
			continue
		}
		digits := strings.TrimSpace(strings.TrimSuffix(text, u.suffix))
		if digits == "" {
			return 0, fmt.Errorf("MEMORY_INVALID: %q has a unit but no number", s)
		}
		n, err := strconv.ParseFloat(digits, 64)
		if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
			return 0, fmt.Errorf("MEMORY_INVALID: %q is not a size", s)
		}
		if n < 0 {
			return 0, fmt.Errorf("MEMORY_INVALID: %q is negative", s)
		}
		// An overflowed conversion would land on an arbitrary bit pattern,
		// often negative — and since a non-positive budget means unbounded,
		// "1e9TiB" would silently switch the ceiling *off* rather than fail.
		// Check the product before making it.
		if max := float64(math.MaxInt64); n > max/float64(u.scale) {
			return 0, fmt.Errorf("MEMORY_INVALID: %q is larger than this engine can address", s)
		}
		return int64(n * float64(u.scale)), nil
	}
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("MEMORY_INVALID: %q is not a size", s)
	}
	if n < 0 {
		return 0, fmt.Errorf("MEMORY_INVALID: %q is negative", s)
	}
	return n, nil
}

// FormatSize renders bytes the way ParseSize reads them.
func FormatSize(n int64) string {
	switch {
	case n >= 1<<40:
		return fmt.Sprintf("%.3gTiB", float64(n)/(1<<40))
	case n >= 1<<30:
		return fmt.Sprintf("%.3gGiB", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.3gMiB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.3gKiB", float64(n)/(1<<10))
	default:
		return fmt.Sprintf("%dB", n)
	}
}

// Resolve turns the operator's `--memory` string into a checked Budget.
//
// The rule the caller asked for is that allocated must not exceed available.
// Promising a run more memory than the host has is not a smaller version of a
// correct budget — it is the unbounded behaviour again, wearing a number, and
// it would spill later than never rather than sooner.
//
// When the host total cannot be read the check is skipped rather than guessed.
// An unknown total is not evidence that the request is too large, and refusing
// on it would make the flag unusable on any platform this does not implement.
func Resolve(size, dir string) (Budget, error) { return ResolveWithPolicy(size, dir, Refuse) }

// ResolveWithPolicy is Resolve plus what to do when the ceiling cannot be met.
func ResolveWithPolicy(size, dir string, policy Policy) (Budget, error) {
	// A named spill directory is made if it is not there: a pod's scratch
	// space starts empty, and a run that spills must not fail on the first
	// spill because nobody made the directory first.
	if dir = strings.TrimSpace(dir); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil { // #nosec G301 -- the operator's --spill-dir; each spill gets its own 0700 directory and 0600 files inside it (internal/spill)
			return Budget{}, fmt.Errorf("SPILL_DIR_UNAVAILABLE: %s: %v", dir, err)
		}
	}
	if strings.TrimSpace(size) == "" {
		return Budget{Dir: dir, Policy: policy}, nil
	}
	allocated, err := ParseSize(size)
	if err != nil {
		return Budget{}, err
	}
	if allocated == 0 {
		return Budget{Dir: dir, Policy: policy}, nil
	}
	if avail := Available(); avail > 0 && allocated > avail {
		// What this host has is reported rounded (7.75GiB), so asking for
		// exactly that can be a few MiB over the true figure. Refusing it
		// produced "7.75GiB exceeds the 7.75GiB this host has": an operator
		// who asked for what they were told was there means all of it.
		if FormatSize(allocated) == FormatSize(avail) {
			return Budget{Allocated: avail, Dir: dir, Policy: policy}, nil
		}
		return Budget{}, fmt.Errorf(
			"MEMORY_OVER_AVAILABLE: --memory %s exceeds the %s this host has; "+
				"allocate at most what is available",
			FormatSize(allocated), FormatSize(avail))
	}
	return Budget{Allocated: allocated, Dir: dir, Policy: policy}, nil
}
