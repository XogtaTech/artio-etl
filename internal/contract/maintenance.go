package contract

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Maintenance is the table maintenance a resident cdc target asks for, run by
// `serve` between batches on the goroutine that writes the table.
//
//	"maintenance": {"compactEvery": "10m", "expireEvery": "1d", "retention": "7d", "keep": 3}
//
// Declaring it needs contract version 1.10.
type Maintenance struct {
	// CompactEvery is how often the table's small data files, and the data
	// files delete files apply to, are rewritten into files at the target size
	// and the delete files nothing applies to are removed: a duration ("10m") or
	// a number of the stream's commits ("50 commits"). Empty is never.
	CompactEvery string `json:"compactEvery,omitempty"`
	// ExpireEvery is how often snapshots older than Retention are expired and
	// the files only they referenced deleted. Empty is never.
	ExpireEvery string `json:"expireEvery,omitempty"`
	// Retention is how old a snapshot must be to be expired; empty is 7d.
	Retention string `json:"retention,omitempty"`
	// Keep is how many of the most recent snapshots expiry always leaves,
	// whatever their age; zero is 3. The current snapshot is always kept.
	Keep int `json:"keep,omitempty"`
	// TargetFileSize is the size a rewritten file aims for ("128MiB", the
	// default, or bytes).
	TargetFileSize string `json:"targetFileSize,omitempty"`
}

// versionBefore says whether contract version v is older than min. Versions are
// "major.minor" with a numeric minor, so "1.10" is newer than "1.9", which a
// string comparison gets backwards.
func versionBefore(v, min string) bool {
	vm, vn, vok := splitVersion(v)
	mm, mn, mok := splitVersion(min)
	if !vok || !mok {
		return v < min
	}
	if vm != mm {
		return vm < mm
	}
	return vn < mn
}

func splitVersion(v string) (major, minor int, ok bool) {
	a, b, found := strings.Cut(v, ".")
	if !found {
		return 0, 0, false
	}
	var err1, err2 error
	major, err1 = strconv.Atoi(a)
	minor, err2 = strconv.Atoi(b)
	return major, minor, err1 == nil && err2 == nil
}

// ParseDuration is time.ParseDuration plus days: "7d" is 168 hours, and "1d12h"
// is a day and a half. A retention is naturally stated in days and a standard
// duration has no such unit.
func ParseDuration(s string) (time.Duration, error) {
	orig := s
	s = strings.TrimSpace(s)
	bad := fmt.Errorf("INVALID_DURATION: %q is not a duration like 7d, 36h or 10m", orig)
	if s == "" {
		return 0, bad
	}
	var total time.Duration
	if i := strings.IndexByte(s, 'd'); i >= 0 {
		n, err := strconv.ParseFloat(s[:i], 64)
		if err != nil || n < 0 || i == 0 {
			return 0, bad
		}
		total = time.Duration(n * float64(24*time.Hour))
		s = s[i+1:]
	}
	if s != "" {
		d, err := time.ParseDuration(s)
		if err != nil || d < 0 {
			return 0, bad
		}
		total += d
	}
	return total, nil
}

// Every is how often something runs: after a time, or after a number of the
// stream's commits. Exactly one of the two is set.
type Every struct {
	Interval time.Duration
	Commits  int
}

// ParseEvery reads "10m", "1h", "2d" or "50 commits".
func ParseEvery(s string) (Every, error) {
	t := strings.TrimSpace(s)
	if f := strings.Fields(t); len(f) == 2 && (f[1] == "commits" || f[1] == "commit") {
		n, err := strconv.Atoi(f[0])
		if err != nil || n <= 0 {
			return Every{}, fmt.Errorf("INVALID_SCHEDULE: %q is not a positive number of commits", s)
		}
		return Every{Commits: n}, nil
	}
	d, err := ParseDuration(t)
	if err != nil || d <= 0 {
		return Every{}, fmt.Errorf("INVALID_SCHEDULE: %q is neither a duration like 10m nor a count like \"50 commits\"", s)
	}
	return Every{Interval: d}, nil
}

// ParseSize reads a byte count: "134217728", "128MiB", "64MB", "1GiB". MB and
// MiB both mean 2^20 here, as every file-size setting in the Iceberg world does.
func ParseSize(s string) (int64, error) {
	t := strings.ToLower(strings.TrimSpace(s))
	bad := fmt.Errorf("INVALID_SIZE: %q is not a size like 128MiB or 134217728", s)
	mult := int64(1)
	for _, u := range []struct {
		suffix string
		mult   int64
	}{{"kib", 1 << 10}, {"mib", 1 << 20}, {"gib", 1 << 30}, {"kb", 1 << 10}, {"mb", 1 << 20}, {"gb", 1 << 30}, {"b", 1}} {
		if strings.HasSuffix(t, u.suffix) {
			t, mult = strings.TrimSpace(strings.TrimSuffix(t, u.suffix)), u.mult
			break
		}
	}
	n, err := strconv.ParseFloat(t, 64)
	if err != nil || n <= 0 {
		return 0, bad
	}
	return int64(n * float64(mult)), nil
}

// validate checks a target's maintenance block. A cdc block is the only thing
// that runs resident, which is the only thing there is to run maintenance
// between.
func (m *Maintenance) validate(ptr, version string, isCDC bool) error {
	if m == nil {
		return nil
	}
	if versionBefore(version, "1.10") {
		return errAt("UNDECLARED_FEATURE", ptr, "target maintenance needs version 1.10; this document declares %s", version)
	}
	if !isCDC {
		return errAt("MAINTENANCE_NEEDS_CDC", ptr, "maintenance runs between the batches of a resident cdc stream; this target is not fed by one. Run `snook-etl maintain` for any other table")
	}
	if m.CompactEvery == "" && m.ExpireEvery == "" {
		return errAt("MAINTENANCE_EMPTY", ptr, "maintenance names neither compactEvery nor expireEvery, so it would never run")
	}
	for field, v := range map[string]string{"compactEvery": m.CompactEvery, "expireEvery": m.ExpireEvery} {
		if v == "" {
			continue
		}
		if _, err := ParseEvery(v); err != nil {
			return errAt("INVALID_SCHEDULE", ptr+"/"+field, "%v", err)
		}
	}
	if m.Retention != "" {
		if _, err := ParseDuration(m.Retention); err != nil {
			return errAt("INVALID_DURATION", ptr+"/retention", "%v", err)
		}
	}
	if m.Keep < 0 {
		return errAt("INVALID_KEEP", ptr+"/keep", "keep is how many snapshots expiry leaves, and cannot be negative")
	}
	if m.TargetFileSize != "" {
		if _, err := ParseSize(m.TargetFileSize); err != nil {
			return errAt("INVALID_SIZE", ptr+"/targetFileSize", "%v", err)
		}
	}
	return nil
}
