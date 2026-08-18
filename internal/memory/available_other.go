//go:build !darwin && !linux

package memory

// Available returns 0 on platforms this package does not measure, which
// `Resolve` reads as "unknown" and skips the check rather than refusing. The
// budget still applies; only the sanity check against the host is unavailable.
func Available() int64 { return 0 }
