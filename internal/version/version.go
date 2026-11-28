// Package version is what this binary says it is.
//
// The same job as artio-obs/version on the ingestion side, kept separate
// because artio-etl is its own module with its own release cadence and taking
// a dependency across that line to carry one string would be the tail wagging
// the dog. Both are stamped by the installer that builds them.
package version

import (
	"fmt"
	"runtime/debug"
)

// Version is set at link time:
//
//	-ldflags "-X github.com/xogtatech/artio-etl/internal/version.Version=v1.0.0"
var Version = "dev"

// Revision is the source revision, stamped the same way; empty falls back to
// what the toolchain recorded.
var Revision = ""

// String is what -version prints.
func String(tool string) string {
	rev, dirty := Revision, ""
	if rev == "" {
		if info, ok := debug.ReadBuildInfo(); ok {
			for _, s := range info.Settings {
				switch s.Key {
				case "vcs.revision":
					rev = s.Value
				case "vcs.modified":
					if s.Value == "true" {
						dirty = " (modified)"
					}
				}
			}
		}
	}
	if len(rev) > 12 {
		rev = rev[:12]
	}
	if rev == "" {
		return fmt.Sprintf("%s %s", tool, Version)
	}

	return fmt.Sprintf("%s %s (%s)%s", tool, Version, rev, dirty)
}
