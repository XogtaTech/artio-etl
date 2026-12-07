package maintain

import (
	"context"
	"fmt"
	"strings"
	"time"

	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"
)

// Report is the outcome of one maintenance pass over one table.
type Report struct {
	Table      string         `json:"table"`
	Compact    *CompactReport `json:"compact,omitempty"`
	Expire     *ExpireReport  `json:"expire,omitempty"`
	DurationMs int64          `json:"durationMs"`
}

// Run compacts and then expires, either or both. Compaction goes first so that
// the files it replaced are already unreferenced by the newest snapshot when
// expiry decides what only old snapshots keep alive.
func Run(ctx context.Context, cat icecatalog.Catalog, ident icetable.Identifier, compact, expire bool, o Options) (*Report, error) {
	start := time.Now()
	rep := &Report{Table: strings.Join(ident, ".")}
	defer func() { rep.DurationMs = time.Since(start).Milliseconds() }()
	if compact {
		c, err := Compact(ctx, cat, ident, o)
		rep.Compact = c
		if err != nil {
			return rep, err
		}
	}
	if expire {
		e, err := Expire(ctx, cat, ident, o)
		rep.Expire = e
		if err != nil {
			return rep, err
		}
	}
	return rep, nil
}

// Summary is the report in a few lines for a person.
func (r *Report) Summary() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s", r.Table)
	if c := r.Compact; c != nil {
		verb := "compacted"
		if c.DryRun {
			verb = "would compact"
		}
		if c.Nothing {
			fmt.Fprintf(&b, "\n  compact: nothing to do (%d data files, %d delete files)", c.DataFilesBefore, c.DeleteFilesBefore)
		} else {
			fmt.Fprintf(&b, "\n  %s: data files %d -> %d, delete files %d -> %d (%d removed), %s rewritten (%s read), %d attempt(s), %d conflict(s), %dms",
				verb, c.DataFilesBefore, c.DataFilesAfter, c.DeleteFilesBefore, c.DeleteFilesAfter, c.DeleteFilesRemoved,
				bytesString(c.BytesWritten), bytesString(c.BytesRead), c.Attempts, c.Conflicts, c.DurationMs)
		}
	}
	if e := r.Expire; e != nil {
		verb := "expired"
		if e.DryRun {
			verb = "would expire"
		}
		fmt.Fprintf(&b, "\n  %s: %d of %d snapshots, %d data files, %d delete files, %d manifests, %d manifest lists, %s freed, %dms",
			verb, e.SnapshotsExpired, e.SnapshotsBefore, e.DataFilesDeleted, e.DeleteFilesDeleted, e.ManifestsDeleted, e.ManifestListsDeleted,
			bytesString(e.BytesFreed), e.DurationMs)
	}
	fmt.Fprintf(&b, "\n  total: %dms", r.DurationMs)
	return b.String()
}

func bytesString(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.2f GiB", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.2f MiB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1f KiB", float64(n)/(1<<10))
	}
	return fmt.Sprintf("%d B", n)
}
