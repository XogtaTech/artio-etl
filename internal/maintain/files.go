// Package maintain keeps an Iceberg table cheap to read: it rewrites small
// data files and the data files a delete file applies to into fewer, larger
// ones that no delete applies to, removes the delete files that nothing can
// apply to any more, and expires old snapshots together with the files only
// they referenced.
//
// Why this exists. CDC writes merge-on-read: every batch appends data files
// plus an equality delete keyed on the merge keys. Nothing removes the delete
// files, so every reader pays to apply all of them, and the table's metadata
// grows without bound.
//
// What it does not do: orphan files. A file nobody's metadata references (a
// writer that crashed after writing and before committing) is not found by
// walking snapshots, only by listing the table's directory and subtracting, and
// that is a decision about how old "abandoned" is that this package does not
// make. docs/CDC.md says so.
package maintain

import (
	"context"
	"fmt"
	"reflect"
	"sort"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	iceio "github.com/xogtatech/artio-ingest/third_party/iceberg-go/io"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"
)

// fileRef is what planning, validation and expiry need to know about one data
// or delete file, taken from the manifest entry that makes it live.
type fileRef struct {
	Path       string
	Size       int64
	Records    int64
	SpecID     int32
	Partition  map[int]any
	Seq        int64 // data sequence number
	Content    iceberg.ManifestEntryContent
	Referenced string // the one data file a position delete or DV names, "" for none
	Puffin     bool   // a deletion vector
	File       iceberg.DataFile
}

func (f *fileRef) isEq() bool  { return f.Content == iceberg.EntryContentEqDeletes }
func (f *fileRef) isPos() bool { return f.Content == iceberg.EntryContentPosDeletes }

// live is the set of data and delete files a snapshot reads.
type live struct {
	SnapshotID int64
	Data       map[string]*fileRef
	Deletes    map[string]*fileRef
}

func refOf(e iceberg.ManifestEntry) *fileRef {
	df := e.DataFile()
	r := &fileRef{
		Path: df.FilePath(), Size: df.FileSizeBytes(), Records: df.Count(), SpecID: df.SpecID(),
		Partition: df.Partition(), Seq: e.DataSequenceNumber(), Content: df.ContentType(), File: df,
		Puffin: df.FileFormat() == iceberg.PuffinFile,
	}
	if p := df.ReferencedDataFile(); p != nil {
		r.Referenced = *p
	}
	return r
}

// loadLive reads every manifest of a snapshot and returns the files that are
// live in it: an entry marked deleted is a record of removal, not a file the
// snapshot reads. A file can appear in more than one manifest after manifests
// were merged, so entries are keyed by path.
func loadLive(ctx context.Context, fs iceio.IO, snap *icetable.Snapshot) (*live, error) {
	l := &live{Data: map[string]*fileRef{}, Deletes: map[string]*fileRef{}}
	if snap == nil {
		return l, nil
	}
	l.SnapshotID = snap.SnapshotID
	mans, err := snap.Manifests(ctx, fs)
	if err != nil {
		return nil, fmt.Errorf("MAINTENANCE_READ_FAILED: manifest list of snapshot %d: %w", snap.SnapshotID, err)
	}
	for _, m := range mans {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for e, err := range m.Entries(ctx, fs, true) {
			if err != nil {
				return nil, fmt.Errorf("MAINTENANCE_READ_FAILED: manifest %s: %w", m.FilePath(), err)
			}
			if e.Status() == iceberg.EntryStatusDELETED {
				continue
			}
			r := refOf(e)
			if r.Content == iceberg.EntryContentData {
				l.Data[r.Path] = r
			} else {
				l.Deletes[r.Path] = r
			}
		}
	}
	return l, nil
}

// overlaps says whether a delete file could apply to rows of a data file by
// location alone. It is deliberately the wide reading: an unpartitioned side
// applies to everything, and two partitioned sides under different specs are
// not compared at all, because deciding that two tuples under different specs
// are the same partition is exactly the guess that loses a delete.
func overlaps(a, b *fileRef) bool {
	if len(a.Partition) == 0 || len(b.Partition) == 0 {
		return true
	}
	if a.SpecID != b.SpecID {
		return true
	}
	return reflect.DeepEqual(a.Partition, b.Partition)
}

// deadDeletes are the delete files of l that no surviving data file can be
// affected by once the files in rewritten are gone. A delete file is dead when
// every data file it applies to has been rewritten:
//
//   - an equality delete applies to a data file in an overlapping partition
//     whose sequence number is lower than its own;
//   - a position delete applies to a data file in an overlapping partition
//     whose sequence number is lower than or equal to its own, or only to the one
//     file it names when it names one;
//   - a deletion vector applies to the one file it names.
//
// The rule is conservative on purpose (see overlaps). A delete file that is
// kept when it could have gone costs a little read work; one removed while it
// still applies resurrects rows.
func deadDeletes(l *live, rewritten map[string]bool) []*fileRef {
	var survivors []*fileRef
	for p, d := range l.Data {
		if !rewritten[p] {
			survivors = append(survivors, d)
		}
	}
	var dead []*fileRef
	for _, d := range l.Deletes {
		if !deleteApplies(d, survivors, l.Data, rewritten) {
			dead = append(dead, d)
		}
	}
	sort.Slice(dead, func(i, j int) bool { return dead[i].Path < dead[j].Path })
	return dead
}

// deleteApplies says whether d could still apply to any of the survivors.
func deleteApplies(d *fileRef, survivors []*fileRef, all map[string]*fileRef, rewritten map[string]bool) bool {
	if d.Referenced != "" {
		// Names its one data file: it applies while that file is live and
		// not being rewritten. A name that is not in the table at all is a
		// dangling delete.
		_, there := all[d.Referenced]
		return there && !rewritten[d.Referenced]
	}
	if d.Puffin {
		// A deletion vector that names nothing cannot be reasoned about.
		return true
	}
	for _, s := range survivors {
		if !overlaps(d, s) {
			continue
		}
		switch {
		case d.isEq() && s.Seq < d.Seq:
			return true
		case d.isPos() && s.Seq <= d.Seq:
			return true
		}
	}
	return false
}

// ConflictError says that the table moved under a rewrite in a way that makes
// the rewrite's result wrong, and what moved.
type ConflictError struct{ Reason string }

func (e *ConflictError) Error() string { return "MAINTENANCE_CONFLICT: " + e.Reason }

// TestingDisableValidation turns the commit-time conflict check off. It exists
// so a test can prove the check is what stands between a concurrent writer and
// a lost delete; nothing else may set it.
var TestingDisableValidation bool

// validate decides whether a rewrite computed against `read` may be committed
// on top of `cur`. The rewrite read data files with the deletes of `read`
// applied and writes them back under a new, higher sequence number, so no delete
// file that existed when it read can reach the result, and none that arrived
// after can be allowed to be one it did not apply:
//
//   - every file it replaces, and every delete file it removes, must still be
//     live, otherwise another writer already replaced or removed it and the
//     rewrite would resurrect or duplicate rows;
//   - no delete file that was not in `read` may be live in `cur` if it could
//     apply to a rewritten file: any equality delete in an overlapping
//     partition, any position delete naming a rewritten file, or naming none in
//     an overlapping partition, any deletion vector naming one.
//
// Comparing the two live sets rather than walking the snapshots between them
// is what makes this exact when manifests were merged or rewritten in between,
// and when the history between the two is not a straight line.
func validate(read, cur *live, rewrittenData []*fileRef, removedDeletes []*fileRef) error {
	if TestingDisableValidation {
		return nil
	}
	rewritten := map[string]bool{}
	for _, f := range rewrittenData {
		rewritten[f.Path] = true
		if _, ok := cur.Data[f.Path]; !ok {
			return &ConflictError{fmt.Sprintf("data file %s was removed or replaced by another commit", f.Path)}
		}
	}
	for _, d := range removedDeletes {
		if _, ok := cur.Deletes[d.Path]; !ok {
			return &ConflictError{fmt.Sprintf("delete file %s was removed by another commit", d.Path)}
		}
	}
	paths := make([]string, 0, len(cur.Deletes))
	for p := range cur.Deletes {
		if _, known := read.Deletes[p]; !known {
			paths = append(paths, p)
		}
	}
	sort.Strings(paths)
	for _, p := range paths {
		d := cur.Deletes[p]
		for _, f := range rewrittenData {
			if d.Referenced != "" {
				if d.Referenced == f.Path {
					return &ConflictError{fmt.Sprintf("delete file %s, added after the rewrite read, names rewritten file %s", d.Path, f.Path)}
				}
				continue
			}
			if d.Puffin || overlaps(d, f) {
				kind := "position"
				if d.isEq() {
					kind = "equality"
				}
				return &ConflictError{fmt.Sprintf("%s delete file %s, added after the rewrite read, could apply to rewritten file %s", kind, d.Path, f.Path)}
			}
		}
	}
	return nil
}
