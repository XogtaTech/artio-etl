package maintain

import (
	"context"
	"fmt"
	"maps"
	"sort"
	"strings"
	"time"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	iceio "github.com/xogtatech/artio-ingest/third_party/iceberg-go/io"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"
)

// Defaults for expiry.
const (
	DefaultRetention = 7 * 24 * time.Hour
	DefaultKeep      = 3
)

func (o Options) retention() time.Duration {
	if o.Retention <= 0 {
		return DefaultRetention
	}
	return o.Retention
}

func (o Options) keep() int {
	if o.Keep <= 0 {
		return DefaultKeep
	}
	return o.Keep
}

// ExpireReport says which snapshots expiry removed (or with DryRun would) and
// which files went with them.
type ExpireReport struct {
	Table  string `json:"table"`
	DryRun bool   `json:"dryRun,omitempty"`

	SnapshotsBefore  int     `json:"snapshotsBefore"`
	SnapshotsExpired int     `json:"snapshotsExpired"`
	SnapshotsAfter   int     `json:"snapshotsAfter"`
	ExpiredIDs       []int64 `json:"expiredIds,omitempty"`

	ManifestListsDeleted int   `json:"manifestListsDeleted"`
	ManifestsDeleted     int   `json:"manifestsDeleted"`
	DataFilesDeleted     int   `json:"dataFilesDeleted"`
	DeleteFilesDeleted   int   `json:"deleteFilesDeleted"`
	StatsFilesDeleted    int   `json:"statsFilesDeleted,omitempty"`
	BytesFreed           int64 `json:"bytesFreed"`
	// Files lists every path removed, or with DryRun every path that would be.
	Files      []string `json:"files,omitempty"`
	Attempts   int      `json:"attempts"`
	DurationMs int64    `json:"durationMs"`
}

// chooseExpired returns the snapshots to remove: every snapshot that no ref
// keeps. A branch keeps its head always, and walks back through parents keeping
// each one until it reaches one that is older than the retention AND further
// from the head than `keep` snapshots; from there back everything is expired.
// A tag keeps its snapshot alone. A ref's own retention settings take
// precedence over the options, as they do in the Iceberg spec.
//
// This is the rule iceberg-go's ExpireSnapshots applies, written out here so a
// dry run can state its answer before anything is committed and so the commit
// can name the exact snapshots rather than recompute them under a different
// clock.
func chooseExpired(meta icetable.Metadata, now time.Time, retention time.Duration, keep int) []int64 {
	keepSet := map[int64]bool{}
	nowMs := now.UnixMilli()
	for _, ref := range meta.Refs() {
		if _, ok := snapshotOf(meta, ref.SnapshotID); !ok {
			continue
		}
		keepSet[ref.SnapshotID] = true
		if ref.Type != icetable.BranchRef {
			continue
		}
		maxAge, minKeep := retention.Milliseconds(), keep
		if ref.MaxSnapshotAgeMs != nil {
			maxAge = *ref.MaxSnapshotAgeMs
		}
		if ref.MinSnapshotsToKeep != nil {
			minKeep = *ref.MinSnapshotsToKeep
		}
		id, n := ref.SnapshotID, 0
		for {
			s, ok := snapshotOf(meta, id)
			if !ok {
				break
			}
			if nowMs-s.TimestampMs > maxAge && n >= minKeep {
				break
			}
			keepSet[s.SnapshotID] = true
			if s.ParentSnapshotID == nil {
				break
			}
			id = *s.ParentSnapshotID
			n++
		}
	}
	var out []int64
	for _, s := range meta.Snapshots() {
		if !keepSet[s.SnapshotID] {
			out = append(out, s.SnapshotID)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func snapshotOf(meta icetable.Metadata, id int64) (icetable.Snapshot, bool) {
	s := meta.SnapshotByID(id)
	if s == nil {
		return icetable.Snapshot{}, false
	}
	return *s, true
}

// fileSet is every file one set of snapshots keeps alive, by kind.
type fileSet struct {
	lists     map[string]int64
	manifests map[string]int64
	data      map[string]int64
	deletes   map[string]int64
	stats     map[string]int64
}

func newFileSet() *fileSet {
	return &fileSet{lists: map[string]int64{}, manifests: map[string]int64{}, data: map[string]int64{},
		deletes: map[string]int64{}, stats: map[string]int64{}}
}

// manifestFiles is what one manifest keeps alive. A manifest is immutable, so
// what it lists is computed once however many snapshots carry it.
type manifestFiles struct {
	data, deletes map[string]int64
}

type manifestCache map[string]*manifestFiles

func (c manifestCache) of(ctx context.Context, fs iceio.IO, m iceberg.ManifestFile) (*manifestFiles, error) {
	if mf, ok := c[m.FilePath()]; ok {
		return mf, nil
	}
	mf := &manifestFiles{data: map[string]int64{}, deletes: map[string]int64{}}
	for e, err := range m.Entries(ctx, fs, true) {
		if err != nil {
			return nil, fmt.Errorf("MAINTENANCE_READ_FAILED: manifest %s: %w", m.FilePath(), err)
		}
		// An entry marked deleted records that the file left the table in the
		// snapshot that wrote the manifest; the snapshot does not read it.
		if e.Status() == iceberg.EntryStatusDELETED {
			continue
		}
		df := e.DataFile()
		if df.ContentType() == iceberg.EntryContentData {
			mf.data[df.FilePath()] = df.FileSizeBytes()
		} else {
			mf.deletes[df.FilePath()] = df.FileSizeBytes()
		}
	}
	c[m.FilePath()] = mf
	return mf, nil
}

// referenced is everything the given snapshots of meta need to exist: their
// manifest lists, the manifests those list, the files those manifests make
// live, and the statistics files written for them.
func referenced(ctx context.Context, fs iceio.IO, meta icetable.Metadata, ids []int64, cache manifestCache) (*fileSet, error) {
	fsx := newFileSet()
	want := map[int64]bool{}
	for _, id := range ids {
		want[id] = true
		s := meta.SnapshotByID(id)
		if s == nil {
			return nil, fmt.Errorf("MAINTENANCE_READ_FAILED: snapshot %d is not in the table", id)
		}
		if s.ManifestList != "" {
			fsx.lists[s.ManifestList] = 0
		}
		mans, err := s.Manifests(ctx, fs)
		if err != nil {
			return nil, fmt.Errorf("MAINTENANCE_READ_FAILED: manifest list of snapshot %d: %w", id, err)
		}
		for _, m := range mans {
			fsx.manifests[m.FilePath()] = m.Length()
			mf, err := cache.of(ctx, fs, m)
			if err != nil {
				return nil, err
			}
			for p, sz := range mf.data {
				fsx.data[p] = sz
			}
			for p, sz := range mf.deletes {
				fsx.deletes[p] = sz
			}
		}
	}
	for sf := range meta.Statistics() {
		if want[sf.SnapshotID] && sf.StatisticsPath != "" {
			fsx.stats[sf.StatisticsPath] = sf.FileSizeInBytes
		}
	}
	for sf := range meta.PartitionStatistics() {
		if want[sf.SnapshotID] && sf.StatisticsPath != "" {
			fsx.stats[sf.StatisticsPath] = sf.FileSizeInBytes
		}
	}
	return fsx, nil
}

// orphansOf is what only the expired snapshots reference: the files that may
// go. A file shared with any retained snapshot stays, which is the whole point
// of computing it as a difference.
func orphansOf(expired, retained *fileSet) *fileSet {
	out := newFileSet()
	sub := func(dst, a, b map[string]int64) {
		for p, sz := range a {
			if _, keep := b[p]; !keep {
				dst[p] = sz
			}
		}
	}
	sub(out.lists, expired.lists, retained.lists)
	sub(out.manifests, expired.manifests, retained.manifests)
	sub(out.data, expired.data, retained.data)
	sub(out.deletes, expired.deletes, retained.deletes)
	sub(out.stats, expired.stats, retained.stats)
	// A path that is a data file for one snapshot's purposes and a manifest for
	// another's cannot happen, but a path in any retained set is never removed.
	for _, kept := range []map[string]int64{retained.lists, retained.manifests, retained.data, retained.deletes, retained.stats} {
		for p := range kept {
			delete(out.lists, p)
			delete(out.manifests, p)
			delete(out.data, p)
			delete(out.deletes, p)
			delete(out.stats, p)
		}
	}
	return out
}

// Expire removes the snapshots older than the retention that are not among the
// most recent Keep, then deletes the files only they referenced.
//
// The current snapshot, and every snapshot a branch or tag points at, is never
// removed. The commit asserts the head of every ref is what it computed from,
// so a writer that commits meanwhile makes the expiry look again rather than
// remove a snapshot that has become parent to something it did not know of.
// The files are deleted after the metadata commit, so a failure between the two
// leaves unreferenced files and never a snapshot that points at deleted ones.
func Expire(ctx context.Context, cat icecatalog.Catalog, ident icetable.Identifier, o Options) (*ExpireReport, error) {
	start := time.Now()
	rep := &ExpireReport{Table: strings.Join(ident, "."), DryRun: o.DryRun}
	defer func() { rep.DurationMs = time.Since(start).Milliseconds() }()
	for attempt := 1; attempt <= o.attempts(); attempt++ {
		rep.Attempts = attempt
		tbl, err := cat.LoadTable(ctx, ident)
		if err != nil {
			return rep, fmt.Errorf("CONNECTION_UNAVAILABLE: loading %s: %v", rep.Table, err)
		}
		meta := tbl.Metadata()
		rep.SnapshotsBefore = len(meta.Snapshots())
		ids := chooseExpired(meta, o.now(), o.retention(), o.keep())
		rep.ExpiredIDs, rep.SnapshotsExpired = ids, len(ids)
		rep.SnapshotsAfter = rep.SnapshotsBefore - len(ids)
		if len(ids) == 0 {
			return rep, nil
		}
		fs, err := tbl.FS(ctx)
		if err != nil {
			return rep, err
		}
		var retained []int64
		gone := map[int64]bool{}
		for _, id := range ids {
			gone[id] = true
		}
		for _, s := range meta.Snapshots() {
			if !gone[s.SnapshotID] {
				retained = append(retained, s.SnapshotID)
			}
		}
		cache := manifestCache{}
		exp, err := referenced(ctx, fs, meta, ids, cache)
		if err != nil {
			return rep, err
		}
		keep, err := referenced(ctx, fs, meta, retained, cache)
		if err != nil {
			return rep, err
		}
		orphans := orphansOf(exp, keep)
		rep.fill(orphans)
		if o.DryRun {
			return rep, nil
		}

		var reqs []icetable.Requirement
		reqs = append(reqs, icetable.AssertTableUUID(meta.TableUUID()))
		for name, ref := range meta.Refs() {
			id := ref.SnapshotID
			reqs = append(reqs, icetable.AssertRefSnapshotID(name, &id))
		}
		if _, _, err := cat.CommitTable(ctx, ident, reqs, []icetable.Update{icetable.NewRemoveSnapshotsUpdate(ids, false)}); err != nil {
			after, lerr := cat.LoadTable(ctx, ident)
			if lerr == nil && sameRefs(meta, after.Metadata()) {
				return rep, fmt.Errorf("MAINTENANCE_COMMIT_FAILED: %v", err)
			}
			continue // a writer committed: look again
		}
		removeAll(ctx, fs, rep.Files)
		return rep, nil
	}
	return rep, fmt.Errorf("%w: expiry looked at the table %d times and it changed each time", ErrTooManyConflicts, o.attempts())
}

func sameRefs(a, b icetable.Metadata) bool {
	ra, rb := maps.Collect(a.Refs()), maps.Collect(b.Refs())
	if len(ra) != len(rb) {
		return false
	}
	for n, r := range ra {
		if o, ok := rb[n]; !ok || o.SnapshotID != r.SnapshotID {
			return false
		}
	}
	return true
}

func (r *ExpireReport) fill(o *fileSet) {
	add := func(m map[string]int64, n *int) {
		for p, sz := range m {
			*n++
			r.BytesFreed += sz
			r.Files = append(r.Files, p)
		}
	}
	add(o.lists, &r.ManifestListsDeleted)
	add(o.manifests, &r.ManifestsDeleted)
	add(o.data, &r.DataFilesDeleted)
	add(o.deletes, &r.DeleteFilesDeleted)
	add(o.stats, &r.StatsFilesDeleted)
	sort.Strings(r.Files)
}

func removeAll(ctx context.Context, fs iceio.IO, paths []string) {
	w, ok := fs.(iceio.WriteFileIO)
	if !ok {
		return
	}
	for _, p := range paths {
		_ = w.Remove(ctx, p)
	}
}
