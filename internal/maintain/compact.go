package maintain

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	iceio "github.com/xogtatech/artio-ingest/third_party/iceberg-go/io"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// Options configures a maintenance pass.
type Options struct {
	Policy

	// Retention and Keep decide which snapshots expiry removes: a snapshot goes
	// when it is older than Retention and is not among the Keep most recent of
	// the branch. The current snapshot is never removed. Zero Retention is 7
	// days, zero Keep is 3.
	Retention time.Duration
	Keep      int

	// DryRun plans and reports and changes nothing.
	DryRun bool

	// MaxAttempts bounds how many times a rewrite starts over from the new
	// snapshot after a conflict. Zero is 5.
	MaxAttempts int

	// ScanConcurrency is how many files a rewrite reads at once; zero is the
	// number of cores.
	ScanConcurrency int

	// Now is the clock expiry measures age against; nil is time.Now.
	Now func() time.Time

	// AfterWrite, when set, is called after a rewrite has written its new files
	// and before it validates and commits. It exists for tests, which use it to
	// commit to the table in the window where a rewrite is most exposed.
	AfterWrite func()
}

func (o Options) attempts() int {
	if o.MaxAttempts <= 0 {
		return 5
	}
	return o.MaxAttempts
}

func (o Options) now() time.Time {
	if o.Now != nil {
		return o.Now()
	}
	return time.Now()
}

// CompactReport says what a rewrite did, or with DryRun what it would do.
type CompactReport struct {
	Table  string `json:"table"`
	DryRun bool   `json:"dryRun,omitempty"`
	// Nothing is true when no file needed rewriting and no delete file was dead.
	Nothing bool `json:"nothing,omitempty"`

	DataFilesBefore   int `json:"dataFilesBefore"`
	DataFilesAfter    int `json:"dataFilesAfter"`
	DeleteFilesBefore int `json:"deleteFilesBefore"`
	DeleteFilesAfter  int `json:"deleteFilesAfter"`
	// DeleteFilesRemoved counts equality and position delete files taken out
	// because every data file they could apply to was rewritten.
	DeleteFilesRemoved int `json:"deleteFilesRemoved"`

	FilesRewritten int   `json:"filesRewritten"`
	FilesWritten   int   `json:"filesWritten"`
	Groups         int   `json:"groups"`
	BytesRead      int64 `json:"bytesRead"`
	BytesWritten   int64 `json:"bytesWritten"`
	RowsWritten    int64 `json:"rowsWritten"`

	// Attempts is how many times the rewrite ran from a snapshot, and Conflicts
	// how many of those ended because the table had changed in a way that made
	// the result wrong.
	Attempts     int    `json:"attempts"`
	Conflicts    int    `json:"conflicts,omitempty"`
	LastConflict string `json:"lastConflict,omitempty"`

	ReadSnapshot int64 `json:"readSnapshot,omitempty"`
	NewSnapshot  int64 `json:"newSnapshot,omitempty"`
	DurationMs   int64 `json:"durationMs"`
}

// ErrTooManyConflicts is returned when a rewrite kept losing to other writers.
var ErrTooManyConflicts = errors.New("MAINTENANCE_CONFLICT: the table kept changing under the rewrite")

// Compact rewrites the table's small and delete-affected data files into
// files at the target size, in one replace snapshot that also removes the
// delete files nothing applies to any more.
//
// It never holds a lock: it reads one snapshot, writes new files, and commits
// only if the table has not changed in a way that would make the new files
// wrong (see validate). When it has, the new files are removed and the whole
// rewrite starts over from the new snapshot, up to MaxAttempts times.
func Compact(ctx context.Context, cat icecatalog.Catalog, ident icetable.Identifier, o Options) (*CompactReport, error) {
	start := time.Now()
	rep := &CompactReport{Table: strings.Join(ident, "."), DryRun: o.DryRun}
	defer func() { rep.DurationMs = time.Since(start).Milliseconds() }()
	for attempt := 1; attempt <= o.attempts(); attempt++ {
		rep.Attempts = attempt
		err := compactOnce(ctx, cat, ident, o, rep)
		var ce *ConflictError
		if errors.As(err, &ce) {
			rep.Conflicts++
			rep.LastConflict = ce.Reason
			continue
		}
		return rep, err
	}
	return rep, fmt.Errorf("%w: %d attempts; last: %s", ErrTooManyConflicts, o.attempts(), rep.LastConflict)
}

func compactOnce(ctx context.Context, cat icecatalog.Catalog, ident icetable.Identifier, o Options, rep *CompactReport) error {
	tbl, err := cat.LoadTable(ctx, ident)
	if err != nil {
		return fmt.Errorf("CONNECTION_UNAVAILABLE: loading %s: %v", rep.Table, err)
	}
	snap := tbl.CurrentSnapshot()
	if snap == nil {
		rep.Nothing = true
		return nil
	}
	fs, err := tbl.FS(ctx)
	if err != nil {
		return err
	}
	read, err := loadLive(ctx, fs, snap)
	if err != nil {
		return err
	}
	tasks, err := sources.PlanWholeFiles(ctx, tbl.Scan())
	if err != nil {
		return fmt.Errorf("MAINTENANCE_READ_FAILED: planning %s: %v", rep.Table, err)
	}
	var cands []candidate
	for _, t := range tasks {
		ref := read.Data[t.File.FilePath()]
		if ref == nil {
			continue
		}
		cands = append(cands, candidate{ref: ref, task: t,
			deletes: len(t.DeleteFiles) + len(t.EqualityDeleteFiles) + len(t.DeletionVectorFiles),
			hasDV:   len(t.DeletionVectorFiles) > 0})
	}
	groups := selectGroups(cands, o.Policy)
	rewriteSet := map[string]bool{}
	var old []*fileRef
	for _, g := range groups {
		for _, c := range g.Files {
			rewriteSet[c.ref.Path] = true
			old = append(old, c.ref)
		}
	}
	dead := deadDeletes(read, rewriteSet)

	rep.ReadSnapshot = snap.SnapshotID
	rep.DataFilesBefore, rep.DeleteFilesBefore = len(read.Data), len(read.Deletes)
	rep.Groups = len(groups)
	rep.FilesRewritten = len(old)
	rep.DeleteFilesRemoved = len(dead)
	for _, f := range old {
		rep.BytesRead += f.Size
	}
	rep.DataFilesAfter, rep.DeleteFilesAfter = rep.DataFilesBefore-len(old), rep.DeleteFilesBefore-len(dead)
	if len(groups) == 0 && len(dead) == 0 {
		rep.Nothing = true
		rep.DataFilesAfter = rep.DataFilesBefore
		return nil
	}
	if o.DryRun {
		// A dry run reports the files after as the rewrite would leave them at
		// best: one per group, since the sizes of the output are not known
		// until the rows are read.
		rep.DataFilesAfter += len(groups)
		return nil
	}

	var added []iceberg.DataFile
	remove := func() { removeFiles(ctx, fs, added) }
	rep.FilesWritten, rep.BytesWritten, rep.RowsWritten = 0, 0, 0
	for _, g := range groups {
		tg := icetable.CompactionTaskGroup{PartitionKey: g.Key, TotalSizeBytes: g.Size}
		for _, c := range g.Files {
			tg.Tasks = append(tg.Tasks, c.task)
		}
		res, err := icetable.ExecuteCompactionGroup(ctx, tbl, tg,
			icetable.WithCompactionTargetFileSize(o.normalized().Target),
			icetable.WithCompactionScanConcurrency(o.ScanConcurrency))
		if err != nil {
			remove()
			return fmt.Errorf("MAINTENANCE_REWRITE_FAILED: %v", err)
		}
		added = append(added, res.NewDataFiles...)
		for _, f := range res.NewDataFiles {
			rep.FilesWritten++
			rep.BytesWritten += f.FileSizeBytes()
			rep.RowsWritten += f.Count()
		}
	}
	rep.DataFilesAfter += rep.FilesWritten
	if o.AfterWrite != nil {
		o.AfterWrite()
	}

	newID, err := commitRewrite(ctx, cat, ident, read, old, added, dead)
	if err != nil {
		var ce *ConflictError
		if errors.As(err, &ce) {
			remove()
		}
		return err
	}
	rep.NewSnapshot = newID
	return nil
}

// summaryCarry are the snapshot-summary keys a rewrite copies from the
// snapshot it sits on. The stream's position is in the summary of its newest
// snapshot, and readers that look only at the newest one (artio-load takes the
// watermark newest-snapshot-first) must find it on the rewrite too: the rewrite
// changes no row, so the position it carries is the one that was already there.
func summaryCarry(head *icetable.Snapshot) iceberg.Properties {
	out := iceberg.Properties{}
	if head == nil || head.Summary == nil {
		return out
	}
	for k, v := range head.Summary.Properties {
		if strings.HasPrefix(k, "artio.") || k == cdc.WatermarkColumnProp || k == cdc.WatermarkValueProp {
			out[k] = v
		}
	}
	return out
}

// commitRewrite validates the rewrite against the table as it is now and
// commits it, once per look at the table: if the commit loses the race it
// looks again, validates again and, if the rewrite is still sound, tries again.
//
// The catalog is wrapped so that iceberg-go's own commit retry is off. That
// retry re-sends the same update on top of the new head after running its own,
// narrower validator, and a rewrite must not be re-sent on top of anything
// this package has not validated.
// beforeCommit is a test seam, nil in production: it runs after a rewrite has
// read its snapshot and written its files, before each look at the table to
// commit, so a test can let another writer commit in that window.
var beforeCommit func(readSnapshotID int64)

func commitRewrite(ctx context.Context, cat icecatalog.Catalog, ident icetable.Identifier, read *live, old []*fileRef, added []iceberg.DataFile, dead []*fileRef) (int64, error) {
	attempts := 8
	for i := 0; i < attempts; i++ {
		if beforeCommit != nil {
			beforeCommit(read.SnapshotID)
		}
		tbl, err := cat.LoadTable(ctx, ident)
		if err != nil {
			return 0, fmt.Errorf("CONNECTION_UNAVAILABLE: %v", err)
		}
		head := tbl.CurrentSnapshot()
		if head == nil {
			return 0, &ConflictError{"the table has no snapshot any more"}
		}
		fs, err := tbl.FS(ctx)
		if err != nil {
			return 0, err
		}
		cur := read
		if head.SnapshotID != read.SnapshotID {
			if !isAncestor(tbl, read.SnapshotID, head.SnapshotID) {
				return 0, &ConflictError{fmt.Sprintf("snapshot %d the rewrite read is not an ancestor of the current snapshot %d", read.SnapshotID, head.SnapshotID)}
			}
			if cur, err = loadLive(ctx, fs, head); err != nil {
				return 0, err
			}
		}
		if err := validate(read, cur, old, dead); err != nil {
			return 0, err
		}

		id := uuid.NewString()
		props := summaryCarry(head)
		props["artio.maintenance"] = "compact"
		props["artio.maintenance.id"] = id
		once := icetable.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), tbl.FS, singleShot{cat})
		txn := once.NewTransaction()
		rw := txn.NewRewrite(props)
		for _, f := range old {
			rw.DeleteFile(f.File)
		}
		for _, f := range added {
			rw.AddDataFile(f)
		}
		for _, f := range dead {
			rw.DeleteFile(f.File)
		}
		if err := rw.Commit(ctx); err != nil {
			return 0, fmt.Errorf("MAINTENANCE_COMMIT_FAILED: %v", err)
		}
		committed, err := txn.Commit(ctx)
		if err == nil {
			return committed.CurrentSnapshot().SnapshotID, nil
		}
		// The commit failed. If the head moved, someone else committed first
		// (or, for an error that does not say, we cannot tell and must look).
		after, lerr := cat.LoadTable(ctx, ident)
		if lerr != nil {
			return 0, fmt.Errorf("MAINTENANCE_COMMIT_FAILED: %v (and reloading: %v)", err, lerr)
		}
		if landed := findMarker(after, head.SnapshotID, id); landed != 0 {
			return landed, nil
		}
		if ah := after.CurrentSnapshot(); ah != nil && ah.SnapshotID != head.SnapshotID {
			continue
		}
		return 0, fmt.Errorf("MAINTENANCE_COMMIT_FAILED: %v", err)
	}
	return 0, &ConflictError{"the table moved on every attempt to commit"}
}

// isAncestor says whether snapshot `anc` is `head` or one of its parents.
func isAncestor(tbl *icetable.Table, anc, head int64) bool {
	for id, hops := head, 0; hops < 1_000_000; hops++ {
		if id == anc {
			return true
		}
		s := tbl.SnapshotByID(id)
		if s == nil || s.ParentSnapshotID == nil {
			return false
		}
		id = *s.ParentSnapshotID
	}
	return false
}

// findMarker walks from the head back to `stop` looking for the snapshot this
// commit carried its id in, which is how a commit whose reply was lost is told
// from one that did not happen.
func findMarker(tbl *icetable.Table, stop int64, id string) int64 {
	for s, hops := tbl.CurrentSnapshot(), 0; s != nil && s.SnapshotID != stop && hops < 10_000; hops++ {
		if s.Summary != nil && s.Summary.Properties["artio.maintenance.id"] == id {
			return s.SnapshotID
		}
		if s.ParentSnapshotID == nil {
			return 0
		}
		s = tbl.SnapshotByID(*s.ParentSnapshotID)
	}
	return 0
}

// singleShot is a catalog whose commits are never retried by iceberg-go.
// iceberg-go retries a commit that lost the race when the catalog says so
// with its commit-failed sentinel, and a catalog that says it any other way
// (the hadoop catalog's requirement failure is a plain error) is not retried at
// all; neither is a behaviour a rewrite can depend on. Making the first failure
// final puts the decision to retry where the validation is.
type singleShot struct{ icetable.CatalogIO }

type casLost struct{ err error }

func (c *casLost) Error() string { return c.err.Error() }
func (c *casLost) Unwrap() error { return nil }

func (s singleShot) CommitTable(ctx context.Context, id icetable.Identifier, reqs []icetable.Requirement, ups []icetable.Update) (icetable.Metadata, string, error) {
	m, loc, err := s.CatalogIO.CommitTable(ctx, id, reqs, ups)
	if err != nil && errors.Is(err, icetable.ErrCommitFailed) {
		return nil, "", &casLost{err}
	}
	return m, loc, err
}

func removeFiles(ctx context.Context, fs iceio.IO, files []iceberg.DataFile) {
	w, ok := fs.(iceio.WriteFileIO)
	if !ok {
		return
	}
	for _, f := range files {
		_ = w.Remove(ctx, f.FilePath())
	}
}
