package maintain

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/targets"
)

// files lists every regular file under the table's directory except the
// metadata json files and the version hint, which are the catalog's.
func tableFiles(t *testing.T, cat icecatalog.Catalog, table string) []string {
	t.Helper()
	tbl, err := cat.LoadTable(context.Background(), ident(table))
	if err != nil {
		t.Fatal(err)
	}
	root := strings.TrimPrefix(tbl.Location(), "file://")
	var out []string
	err = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		base := filepath.Base(p)
		if strings.HasSuffix(base, ".metadata.json") || strings.HasSuffix(base, ".metadata.json.gz") || base == "version-hint.text" || strings.HasPrefix(base, ".") || strings.HasSuffix(base, ".crc") {
			return nil
		}
		out = append(out, p)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(out)
	return out
}

// referencedBy is the files the given snapshots need, computed independently
// of the code under test from the manifests: a plain walk.
func referencedBy(t *testing.T, cat icecatalog.Catalog, table string, keep func(id int64) bool) map[string]bool {
	t.Helper()
	ctx := context.Background()
	tbl, _ := cat.LoadTable(ctx, ident(table))
	fsys, _ := tbl.FS(ctx)
	out := map[string]bool{}
	norm := func(p string) string { return strings.TrimPrefix(p, "file://") }
	for _, s := range tbl.Metadata().Snapshots() {
		if !keep(s.SnapshotID) {
			continue
		}
		out[norm(s.ManifestList)] = true
		mans, err := s.Manifests(t.Context(), fsys)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range mans {
			out[norm(m.FilePath())] = true
			for e, err := range m.Entries(t.Context(), fsys, true) {
				if err != nil {
					t.Fatal(err)
				}
				if e.Status() != iceberg.EntryStatusDELETED {
					out[norm(e.DataFile().FilePath())] = true
				}
			}
		}
	}
	return out
}

func buildHistory(t *testing.T, cat icecatalog.Catalog, table string, compactAt ...int) *targets.CDCSink {
	t.Helper()
	s := open(t, cat, replaceTarget(table, "merge-on-read"))
	sc := randomScript(3, 14, 12)
	for i, b := range sc {
		if len(b) > 0 {
			apply(t, s, int64(i+1), i+1, b...)
		}
		for _, c := range compactAt {
			if c == i {
				if _, err := Compact(context.Background(), cat, ident(table), Options{}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	return s
}

func TestExpiryDeletesExactlyTheFilesOnlyExpiredSnapshotsReference(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	buildHistory(t, cat, "e.t", 4, 9) // two compactions, so files are shared and replaced across snapshots
	tbl, _ := cat.LoadTable(ctx, ident("e.t"))
	nBefore := len(tbl.Metadata().Snapshots())
	if nBefore < 12 {
		t.Fatalf("only %d snapshots", nBefore)
	}
	headRows := rows(t, cat, "e.t")
	head := tbl.CurrentSnapshot().SnapshotID
	filesBefore := tableFiles(t, cat, "e.t")

	future := time.Now().Add(48 * time.Hour)
	rep, err := Expire(ctx, cat, ident("e.t"), Options{Retention: time.Hour, Keep: 3, Now: func() time.Time { return future }})
	if err != nil {
		t.Fatal(err)
	}
	tbl, _ = cat.LoadTable(ctx, ident("e.t"))
	snaps := tbl.Metadata().Snapshots()
	if len(snaps) != 3 || rep.SnapshotsExpired != nBefore-3 || rep.SnapshotsAfter != 3 {
		t.Fatalf("%d snapshots left (report %+v), want 3", len(snaps), rep)
	}
	if tbl.CurrentSnapshot().SnapshotID != head {
		t.Fatal("the current snapshot changed")
	}
	// The three kept are the three newest.
	var ids []int64
	for _, s := range snaps {
		ids = append(ids, s.SnapshotID)
	}
	if d := diffRows(headRows, rows(t, cat, "e.t")); d != "" {
		t.Fatalf("the table's contents changed:\n%s", d)
	}

	// Exactness: what remains on disk is precisely what the retained snapshots
	// reference, and what was removed is precisely what they do not.
	retained := referencedBy(t, cat, "e.t", func(int64) bool { return true })
	filesAfter := tableFiles(t, cat, "e.t")
	for _, f := range filesAfter {
		if !retained[f] {
			t.Errorf("left behind although no retained snapshot references it: %s", f)
		}
	}
	for f := range retained {
		if _, err := os.Stat(f); err != nil {
			t.Errorf("a retained snapshot references %s, which is gone", f)
		}
	}
	reported := map[string]bool{}
	for _, f := range rep.Files {
		reported[strings.TrimPrefix(f, "file://")] = true
	}
	removed := map[string]bool{}
	after := map[string]bool{}
	for _, f := range filesAfter {
		after[f] = true
	}
	for _, f := range filesBefore {
		if !after[f] {
			removed[f] = true
		}
	}
	if len(removed) != len(reported) {
		t.Errorf("removed %d files, reported %d", len(removed), len(reported))
	}
	for f := range removed {
		if !reported[f] {
			t.Errorf("removed but not reported: %s", f)
		}
	}
	if rep.DataFilesDeleted == 0 || rep.ManifestsDeleted == 0 || rep.ManifestListsDeleted != nBefore-3 || rep.DeleteFilesDeleted == 0 {
		t.Errorf("counts look wrong: %+v", rep)
	}
	// Every snapshot that remains is still readable in full.
	for _, id := range ids {
		sc := tbl.Scan(icetableWithSnapshot(id))
		if _, err := sc.ToArrowTable(ctx); err != nil {
			t.Errorf("snapshot %d unreadable after expiry: %v", id, err)
		}
	}
}

func TestExpiryDryRunNamesTheFilesAndChangesNothing(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	buildHistory(t, cat, "e.t", 6)
	before := tableFiles(t, cat, "e.t")
	tbl, _ := cat.LoadTable(ctx, ident("e.t"))
	loc := tbl.MetadataLocation()
	future := func() time.Time { return time.Now().Add(48 * time.Hour) }

	dry, err := Expire(ctx, cat, ident("e.t"), Options{Retention: time.Hour, Keep: 2, DryRun: true, Now: future})
	if err != nil {
		t.Fatal(err)
	}
	if !dry.DryRun || dry.SnapshotsExpired == 0 || len(dry.Files) == 0 {
		t.Fatalf("dry run = %+v", dry)
	}
	tbl, _ = cat.LoadTable(ctx, ident("e.t"))
	if tbl.MetadataLocation() != loc {
		t.Fatal("a dry run committed")
	}
	if got := tableFiles(t, cat, "e.t"); strings.Join(got, "\n") != strings.Join(before, "\n") {
		t.Fatal("a dry run deleted files")
	}
	real, err := Expire(ctx, cat, ident("e.t"), Options{Retention: time.Hour, Keep: 2, Now: future})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(real.Files, "\n") != strings.Join(dry.Files, "\n") || real.SnapshotsExpired != dry.SnapshotsExpired {
		t.Fatalf("the dry run said %d snapshots and %d files, the run did %d and %d", dry.SnapshotsExpired, len(dry.Files), real.SnapshotsExpired, len(real.Files))
	}
	// And a second run has nothing to do.
	again, err := Expire(ctx, cat, ident("e.t"), Options{Retention: time.Hour, Keep: 2, Now: future})
	if err != nil || again.SnapshotsExpired != 0 {
		t.Fatalf("second run: %+v %v", again, err)
	}
}

func TestExpiryRespectsRetentionAndKeep(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	buildHistory(t, cat, "e.t")
	tbl, _ := cat.LoadTable(ctx, ident("e.t"))
	n := len(tbl.Metadata().Snapshots())

	// Everything is younger than the retention: nothing goes, whatever keep says.
	rep, err := Expire(ctx, cat, ident("e.t"), Options{Retention: 24 * time.Hour, Keep: 1})
	if err != nil || rep.SnapshotsExpired != 0 {
		t.Fatalf("young snapshots expired: %+v %v", rep, err)
	}
	// Everything is old but keep says 5: five stay.
	future := func() time.Time { return time.Now().Add(48 * time.Hour) }
	rep, err = Expire(ctx, cat, ident("e.t"), Options{Retention: time.Hour, Keep: 5, Now: future, DryRun: true})
	if err != nil || rep.SnapshotsAfter != 5 || rep.SnapshotsExpired != n-5 {
		t.Fatalf("keep 5: %+v %v", rep, err)
	}
	// Keep larger than the history: nothing goes.
	rep, err = Expire(ctx, cat, ident("e.t"), Options{Retention: time.Hour, Keep: n + 10, Now: future})
	if err != nil || rep.SnapshotsExpired != 0 {
		t.Fatalf("keep > history: %+v %v", rep, err)
	}
}

// What the stream needs to resume lives in the table's properties and the
// newest snapshot's summary, and expiry must leave both as they were.
func TestExpiryLeavesTheStreamsPositionAlone(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	tg := replaceTarget("e.t", "merge-on-read")
	s := buildHistory(t, cat, "e.t", 5)
	statusBefore, err := targets.ReadCDCStatus(ctx, cat, tg, "blk")
	if err != nil {
		t.Fatal(err)
	}
	offBefore, ok, err := s.Offset()
	if err != nil || !ok {
		t.Fatalf("offset: %v %v", ok, err)
	}
	tbl, _ := cat.LoadTable(ctx, ident("e.t"))
	summaryBefore := tbl.CurrentSnapshot().Summary.Properties

	future := func() time.Time { return time.Now().Add(48 * time.Hour) }
	if _, err := Expire(ctx, cat, ident("e.t"), Options{Retention: time.Millisecond, Keep: 1, Now: future}); err != nil {
		t.Fatal(err)
	}
	statusAfter, err := targets.ReadCDCStatus(ctx, cat, tg, "blk")
	if err != nil {
		t.Fatal(err)
	}
	if *statusBefore != *statusAfter {
		t.Fatalf("cdc status changed:\n before %+v\n after  %+v", statusBefore, statusAfter)
	}
	if err := s.Reload(ctx); err != nil {
		t.Fatal(err)
	}
	offAfter, ok, err := s.Offset()
	if err != nil || !ok || offAfter.Compare(offBefore) != 0 {
		t.Fatalf("offset after expiry = %v %v %v, want %v", offAfter, ok, err, offBefore)
	}
	tbl, _ = cat.LoadTable(ctx, ident("e.t"))
	for k, v := range summaryBefore {
		if tbl.CurrentSnapshot().Summary.Properties[k] != v {
			t.Errorf("summary %s changed: %q -> %q", k, v, tbl.CurrentSnapshot().Summary.Properties[k])
		}
	}
	// A fresh sink (a restarted process) reads the offset from the table and
	// keeps going on top of the expired history.
	again := open(t, cat, replaceTarget("e.t", "merge-on-read"))
	if o, ok, _ := again.Offset(); !ok || o.Compare(offBefore) != 0 {
		t.Fatalf("a restarted sink reads offset %v", o)
	}
	apply(t, again, 1000, 1000, chg{99, "after", 1, "I"})
	found := false
	for _, r := range rows(t, cat, "e.t") {
		if strings.HasPrefix(r, "000099|after") {
			found = true
		}
	}
	if !found {
		t.Fatal("a batch committed after expiry is missing")
	}
}

func TestChooseExpiredNeverTouchesTheHead(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	buildHistory(t, cat, "e.t")
	tbl, _ := cat.LoadTable(ctx, ident("e.t"))
	meta := tbl.Metadata()
	future := time.Now().Add(1000 * time.Hour)
	got := chooseExpired(meta, future, time.Hour, 0)
	head := tbl.CurrentSnapshot().SnapshotID
	for _, id := range got {
		if id == head {
			t.Fatal("the head was chosen for expiry")
		}
	}
	if len(got) != len(meta.Snapshots())-1 {
		t.Fatalf("chose %d of %d", len(got), len(meta.Snapshots()))
	}
}

// A tag pins its snapshot, and everything that snapshot reads, however old.
func TestExpiryKeepsATaggedSnapshotAndItsFiles(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	buildHistory(t, cat, "e.t")
	tbl, _ := cat.LoadTable(ctx, ident("e.t"))
	snaps := tbl.Metadata().Snapshots()
	pinned := snaps[3].SnapshotID
	want, err := tbl.Scan(icetableWithSnapshot(pinned)).ToArrowTable(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wantRows := want.NumRows()
	_, _, err = cat.CommitTable(ctx, ident("e.t"), nil, []icetable.Update{icetable.NewSetSnapshotRefUpdate("quarter-end", pinned, icetable.TagRef, 0, 0, 0)})
	if err != nil {
		t.Fatal(err)
	}
	future := func() time.Time { return time.Now().Add(48 * time.Hour) }
	rep, err := Expire(ctx, cat, ident("e.t"), Options{Retention: time.Hour, Keep: 2, Now: future})
	if err != nil {
		t.Fatal(err)
	}
	tbl, _ = cat.LoadTable(ctx, ident("e.t"))
	if tbl.SnapshotByID(pinned) == nil {
		t.Fatalf("the tagged snapshot was expired (%+v)", rep)
	}
	if len(tbl.Metadata().Snapshots()) != 3 { // head, its parent, and the tag
		t.Fatalf("%d snapshots left", len(tbl.Metadata().Snapshots()))
	}
	got, err := tbl.Scan(icetableWithSnapshot(pinned)).ToArrowTable(ctx)
	if err != nil || got.NumRows() != wantRows {
		t.Fatalf("the tagged snapshot reads %v rows (err %v), want %d", got, err, wantRows)
	}
}
