package maintain

import (
	"context"
	"errors"
	"testing"

	"github.com/xogtatech/snook-etl/internal/targets"
)

// script is a history with every shape that matters to a compaction of a
// historized table: updates of the same key several times, a delete, a
// re-insert of a deleted key, a delete of a re-inserted key, keys that are never
// touched again, and an update that changes nothing the table tracks.
func script() [][]chg {
	return [][]chg{
		{{1, "ann", 10, "I"}, {2, "bob", 20, "I"}, {3, "cy", 30, "I"}, {4, "dee", 40, "I"}, {5, "eve", 50, "I"}},
		{{1, "anna", 10, "U"}, {2, "bob", 21, "U"}, {3, "", 0, "D"}},
		{{1, "anna", 11, "U"}, {3, "cyrus", 31, "I"}, {6, "fay", 60, "I"}},
		{{1, "", 0, "D"}, {2, "bobby", 21, "U"}, {4, "dee", 40, "U"}},
		{{1, "ann2", 12, "I"}, {5, "", 0, "D"}, {3, "cy3", 32, "U"}},
		{{1, "ann3", 13, "U"}, {2, "bobby", 22, "U"}, {3, "cy4", 33, "U"}, {4, "dede", 41, "U"}, {6, "faye", 61, "U"}},
		{{2, "", 0, "D"}, {7, "gus", 70, "I"}, {5, "eve2", 51, "I"}},
		{{7, "gus", 71, "U"}, {5, "", 0, "D"}},
	}
}

func TestCompactingAHistorizedTableKeepsEveryVersion(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	mor := open(t, cat, histTarget("h.mor", "merge-on-read"))
	moc := open(t, cat, histTarget("h.compacted", "merge-on-read"))
	cow := open(t, cat, histTarget("h.cow", "copy-on-write"))

	compactions := 0
	for i, b := range script() {
		off := int64(i + 1)
		for _, s := range []*targets.CDCSink{mor, moc, cow} {
			apply(t, s, off, i+1, b...)
		}
		if i == 2 || i == 4 || i == len(script())-1 {
			// The compacted twin is compacted three times: twice mid-history,
			// with later batches landing on top of the rewrite, and once at the end.
			rep, err := Compact(ctx, cat, ident("h.compacted"), Options{})
			if err != nil {
				t.Fatal(err)
			}
			if rep.Nothing || rep.NewSnapshot == 0 || rep.DeleteFilesRemoved == 0 {
				t.Fatalf("compaction %d did nothing useful: %+v", compactions, rep)
			}
			compactions++
			if _, del := counts(t, cat, "h.compacted"); del != 0 {
				t.Fatalf("compaction %d left %d delete files in a table with no data older than them", compactions, del)
			}
		}
		// After every single batch, compacted or not, the three agree.
		a, b2, c := rows(t, cat, "h.mor"), rows(t, cat, "h.compacted"), rows(t, cat, "h.cow")
		if d := diffRows(a, b2); d != "" {
			t.Fatalf("after batch %d the compacted history differs from the uncompacted one:\n%s", i+1, d)
		}
		if d := diffRows(a, c); d != "" {
			t.Fatalf("after batch %d merge-on-read differs from copy-on-write:\n%s", i+1, d)
		}
	}
	_, mdel := counts(t, cat, "h.mor")
	if mdel == 0 {
		t.Fatal("the uncompacted twin has no delete files, so the comparison proves nothing")
	}
	// The history is really there: key 1 was inserted, renamed twice, deleted,
	// re-inserted and renamed, so it has five versions.
	n := 0
	for _, r := range rows(t, cat, "h.compacted") {
		if len(r) > 6 && r[:6] == "000001" {
			n++
		}
	}
	if n < 5 {
		t.Fatalf("key 1 has %d versions after compaction, want at least 5", n)
	}
	// The sink keeps working on top of a compacted table.
	for _, s := range []*targets.CDCSink{mor, moc, cow} {
		apply(t, s, 100, 100, chg{1, "ann4", 14, "U"}, chg{9, "ivy", 90, "I"})
	}
	if d := diffRows(rows(t, cat, "h.mor"), rows(t, cat, "h.compacted")); d != "" {
		t.Fatalf("after a batch on a compacted table:\n%s", d)
	}
	if d := diffRows(rows(t, cat, "h.cow"), rows(t, cat, "h.compacted")); d != "" {
		t.Fatalf("copy-on-write vs compacted:\n%s", d)
	}
}

func TestCompactingAReplaceTableMatchesCopyOnWrite(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	mor := open(t, cat, replaceTarget("r.mor", "merge-on-read"))
	moc := open(t, cat, replaceTarget("r.compacted", "merge-on-read"))
	cow := open(t, cat, replaceTarget("r.cow", "copy-on-write"))
	for i, b := range script() {
		for _, s := range []*targets.CDCSink{mor, moc, cow} {
			apply(t, s, int64(i+1), i+1, b...)
		}
		if i%3 == 2 {
			if _, err := Compact(ctx, cat, ident("r.compacted"), Options{}); err != nil {
				t.Fatal(err)
			}
		}
		if d := diffRows(rows(t, cat, "r.mor"), rows(t, cat, "r.compacted")); d != "" {
			t.Fatalf("batch %d compacted vs uncompacted:\n%s", i+1, d)
		}
		if d := diffRows(rows(t, cat, "r.cow"), rows(t, cat, "r.compacted")); d != "" {
			t.Fatalf("batch %d compacted vs copy-on-write:\n%s", i+1, d)
		}
	}
}

func TestACompactedTableHasNoDeleteFilesAndOneFile(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	s := open(t, cat, replaceTarget("r.t", "merge-on-read"))
	for i, b := range script() {
		apply(t, s, int64(i+1), i+1, b...)
	}
	d0, e0 := counts(t, cat, "r.t")
	if d0 < 5 || e0 < 5 {
		t.Fatalf("setup: %d data files, %d delete files", d0, e0)
	}
	rep, err := Compact(ctx, cat, ident("r.t"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	d1, e1 := counts(t, cat, "r.t")
	if d1 != 1 || e1 != 0 {
		t.Fatalf("after: %d data files and %d delete files, want 1 and 0 (report %+v)", d1, e1, rep)
	}
	if rep.DataFilesBefore != d0 || rep.DeleteFilesBefore != e0 || rep.DataFilesAfter != 1 || rep.DeleteFilesAfter != 0 || rep.DeleteFilesRemoved != e0 {
		t.Fatalf("report disagrees with the table: %+v (before %d/%d)", rep, d0, e0)
	}
	// Run again: nothing to do, and no snapshot is made to say so.
	tbl, _ := cat.LoadTable(ctx, ident("r.t"))
	before := tbl.CurrentSnapshot().SnapshotID
	rep, err = Compact(ctx, cat, ident("r.t"), Options{})
	if err != nil || !rep.Nothing {
		t.Fatalf("second run: %+v %v", rep, err)
	}
	tbl, _ = cat.LoadTable(ctx, ident("r.t"))
	if tbl.CurrentSnapshot().SnapshotID != before {
		t.Fatal("a compaction with nothing to do committed a snapshot")
	}
}

// The rewritten file must take the rewrite's own sequence number, otherwise the
// equality deletes that were applied while reading would be applied a second
// time, to rows they were never meant for. Checked on the files themselves.
func TestRewrittenFilesTakeTheCommitsSequenceNumber(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	s := open(t, cat, replaceTarget("r.t", "merge-on-read"))
	for i, b := range script() {
		apply(t, s, int64(i+1), i+1, b...)
	}
	if _, err := Compact(ctx, cat, ident("r.t"), Options{}); err != nil {
		t.Fatal(err)
	}
	tbl, _ := cat.LoadTable(ctx, ident("r.t"))
	snap := tbl.CurrentSnapshot()
	fs, _ := tbl.FS(ctx)
	l, err := loadLive(ctx, fs, snap)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range l.Data {
		if f.Seq != snap.SequenceNumber {
			t.Errorf("rewritten file %s has data sequence number %d, the commit's is %d", f.Path, f.Seq, snap.SequenceNumber)
		}
	}
	if snap.Summary.Operation != "replace" {
		t.Errorf("operation = %q, want replace", snap.Summary.Operation)
	}
	// The stream's position survives on the newest snapshot.
	sink := open(t, cat, replaceTarget("r.t", "merge-on-read"))
	if o, ok, err := sink.Offset(); err != nil || !ok || o.Compare(tpos(int64(len(script())))) != 0 {
		t.Fatalf("offset after compaction = %v %v %v", o, ok, err)
	}
	if snap.Summary.Properties["snook-load.watermark-value"] != "8" || snap.Summary.Properties["snook-load.watermark-column"] != "cdc:mtst" {
		t.Errorf("the replace snapshot lost the watermark: %v", snap.Summary.Properties)
	}
}

func TestDryRunChangesNothing(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	s := open(t, cat, replaceTarget("r.t", "merge-on-read"))
	for i, b := range script() {
		apply(t, s, int64(i+1), i+1, b...)
	}
	tbl, _ := cat.LoadTable(ctx, ident("r.t"))
	head := tbl.CurrentSnapshot().SnapshotID
	d0, e0 := counts(t, cat, "r.t")
	rep, err := Compact(ctx, cat, ident("r.t"), Options{DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	if !rep.DryRun || rep.FilesRewritten != d0 || rep.DeleteFilesRemoved != e0 || rep.NewSnapshot != 0 {
		t.Fatalf("dry run report = %+v", rep)
	}
	tbl, _ = cat.LoadTable(ctx, ident("r.t"))
	if tbl.CurrentSnapshot().SnapshotID != head {
		t.Fatal("a dry run committed")
	}
}

// --- conflict ---------------------------------------------------------------

// A batch of the stream lands after the rewrite has read and before it commits,
// with an equality delete for a key the rewritten files hold. The rewrite must
// notice, throw its files away and start over from the new snapshot; the
// delete must still be in force afterwards.
func TestARewriteThatLostARaceToADeleteStartsOver(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	s := open(t, cat, replaceTarget("r.t", "merge-on-read"))
	for i, b := range script()[:4] {
		apply(t, s, int64(i+1), i+1, b...)
	}
	racing := open(t, cat, replaceTarget("r.t", "merge-on-read"))
	fired := 0
	rep, err := Compact(ctx, cat, ident("r.t"), Options{AfterWrite: func() {
		if fired == 0 {
			// Key 4 is deleted in the middle of the compaction.
			apply(t, racing, 50, 50, chg{4, "", 0, "D"}, chg{8, "hal", 80, "I"})
		}
		fired++
	}})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Conflicts != 1 || rep.Attempts != 2 || rep.NewSnapshot == 0 {
		t.Fatalf("report = %+v", rep)
	}
	for _, r := range rows(t, cat, "r.t") {
		if len(r) >= 6 && r[:6] == "000004" {
			t.Fatalf("the delete that landed during the rewrite was lost: %s", r)
		}
	}
	// The files the first attempt wrote are gone, not left behind.
	tbl, _ := cat.LoadTable(ctx, ident("r.t"))
	fs, _ := tbl.FS(ctx)
	l, _ := loadLive(ctx, fs, tbl.CurrentSnapshot())
	if len(l.Data) != 1 || len(l.Deletes) != 0 {
		t.Fatalf("live: %d data, %d deletes", len(l.Data), len(l.Deletes))
	}
}

// With the check off the same race loses the delete. This is the test that
// shows the one above is testing something: the only difference between the two
// is the switch.
func TestWithValidationOffTheSameRaceLosesTheDelete(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	s := open(t, cat, replaceTarget("r.t", "merge-on-read"))
	for i, b := range script()[:4] {
		apply(t, s, int64(i+1), i+1, b...)
	}
	racing := open(t, cat, replaceTarget("r.t", "merge-on-read"))
	TestingDisableValidation = true
	defer func() { TestingDisableValidation = false }()
	fired := false
	rep, err := Compact(ctx, cat, ident("r.t"), Options{AfterWrite: func() {
		if !fired {
			fired = true
			apply(t, racing, 50, 50, chg{4, "", 0, "D"})
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Conflicts != 0 {
		t.Fatalf("the check ran with the switch off: %+v", rep)
	}
	found := false
	for _, r := range rows(t, cat, "r.t") {
		if len(r) >= 6 && r[:6] == "000004" {
			found = true
		}
	}
	if !found {
		t.Fatal("with validation off the delete should have been lost (key 4 resurrected); it was not, so the race test above proves nothing")
	}
}

func TestAnEndlesslyRacingWriterExhaustsTheAttempts(t *testing.T) {
	ctx := context.Background()
	cat := newCatalog(t)
	s := open(t, cat, replaceTarget("r.t", "merge-on-read"))
	for i, b := range script()[:4] {
		apply(t, s, int64(i+1), i+1, b...)
	}
	n := int64(100)
	_, err := Compact(ctx, cat, ident("r.t"), Options{MaxAttempts: 3, AfterWrite: func() {
		n++
		apply(t, s, n, int(n), chg{1, "x", n, "U"})
	}})
	if !errors.Is(err, ErrTooManyConflicts) {
		t.Fatalf("err = %v", err)
	}
	// Nothing was committed by the failed rewrites and the table still reads.
	if _, err := cat.LoadTable(ctx, ident("r.t")); err != nil {
		t.Fatal(err)
	}
}
