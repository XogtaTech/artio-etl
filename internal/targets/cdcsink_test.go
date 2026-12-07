package targets

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

type tpos int64

func (tpos) Driver() string                  { return "tst" }
func (p tpos) Payload() string               { return fmt.Sprint(int64(p)) }
func (p tpos) Compare(o cdc.Offset) int      { return int(p - o.(tpos)) }
func (p tpos) Covers(o cdc.Offset) bool      { return p >= o.(tpos) }
func (p tpos) Merge(o cdc.Offset) cdc.Offset { return max(p, o.(tpos)) }

type tdriver struct{}

func (tdriver) Name() string { return "tst" }
func (tdriver) ParseOffset(s string) (cdc.Offset, error) {
	var n int64
	_, err := fmt.Sscan(s, &n)
	return tpos(n), err
}
func (tdriver) Open(cdc.Config) (cdc.Connector, error) { return nil, fmt.Errorf("no") }

func init() { cdc.Register(tdriver{}) }

var sinkFields = []frame.Field{
	{Name: "id", Kind: frame.KindInt}, {Name: "name", Kind: frame.KindString},
	{Name: "_cdc_op", Kind: frame.KindString}, {Name: "_cdc_seq", Kind: frame.KindInt}, {Name: "_cdc_ts", Kind: frame.KindTimestamp},
}

type chg struct {
	id   int64
	name string
	op   string
}

func batchFrame(t *testing.T, cs ...chg) *frame.Frame {
	t.Helper()
	f := frame.New(sinkFields)
	for i, c := range cs {
		name := frame.Str(c.name)
		if c.op == "D" && c.name == "" {
			name = frame.NullOf(frame.KindString)
		}
		ts := time.Date(2026, 1, 1, 0, 0, i+1, 0, time.UTC)
		if err := f.Append([]frame.Value{frame.Int(c.id), name, frame.Str(c.op), frame.Int(int64(i)), frame.Time(ts)}); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func cdcCatalog(t *testing.T) icecatalog.Catalog {
	t.Helper()
	cat, err := icecatalog.Load(context.Background(), "lake", iceberg.Properties{"type": "hadoop", "warehouse": t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	return cat
}

func replaceTarget(strategy, deletes string) contract.Target {
	return contract.Target{Block: "b", Format: "iceberg", Catalog: "lake", Table: "cdc.people", Load: contract.Load{
		Mode: "cdc", Keys: []string{"id"}, Strategy: strategy, OperationColumn: "_cdc_op", SequenceColumn: "_cdc_seq",
		Operations: &contract.Operations{Insert: []string{"I"}, Update: []string{"U"}, Delete: []string{"D"}}, DeleteMode: deletes,
	}}
}

// table is the rows of the sink's table as id -> name, with the other columns
// available through ext.
func table(t *testing.T, s *CDCSink) map[int64]string {
	t.Helper()
	if err := s.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	f, err := sources.ScanTable(context.Background(), s.Table(), iceberg.AlwaysTrue{})
	if err != nil {
		t.Fatal(err)
	}
	out := map[int64]string{}
	id, name := f.Index("id"), f.Index("name")
	for r := 0; r < f.NumRows(); r++ {
		if _, dup := out[f.At(r, id).I]; dup {
			t.Fatalf("key %d is in the table twice", f.At(r, id).I)
		}
		out[f.At(r, id).I] = f.At(r, name).S
	}
	return out
}

func same(a, b map[int64]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

func TestReplaceSinkMergesUpdatesAndDeletesInBothEncodings(t *testing.T) {
	for _, strategy := range []string{"copy-on-write", "merge-on-read"} {
		t.Run(strategy, func(t *testing.T) {
			ctx := context.Background()
			s, err := OpenCDCSink(ctx, cdcCatalog(t), replaceTarget(strategy, "hard"), "people", sinkFields)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok, _ := s.Offset(); ok {
				t.Fatal("a new table has an offset")
			}
			if _, err := s.Apply(ctx, batchFrame(t, chg{1, "ann", "I"}, chg{2, "bob", "I"}, chg{3, "cy", "I"}), false, tpos(10)); err != nil {
				t.Fatal(err)
			}
			b2 := batchFrame(t, chg{1, "ANN", "U"}, chg{2, "", "D"}, chg{4, "dee", "I"})
			if _, err := s.Apply(ctx, b2, false, tpos(20)); err != nil {
				t.Fatal(err)
			}
			want := map[int64]string{1: "ANN", 3: "cy", 4: "dee"}
			if got := table(t, s); !same(got, want) {
				t.Fatalf("table = %v, want %v", got, want)
			}
			if o, ok, err := s.Offset(); err != nil || !ok || o.Compare(tpos(20)) != 0 {
				t.Fatalf("offset = %v %v %v", o, ok, err)
			}
			// The same batch delivered again after a crash that lost nothing of
			// the table: the same table.
			if _, err := s.Apply(ctx, b2, false, tpos(20)); err != nil {
				t.Fatal(err)
			}
			if got := table(t, s); !same(got, want) {
				t.Fatalf("after re-delivery table = %v, want %v", got, want)
			}
			// The offset is in the snapshot summary as the estate's watermark.
			snap := s.Table().CurrentSnapshot()
			if snap.Summary.Properties[cdc.WatermarkColumnProp] != "cdc:tst" || snap.Summary.Properties[cdc.WatermarkValueProp] != "20" {
				t.Errorf("summary = %v", snap.Summary.Properties)
			}
			// A batch of nothing but deletes of absent keys changes no row and
			// still moves the offset.
			if _, err := s.Apply(ctx, batchFrame(t, chg{99, "", "D"}), false, tpos(30)); err != nil {
				t.Fatal(err)
			}
			if o, _, _ := s.Offset(); o.Compare(tpos(30)) != 0 {
				t.Errorf("offset after a no-op batch = %v", o)
			}
			if got := table(t, s); !same(got, want) {
				t.Fatalf("table = %v", got)
			}
			// A truncate empties the table before the batch's rows land.
			if _, err := s.Apply(ctx, batchFrame(t, chg{7, "new", "I"}), true, tpos(40)); err != nil {
				t.Fatal(err)
			}
			if got := table(t, s); !same(got, map[int64]string{7: "new"}) {
				t.Fatalf("after truncate table = %v", got)
			}
		})
	}
}

func TestSoftDeleteKeepsTheRowAndMarksIt(t *testing.T) {
	ctx := context.Background()
	s, err := OpenCDCSink(ctx, cdcCatalog(t), replaceTarget("", "soft"), "people", sinkFields)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply(ctx, batchFrame(t, chg{1, "ann", "I"}, chg{2, "bob", "I"}), false, tpos(1)); err != nil {
		t.Fatal(err)
	}
	// The log said nothing of the old row but its key; the table remembers it.
	if _, err := s.Apply(ctx, batchFrame(t, chg{2, "", "D"}), false, tpos(2)); err != nil {
		t.Fatal(err)
	}
	f, err := sources.ScanTable(ctx, s.Table(), iceberg.AlwaysTrue{})
	if err != nil {
		t.Fatal(err)
	}
	got := map[int64][2]any{}
	for r := 0; r < f.NumRows(); r++ {
		got[f.At(r, f.Index("id")).I] = [2]any{f.At(r, f.Index("name")).S, f.At(r, f.Index("is_deleted")).B}
	}
	if got[1] != [2]any{"ann", false} || got[2] != [2]any{"bob", true} || len(got) != 2 {
		t.Fatalf("rows = %v", got)
	}
}

func TestSinkCarriesAddedColumnsAndRefusesATypeChange(t *testing.T) {
	ctx := context.Background()
	s, err := OpenCDCSink(ctx, cdcCatalog(t), replaceTarget("merge-on-read", "hard"), "people", sinkFields)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply(ctx, batchFrame(t, chg{1, "ann", "I"}), false, tpos(1)); err != nil {
		t.Fatal(err)
	}
	wide := append(append([]frame.Field(nil), sinkFields[:2]...), frame.Field{Name: "note", Kind: frame.KindString},
		sinkFields[2], sinkFields[3], sinkFields[4])
	f := frame.New(wide)
	_ = f.Append([]frame.Value{frame.Int(2), frame.Str("bob"), frame.Str("hi"), frame.Str("I"), frame.Int(0), frame.Time(time.Now().UTC())})
	if _, err := s.Apply(ctx, f, false, tpos(2)); err != nil {
		t.Fatal(err)
	}
	all, err := sources.ScanTable(ctx, s.Table(), iceberg.AlwaysTrue{})
	if err != nil {
		t.Fatal(err)
	}
	note := all.Index("note")
	if note < 0 || all.NumRows() != 2 {
		t.Fatalf("columns %v rows %d", all.Names(), all.NumRows())
	}
	byID := map[int64]frame.Value{}
	for r := 0; r < all.NumRows(); r++ {
		byID[all.At(r, all.Index("id")).I] = all.At(r, note)
	}
	if !byID[1].Null || byID[2].S != "hi" {
		t.Errorf("old row's note %+v, new row's %+v", byID[1], byID[2])
	}
	// name was text; a batch that says it is a bigint is refused.
	bad := []frame.Field{{Name: "id", Kind: frame.KindInt}, {Name: "name", Kind: frame.KindInt}, sinkFields[2], sinkFields[3], sinkFields[4]}
	g := frame.New(bad)
	_ = g.Append([]frame.Value{frame.Int(3), frame.Int(5), frame.Str("I"), frame.Int(0), frame.Time(time.Now().UTC())})
	if _, err := s.Apply(ctx, g, false, tpos(3)); cdc.CodeOf(err) != "" && err == nil {
		t.Fatal("unreachable")
	} else if err == nil || !contains(err.Error(), cdc.ErrTypeChanged) {
		t.Fatalf("type change: %v", err)
	}
	if o, _, _ := s.Offset(); o.Compare(tpos(2)) != 0 {
		t.Errorf("a refused batch moved the offset to %v", o)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func TestHistorizedSinkClosesVersionsAndDeletes(t *testing.T) {
	ctx := context.Background()
	tg := contract.Target{Block: "b", Format: "iceberg", Catalog: "lake", Table: "cdc.people_hist", Load: contract.Load{
		Mode: "scd2", Keys: []string{"id"}, TrackedColumns: []string{"name"}, EffectiveFrom: "_cdc_ts", DeletedFlag: "is_deleted",
		Deletes: &contract.Deletes{DetectedBy: "operation", OperationColumn: "_cdc_op", Codes: []string{"D"}},
	}}
	s, err := OpenCDCSink(ctx, cdcCatalog(t), tg, "people", sinkFields)
	if err != nil {
		t.Fatal(err)
	}
	apply := func(off int64, cs ...chg) {
		t.Helper()
		if _, err := s.Apply(ctx, batchFrame(t, cs...), false, tpos(off)); err != nil {
			t.Fatal(err)
		}
	}
	apply(1, chg{1, "ann", "I"}, chg{2, "bob", "I"})
	apply(2, chg{1, "anna", "U"})
	apply(3, chg{2, "", "D"})
	apply(3, chg{2, "", "D"}) // delivered twice: harmless
	f, err := sources.ScanTable(ctx, s.Table(), iceberg.AlwaysTrue{})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for r := 0; r < f.NumRows(); r++ {
		to := "open"
		if !f.At(r, f.Index("effective_to")).Null {
			to = "closed"
		}
		got = append(got, fmt.Sprintf("%d/%s/current=%v/%s/deleted=%v", f.At(r, f.Index("id")).I, f.At(r, f.Index("name")).S,
			f.At(r, f.Index("is_current")).B, to, f.At(r, f.Index("is_deleted")).B))
	}
	sort.Strings(got)
	want := []string{
		"1/ann/current=false/closed/deleted=false",
		"1/anna/current=true/open/deleted=false",
		"2/bob/current=false/closed/deleted=true",
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("versions = %v\nwant       %v", got, want)
	}
	// A truncate has no honest reading here.
	if _, err := s.Apply(ctx, batchFrame(t, chg{9, "z", "I"}), true, tpos(9)); err == nil || !contains(err.Error(), cdc.ErrTruncateUnsupported) {
		t.Fatalf("truncate: %v", err)
	}
}

func TestSnapshotHasNoOffsetUntilItCompletes(t *testing.T) {
	ctx := context.Background()
	cat := cdcCatalog(t)
	s, err := OpenCDCSink(ctx, cat, replaceTarget("", "hard"), "people", sinkFields)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.BeginSnapshot(ctx, "tst"); err != nil {
		t.Fatal(err)
	}
	if err := s.AppendSnapshot(ctx, "tst", batchFrame(t, chg{1, "a", "I"}, chg{2, "b", "I"})); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := s.Offset(); ok || s.SnapshotState() != "in-progress" {
		t.Fatalf("mid-snapshot: offset %v state %q", ok, s.SnapshotState())
	}
	// A crash here; the next start begins the snapshot again and clears the
	// half it copied.
	s2, _ := OpenCDCSink(ctx, cat, replaceTarget("", "hard"), "people", sinkFields)
	if err := s2.BeginSnapshot(ctx, "tst"); err != nil {
		t.Fatal(err)
	}
	if !s2.Empty() {
		t.Error("the half-copied snapshot was not cleared")
	}
	if err := s2.AppendSnapshot(ctx, "tst", batchFrame(t, chg{5, "e", "I"})); err != nil {
		t.Fatal(err)
	}
	if err := s2.CompleteSnapshot(ctx, tpos(77)); err != nil {
		t.Fatal(err)
	}
	if o, ok, _ := s2.Offset(); !ok || o.Compare(tpos(77)) != 0 || s2.SnapshotState() != "complete" {
		t.Fatalf("after: %v %v %q", o, ok, s2.SnapshotState())
	}
	if got := table(t, s2); !same(got, map[int64]string{5: "e"}) {
		t.Fatalf("table = %v", got)
	}
	st, err := ReadCDCStatus(ctx, cat, replaceTarget("", "hard"), "people")
	if err != nil || st.Offset != "tst:77" || st.Snapshot != "complete" {
		t.Fatalf("status = %+v %v", st, err)
	}
}

// An idle stream records its position without a snapshot or a data file: the
// offset moves, the rows and the snapshot do not.
func TestCommitOffsetMovesThePositionAndNothingElse(t *testing.T) {
	ctx := context.Background()
	cat := cdcCatalog(t)
	tgt := replaceTarget("", "hard")
	s, err := OpenCDCSink(ctx, cat, tgt, "people", sinkFields)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.BeginSnapshot(ctx, "tst"); err != nil {
		t.Fatal(err)
	}
	if err := s.AppendSnapshot(ctx, "tst", batchFrame(t, chg{1, "a", "I"})); err != nil {
		t.Fatal(err)
	}
	if err := s.CompleteSnapshot(ctx, tpos(10)); err != nil {
		t.Fatal(err)
	}
	snap := s.tbl.CurrentSnapshot().SnapshotID
	if err := s.CommitOffset(ctx, tpos(250)); err != nil {
		t.Fatal(err)
	}
	if o, ok, _ := s.Offset(); !ok || o.Compare(tpos(250)) != 0 {
		t.Fatalf("offset after the heartbeat: %v %v", o, ok)
	}
	if got := s.tbl.CurrentSnapshot().SnapshotID; got != snap {
		t.Errorf("a position-only commit made a snapshot (%d -> %d)", snap, got)
	}
	if got := table(t, s); !same(got, map[int64]string{1: "a"}) {
		t.Fatalf("rows changed: %v", got)
	}
	st, err := ReadCDCStatus(ctx, cat, tgt, "people")
	if err != nil || st.Offset != "tst:250" {
		t.Fatalf("status = %+v %v", st, err)
	}
}
