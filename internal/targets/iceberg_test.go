package targets

// Both merge encodings, against real Iceberg tables in a temp warehouse.
//
// The point of these tests is the one in TestBothEncodingsProduceTheSameTable:
// copy-on-write and merge-on-read are selected by what the target supports, so
// a document's result must not depend on which one ran. Everything else here
// exists to make that comparison trustworthy.

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	_ "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog/hadoop"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// customers is the table both encodings merge into: three rows, one of which
// the merge updates and one of which it must leave alone.
func customerFixture(t *testing.T, formatVersion int) (icecatalog.Catalog, *icetable.Table) {
	t.Helper()
	ctx := context.Background()

	cat, err := icecatalog.Load(ctx, "lake", iceberg.Properties{
		"type": "hadoop", "warehouse": t.TempDir(),
	})
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "cust_id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "city", Type: iceberg.PrimitiveTypes.String},
	)
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"dim"}, nil); err != nil {
		t.Fatalf("namespace: %v", err)
	}
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"dim", "customers"}, schema,
		icecatalog.WithProperties(iceberg.Properties{
			"format-version": fmt.Sprint(formatVersion),
		}))
	if err != nil {
		t.Fatalf("create table: %v", err)
	}
	if got := tbl.Metadata().FormatVersion(); got != formatVersion {
		t.Fatalf("table is v%d, wanted v%d", got, formatVersion)
	}

	seed := frameOf(t, [][2]any{{int64(1), "London"}, {int64(2), "Paris"}, {int64(3), "Berlin"}})
	if _, err := MergeIceberg(ctx, tbl, seed, MergeSpec{
		Keys: []string{"cust_id"}, Strategy: EncodingCopyOnWrite, Retention: RetainNothing,
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	return cat, reload(t, cat)
}

func frameOf(t *testing.T, rows [][2]any) *frame.Frame {
	t.Helper()
	f := frame.NewSized([]frame.Field{
		{Name: "cust_id", Kind: frame.KindInt},
		{Name: "city", Kind: frame.KindString},
	}, len(rows))
	for _, r := range rows {
		if err := f.Append([]frame.Value{
			frame.Int(r[0].(int64)), frame.Str(r[1].(string)),
		}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	return f
}

func reload(t *testing.T, cat icecatalog.Catalog) *icetable.Table {
	t.Helper()
	tbl, err := cat.LoadTable(context.Background(), icetable.Identifier{"dim", "customers"})
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	return tbl
}

// contents reads the table back as "id=city" pairs, sorted, so two tables can
// be compared regardless of the file layout underneath them.
func contents(t *testing.T, tbl *icetable.Table) []string {
	t.Helper()
	ctx := context.Background()
	_, recs, err := tbl.Scan().ToArrowRecords(ctx)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	var out []string
	for rec, err := range recs {
		if err != nil {
			t.Fatalf("scan records: %v", err)
		}
		ids := rec.Column(0)
		cities := rec.Column(1)
		for i := 0; i < int(rec.NumRows()); i++ {
			out = append(out, fmt.Sprintf("%v=%v",
				ids.ValueStr(i), cities.ValueStr(i)))
		}
		_ = arrow.Record(rec)
	}
	sort.Strings(out)
	return out
}

// The result a document gets must not depend on which encoding the target's
// format version selected. This is the test the whole two-path design rests on.
func TestBothEncodingsProduceTheSameTable(t *testing.T) {
	// cust_id 2 changes city; 4 is new; 1 and 3 must survive untouched.
	batch := [][2]any{{int64(2), "Lyon"}, {int64(4), "Madrid"}}

	results := map[Encoding][]string{}
	for _, tc := range []struct {
		version  int
		strategy string
		want     Encoding
	}{
		// Both encodings are asked for by name: since copy-on-write became the
		// default, the encoding no longer follows from the format version.
		{1, EncodingCopyOnWrite, CopyOnWrite},
		{2, EncodingMergeOnRead, MergeOnRead},
	} {
		cat, tbl := customerFixture(t, tc.version)
		res, err := MergeIceberg(context.Background(), tbl, frameOf(t, batch),
			MergeSpec{Keys: []string{"cust_id"}, Retention: RetainNothing, Strategy: tc.strategy})
		if err != nil {
			t.Fatalf("v%d merge: %v", tc.version, err)
		}
		if res.Encoding != tc.want {
			t.Fatalf("v%d selected %q, want %q", tc.version, res.Encoding, tc.want)
		}
		results[tc.want] = contents(t, reload(t, cat))
	}

	want := []string{"1=London", "2=Lyon", "3=Berlin", "4=Madrid"}
	sort.Strings(want)
	for enc, got := range results {
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("%s produced %v, want %v", enc, got, want)
		}
	}
}

// The default does not vary with the target: copy-on-write is what a spec
// that says nothing gets, on a table that could hold deletes as much as on
// one that could not.
func TestTheDefaultIsCopyOnWriteWhateverTheTargetSupports(t *testing.T) {
	for _, tc := range []struct {
		version int
		want    Encoding
	}{{1, CopyOnWrite}, {2, CopyOnWrite}} {
		_, tbl := customerFixture(t, tc.version)
		res, err := MergeIceberg(context.Background(), tbl,
			frameOf(t, [][2]any{{int64(9), "Oslo"}}), MergeSpec{Keys: []string{"cust_id"}, Retention: RetainNothing})
		if err != nil {
			t.Fatalf("v%d: %v", tc.version, err)
		}
		if res.Encoding != tc.want || res.FormatVersion != tc.version {
			t.Fatalf("v%d reported %+v", tc.version, res)
		}
	}
}

// A merge-on-read commit must carry a delete file; without one the new rows
// would be added beside their predecessors rather than superseding them.
func TestMergeOnReadWritesADeleteFile(t *testing.T) {
	_, tbl := customerFixture(t, 2)
	res, err := MergeIceberg(context.Background(), tbl,
		frameOf(t, [][2]any{{int64(2), "Lyon"}}),
		MergeSpec{Keys: []string{"cust_id"}, Retention: RetainNothing, Strategy: EncodingMergeOnRead})
	if err != nil {
		t.Fatal(err)
	}
	if res.DeleteFiles == 0 {
		t.Fatal("merge-on-read committed no delete file")
	}
}

// Copy-on-write leaves a table any reader can read: data files only, no
// deletes. That is the property it is chosen for.
func TestCopyOnWriteLeavesNoDeleteFiles(t *testing.T) {
	_, tbl := customerFixture(t, 2) // v2 supports deletes; CoW must still not write one
	res, err := MergeIceberg(context.Background(), tbl,
		frameOf(t, [][2]any{{int64(2), "Lyon"}}),
		MergeSpec{Keys: []string{"cust_id"}, Strategy: EncodingCopyOnWrite, Retention: RetainNothing})
	if err != nil {
		t.Fatal(err)
	}
	if res.Encoding != CopyOnWrite || res.DeleteFiles != 0 {
		t.Fatalf("result = %+v", res)
	}
}

func TestAnExplicitMergeOnReadIsRefusedOnAV1Table(t *testing.T) {
	_, tbl := customerFixture(t, 1)
	_, err := MergeIceberg(context.Background(), tbl,
		frameOf(t, [][2]any{{int64(2), "Lyon"}}),
		MergeSpec{Keys: []string{"cust_id"}, Strategy: EncodingMergeOnRead, Retention: RetainNothing})
	if err == nil {
		t.Fatal("merge-on-read on a v1 table must be refused")
	}
	if !strings.Contains(err.Error(), "UNSUPPORTED_MERGE_ENCODING") {
		t.Fatalf("error = %v", err)
	}
}

// A merge with no key is an append wearing the wrong name, and would replace
// the table under an unfiltered overwrite. It must be refused, not run.
func TestAMergeWithoutKeysIsRefused(t *testing.T) {
	_, tbl := customerFixture(t, 2)
	_, err := MergeIceberg(context.Background(), tbl,
		frameOf(t, [][2]any{{int64(2), "Lyon"}}), MergeSpec{})
	if err == nil || !strings.Contains(err.Error(), "MISSING_MERGE_KEYS") {
		t.Fatalf("error = %v", err)
	}
}

func TestAKeyTheFrameDoesNotCarryIsRefused(t *testing.T) {
	_, tbl := customerFixture(t, 2)
	_, err := MergeIceberg(context.Background(), tbl,
		frameOf(t, [][2]any{{int64(2), "Lyon"}}), MergeSpec{Keys: []string{"nope"}, Retention: RetainNothing})
	if err == nil || !strings.Contains(err.Error(), "UNKNOWN_MERGE_KEY") {
		t.Fatalf("error = %v", err)
	}
}

// An empty batch supersedes nothing. The filter must be AlwaysFalse rather than
// AlwaysTrue, or a copy-on-write merge of no rows would empty the table.
func TestAnEmptyBatchLeavesTheTableAlone(t *testing.T) {
	cat, tbl := customerFixture(t, 1)
	before := contents(t, tbl)

	empty := frame.NewSized([]frame.Field{
		{Name: "cust_id", Kind: frame.KindInt},
		{Name: "city", Kind: frame.KindString},
	}, 0)
	if _, err := MergeIceberg(context.Background(), tbl, empty,
		MergeSpec{Keys: []string{"cust_id"}, Retention: RetainNothing}); err != nil {
		t.Fatalf("merge: %v", err)
	}
	if after := contents(t, reload(t, cat)); strings.Join(after, ",") != strings.Join(before, ",") {
		t.Fatalf("empty merge changed the table: %v -> %v", before, after)
	}
}

// historizedFixture is a dimension that already holds history: cust_id 2 has a
// closed version and an open one.
func historizedFixture(t *testing.T, formatVersion int) (icecatalog.Catalog, *icetable.Table) {
	t.Helper()
	ctx := context.Background()

	cat, err := icecatalog.Load(ctx, "lake", iceberg.Properties{
		"type": "hadoop", "warehouse": t.TempDir(),
	})
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "cust_id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "city", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: "is_current", Type: iceberg.PrimitiveTypes.Bool},
		iceberg.NestedField{ID: 4, Name: "effective_from", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 5, Name: "effective_to", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 6, Name: "is_deleted", Type: iceberg.PrimitiveTypes.Bool},
		iceberg.NestedField{ID: 7, Name: "op", Type: iceberg.PrimitiveTypes.String},
	)
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"dim"}, nil); err != nil {
		t.Fatalf("namespace: %v", err)
	}
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"dim", "customers"}, schema,
		icecatalog.WithProperties(iceberg.Properties{"format-version": fmt.Sprint(formatVersion)}))
	if err != nil {
		t.Fatalf("create table: %v", err)
	}

	seed := historyFrame(t, []histRow{
		{1, "London", true, 100, 0, "u"},
		{2, "Paris", false, 100, 200, "u"}, // closed history: must survive every later merge
		{2, "Lyon", true, 200, 0, "u"},     // the open version
	})
	if _, err := MergeIceberg(ctx, tbl, seed, MergeSpec{
		Keys: []string{"cust_id", "city"}, Strategy: EncodingCopyOnWrite, Retention: RetainNothing,
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	return cat, reload(t, cat)
}

type histRow struct {
	id      int64
	city    string
	current bool
	from    int64
	to      int64 // 0 means open
	op      string
}

func historyFrame(t *testing.T, rows []histRow) *frame.Frame {
	t.Helper()
	f := frame.NewSized([]frame.Field{
		{Name: "cust_id", Kind: frame.KindInt},
		{Name: "city", Kind: frame.KindString},
		{Name: "is_current", Kind: frame.KindBool},
		{Name: "effective_from", Kind: frame.KindInt},
		{Name: "effective_to", Kind: frame.KindInt},
		{Name: "is_deleted", Kind: frame.KindBool},
		{Name: "op", Kind: frame.KindString},
	}, len(rows))
	for _, r := range rows {
		end := frame.NullOf(frame.KindInt)
		if r.to != 0 {
			end = frame.Int(r.to)
		}
		if err := f.Append([]frame.Value{
			frame.Int(r.id), frame.Str(r.city), frame.Bool(r.current),
			frame.Int(r.from), end, frame.Bool(false), frame.Str(r.op),
		}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	return f
}

func historyContents(t *testing.T, tbl *icetable.Table) []string {
	t.Helper()
	_, recs, err := tbl.Scan().ToArrowRecords(context.Background())
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	var out []string
	for rec, err := range recs {
		if err != nil {
			t.Fatalf("records: %v", err)
		}
		for i := 0; i < int(rec.NumRows()); i++ {
			out = append(out, fmt.Sprintf("%s=%s/%s/%s/%s",
				rec.Column(0).ValueStr(i), rec.Column(1).ValueStr(i),
				rec.Column(2).ValueStr(i), rec.Column(4).ValueStr(i),
				rec.Column(5).ValueStr(i)))
		}
	}
	sort.Strings(out)
	return out
}

// The defect this whole retention model exists to prevent: a merge keyed on
// cust_id alone matches every version of that customer, so a historized
// dimension loses its closed rows and reports success. Under merge-on-read the
// next compaction makes that permanent.
//
// Both encodings must leave "2=Paris/false" exactly where it was.
func TestAHistorizedMergeNeverTouchesClosedVersions(t *testing.T) {
	for _, version := range []int{1, 2} {
		cat, tbl := historizedFixture(t, version)
		res, err := MergeIceberg(context.Background(), tbl,
			historyFrame(t, []histRow{{2, "Nice", true, 300, 0, "u"}}),
			MergeSpec{
				Keys:      []string{"cust_id"},
				Retention: RetainHistory,
				History: &HistorySpec{
					CurrentFlag:   "is_current",
					EffectiveTo:   "effective_to",
					EffectiveFrom: "effective_from",
					DeletedFlag:   "is_deleted",
				},
			})
		if err != nil {
			t.Fatalf("v%d merge: %v", version, err)
		}
		got := historyContents(t, reload(t, cat))

		// Already-closed history, untouched.
		if !slicesContain(got, "2=Paris/false/200/false") {
			t.Fatalf("v%d discarded closed history: %v", version, got)
		}
		// The version that was open is preserved, now carrying the end date at
		// which the incoming version starts. This is the row a plain upsert
		// destroyed, and the reason compaction is safe: it survives as data.
		if !slicesContain(got, "2=Lyon/false/300/false") {
			t.Fatalf("v%d did not close the open row: %v", version, got)
		}
		// The incoming version is the only open one for the key.
		if !slicesContain(got, "2=Nice/true/(null)/false") {
			t.Fatalf("v%d did not land the new version: %v", version, got)
		}
		if !slicesContain(got, "1=London/true/(null)/false") {
			t.Fatalf("v%d touched an unrelated key: %v", version, got)
		}
		if res.RowsClosed != 1 {
			t.Fatalf("v%d reported %d rows closed, want 1", version, res.RowsClosed)
		}
	}
}

// A key the table has no open row for is an insert: it contributes its own row
// and closes nothing.
func TestAnUnseenKeyIsInsertedAndClosesNothing(t *testing.T) {
	cat, tbl := historizedFixture(t, 2)
	res, err := MergeIceberg(context.Background(), tbl,
		historyFrame(t, []histRow{{9, "Oslo", true, 300, 0, "u"}}),
		MergeSpec{
			Keys:      []string{"cust_id"},
			Retention: RetainHistory,
			History: &HistorySpec{
				CurrentFlag: "is_current", EffectiveTo: "effective_to",
				EffectiveFrom: "effective_from", DeletedFlag: "is_deleted",
			},
		})
	if err != nil {
		t.Fatal(err)
	}
	if res.RowsClosed != 0 {
		t.Fatalf("closed %d rows for a key with no open version", res.RowsClosed)
	}
	got := historyContents(t, reload(t, cat))
	for _, want := range []string{"9=Oslo/true/(null)/false", "2=Lyon/true/(null)/false", "2=Paris/false/200/false"} {
		if !slicesContain(got, want) {
			t.Fatalf("missing %s in %v", want, got)
		}
	}
}

func slicesContain(hay []string, needle string) bool {
	for _, h := range hay {
		if h == needle {
			return true
		}
	}
	return false
}

// Retention has no default because the two readings differ in whether the
// table's earlier versions still exist afterwards.
func TestRetentionMustBeDeclared(t *testing.T) {
	_, tbl := customerFixture(t, 2)
	_, err := MergeIceberg(context.Background(), tbl,
		frameOf(t, [][2]any{{int64(2), "Lyon"}}), MergeSpec{Keys: []string{"cust_id"}})
	if err == nil || !strings.Contains(err.Error(), "MISSING_RETENTION") {
		t.Fatalf("error = %v", err)
	}
}

func TestAHistorizedMergeMustNameItsIntervalColumns(t *testing.T) {
	_, tbl := customerFixture(t, 2)
	_, err := MergeIceberg(context.Background(), tbl,
		frameOf(t, [][2]any{{int64(2), "Lyon"}}),
		MergeSpec{Keys: []string{"cust_id"}, Retention: RetainHistory})
	if err == nil || !strings.Contains(err.Error(), "MISSING_HISTORY_COLUMNS") {
		t.Fatalf("error = %v", err)
	}
}

func scd2Spec() MergeSpec {
	return MergeSpec{
		Keys:      []string{"cust_id"},
		Retention: RetainHistory,
		History: &HistorySpec{
			CurrentFlag: "is_current", EffectiveTo: "effective_to",
			EffectiveFrom: "effective_from", DeletedFlag: "is_deleted",
		},
		Deletes: &DeleteSpec{OperationColumn: "op", Codes: []string{"d"}},
	}
}

// A delete must never remove a row. It closes the key's open version and marks
// that version deleted, so every value the row held is still in the table and
// the deletion is a fact recorded on it rather than an absence.
func TestADeleteClosesTheRowAndRemovesNothing(t *testing.T) {
	for _, version := range []int{1, 2} {
		cat, tbl := historizedFixture(t, version)
		res, err := MergeIceberg(context.Background(), tbl,
			historyFrame(t, []histRow{{2, "Lyon", true, 300, 0, "d"}}), scd2Spec())
		if err != nil {
			t.Fatalf("v%d: %v", version, err)
		}
		got := historyContents(t, reload(t, cat))

		// The version that was open is closed, marked deleted, and still holds
		// its values.
		if !slicesContain(got, "2=Lyon/false/300/true") {
			t.Fatalf("v%d did not close-and-mark the deleted row: %v", version, got)
		}
		// Earlier history is untouched and is NOT marked deleted: the flag
		// records which version the deletion ended, not that the key ever died.
		if !slicesContain(got, "2=Paris/false/200/false") {
			t.Fatalf("v%d disturbed earlier history: %v", version, got)
		}
		// No open version remains for the key, which is what a delete means.
		for _, row := range got {
			if strings.HasPrefix(row, "2=") && strings.Contains(row, "/true/") {
				t.Fatalf("v%d left the key open after a delete: %v", version, got)
			}
		}
		if res.RowsDeleted != 1 || res.RowsClosed != 1 {
			t.Fatalf("v%d reported %+v", version, res)
		}
	}
}

// A version ended by an update and one ended by a deletion are both closed
// rows; the flag is the only thing that tells them apart.
func TestTheFlagDistinguishesSupersededFromDeleted(t *testing.T) {
	cat, tbl := historizedFixture(t, 2)
	if _, err := MergeIceberg(context.Background(), tbl,
		historyFrame(t, []histRow{{2, "Nice", true, 300, 0, "u"}}), scd2Spec()); err != nil {
		t.Fatal(err)
	}
	if got := historyContents(t, reload(t, cat)); !slicesContain(got, "2=Lyon/false/300/false") {
		t.Fatalf("a superseded version must not be marked deleted: %v", got)
	}
}

// Replaying a delete must stay harmless: counted, never failed, and it must not
// invent a row for a key the table does not hold open.
func TestADeleteForAnAbsentKeyIsCountedNotFailed(t *testing.T) {
	cat, tbl := historizedFixture(t, 2)
	before := historyContents(t, tbl)
	res, err := MergeIceberg(context.Background(), tbl,
		historyFrame(t, []histRow{{77, "Nowhere", true, 300, 0, "d"}}), scd2Spec())
	if err != nil {
		t.Fatalf("a delete for an absent key must not fail: %v", err)
	}
	if res.MissingDeletes != 1 || res.RowsClosed != 0 {
		t.Fatalf("reported %+v", res)
	}
	if after := historyContents(t, reload(t, cat)); strings.Join(after, ",") != strings.Join(before, ",") {
		t.Fatalf("an absent-key delete changed the table: %v -> %v", before, after)
	}
}

// The flag is required even where a batch carries no deletes: a table without
// the column leaves removing the row as the only way to express one, and adding
// it later means rewriting the table.
func TestTheDeletedFlagIsRequired(t *testing.T) {
	_, tbl := historizedFixture(t, 2)
	spec := scd2Spec()
	spec.History.DeletedFlag = ""
	_, err := MergeIceberg(context.Background(), tbl,
		historyFrame(t, []histRow{{2, "Nice", true, 300, 0, "u"}}), spec)
	if err == nil || !strings.Contains(err.Error(), "MISSING_DELETED_FLAG") {
		t.Fatalf("error = %v", err)
	}
}

func snapshotSpec(at int64) MergeSpec {
	s := scd2Spec()
	s.Completeness = Snapshot
	v := frame.Int(at)
	s.SnapshotAt = &v
	s.TrackedColumns = []string{"city"}
	return s
}

// The delete that arrives as silence. A key the snapshot stops carrying has
// been deleted at the source, and must be closed and marked — not left open
// forever, which is what a delta merge would do with it.
func TestAKeyAbsentFromASnapshotIsClosedAsDeleted(t *testing.T) {
	for _, version := range []int{1, 2} {
		cat, tbl := historizedFixture(t, version)
		// The snapshot carries customer 1 only. Customer 2 has gone.
		res, err := MergeIceberg(context.Background(), tbl,
			historyFrame(t, []histRow{{1, "London", true, 400, 0, "u"}}),
			snapshotSpec(400))
		if err != nil {
			t.Fatalf("v%d: %v", version, err)
		}
		got := historyContents(t, reload(t, cat))

		if !slicesContain(got, "2=Lyon/false/400/true") {
			t.Fatalf("v%d did not close the absent key: %v", version, got)
		}
		if !slicesContain(got, "2=Paris/false/200/false") {
			t.Fatalf("v%d disturbed earlier history: %v", version, got)
		}
		if res.AbsentDeletes != 1 {
			t.Fatalf("v%d reported %+v", version, res)
		}
	}
}

// The same batch under delta says nothing about the key it omits, and must
// leave it open. Getting this backwards in either direction is the whole
// reason completeness is declared: a delta read as a snapshot closes every key
// it does not mention.
func TestADeltaSaysNothingAboutTheKeysItOmits(t *testing.T) {
	cat, tbl := historizedFixture(t, 2)
	res, err := MergeIceberg(context.Background(), tbl,
		historyFrame(t, []histRow{{1, "Leeds", true, 400, 0, "u"}}), scd2Spec())
	if err != nil {
		t.Fatal(err)
	}
	if res.AbsentDeletes != 0 {
		t.Fatalf("a delta closed an absent key: %+v", res)
	}
	if got := historyContents(t, reload(t, cat)); !slicesContain(got, "2=Lyon/true/(null)/false") {
		t.Fatalf("a delta closed a key it never mentioned: %v", got)
	}
}

// Without change detection a snapshot source rewrites the whole dimension every
// run, so a year of daily loads makes a year of identical versions.
func TestAnUnchangedKeyOpensNoNewVersion(t *testing.T) {
	cat, tbl := historizedFixture(t, 2)
	before := historyContents(t, tbl)

	// Both keys exactly as the table already holds them.
	res, err := MergeIceberg(context.Background(), tbl,
		historyFrame(t, []histRow{
			{1, "London", true, 400, 0, "u"},
			{2, "Lyon", true, 400, 0, "u"},
		}), snapshotSpec(400))
	if err != nil {
		t.Fatal(err)
	}
	if res.RowsUnchanged != 2 || res.RowsClosed != 0 {
		t.Fatalf("reported %+v", res)
	}
	if after := historyContents(t, reload(t, cat)); strings.Join(after, ",") != strings.Join(before, ",") {
		t.Fatalf("an unchanged snapshot rewrote the table:\n before %v\n after  %v", before, after)
	}
}

// A snapshot that changes one key must close only that one, and must not
// disturb the key that stayed the same.
func TestASnapshotClosesOnlyWhatChanged(t *testing.T) {
	cat, tbl := historizedFixture(t, 2)
	res, err := MergeIceberg(context.Background(), tbl,
		historyFrame(t, []histRow{
			{1, "London", true, 400, 0, "u"}, // unchanged
			{2, "Nice", true, 400, 0, "u"},   // changed
		}), snapshotSpec(400))
	if err != nil {
		t.Fatal(err)
	}
	if res.RowsUnchanged != 1 || res.RowsClosed != 1 || res.AbsentDeletes != 0 {
		t.Fatalf("reported %+v", res)
	}
	got := historyContents(t, reload(t, cat))
	for _, want := range []string{
		"1=London/true/(null)/false", // untouched, still open
		"2=Lyon/false/400/false",     // closed by the change, not by a delete
		"2=Nice/true/(null)/false",   // the new version
		"2=Paris/false/200/false",    // history intact
	} {
		if !slicesContain(got, want) {
			t.Fatalf("missing %s in %v", want, got)
		}
	}
}

func TestASnapshotMustSayWhenItWasTaken(t *testing.T) {
	_, tbl := historizedFixture(t, 2)
	spec := scd2Spec()
	spec.Completeness = Snapshot
	_, err := MergeIceberg(context.Background(), tbl,
		historyFrame(t, []histRow{{1, "London", true, 400, 0, "u"}}), spec)
	if err == nil || !strings.Contains(err.Error(), "MISSING_SNAPSHOT_AT") {
		t.Fatalf("error = %v", err)
	}
}

func TestAbsenceDeleteInstantTakesTheColumnsKind(t *testing.T) {
	// The snapshot instant is the text of a run parameter; the column that
	// ends a version is a date or a timestamp. Written as text it became the
	// zero date.
	d, err := asInstant(frame.Str("2026-09-04"), frame.KindDate)
	if err != nil || d.Kind != frame.KindDate || d.T.Format("2006-01-02") != "2026-09-04" {
		t.Fatalf("date: %+v %v", d, err)
	}
	ts, err := asInstant(frame.Str("2026-09-04T13:57:39Z"), frame.KindTimestamp)
	if err != nil || ts.Kind != frame.KindTimestamp || ts.T.Format(time.RFC3339) != "2026-09-04T13:57:39Z" {
		t.Fatalf("timestamp: %+v %v", ts, err)
	}
	// A value already of the column's kind, or a column of another kind, is left alone.
	same := frame.Date(ts.T)
	if got, _ := asInstant(same, frame.KindDate); got != same {
		t.Fatalf("date passthrough: %+v", got)
	}
	if got, _ := asInstant(frame.Str("2026-09-04"), frame.KindString); got.S != "2026-09-04" {
		t.Fatalf("string passthrough: %+v", got)
	}
	if _, err := asInstant(frame.Str("day four"), frame.KindDate); err == nil {
		t.Fatal("nonsense accepted")
	}
}
