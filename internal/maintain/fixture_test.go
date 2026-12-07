package maintain

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	_ "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog/hadoop"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
	"github.com/xogtatech/artio-etl/internal/targets"
)

type tpos int64

func (tpos) Driver() string                  { return "mtst" }
func (p tpos) Payload() string               { return fmt.Sprint(int64(p)) }
func (p tpos) Compare(o cdc.Offset) int      { return int(p - o.(tpos)) }
func (p tpos) Covers(o cdc.Offset) bool      { return p >= o.(tpos) }
func (p tpos) Merge(o cdc.Offset) cdc.Offset { return max(p, o.(tpos)) }

type tdriver struct{}

func (tdriver) Name() string { return "mtst" }
func (tdriver) ParseOffset(s string) (cdc.Offset, error) {
	var n int64
	_, err := fmt.Sscan(s, &n)
	return tpos(n), err
}
func (tdriver) Open(cdc.Config) (cdc.Connector, error) { return nil, fmt.Errorf("no") }

func init() { cdc.Register(tdriver{}) }

var sinkFields = []frame.Field{
	{Name: "id", Kind: frame.KindInt}, {Name: "name", Kind: frame.KindString}, {Name: "score", Kind: frame.KindInt},
	{Name: "_cdc_op", Kind: frame.KindString}, {Name: "_cdc_seq", Kind: frame.KindInt}, {Name: "_cdc_ts", Kind: frame.KindTimestamp},
}

type chg struct {
	id    int64
	name  string
	score int64
	op    string
}

// batch is one source transaction's final rows; sec is the commit time, so
// every batch opens its versions at an instant of its own.
func batch(t *testing.T, sec int, cs ...chg) *frame.Frame {
	t.Helper()
	f := frame.New(sinkFields)
	for i, c := range cs {
		name := frame.Str(c.name)
		score := frame.Int(c.score)
		if c.op == "D" {
			name, score = frame.NullOf(frame.KindString), frame.NullOf(frame.KindInt)
		}
		ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(sec)*time.Second + time.Duration(i)*time.Millisecond)
		if err := f.Append([]frame.Value{frame.Int(c.id), name, score, frame.Str(c.op), frame.Int(int64(sec*100 + i)), frame.Time(ts)}); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

// newCatalog opens a hadoop catalog the way the engine does, which serializes
// the commits of one process: the catalog's own commit is a rename that can
// replace a concurrent one (see sources.hadoopCommitMu), and a test of what
// happens when two writers race is a test of this package only if the catalog
// underneath is a compare-and-swap, as every catalog used in production is.
func newCatalog(t *testing.T) icecatalog.Catalog {
	t.Helper()
	return catalogAt(t, t.TempDir())
}

func histTarget(table, strategy string) contract.Target {
	return contract.Target{Block: "b", Format: "iceberg", Catalog: "lake", Table: table, Load: contract.Load{
		Mode: "scd2", Keys: []string{"id"}, TrackedColumns: []string{"name", "score"}, EffectiveFrom: "_cdc_ts", DeletedFlag: "is_deleted",
		Strategy: strategy,
		Deletes:  &contract.Deletes{DetectedBy: "operation", OperationColumn: "_cdc_op", Codes: []string{"D"}},
	}}
}

func replaceTarget(table, strategy string) contract.Target {
	return contract.Target{Block: "b", Format: "iceberg", Catalog: "lake", Table: table, Load: contract.Load{
		Mode: "cdc", Keys: []string{"id"}, Strategy: strategy, OperationColumn: "_cdc_op", SequenceColumn: "_cdc_seq",
		Operations: &contract.Operations{Insert: []string{"I"}, Update: []string{"U"}, Delete: []string{"D"}}, DeleteMode: "hard",
	}}
}

func open(t *testing.T, cat icecatalog.Catalog, tg contract.Target) *targets.CDCSink {
	t.Helper()
	s, err := targets.OpenCDCSink(context.Background(), cat, tg, "blk", sinkFields)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func apply(t *testing.T, s *targets.CDCSink, off int64, sec int, cs ...chg) {
	t.Helper()
	if _, err := s.Apply(context.Background(), batch(t, sec, cs...), false, tpos(off)); err != nil {
		t.Fatal(err)
	}
}

func ident(table string) icetable.Identifier { return strings.Split(table, ".") }

// rows renders every row of the table through the engine's own reader, every
// column, sorted: two tables hold the same history when these are equal.
func rows(t *testing.T, cat icecatalog.Catalog, table string) []string {
	t.Helper()
	tbl, err := cat.LoadTable(context.Background(), ident(table))
	if err != nil {
		t.Fatal(err)
	}
	return rowsOf(t, tbl)
}

func rowsOf(t *testing.T, tbl *icetable.Table) []string {
	t.Helper()
	f, err := sources.ScanTable(context.Background(), tbl, iceberg.AlwaysTrue{})
	if err != nil {
		t.Fatal(err)
	}
	out := make([]string, 0, f.NumRows())
	for r := 0; r < f.NumRows(); r++ {
		var b strings.Builder
		for c := range f.Fields {
			v := f.At(r, c)
			switch {
			case v.Null:
				b.WriteString("NULL")
			case f.Fields[c].Name == "id":
				fmt.Fprintf(&b, "%06d", v.I)
			default:
				fmt.Fprint(&b, v.String())
			}
			b.WriteString("|")
		}
		out = append(out, b.String())
	}
	sort.Strings(out)
	return out
}

func counts(t *testing.T, cat icecatalog.Catalog, table string) (data, deletes int) {
	t.Helper()
	tbl, err := cat.LoadTable(context.Background(), ident(table))
	if err != nil {
		t.Fatal(err)
	}
	fs, _ := tbl.FS(context.Background())
	l, err := loadLive(context.Background(), fs, tbl.CurrentSnapshot())
	if err != nil {
		t.Fatal(err)
	}
	return len(l.Data), len(l.Deletes)
}

func diffRows(a, b []string) string {
	if fmt.Sprint(a) == fmt.Sprint(b) {
		return ""
	}
	in := func(x string, s []string) bool {
		for _, y := range s {
			if x == y {
				return true
			}
		}
		return false
	}
	var out []string
	for _, x := range a {
		if !in(x, b) {
			out = append(out, "only in A: "+x)
		}
	}
	for _, x := range b {
		if !in(x, a) {
			out = append(out, "only in B: "+x)
		}
	}
	return fmt.Sprintf("%d vs %d rows\n%s", len(a), len(b), strings.Join(out, "\n"))
}

func icetableWithSnapshot(id int64) icetable.ScanOption { return icetable.WithSnapshotID(id) }

type catalogT = icecatalog.Catalog

func catalogAt(t *testing.T, warehouse string) icecatalog.Catalog {
	t.Helper()
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: warehouse, Access: "readwrite"}}
	cat, _, err := cats.OpenForWrite(context.Background(), "lake")
	if err != nil {
		t.Fatal(err)
	}
	return cat
}
