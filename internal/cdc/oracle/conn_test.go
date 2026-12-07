package oracle

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

func TestIdentOf(t *testing.T) {
	for in, want := range map[string]string{"orders": "ORDERS", " App ": "APP", `"MixedCase"`: "MixedCase", "C##X": "C##X", `"a"`: "a"} {
		if got := identOf(in); got != want {
			t.Errorf("%q = %q", in, got)
		}
	}
}

func TestOpenValidatesOptionsWithoutConnecting(t *testing.T) {
	cfg := func(table string, o cdc.Options, url string) cdc.Config {
		return cdc.Config{Block: "b", Table: table, Options: o, Connection: contract.Connection{URL: url, Driver: "oracle"}}
	}
	const good = "oracle://u:p@127.0.0.1:1521/FREE"
	c, err := open(cfg("app.orders", cdc.Options{OptPDB: "freepdb1", cdc.OptPollInterval: "250ms"}, good))
	if err != nil {
		t.Fatal(err)
	}
	oc := c.(*conn)
	if oc.owner != "APP" || oc.table != "ORDERS" || oc.pdb != "FREEPDB1" || oc.poll != 250*time.Millisecond || oc.data == oc.mine {
		t.Errorf("%+v", oc)
	}
	_ = c.Close()
	c, err = open(cfg("app.orders", nil, good))
	if err != nil {
		t.Fatal(err)
	}
	if oc := c.(*conn); oc.poll != time.Second || oc.data != oc.mine {
		t.Errorf("defaults: %+v", oc)
	}
	_ = c.Close()
	for name, tc := range map[string]struct {
		cfg  cdc.Config
		code string
	}{
		"no owner":        {cfg("orders", nil, good), cdc.ErrTableNotFound},
		"bad poll":        {cfg("a.b", cdc.Options{cdc.OptPollInterval: "5ms"}, good), cdc.ErrOptionInvalid},
		"bad pdb":         {cfg("a.b", cdc.Options{OptPDB: "a b; drop"}, good), cdc.ErrOptionInvalid},
		"wrong dialect":   {cfg("a.b", nil, "postgres://u:p@h/db"), cdc.ErrUnsupportedConnection},
		"no service name": {cfg("a.b", nil, "oracle://u:p@h:1521"), ""},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := open(tc.cfg)
			if err == nil {
				t.Fatal("opened")
			}
			if tc.code != "" && cdc.CodeOf(err) != tc.code {
				t.Errorf("err = %v, want %s", err, tc.code)
			}
		})
	}
}

func TestSCNCellKeepsTheHigherCommitAndTheLowerFloor(t *testing.T) {
	var c scnCell
	c.raise(SCN{Commit: 10, Floor: 5})
	c.raise(SCN{Commit: 8})
	if c.get().Commit != 10 || c.get().Floor != 5 {
		t.Errorf("%+v", c.get())
	}
	c.raise(SCN{Commit: 10, Floor: 3})
	if c.get().Floor != 3 {
		t.Errorf("%+v", c.get())
	}
	c.raise(SCN{Commit: 12})
	if c.get() != (SCN{Commit: 12}) {
		t.Errorf("%+v", c.get())
	}
}

func TestAckKeepsTheOffsetAndRefusesAnother(t *testing.T) {
	c := &conn{}
	if err := c.Ack(context.Background(), SCN{Commit: 5, Floor: 2}); err != nil || c.acked.get().Commit != 5 {
		t.Fatal(err)
	}
	if err := c.Ack(context.Background(), SCN{Commit: 3}); err != nil || c.acked.get().Commit != 5 {
		t.Error("an Ack never moves backwards")
	}
	if err := c.Ack(context.Background(), fakeOffset{}); cdc.CodeOf(err) != cdc.ErrBadOffset {
		t.Errorf("%v", err)
	}
}

type fakeOffset struct{}

func (fakeOffset) Driver() string                { return "other" }
func (fakeOffset) Payload() string               { return "x" }
func (fakeOffset) Compare(cdc.Offset) int        { return 0 }
func (fakeOffset) Covers(cdc.Offset) bool        { return true }
func (fakeOffset) Merge(o cdc.Offset) cdc.Offset { return o }

// ---- the row feed ------------------------------------------------------------

type fed struct {
	commit  uint64
	last    bool
	changes int
	ddl     []string
	at      time.Time
}

func feedRows(t *testing.T, rows []minerRow, offset time.Duration) ([]fed, error) {
	t.Helper()
	sh := testShape(t)
	var out []fed
	f := &rowFeed{
		offset: offset,
		decode: func(text string) (cdc.Change, bool, error) {
			st, err := parseRedo(text)
			if err != nil {
				return cdc.Change{}, false, err
			}
			ch, err := sh.decode(st)
			return ch, true, err
		},
		schema: func() *cdc.Schema { return sh.schema },
		emit: func(g *group, last bool) error {
			out = append(out, fed{commit: g.commit, last: last, changes: len(g.changes), ddl: g.ddl, at: g.time})
			return nil
		},
	}
	for _, r := range rows {
		if err := f.add(r); err != nil {
			return out, err
		}
	}
	return out, f.end()
}

const insertOrder = `insert into "APP"."ORDERS"("ID","CUSTOMER","AMOUNT","CREATED","NOTE") values ('%d','a','1',NULL,EMPTY_CLOB())`

func ins(id string) string {
	return strings.Replace(insertOrder, "%d", id, 1)
}

func TestRowFeedGroupsByCommitSCN(t *testing.T) {
	at := time.Date(2026, 11, 3, 21, 0, 0, 0, time.UTC)
	got, err := feedRows(t, []minerRow{
		{Commit: 100, XID: []byte{1}, Op: 1, Redo: ins("1"), Time: at},
		{Commit: 100, XID: []byte{1}, Op: 3, Redo: `update "APP"."ORDERS" set "AMOUNT" = '2' where "ID" = '1' and "CUSTOMER" = 'a' and "AMOUNT" = '1' and "CREATED" IS NULL`, Time: at},
		// A second transaction with the same commit SCN is the same group: a
		// batch is never cut between them.
		{Commit: 100, XID: []byte{2}, Op: 1, Redo: ins("2"), Time: at},
		{Commit: 105, XID: []byte{3}, Op: 5, Redo: "alter table orders add (x number)", Time: at},
		{Commit: 110, XID: []byte{4}, Op: 1, Redo: ins("3"), Time: at},
	}, 5*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0].commit != 100 || got[0].changes != 3 || got[0].last || got[1].commit != 105 || len(got[1].ddl) != 1 || got[2].commit != 110 || !got[2].last || got[2].changes != 1 {
		t.Fatalf("%+v", got)
	}
	// The database's clock was five hours ahead of UTC.
	if want := at.Add(-5 * time.Hour); !got[0].at.Equal(want) {
		t.Errorf("commit time = %v, want %v", got[0].at, want)
	}
}

func TestRowFeedJoinsAStatementSplitOverRows(t *testing.T) {
	full := ins("42")
	got, err := feedRows(t, []minerRow{
		{Commit: 7, Op: 1, CSF: true, Redo: full[:40]},
		{Commit: 7, Op: 1, CSF: true, Redo: full[40:80]},
		{Commit: 7, Op: 1, Redo: full[80:]},
	}, 0)
	if err != nil || len(got) != 1 || got[0].changes != 1 {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestRowFeedRefusesRowsOutOfCommitOrder(t *testing.T) {
	_, err := feedRows(t, []minerRow{{Commit: 9, Op: 1, Redo: ins("1")}, {Commit: 8, Op: 1, Redo: ins("2")}}, 0)
	if cdc.CodeOf(err) != cdc.ErrProtocol {
		t.Fatalf("%v", err)
	}
}

func TestRowFeedPassesAParseErrorOn(t *testing.T) {
	_, err := feedRows(t, []minerRow{{Commit: 9, Op: 1, Redo: "Unsupported"}}, 0)
	if cdc.CodeOf(err) != cdc.ErrProtocol {
		t.Fatalf("%v", err)
	}
}

var _ = sql.NullTime{}
var _ = frame.Int

// The anchor is the latest probe the on-disk SCN has reached; probes past it
// wait, and a full list drops its newest, which only lowers a later floor.
func TestPromoteKeepsTheFloorOfTheLatestProbeOnDisk(t *testing.T) {
	anchor := probeMark{scn: 100, floor: 90}
	var ps []probeMark
	for _, p := range []probeMark{{200, 150}, {300, 280}, {400, 390}} {
		ps = addProbe(ps, p)
	}
	ps = addProbe(ps, probeMark{400, 395}) // not newer: ignored
	if len(ps) != 3 {
		t.Fatalf("pending = %v", ps)
	}
	anchor, ps = promote(anchor, ps, 150) // on disk below every probe
	if anchor != (probeMark{100, 90}) || len(ps) != 3 {
		t.Errorf("anchor %v pending %v", anchor, ps)
	}
	anchor, ps = promote(anchor, ps, 320)
	if anchor != (probeMark{300, 280}) || len(ps) != 1 || ps[0].scn != 400 {
		t.Errorf("anchor %v pending %v", anchor, ps)
	}
	anchor, ps = promote(anchor, ps, 1000)
	if anchor != (probeMark{400, 390}) || len(ps) != 0 {
		t.Errorf("anchor %v pending %v", anchor, ps)
	}
	// An anchor ahead of the probes (a resumed offset) stays.
	anchor, _ = promote(probeMark{500, 450}, []probeMark{{480, 470}}, 490)
	if anchor != (probeMark{500, 450}) {
		t.Errorf("anchor %v", anchor)
	}
	ps = nil
	for i := uint64(1); i <= maxPending+10; i++ {
		ps = addProbe(ps, probeMark{i * 10, i*10 - 5})
	}
	if len(ps) != maxPending || ps[0].scn != 10 || ps[len(ps)-1].scn != (maxPending+10)*10 {
		t.Errorf("a full list: %d probes, first %v, last %v", len(ps), ps[0], ps[len(ps)-1])
	}
}
