package cdcserve

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/runner"
	"github.com/xogtatech/artio-etl/internal/sources"
	"github.com/xogtatech/artio-etl/internal/targets"
)

// tbLive follows a change table whose sequence is a time, one run at a time:
// each run catches up and stops, so the only thing that carries over is the
// offset in the target. The live tests that use it are in
// cdc_time_bounds_pg_live_test.go and cdc_time_bounds_mysql_live_test.go.
type tbLive struct {
	t     *testing.T
	db    *sql.DB
	cats  sources.Catalogs
	conns *contract.Connections
	n     int
}

// newTB makes the tables on a server whose sessions are in serverZone unless
// they say otherwise, seen from a host in hostZone.
func newTB(t *testing.T, env, seqType, hostZone string) *tbLive {
	t.Helper()
	url := os.Getenv(env)
	if url == "" {
		t.Skip(env + " is not set")
	}
	c := contract.Connection{URL: url}
	driver, target, err := sources.SQLTarget(c)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open(driver, target)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	host, err := time.LoadLocation(hostZone)
	if err != nil {
		t.Fatal(err)
	}
	was := time.Local
	time.Local = host
	dir := t.TempDir()
	e := &tbLive{t: t, db: db,
		cats:  sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: dir, Access: "readwrite"}},
		conns: &contract.Connections{Connections: map[string]contract.Connection{"db": c}}}
	drop := func() {
		_, _ = db.Exec(`DROP TABLE IF EXISTS tb`)
		_, _ = db.Exec(`DROP TABLE IF EXISTS tb_j`)
	}
	drop()
	t.Cleanup(func() { drop(); db.Close(); time.Local = was })
	if driver == "mysql" {
		e.exec(`SET time_zone = '+00:00'`)
	} else {
		e.exec(`SET TIME ZONE 'UTC'`)
	}
	e.exec(`CREATE TABLE tb (id bigint PRIMARY KEY)`)
	e.exec(`CREATE TABLE tb_j (at ` + seqType + ` NULL, op varchar(1), id bigint)`)
	return e
}

func (e *tbLive) exec(q string) {
	e.t.Helper()
	if _, err := e.db.Exec(q); err != nil {
		e.t.Fatalf("%s: %v", q, err)
	}
}

// change writes the next row at a UTC time.
func (e *tbLive) change(at string) {
	e.n++
	e.exec(fmt.Sprintf(`INSERT INTO tb_j VALUES ('%s', 'I', %d)`, at, e.n))
}

func (e *tbLive) doc(target string) *contract.Document {
	return &contract.Document{Version: "1.9", Pipeline: contract.Pipeline{Name: "tb",
		Blocks: []contract.Block{{Name: "src",
			Source: contract.Source{Kind: "cdc", Connection: "db", Driver: "changetable", Table: "tb", ChangeTable: "tb_j", Layout: "generic",
				OpColumn: "op", SeqColumn: "at", PollInterval: "50ms",
				Ops: &contract.ChangeOps{Insert: []string{"I"}, Update: []string{"U"}, Delete: []string{"D"}}},
			Columns: []contract.Column{{Name: "id", Type: "bigint", Keep: true}, {Name: CDCTs, Type: "timestamp", Keep: true}}}},
		Targets: []contract.Target{{Block: "src", Format: "iceberg", Catalog: "lake", Table: "cdc." + target, Load: replaceLoad("")}}}}
}

// run serves until the table is caught up, and returns the ids in the target
// and the commit time each arrived with.
func (e *tbLive) run(target, from string) (ids []int64, at map[int64]string) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := Serve(ctx, e.doc(target), CDCOptions{Options: runner.Options{Connections: e.conns, Catalogs: e.cats},
		Batch: cdc.BatchOptions{MaxWait: 50 * time.Millisecond}, ExitWhenCaughtUp: true, From: from, Log: slog.New(slog.DiscardHandler)}); err != nil {
		e.t.Fatal(err)
	}
	f, _, err := sources.Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "cdc." + target},
		[]contract.Column{{Name: "id", Type: "bigint"}, {Name: CDCTs, Type: "timestamp"}}, nil, e.cats)
	if err != nil {
		e.t.Fatal(err)
	}
	at = map[int64]string{}
	for r := 0; r < f.NumRows(); r++ {
		id := f.At(r, 0).I
		ids = append(ids, id)
		at[id] = f.At(r, 1).T.UTC().Format("2006-01-02 15:04:05")
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, at
}

// writtenBefore puts back the offset a version before v1.7.5 would have left.
func (e *tbLive) writtenBefore(target, offset string) {
	e.t.Helper()
	ctx := context.Background()
	cat, _, err := e.cats.OpenForWrite(ctx, "lake")
	if err != nil {
		e.t.Fatal(err)
	}
	tbl, err := cat.LoadTable(ctx, []string{"cdc", target})
	if err != nil {
		e.t.Fatal(err)
	}
	txn := tbl.NewTransaction()
	if err := txn.SetProperties(map[string]string{targets.CDCOffsetProperty("src"): offset}); err != nil {
		e.t.Fatal(err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		e.t.Fatal(err)
	}
}

func wantIDs(t *testing.T, what string, got []int64, want ...int64) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s: the target holds %v, want %v", what, got, want)
	}
}

// follow is the scenario both databases run. The rows are written in the hour
// America/New_York's clocks go back, 05:00 to 07:00 UTC on 2026-11-01, so that
// a bound kept as that zone's wall clock names two moments. legacy is the
// offset an earlier version left after the third row.
func (e *tbLive) follow(legacy string) {
	t := e.t
	e.change("2026-11-01 05:50:00")
	ids, _ := e.run("a", "")
	wantIDs(t, "snapshot", ids) // the base table is empty and the mark is the change table's end
	e.change("2026-11-01 05:55:00")
	ids, _ = e.run("a", "")
	wantIDs(t, "one row, five minutes on", ids, 2)
	e.change("2026-11-01 06:10:00")
	ids, at := e.run("a", "")
	wantIDs(t, "a row after the clocks went back", ids, 2, 3)
	if at[3] != "2026-11-01 06:10:00" {
		t.Errorf("row 3 committed at %s UTC, want 2026-11-01 06:10:00", at[3])
	}

	e.writtenBefore("a", legacy)
	e.change("2026-11-01 07:20:00")
	ids, _ = e.run("a", "")
	if len(ids) == 0 || ids[len(ids)-1] != 4 {
		t.Errorf("resuming from %s: the target holds %v, without the row written after it", legacy, ids)
	}

	// A replay from a time, into a new target and into one that has an offset.
	e.run("b", "")
	ids, _ = e.run("b", "2026-11-01T06:05:00Z")
	wantIDs(t, "replay from a time", ids, 3, 4)
}
