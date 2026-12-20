package cdcserve

// Maintenance against a live Postgres stream. Skips unless ARTIO_CDC_PG_URL
// names a Postgres with wal_level=logical (see cdc_live_test.go).
//
// ARTIO_MAINTAIN_BREAK_VALIDATION=1 switches the rewrite's commit-time check
// off for TestLiveCompactionRacingTheStream. The test is then expected to FAIL:
// that is how it is shown to be capable of catching a broken check.

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/runner"

	"github.com/jackc/pgx/v5"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/maintain"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// twinDoc is the live document with a second block reading the same source into
// a second table that nothing maintains.
func (e *live) twinDoc(load contract.Load) *contract.Document {
	doc := e.doc(load)
	b := doc.Pipeline.Blocks[0]
	b.Name = "twin"
	b.Source.Slot = e.slot() + "_twin"
	doc.Pipeline.Blocks = append(doc.Pipeline.Blocks, b)
	t := doc.Pipeline.Targets[0]
	t.Block, t.Table = "twin", t.Table+"_twin"
	doc.Pipeline.Targets = append(doc.Pipeline.Targets, t)
	return doc
}

func (e *live) dropTwinSlot() {
	ctx := context.Background()
	for i := 0; i < 20; i++ {
		if _, err := e.pg.Exec(ctx, fmt.Sprintf(`SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '%s_twin'`, e.slot())); err == nil {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// allRows renders every row of a table, every column, sorted.
func (e *live) allRows(cat icecatalog.Catalog, table string) []string {
	e.t.Helper()
	tbl, err := cat.LoadTable(context.Background(), strings.Split(table, "."))
	if err != nil {
		e.t.Fatal(err)
	}
	f, err := sources.ScanTable(context.Background(), tbl, iceberg.AlwaysTrue{})
	if err != nil {
		e.t.Fatal(err)
	}
	var out []string
	for r := 0; r < f.NumRows(); r++ {
		var b strings.Builder
		for c := range f.Fields {
			// The snapshot's rows carry the log position of the block's own
			// snapshot, which differs between two blocks reading the same table
			// at slightly different points; nothing else about them does.
			if f.Fields[c].Name == "_cdc_seq" {
				continue
			}
			v := f.At(r, c)
			switch {
			case v.Null:
				b.WriteString("NULL|")
			case f.Fields[c].Name == "id":
				fmt.Fprintf(&b, "%08d|", v.I)
			default:
				fmt.Fprint(&b, v.String(), "|")
			}
		}
		out = append(out, b.String())
	}
	sort.Strings(out)
	return out
}

func (e *live) fileCounts(cat icecatalog.Catalog, table string) (data, deletes int) {
	tbl, err := cat.LoadTable(context.Background(), strings.Split(table, "."))
	if err != nil {
		e.t.Fatal(err)
	}
	if s := tbl.CurrentSnapshot(); s != nil && s.Summary != nil {
		fmt.Sscan(s.Summary.Properties["total-data-files"], &data)
		fmt.Sscan(s.Summary.Properties["total-delete-files"], &deletes)
	}
	return
}

// churn changes the source in small transactions until stopped: inserts of new
// keys, updates, deletes, and re-inserts of keys it deleted.
func (e *live) churn(stop <-chan struct{}, wg *sync.WaitGroup, every time.Duration, seed int64, ops *atomic.Int64) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		conn, err := pgx.Connect(context.Background(), e.url)
		if err != nil {
			e.t.Errorf("writer: %v", err)
			return
		}
		defer conn.Close(context.Background())
		rng := rand.New(rand.NewSource(seed))
		present := map[int64]bool{}
		rows, _ := conn.Query(context.Background(), fmt.Sprintf(`SELECT id FROM %s`, e.table)) // nosemgrep: go.lang.security.audit.sqli.pgx-sqli.pgx-sqli -- test code
		for rows.Next() {
			var id int64
			_ = rows.Scan(&id)
			present[id] = true
		}
		rows.Close()
		next := int64(1_000_000)
		keys := func() []int64 {
			ks := make([]int64, 0, len(present))
			for k := range present {
				ks = append(ks, k)
			}
			sort.Slice(ks, func(i, j int) bool { return ks[i] < ks[j] })
			return ks
		}
		for {
			select {
			case <-stop:
				return
			default:
			}
			ks := keys()
			var sql string
			switch n := rng.Intn(10); {
			case n < 3 || len(ks) == 0:
				next++
				sql = fmt.Sprintf(`INSERT INTO %s VALUES (%d, 'new%d', %d)`, e.table, next, next, rng.Intn(1000))
				present[next] = true
			case n < 5:
				k := ks[rng.Intn(len(ks))]
				sql = fmt.Sprintf(`DELETE FROM %s WHERE id = %d`, e.table, k)
				delete(present, k)
			default:
				k := ks[rng.Intn(len(ks))]
				sql = fmt.Sprintf(`UPDATE %s SET amount = %d, customer = 'u%d' WHERE id = %d`, e.table, rng.Intn(100000), rng.Intn(50), k)
			}
			if _, err := conn.Exec(context.Background(), sql); err != nil {
				e.t.Errorf("writer: %s: %v", sql, err)
				return
			}
			ops.Add(1)
			time.Sleep(every)
		}
	}()
}

// Many compaction cycles run against a table while the stream keeps committing
// to it, a reload and a retry at a time, for a replace table and for a
// historized one. At the end the target equals the source (replace) and every
// version of the compacted table equals the untouched twin's (both).
func TestLiveCompactionRacingTheStream(t *testing.T) {
	if os.Getenv("ARTIO_MAINTAIN_BREAK_VALIDATION") != "" {
		maintain.TestingDisableValidation = true
		defer func() { maintain.TestingDisableValidation = false }()
		t.Log("VALIDATION IS OFF: this run is expected to fail")
	}
	for _, mode := range []string{"replace", "historized"} {
		t.Run(mode, func(t *testing.T) {
			e := newLive(t, "mnt_"+mode)
			t.Cleanup(e.dropTwinSlot)
			e.create(400)
			// Created here: two blocks starting at once would both try.
			e.exec(fmt.Sprintf(`CREATE PUBLICATION %s FOR TABLE %s`, e.pub(), e.table))
			var load contract.Load
			if mode == "replace" {
				load = replaceLoad("merge-on-read")
			} else {
				load = contract.Load{Mode: "scd2", Keys: []string{"id"}, TrackedColumns: []string{"customer", "amount"},
					EffectiveFrom: "_cdc_ts", DeletedFlag: "is_deleted", Strategy: "merge-on-read",
					Deletes: &contract.Deletes{DetectedBy: "operation", OperationColumn: "_cdc_op", Codes: []string{"D"}}}
			}
			doc := e.twinDoc(load)
			// One source transaction per batch, so both blocks cut their batches in the
			// same places and a historized table's versions are comparable row for row.
			s := e.serve(doc, func(o *CDCOptions) { o.Batch = cdc.BatchOptions{MaxRows: 1, MaxWait: 50 * time.Millisecond} })

			stop := make(chan struct{})
			var wg sync.WaitGroup
			var ops atomic.Int64
			e.churn(stop, &wg, 80*time.Millisecond, 11, &ops)

			cat, _, err := e.cats.OpenForWrite(context.Background(), "lake")
			if err != nil {
				t.Fatal(err)
			}
			target := strings.Split("cdc."+e.table, ".")
			headOf := func() int64 {
				tbl, err := cat.LoadTable(context.Background(), target)
				if err != nil || tbl.CurrentSnapshot() == nil {
					return 0
				}
				return tbl.CurrentSnapshot().SnapshotID
			}
			var cycles, rewrote, conflicts, gaveUp int
			deadline := time.Now().Add(25 * time.Second)
			for time.Now().After(deadline) == false {
				// Half the cycles hold their finished files until the stream has
				// committed once more, which is the one moment a rewrite is wrong
				// if nothing checks.
				hold, held := cycles%2 == 0, false
				rep, err := maintain.Compact(context.Background(), cat, target, maintain.Options{
					MaxAttempts: 4,
					AfterWrite: func() {
						if !hold || held {
							return
						}
						held = true
						h := headOf()
						for i := 0; i < 40 && headOf() == h; i++ {
							time.Sleep(10 * time.Millisecond)
						}
					},
				})
				cycles++
				conflicts += rep.Conflicts
				switch {
				case err != nil && strings.Contains(err.Error(), "MAINTENANCE_CONFLICT"):
					gaveUp++
				case err != nil:
					t.Fatalf("compaction: %v", err)
				case !rep.Nothing:
					rewrote++
				}
				time.Sleep(120 * time.Millisecond)
			}
			close(stop)
			wg.Wait()
			t.Logf("%d source operations; %d compaction cycles: %d rewrote, %d gave up, %d conflicts caught", ops.Load(), cycles, rewrote, gaveUp, conflicts)

			// Wait for the stream to drain, then compare.
			eventually(t, 120*time.Second, "both blocks caught up", func() bool { return s.allCaughtUp(t) })
			if mode == "replace" {
				e.waitEqual(60 * time.Second)
			}
			time.Sleep(500 * time.Millisecond)
			twin := "cdc." + e.table + "_twin"
			var main, twinRows []string
			deadlineEq := time.Now().Add(30 * time.Second)
			for {
				main, twinRows = e.allRows(cat, "cdc."+e.table), e.allRows(cat, twin)
				if strings.Join(main, "\n") == strings.Join(twinRows, "\n") || time.Now().After(deadlineEq) {
					break
				}
				time.Sleep(500 * time.Millisecond)
			}
			if strings.Join(main, "\n") != strings.Join(twinRows, "\n") {
				t.Fatalf("the compacted table differs from its untouched twin: %d vs %d rows\n%s", len(main), len(twinRows), rowDiff(main, twinRows))
			}
			if rewrote == 0 || conflicts == 0 {
				t.Fatalf("the race was not exercised: %d rewrites, %d conflicts", rewrote, conflicts)
			}
			if err := s.stop(); err != nil {
				t.Fatal(err)
			}
			// Quiet now: one more compaction leaves a table with no delete files that
			// still holds the same rows.
			if _, err := maintain.Compact(context.Background(), cat, target, maintain.Options{}); err != nil {
				t.Fatal(err)
			}
			if d, del := e.fileCounts(cat, "cdc."+e.table); del != 0 {
				t.Fatalf("after the final compaction: %d data files and %d delete files", d, del)
			}
			if strings.Join(e.allRows(cat, "cdc."+e.table), "\n") != strings.Join(twinRows, "\n") {
				t.Fatal("the final compaction changed the table")
			}
			if _, del := e.fileCounts(cat, twin); del == 0 {
				t.Fatal("the twin has no delete files: it was not a merge-on-read twin")
			}
		})
	}
}

// allCaughtUp is true when every block of the served document reports idle.
func (s *served) allCaughtUp(t *testing.T) bool {
	t.Helper()
	resp, err := http.Get("http://" + s.addr + "/metrics")
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	var r Report
	if json.NewDecoder(resp.Body).Decode(&r) != nil || len(r.Blocks) == 0 {
		return false
	}
	for _, b := range r.Blocks {
		if !b.CaughtUp || b.State != "streaming" || b.QueueDepth > 0 {
			return false
		}
	}
	return true
}

func rowDiff(a, b []string) string {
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
		if !in(x, b) && len(out) < 12 {
			out = append(out, "main only: "+x)
		}
	}
	for _, x := range b {
		if !in(x, a) && len(out) < 24 {
			out = append(out, "twin only: "+x)
		}
	}
	return strings.Join(out, "\n")
}

// serve runs the maintenance a target declares, between batches, without
// dropping a change; its backpressure shows in the metrics; expiry leaves the
// stream's position alone; and a restart after an expiry resumes from the table's
// offset instead of copying the table again.
func TestLiveServeRunsMaintenanceBetweenBatches(t *testing.T) {
	e := newLive(t, "mnt_serve")
	e.create(60_000)
	doc := e.doc(replaceLoad("merge-on-read"))
	doc.Version = "1.10"
	doc.Pipeline.Targets[0].Maintenance = &contract.Maintenance{CompactEvery: "40 commits", ExpireEvery: "60 commits", Retention: "1ms", Keep: 2}
	if err := doc.Validate(); err != nil {
		t.Fatal(err)
	}
	tune := func(o *CDCOptions) { o.Batch = cdc.BatchOptions{MaxRows: 1, MaxWait: 50 * time.Millisecond} }
	s := e.serve(doc, tune)

	// Sample the metrics while it runs: the stream must show itself held back
	// during a pass, not simply be slow.
	var maxQueueWhileMaintaining, maintainingSamples atomic.Int64
	sampleStop := make(chan struct{})
	var swg sync.WaitGroup
	swg.Add(1)
	go func() {
		defer swg.Done()
		for {
			select {
			case <-sampleStop:
				return
			case <-time.After(40 * time.Millisecond):
			}
			resp, err := http.Get("http://" + s.addr + "/metrics")
			if err != nil {
				continue
			}
			var r Report
			err = json.NewDecoder(resp.Body).Decode(&r)
			resp.Body.Close()
			if err != nil || len(r.Blocks) == 0 {
				continue
			}
			if b := r.Blocks[0]; b.State == "maintaining" {
				maintainingSamples.Add(1)
				if int64(b.QueueDepth) > maxQueueWhileMaintaining.Load() {
					maxQueueWhileMaintaining.Store(int64(b.QueueDepth))
				}
			}
		}
	}()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var ops atomic.Int64
	e.churn(stop, &wg, 15*time.Millisecond, 5, &ops)
	time.Sleep(20 * time.Second)
	close(stop)
	wg.Wait()
	e.waitEqual(90 * time.Second)
	close(sampleStop)
	swg.Wait()

	r := s.report(t)
	m := r.Maintenance
	if m == nil {
		t.Fatalf("no maintenance section in /metrics: %+v", r)
	}
	t.Logf("%d source ops; %d batches; maintenance: %d compactions (last %dms: data %d->%d, deletes %d->%d, %d conflicts), %d expirations (%d snapshots), "+
		"%d runs / %ds total, %d errors; queue depth while maintaining: max %d over %d samples; blocked batches %d; table now %d data / %d delete files",
		ops.Load(), r.Batches, m.Compactions, m.LastCompactionMs, m.LastDataFilesBefore, m.LastDataFilesAfter, m.LastDeleteFilesBefore, m.LastDeleteFilesAfter, m.LastConflicts,
		m.Expirations, m.SnapshotsExpiredAll, m.Runs, m.TotalSeconds, m.Errors, maxQueueWhileMaintaining.Load(), maintainingSamples.Load(), m.BlockedBatches, r.DataFiles, r.DeleteFiles)
	if m.Compactions == 0 || m.Expirations == 0 || m.Errors != 0 {
		t.Fatalf("maintenance did not run cleanly: %+v", m)
	}
	if m.DeleteFilesRemovedAll == 0 || m.SnapshotsExpiredAll == 0 {
		t.Fatalf("nothing was removed: %+v", m)
	}
	if maintainingSamples.Load() == 0 {
		t.Error("the metrics never showed state \"maintaining\"")
	}
	if maxQueueWhileMaintaining.Load() == 0 && m.BlockedBatches == 0 {
		t.Error("a pass ran while the source was writing and the metrics show no batch waiting behind it")
	}

	// Stop, expire hard from outside, and check the stream's position is untouched.
	eventually(t, 30*time.Second, "idle", func() bool { return s.report(t).CaughtUp })
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
	before, err := CDCStatus(context.Background(), doc, runner.Options{Catalogs: e.cats})
	if err != nil {
		t.Fatal(err)
	}
	cat, _, _ := e.cats.OpenForWrite(context.Background(), "lake")
	target := strings.Split("cdc."+e.table, ".")
	rep, err := maintain.Expire(context.Background(), cat, target, maintain.Options{Retention: time.Nanosecond, Keep: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("offline expiry: %d snapshots, %d files", rep.SnapshotsExpired, len(rep.Files))
	after, err := CDCStatus(context.Background(), doc, runner.Options{Catalogs: e.cats})
	if err != nil {
		t.Fatal(err)
	}
	if len(before) != 1 || before[0].Offset == "" || fmt.Sprint(before) != fmt.Sprint(after) {
		t.Fatalf("cdc status changed across an expiry:\n before %+v\n after  %+v", before, after)
	}

	// Writes while nothing runs; restart; the table is not copied again and ends equal.
	e.exec(fmt.Sprintf(`UPDATE %s SET amount = amount + 7 WHERE id %% 97 = 0`, e.table))
	e.exec(fmt.Sprintf(`DELETE FROM %s WHERE id %% 101 = 0`, e.table))
	s = e.serve(doc, tune)
	e.waitEqual(90 * time.Second)
	if rows := s.report(t).SnapshotRows; rows != 0 {
		t.Errorf("the restart copied %d snapshot rows again instead of resuming from the table's offset", rows)
	}
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
}
