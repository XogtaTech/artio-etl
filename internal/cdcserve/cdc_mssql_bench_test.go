package cdcserve

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"
)

// The SQL Server throughput run, against the server the live tests use (see
// the header of cdc_mssql_live_test.go).

// Throughput of the sqlserver driver into a merge-on-read target, with the real
// binary as a subprocess so the resident memory is its own. Off unless
// ARTIO_CDC_MSSQL_BENCH=1:
//
//	ARTIO_CDC_MSSQL_BENCH=1 ARTIO_CDC_MSSQL_URL=... go test ./internal/cdcserve -run LiveMSSQLBench -v -timeout 60m
//
// "backlog" writes 999,400 changes (1000 transactions of 400 inserts, 400
// updates and 200 deletes) while the engine is stopped, then starts it and
// times the drain; the capture job keeps running, so the drain is the driver's
// reads and the merge. "paced" writes 100 such transactions at 5 per second
// with the engine running: the latency a person sees, which includes the
// capture job's own polling.
func TestLiveMSSQLBench(t *testing.T) {
	if os.Getenv("ARTIO_CDC_MSSQL_BENCH") != "1" {
		t.Skip("ARTIO_CDC_MSSQL_BENCH is not 1")
	}
	for _, phase := range []string{"backlog", "paced"} {
		t.Run(phase, func(t *testing.T) { msBenchOnce(t, phase) })
	}
}

// writeLoad runs txs transactions of 1000 changes each against the table,
// pausing every between their starts.
func (e *msLive) writeLoad(txs int, every time.Duration) {
	for i := 0; i < txs; i++ {
		start := time.Now()
		base := int64(10_000_000 + i*400)
		upd := int64(1 + (i*400)%99_000)
		qs := []string{
			fmt.Sprintf(`INSERT dbo.%s SELECT TOP (400) %d + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), N'n', 1 FROM sys.all_objects`, e.table, base-1),
			fmt.Sprintf(`UPDATE dbo.%s SET amount = amount + 1 WHERE id BETWEEN %d AND %d`, e.table, upd, upd+399),
		}
		if i >= 3 {
			del := int64(10_000_000 + (i-3)*400)
			qs = append(qs, fmt.Sprintf(`DELETE dbo.%s WHERE id BETWEEN %d AND %d`, e.table, del, del+199))
		}
		tx, err := e.db.Begin()
		if err != nil {
			e.t.Fatal(err)
		}
		for _, q := range qs {
			if _, err := tx.Exec(q); err != nil {
				_ = tx.Rollback()
				e.t.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			e.t.Fatal(err)
		}
		if every > 0 {
			if d := every - time.Since(start); d > 0 {
				time.Sleep(d)
			}
		}
	}
}

func msBenchOnce(t *testing.T, phase string) {
	e := newMSLive(t, "cdc_bench")
	e.create(100_000)
	txs, every, want := 1000, time.Duration(0), int64(1000*1000-3*200)
	if phase == "paced" {
		txs, every, want = 100, 200*time.Millisecond, int64(100*1000-3*200)
	}
	bin := buildBinary(t, e.dir)
	doc := e.doc(replaceLoad("merge-on-read"))
	if err := doc.Validate(); err != nil {
		t.Fatal(err)
	}
	f := e.writeFiles(t, doc)
	start := func() (*exec.Cmd, func() int) {
		cmd := exec.Command(bin, "serve", f.doc, "--connections-file", f.conns, "--catalogs-file", f.cats, "--progress-addr", f.addr) // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
		cmd.Stderr = &bytes{}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		var peak int
		var mu sync.Mutex
		stop := make(chan struct{})
		go func() {
			for {
				select {
				case <-stop:
					return
				case <-time.After(100 * time.Millisecond):
					r := rssKB(cmd.Process.Pid)
					mu.Lock()
					peak = max(peak, r)
					mu.Unlock()
				}
			}
		}()
		return cmd, func() int { close(stop); mu.Lock(); defer mu.Unlock(); return peak }
	}
	get := func() (BlockReport, bool) {
		resp, err := http.Get("http://" + f.addr + "/metrics")
		if err != nil {
			return BlockReport{}, false
		}
		defer resp.Body.Close()
		var r Report
		if json.NewDecoder(resp.Body).Decode(&r) != nil || len(r.Blocks) == 0 {
			return BlockReport{}, false
		}
		return r.Blocks[0], true
	}
	cmd, done := start()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	eventually(t, 5*time.Minute, "streaming", func() bool { r, ok := get(); return ok && r.State == "streaming" })
	var t0 time.Time
	if phase == "backlog" {
		_ = cmd.Process.Signal(os_SIGTERM)
		_ = cmd.Wait()
		done()
		w0 := time.Now()
		e.writeLoad(txs, every)
		t.Logf("the source wrote %d changes in %s while the engine was stopped", want, time.Since(w0).Round(time.Millisecond))
		cmd, done = start()
		t0 = time.Now()
	} else {
		t0 = time.Now()
		e.writeLoad(txs, every)
	}
	wroteFor := time.Since(t0)
	var rep BlockReport
	eventually(t, 30*time.Minute, "the stream to drain", func() bool {
		rep, _ = get()
		return rep.Changes >= want && rep.CaughtUp
	})
	drained := time.Since(t0)
	e.waitEqual(3 * time.Minute)
	_ = cmd.Process.Signal(os_SIGTERM)
	_ = cmd.Wait()
	peak := done()
	t.Logf("sqlserver %s | %d changes drained %s after start (writing took %s): %.0f changes/s; %d batches; latency p50 %dms p99 %dms; peak RSS %d MB; pollInterval 100ms; target equals source",
		phase, rep.Changes, drained.Round(time.Millisecond), wroteFor.Round(time.Millisecond), float64(rep.Changes)/drained.Seconds(), rep.Batches, rep.LatencyP50Ms, rep.LatencyP99Ms, peak/1024)
}
