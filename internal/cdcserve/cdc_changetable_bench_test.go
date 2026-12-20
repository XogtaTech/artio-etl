package cdcserve

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// Throughput of the changetable driver into a merge-on-read target, measured
// with the real binary as a subprocess so the resident memory is its own. Off
// unless ARTIO_CDC_CT_BENCH=1 (and ARTIO_CDC_CT_URL is set):
//
//	ARTIO_CDC_CT_BENCH=1 ARTIO_CDC_CT_URL=... go test ./internal/cdcserve -run LiveCTBench -v
//
// Two phases per layout. "backlog" writes 1M change rows (the journal's, made
// by the trigger as the base table is changed) while the engine is stopped,
// then starts it and times the drain: the driver's own ceiling, one statement
// reading a million rows and the merge behind it. "paced" streams 5k changes/s
// for 20 s with the engine running: the latency a person sees.
func TestLiveCTBench(t *testing.T) {
	if os.Getenv("ARTIO_CDC_CT_BENCH") != "1" {
		t.Skip("ARTIO_CDC_CT_BENCH is not 1")
	}
	for _, v := range []ctVariant{ctGeneric, ctDB2} {
		for _, phase := range []string{"backlog", "paced"} {
			t.Run(v.name+"/"+phase, func(t *testing.T) { ctBenchOnce(t, v, phase) })
		}
	}
}

// writeLoad runs `txs` transactions of 1000 changes each (400 inserts, 400
// updates, 200 deletes) against the base table, pausing `every` between them.
func (e *ctLive) writeLoad(txs int, every time.Duration, from int) {
	conn, err := pgx.Connect(context.Background(), e.url)
	if err != nil {
		e.t.Fatal(err)
	}
	defer conn.Close(context.Background())
	for n := from; n < from+txs; n++ {
		start := time.Now()
		i := n
		base := int64(10_000_000 + i*400)
		upd := int64(1 + (i*400)%99_000)
		del := int64(10_000_000 + (i-3)*400)
		tx, err := conn.Begin(context.Background())
		if err != nil {
			e.t.Fatal(err)
		}
		qs := []string{
			fmt.Sprintf(`INSERT INTO %s SELECT g, 'n' || g, g FROM generate_series(%d, %d) g`, e.base, base, base+399),
			fmt.Sprintf(`UPDATE %s SET amount = amount + 1 WHERE id BETWEEN %d AND %d`, e.base, upd, upd+399),
		}
		if i >= 3 {
			qs = append(qs, fmt.Sprintf(`DELETE FROM %s WHERE id BETWEEN %d AND %d`, e.base, del, del+199))
		}
		for _, q := range qs {
			if _, err := tx.Exec(context.Background(), q); err != nil {
				e.t.Fatal(err)
			}
		}
		if err := tx.Commit(context.Background()); err != nil {
			e.t.Fatal(err)
		}
		if every > 0 {
			if d := every - time.Since(start); d > 0 {
				time.Sleep(d)
			}
		}
	}
}

func ctBenchOnce(t *testing.T, v ctVariant, phase string) {
	e := newCTLive(t, "bench", v)
	e.create(100_000)
	txs, every, want := 1000, time.Duration(0), int64(1000*1000-3*200)
	if phase == "paced" {
		txs, every, want = 100, 200*time.Millisecond, int64(100*1000-3*200)
	}
	bin := buildBinary(t, e.dir)
	f := e.writeFiles(t, e.doc(replaceLoad("merge-on-read")))
	start := func() (*exec.Cmd, *bytes, func() int) {
		cmd := exec.Command(bin, "serve", f.doc, "--connections-file", f.conns, "--catalogs-file", f.cats, "--progress-addr", f.addr) // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
		logs := &bytes{}
		cmd.Stderr = logs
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
		return cmd, logs, func() int { close(stop); mu.Lock(); defer mu.Unlock(); return peak }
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
	cmd, _, done := start()
	eventually(t, 5*time.Minute, "streaming", func() bool { r, ok := get(); return ok && r.State == "streaming" })
	var t0, wrote time.Time
	_ = wrote
	if phase == "backlog" {
		// Stop the engine, write the changes, start it again.
		_ = cmd.Process.Signal(os_SIGTERM)
		_ = cmd.Wait()
		done()
		w0 := time.Now()
		e.writeLoad(txs, every, 0)
		t.Logf("the source wrote %d changes in %s while the engine was stopped", want, time.Since(w0).Round(time.Millisecond))
		cmd, _, done = start()
		t0 = time.Now()
	} else {
		t0 = time.Now()
		e.writeLoad(txs, every, 0)
	}
	wroteFor := time.Since(t0)
	var rep BlockReport
	eventually(t, 20*time.Minute, "the stream to drain", func() bool {
		rep, _ = get()
		return rep.Changes >= want && rep.CaughtUp
	})
	drained := time.Since(t0)
	e.waitEqual(3 * time.Minute)
	_ = cmd.Process.Signal(os_SIGTERM)
	_ = cmd.Wait()
	peak := done()
	t.Logf("%s %s | %d changes drained %s after start (writing took %s): %.0f changes/s; %d batches; latency p50 %dms p99 %dms; peak RSS %d MB; pollInterval 100ms; target equals source",
		v.name, phase, rep.Changes, drained.Round(time.Millisecond), wroteFor.Round(time.Millisecond), float64(rep.Changes)/drained.Seconds(), rep.Batches, rep.LatencyP50Ms, rep.LatencyP99Ms, peak/1024)
}
