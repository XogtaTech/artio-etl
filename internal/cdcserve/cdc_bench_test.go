package cdcserve

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// The throughput and latency measurement behind the numbers in the report. It
// runs the real binary as a subprocess so its resident memory is the
// process's, and is off unless ARTIO_CDC_BENCH=1:
//
//	ARTIO_CDC_BENCH=1 ARTIO_CDC_PG_URL=... go test ./internal/cdcserve -run LiveBench -v
func TestLiveBenchThroughputAndLatency(t *testing.T) {
	if os.Getenv("ARTIO_CDC_BENCH") != "1" {
		t.Skip("ARTIO_CDC_BENCH is not 1")
	}
	for _, strategy := range []string{"copy-on-write", "merge-on-read"} {
		t.Run(strategy, func(t *testing.T) { benchOnce(t, strategy) })
	}
}

// writeLoad runs `txs` transactions of 1000 changes each (400 inserts, 400
// updates, 200 deletes), pausing `every` between them.
func (e *live) writeLoad(txs int, every time.Duration) {
	conn, err := pgx.Connect(context.Background(), e.url)
	if err != nil {
		e.t.Fatal(err)
	}
	defer conn.Close(context.Background())
	for i := 0; i < txs; i++ {
		start := time.Now()
		base := int64(10_000_000 + i*400)
		upd := int64(1 + (i*400)%99_000)
		del := int64(10_000_000 + (i-3)*400)
		tx, err := conn.Begin(context.Background())
		if err != nil {
			e.t.Fatal(err)
		}
		for _, q := range []string{
			fmt.Sprintf(`INSERT INTO %s SELECT g, 'n' || g, g FROM generate_series(%d, %d) g`, e.table, base, base+399),
			fmt.Sprintf(`UPDATE %s SET amount = amount + 1 WHERE id BETWEEN %d AND %d`, e.table, upd, upd+399),
		} {
			if _, err := tx.Exec(context.Background(), q); err != nil {
				e.t.Fatal(err)
			}
		}
		if i >= 3 {
			if _, err := tx.Exec(context.Background(), fmt.Sprintf(`DELETE FROM %s WHERE id BETWEEN %d AND %d`, e.table, del, del+199)); err != nil {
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

func rssKB(pid int) int {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return 0
	}
	n, _ := strconv.Atoi(strings.TrimSpace(string(out)))
	return n
}

func benchOnce(t *testing.T, strategy string) {
	for _, phase := range []struct {
		name  string
		txs   int
		every time.Duration
	}{
		{"burst: 1M changes as fast as Postgres writes them", 1000, 0},
		{"paced: 5k changes/s for 20s", 100, 200 * time.Millisecond},
	} {
		// Copy-on-write rewrites the files its keys live in and keeps the old
		// ones until snapshots expire, so a burst of a thousand commits writes
		// gigabytes; it is run only when asked for.
		if strategy == "copy-on-write" && phase.every == 0 && os.Getenv("ARTIO_CDC_BENCH_COW_BURST") != "1" {
			continue
		}
		e := newLive(t, "cdc_bench")
		e.create(100_000)
		bin := buildBinary(t, e.dir)
		f := e.writeFiles(t, e.doc(replaceLoad(strategy)))
		cmd := exec.Command(bin, "serve", f.doc, "--connections-file", f.conns, "--catalogs-file", f.cats, "--progress-addr", f.addr) // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
		logs := &bytes{}
		cmd.Stderr = logs
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		var peak int
		var mu sync.Mutex
		stopRSS := make(chan struct{})
		go func() {
			for {
				select {
				case <-stopRSS:
					return
				case <-time.After(100 * time.Millisecond):
					r := rssKB(cmd.Process.Pid)
					mu.Lock()
					peak = max(peak, r)
					mu.Unlock()
				}
			}
		}()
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
		eventually(t, 5*time.Minute, "streaming", func() bool { r, ok := get(); return ok && r.State == "streaming" })

		t0 := time.Now()
		e.writeLoad(phase.txs, phase.every)
		wrote := time.Since(t0)
		want := int64(phase.txs * 1000)
		want -= int64(3 * 200) // the first three transactions delete nothing
		var rep BlockReport
		eventually(t, 15*time.Minute, "the stream to drain", func() bool {
			rep, _ = get()
			return rep.Changes >= want && rep.CaughtUp
		})
		drained := time.Since(t0)
		e.waitEqual(2 * time.Minute)
		close(stopRSS)
		_ = cmd.Process.Signal(os_SIGTERM)
		_ = cmd.Wait()
		mu.Lock()
		t.Logf("%s | %s | wrote %d changes in %s, drained %s after start: %.0f changes/s end to end (%.0f/s written); %d batches; latency p50 %dms p99 %dms; peak RSS %d MB; target equals source",
			strategy, phase.name, rep.Changes, wrote.Round(time.Millisecond), drained.Round(time.Millisecond),
			float64(rep.Changes)/drained.Seconds(), float64(rep.Changes)/wrote.Seconds(), rep.Batches, rep.LatencyP50Ms, rep.LatencyP99Ms, peak/1024)
		mu.Unlock()
	}
}
