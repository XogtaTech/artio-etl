package mongo_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func rssKB(pid int) int {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return 0
	}
	n, _ := strconv.Atoi(strings.TrimSpace(string(out)))
	return n
}

// 1M changes (40% inserts, 40% updates, 20% deletes) in transactions of 1000,
// into an Iceberg cdc target, merge-on-read, through the real binary so the
// resident memory is the process's. Off unless ARTIO_CDC_BENCH=1.
func TestLiveBenchThroughputAndLatency(t *testing.T) {
	if os.Getenv("ARTIO_CDC_BENCH") != "1" {
		t.Skip("ARTIO_CDC_BENCH is not 1")
	}
	txs := 1000
	if n, err := strconv.Atoi(os.Getenv("ARTIO_CDC_BENCH_TXS")); err == nil {
		txs = n
	}
	e := newLive(t, "bench")
	e.insert(100_000)
	bin := buildBinary(t)
	f := e.writeFiles(e.doc(replaceLoad("merge-on-read")))
	cmd := exec.Command(bin, "serve", f.doc, "--connections-file", f.conns, "--catalogs-file", f.cats, "--progress-addr", f.addr) // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
	logs := &lockedBuf{}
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
	eventually(t, 5*time.Minute, "streaming", func() bool { r, ok := metricsAt(f.addr); return ok && r.State == "streaming" })

	ctx := context.Background()
	sess, err := e.cl.StartSession()
	if err != nil {
		t.Fatal(err)
	}
	defer sess.EndSession(ctx)
	t0 := time.Now()
	for i := 0; i < txs; i++ {
		base := int64(10_000_000 + i*400)
		upd := int64(1 + (i*400)%99_000)
		del := int64(10_000_000 + (i-3)*400)
		var models []mongo.WriteModel
		for j := int64(0); j < 400; j++ {
			models = append(models, mongo.NewInsertOneModel().SetDocument(bson.D{{Key: "_id", Value: base + j}, {Key: "customer", Value: fmt.Sprintf("n%d", base+j)}, {Key: "amount", Value: base + j}}))
			models = append(models, mongo.NewUpdateOneModel().SetFilter(bson.D{{Key: "_id", Value: upd + j}}).SetUpdate(bson.D{{Key: "$inc", Value: bson.D{{Key: "amount", Value: 1}}}}))
		}
		if i >= 3 {
			for j := int64(0); j < 200; j++ {
				models = append(models, mongo.NewDeleteOneModel().SetFilter(bson.D{{Key: "_id", Value: del + j}}))
			}
		}
		if _, err := sess.WithTransaction(ctx, func(c context.Context) (any, error) {
			return e.col.BulkWrite(c, models, nil)
		}); err != nil {
			t.Fatal(err)
		}
	}
	wrote := time.Since(t0)
	want := int64(txs*1000 - 3*200)
	var rep = func() (r struct{ changes int64 }) { return }
	_ = rep
	var last int64
	eventually(t, 20*time.Minute, "the stream to drain", func() bool {
		r, _ := metricsAt(f.addr)
		last = r.Changes
		return r.Changes >= want && r.CaughtUp
	})
	drained := time.Since(t0)
	e.waitEqual(3 * time.Minute)
	r, _ := metricsAt(f.addr)
	close(stopRSS)
	_ = cmd.Process.Signal(syscall.SIGTERM)
	_ = cmd.Wait()
	mu.Lock()
	defer mu.Unlock()
	t.Logf("merge-on-read | wrote %d changes in %s, drained %s after start: %.0f changes/s end to end (%.0f/s written); %d batches; latency p50 %dms p99 %dms; peak RSS %d MB; target equals source",
		last, wrote.Round(time.Millisecond), drained.Round(time.Millisecond), float64(r.Changes)/drained.Seconds(), float64(r.Changes)/wrote.Seconds(),
		r.Batches, r.LatencyP50Ms, r.LatencyP99Ms, peak/1024)
}
