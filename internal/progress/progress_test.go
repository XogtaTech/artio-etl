package progress

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// A nil collector is the common case — most runs are unwatched — and it has to
// be usable without the runner branching around every call.
func TestANilCollectorIsSilentlyUsable(t *testing.T) {
	var c *Collector
	c.Declare("df_a")
	c.Add("df_a", 10, 100)
	c.Close("df_a")
	c.Finish("succeeded")
	if got := c.Snapshot(); got.Status != "unknown" || got.Nodes == nil {
		t.Fatalf("a nil collector must still answer: %+v", got)
	}
}

// Joins consume two streams at once, on different goroutines, so this is
// contended by construction. The counters live under the collector's lock
// rather than on the node for exactly that reason.
func TestCountingIsSafeUnderConcurrentNodes(t *testing.T) {
	c := New("r", "p", time.Now())
	var wg sync.WaitGroup
	for _, node := range []string{"df_left", "df_right", "df_join"} {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				c.Add(name, 2, 64)
			}
		}(node)
	}
	// A reader in the middle of it, which is what the endpoint does.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			_ = c.Snapshot()
		}
	}()
	wg.Wait()

	got := c.Snapshot()
	if got.TotalRows != 3000 {
		t.Fatalf("total rows = %d, want 3000", got.TotalRows)
	}
	for _, n := range got.Nodes {
		if n.Rows != 1000 || n.Bytes != 32000 {
			t.Errorf("%s: %d rows, %d bytes", n.Name, n.Rows, n.Bytes)
		}
	}
}

// A declared node with no rows must appear. It is the interesting case — the
// step that produced nothing — and a view that only shows what has flowed
// cannot show it at all.
func TestADeclaredNodeAppearsBeforeAnythingFlows(t *testing.T) {
	c := New("r", "p", time.Now())
	c.Declare("df_empty")
	c.Add("df_full", 5, 50)

	got := c.Snapshot()
	if len(got.Nodes) != 2 {
		t.Fatalf("both nodes belong in the snapshot: %+v", got.Nodes)
	}
	if got.Nodes[0].Name != "df_empty" || got.Nodes[0].Rows != 0 || got.Nodes[0].Done {
		t.Errorf("empty node: %+v", got.Nodes[0])
	}
}

// "Nothing yet" and "nothing more" are different answers and the view draws
// them differently.
func TestClosingSeparatesEmptyFromFinished(t *testing.T) {
	c := New("r", "p", time.Now())
	c.Declare("df_a")
	if c.Snapshot().Nodes[0].Done {
		t.Fatal("a node that has not been closed is not done")
	}
	c.Close("df_a")
	if !c.Snapshot().Nodes[0].Done {
		t.Fatal("a closed node is done")
	}
}

// Finishing closes every node: a run that failed half way leaves nodes that
// never closed themselves, and a view still animating them would be claiming
// work is in flight inside a process that has exited.
func TestFinishingClosesEverything(t *testing.T) {
	c := New("r", "p", time.Now())
	c.Add("df_a", 1, 1)
	c.Declare("df_b")
	c.Finish("failed")

	got := c.Snapshot()
	if got.Status != "failed" {
		t.Errorf("status = %q", got.Status)
	}
	for _, n := range got.Nodes {
		if !n.Done {
			t.Errorf("%s left open after the run finished", n.Name)
		}
	}
}

// The rate is over the node's own active window, not the run's. A node that
// waits for an upstream join and then reads fast is fast.
func TestTheRateIsMeasuredOverTheNodesOwnWindow(t *testing.T) {
	c := New("r", "p", time.Now().Add(-10*time.Second))
	c.Add("df_late", 1000, 0)
	time.Sleep(20 * time.Millisecond)
	c.Add("df_late", 1000, 0)
	c.Close("df_late")

	got := c.Snapshot().Nodes[0]
	// Over its own ~20ms window that is a very high rate; over the run's ten
	// seconds it would read as 200/s.
	if got.RowsPerSecond < 1000 {
		t.Fatalf("rate = %.0f/s, measured over the run instead of the node?", got.RowsPerSecond)
	}
}

// The endpoint has to deliver while the run is in flight — that is the whole
// point — and stop once it is over.
func TestTheStreamDeliversDuringTheRunAndEndsWithIt(t *testing.T) {
	c := New("r", "p", time.Now())
	c.Declare("df_a")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, err := Serve(ctx, "127.0.0.1:0", c, Options{Every: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}

	resp, err := http.Get("http://" + addr + "/progress")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if got := resp.Header.Get("Content-Type"); got != "text/event-stream" {
		t.Fatalf("content type = %q", got)
	}

	reader := bufio.NewReader(resp.Body)
	read := func() Report {
		t.Helper()
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				t.Fatalf("reading the stream: %v", err)
			}
			if rest, ok := strings.CutPrefix(line, "data: "); ok {
				var report Report
				if err := json.Unmarshal([]byte(rest), &report); err != nil {
					t.Fatal(err)
				}

				return report
			}
		}
	}

	// The first frame arrives immediately, so a viewer connecting mid-run sees
	// the run rather than a blank panel until the next tick.
	if first := read(); first.Status != "running" {
		t.Fatalf("first frame: %+v", first)
	}

	c.Add("df_a", 7, 70)
	for i := 0; i < 50; i++ {
		if got := read(); got.TotalRows == 7 {
			break
		}
		if i == 49 {
			t.Fatal("rows added mid-run never appeared in the stream")
		}
	}

	// Once the run is over the stream sends a final frame and closes, rather
	// than holding a connection open on a process that is leaving.
	c.Finish("succeeded")
	var finished bool
	for i := 0; i < 50 && !finished; i++ {
		finished = read().Status == "succeeded"
	}
	if !finished {
		t.Fatal("the stream never reported the run as finished")
	}
	// Draining returns rather than blocking, which is the server having closed
	// it. A frame ends with a blank line, so reading one more line proves
	// nothing on its own.
	if _, err := io.ReadAll(reader); err != nil {
		t.Fatalf("draining the closed stream: %v", err)
	}
}

func TestTheOneShotEndpointAnswers(t *testing.T) {
	c := New("r", "p", time.Now())
	c.Add("df_a", 3, 30)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, err := Serve(ctx, "127.0.0.1:0", c, Options{Every: time.Second})
	if err != nil {
		t.Fatal(err)
	}

	resp, err := http.Get("http://" + addr + "/progress.json")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	var report Report
	if err := json.NewDecoder(resp.Body).Decode(&report); err != nil {
		t.Fatal(err)
	}
	if report.TotalRows != 3 || report.Nodes[0].Bytes != 30 {
		t.Fatalf("report = %+v", report)
	}
}

// An address with no host binds loopback: reaching the endpoints from another
// machine takes naming a host such as 0.0.0.0.
func TestAnAddressWithNoHostBindsLoopback(t *testing.T) {
	for in, want := range map[string]string{
		":8780":          "127.0.0.1:8780",
		":0":             "127.0.0.1:0",
		"0.0.0.0:8780":   "0.0.0.0:8780",
		"10.0.0.5:8780":  "10.0.0.5:8780",
		"[::1]:8780":     "[::1]:8780",
		"localhost:8780": "localhost:8780",
	} {
		if got := Loopback(in); got != want {
			t.Errorf("Loopback(%q) = %q, want %q", in, got, want)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, err := Serve(ctx, ":0", New("r", "p", time.Now()), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(addr, "127.0.0.1:") {
		t.Fatalf("listening on %s, want 127.0.0.1", addr)
	}
}

// No origin configured sends no CORS header; a configured one is sent as is,
// never a wildcard.
func TestCORSOnlyForTheConfiguredOrigin(t *testing.T) {
	for _, origin := range []string{"", "http://localhost:5173"} {
		ctx, cancel := context.WithCancel(context.Background())
		addr, err := Serve(ctx, "127.0.0.1:0", New("r", "p", time.Now()), Options{AllowOrigin: origin})
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		req, _ := http.NewRequest(http.MethodGet, "http://"+addr+"/progress.json", nil)
		req.Header.Set("Origin", "http://elsewhere.example")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		resp.Body.Close()
		cancel()
		if got := resp.Header.Get("Access-Control-Allow-Origin"); got != origin {
			t.Fatalf("configured %q: Access-Control-Allow-Origin = %q", origin, got)
		}
	}
}
