package progress

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"time"
)

// Serve exposes a collector over HTTP for as long as ctx lives.
//
// The engine serves this itself rather than reporting to the control plane,
// for the same reason Spark's driver serves its own UI: the thing being
// watched is the process doing the work, and a run on a laptop or in a pod
// with no control plane reachable is exactly when watching it is most useful.
//
//	GET /progress       server-sent events, one snapshot per tick
//	GET /progress.json  one snapshot, for a caller that would rather poll
//
// Snapshots are sampled on a timer rather than pushed per batch. A batch is
// small and frequent; a viewer is neither. Sampling makes the cost of being
// watched a function of the tick rather than of the data, which is what keeps
// this safe to leave on.
func Serve(ctx context.Context, addr string, c *Collector, o Options) (string, error) {
	listener, err := net.Listen("tcp", Loopback(addr))
	if err != nil {
		return "", fmt.Errorf("progress: cannot listen on %s: %w", addr, err)
	}
	if o.Every <= 0 {
		o.Every = time.Second
	}
	every := o.Every
	headers := func(w http.ResponseWriter) {
		if o.AllowOrigin != "" {
			w.Header().Set("Access-Control-Allow-Origin", o.AllowOrigin)
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /progress.json", func(w http.ResponseWriter, _ *http.Request) {
		headers(w)
		writeJSON(w, c.Snapshot())
	})
	mux.HandleFunc("GET /progress", func(w http.ResponseWriter, r *http.Request) {
		headers(w)
		stream(r.Context(), w, c, every)
	})

	if o.Extra != nil {
		o.Extra(mux)
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { // #nosec G118 -- deliberately outlives the request: the progress server shuts down after the request's context ends
		<-ctx.Done()
		// The run is over; give a connected viewer a moment to receive the
		// final snapshot rather than cutting it off mid-frame.
		shutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	go func() { _ = server.Serve(listener) }()

	return listener.Addr().String(), nil
}

// Options configures Serve.
type Options struct {
	// Every is how often a stream samples the collector; zero means a second.
	Every time.Duration
	// AllowOrigin is the one browser origin, e.g. http://localhost:5173, that
	// may read the endpoints from a page it serves. Empty sends no CORS header,
	// so only same-origin pages and non-browser clients can read them.
	AllowOrigin string
	// Extra adds routes on the same listener: the resident cdc service adds
	// /healthz and /metrics beside /progress rather than opening a second port.
	Extra func(*http.ServeMux)
}

// Loopback is the address Serve listens on for addr: an address with no host
// (":8780") binds the loopback interface rather than every interface, so the
// endpoints are reachable from another machine only when a host such as
// 0.0.0.0 is named explicitly.
func Loopback(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host != "" {
		return addr
	}

	return net.JoinHostPort("127.0.0.1", port)
}

func writeJSON(w http.ResponseWriter, report Report) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(report)
}

func stream(ctx context.Context, w http.ResponseWriter, c *Collector, every time.Duration) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)

		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	// Proxies that buffer would hold every event until the run ended, which
	// is precisely the failure this endpoint exists to avoid.
	w.Header().Set("X-Accel-Buffering", "no")

	ticker := time.NewTicker(every)
	defer ticker.Stop()

	send := func() bool {
		report := c.Snapshot()
		raw, err := json.Marshal(report)
		if err != nil {
			return false
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", raw); err != nil { // nosemgrep: go.lang.security.audit.xss.no-fprintf-to-responsewriter.no-fprintf-to-responsewriter -- server-sent events carrying JSON, not HTML
			return false
		}
		flusher.Flush()

		return report.Status == "running"
	}

	// Send immediately: a viewer that connects mid-run should see the run, not
	// a blank panel until the next tick.
	if !send() {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !send() {
				// The run has finished and the final snapshot has gone out.
				return
			}
		}
	}
}
