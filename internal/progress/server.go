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
func Serve(ctx context.Context, addr string, c *Collector, every time.Duration) (string, error) {
	return ServeWith(ctx, addr, c, every, nil)
}

// ServeWith is Serve with more routes on the same listener: the resident cdc
// service adds /healthz and /metrics beside /progress rather than opening a
// second port.
func ServeWith(ctx context.Context, addr string, c *Collector, every time.Duration, extra func(*http.ServeMux)) (string, error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return "", fmt.Errorf("progress: cannot listen on %s: %w", addr, err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /progress.json", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, c.Snapshot())
	})
	mux.HandleFunc("GET /progress", func(w http.ResponseWriter, r *http.Request) {
		stream(r.Context(), w, c, every)
	})

	if extra != nil {
		extra(mux)
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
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

func cors(w http.ResponseWriter) {
	// The viewer is a page served from somewhere else — a dev server, or the
	// built UI on another host. This endpoint exposes counters for a run the
	// caller already started; there is nothing here to protect from a reader,
	// and no state a request can change.
	w.Header().Set("Access-Control-Allow-Origin", "*")
}

func writeJSON(w http.ResponseWriter, report Report) {
	cors(w)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(report)
}

func stream(ctx context.Context, w http.ResponseWriter, c *Collector, every time.Duration) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)

		return
	}
	cors(w)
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
		if _, err := fmt.Fprintf(w, "data: %s\n\n", raw); err != nil {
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
