package cdcserve

import (
	"context"
	"github.com/xogtatech/artio-etl/internal/sources"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/targets"
)

// --- metrics ----------------------------------------------------------------

// CDCMetrics is the resident service's counters, served as JSON.
type CDCMetrics struct {
	pipeline string
	started  time.Time
	mu       sync.Mutex
	blocks   map[string]*blockMetrics
	catalogs []sources.CatalogTransport
}

type blockMetrics struct {
	mu    sync.Mutex
	block string
	table string
	state string
	err   string

	transport *cdc.Transport

	offset    string
	head      string
	lag       int64
	lagUnit   string
	driver    string
	eventLag  time.Duration
	caughtUp  bool
	batches   int64
	rows      int64
	changes   int64
	txs       int64
	reconnect int64
	snapRows  int64
	queueLen  int
	lastApply time.Time
	lastEvent time.Time
	recent    []sample
	lat       []float64

	// dataFiles and deleteFiles are the table's file counts as of its last
	// commit; deleteFiles is the number a reader pays to apply.
	dataFiles, deleteFiles int
	maint                  maintMetrics
	maintOn                bool
}

type sample struct {
	at      time.Time
	rows    int
	batches int
}

func (m *CDCMetrics) add(block, table, driver string) *blockMetrics {
	m.mu.Lock()
	defer m.mu.Unlock()
	bm := &blockMetrics{block: block, table: table, driver: driver, state: "starting"}
	m.blocks[block] = bm
	return bm
}

func (b *blockMetrics) setTransport(t cdc.Transport) {
	b.mu.Lock()
	b.transport = &t
	b.mu.Unlock()
}

func (b *blockMetrics) setState(s string) {
	b.mu.Lock()
	b.state = s
	b.mu.Unlock()
}
func (b *blockMetrics) fail(err error) {
	b.mu.Lock()
	b.state, b.err = "failed", err.Error()
	b.mu.Unlock()
}
func (b *blockMetrics) reconnected() {
	b.mu.Lock()
	b.reconnect++
	b.mu.Unlock()
}
func (b *blockMetrics) snapshotRows(n int64) {
	b.mu.Lock()
	b.snapRows = n
	b.mu.Unlock()
}
func (b *blockMetrics) queued(n int) {
	b.mu.Lock()
	b.queueLen = n
	b.mu.Unlock()
}
func (b *blockMetrics) setOffset(o cdc.Offset) {
	b.mu.Lock()
	b.offset = cdc.Format(o)
	b.mu.Unlock()
}

func (b *blockMetrics) applied(batch cdc.ChangeBatch, col *cdc.Collapsed, res *targets.MergeResult, took time.Duration) {
	now := time.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	b.offset = cdc.Format(batch.End)
	b.batches++
	b.rows += int64(len(col.Finals))
	b.changes += int64(col.In)
	b.txs += int64(batch.Txs)
	b.lastApply = now
	b.lastEvent = batch.LastCommit
	b.recent = append(b.recent, sample{now, col.In, 1})
	cut := now.Add(-10 * time.Second)
	for len(b.recent) > 1 && b.recent[0].at.Before(cut) {
		b.recent = b.recent[1:]
	}
	// End to end: the commit in the source to the commit in the table. The
	// batch's first transaction waited longest, so it is the one measured.
	b.lat = append(b.lat, now.Sub(batch.FirstCommit).Seconds())
	if len(b.lat) > 100_000 {
		b.lat = b.lat[len(b.lat)-50_000:]
	}
}

// Latencies are the end-to-end latencies recorded, in seconds.
func (m *CDCMetrics) Latencies(block string) []float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.blocks[block]
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]float64(nil), b.lat...)
}

// BlockReport is one block's section of /metrics.
type BlockReport struct {
	Block  string `json:"block"`
	Driver string `json:"driver"`
	Table  string `json:"table"`
	State  string `json:"state"`
	Error  string `json:"error,omitempty"`
	Offset string `json:"offset,omitempty"`
	Head   string `json:"head,omitempty"`
	// Lag is the log between the table's committed offset and the source's
	// head, counted in LagUnit: bytes (postgres, mysql without GTIDs),
	// transactions (mysql with GTIDs), records (kafka), seconds (mongodb) or
	// lsn (sqlserver: an order, not a size). 0 means caught up.
	// Transport is how the connector reaches the source (tls off, verified
	// or unverified, with a note), for a driver that can say.
	Transport     *cdc.Transport `json:"transport,omitempty"`
	Lag           int64          `json:"lag"`
	LagUnit       string         `json:"lagUnit"`
	EventLagMs    int64          `json:"eventLagMs"`
	CaughtUp      bool           `json:"caughtUp"`
	Batches       int64          `json:"batches"`
	Rows          int64          `json:"rows"`
	Changes       int64          `json:"changes"`
	Transactions  int64          `json:"transactions"`
	BatchesPerSec float64        `json:"batchesPerSec"`
	RowsPerSec    float64        `json:"rowsPerSec"`
	// Commit-in-the-source to commit-in-the-table latency of a batch\'s oldest transaction.
	LatencyP50Ms int64  `json:"latencyP50Ms"`
	LatencyP99Ms int64  `json:"latencyP99Ms"`
	LastCommit   string `json:"lastCommit,omitempty"`
	Reconnects   int64  `json:"reconnects"`
	QueueDepth   int    `json:"queueDepth"`
	SnapshotRows int64  `json:"snapshotRows,omitempty"`
	// DataFiles and DeleteFiles are the table's file counts as of its last
	// commit. DeleteFiles are the files every reader has to apply, and what
	// maintenance exists to keep low.
	DataFiles   int                `json:"dataFiles"`
	DeleteFiles int                `json:"deleteFiles"`
	Maintenance *MaintenanceReport `json:"maintenance,omitempty"`
}

// Report is the /metrics body.
type Report struct {
	Pipeline string        `json:"pipeline"`
	Uptime   string        `json:"uptime"`
	Blocks   []BlockReport `json:"blocks"`
	// Catalogs lists each catalog reached without verifying its server
	// (rest.tls.skip-verify true).
	Catalogs []sources.CatalogTransport `json:"catalogs,omitempty"`
}

// Report snapshots every block.
func (m *CDCMetrics) Report() Report {
	m.mu.Lock()
	names := make([]string, 0, len(m.blocks))
	for n := range m.blocks {
		names = append(names, n)
	}
	m.mu.Unlock()
	sort.Strings(names)
	r := Report{Pipeline: m.pipeline, Uptime: time.Since(m.started).Round(time.Second).String(), Catalogs: m.catalogs}
	for _, n := range names {
		m.mu.Lock()
		b := m.blocks[n]
		m.mu.Unlock()
		b.mu.Lock()
		br := BlockReport{
			Block: b.block, Driver: b.driver, Table: b.table, State: b.state, Error: b.err, Offset: b.offset, Head: b.head,
			Lag: b.lag, LagUnit: b.lagUnit, CaughtUp: b.caughtUp, Batches: b.batches, Rows: b.rows, Changes: b.changes,
			Transactions: b.txs, Reconnects: b.reconnect, QueueDepth: b.queueLen, SnapshotRows: b.snapRows,
			DataFiles: b.dataFiles, DeleteFiles: b.deleteFiles, Transport: b.transport,
		}
		if b.maintOn {
			br.Maintenance = b.maint.report(b.maint.running)
		}
		if b.caughtUp {
			br.EventLagMs = 0
		} else if !b.lastEvent.IsZero() {
			br.EventLagMs = time.Since(b.lastEvent).Milliseconds()
		}
		if !b.lastApply.IsZero() {
			br.LastCommit = b.lastApply.UTC().Format(time.RFC3339Nano)
		}
		if len(b.recent) > 0 {
			span := time.Since(b.recent[0].at).Seconds()
			if span < 1 {
				span = 1
			}
			var rows, batches int
			for _, s := range b.recent {
				rows += s.rows
				batches += s.batches
			}
			br.RowsPerSec, br.BatchesPerSec = float64(rows)/span, float64(batches)/span
		}
		if n := len(b.lat); n > 0 {
			l := append([]float64(nil), b.lat...)
			sort.Float64s(l)
			br.LatencyP50Ms = int64(l[n/2] * 1000)
			br.LatencyP99Ms = int64(l[min(n-1, n*99/100)] * 1000)
		}
		b.mu.Unlock()
		r.Blocks = append(r.Blocks, br)
	}
	return r
}

func (m *CDCMetrics) routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONBody(w, http.StatusOK, m.Report())
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		rep := m.Report()
		status := http.StatusOK
		for _, b := range rep.Blocks {
			if b.State == "failed" || b.State == "stopped" {
				status = http.StatusServiceUnavailable
			}
		}
		writeJSONBody(w, status, rep)
	})
}

// sampleLag keeps a block's lag current: the log between what the table has
// committed and what the source has, and whether the stream is idle.
func (cb *cdcBlock) sampleLag(ctx context.Context, queue chan cdc.ChangeBatch) {
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		// The queue's depth is sampled here as well as when a batch is taken
		// from it: while a maintenance pass runs nothing is taken, and the
		// depth is exactly what shows the pass holding the stream back.
		cb.m.queued(len(queue))
		sctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		head, err := cb.conn.Head(sctx)
		cancel()
		if err != nil || head == nil {
			continue
		}
		cb.m.mu.Lock()
		cur, _ := cdc.ParseOffset(cb.m.offset)
		idle := len(queue) == 0
		cb.m.mu.Unlock()
		pos := cur
		// Everything the source sent up to its keepalive has been received:
		// unrelated writes after our last commit are not lag.
		if cg, ok := cb.conn.(cdc.Caughter); ok && idle {
			if c := cg.CaughtUp(); c != nil && (pos == nil || c.Covers(pos)) {
				pos = c
			}
		}
		var lag int64
		if pos != nil {
			lag = cb.conn.Distance(pos, head)
		}
		cb.m.mu.Lock()
		cb.m.head = cdc.Format(head)
		cb.m.lag, cb.m.lagUnit = lag, cdc.UnitOf(head)
		cb.m.caughtUp = idle && lag == 0
		cb.m.mu.Unlock()
	}
}

func (m *CDCMetrics) exitWhenCaughtUp(ctx context.Context, cancel func()) {
	quiet := 0
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		rep := m.Report()
		all := len(rep.Blocks) > 0
		for _, b := range rep.Blocks {
			all = all && b.State == "streaming" && b.CaughtUp
		}
		if all {
			if quiet++; quiet >= 2 {
				cancel()
				return
			}
		} else {
			quiet = 0
		}
	}
}
