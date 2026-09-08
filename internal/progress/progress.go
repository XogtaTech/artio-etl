// Package progress reports what a run is doing while it is still doing it.
//
// The engine already knows: a node counts rows as batches pass through it,
// because a streamed node has to count them to report a row count at the end.
// That number was only ever read once the run was over. Here it is read as it
// changes, which is what turns a result into a picture of a pipeline working.
//
// The shape of the answer is per node rather than per run — "how much has come
// through this point" is the question a canvas can draw, and the same question
// Spark's SQL view answers for an operator.
package progress

import (
	"sort"
	"sync"
	"time"
)

// Collector accumulates per-node counters during a run.
//
// A nil *Collector is usable and does nothing, so a run with no observer costs
// one nil check per batch and the runner needs no branches around it.
type Collector struct {
	mu      sync.Mutex
	runID   string
	name    string
	started time.Time
	status  string
	nodes   map[string]*counter
	order   []string
}

type counter struct {
	rows   int64
	bytes  int64
	first  time.Time
	last   time.Time
	closed bool
}

// New returns a collector for one run.
func New(runID, pipeline string, started time.Time) *Collector {
	return &Collector{
		runID: runID, name: pipeline, started: started,
		status: "running", nodes: map[string]*counter{},
	}
}

// Declare registers a node before anything flows through it, so the picture
// starts complete. A canvas that grows nodes as they first produce rows reads
// as a pipeline being built rather than one running, and a node that never
// produces anything — the interesting case — would never appear at all.
func (c *Collector) Declare(node string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.declare(node)
}

func (c *Collector) declare(node string) *counter {
	if existing, ok := c.nodes[node]; ok {
		return existing
	}
	fresh := &counter{}
	c.nodes[node] = fresh
	c.order = append(c.order, node)

	return fresh
}

// Add records a batch that passed through a node.
//
// Called from whichever goroutine is consuming that node's stream, and joins
// consume two at once, so this is the synchronisation point rather than the
// node's own field.
func (c *Collector) Add(node string, rows int, bytes int64) {
	if c == nil {
		return
	}
	now := time.Now()

	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.declare(node)
	if e.first.IsZero() {
		e.first = now
	}
	e.rows += int64(rows)
	e.bytes += bytes
	e.last = now
}

// Close marks a node finished, which is what separates "nothing has arrived
// yet" from "nothing is coming".
func (c *Collector) Close(node string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.declare(node).closed = true
}

// Finish records the run's outcome; the last snapshot is then the true one.
func (c *Collector) Finish(status string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.status = status
	for _, e := range c.nodes {
		e.closed = true
	}
}

// Node is one point in the pipeline, as of a snapshot.
type Node struct {
	Name  string `json:"name"`
	Rows  int64  `json:"rows"`
	Bytes int64  `json:"bytes"`
	// RowsPerSecond over the node's own active window — from its first batch
	// to its last — rather than over the run. A node that waits ten seconds
	// for an upstream join and then reads a million rows in one is fast, and
	// dividing by the run's elapsed time would report it as slow.
	RowsPerSecond float64 `json:"rowsPerSecond"`
	Done          bool    `json:"done"`
}

// Report is one snapshot of a run.
type Report struct {
	RunID     string `json:"runId"`
	Pipeline  string `json:"pipeline"`
	Status    string `json:"status"`
	ElapsedMS int64  `json:"elapsedMs"`
	Nodes     []Node `json:"nodes"`
	TotalRows int64  `json:"totalRows"`
	At        string `json:"at"`
}

// Snapshot takes a consistent reading of every node.
func (c *Collector) Snapshot() Report {
	if c == nil {
		return Report{Status: "unknown", Nodes: []Node{}}
	}
	now := time.Now()

	c.mu.Lock()
	defer c.mu.Unlock()

	out := Report{
		RunID: c.runID, Pipeline: c.name, Status: c.status,
		ElapsedMS: now.Sub(c.started).Milliseconds(),
		Nodes:     make([]Node, 0, len(c.nodes)),
		At:        now.UTC().Format("2006-01-02T15:04:05.000Z"),
	}
	for _, name := range c.order {
		e := c.nodes[name]
		out.Nodes = append(out.Nodes, Node{
			Name: name, Rows: e.rows, Bytes: e.bytes,
			RowsPerSecond: rate(e, now), Done: e.closed,
		})
		out.TotalRows += e.rows
	}
	sort.SliceStable(out.Nodes, func(i, j int) bool { return out.Nodes[i].Name < out.Nodes[j].Name })

	return out
}

func rate(e *counter, now time.Time) float64 {
	if e.first.IsZero() || e.rows == 0 {
		return 0
	}
	end := now
	if e.closed && !e.last.IsZero() {
		end = e.last
	}
	seconds := end.Sub(e.first).Seconds()
	if seconds <= 0 {
		// Everything arrived inside one clock tick. Reporting an infinite rate
		// is worse than reporting the count as this second's worth.
		return float64(e.rows)
	}

	return float64(e.rows) / seconds
}
