package cdcserve

import (
	"context"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/maintain"
	"github.com/xogtatech/artio-etl/internal/targets"
)

// maintenance is a block's maintenance policy and its schedule.
//
// It runs on the goroutine that applies batches, between two of them. That is
// the whole of how this process avoids racing itself: while a compaction runs,
// the sink is not applying a batch, so the only writers the compaction's
// validation has to guard against are other processes. The cost is the other
// side of the same fact. A batch that arrives during a long compaction waits in
// the queue, the queue fills, the source reader blocks on it, and the stream's
// lag grows until the compaction ends: backpressure, not loss. The source holds
// the log (a replication slot, a binlog position, a Kafka offset) from the
// committed offset on, and nothing is acknowledged that is not in the table.
// The metrics show it: state "maintaining", queueDepth, and
// maintenance.blockedBatches.
type maintenance struct {
	compact, expire contract.Every
	opts            maintain.Options

	lastCompact, lastExpire time.Time
	sinceCompact            int // batches applied since the last compaction
	sinceExpire             int
}

// newMaintenance reads a target's maintenance block; nil when it has none.
func newMaintenance(m *contract.Maintenance) (*maintenance, error) {
	if m == nil {
		return nil, nil
	}
	out := &maintenance{lastCompact: time.Now(), lastExpire: time.Now()}
	var err error
	if m.CompactEvery != "" {
		if out.compact, err = contract.ParseEvery(m.CompactEvery); err != nil {
			return nil, err
		}
	}
	if m.ExpireEvery != "" {
		if out.expire, err = contract.ParseEvery(m.ExpireEvery); err != nil {
			return nil, err
		}
	}
	if m.Retention != "" {
		if out.opts.Retention, err = contract.ParseDuration(m.Retention); err != nil {
			return nil, err
		}
	}
	out.opts.Keep = m.Keep
	if m.TargetFileSize != "" {
		if out.opts.Target, err = contract.ParseSize(m.TargetFileSize); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (e *maintenance) active() bool {
	return e != nil && (e.compact != contract.Every{} || e.expire != contract.Every{})
}

// tick is how often the loop wakes to check time-based schedules.
func (e *maintenance) tick() time.Duration {
	smallest := time.Minute
	for _, ev := range []contract.Every{e.compact, e.expire} {
		if ev.Interval > 0 && ev.Interval/4 < smallest {
			smallest = ev.Interval / 4
		}
	}
	if smallest < 250*time.Millisecond {
		smallest = 250 * time.Millisecond
	}
	return smallest
}

func due(ev contract.Every, last time.Time, since int) bool {
	switch {
	case ev.Commits > 0:
		return since >= ev.Commits
	case ev.Interval > 0:
		return time.Since(last) >= ev.Interval
	}
	return false
}

// maybeMaintain runs whatever is due. queue is the batches waiting behind it.
func (cb *cdcBlock) maybeMaintain(ctx context.Context, queue chan cdc.ChangeBatch) {
	e := cb.maint
	if !e.active() {
		return
	}
	doC := due(e.compact, e.lastCompact, e.sinceCompact)
	doE := due(e.expire, e.lastExpire, e.sinceExpire)
	if !doC && !doE {
		return
	}
	opts := e.opts
	cb.m.maintenanceStarted()
	cb.log.Info("maintenance starting", "compact", doC, "expire", doE, "queued", len(queue))
	rep, err := maintain.Run(ctx, cb.sink.Catalog(), cb.sink.Identifier(), doC, doE, opts)
	now := time.Now()
	if doC {
		e.lastCompact, e.sinceCompact = now, 0
	}
	if doE {
		e.lastExpire, e.sinceExpire = now, 0
	}
	cb.m.maintenanceFinished(rep, err, len(queue))
	if err != nil && ctx.Err() == nil {
		// A rewrite that kept losing to another writer, or a catalog that
		// would not answer, is retried at the next schedule. The stream does not
		// stop for it: the table is exactly as correct as it was.
		cb.log.Warn("maintenance failed", "error", err.Error())
	} else if rep != nil {
		cb.log.Info("maintenance done", "summary", rep.Summary(), "queued", len(queue))
	}
	if rerr := cb.sink.Reload(context.Background()); rerr != nil {
		cb.log.Warn("reloading after maintenance", "error", rerr.Error())
	}
	cb.m.filesFrom(cb.sink)
}

// --- metrics ----------------------------------------------------------------

type maintMetrics struct {
	running bool
	since   time.Time
	// blocked is the most batches seen waiting behind a maintenance pass when it
	// ended; it is the backpressure a pass caused.
	blocked int
	runs    int64
	errors  int64
	totalMs int64
	lastErr string

	compactions      int64
	lastCompactAt    time.Time
	lastCompactMs    int64
	lastDataBefore   int
	lastDataAfter    int
	lastDeleteBefore int
	lastDeleteAfter  int
	lastBytes        int64
	lastConflicts    int
	deleteRemoved    int64
	bytesRewritten   int64

	expirations      int64
	lastExpireAt     time.Time
	snapshotsExpired int64
	filesDeleted     int64
}

// MaintenanceReport is the maintenance section of a block's /metrics.
type MaintenanceReport struct {
	Running bool `json:"running"`
	// BlockedBatches is the most batches that were waiting behind a maintenance
	// pass when it finished: the backpressure it caused. They are delayed, not
	// dropped.
	BlockedBatches int    `json:"blockedBatches"`
	Runs           int64  `json:"runs"`
	Errors         int64  `json:"errors"`
	TotalSeconds   int64  `json:"totalSeconds"`
	LastError      string `json:"lastError,omitempty"`

	Compactions             int64  `json:"compactions"`
	LastCompaction          string `json:"lastCompaction,omitempty"`
	LastCompactionMs        int64  `json:"lastCompactionMs"`
	LastDataFilesBefore     int    `json:"lastDataFilesBefore"`
	LastDataFilesAfter      int    `json:"lastDataFilesAfter"`
	LastDeleteFilesBefore   int    `json:"lastDeleteFilesBefore"`
	LastDeleteFilesAfter    int    `json:"lastDeleteFilesAfter"`
	LastBytesWritten        int64  `json:"lastBytesWritten"`
	LastConflicts           int    `json:"lastConflicts"`
	DeleteFilesRemovedAll   int64  `json:"deleteFilesRemoved"`
	BytesRewrittenAll       int64  `json:"bytesRewritten"`
	Expirations             int64  `json:"expirations"`
	LastExpiration          string `json:"lastExpiration,omitempty"`
	SnapshotsExpiredAll     int64  `json:"snapshotsExpired"`
	FilesDeletedByExpiryAll int64  `json:"filesDeletedByExpiry"`
}

func (b *blockMetrics) maintenanceStarted() {
	b.mu.Lock()
	b.maint.running, b.maint.since = true, time.Now()
	b.state = "maintaining"
	b.mu.Unlock()
}

func (b *blockMetrics) maintenanceFinished(r *maintain.Report, err error, queued int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	m := &b.maint
	m.running = false
	if b.state == "maintaining" {
		b.state = "streaming"
	}
	m.runs++
	m.totalMs += time.Since(m.since).Milliseconds()
	if queued > m.blocked {
		m.blocked = queued
	}
	if err != nil {
		m.errors++
		m.lastErr = err.Error()
	} else {
		m.lastErr = ""
	}
	if r == nil {
		return
	}
	if c := r.Compact; c != nil && (err == nil || c.Attempts > 0) {
		m.compactions++
		m.lastCompactAt = time.Now()
		m.lastCompactMs = c.DurationMs
		m.lastDataBefore, m.lastDataAfter = c.DataFilesBefore, c.DataFilesAfter
		m.lastDeleteBefore, m.lastDeleteAfter = c.DeleteFilesBefore, c.DeleteFilesAfter
		m.lastBytes, m.lastConflicts = c.BytesWritten, c.Conflicts
		m.deleteRemoved += int64(c.DeleteFilesRemoved)
		m.bytesRewritten += c.BytesWritten
	}
	if e := r.Expire; e != nil {
		m.expirations++
		m.lastExpireAt = time.Now()
		m.snapshotsExpired += int64(e.SnapshotsExpired)
		m.filesDeleted += int64(e.DataFilesDeleted + e.DeleteFilesDeleted + e.ManifestsDeleted + e.ManifestListsDeleted)
	}
}

// filesFrom records how many data and delete files the table has, from the
// current snapshot's summary, which costs no manifest read. The delete file
// count is what a reader pays for and what compaction exists to bring to zero.
func (b *blockMetrics) filesFrom(s *targets.CDCSink) {
	d, del, ok := s.DataAndDeleteFiles()
	if !ok {
		return
	}
	b.mu.Lock()
	b.dataFiles, b.deleteFiles = d, del
	b.mu.Unlock()
}

func (m *maintMetrics) report(running bool) *MaintenanceReport {
	r := &MaintenanceReport{
		Running: running, BlockedBatches: m.blocked, Runs: m.runs, Errors: m.errors, TotalSeconds: m.totalMs / 1000, LastError: m.lastErr,
		Compactions: m.compactions, LastCompactionMs: m.lastCompactMs,
		LastDataFilesBefore: m.lastDataBefore, LastDataFilesAfter: m.lastDataAfter,
		LastDeleteFilesBefore: m.lastDeleteBefore, LastDeleteFilesAfter: m.lastDeleteAfter,
		LastBytesWritten: m.lastBytes, LastConflicts: m.lastConflicts,
		DeleteFilesRemovedAll: m.deleteRemoved, BytesRewrittenAll: m.bytesRewritten,
		Expirations: m.expirations, SnapshotsExpiredAll: m.snapshotsExpired, FilesDeletedByExpiryAll: m.filesDeleted,
	}
	if !m.lastCompactAt.IsZero() {
		r.LastCompaction = m.lastCompactAt.UTC().Format(time.RFC3339)
	}
	if !m.lastExpireAt.IsZero() {
		r.LastExpiration = m.lastExpireAt.UTC().Format(time.RFC3339)
	}
	return r
}
