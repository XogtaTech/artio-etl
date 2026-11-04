package cdc

import (
	"time"
)

// BatchOptions bound a batch by rows and by time.
type BatchOptions struct {
	// MaxRows cuts a batch once it holds this many changes. A transaction is
	// never split, so a transaction larger than MaxRows is one oversized batch.
	MaxRows int
	// MaxWait cuts a batch this long after its first transaction arrived, so a
	// quiet source still commits.
	MaxWait time.Duration
}

// Defaults are 10k rows or one second.
func (o BatchOptions) Defaults() BatchOptions {
	if o.MaxRows <= 0 {
		o.MaxRows = 10_000
	}
	if o.MaxWait <= 0 {
		o.MaxWait = time.Second
	}
	return o
}

// Tx is one committed transaction's changes to the table being read.
type Tx struct {
	ID         uint32
	CommitTime time.Time
	// End is the position after the transaction's commit.
	End     Offset
	Changes []Change
}

// ChangeBatch is a run of whole transactions.
type ChangeBatch struct {
	Changes []Change
	// Schema is the table's shape for every change in the batch. A batch is
	// cut before a transaction that carries a different one.
	Schema *Schema
	// End is where the stream stands after the batch: the end of its last
	// transaction.
	End Offset
	// Txs is how many transactions the batch holds.
	Txs         int
	FirstCommit time.Time
	LastCommit  time.Time
}

// Rows is the number of changes.
func (b ChangeBatch) Rows() int { return len(b.Changes) }

// Batcher accumulates transactions into batches. It is not safe for
// concurrent use; a connector's receive loop owns one.
type Batcher struct {
	opt     BatchOptions
	cur     ChangeBatch
	started time.Time
}

// NewBatcher builds one with the options' defaults filled in.
func NewBatcher(opt BatchOptions) *Batcher { return &Batcher{opt: opt.Defaults()} }

// Add takes one transaction and returns the batches it completes: possibly one
// cut before it, because its schema differs from the pending batch's, and
// possibly one cut after it, because the row bound is reached.
func (b *Batcher) Add(tx Tx, schema *Schema, now time.Time) []ChangeBatch {
	var out []ChangeBatch
	if b.cur.Txs > 0 && b.cur.Schema != nil && schema != nil && b.cur.Schema.Version != schema.Version {
		out = append(out, b.take())
	}
	if b.cur.Txs == 0 {
		b.started = now
		b.cur.Schema = schema
		b.cur.FirstCommit = tx.CommitTime
	}
	b.cur.Changes = append(b.cur.Changes, tx.Changes...)
	b.cur.End = tx.End
	b.cur.Txs++
	b.cur.LastCommit = tx.CommitTime
	if len(b.cur.Changes) >= b.opt.MaxRows {
		out = append(out, b.take())
	}
	return out
}

// Deadline is when the pending batch must be cut, if there is one.
func (b *Batcher) Deadline() (time.Time, bool) {
	if b.cur.Txs == 0 {
		return time.Time{}, false
	}
	return b.started.Add(b.opt.MaxWait), true
}

// Due cuts and returns the pending batch when its time is up.
func (b *Batcher) Due(now time.Time) (ChangeBatch, bool) {
	if d, ok := b.Deadline(); ok && !now.Before(d) {
		return b.take(), true
	}
	return ChangeBatch{}, false
}

// Flush cuts whatever is pending.
func (b *Batcher) Flush() (ChangeBatch, bool) {
	if b.cur.Txs == 0 {
		return ChangeBatch{}, false
	}
	return b.take(), true
}

func (b *Batcher) take() ChangeBatch {
	out := b.cur
	b.cur = ChangeBatch{}
	return out
}
