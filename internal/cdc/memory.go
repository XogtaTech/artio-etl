package cdc

import (
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

// ErrMemoryBudget is the code of a refusal to exceed --memory, the one a batch
// run gives (memory.Exceeded).
const ErrMemoryBudget = "MEMORY_BUDGET_EXCEEDED"

// Memory is one block's part of a run's memory budget. The zero value is no
// budget: nothing is measured, spilled or refused.
type Memory struct {
	// Budget is the block's share. Its Dir is where transactions are spilled.
	Budget memory.Budget
	// Batch is what one batch in flight may hold, a fraction of the share
	// because several are held at once: the one a driver is building, the ones
	// in the queue, and the one being applied. A batch is cut when it reaches
	// it, and a transaction that passes it goes to disk.
	Batch int64
}

// Share is the part of a run's budget one of blocks cdc blocks may use, when
// queue batches wait between its source and its target.
func Share(run memory.Budget, blocks, queue int) Memory {
	if run.Unbounded() {
		return Memory{Budget: run}
	}
	b := run
	b.Allocated = max(run.Allocated/int64(max(blocks, 1)), 1)
	// The batches held are the queue, one either side of it and the one being
	// built. Half of the share is for them; applying one takes the other half.
	return Memory{Budget: b, Batch: max(b.Allocated/int64(2*(queue+3)), 1)}
}

// oversizeRow refuses a row no operator could hold.
func (m Memory) oversizeRow(table string, n int64) error {
	if m.Batch == 0 || !m.Budget.Refuses(n) {
		return nil
	}
	return m.refusal(memory.ShapeOversizeRow, "one row of "+table, n,
		"Raise --memory, or leave the oversized column out of the block")
}

// Hold refuses what a driver must hold whole to read it, when it is more than
// half of the share. remedy says what would let the same stream go on.
func (m Memory) Hold(what string, n int64, remedy string) error {
	if m.Batch == 0 || !m.Budget.Refuses(2*n) {
		return nil
	}
	return m.refusal(memory.ShapeOversizeBatch, what, n, remedy)
}

func (m Memory) refusal(shape, what string, n int64, remedy string) error {
	return Errorf(ErrMemoryBudget, "%s would hold %s against a budget of %s (%s). %s",
		what, memory.FormatSize(n), memory.FormatSize(m.Budget.Allocated), shape, remedy)
}

// RowMeter sizes a snapshot's frames, so that rows of any width make frames
// that fit.
type RowMeter struct {
	mem   Memory
	table string
	held  int64
}

// NewRowMeter is the meter of one snapshot of the block's table.
func (c Config) NewRowMeter() *RowMeter { return &RowMeter{mem: c.Memory, table: c.Table} }

// Add counts a row. full says the frame it goes into should be handed over
// after it.
func (r *RowMeter) Add(row []frame.Value) (full bool, err error) {
	if r.mem.Batch == 0 {
		return false, nil
	}
	n := memory.SizeOfRow(row)
	if err := r.mem.oversizeRow(r.table, n); err != nil {
		return false, err
	}
	if r.held += n; r.held < r.mem.Batch {
		return false, nil
	}
	r.held = 0
	return true, nil
}

// ChangeBytes estimates what a change retains.
func ChangeBytes(c *Change) int64 {
	const fixed = 256 // the Change itself
	return fixed + memory.SizeOfRow(c.Before) + memory.SizeOfRow(c.After) + memory.SizeOfRow(c.Key) + memory.SizeOfRow(c.OldKey)
}

// TxBuffer gathers one transaction's changes as a driver reads them: in memory
// up to the batch size, on disk past it. The transaction is one unit either
// way (see Tx.Spool).
type TxBuffer struct {
	mem     Memory
	changes []Change
	bytes   int64
	n       int
	spool   *Spool
}

// NewTxBuffer is an empty buffer under the block's share.
func NewTxBuffer(m Memory) TxBuffer { return TxBuffer{mem: m} }

// Len is how many changes it holds.
func (b *TxBuffer) Len() int { return b.n }

// Add takes the transaction's next change.
func (b *TxBuffer) Add(c Change) error {
	b.n++
	if b.mem.Batch == 0 {
		b.changes = append(b.changes, c)
		return nil
	}
	n := ChangeBytes(&c)
	if err := b.mem.oversizeRow(c.Source.Table, n); err != nil {
		return err
	}
	b.bytes += n
	if b.spool != nil {
		return b.spool.add(&c, n)
	}
	b.changes = append(b.changes, c)
	if b.bytes <= b.mem.Batch {
		return nil
	}
	b.spool = newSpool(b.mem, 1, b.bytes/int64(b.n))
	for i := range b.changes {
		if err := b.spool.add(&b.changes[i], ChangeBytes(&b.changes[i])); err != nil {
			return err
		}
	}
	b.changes = nil
	return nil
}

// Tx is the finished transaction: every change's source is its commit. The
// buffer is empty afterwards.
func (b *TxBuffer) Tx(id uint32, commit time.Time, end Offset) (Tx, error) {
	tx := Tx{ID: id, CommitTime: commit, End: end, Changes: b.changes, Spool: b.spool, bytes: b.bytes}
	for i := range tx.Changes {
		s := &tx.Changes[i].Source
		s.TxID, s.CommitTime, s.Position = id, commit, end
	}
	*b = TxBuffer{mem: b.mem}
	if tx.Spool != nil {
		if err := tx.Spool.seal(Source{TxID: id, CommitTime: commit, Position: end}); err != nil {
			return Tx{}, err
		}
	}
	return tx, nil
}
