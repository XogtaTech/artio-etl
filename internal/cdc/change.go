// Package cdc is the shared core of change-data-capture: the change model, the
// positions a stream is resumed from, the connector interface a database driver
// implements, and the two operations every driver needs and none should get
// subtly different — cutting a stream into batches at transaction boundaries,
// and collapsing a batch to the final state of each key.
//
// The package knows nothing about Iceberg, projections or the runner. A driver
// turns its database's log into Changes; the engine turns Changes into frames,
// runs the block's projection over them and commits them with the offset they
// reach, in one commit (internal/cdcserve/cdc.go, internal/targets/cdcsink.go).
//
// # Ordering guarantee
//
// Within one connector (one table of one slot) changes are delivered in commit
// order of their transactions, and in statement order inside a transaction.
// Batches are cut only between transactions, so a batch never holds part of a
// transaction, and the offset a batch ends at is the end position of its last
// transaction. A batch's changes are applied as the final state of each key in
// it (see Collapse), so what a reader of the target can observe is the source's
// state as of a transaction boundary — never a state in the middle of one.
package cdc

import (
	"fmt"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// Op is what a change did to a row.
type Op uint8

const (
	Insert Op = iota + 1
	Update
	Delete
	Truncate
)

func (o Op) String() string {
	switch o {
	case Insert:
		return "insert"
	case Update:
		return "update"
	case Delete:
		return "delete"
	case Truncate:
		return "truncate"
	}
	return fmt.Sprintf("op(%d)", uint8(o))
}

// Schema is one table as a connector sees it at one moment.
type Schema struct {
	Table string
	// Version increases every time the table's shape changes mid-stream, so a
	// consumer can tell two schemas of one table apart by a number rather than
	// by comparing them.
	Version int
	Fields  []frame.Field
	// Types are the source's own type of each column, opaque to the engine.
	// The declared type of a block wins over the database's when reading a
	// value, so a column that changes type under a declaration that hides it
	// is seen here: a different Types entry is a type change.
	Types map[string]string
	// Key names the columns that identify a row: the primary key when the
	// table has one, otherwise the replica identity's columns.
	Key []string
	// Identity says what an update or delete carries of the old row: "default"
	// (the primary key), "index", "full" (every column) or "nothing".
	Identity string
	// IdentityColumns are the columns an old row is guaranteed to carry.
	IdentityColumns []string
}

// FieldIndex is a column's position, or -1.
func (s *Schema) FieldIndex(name string) int {
	for i, f := range s.Fields {
		if f.Name == name {
			return i
		}
	}
	return -1
}

// Source says where a change came from.
type Source struct {
	Table      string
	TxID       uint32
	CommitTime time.Time
	// Position is the end of the transaction the change belongs to: the offset
	// a consumer that has applied this change and everything before it holds.
	Position Offset
}

// Change is one row event.
type Change struct {
	Op Op
	// Schema is the table's shape when the change happened; Before and After
	// are aligned to its Fields.
	Schema *Schema
	// Before is the old row, for an update or delete. Under a replica identity
	// narrower than FULL only the identity columns are set; the rest are null.
	Before []frame.Value
	// After is the new row, for an insert or update.
	After []frame.Value
	// Key is the row's key values, in Schema.Key order. For an update that
	// changed the key it is the new key; OldKey then holds the previous one.
	Key    []frame.Value
	OldKey []frame.Value
	Source Source
}

// Rows is how many rows the change counts as when batches are sized.
func (c Change) Rows() int { return 1 }

// KeySig renders key values as one comparable string. A null part makes the
// key unusable: the caller decides what that means.
func KeySig(key []frame.Value) (string, bool) {
	sig := ""
	for _, v := range key {
		k, ok := v.Key()
		if !ok {
			return "", false
		}
		sig += fmt.Sprintf("%d:", len(k)) + k + "|"
	}
	return sig, true
}
