package cdc

import (
	"fmt"
	"math/rand/v2" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

type testOffset int64

func (testOffset) Driver() string          { return "test" }
func (o testOffset) Payload() string       { return fmt.Sprint(int64(o)) }
func (o testOffset) Compare(p Offset) int  { return int(o - p.(testOffset)) }
func (o testOffset) Covers(p Offset) bool  { return o.Compare(p) >= 0 }
func (o testOffset) Merge(p Offset) Offset { return max(o, p.(testOffset)) }

func spoolSchema(version int, extra ...frame.Field) *Schema {
	return &Schema{Table: "t", Version: version, Key: []string{"id"}, Fields: append([]frame.Field{
		{Name: "id", Kind: frame.KindInt}, {Name: "name", Kind: frame.KindString},
		frame.DecimalField("wide", 38, 4), {Name: "at", Kind: frame.KindTimestamp}}, extra...)}
}

// randomTx is a transaction of every kind of change over few keys, so that
// most rows are superseded, some keys move onto others, and the table changes
// shape half way.
func randomTx(r *rand.Rand, n int, truncate bool) []Change {
	one, two := spoolSchema(1), spoolSchema(2, frame.Field{Name: "note", Kind: frame.KindString})
	row := func(s *Schema, id int64) []frame.Value {
		out := []frame.Value{frame.Int(id), frame.Str(strings.Repeat("v", r.IntN(40))), frame.DecimalOf(decimal.I128(r.Int64()), 4, 38), frame.Time(time.UnixMicro(r.Int64N(1 << 50)).UTC())}
		if r.IntN(5) == 0 {
			out[1] = frame.NullOf(frame.KindString)
		}
		if len(s.Fields) > 4 {
			out = append(out, frame.Str("note"))
		}
		return out
	}
	var out []Change
	for i := range n {
		s := one
		if i > n/2 {
			s = two
		}
		if truncate && i == n/3 {
			out = append(out, Change{Op: Truncate, Schema: s})
			continue
		}
		id := r.Int64N(int64(n / 4))
		c := Change{Schema: s, Source: Source{Table: "t"}}
		switch r.IntN(4) {
		case 0:
			c.Op, c.After = Insert, row(s, id)
		case 1:
			c.Op, c.Before, c.After = Update, row(s, id), row(s, id)
		case 2: // the row moves to another key
			c.Op, c.Before, c.After = Update, row(s, id), row(s, id+7)
			c.OldKey = []frame.Value{frame.Int(id)}
			id += 7
		default:
			c.Op = Delete
			if r.IntN(2) == 0 {
				c.Before = row(s, id)
			}
		}
		c.Key = []frame.Value{frame.Int(id)}
		out = append(out, c)
	}
	return out
}

func small(dir string) Memory {
	return Memory{Budget: memory.Budget{Allocated: 64 << 20, Dir: dir}, Batch: 64 << 10}
}

func spilledFiles(t *testing.T, dir string) int {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*", "*"))
	if err != nil {
		t.Fatal(err)
	}
	return len(files)
}

func finals(c *Collapsed) map[string]string {
	out := map[string]string{}
	for _, f := range c.Finals {
		sig, _ := KeySig(f.Key)
		if _, dup := out[sig]; dup {
			out[sig] += " TWICE"
		}
		out[sig] += fmt.Sprint(f.Op, f.Row, f.Schema.Version, f.Source.TxID, f.Source.CommitTime, f.Source.Position)
	}
	return out
}

// A transaction collapsed from disk, a part of its keys at a time, is the
// transaction collapsed in memory.
func TestASpooledTransactionCollapsesToTheSameRows(t *testing.T) {
	for seed := range uint64(6) {
		r := rand.New(rand.NewPCG(seed, 1))
		changes := randomTx(r, 3000, seed%4 == 0)
		dir := t.TempDir()
		commit, end := time.Unix(1000, 0).UTC(), testOffset(9)
		fill := func(m Memory) Tx {
			b := NewTxBuffer(m)
			for _, c := range changes {
				if err := b.Add(c); err != nil {
					t.Fatal(err)
				}
			}
			tx, err := b.Tx(5, commit, end)
			if err != nil {
				t.Fatal(err)
			}
			if tx.Len() != len(changes) || b.Len() != 0 {
				t.Fatalf("the transaction holds %d changes of %d, the buffer %d", tx.Len(), len(changes), b.Len())
			}
			return tx
		}
		whole := fill(Memory{})
		want, err := Collapse(whole.Changes)
		if err != nil {
			t.Fatal(err)
		}
		tx := fill(small(dir))
		if tx.Spool == nil || len(tx.Changes) != 0 || spilledFiles(t, dir) == 0 {
			t.Fatal("a transaction over the batch size stayed in memory")
		}
		// Read twice: a commit lost to another writer is built again.
		parts, truncated, err := tx.Spool.Split()
		if err != nil {
			t.Fatal(err)
		}
		if parts.Parts() < 2 {
			t.Fatalf("%d parts", parts.Parts())
		}
		for range 2 {
			got := &Collapsed{Truncated: truncated}
			for p := range parts.Parts() {
				c, err := parts.Collapse(p)
				if err != nil {
					t.Fatal(err)
				}
				got.Finals = append(got.Finals, c.Finals...)
			}
			if got.Truncated != want.Truncated || len(got.Finals) != len(want.Finals) || !reflect.DeepEqual(finals(got), finals(want)) {
				t.Fatalf("seed %d: %d final rows from disk and %d from memory, or they differ", seed, len(got.Finals), len(want.Finals))
			}
		}
		if err := tx.Spool.Close(); err != nil {
			t.Fatal(err)
		}
		if err := parts.Close(); err != nil {
			t.Fatal(err)
		}
		if left, _ := os.ReadDir(dir); len(left) != 0 {
			t.Fatalf("%d spill directories are left", len(left))
		}
	}
}

func TestASpooledTransactionIsABatchOfItsOwn(t *testing.T) {
	m := small(t.TempDir())
	b := NewBatcher(BatchOptions{MaxRows: 1 << 30, MaxBytes: m.Batch})
	tx := func(n int, end testOffset) Tx {
		buf := NewTxBuffer(m)
		for _, c := range randomTx(rand.New(rand.NewPCG(1, 1)), n, false) {
			if err := buf.Add(c); err != nil {
				t.Fatal(err)
			}
		}
		out, err := buf.Tx(1, time.Unix(1, 0), end)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	s := spoolSchema(1)
	if got := b.Add(tx(8, 1), s, time.Now()); len(got) != 0 {
		t.Fatalf("a small transaction was cut into %d batches", len(got))
	}
	got := b.Add(tx(2000, 2), s, time.Now())
	if len(got) != 2 || got[0].End != testOffset(1) || got[0].Spool != nil || got[1].End != testOffset(2) || got[1].Spool == nil || got[1].Rows() != 2000 || got[1].Txs != 1 {
		t.Fatalf("want the pending batch and then the spooled one, got %+v", got)
	}
	defer got[1].Spool.Close()
	// And small ones are cut by what they hold.
	n := 0
	for len(b.Add(tx(8, 3), s, time.Now())) == 0 {
		if n++; n > 1000 {
			t.Fatal("a batch is never cut by its size")
		}
	}
}

func TestTheBudgetIsSharedAndRefusals(t *testing.T) {
	m := Share(memory.Budget{Allocated: 1 << 30}, 2, 4)
	if m.Budget.Allocated != 1<<29 || m.Batch != (1<<29)/14 {
		t.Errorf("%+v", m)
	}
	if m := Share(memory.Budget{}, 1, 4); m.Batch != 0 || m.Hold("x", 1<<60, "") != nil {
		t.Error("no budget refuses nothing")
	}
	wide := Change{Op: Insert, Schema: spoolSchema(1), Source: Source{Table: "t"}, After: []frame.Value{frame.Str(strings.Repeat("x", 1<<20))}}
	tight := Share(memory.Budget{Allocated: 1 << 19}, 1, 4)
	b := NewTxBuffer(tight)
	if err := b.Add(wide); CodeOf(err) != ErrMemoryBudget || !IsFatal(err) {
		t.Errorf("a row larger than the budget: %v", err)
	}
	if _, err := (Config{Table: "t", Memory: tight}).NewRowMeter().Add(wide.After); CodeOf(err) != ErrMemoryBudget {
		t.Errorf("a snapshot row larger than the budget: %v", err)
	}
	tight.Budget.Policy = memory.Permit
	b = NewTxBuffer(tight)
	if err := b.Add(wide); err != nil {
		t.Errorf("--permit-over-budget: %v", err)
	}
}
