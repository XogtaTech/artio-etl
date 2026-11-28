package cdc

import (
	"fmt"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/frame"
)

type pos int64

func (pos) Driver() string          { return "test" }
func (p pos) Payload() string       { return fmt.Sprint(int64(p)) }
func (p pos) Compare(o Offset) int  { return int(p - o.(pos)) }
func (p pos) Covers(o Offset) bool  { return p >= o.(pos) }
func (p pos) Merge(o Offset) Offset { return max(p, o.(pos)) }

var schemaV1 = &Schema{Table: "t", Version: 1, Key: []string{"id"}, Fields: []frame.Field{{Name: "id", Kind: frame.KindInt}, {Name: "v", Kind: frame.KindString}}}

func ch(op Op, id int64, v string) Change {
	row := []frame.Value{frame.Int(id), frame.Str(v)}
	c := Change{Op: op, Schema: schemaV1, Key: []frame.Value{frame.Int(id)}, Source: Source{Table: "t"}}
	if op == Delete {
		c.Before = row
	} else {
		c.After = row
	}
	return c
}

func tx(end int64, changes ...Change) Tx {
	return Tx{ID: uint32(end), End: pos(end), CommitTime: time.Unix(end, 0), Changes: changes}
}

// A batch is cut on a row bound only between transactions: a transaction
// bigger than the bound is one batch, never two.
func TestBatchesAreCutAtTransactionBoundaries(t *testing.T) {
	b := NewBatcher(BatchOptions{MaxRows: 5, MaxWait: time.Hour})
	now := time.Now()
	var got []ChangeBatch
	add := func(x Tx) { got = append(got, b.Add(x, schemaV1, now)...) }
	add(tx(1, ch(Insert, 1, "a"), ch(Insert, 2, "a")))
	add(tx(2, ch(Insert, 3, "a"), ch(Insert, 4, "a")))
	if len(got) != 0 {
		t.Fatalf("cut early: %d batches", len(got))
	}
	add(tx(3, ch(Insert, 5, "a"), ch(Insert, 6, "a"))) // 6 rows >= 5: cut after this whole tx
	if len(got) != 1 || got[0].Rows() != 6 || got[0].Txs != 3 || got[0].End.(pos) != 3 {
		t.Fatalf("batch = %+v", got)
	}
	big := make([]Change, 12)
	for i := range big {
		big[i] = ch(Insert, int64(100+i), "x")
	}
	add(tx(4, big...))
	if len(got) != 2 || got[1].Rows() != 12 || got[1].Txs != 1 {
		t.Fatalf("an oversized transaction was split: %+v", got[1:])
	}
	if _, ok := b.Flush(); ok {
		t.Error("something left pending")
	}
}

func TestBatchesAreCutByTime(t *testing.T) {
	b := NewBatcher(BatchOptions{MaxRows: 1000, MaxWait: time.Second})
	t0 := time.Now()
	b.Add(tx(1, ch(Insert, 1, "a")), schemaV1, t0)
	if _, due := b.Due(t0.Add(500 * time.Millisecond)); due {
		t.Error("cut before the wait")
	}
	got, due := b.Due(t0.Add(time.Second))
	if !due || got.Rows() != 1 || got.End.(pos) != 1 {
		t.Errorf("due=%v batch=%+v", due, got)
	}
	if _, ok := b.Deadline(); ok {
		t.Error("deadline with nothing pending")
	}
}

func TestABatchNeverSpansASchemaChange(t *testing.T) {
	b := NewBatcher(BatchOptions{MaxRows: 100, MaxWait: time.Hour})
	v2 := *schemaV1
	v2.Version = 2
	now := time.Now()
	b.Add(tx(1, ch(Insert, 1, "a")), schemaV1, now)
	out := b.Add(tx(2, ch(Insert, 2, "a")), &v2, now)
	if len(out) != 1 || out[0].Schema.Version != 1 || out[0].End.(pos) != 1 {
		t.Fatalf("got %+v", out)
	}
	last, _ := b.Flush()
	if last.Schema.Version != 2 {
		t.Errorf("pending batch has schema %d", last.Schema.Version)
	}
}

func finalsOf(t *testing.T, c *Collapsed) map[int64]string {
	t.Helper()
	out := map[int64]string{}
	for _, f := range c.Finals {
		out[f.Key[0].I] = f.Op.String() + ":" + func() string {
			if f.Row == nil {
				return ""
			}
			return f.Row[1].S
		}()
	}
	return out
}

func TestCollapseKeepsTheFinalStateOfEachKey(t *testing.T) {
	changes := []Change{
		ch(Insert, 1, "a"), ch(Update, 1, "b"), ch(Update, 1, "c"), // created and changed: one insert
		ch(Insert, 2, "x"), ch(Delete, 2, ""), // created and removed: a delete (harmless to apply)
		ch(Delete, 3, ""), ch(Insert, 3, "again"), // removed and recreated: an update
		ch(Update, 4, "u"), // changed
		ch(Delete, 5, ""),  // removed
	}
	c, err := Collapse(changes)
	if err != nil {
		t.Fatal(err)
	}
	want := map[int64]string{1: "insert:c", 2: "delete:", 3: "update:again", 4: "update:u", 5: "delete:"}
	got := finalsOf(t, c)
	for k, w := range want {
		if got[k] != w {
			t.Errorf("key %d = %q, want %q", k, got[k], w)
		}
	}
	if len(c.Finals) != 5 || c.In != 9 {
		t.Errorf("%d finals from %d changes", len(c.Finals), c.In)
	}
}

func TestCollapseKeepsADeleteThatIsLast(t *testing.T) {
	c, _ := Collapse([]Change{ch(Update, 7, "a"), ch(Delete, 7, "")})
	if len(c.Finals) != 1 || c.Finals[0].Op != Delete {
		t.Fatalf("%+v", c.Finals)
	}
}

func TestCollapseOrdersByTheLastChangeOfEachKey(t *testing.T) {
	c, _ := Collapse([]Change{ch(Insert, 1, "a"), ch(Insert, 2, "b"), ch(Update, 1, "c")})
	if c.Finals[0].Key[0].I != 2 || c.Finals[1].Key[0].I != 1 {
		t.Errorf("order %v %v", c.Finals[0].Key[0].I, c.Finals[1].Key[0].I)
	}
}

func TestACollapsedKeyChangeIsADeleteAndAnInsert(t *testing.T) {
	mv := ch(Update, 9, "m")
	mv.OldKey = []frame.Value{frame.Int(8)}
	mv.Before = []frame.Value{frame.Int(8), frame.Str("old")}
	c, err := Collapse([]Change{ch(Insert, 8, "o"), mv})
	if err != nil {
		t.Fatal(err)
	}
	got := finalsOf(t, c)
	if got[8] != "delete:old" || got[9] != "update:m" {
		t.Errorf("%v", got)
	}
}

func TestCollapseTruncateDropsEverythingBeforeIt(t *testing.T) {
	c, _ := Collapse([]Change{ch(Insert, 1, "a"), {Op: Truncate, Schema: schemaV1}, ch(Insert, 2, "b")})
	if !c.Truncated || len(c.Finals) != 1 || c.Finals[0].Key[0].I != 2 {
		t.Fatalf("%+v", c)
	}
}

func TestCollapseRefusesANullKey(t *testing.T) {
	bad := ch(Insert, 1, "a")
	bad.Key = []frame.Value{frame.NullOf(frame.KindInt)}
	if _, err := Collapse([]Change{bad}); CodeOf(err) != ErrNullKey {
		t.Fatalf("%v", err)
	}
}
