package databricks

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
)

func testSchema() *cdc.Schema {
	return &cdc.Schema{
		Table: "main.sales.orders", Version: 1, Key: []string{"id"},
		Fields: []frame.Field{{Name: "id", Kind: frame.KindInt}, {Name: "customer", Kind: frame.KindString}},
	}
}

func row(typ string, version int64, id int64, cust string) changeRow {
	var idv frame.Value = frame.Int(id)
	if id < 0 {
		idv = frame.NullOf(frame.KindInt)
	}
	return changeRow{Type: typ, Version: version, Commit: time.Unix(1700000000+version, 0).UTC(), Values: []frame.Value{idv, frame.Str(cust)}}
}

// run feeds rows to an assembler and returns every transaction.
func run(t *testing.T, rows ...changeRow) ([]*cdc.Tx, error) {
	t.Helper()
	a := newAssembler("main.sales.orders", testSchema())
	var txs []*cdc.Tx
	for _, r := range rows {
		tx, err := a.add(r)
		if err != nil {
			return txs, err
		}
		if tx != nil {
			txs = append(txs, tx)
		}
	}
	tx, err := a.flush()
	if err != nil {
		return txs, err
	}
	if tx != nil {
		txs = append(txs, tx)
	}
	return txs, nil
}

func describeTx(tx *cdc.Tx) string {
	s := fmt.Sprintf("v%d:", tx.End.(Version))
	for _, c := range tx.Changes {
		s += fmt.Sprintf(" %s", c.Op)
		if c.Before != nil {
			s += fmt.Sprintf("(before %d/%s)", c.Before[0].I, c.Before[1].S)
		}
		if c.After != nil {
			s += fmt.Sprintf("(after %d/%s)", c.After[0].I, c.After[1].S)
		}
		s += fmt.Sprintf("[key %d]", c.Key[0].I)
		if c.OldKey != nil {
			s += fmt.Sprintf("[old %d]", c.OldKey[0].I)
		}
	}
	return s
}

func TestPreAndPostImagesPairIntoOneUpdate(t *testing.T) {
	// The warehouse gives the images in either order.
	for name, rows := range map[string][]changeRow{
		"pre first":  {row(typePreimage, 4, 1, "a"), row(typePostimg, 4, 1, "b")},
		"post first": {row(typePostimg, 4, 1, "b"), row(typePreimage, 4, 1, "a")},
	} {
		txs, err := run(t, rows...)
		if err != nil || len(txs) != 1 {
			t.Fatalf("%s: %v %d", name, err, len(txs))
		}
		if got, want := describeTx(txs[0]), "v4: update(before 1/a)(after 1/b)[key 1]"; got != want {
			t.Errorf("%s: %s want %s", name, got, want)
		}
	}
}

func TestKeyChangingUpdateIsOneUpdateWithItsOldKey(t *testing.T) {
	txs, err := run(t, row(typePreimage, 4, 1, "a"), row(typePostimg, 4, 9, "a"))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := describeTx(txs[0]), "v4: update(before 1/a)(after 9/a)[key 9][old 1]"; got != want {
		t.Errorf("%s want %s", got, want)
	}
	// Collapse reads that as the old key's delete and the new key's insert.
	col, err := cdc.Collapse(txs[0].Changes)
	if err != nil || len(col.Finals) != 2 || col.Finals[0].Op != cdc.Delete || col.Finals[1].Op != cdc.Update {
		t.Fatalf("%+v %v", col, err)
	}
}

func TestSeveralKeysMovedInOneCommitAreDeletesAndWrites(t *testing.T) {
	// 1 -> 11 and 2 -> 12 in one commit: the images cannot be told apart, so the
	// old keys are deleted and the new rows written; the final state is the same.
	txs, err := run(t,
		row(typePreimage, 4, 1, "a"), row(typePreimage, 4, 2, "b"),
		row(typePostimg, 4, 11, "a"), row(typePostimg, 4, 12, "b"))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := describeTx(txs[0]), "v4: delete(before 1/a)[key 1] delete(before 2/b)[key 2] update(after 11/a)[key 11] update(after 12/b)[key 12]"; got != want {
		t.Errorf("%s\nwant %s", got, want)
	}
}

func TestSeveralRowsPerKeyInOneCommitPairInOrder(t *testing.T) {
	// A table with no enforced key can hold key 1 twice; one UPDATE changes both.
	txs, err := run(t,
		row(typePreimage, 4, 1, "a1"), row(typePreimage, 4, 1, "a2"),
		row(typePostimg, 4, 1, "b1"), row(typePostimg, 4, 1, "b2"))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := describeTx(txs[0]), "v4: update(before 1/a1)(after 1/b1)[key 1] update(before 1/a2)(after 1/b2)[key 1]"; got != want {
		t.Errorf("%s\nwant %s", got, want)
	}
}

func TestSwappedKeysPairByKey(t *testing.T) {
	txs, err := run(t,
		row(typePreimage, 4, 1, "a"), row(typePreimage, 4, 2, "b"),
		row(typePostimg, 4, 2, "a"), row(typePostimg, 4, 1, "b"))
	if err != nil {
		t.Fatal(err)
	}
	if len(txs[0].Changes) != 2 || txs[0].Changes[0].OldKey != nil || txs[0].Changes[1].OldKey != nil {
		t.Errorf("%s", describeTx(txs[0]))
	}
}

func TestACommitIsOneTransactionAndVersionsAreSeparate(t *testing.T) {
	txs, err := run(t,
		row(typeInsert, 3, 1, "a"), row(typeInsert, 3, 2, "b"), row(typeDelete, 3, 7, "g"),
		row(typePreimage, 5, 1, "a"), row(typePostimg, 5, 1, "c"),
		row(typeInsert, 6, 3, "d"))
	if err != nil {
		t.Fatal(err)
	}
	if len(txs) != 3 {
		t.Fatalf("%d transactions", len(txs))
	}
	for i, want := range []struct {
		v int64
		n int
	}{{3, 3}, {5, 1}, {6, 1}} {
		if int64(txs[i].End.(Version)) != want.v || len(txs[i].Changes) != want.n || txs[i].ID != uint32(want.v) {
			t.Errorf("tx %d: %s", i, describeTx(txs[i]))
		}
		if !txs[i].CommitTime.Equal(time.Unix(1700000000+want.v, 0)) {
			t.Errorf("tx %d commit time %v", i, txs[i].CommitTime)
		}
		for _, c := range txs[i].Changes {
			if c.Source.CommitTime != txs[i].CommitTime || c.Source.Position != txs[i].End || c.Source.Table != "main.sales.orders" {
				t.Errorf("source %+v", c.Source)
			}
		}
	}
}

func TestCommitOrderIsDeletesUpdatesInserts(t *testing.T) {
	// One commit removes key 5 and writes it again (a replaced row), and moves 1
	// to 9 while inserting a new 1: whatever order the files came in, the
	// result must leave 5, 9 and 1.
	txs, err := run(t,
		row(typeInsert, 4, 5, "new5"), row(typeInsert, 4, 1, "new1"),
		row(typePostimg, 4, 9, "a"), row(typeDelete, 4, 5, "old5"), row(typePreimage, 4, 1, "a"))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := describeTx(txs[0]), "v4: delete(before 5/old5)[key 5] update(before 1/a)(after 9/a)[key 9][old 1] insert(after 5/new5)[key 5] insert(after 1/new1)[key 1]"; got != want {
		t.Errorf("%s\nwant %s", got, want)
	}
	col, err := cdc.Collapse(txs[0].Changes)
	if err != nil {
		t.Fatal(err)
	}
	live := map[int64]string{}
	for _, f := range col.Finals {
		if f.Op != cdc.Delete {
			live[f.Key[0].I] = f.Row[1].S
		}
	}
	if len(live) != 3 || live[5] != "new5" || live[9] != "a" || live[1] != "new1" {
		t.Errorf("final state %v", live)
	}
}

func TestNullKeyAndUnknownTypeAreRefused(t *testing.T) {
	if _, err := run(t, row(typeInsert, 4, -1, "a")); cdc.CodeOf(err) != cdc.ErrNullKey {
		t.Errorf("null key on an insert: %v", err)
	}
	if _, err := run(t, row(typePreimage, 4, -1, "a"), row(typePostimg, 4, 1, "a")); cdc.CodeOf(err) != cdc.ErrNullKey {
		t.Errorf("null key on an image: %v", err)
	}
	if _, err := run(t, row("truncate", 4, 1, "a")); cdc.CodeOf(err) != cdc.ErrProtocol {
		t.Errorf("unknown change type: %v", err)
	}
}

// A commit is held whole to pair its images, so one that does not fit the
// budget is refused by name rather than held.
func TestACommitLargerThanTheBudgetIsRefused(t *testing.T) {
	a := newAssembler("main.sales.orders", testSchema())
	a.mem = cdc.Share(memory.Budget{Allocated: 64 << 10}, 1, 4)
	var err error
	n := 0
	for ; err == nil && n < 10_000; n++ {
		_, err = a.add(row(typeInsert, 4, int64(n), "ann"))
	}
	if cdc.CodeOf(err) != cdc.ErrMemoryBudget || !strings.Contains(err.Error(), "version 4 of main.sales.orders") {
		t.Fatalf("after %d rows: %v", n, err)
	}
}
