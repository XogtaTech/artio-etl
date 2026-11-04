package sqlserver

import (
	"testing"
	"time"

	"github.com/xogtatech/snook-etl/internal/cdc"
	"github.com/xogtatech/snook-etl/internal/frame"
)

func testSchema() *cdc.Schema {
	return &cdc.Schema{Table: "dbo.orders", Version: 1, Key: []string{"id"}, Identity: "full",
		Fields: []frame.Field{{Name: "id", Kind: frame.KindInt}, {Name: "customer", Kind: frame.KindString}}}
}

func row(lsn string, seq byte, op int, id int64, cust string) changeRow {
	r := changeRow{Op: op, Commit: time.Date(2026, 11, 3, 12, 0, 0, 0, time.UTC),
		Values: []frame.Value{frame.Int(id), frame.Str(cust)}}
	l, _ := ParseLSN(lsn)
	r.LSN = l
	r.SeqVal[9] = seq
	return r
}

const (
	t1 = "0x00000025000001380003"
	t2 = "0x00000025000001480001"
)

func feedAll(t *testing.T, rows []changeRow) []*cdc.Tx {
	t.Helper()
	a := newAssembler("dbo.orders", testSchema())
	var out []*cdc.Tx
	for _, r := range rows {
		tx, err := a.add(r)
		if err != nil {
			t.Fatal(err)
		}
		if tx != nil {
			out = append(out, tx)
		}
	}
	tx, err := a.flush()
	if err != nil {
		t.Fatal(err)
	}
	if tx != nil {
		out = append(out, tx)
	}
	return out
}

func TestRowsGroupByStartLSNIntoTransactions(t *testing.T) {
	txs := feedAll(t, []changeRow{
		row(t1, 1, opInsert, 1, "a"), row(t1, 2, opInsert, 2, "b"), row(t1, 3, opDelete, 9, "z"),
		row(t2, 1, opInsert, 3, "c"),
	})
	if len(txs) != 2 || len(txs[0].Changes) != 3 || len(txs[1].Changes) != 1 {
		t.Fatalf("%d transactions", len(txs))
	}
	if txs[0].End.(LSN).Payload() != t1 || txs[1].End.(LSN).Payload() != t2 {
		t.Errorf("ends %v %v", txs[0].End, txs[1].End)
	}
	for _, c := range txs[0].Changes {
		if c.Source.Position != txs[0].End || c.Source.Table != "dbo.orders" || c.Schema == nil {
			t.Errorf("change source %+v", c.Source)
		}
	}
	got := []cdc.Op{txs[0].Changes[0].Op, txs[0].Changes[1].Op, txs[0].Changes[2].Op}
	if got[0] != cdc.Insert || got[1] != cdc.Insert || got[2] != cdc.Delete {
		t.Errorf("ops %v", got)
	}
	if txs[0].Changes[2].Before[0].I != 9 || txs[0].Changes[2].Key[0].I != 9 {
		t.Error("a delete carries its old row and key")
	}
}

func TestUpdatePairIsOneChangeWithBeforeAndAfter(t *testing.T) {
	txs := feedAll(t, []changeRow{
		row(t1, 1, opUpdateBefore, 5, "old"), row(t1, 1, opUpdateAfter, 5, "new"),
	})
	c := txs[0].Changes
	if len(c) != 1 || c[0].Op != cdc.Update {
		t.Fatalf("%+v", c)
	}
	if c[0].Before[1].S != "old" || c[0].After[1].S != "new" || len(c[0].OldKey) != 0 || c[0].Key[0].I != 5 {
		t.Errorf("%+v", c[0])
	}
}

func TestAnUpdateThatChangesTheKeyCarriesTheOldKey(t *testing.T) {
	txs := feedAll(t, []changeRow{
		row(t1, 1, opUpdateBefore, 5, "x"), row(t1, 1, opUpdateAfter, 6, "x"),
	})
	c := txs[0].Changes[0]
	if len(c.OldKey) != 1 || c.OldKey[0].I != 5 || c.Key[0].I != 6 {
		t.Errorf("%+v", c)
	}
}

func TestSeqvalOrderIsStatementOrderWithinATransaction(t *testing.T) {
	rows := []changeRow{
		row(t1, 3, opUpdateAfter, 1, "c"), row(t1, 3, opUpdateBefore, 1, "b"),
		row(t1, 1, opInsert, 1, "a"), row(t2, 1, opDelete, 1, "c"),
		row(t1, 2, opDelete, 7, "q"),
	}
	// The query orders by (__$start_lsn, __$seqval, __$operation); so does this.
	for i := range rows {
		for j := i + 1; j < len(rows); j++ {
			if lessRow(rows[j], rows[i]) {
				rows[i], rows[j] = rows[j], rows[i]
			}
		}
	}
	txs := feedAll(t, rows)
	var ops []cdc.Op
	for _, c := range txs[0].Changes {
		ops = append(ops, c.Op)
	}
	if len(txs) != 2 || len(ops) != 3 || ops[0] != cdc.Insert || ops[1] != cdc.Delete || ops[2] != cdc.Update {
		t.Fatalf("ops %v in %d transactions", ops, len(txs))
	}
	if txs[0].Changes[2].Before[1].S != "b" || txs[0].Changes[2].After[1].S != "c" {
		t.Error("the update's images were paired the wrong way round")
	}
}

func TestAnOrphanedBeforeImageIsAProtocolError(t *testing.T) {
	a := newAssembler("dbo.orders", testSchema())
	if _, err := a.add(row(t1, 1, opUpdateBefore, 1, "x")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.add(row(t2, 1, opInsert, 2, "y")); cdc.CodeOf(err) != cdc.ErrProtocol {
		t.Fatalf("%v", err)
	}
	if _, err := newAssembler("t", testSchema()).add(row(t1, 1, 9, 1, "x")); cdc.CodeOf(err) != cdc.ErrProtocol {
		t.Fatalf("bad op: %v", err)
	}
}

func TestBatchNeverSplitsATransaction(t *testing.T) {
	txs := feedAll(t, []changeRow{
		row(t1, 1, opInsert, 1, "a"), row(t1, 2, opInsert, 2, "b"), row(t1, 3, opInsert, 3, "c"),
		row(t2, 1, opInsert, 4, "d"),
	})
	b := cdc.NewBatcher(cdc.BatchOptions{MaxRows: 2})
	var batches []cdc.ChangeBatch
	for _, tx := range txs {
		batches = append(batches, b.Add(*tx, testSchema(), time.Now())...)
	}
	if last, ok := b.Flush(); ok {
		batches = append(batches, last)
	}
	if len(batches) != 2 || batches[0].Rows() != 3 || batches[0].Txs != 1 || batches[1].Rows() != 1 {
		t.Fatalf("%d batches, first has %d rows", len(batches), batches[0].Rows())
	}
}
