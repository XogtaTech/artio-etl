package databricks

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// A changes row: id, customer, amount, _change_type, _commit_version, _commit_timestamp.
func crow(typ string, version int64, id int64, cust, amount string) []driver.Value {
	return []driver.Value{id, cust, amount, typ, version, time.Unix(1700000000+version, 0).UTC()}
}

func changeCols() []string {
	return []string{"id", "customer", "CAST(amount AS STRING)", "_change_type", "_commit_version", "_commit_timestamp"}
}

func collect(t *testing.T, c *conn, from cdc.Offset, batches int, timeout time.Duration) []cdc.ChangeBatch {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var out []cdc.ChangeBatch
	for b, err := range c.Stream(ctx, from) {
		if err != nil {
			t.Fatalf("stream: %v", err)
		}
		out = append(out, b)
		if len(out) >= batches {
			break
		}
	}
	return out
}

func streamErr(t *testing.T, c *conn, from cdc.Offset, timeout time.Duration) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	for _, err := range c.Stream(ctx, from) {
		if err != nil {
			return err
		}
	}
	return fmt.Errorf("the stream ended without an error")
}

func TestSchemaReadsTheDeclaredShape(t *testing.T) {
	w := newWH()
	c := newTestConn(t, w, nil)
	s, err := c.Schema(context.Background(), "main.sales.orders")
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Fields) != 3 || s.Fields[2].Kind != frame.KindDecimal || s.Fields[2].Scale() != 2 || s.Version != 1 {
		t.Fatalf("%+v", s)
	}
	if s.Types["amount"] != "decimal(10,2)" || len(s.Key) != 1 || s.Key[0] != "id" || s.Identity != "full" {
		t.Fatalf("%+v", s)
	}
	// the partition section after the blank row is not a column
	if s.FieldIndex("# Partition Information") >= 0 {
		t.Fatal("read the partition section as columns")
	}
	if _, err := c.Schema(context.Background(), "main.sales.other"); cdc.CodeOf(err) != cdc.ErrTableNotFound {
		t.Errorf("another table: %v", err)
	}
}

func TestDeclaredTypesWinAndUnsupportedUnprojectedColumnsAreLeftOut(t *testing.T) {
	w := newWH()
	w.setDesc(append([][3]string{{"payload", "array<int>", ""}, {"raw", "binary", ""}}, ordersDesc()...))
	c := newTestConn(t, w, func(cfg *cdc.Config) {
		cfg.Declared = map[string]string{"id": "bigint", "customer": "string", "raw": "string"}
	})
	s, err := c.Schema(context.Background(), "main.sales.orders")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, f := range s.Fields {
		names = append(names, f.Name)
	}
	if got := strings.Join(names, ","); got != "raw,id,customer,amount" {
		t.Errorf("fields %s (payload is an undeclared array: left out; raw is declared a string: base64)", got)
	}
	// declared binary is read as base64 in SQL
	if !strings.Contains(c.st.cols, "base64(`raw`)") {
		t.Errorf("select list %s", c.st.cols)
	}
	// the same array, declared as a bigint, is refused
	c2 := newTestConn(t, w, func(cfg *cdc.Config) { cfg.Declared = map[string]string{"id": "bigint", "payload": "bigint"} })
	if _, err := c2.Schema(context.Background(), "main.sales.orders"); cdc.CodeOf(err) != cdc.ErrUnsupportedType {
		t.Errorf("%v", err)
	}
}

func TestCDFDisabledIsRefusedWithTheAlterTable(t *testing.T) {
	for _, val := range []string{"", "false"} {
		w := newWH()
		w.cdf = val
		c := newTestConn(t, w, nil)
		_, err := c.Schema(context.Background(), "main.sales.orders")
		if cdc.CodeOf(err) != cdc.ErrCDFDisabled {
			t.Fatalf("%q: %v", val, err)
		}
		if !strings.Contains(err.Error(), "ALTER TABLE `main`.`sales`.`orders` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)") {
			t.Errorf("the message lacks the statement: %s", err)
		}
		if _, _, err := c.Snapshot(context.Background(), "main.sales.orders"); cdc.CodeOf(err) != cdc.ErrCDFDisabled {
			t.Errorf("snapshot: %v", err)
		}
		if err := c.Resumable(context.Background(), Version(1)); cdc.CodeOf(err) != cdc.ErrCDFDisabled {
			t.Errorf("resumable: %v", err)
		}
	}
}

func TestMissingKeysAndColumnsAreRefused(t *testing.T) {
	w := newWH()
	c := newTestConn(t, w, func(cfg *cdc.Config) { cfg.Keys = nil })
	if _, err := c.Schema(context.Background(), "main.sales.orders"); cdc.CodeOf(err) != cdc.ErrNoKey {
		t.Errorf("no keys: %v", err)
	}
	c = newTestConn(t, w, func(cfg *cdc.Config) { cfg.Keys = []string{"nope"} })
	if _, err := c.Schema(context.Background(), "main.sales.orders"); cdc.CodeOf(err) != cdc.ErrColumnNotFound {
		t.Errorf("key not a column: %v", err)
	}
	c = newTestConn(t, w, func(cfg *cdc.Config) { cfg.Declared = map[string]string{"ghost": "string"} })
	if _, err := c.Schema(context.Background(), "main.sales.orders"); cdc.CodeOf(err) != cdc.ErrColumnNotFound {
		t.Errorf("declared column not in the table: %v", err)
	}
}

func TestTableAndPrivilegeErrorsAreTyped(t *testing.T) {
	w := newWH()
	w.fail = func(q string) error {
		return errors.New("[TABLE_OR_VIEW_NOT_FOUND] The table or view `main`.`sales`.`orders` cannot be found")
	}
	c := newTestConn(t, w, nil)
	if _, err := c.Schema(context.Background(), "main.sales.orders"); cdc.CodeOf(err) != cdc.ErrTableNotFound {
		t.Errorf("not found: %v", err)
	}
	w.fail = func(q string) error {
		return errors.New("[INSUFFICIENT_PERMISSIONS] Insufficient privileges: User does not have SELECT on Table 'main.sales.orders'")
	}
	err := func() error { _, e := c.Schema(context.Background(), "main.sales.orders"); return e }()
	if cdc.CodeOf(err) != cdc.ErrPrivilege || !strings.Contains(err.Error(), "GRANT SELECT ON TABLE `main`.`sales`.`orders`") {
		t.Errorf("privilege: %v", err)
	}
}

func TestSnapshotReadsTheVersionThenStreamStartsAfterIt(t *testing.T) {
	w := newWH()
	w.head = 9
	w.snapshot = func(v int64) (*result, error) {
		return &result{cols: []string{"id", "customer", "amount"}, rows: [][]driver.Value{
			{int64(1), "ann", "10.50"}, {int64(2), nil, "0.05"},
		}}, nil
	}
	c := newTestConn(t, w, nil)
	stream, off, err := c.Snapshot(context.Background(), "main.sales.orders")
	if err != nil {
		t.Fatal(err)
	}
	if off != Version(9) {
		t.Fatalf("snapshot offset %v, want the version it read", off)
	}
	rows := 0
	for f, err := range stream {
		if err != nil {
			t.Fatal(err)
		}
		rows += f.NumRows()
		if f.At(0, 2).I != 1050 || f.At(1, 1).Null != true || f.At(1, 2).I != 5 {
			t.Errorf("values %+v %+v %+v", f.At(0, 2), f.At(1, 1), f.At(1, 2))
		}
	}
	if rows != 2 {
		t.Errorf("%d rows", rows)
	}
	// Order matters for no gap and no overlap: describe, then the version, then
	// the read at exactly that version.
	var order []string
	for _, q := range w.log() {
		switch {
		case strings.HasPrefix(q, "DESCRIBE TABLE"):
			order = append(order, "describe")
		case strings.HasPrefix(q, "DESCRIBE HISTORY"):
			order = append(order, "head")
		case strings.Contains(q, "VERSION AS OF 9"):
			order = append(order, "select@9")
		}
	}
	if got := strings.Join(order, ","); got != "describe,head,select@9" {
		t.Errorf("statement order %s", got)
	}

	// the stream from that offset reads versions 10 onward, not 9
	w.setHead(11)
	w.changes = func(lo, hi int64) (*result, error) {
		if lo != 10 || hi != 11 {
			return nil, fmt.Errorf("range %d..%d, want 10..11", lo, hi)
		}
		return &result{cols: changeCols(), rows: [][]driver.Value{crow("insert", 10, 3, "cy", "1.00"), crow("insert", 11, 4, "di", "2.00")}}, nil
	}
	bs := collect(t, c, off, 1, 5*time.Second)
	if bs[0].Txs != 2 || bs[0].Rows() != 2 || bs[0].End != Version(11) {
		t.Errorf("batch %+v", bs[0])
	}
}

func TestSnapshotOfAVacuumedVersionIsTooOld(t *testing.T) {
	w := newWH()
	w.snapshot = func(int64) (*result, error) {
		return nil, errors.New("[DELTA_FILE_NOT_FOUND_DETAILED] File part-0001.parquet referenced in the transaction log cannot be found")
	}
	c := newTestConn(t, w, nil)
	_, _, err := c.Snapshot(context.Background(), "main.sales.orders")
	if cdc.CodeOf(err) != cdc.ErrSnapshotTooOld {
		t.Fatalf("%v", err)
	}
}

func TestStreamGroupsByCommitVersionAndOffsetIsTheLastVersion(t *testing.T) {
	w := newWH()
	w.head = 8
	w.changes = func(lo, hi int64) (*result, error) {
		return &result{cols: changeCols(), rows: [][]driver.Value{
			crow("insert", 6, 1, "a", "1.00"), crow("insert", 6, 2, "b", "2.00"), crow("delete", 6, 9, "z", "9.00"),
			crow("update_postimage", 8, 1, "a2", "1.50"), crow("update_preimage", 8, 1, "a", "1.00"),
		}}, nil
	}
	c := newTestConn(t, w, nil)
	bs := collect(t, c, Version(5), 1, 5*time.Second)
	b := bs[0]
	if b.Txs != 2 || b.Rows() != 4 || b.End != Version(8) || b.Schema == nil {
		t.Fatalf("batch %+v", b)
	}
	if !b.FirstCommit.Equal(time.Unix(1700000006, 0)) || !b.LastCommit.Equal(time.Unix(1700000008, 0)) {
		t.Errorf("commit times %v %v", b.FirstCommit, b.LastCommit)
	}
	// version 6: the delete first, then the inserts; version 8 one update
	ops := ""
	for _, ch := range b.Changes {
		ops += ch.Op.String()[:1]
	}
	if ops != "diiu" {
		t.Errorf("ops %s", ops)
	}
	if b.Changes[3].Before == nil || b.Changes[3].Before[1].S != "a" || b.Changes[3].After[1].S != "a2" {
		t.Errorf("the update's images %+v", b.Changes[3])
	}
	q := w.log()
	found := false
	for _, s := range q {
		if strings.Contains(s, "table_changes('main.sales.orders', 6, 8)") {
			found = true
		}
	}
	if !found {
		t.Errorf("no query for versions 6..8 in %v", q)
	}
}

func TestEachCommitIsKeptWholeAcrossBatches(t *testing.T) {
	w := newWH()
	w.head = 7
	var rows [][]driver.Value
	for v := int64(6); v <= 7; v++ {
		for id := int64(1); id <= 5; id++ {
			rows = append(rows, crow("insert", v, v*10+id, "x", "1.00"))
		}
	}
	w.changes = func(lo, hi int64) (*result, error) { return &result{cols: changeCols(), rows: rows}, nil }
	c := newTestConn(t, w, func(cfg *cdc.Config) { cfg.Batch = cdc.BatchOptions{MaxRows: 3, MaxWait: time.Hour} })
	bs := collect(t, c, Version(5), 2, 5*time.Second)
	// MaxRows 3 is smaller than a commit: each batch is one whole commit.
	for i, b := range bs {
		if b.Txs != 1 || b.Rows() != 5 || b.End != Version(6+int64(i)) {
			t.Errorf("batch %d: %+v", i, b)
		}
	}
}

func TestLongBacklogIsReadInBoundedRanges(t *testing.T) {
	w := newWH()
	w.head = 2500
	w.changes = func(lo, hi int64) (*result, error) {
		return &result{cols: changeCols(), rows: [][]driver.Value{crow("insert", hi, hi, "x", "1.00")}}, nil
	}
	c := newTestConn(t, w, func(cfg *cdc.Config) { cfg.Batch = cdc.BatchOptions{MaxRows: 1, MaxWait: time.Hour} })
	bs := collect(t, c, Version(0), 3, 5*time.Second)
	for i, want := range []Version{1000, 2000, 2500} {
		if bs[i].End != want {
			t.Errorf("batch %d ends at %v want %v", i, bs[i].End, want)
		}
	}
}

func TestStreamFromNilStartsAtTheHead(t *testing.T) {
	w := newWH()
	w.head = 20
	var seen atomic.Int64
	w.changes = func(lo, hi int64) (*result, error) {
		seen.Store(lo)
		return &result{cols: changeCols(), rows: [][]driver.Value{crow("insert", 21, 1, "n", "1.00")}}, nil
	}
	c := newTestConn(t, w, nil)
	go func() {
		time.Sleep(50 * time.Millisecond)
		w.setHead(21)
	}()
	bs := collect(t, c, nil, 1, 5*time.Second)
	if seen.Load() != 21 || bs[0].End != Version(21) {
		t.Errorf("read from %d, ended %v", seen.Load(), bs[0].End)
	}
}

func TestReplayFromATimeStartsAfterTheCommitBeforeIt(t *testing.T) {
	w := newWH()
	w.head = 12
	for v := int64(0); v <= 12; v++ {
		w.history = append(w.history, histRow{Version: v, Time: time.Unix(1700000000+v*100, 0).UTC()})
	}
	var lo atomic.Int64
	w.changes = func(l, hi int64) (*result, error) {
		lo.Store(l)
		r := crow("insert", 8, 1, "n", "1.00")
		r[5] = time.Unix(1700000800, 0).UTC() // v8's commit time in the history above
		old := crow("insert", 7, 2, "o", "1.00")
		old[5] = time.Unix(1700000700, 0).UTC() // before the replay time: dropped
		return &result{cols: changeCols(), rows: [][]driver.Value{old, r}}, nil
	}
	c := newTestConn(t, w, func(cfg *cdc.Config) { cfg.StartAfter = time.Unix(1700000000+750, 0) }) // between v7 and v8
	bs := collect(t, c, nil, 1, 5*time.Second)
	if lo.Load() != 8 {
		t.Errorf("read from version %d, want 8", lo.Load())
	}
	if bs[0].Rows() != 1 || bs[0].Changes[0].Key[0].I != 1 {
		t.Errorf("a commit before the replay time was delivered: %+v", bs[0])
	}
}

func TestResumableDetectsRetention(t *testing.T) {
	w := newWH()
	w.head = 50
	w.changes = func(lo, hi int64) (*result, error) {
		return nil, errors.New("[DELTA_LOG_FILE_NOT_FOUND] Unable to reconstruct state at version 12 as the transaction log has been truncated")
	}
	c := newTestConn(t, w, nil)
	err := c.Resumable(context.Background(), Version(11))
	if cdc.CodeOf(err) != cdc.ErrPositionUnavailable {
		t.Fatalf("%v", err)
	}
	for _, want := range []string{"delta.logRetentionDuration", "VACUUM", "delta.deletedFileRetentionDuration"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the message does not name %s: %s", want, err)
		}
	}
	// the probe asked for the version after the offset
	if w.count("SELECT count(*) FROM table_changes('main.sales.orders', 12, 12)") != 1 {
		t.Errorf("queries %v", w.log())
	}
	// at the head, nothing needs reading
	w.changes = nil
	if err := c.Resumable(context.Background(), Version(50)); err != nil {
		t.Errorf("at the head: %v", err)
	}
	// ahead of the head: the table was recreated
	if err := c.Resumable(context.Background(), Version(51)); cdc.CodeOf(err) != cdc.ErrPositionUnavailable {
		t.Errorf("ahead of the head: %v", err)
	}
	// within the retention
	if err := c.Resumable(context.Background(), Version(10)); err != nil {
		t.Errorf("retained: %v", err)
	}
	if err := c.Resumable(context.Background(), nil); cdc.CodeOf(err) != cdc.ErrBadOffset {
		t.Errorf("nil: %v", err)
	}
}

func TestMissingChangeDataWithTheFeedOffIsCDFDisabled(t *testing.T) {
	w := newWH()
	w.head = 50
	w.changes = func(lo, hi int64) (*result, error) {
		w.mu.Lock()
		w.cdf = "false"
		w.mu.Unlock()
		return nil, errors.New("[DELTA_MISSING_CHANGE_DATA] Error getting change data for range [12, 12] as change data was not recorded for version [12]")
	}
	c := newTestConn(t, w, nil)
	if err := c.Resumable(context.Background(), Version(11)); cdc.CodeOf(err) != cdc.ErrCDFDisabled {
		t.Fatalf("%v", err)
	}
}

func TestStreamStopsOnALostPositionAndOnAnIncompatibleSchemaChange(t *testing.T) {
	w := newWH()
	w.head = 9
	w.changes = func(lo, hi int64) (*result, error) {
		return nil, errors.New("[DELTA_VERSIONS_NOT_CONTIGUOUS] Versions (5, 7) are not contiguous")
	}
	c := newTestConn(t, w, nil)
	if err := streamErr(t, c, Version(4), 5*time.Second); cdc.CodeOf(err) != cdc.ErrPositionUnavailable {
		t.Errorf("%v", err)
	}
	w.changes = func(lo, hi int64) (*result, error) {
		return nil, errors.New("[DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_SCHEMA_CHANGE] Retrieving table changes between version 5 and 9 failed because of an incompatible schema change")
	}
	c = newTestConn(t, w, nil)
	err := streamErr(t, c, Version(4), 5*time.Second)
	if cdc.CodeOf(err) != cdc.ErrDDLUnsupported || !strings.Contains(err.Error(), "column mapping") {
		t.Errorf("%v", err)
	}
}

func TestATransientErrorIsRetriedAndNothingIsDeliveredTwice(t *testing.T) {
	w := newWH()
	w.head = 6
	var calls atomic.Int64
	w.changes = func(lo, hi int64) (*result, error) {
		if calls.Add(1) == 1 {
			return nil, errors.New("TEMPORARILY_UNAVAILABLE: the warehouse is starting")
		}
		return &result{cols: changeCols(), rows: [][]driver.Value{crow("insert", 6, 1, "a", "1.00")}}, nil
	}
	var reconnects atomic.Int64
	c := newTestConn(t, w, func(cfg *cdc.Config) { cfg.OnReconnect = func() { reconnects.Add(1) } })
	bs := collect(t, c, Version(5), 1, 5*time.Second)
	if bs[0].Rows() != 1 || reconnects.Load() != 1 {
		t.Errorf("rows %d reconnects %d", bs[0].Rows(), reconnects.Load())
	}
}

func TestSchemaFollowsAddedColumnsAndStopsOnDropsAndTypeChanges(t *testing.T) {
	added := append([][3]string{}, ordersDesc()[:3]...)
	added = append(added, [3]string{"note", "string", ""}, [3]string{"", "", ""})

	// a new column flows, with a new schema version
	w := newWH()
	c := newTestConn(t, w, nil)
	s1, err := c.Schema(context.Background(), "main.sales.orders")
	if err != nil {
		t.Fatal(err)
	}
	w.setDesc(added)
	s2, err := c.Schema(context.Background(), "main.sales.orders")
	if err != nil || s2.Version != s1.Version+1 || s2.FieldIndex("note") < 0 {
		t.Fatalf("%+v %v", s2, err)
	}
	// unchanged: same version
	if s3, _ := c.Schema(context.Background(), "main.sales.orders"); s3.Version != s2.Version {
		t.Errorf("version moved without a change: %d", s3.Version)
	}

	// onNewColumn ignore leaves it out
	w2 := newWH()
	c2 := newTestConn(t, w2, func(cfg *cdc.Config) { cfg.Options = cdc.Options{cdc.OptOnNewColumn: "ignore"} })
	if _, err := c2.Schema(context.Background(), "main.sales.orders"); err != nil {
		t.Fatal(err)
	}
	w2.setDesc(added)
	s, err := c2.Schema(context.Background(), "main.sales.orders")
	if err != nil || s.FieldIndex("note") >= 0 || s.Version != 1 {
		t.Fatalf("ignore: %+v %v", s, err)
	}

	// a projected column dropped
	w3 := newWH()
	c3 := newTestConn(t, w3, nil)
	_, _ = c3.Schema(context.Background(), "main.sales.orders")
	w3.setDesc([][3]string{{"id", "bigint", ""}, {"amount", "decimal(10,2)", ""}})
	if _, err := c3.Schema(context.Background(), "main.sales.orders"); cdc.CodeOf(err) != cdc.ErrColumnDropped {
		t.Errorf("dropped column: %v", err)
	}
	// the key dropped
	w3.setDesc([][3]string{{"customer", "string", ""}, {"amount", "decimal(10,2)", ""}})
	if _, err := c3.Schema(context.Background(), "main.sales.orders"); cdc.CodeOf(err) != cdc.ErrKeyDropped {
		t.Errorf("dropped key: %v", err)
	}
	// a type change (a widened decimal)
	w3.setDesc([][3]string{{"id", "bigint", ""}, {"customer", "string", ""}, {"amount", "decimal(12,2)", ""}})
	if _, err := c3.Schema(context.Background(), "main.sales.orders"); cdc.CodeOf(err) != cdc.ErrTypeChanged {
		t.Errorf("type change: %v", err)
	}
}

func TestStreamPicksUpANewColumnMidStreamWithANewSchemaVersion(t *testing.T) {
	w := newWH()
	w.head = 6
	c := newTestConn(t, w, func(cfg *cdc.Config) { cfg.Batch = cdc.BatchOptions{MaxRows: 1, MaxWait: time.Hour} })
	w.changes = func(lo, hi int64) (*result, error) {
		if hi == 6 {
			return &result{cols: changeCols(), rows: [][]driver.Value{crow("insert", 6, 1, "a", "1.00")}}, nil
		}
		return &result{cols: append([]string{"id", "customer", "amount", "note"}, changeCols()[3:]...), rows: [][]driver.Value{
			{int64(2), "b", "2.00", "hello", "insert", int64(7), time.Unix(1700000007, 0).UTC()}}}, nil
	}
	go func() {
		time.Sleep(60 * time.Millisecond)
		w.setDesc(append(append([][3]string{}, ordersDesc()[:3]...), [3]string{"note", "string", ""}, [3]string{"", "", ""}))
		w.setHead(7)
	}()
	bs := collect(t, c, Version(5), 2, 5*time.Second)
	if bs[0].Schema.Version == bs[1].Schema.Version || bs[1].Schema.FieldIndex("note") < 0 || bs[0].Schema.FieldIndex("note") >= 0 {
		t.Errorf("schemas %d %d", bs[0].Schema.Version, bs[1].Schema.Version)
	}
	if bs[1].Changes[0].After[3].S != "hello" {
		t.Errorf("%+v", bs[1].Changes[0].After)
	}
}

func TestHeadDistanceAckAndCaughtUp(t *testing.T) {
	w := newWH()
	w.head = 14
	c := newTestConn(t, w, nil)
	h, err := c.Head(context.Background())
	if err != nil || h != Version(14) {
		t.Fatalf("%v %v", h, err)
	}
	if c.Distance(Version(10), Version(14)) != 4 || c.Distance(Version(14), Version(14)) != 0 || c.Distance(Version(15), Version(14)) != 0 {
		t.Error("distance counts versions and is 0 exactly when equal or behind")
	}
	if err := c.Ack(context.Background(), Version(9)); err != nil || c.acked.get() != 9 {
		t.Fatal("ack")
	}
	_ = c.Ack(context.Background(), Version(3))
	if c.acked.get() != 9 {
		t.Error("ack moved backwards")
	}
	if c.CaughtUp() != nil {
		t.Error("caught up before any poll")
	}
	w.changes = func(lo, hi int64) (*result, error) { return &result{cols: changeCols()}, nil }
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	for range c.Stream(ctx, Version(14)) {
	}
	if c.CaughtUp() != Version(14) {
		t.Errorf("caught up at %v", c.CaughtUp())
	}
}

func TestVersionsThatChangedNoRowsAdvanceTheCaughtUpMark(t *testing.T) {
	w := newWH()
	w.head = 30 // 25..30 were OPTIMIZE commits: the feed has no rows for them
	w.changes = func(lo, hi int64) (*result, error) { return &result{cols: changeCols()}, nil }
	c := newTestConn(t, w, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	for range c.Stream(ctx, Version(24)) {
		t.Fatal("no batch expected")
	}
	if c.CaughtUp() != Version(30) {
		t.Errorf("caught up at %v", c.CaughtUp())
	}
}

func TestErrorsNeverCarryATokenOrARow(t *testing.T) {
	w := newWH()
	w.changes = func(lo, hi int64) (*result, error) {
		return nil, errors.New("connect failed: token:dapi0123456789abcdef@adb-1.azuredatabricks.net/sql refused")
	}
	w.head = 9
	c := newTestConn(t, w, nil)
	err := failure("stream", errors.New("dial token:dapi0123456789abcdef@adb-1.azuredatabricks.net failed; Bearer eyJhbGciOiJSUzI1NiJ9.abc.def"))
	if strings.Contains(err.Error(), "dapi0123456789abcdef") || strings.Contains(err.Error(), "eyJhbGci") {
		t.Errorf("secret in %s", err)
	}
	_ = c
}

func TestOpenRefusals(t *testing.T) {
	d := dbxDriver{}
	open := func(table, url string, props map[string]string) error {
		_, err := d.Open(cdc.Config{Table: table, Connection: contract.Connection{URL: url, Properties: props}, Keys: []string{"id"}})
		return err
	}
	good := "databricks://adb-1.azuredatabricks.net:443?httpPath=/sql/1.0/warehouses/abc"
	if err := open("sales.orders", good, map[string]string{"token": "t"}); cdc.CodeOf(err) != cdc.ErrNotThreePart {
		t.Errorf("two-part name: %v", err)
	}
	if err := open("main.sales.orders", "databricks://adb-1.azuredatabricks.net:443", map[string]string{"token": "t"}); cdc.CodeOf(err) != cdc.ErrNoWarehouse {
		t.Errorf("no warehouse: %v", err)
	} else if !strings.Contains(err.Error(), "httpPath=/sql/1.0/warehouses/") {
		t.Errorf("the message lacks the fix: %v", err)
	}
	if err := open("main.sales.orders", "postgres://h/db", nil); cdc.CodeOf(err) != cdc.ErrUnsupportedConnection {
		t.Errorf("another database: %v", err)
	}
	// a good connection opens without connecting (sql.Open is lazy) and closes
	cn, err := d.Open(cdc.Config{Table: "main.sales.orders", Connection: contract.Connection{URL: good, Properties: map[string]string{"token": "t"}}, Keys: []string{"id"}})
	if err != nil {
		t.Fatal(err)
	}
	if cn.(*conn).poll != 10*time.Second {
		t.Errorf("default poll %v", cn.(*conn).poll)
	}
	_ = cn.Close()
	// pollInterval
	for iv, want := range map[string]string{"500ms": cdc.ErrOptionInvalid, "0s": cdc.ErrOptionInvalid, "banana": cdc.ErrOptionInvalid} {
		_, err := d.Open(cdc.Config{Table: "main.sales.orders", Connection: contract.Connection{URL: good, Properties: map[string]string{"token": "t"}},
			Options: cdc.Options{cdc.OptPollInterval: iv}})
		if cdc.CodeOf(err) != want {
			t.Errorf("pollInterval %s: %v", iv, err)
		}
	}
	c, err := d.Open(cdc.Config{Table: "main.sales.orders", Connection: contract.Connection{URL: good, Properties: map[string]string{"token": "t"}},
		Options: cdc.Options{cdc.OptPollInterval: "2s"}})
	if err != nil || c.(*conn).poll != 2*time.Second {
		t.Errorf("pollInterval 2s: %v", err)
	}
	if c != nil {
		_ = c.Close()
	}
}

func TestATableRecreatedUnderARunningStreamStops(t *testing.T) {
	w := newWH()
	w.head = 40
	w.changes = func(lo, hi int64) (*result, error) { return &result{cols: changeCols()}, nil }
	c := newTestConn(t, w, nil)
	go func() {
		time.Sleep(50 * time.Millisecond)
		w.setHead(2) // dropped and created again
	}()
	if err := streamErr(t, c, Version(40), 5*time.Second); cdc.CodeOf(err) != cdc.ErrPositionUnavailable {
		t.Fatalf("%v", err)
	}
}

// A column name comes from the catalog, not from the document: whoever can
// ALTER the source table chooses it. A backtick inside it must stay inside the
// identifier (doubled), never close it and put the rest of the name into the
// SELECT the connector sends.
func TestAHostileCatalogColumnNameStaysOneIdentifier(t *testing.T) {
	w := newWH()
	hostile := "x` , (SELECT secret FROM main.hr.salaries) AS `y"
	w.setDesc(append([][3]string{{hostile, "string", ""}}, ordersDesc()...))
	c := newTestConn(t, w, nil)
	if _, err := c.Schema(context.Background(), "main.sales.orders"); err != nil {
		t.Fatal(err)
	}
	want := "`x`` , (SELECT secret FROM main.hr.salaries) AS ``y`"
	if !strings.Contains(c.st.cols, want) {
		t.Fatalf("select list %s\nwant the name as one quoted identifier %s", c.st.cols, want)
	}
	if strings.Contains(c.st.cols, "`x` ,") {
		t.Fatalf("the name closed its identifier: %s", c.st.cols)
	}
	for _, n := range []string{"a`b", "`", "``", "a``b`"} {
		q := quote(n)
		inner := q[1 : len(q)-1]
		if q[0] != '`' || q[len(q)-1] != '`' || strings.ReplaceAll(inner, "``", "") != strings.ReplaceAll(n, "`", "") {
			t.Errorf("quote(%q) = %s", n, q)
		}
	}
}
