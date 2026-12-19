package deliver

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

func testFrame(rows ...[]frame.Value) *frame.Frame {
	fields := []frame.Field{{Name: "txn_id", Kind: frame.KindInt}, {Name: "card_number", Kind: frame.KindString}, {Name: "note", Kind: frame.KindString}}
	f := frame.New(fields)
	for _, r := range rows {
		if err := f.Append(r); err != nil {
			panic(err)
		}
	}
	return f
}

func row(id int64, card string, note *string) []frame.Value {
	n := frame.NullOf(frame.KindString)
	if note != nil {
		n = frame.Str(*note)
	}
	return []frame.Value{frame.Int(id), frame.Str(card), n}
}

func ptr(s string) *string { return &s }

func TestFixedWidthPadsLeftAlignedAndBlanksNulls(t *testing.T) {
	f := testFrame(row(7, "4111111111111111", ptr("ok")), row(12, "5500000000000004", nil))
	var buf bytes.Buffer
	e, err := newFixed(&buf, f.Fields, map[string]int{"txn_id": 4, "card_number": 19, "note": 3})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.write(f); err != nil {
		t.Fatal(err)
	}
	if err := e.close(); err != nil {
		t.Fatal(err)
	}
	want := "7   4111111111111111   ok \n" +
		"12  5500000000000004      \n"
	if buf.String() != want {
		t.Fatalf("got\n%q\nwant\n%q", buf.String(), want)
	}
}

func TestFixedWidthRefusesAnOverlongValueAndNeverTruncates(t *testing.T) {
	f := testFrame(row(1, "4111111111111111", nil), row(2, "41111111111111112222", nil))
	var buf bytes.Buffer
	e, err := newFixed(&buf, f.Fields, map[string]int{"txn_id": 4, "card_number": 19, "note": 1})
	if err != nil {
		t.Fatal(err)
	}
	err = e.write(f)
	var de *Error
	if !errors.As(err, &de) || de.Code != CodeRefused {
		t.Fatalf("want DELIVERY_REFUSED, got %v", err)
	}
	for _, want := range []string{"row 2", `"card_number"`, "20 bytes", "width of 19"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("message %q lacks %q", err, want)
		}
	}
	// The value itself is never in the message.
	if strings.Contains(err.Error(), "4111") {
		t.Fatalf("the message quotes the value: %v", err)
	}
}

func TestFixedWidthNeedsAWidthForEveryColumn(t *testing.T) {
	f := testFrame()
	if _, err := newFixed(&bytes.Buffer{}, f.Fields, map[string]int{"txn_id": 4, "card_number": 19}); err == nil || !strings.Contains(err.Error(), `"note"`) {
		t.Fatalf("missing width: %v", err)
	}
	if _, err := newFixed(&bytes.Buffer{}, f.Fields, map[string]int{"txn_id": 4, "card_number": 19, "note": 2, "extra": 1}); err == nil || !strings.Contains(err.Error(), `"extra"`) {
		t.Fatalf("extra width: %v", err)
	}
	g := testFrame(row(1, "a\nb", nil))
	e, _ := newFixed(&bytes.Buffer{}, g.Fields, map[string]int{"txn_id": 4, "card_number": 19, "note": 2})
	if err := e.write(g); err == nil || !strings.Contains(err.Error(), "line break") {
		t.Fatalf("line break: %v", err)
	}
}

func TestCSVIsRFC4180WithAHeader(t *testing.T) {
	f := testFrame(row(1, "4111", ptr(`say "hi", ok`)), row(2, "5500", nil))
	var buf bytes.Buffer
	e, err := newCSV(&buf, f.Fields)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.write(f); err != nil {
		t.Fatal(err)
	}
	if err := e.close(); err != nil {
		t.Fatal(err)
	}
	want := "txn_id,card_number,note\r\n1,4111,\"say \"\"hi\"\", ok\"\r\n2,5500,\r\n"
	if buf.String() != want {
		t.Fatalf("got %q want %q", buf.String(), want)
	}
}

func TestJSONRowIsTheJSONLObject(t *testing.T) {
	f := testFrame(row(3, "4111", nil))
	for _, r := range f.Rows() {
		b, err := jsonRow([]string{"txn_id", "card_number", "note"}, r)
		if err != nil {
			t.Fatal(err)
		}
		if string(b) != `{"card_number":"4111","note":null,"txn_id":3}` {
			t.Fatalf("got %s", b)
		}
	}
}

// --- local files -----------------------------------------------------------

func fileTarget(path, format, mode string) contract.Target {
	return contract.Target{Block: "out", Deliver: &contract.Deliver{
		Connection: "files", Kind: contract.DeliverFile, Path: path, Format: format, Mode: mode,
		Widths: map[string]int{"txn_id": 4, "card_number": 19, "note": 4},
	}}
}

func fileConns(base string) *contract.Connections {
	return &contract.Connections{Connections: map[string]contract.Connection{
		"files": {Driver: "file", BasePath: base},
	}}
}

func stream(fs ...*frame.Frame) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		for _, f := range fs {
			if !yield(f, nil) {
				return
			}
		}
	}
}

func listDir(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			rel, _ := filepath.Rel(dir, p)
			out = append(out, filepath.ToSlash(rel))
		}
		return nil
	})
	return out
}

func TestALocalFileIsStagedThenRenamedAtCommit(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	tgt := fileTarget("chargebacks/2026-12-19.csv", "csv", "create")
	f := testFrame(row(1, "4111", nil))
	st, err := Open(ctx, fileConns(base), 0, tgt, f.Fields, Run{Pipeline: "p", RunID: "run1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Write(ctx, f.Fields, stream(f)); err != nil {
		t.Fatal(err)
	}
	// Before the commit only the partial exists, under its own name.
	if got := listDir(t, base); len(got) != 1 || got[0] != "chargebacks/.2026-12-19.csv.artio-partial-run1" {
		t.Fatalf("staged: %v", got)
	}
	if err := st.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := listDir(t, base); len(got) != 1 || got[0] != "chargebacks/2026-12-19.csv" {
		t.Fatalf("committed: %v", got)
	}
	info, _ := os.Stat(filepath.Join(base, "chargebacks/2026-12-19.csv"))
	if info.Mode().Perm() != 0o600 {
		t.Errorf("mode %v, want 0600", info.Mode().Perm())
	}
	r := st.Result()
	if r.Status != StatusCommitted || r.RowCount != 1 || r.Bytes == 0 {
		t.Fatalf("result %+v", r)
	}
	st.Abort() // after a commit, nothing
	if got := listDir(t, base); len(got) != 1 {
		t.Fatalf("abort after commit changed the destination: %v", got)
	}
}

func TestAnAbortedLocalFileLeavesNothing(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	f := testFrame(row(1, "4111", nil))
	st, err := Open(ctx, fileConns(base), 0, fileTarget("x.csv", "csv", "replace"), f.Fields, Run{RunID: "r"})
	if err != nil {
		t.Fatal(err)
	}
	boom := errors.New("the stream failed")
	err = st.Write(ctx, f.Fields, func(yield func(*frame.Frame, error) bool) {
		if yield(f, nil) {
			yield(nil, boom)
		}
	})
	if !errors.Is(err, boom) {
		t.Fatalf("the stream's error is returned as it is: %v", err)
	}
	st.Abort()
	if got := listDir(t, base); len(got) != 0 {
		t.Fatalf("left behind: %v", got)
	}
	if st.Result().Status != StatusAborted {
		t.Fatalf("status %s", st.Result().Status)
	}
}

func TestCreateModeNeverClobbers(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	final := filepath.Join(base, "x.txt")
	if err := os.WriteFile(final, []byte("theirs"), 0o644); err != nil {
		t.Fatal(err)
	}
	f := testFrame(row(1, "4111", nil))
	// Refused when opened, before anything is read.
	_, err := Open(ctx, fileConns(base), 0, fileTarget("x.txt", "fixed-width", "create"), f.Fields, Run{RunID: "r"})
	var de *Error
	if !errors.As(err, &de) || de.Code != CodeRefused || !strings.Contains(err.Error(), "exists") {
		t.Fatalf("open: %v", err)
	}
	// And at commit, when the file appeared while the run wrote.
	os.Remove(final)
	st, err := Open(ctx, fileConns(base), 0, fileTarget("x.txt", "fixed-width", "create"), f.Fields, Run{RunID: "r"})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Write(ctx, f.Fields, stream(f)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(final, []byte("theirs"), 0o644); err != nil {
		t.Fatal(err)
	}
	err = st.Commit(ctx)
	if !errors.As(err, &de) || de.Code != CodeRefused {
		t.Fatalf("commit: %v", err)
	}
	if b, _ := os.ReadFile(final); string(b) != "theirs" {
		t.Fatalf("the existing file was replaced: %q", b)
	}
	if got := listDir(t, base); len(got) != 1 {
		t.Fatalf("the partial was left: %v", got)
	}
}

func TestReplaceModeSwapsTheFile(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	final := filepath.Join(base, "x.txt")
	if err := os.WriteFile(final, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	f := testFrame(row(1, "4111", ptr("a")))
	st, err := Open(ctx, fileConns(base), 0, fileTarget("x.txt", "fixed-width", "replace"), f.Fields, Run{RunID: "r"})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Write(ctx, f.Fields, stream(f)); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(final); string(b) != "old" {
		t.Fatal("replaced before the commit")
	}
	if err := st.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(final); string(b) != "1   4111               a   \n" {
		t.Fatalf("got %q", b)
	}
}

func TestAParquetDeliveryIsAParquetFile(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	f := testFrame(row(1, "4111", nil), row(2, "5500", ptr("n")))
	st, err := Open(ctx, fileConns(base), 0, fileTarget("x.parquet", "parquet", "create"), f.Fields, Run{RunID: "r"})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Write(ctx, f.Fields, stream(f)); err != nil {
		t.Fatal(err)
	}
	if err := st.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(base, "x.parquet"))
	if err != nil || !bytes.HasPrefix(b, []byte("PAR1")) || !bytes.HasSuffix(b, []byte("PAR1")) {
		t.Fatalf("not a parquet file: %v", err)
	}
	if st.Result().Bytes != int64(len(b)) {
		t.Errorf("bytes %d, file %d", st.Result().Bytes, len(b))
	}
}

func TestADeliveryPathCannotLeaveItsBase(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	for _, p := range []string{"../x.csv", "/etc/x.csv", "a/../../x.csv", `a\b.csv`, "a//b.csv", "dir/"} {
		_, err := Open(ctx, fileConns(base), 0, fileTarget(p, "csv", "create"), nil, Run{RunID: "r"})
		var de *Error
		if !errors.As(err, &de) || de.Code != CodeRefused {
			t.Errorf("%s: %v", p, err)
		}
	}
}

func TestAnUnknownOrMistypedConnectionIsRefused(t *testing.T) {
	ctx := context.Background()
	tgt := fileTarget("x.csv", "csv", "create")
	tgt.Deliver.Connection = "nobody"
	if _, err := Open(ctx, fileConns(t.TempDir()), 0, tgt, nil, Run{}); err == nil || !strings.Contains(err.Error(), "not in the connections file") {
		t.Fatalf("%v", err)
	}
	conns := &contract.Connections{Connections: map[string]contract.Connection{"files": {Driver: "s3", BasePath: "/x"}}}
	if _, err := Open(ctx, conns, 0, fileTarget("x.csv", "csv", "create"), nil, Run{}); err == nil || !strings.Contains(err.Error(), "driver file or sftp") {
		t.Fatalf("%v", err)
	}
}

func TestSFTPRefusesAConnectionWithoutKnownHosts(t *testing.T) {
	conns := &contract.Connections{Connections: map[string]contract.Connection{"files": {
		Driver: "sftp", URL: "sftp://u@127.0.0.1:1/upload", Properties: map[string]string{"password": "x"},
	}}}
	_, err := Open(context.Background(), conns, 0, fileTarget("x.csv", "csv", "create"), nil, Run{})
	if err == nil || !strings.Contains(err.Error(), "known_hosts") {
		t.Fatalf("%v", err)
	}
}

// --- databases --------------------------------------------------------------

func TestInsertStatements(t *testing.T) {
	cols := []string{"TXN_ID", "Card Number"}
	for _, c := range []struct{ dialect, want string }{
		{dialectOracle, `INSERT INTO settlement.chargebacks ("TXN_ID", "Card Number") VALUES (:1, :2)`},
		{dialectDB2, `INSERT INTO settlement.chargebacks ("TXN_ID", "Card Number") VALUES (?, ?), (?, ?)`},
		{dialectSQLServer, `INSERT INTO settlement.chargebacks ([TXN_ID], [Card Number]) VALUES (@p1, @p2)`},
	} {
		rows := 1
		if c.dialect == dialectDB2 {
			rows = 2
		}
		if got := insertSQL(c.dialect, "settlement.chargebacks", cols, rows); got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.dialect, got, c.want)
		}
	}
	if got := quoteIdent(dialectOracle, `a"b`); got != `"a""b"` {
		t.Errorf("quote: %s", got)
	}
	if got := pgIdentifier("Settlement.Chargebacks").Sanitize(); got != `"settlement"."chargebacks"` {
		t.Errorf("pg identifier: %s", got)
	}
	if n := db2RowsPerStatement(3); n != 100 {
		t.Errorf("db2 rows: %d", n)
	}
	if n := db2RowsPerStatement(5000); n != 1 {
		t.Errorf("db2 rows: %d", n)
	}
}

func TestColumnsMatchByNameAndAMissingOneIsRefused(t *testing.T) {
	fields := []frame.Field{{Name: "txn_id"}, {Name: "card_number"}}
	got, err := matchColumns("t", []string{"TXN_ID", "CARD_NUMBER", "LOADED_AT"}, fields)
	if err != nil || got[0] != "TXN_ID" || got[1] != "CARD_NUMBER" {
		t.Fatalf("%v %v", got, err)
	}
	_, err = matchColumns("t", []string{"txn_id"}, fields)
	var de *Error
	if !errors.As(err, &de) || de.Code != CodeRefused || !strings.Contains(err.Error(), `"card_number"`) {
		t.Fatalf("%v", err)
	}
	if _, err := matchColumns("t", []string{"x", "X"}, []frame.Field{{Name: "x"}}); err != nil {
		t.Fatalf("an exact match wins over a folded one: %v", err)
	}
	if _, err := matchColumns("t", []string{"Ab", "aB"}, []frame.Field{{Name: "ab"}}); err == nil {
		t.Fatal("an ambiguous fold is refused")
	}
}

func TestOracleBindsOneTypedArrayPerColumn(t *testing.T) {
	fields := []frame.Field{{Name: "i", Kind: frame.KindInt}, {Name: "b", Kind: frame.KindBool}, {Name: "s", Kind: frame.KindString}, {Name: "t", Kind: frame.KindTimestamp}}
	f := frame.New(fields)
	at := time.Date(2026, 12, 19, 1, 2, 3, 0, time.UTC)
	_ = f.Append([]frame.Value{frame.Int(5), frame.Bool(true), frame.Str("x"), frame.Time(at)})
	_ = f.Append([]frame.Value{frame.NullOf(frame.KindInt), frame.Bool(false), frame.NullOf(frame.KindString), frame.NullOf(frame.KindTimestamp)})
	args := oracleArrays(f, 0, 2)
	if len(args) != 4 {
		t.Fatalf("%d arrays", len(args))
	}
	ints := args[0].([]sql.NullInt64)
	if !ints[0].Valid || ints[0].Int64 != 5 || ints[1].Valid {
		t.Errorf("ints %v", ints)
	}
	bools := args[1].([]sql.NullInt64)
	if bools[0].Int64 != 1 || bools[1].Int64 != 0 || !bools[1].Valid {
		t.Errorf("bools %v", bools)
	}
	strs := args[2].([]sql.NullString)
	if strs[0].String != "x" || strs[1].Valid {
		t.Errorf("strings %v", strs)
	}
	times := args[3].([]sql.NullTime)
	if !times[0].Time.Equal(at) || times[1].Valid {
		t.Errorf("times %v", times)
	}
}

func TestADatabaseDeliveryRefusesADriverItDoesNotWrite(t *testing.T) {
	conns := &contract.Connections{Connections: map[string]contract.Connection{"db": {URL: "mysql://u:p@h:3306/d"}}}
	tgt := contract.Target{Block: "b", Deliver: &contract.Deliver{Connection: "db", Kind: contract.DeliverDatabase, Table: "t", Mode: "append"}}
	_, err := Open(context.Background(), conns, 0, tgt, nil, Run{})
	if err == nil || !strings.Contains(err.Error(), "postgres, sqlserver, oracle or db2") || strings.Contains(err.Error(), "u:p") {
		t.Fatalf("%v", err)
	}
}

func TestKafkaNeedsBrokersAndAKnownMechanism(t *testing.T) {
	if _, err := kafkaOptions(contract.Connection{Driver: "kafka"}); err == nil || !strings.Contains(err.Error(), "brokers") {
		t.Fatalf("%v", err)
	}
	if _, err := kafkaOptions(contract.Connection{Driver: "kafka", Properties: map[string]string{"brokers": "h:9092", "username": "u"}}); err == nil {
		t.Fatal("a username without a mechanism is refused")
	}
	if _, err := kafkaOptions(contract.Connection{Driver: "kafka", Properties: map[string]string{"brokers": "h:9092", "sasl_mechanism": "GSSAPI"}}); err == nil {
		t.Fatal("an unknown mechanism is refused")
	}
	if _, err := kafkaOptions(contract.Connection{Driver: "kafka", Properties: map[string]string{"brokers": "h:9092", "sasl_mechanism": "SCRAM-SHA-512", "username": "u", "password": "p", "tls": "1"}}); err != nil {
		t.Fatal(err)
	}
	if got := TransactionalID("chargebacks_out", "chargebacks"); got != "artio-etl/chargebacks_out/chargebacks" {
		t.Fatal(got)
	}
}

func TestPartialNames(t *testing.T) {
	if got := PartialName("/base/a/b.csv", "0193"); got != "/base/a/.b.csv.artio-partial-0193" {
		t.Fatal(got)
	}
	if got := PartialName("b.csv", "r"); got != ".b.csv.artio-partial-r" {
		t.Fatal(got)
	}
}
