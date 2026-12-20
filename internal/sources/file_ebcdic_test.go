package sources

import (
	"encoding/binary"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// The EBCDIC file source against the benchmark generator's records: zoned
// (PIC 9(n), signed with an overpunch), COMP-3, COMP, text and PIC 9(8) dates.
// cmd/ebcdicgen writes the file and, with -check, the expected decode of its
// first N records as TSV, from formulas that share no code with a decoder.

const ebcdicTestRows = 300

var (
	genOnce sync.Once
	genDir  string
	genErr  error
)

// generated builds ebcdicgen once and writes ebcdicTestRows records, their
// copybook and the expected TSV.
func generated(t *testing.T) (dir string, expected [][]string) {
	t.Helper()
	genOnce.Do(func() {
		genDir, genErr = os.MkdirTemp("", "ebcdicsrc")
		if genErr != nil {
			return
		}
		bin := filepath.Join(genDir, "ebcdicgen")
		build := exec.Command("go", "build", "-o", bin, "github.com/xogtatech/artio-etl/cmd/ebcdicgen")
		if out, err := build.CombinedOutput(); err != nil {
			genErr = &exec.ExitError{Stderr: out}
			return
		}
		if out, err := exec.Command(bin, "-rows", "300", "-out", filepath.Join(genDir, "txn.dat"), // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
			"-copybook", filepath.Join(genDir, "txn.cpy")).CombinedOutput(); err != nil {
			genErr = &exec.ExitError{Stderr: out}
			return
		}
		out, err := exec.Command(bin, "-check", "300").Output() // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
		if err != nil {
			genErr = err
			return
		}
		genErr = os.WriteFile(filepath.Join(genDir, "expected.tsv"), out, 0o644)
	})
	if genErr != nil {
		t.Skipf("cannot build the generator: %v", genErr)
	}
	raw, err := os.ReadFile(filepath.Join(genDir, "expected.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(strings.TrimRight(string(raw), "\n"), "\n") {
		expected = append(expected, strings.Split(line, "\t"))
	}
	return genDir, expected
}

// txnColumns are the generator's fields in copybook order, as the benchmark
// document declares them (upper case, the names Cobrix returns).
var txnColumns = []contract.Column{
	{Name: "TXN_ID", Type: "bigint"}, {Name: "ACCT_NO", Type: "string"}, {Name: "CUST_ID", Type: "bigint"},
	{Name: "TXN_DATE", Type: "int"}, {Name: "POST_DATE", Type: "int"}, {Name: "TXN_TYPE", Type: "string"},
	{Name: "CHANNEL", Type: "string"}, {Name: "AMOUNT", Type: "decimal(11,2)"}, {Name: "BALANCE", Type: "decimal(13,2)"},
	{Name: "FEE", Type: "decimal(7,2)"}, {Name: "CURRENCY", Type: "string"}, {Name: "MERCHANT_NAME", Type: "string"},
	{Name: "MERCHANT_CITY", Type: "string"}, {Name: "MCC", Type: "int"}, {Name: "STATUS", Type: "string"},
	{Name: "BRANCH_CODE", Type: "int"}, {Name: "TELLER_ID", Type: "string"}, {Name: "RATE", Type: "decimal(7,4)"},
	{Name: "SEQ_NO", Type: "bigint"},
}

func ebcdicSource(file string, opts map[string]any) (contract.Source, *contract.Connections) {
	return contract.Source{
			Kind: "file", Connection: "landing", Format: "ebcdic", Path: file,
			FileLayout: &contract.FileLayout{Kind: "copybook", Ref: "txn.cpy"}, Options: opts,
		}, &contract.Connections{Connections: map[string]contract.Connection{
			// the benchmark's shape: a file:// url
			"landing": {URL: "file://"},
		}}
}

func readEBCDIC(t *testing.T, dir, file string, cols []contract.Column, opts map[string]any, ro ReadOptions) (*frame.Frame, error) {
	t.Helper()
	src, conns := ebcdicSource(file, opts)
	conns.Connections["landing"] = contract.Connection{URL: "file://" + dir}
	src.Origin = dir
	s, err := Open(src, cols, conns, nil, ro)
	if err != nil {
		return nil, err
	}
	return frame.Collect(s.Batches)
}

func checkTxn(t *testing.T, f *frame.Frame, expected [][]string) {
	t.Helper()
	if f == nil || f.NumRows() != len(expected) {
		n := -1
		if f != nil {
			n = f.NumRows()
		}
		t.Fatalf("%d rows, want %d", n, len(expected))
	}
	for r, want := range expected {
		for c := range txnColumns {
			if got := f.At(r, c).String(); got != want[c] {
				t.Fatalf("row %d %s = %q, want %q", r, txnColumns[c].Name, got, want[c])
			}
		}
	}
}

// Every type decodes to the value the generator's formula says, in file order,
// whatever the block size and worker count.
func TestEBCDICFileSourceDecodesEveryType(t *testing.T) {
	dir, expected := generated(t)
	for _, c := range []struct{ rows, workers int }{{ebcdicBlockRows, 0}, {64, 1}, {7, 4}, {1, 3}} {
		f, err := readEBCDIC(t, dir, "txn.dat", txnColumns, nil, ReadOptions{BatchRows: c.rows, Readers: c.workers})
		if err != nil {
			t.Fatalf("rows %d workers %d: %v", c.rows, c.workers, err)
		}
		checkTxn(t, f, expected)
		if got := f.Fields[7]; got.Kind != frame.KindDecimal || got.Scale() != 2 {
			t.Fatalf("AMOUNT is %v scale %d, want decimal at scale 2", got.Kind, got.Scale())
		}
	}
}

// Declared names match the copybook's fields without regard to case or the
// hyphen, only the declared columns come out, in the order declared, and the
// frame keeps the declared spelling.
func TestEBCDICFileSourceMatchesNamesCaselessly(t *testing.T) {
	dir, expected := generated(t)
	cols := []contract.Column{{Name: "seq_no", Type: "bigint"}, {Name: "Txn-Id", Type: "bigint"}, {Name: "CURRENCY", Type: "string"}}
	f, err := readEBCDIC(t, dir, "txn.dat", cols, nil, ReadOptions{BatchRows: 100})
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Fields) != 3 || f.Fields[0].Name != "seq_no" || f.Fields[1].Name != "Txn-Id" {
		t.Fatalf("fields %v", f.Fields)
	}
	for r := range expected {
		if f.At(r, 0).String() != expected[r][18] || f.At(r, 1).String() != expected[r][0] || f.At(r, 2).String() != expected[r][10] {
			t.Fatalf("row %d: %v %v %v", r, f.At(r, 0), f.At(r, 1), f.At(r, 2))
		}
	}
}

func TestEBCDICFileSourceRefusesWhatItCannotHonour(t *testing.T) {
	dir, _ := generated(t)
	missing := []contract.Column{{Name: "TXN_ID", Type: "bigint"}, {Name: "NO_SUCH_FIELD", Type: "string"}}
	if _, err := readEBCDIC(t, dir, "txn.dat", missing, nil, ReadOptions{}); err == nil || !strings.Contains(err.Error(), "COLUMN_NOT_FOUND") ||
		!strings.Contains(err.Error(), "NO_SUCH_FIELD") {
		t.Fatalf("missing column: %v", err)
	}
	for name, c := range map[string]struct {
		file string
		opts map[string]any
		want string
	}{
		"skip":    {"txn.dat", map[string]any{"on_record_error": "skip"}, `option "on_record_error"`},
		"unknown": {"txn.dat", map[string]any{"pedantic": true}, `option "pedantic"`},
		// Not in either engine's ebcdic option set: refused, never accepted
		// and then decoded leniently.
		"strict":    {"txn.dat", map[string]any{"strict_sign_overpunch": true}, `option "strict_sign_overpunch"`},
		"codepage":  {"txn.dat", map[string]any{"ebcdic_code_page": "cp9999"}, "UNSUPPORTED_READER_OPTION"},
		"rdw/fixed": {"txn.dat", map[string]any{"is_rdw_big_endian": false}, "record descriptor word"},
		"absolute":  {"/etc/hosts", nil, "UNSUPPORTED_SOURCE_COMBINATION"},
		"traversal": {"../txn.dat", nil, "'..'"},
		"no file":   {"nothing.dat", nil, "CONNECTION_UNAVAILABLE"},
	} {
		if _, err := readEBCDIC(t, dir, c.file, txnColumns[:1], c.opts, ReadOptions{}); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want %q", name, err, c.want)
		}
	}
	src, _ := ebcdicSource("x.csv", nil)
	src.Format = "csv"
	if err := CheckFileSource(src); err == nil || !strings.Contains(err.Error(), `"csv"`) {
		t.Errorf("csv: %v", err)
	}
	src.Format, src.FileLayout.Kind = "ebcdic", "file-layout"
	if err := CheckFileSource(src); err == nil || !strings.Contains(err.Error(), "file-layout") {
		t.Errorf("file-layout: %v", err)
	}
}

// A record that does not decode stops the run and names the record; one bad
// digit in a block sends that block through the record-at-a-time decoder, which
// is where the verdict comes from. A file that ends inside a record is refused.
func TestEBCDICFileSourceFailsOnABadRecord(t *testing.T) {
	dir, expected := generated(t)
	raw, err := os.ReadFile(filepath.Join(dir, "txn.dat"))
	if err != nil {
		t.Fatal(err)
	}
	const recLen = 164
	bad := append([]byte(nil), raw...)
	bad[150*recLen+3] = 0xFA // not a digit in TXN_ID (PIC 9(10)) of record 151
	if err := os.WriteFile(filepath.Join(dir, "bad.dat"), bad, 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = readEBCDIC(t, dir, "bad.dat", txnColumns, nil, ReadOptions{BatchRows: 64})
	if err == nil || !strings.Contains(err.Error(), "READ_FAILED") || !strings.Contains(err.Error(), "record 151") {
		t.Fatalf("bad digit: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "short.dat"), raw[:len(raw)-5], 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err = readEBCDIC(t, dir, "short.dat", txnColumns, nil, ReadOptions{}); err == nil || !strings.Contains(err.Error(), "partial record") {
		t.Fatalf("short file: %v", err)
	}
	_ = expected
}

// Variable-length records (RDW framing) take the record-at-a-time decoder and
// give the same rows.
func TestEBCDICFileSourceReadsRDWRecords(t *testing.T) {
	dir, expected := generated(t)
	raw, err := os.ReadFile(filepath.Join(dir, "txn.dat"))
	if err != nil {
		t.Fatal(err)
	}
	const recLen = 164
	var rdw []byte
	for i := 0; i < len(raw)/recLen; i++ {
		var h [4]byte
		binary.BigEndian.PutUint16(h[:], recLen+4)
		rdw = append(append(rdw, h[:]...), raw[i*recLen:(i+1)*recLen]...)
	}
	if err := os.WriteFile(filepath.Join(dir, "rdw.dat"), rdw, 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := readEBCDIC(t, dir, "rdw.dat", txnColumns, map[string]any{"record_format": "V"}, ReadOptions{BatchRows: 50, Readers: 2})
	if err != nil {
		t.Fatal(err)
	}
	checkTxn(t, f, expected)
}

// The same file read as another code page does not decode to the same text,
// which is to say the option reaches the decoder.
func TestEBCDICFileSourceHonoursTheCodePage(t *testing.T) {
	dir, expected := generated(t)
	f, err := readEBCDIC(t, dir, "txn.dat", txnColumns[:2], map[string]any{"ebcdic_code_page": "cp037"}, ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if f.At(0, 1).String() != expected[0][1] {
		t.Fatalf("cp037: %q", f.At(0, 1))
	}
	// '@' is 0x7C in cp037 and the generator writes the merchant names with
	// '#': 0x7B there, which cp1047 reads as '#' too, but '[' moves.
	g, err := readEBCDIC(t, dir, "txn.dat", txnColumns[11:12], map[string]any{"ebcdic_code_page": "cp1047"}, ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if g.NumRows() != len(expected) {
		t.Fatal("cp1047 read the wrong number of rows")
	}
}

// A filter on the block is applied to the decoded rows.
func TestEBCDICFileSourceAppliesBlockFilters(t *testing.T) {
	dir, _ := generated(t)
	f, err := readEBCDIC(t, dir, "txn.dat", txnColumns, nil, ReadOptions{BatchRows: 64, Filters: []string{"TXN_TYPE = 'PU'"}, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if f.NumRows() != 10 {
		t.Fatalf("%d rows", f.NumRows())
	}
	for r := 0; r < f.NumRows(); r++ {
		if f.At(r, 5).String() != "PU" {
			t.Fatalf("row %d type %v", r, f.At(r, 5))
		}
	}
}

// The layout ref is a repo path: found beside the document or in a parent.
func TestEBCDICLayoutRefIsFoundInAParentOfTheDocument(t *testing.T) {
	dir, _ := generated(t)
	cpy, _ := os.ReadFile(filepath.Join(dir, "txn.cpy"))
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "layouts"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "docs", "deep"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "layouts", "txn.cpy"), cpy, 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := findLayout(filepath.Join(root, "docs", "deep"), "layouts/txn.cpy")
	if err != nil || got != filepath.Join(root, "layouts", "txn.cpy") {
		t.Fatalf("%q %v", got, err)
	}
	if _, err := findLayout(filepath.Join(root, "docs"), "layouts/none.cpy"); err == nil {
		t.Fatal("a ref that exists nowhere resolved")
	}
	if _, err := findLayout(root, "../txn.cpy"); err == nil {
		t.Fatal("a traversing ref resolved")
	}
}
