package sources

import (
	"encoding/binary"
	"github.com/xogtatech/snook-etl/internal/contract"
	"github.com/xogtatech/snook-etl/internal/frame"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const skipRecLen = 164

// badRecords are 0-based record indexes damaged in skipFile: the middle of a
// block, the last record of a 64-row block, the first record of the next one
// (both sides of the boundary), and one later. Index 10 gets a non-digit in
// TXN_ID (zoned); the others get an invalid COMP-3 nibble in CUST_ID.
var badRecords = []int{10, 63, 64, 199}

func skipFile(t *testing.T) (dir string, raw []byte, kept [][]string) {
	t.Helper()
	dir, expected := generated(t)
	raw, err := os.ReadFile(filepath.Join(dir, "txn.dat"))
	if err != nil {
		t.Fatal(err)
	}
	bad := append([]byte(nil), raw...)
	isBad := map[int]bool{}
	for _, i := range badRecords {
		isBad[i] = true
		if i == 10 {
			bad[i*skipRecLen+3] = 0xFA
		} else {
			bad[i*skipRecLen+22] = 0xAB // CUST_ID is COMP-3 at offset 22
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "skip.dat"), bad, 0o644); err != nil {
		t.Fatal(err)
	}
	for i, row := range expected {
		if !isBad[i] {
			kept = append(kept, row)
		}
	}
	return dir, bad, kept
}

func readSkipping(t *testing.T, dir, file string, opts map[string]any, ro ReadOptions) (*SkipLog, int, error) {
	t.Helper()
	src, conns := ebcdicSource(file, opts)
	conns.Connections["landing"] = contract.Connection{URL: "file://" + dir}
	src.Origin = dir
	s, err := Open(src, txnColumns, conns, nil, ro)
	if err != nil {
		return nil, 0, err
	}
	f, err := frame.Collect(s.Batches)
	n := 0
	if f != nil {
		n = f.NumRows()
	}
	return s.Skips, n, err
}

// By default the first bad record stops the run, named by its number.
func TestEBCDICSkipDefaultFailsNamingTheFirstBadRecord(t *testing.T) {
	dir, _, _ := skipFile(t)
	_, _, err := readSkipping(t, dir, "skip.dat", nil, ReadOptions{BatchRows: 64, Readers: 3})
	if err == nil || !strings.Contains(err.Error(), "record 11") {
		t.Fatalf("want a failure naming record 11, got %v", err)
	}
}

// With skipping on, only the bad records are dropped: every good row comes
// back in file order, on the fast flat path and on the RDW path alike, and the
// log holds the count and the first bad record.
func TestEBCDICSkipDropsOnlyTheBadRecords(t *testing.T) {
	dir, bad, kept := skipFile(t)
	var rdw []byte
	for i := 0; i < len(bad)/skipRecLen; i++ {
		var h [4]byte
		binary.BigEndian.PutUint16(h[:], skipRecLen+4)
		rdw = append(append(rdw, h[:]...), bad[i*skipRecLen:(i+1)*skipRecLen]...)
	}
	if err := os.WriteFile(filepath.Join(dir, "skip-rdw.dat"), rdw, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		file string
		opts map[string]any
	}{{"skip.dat", nil}, {"skip-rdw.dat", map[string]any{"record_format": "V"}}} {
		for _, ro := range []ReadOptions{{BatchRows: 64, Readers: 3}, {BatchRows: 7}, {}} {
			ro.Skip = &SkipLog{Max: 10}
			src, conns := ebcdicSource(c.file, c.opts)
			conns.Connections["landing"] = contract.Connection{URL: "file://" + dir}
			src.Origin = dir
			s, err := Open(src, txnColumns, conns, nil, ro)
			if err != nil {
				t.Fatal(err)
			}
			f, err := frame.Collect(s.Batches)
			if err != nil {
				t.Fatalf("%s batch %d: %v", c.file, ro.BatchRows, err)
			}
			checkTxn(t, f, kept)
			if s.Skips.Count() != int64(len(badRecords)) {
				t.Fatalf("%s: skipped %d, want %d", c.file, s.Skips.Count(), len(badRecords))
			}
			if first, why := s.Skips.First(); first != 11 || why == "" {
				t.Fatalf("%s: first %d %q, want record 11 with a reason", c.file, first, why)
			}
		}
	}
}

// A file with more bad records than the bound allows fails, naming the first.
func TestEBCDICSkipBoundFailsTheRun(t *testing.T) {
	dir, _, _ := skipFile(t)
	_, _, err := readSkipping(t, dir, "skip.dat", nil, ReadOptions{BatchRows: 64, Skip: &SkipLog{Max: 3}})
	if err == nil || !strings.Contains(err.Error(), "more than the 3 allowed") || !strings.Contains(err.Error(), "first: record 11") {
		t.Fatalf("count bound: %v", err)
	}
	// 4 of 300 records is 1.3 percent.
	_, _, err = readSkipping(t, dir, "skip.dat", nil, ReadOptions{BatchRows: 64, Skip: &SkipLog{MaxFraction: 0.01}})
	if err == nil || !strings.Contains(err.Error(), "4 of 300 records") {
		t.Fatalf("fraction bound: %v", err)
	}
	if _, n, err := readSkipping(t, dir, "skip.dat", nil, ReadOptions{BatchRows: 64, Skip: &SkipLog{MaxFraction: 0.02}}); err != nil || n != 296 {
		t.Fatalf("within the fraction: %d rows, %v", n, err)
	}
}

// A framing fault is not a bad record: skipping does not hide it.
func TestEBCDICSkipDoesNotHideAPartialRecord(t *testing.T) {
	dir, bad, _ := skipFile(t)
	if err := os.WriteFile(filepath.Join(dir, "skip-short.dat"), bad[:len(bad)-5], 0o644); err != nil {
		t.Fatal(err)
	}
	_, _, err := readSkipping(t, dir, "skip-short.dat", nil, ReadOptions{Skip: &SkipLog{Max: 10}})
	if err == nil || !strings.Contains(err.Error(), "partial record") {
		t.Fatalf("short file: %v", err)
	}
}

// The document still cannot ask for it: the PySpark engine has no such option.
func TestEBCDICSkipIsNotADocumentOption(t *testing.T) {
	dir, _, _ := skipFile(t)
	_, _, err := readSkipping(t, dir, "skip.dat", map[string]any{"on_record_error": "skip"}, ReadOptions{})
	if err == nil {
		t.Fatal("on_record_error=skip in a document was accepted")
	}
}
