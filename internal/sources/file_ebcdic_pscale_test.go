package sources

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// A PICTURE with P scaling. Leading P (PIC PPP9(2) holds 0.00042 for a
// stored 42) made mainframeconv's schema decimal(2,5); the record path's
// writer panicked inside arrow-go on it and the declared decimal(5,5) had
// nothing legal to match. Trailing P (PIC 9(2)PPP holds 42000) was already
// right. Both framings run: fixed records take the column path, RDW records
// the record path.
func TestEBCDICFileSourceDecodesPScaling(t *testing.T) {
	const cb = `       01  PS-REC.
           05  PS-UP     PIC 9(2)PPP.
           05  PS-DOWN   PIC PPP9(2).
           05  PS-DNS    PIC SVPPP9(3) COMP-3.
`
	recs := [][]byte{
		{0xF4, 0xF2, 0xF4, 0xF2, 0x12, 0x3D}, // 42000, 0.00042, -0.000123
		{0xF0, 0xF7, 0xF0, 0xF3, 0x98, 0x7C}, // 7000, 0.00003, 0.000987
	}
	want := [][]string{{"42000", "0.00042", "-0.000123", "0.000420"}, {"7000", "0.00003", "0.000987", "0.000030"}}
	cols := []contract.Column{
		{Name: "PS_UP", Type: "bigint"}, {Name: "PS_DOWN", Type: "decimal(5,5)"},
		{Name: "PS_DNS", Type: "decimal(6,6)"},
		// The same field declared wider, so the value is rescaled, not copied.
		{Name: "PS_DOWN", Type: "decimal(9,6)"},
	}
	var fixed, rdw []byte
	for _, r := range recs {
		fixed = append(fixed, r...)
		hdr := make([]byte, 4)
		binary.BigEndian.PutUint16(hdr, uint16(len(r)+4))
		rdw = append(append(rdw, hdr...), r...)
	}
	dir := t.TempDir()
	for name, b := range map[string][]byte{"ps.cpy": []byte(cb), "fixed.dat": fixed, "rdw.dat": rdw} {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		file string
		opts map[string]any
	}{{"fixed.dat", nil}, {"rdw.dat", map[string]any{"record_format": "V"}}} {
		src := contract.Source{Kind: "file", Connection: "landing", Format: "ebcdic", Path: c.file,
			FileLayout: &contract.FileLayout{Kind: "copybook", Ref: "ps.cpy"}, Options: c.opts, Origin: dir}
		conns := &contract.Connections{Connections: map[string]contract.Connection{"landing": {URL: "file://" + dir}}}
		s, err := Open(src, cols, conns, nil, ReadOptions{})
		if err != nil {
			t.Fatalf("%s: %v", c.file, err)
		}
		f, err := frame.Collect(s.Batches)
		if err != nil {
			t.Fatalf("%s: %v", c.file, err)
		}
		if f.NumRows() != len(want) {
			t.Fatalf("%s: %d rows", c.file, f.NumRows())
		}
		for r := range want {
			for col := range cols {
				if got := f.At(r, col).String(); got != want[r][col] {
					t.Errorf("%s row %d %s (%s) = %s, want %s", c.file, r, cols[col].Name, cols[col].Type, got, want[r][col])
				}
			}
		}
	}
}
