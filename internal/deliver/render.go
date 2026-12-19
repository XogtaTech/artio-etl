package deliver

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"io"
	"strings"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/targets"
)

// encoder turns frames into a file's bytes.
type encoder interface {
	write(f *frame.Frame) error
	// close flushes what is buffered; it does not close the file.
	close() error
}

// countingWriter counts the bytes that reach the file.
type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

const fileBuffer = 1 << 20

// csvEncoder writes RFC 4180: a header row of the block's column names, CRLF
// line ends, fields quoted when they hold a comma, a quote or a line break.
// A null is an empty field, as in the csv target.
type csvEncoder struct {
	buf *bufio.Writer
	csv *csv.Writer
	row []string
}

func newCSV(w io.Writer, fields []frame.Field) (*csvEncoder, error) {
	e := &csvEncoder{buf: bufio.NewWriterSize(w, fileBuffer), row: make([]string, len(fields))}
	e.csv = csv.NewWriter(e.buf)
	e.csv.UseCRLF = true
	for i, f := range fields {
		e.row[i] = f.Name
	}
	if err := e.csv.Write(e.row); err != nil {
		return nil, failed("writing the csv header failed")
	}
	return e, nil
}

func (e *csvEncoder) write(f *frame.Frame) error {
	for _, row := range f.Rows() {
		for i := range row {
			e.row[i] = row[i].String()
		}
		if err := e.csv.Write(e.row); err != nil {
			return failed("writing the csv file failed")
		}
	}
	return nil
}

func (e *csvEncoder) close() error {
	e.csv.Flush()
	if e.csv.Error() != nil {
		return failed("writing the csv file failed")
	}
	if err := e.buf.Flush(); err != nil {
		return failed("writing the csv file failed: %v", err)
	}
	return nil
}

// fixedEncoder writes one record per row, each column left-aligned and
// padded with spaces to its declared width in bytes, records ended by a
// line feed. A null is all spaces. A value longer than its width fails the
// delivery: a fixed-width reader would take the truncated value as the
// whole one, so it is never cut.
type fixedEncoder struct {
	buf    *bufio.Writer
	widths []int
	names  []string
	line   []byte
	rows   int64
}

func newFixed(w io.Writer, fields []frame.Field, widths map[string]int) (*fixedEncoder, error) {
	e := &fixedEncoder{buf: bufio.NewWriterSize(w, fileBuffer), widths: make([]int, len(fields)), names: make([]string, len(fields))}
	total := 0
	for i, f := range fields {
		wd, ok := widths[f.Name]
		if !ok {
			return nil, refused("the fixed-width file declares no width for %q", f.Name)
		}
		e.widths[i], e.names[i] = wd, f.Name
		total += wd
	}
	if len(widths) != len(fields) {
		for n := range widths {
			found := false
			for _, f := range fields {
				found = found || f.Name == n
			}
			if !found {
				return nil, refused("the fixed-width file declares a width for %q, which the block does not have", n)
			}
		}
	}
	e.line = make([]byte, 0, total+1)
	return e, nil
}

// record renders one row into e.line.
func (e *fixedEncoder) record(row []frame.Value) error {
	e.rows++
	e.line = e.line[:0]
	for i, v := range row {
		s := ""
		if !v.Null {
			s = v.String()
		}
		w := e.widths[i]
		if len(s) > w {
			// The length, never the value.
			return refused("row %d: the value of %q is %d bytes, wider than its fixed width of %d; values are never truncated",
				e.rows, e.names[i], len(s), w)
		}
		if strings.ContainsAny(s, "\r\n") {
			return refused("row %d: the value of %q holds a line break, which would split the record", e.rows, e.names[i])
		}
		e.line = append(e.line, s...)
		for pad := w - len(s); pad > 0; pad-- {
			e.line = append(e.line, ' ')
		}
	}
	e.line = append(e.line, '\n')
	return nil
}

func (e *fixedEncoder) write(f *frame.Frame) error {
	for _, row := range f.Rows() {
		if err := e.record(row); err != nil {
			return err
		}
		if _, err := e.buf.Write(e.line); err != nil {
			return failed("writing the fixed-width file failed: %v", err)
		}
	}
	return nil
}

func (e *fixedEncoder) close() error {
	if err := e.buf.Flush(); err != nil {
		return failed("writing the fixed-width file failed: %v", err)
	}
	return nil
}

// parquetEncoder is the Parquet target's writer over the staged file. Its
// close finishes the file and closes it, so the file's own close (with its
// sync) runs inside.
type parquetEncoder struct {
	w *targets.Writer
}

func (e *parquetEncoder) write(f *frame.Frame) error {
	if err := e.w.Write(f); err != nil {
		return failed("writing the parquet file failed: %v", err)
	}
	return nil
}

func (e *parquetEncoder) close() error {
	if _, err := e.w.Close(); err != nil {
		return failed("writing the parquet file failed: %v", err)
	}
	return nil
}

// jsonRow renders a row as the jsonl target renders a line: an object of
// the block's columns.
func jsonRow(names []string, row []frame.Value) ([]byte, error) {
	obj := make(map[string]any, len(row))
	for i, v := range row {
		obj[names[i]] = targets.JSONValue(v)
	}
	return json.Marshal(obj)
}

// sqlValue is a cell as a database driver takes it. A decimal goes as its
// exact text, which every database reads into a numeric column without
// rounding; a container as its JSON text.
func sqlValue(v frame.Value) any {
	if v.Null {
		return nil
	}
	switch v.Kind {
	case frame.KindInt:
		return v.I
	case frame.KindFloat:
		return v.F
	case frame.KindBool:
		return v.B
	case frame.KindDate, frame.KindTimestamp:
		return v.T.UTC()
	case frame.KindList, frame.KindMap, frame.KindStruct:
		b, err := json.Marshal(targets.JSONValue(v))
		if err != nil {
			return v.String()
		}
		return string(b)
	case frame.KindString:
		return v.S
	default:
		return v.String()
	}
}
