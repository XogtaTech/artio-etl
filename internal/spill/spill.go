// Package spill writes rows to disk so an operator can work on more data than
// it is allowed to hold.
//
// Rows are grouped into numbered partitions, each its own file. That shape is
// what makes a hash join possible under a budget: if both sides are partitioned
// by the same hash of the join key, a row in left partition 3 can only ever
// match a row in right partition 3, so the join becomes N independent joins
// each small enough to fit.
//
// The encoding is `encoding/gob`, over rows of `frame.Value`. It round-trips
// every kind including `time.Time` without a hand-written codec, and a spilled
// join is already paying for disk — correctness first, at a layer whose
// interface does not change when the encoding does.
//
// That was a reasonable trade when frames were row-major too. It is not any
// more, and this is now the last row-oriented thing in the engine: a frame
// stores a fixed-width cell in 8 bytes, and spilling one materialises it back
// into the 80-byte form to write it. The measured consequence is in
// `docs/MEMORY.md` §5 — a small budget now makes a join cost *more* peak memory
// than leaving it alone, because encoding the rows costs more than the columns
// being protected. Writing columns instead, Arrow IPC or otherwise, is the fix;
// the Run/Reader interface does not change when it happens.
package spill

import (
	"bufio"
	"encoding/gob"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// Row is one spilled row and its position in the input it came from.
//
// The index is carried through disk so the join can put its output back in
// input order at the end. Without it a spilled join would return the same rows
// in a different order from the in-memory join, and "the answer changes when
// the input grows" is a worse failure than running out of memory: it is silent.
type Row struct {
	Index  int64
	Values []frame.Value
}

// bufferSize is per open partition file, so it is multiplied by the partition
// count. 64KiB keeps writes at a sensible size without making the buffers
// themselves a memory problem at a few hundred partitions.
const bufferSize = 64 << 10

// Run is a set of numbered partition files under one directory.
type Run struct {
	dir     string
	parts   int
	files   []*os.File
	writers []*bufio.Writer
	encs    []*gob.Encoder
	counts  []int64
	sealed  bool
}

// NewRun creates parts partition files under a fresh directory inside dir.
// An empty dir uses the OS temp location.
func NewRun(dir, name string, parts int) (*Run, error) {
	if parts <= 0 {
		return nil, fmt.Errorf("SPILL_INVALID: need at least one partition")
	}
	root, err := os.MkdirTemp(dir, "etlgo-spill-"+name+"-")
	if err != nil {
		return nil, fmt.Errorf("SPILL_FAILED: %w", err)
	}
	r := &Run{
		dir:     root,
		parts:   parts,
		files:   make([]*os.File, parts),
		writers: make([]*bufio.Writer, parts),
		encs:    make([]*gob.Encoder, parts),
		counts:  make([]int64, parts),
	}
	for i := 0; i < parts; i++ {
		f, err := os.Create(filepath.Join(root, fmt.Sprintf("p%04d.gob", i)))
		if err != nil {
			r.Close()
			return nil, fmt.Errorf("SPILL_FAILED: %w", err)
		}
		r.files[i] = f
		r.writers[i] = bufio.NewWriterSize(f, bufferSize)
		r.encs[i] = gob.NewEncoder(r.writers[i])
	}
	return r, nil
}

// Parts is the partition count.
func (r *Run) Parts() int { return r.parts }

// Count is how many rows were written to a partition.
func (r *Run) Count(part int) int64 { return r.counts[part] }

// Dir is where the partition files live, for diagnostics.
func (r *Run) Dir() string { return r.dir }

// Write appends a row to a partition.
func (r *Run) Write(part int, row Row) error {
	if r.sealed {
		return fmt.Errorf("SPILL_FAILED: run is sealed")
	}
	if part < 0 || part >= len(r.encs) {
		return fmt.Errorf("SPILL_FAILED: partition %d out of range", part)
	}
	if err := r.encs[part].Encode(&row); err != nil {
		return fmt.Errorf("SPILL_FAILED: %w", err)
	}
	r.counts[part]++
	return nil
}

// Seal flushes every buffer and closes the write handles so the partitions can
// be read back.
//
// Closing on seal rather than on Close is what keeps the partition count free
// to be chosen for memory instead of for file descriptors. A join holds three
// runs at once, so leaving writers open would put 3P files against a limit that
// is 256 by default on macOS, and the count would have to stay under about 80
// for reasons that have nothing to do with the budget. Readers reopen by path.
func (r *Run) Seal() error {
	if r.sealed {
		return nil
	}
	for i, w := range r.writers {
		if w == nil {
			continue
		}
		if err := w.Flush(); err != nil {
			return fmt.Errorf("SPILL_FAILED: %w", err)
		}
		if err := r.files[i].Sync(); err != nil {
			return fmt.Errorf("SPILL_FAILED: %w", err)
		}
		if err := r.files[i].Close(); err != nil {
			return fmt.Errorf("SPILL_FAILED: %w", err)
		}
		r.files[i] = nil
	}
	r.writers = nil
	r.encs = nil
	r.sealed = true
	return nil
}

// Close closes every file and removes the directory. It is safe to call twice,
// so a deferred Close after an explicit one is not an error.
func (r *Run) Close() error {
	for _, f := range r.files {
		if f != nil {
			f.Close()
		}
	}
	r.files = nil
	r.writers = nil
	r.encs = nil
	if r.dir == "" {
		return nil
	}
	dir := r.dir
	r.dir = ""
	return os.RemoveAll(dir)
}

// Load reads a whole partition into memory. This is the call that has to fit
// inside the budget, which is why the partition count is chosen from it.
func (r *Run) Load(part int) ([]Row, error) {
	rd, err := r.Reader(part)
	if err != nil {
		return nil, err
	}
	defer rd.Close()

	out := make([]Row, 0, r.counts[part])
	for {
		row, ok, err := rd.Next()
		if err != nil {
			return nil, err
		}
		if !ok {
			return out, nil
		}
		out = append(out, row)
	}
}

// Reader streams one partition back.
func (r *Run) Reader(part int) (*Reader, error) {
	if !r.sealed {
		return nil, fmt.Errorf("SPILL_FAILED: seal the run before reading it")
	}
	if part < 0 || part >= r.parts {
		return nil, fmt.Errorf("SPILL_FAILED: partition %d out of range", part)
	}
	f, err := os.Open(filepath.Join(r.dir, fmt.Sprintf("p%04d.gob", part)))
	if err != nil {
		return nil, fmt.Errorf("SPILL_FAILED: %w", err)
	}
	return &Reader{
		file: f,
		dec:  gob.NewDecoder(bufio.NewReaderSize(f, bufferSize)),
	}, nil
}

// Reader iterates one partition's rows in the order they were written.
type Reader struct {
	file *os.File
	dec  *gob.Decoder
}

// Next returns the next row, or ok=false at the end of the partition.
func (rd *Reader) Next() (Row, bool, error) {
	var row Row
	err := rd.dec.Decode(&row)
	if err == io.EOF {
		return Row{}, false, nil
	}
	if err != nil {
		return Row{}, false, fmt.Errorf("SPILL_FAILED: %w", err)
	}
	return row, true, nil
}

// Close releases the file.
func (rd *Reader) Close() error {
	if rd.file == nil {
		return nil
	}
	f := rd.file
	rd.file = nil
	return f.Close()
}
