// Package spill writes frames to disk so an operator can work on more data than
// it is allowed to hold.
//
// Rows are grouped into numbered partitions, each its own file. That shape is
// what makes a hash join possible under a budget: if both sides are partitioned
// by the same hash of the join key, a row in left partition 3 can only ever
// match a row in right partition 3, so the join becomes N independent joins
// each small enough to fit.
//
// # Batches of columns, not rows
//
// A partition file is a sequence of batches, and a batch is columnar: the row
// indices as one array, then each column's storage as it sits in memory — a
// typed array, a null bitmap, and the string contents where there are any.
//
// The first version of this wrote one `frame.Value` per cell. That was a
// reasonable trade when frames were row-major too, and a bad one afterwards: a
// frame stores a fixed-width cell in 8 bytes, so spilling meant materialising
// every cell back into the 80-byte union to encode it. The measured result was
// a budget that made a join cost *more* peak memory than leaving it alone,
// because the encoder outweighed the frame it was protecting. Writing the
// arrays as they stand removes that entirely, and removes the per-cell type tag
// with it.
//
// The encoding is `encoding/gob`, which handles the arrays without a
// hand-written codec. It is not the densest choice — Arrow IPC would be — but
// the cost that mattered was materialising rows, not the bytes on the wire, and
// the Run/Reader interface does not change if that is revisited.
//
// # Batch size is memory
//
// Every open partition accumulates a batch before writing it, so the batch size
// multiplied by the partition count is memory the join is holding on top of its
// hash table. The caller chooses it from the budget for that reason rather than
// this package picking a constant it cannot justify.
//
// # Encrypted
//
// The rows can be values that a reveal has just opened. Every file is encrypted
// under a key that is only in memory: see seal.go.
package spill

import (
	"bufio"
	"crypto/cipher"
	"encoding/gob"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// Batch is one written group of rows, held as columns.
//
// Index carries each row's position in the input it came from. It goes through
// disk so the join can put its output back in input order at the end. Without
// it a spilled join would return the same rows in a different order from the
// in-memory join, and "the answer changes when the input grows" is a worse
// failure than running out of memory: it is silent.
type Batch struct {
	Index []int64
	Cols  []frame.ColumnData
}

// bufferSize is what a partition that is read back reads ahead.
const bufferSize = 64 << 10

// pending is a partition's unwritten batch.
type pending struct {
	f     *frame.Frame
	index []int64
}

// Run is a set of numbered partition files under one directory.
type Run struct {
	dir     string
	parts   int
	fields  []frame.Field
	batch   int
	files   []*os.File
	seal    cipher.AEAD
	writers []*sealer
	encs    []*gob.Encoder
	pend    []*pending
	counts  []int64
	sealed  bool
	lock    *os.File // held until Close; see Sweep
}

// NewRun creates parts partition files under a fresh directory inside dir,
// holding rows of the given schema and writing them out every batch rows. An
// empty dir uses the OS temp location.
func NewRun(dir, name string, parts int, fields []frame.Field, batch int) (*Run, error) {
	if parts <= 0 {
		return nil, fmt.Errorf("SPILL_INVALID: need at least one partition")
	}
	if batch <= 0 {
		return nil, fmt.Errorf("SPILL_INVALID: need at least one row per batch")
	}
	root, err := os.MkdirTemp(dir, dirPrefix+name+"-")
	if err != nil {
		return nil, fmt.Errorf("SPILL_FAILED: %w", err)
	}
	lock, err := holdLock(root)
	if err != nil {
		_ = os.RemoveAll(root)
		return nil, fmt.Errorf("SPILL_FAILED: %w", err)
	}
	seal, err := newSeal()
	if err != nil {
		_ = lock.Close()
		_ = os.RemoveAll(root)
		return nil, fmt.Errorf("SPILL_FAILED: %w", err)
	}
	r := &Run{
		dir: root, lock: lock, seal: seal, parts: parts, fields: fields, batch: batch,
		files:   make([]*os.File, parts),
		writers: make([]*sealer, parts),
		encs:    make([]*gob.Encoder, parts),
		pend:    make([]*pending, parts),
		counts:  make([]int64, parts),
	}
	for i := 0; i < parts; i++ {
		// 0600, not os.Create's 0666-before-umask, though what is in them is
		// encrypted.
		//
		// The 0700 directory above already keeps other users out, and this
		// makes the files safe on their own rather than safe because of where
		// they happen to sit. That matters when the spill directory is not the
		// OS temp dir: --spill-dir points a run at whatever an operator gives
		// it, and on a shared volume the parent's mode is theirs to set, not
		// ours.
		f, err := os.OpenFile(filepath.Join(root, fmt.Sprintf("p%04d.gob", i)), // #nosec G304 -- a fixed p%04d.gob name inside the run's own fresh spill directory under the operator's --spill-dir
			os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			r.Close()
			return nil, fmt.Errorf("SPILL_FAILED: %w", err)
		}
		r.files[i] = f
		r.writers[i] = newSealer(f, seal, i)
		r.encs[i] = gob.NewEncoder(r.writers[i])
		r.pend[i] = &pending{f: frame.NewSized(fields, batch)}
	}
	return r, nil
}

// Parts is the partition count.
func (r *Run) Parts() int { return r.parts }

// Count is how many rows were written to a partition.
func (r *Run) Count(part int) int64 { return r.counts[part] }

// Dir is where the partition files live, for diagnostics.
func (r *Run) Dir() string { return r.dir }

// Fields is the schema every partition holds.
func (r *Run) Fields() []frame.Field { return r.fields }

func (r *Run) check(part int) error {
	if r.sealed {
		return fmt.Errorf("SPILL_FAILED: run is sealed")
	}
	if part < 0 || part >= r.parts {
		return fmt.Errorf("SPILL_FAILED: partition %d out of range", part)
	}
	return nil
}

// AppendCells copies row `row` of src into the partition's columns starting at
// column `at`, taking every column of src or the ones named in cols. It mirrors
// frame.AppendCells, and exists so a caller assembles a spilled row cell by
// cell without a Value ever being built.
func (r *Run) AppendCells(part, at int, src *frame.Frame, row int, cols []int) {
	r.pend[part].f.AppendCells(at, src, row, cols)
}

// AppendNulls fills count columns from `at` with typed nulls, which is what
// pads the unmatched side of an outer join.
func (r *Run) AppendNulls(part, at, count int) {
	r.pend[part].f.AppendNulls(at, count)
}

// Commit closes the row being assembled, recording the input position it came
// from. It writes the batch out once enough rows have accumulated.
//
// The count is incremented only once the row has either joined its batch or
// been flushed successfully — a failed flush must not leave Count claiming
// rows reached disk that did not.
func (r *Run) Commit(part int, index int64) error {
	if err := r.check(part); err != nil {
		return err
	}
	p := r.pend[part]
	p.index = append(p.index, index)
	if len(p.index) >= r.batch {
		if err := r.flush(part); err != nil {
			return err
		}
	}
	r.counts[part]++
	return nil
}

// Append writes a whole row of src, for the common case where the spilled
// schema is the source's own.
func (r *Run) Append(part int, src *frame.Frame, row int, index int64) error {
	if err := r.check(part); err != nil {
		return err
	}
	r.AppendCells(part, 0, src, row, nil)
	return r.Commit(part, index)
}

// AppendBatch writes every row of f, with index[i] as row i's input position.
// The rows join the partition's pending batch in bulk, so a join that has
// already gathered its output as a frame does not hand it over cell by cell.
func (r *Run) AppendBatch(part int, f *frame.Frame, index []int64) error {
	if err := r.check(part); err != nil {
		return err
	}
	if f.NumRows() != len(index) {
		return fmt.Errorf("SPILL_FAILED: partition %d given %d rows and %d indexes",
			part, f.NumRows(), len(index))
	}
	p := r.pend[part]
	p.f.AppendFrame(f)
	p.index = append(p.index, index...)
	n := int64(len(index))
	if len(p.index) >= r.batch {
		if err := r.flush(part); err != nil {
			return err
		}
	}
	r.counts[part] += n
	return nil
}

// AppendRow adds one row given as values.
func (r *Run) AppendRow(part int, row []frame.Value, index int64) error {
	if err := r.check(part); err != nil {
		return err
	}
	if err := r.pend[part].f.Append(row); err != nil {
		return fmt.Errorf("SPILL_FAILED: %w", err)
	}
	return r.Commit(part, index)
}

// Flush writes what a partition has gathered, for a caller that counts bytes
// where the run counts rows.
func (r *Run) Flush(part int) error {
	if err := r.check(part); err != nil {
		return err
	}
	return r.flush(part)
}

// flush writes the accumulated batch and starts a fresh one.
func (r *Run) flush(part int) error {
	p := r.pend[part]
	if len(p.index) == 0 {
		return nil
	}
	// One row per committed index, in every column.
	//
	// Consistent() is the check that matters and NumRows() is not enough on its
	// own: a row count is read from the first column, so a caller that filled
	// that one and left the rest short would pass it while producing a batch
	// that pairs the wrong cells together. Both are cheap once per batch.
	if !p.f.Consistent() {
		return fmt.Errorf(
			"SPILL_FAILED: partition %d has a partly-filled row; every column must be appended to before Commit",
			part)
	}
	if got := p.f.NumRows(); got != len(p.index) {
		return fmt.Errorf(
			"SPILL_FAILED: partition %d committed %d rows but its columns hold %d",
			part, len(p.index), got)
	}
	if err := r.encs[part].Encode(&Batch{Index: p.index, Cols: p.f.Data()}); err != nil {
		return fmt.Errorf("SPILL_FAILED: %w", err)
	}
	// Encode is synchronous, so the batch is on its way out before either of
	// these is reused.
	p.index = p.index[:0]
	p.f = frame.NewSized(r.fields, r.batch)
	return nil
}

// Seal flushes every partition and closes the write handles so the partitions
// can be read back.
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
	// Every handle is closed whatever happens, and the first error is the one
	// reported. Returning early once left later partitions' files open — FDs
	// leaked until Close, and a caller that kept writing after Seal's error
	// would be committing into closed files.
	var first error
	for i := range r.writers {
		if r.writers[i] == nil || r.files[i] == nil {
			continue
		}
		if err := r.flush(i); err != nil && first == nil {
			first = err
		}
		if err := r.writers[i].Close(); err != nil && first == nil {
			first = fmt.Errorf("SPILL_FAILED: %w", err)
		}
		if err := r.files[i].Sync(); err != nil && first == nil {
			first = fmt.Errorf("SPILL_FAILED: %w", err)
		}
		if err := r.files[i].Close(); err != nil && first == nil {
			first = fmt.Errorf("SPILL_FAILED: %w", err)
		}
		r.files[i] = nil
	}
	if first != nil {
		return first
	}
	r.writers = nil
	r.encs = nil
	r.pend = nil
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
	r.pend = nil
	if r.dir == "" {
		return nil
	}
	dir := r.dir
	r.dir = ""
	err := os.RemoveAll(dir)
	if r.lock != nil {
		_ = r.lock.Close() // after the files: until then the directory is ours
		r.lock = nil
	}
	return err
}

// Load reads a whole partition into one frame, with the input position of each
// row alongside. This is the call that has to fit inside the budget, which is
// why the partition count is chosen from it.
func (r *Run) Load(part int) (*frame.Frame, []int64, error) {
	rd, err := r.Reader(part)
	if err != nil {
		return nil, nil, err
	}
	defer rd.Close()

	out := frame.NewSized(r.fields, int(r.counts[part]))
	index := make([]int64, 0, r.counts[part])
	for {
		batch, idx, ok, err := rd.Next()
		if err != nil {
			return nil, nil, err
		}
		if !ok {
			return out, index, nil
		}
		for i := 0; i < batch.NumRows(); i++ {
			out.AppendCells(0, batch, i, nil)
		}
		index = append(index, idx...)
	}
}

// Reader streams one partition back, a batch at a time.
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
		file:   f,
		dec:    gob.NewDecoder(newOpener(bufio.NewReaderSize(f, bufferSize), r.seal, part)),
		fields: r.fields,
	}, nil
}

// Reader iterates one partition's batches in the order they were written.
type Reader struct {
	file   *os.File
	dec    *gob.Decoder
	fields []frame.Field
}

// Next returns the next batch as a frame and the input position of each of its
// rows, or ok=false at the end of the partition.
//
// The frame is freshly built per batch, so unlike a reused row buffer it is the
// caller's to keep.
func (rd *Reader) Next() (*frame.Frame, []int64, bool, error) {
	var b Batch
	err := rd.dec.Decode(&b)
	if err == io.EOF {
		return nil, nil, false, nil
	}
	if err != nil {
		return nil, nil, false, fmt.Errorf("SPILL_FAILED: %w", err)
	}
	f, err := frame.FromData(rd.fields, b.Cols)
	if err != nil {
		return nil, nil, false, fmt.Errorf("SPILL_FAILED: %w", err)
	}
	if f.NumRows() != len(b.Index) {
		return nil, nil, false, fmt.Errorf(
			"SPILL_FAILED: batch holds %d rows against %d positions", f.NumRows(), len(b.Index))
	}
	return f, b.Index, true, nil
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
