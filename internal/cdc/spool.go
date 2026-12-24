package cdc

import (
	"hash/maphash"
	"iter"
	"runtime"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
	"github.com/xogtatech/artio-etl/internal/spill"
)

// Spool is the changes of one transaction on disk, for a transaction too large
// for its block's memory. It is still one transaction: it is applied in one
// commit, read back a partition of its keys at a time.
//
// The files are the spill files of a batch run (internal/spill): in their own
// directory under --spill-dir, readable by this user only, and removed when the
// transaction is applied or dropped. The next start removes what a killed
// process left (spill.Sweep).
type Spool struct {
	mem   Memory
	parts int
	rows  int // rows a partition gathers before it writes them
	src   Source
	runs  []spoolRun // one per shape of the table, in order
	n     int
	bytes int64
	held  []int64 // per partition, bytes gathered and not yet written
}

type spoolRun struct {
	schema *Schema
	run    *spill.Run
	buf    []frame.Value
}

// newSpool makes one of parts partitions for changes of about row bytes.
func newSpool(m Memory, parts int, row int64) *Spool {
	per := m.Batch / int64(2*parts)
	return &Spool{mem: m, parts: parts, rows: int(min(max(per/max(row, 1), 1), 4096)), held: make([]int64, parts)}
}

// Len is how many changes it holds.
func (s *Spool) Len() int { return s.n }

// What a row of a spool is: the change's operation, which of its four rows are
// there, and then Before, After and the old key. Key is After's, or for a delete
// Before's, unless they lack it.
const (
	hasBefore = 1 << iota
	hasAfter
	hasKey
	hasOldKey
)

func spoolFields(s *Schema) []frame.Field {
	out := []frame.Field{{Name: "op", Kind: frame.KindInt}, {Name: "has", Kind: frame.KindInt}}
	out = append(append(out, s.Fields...), s.Fields...)
	for range 2 { // key, old key
		for _, k := range s.Key {
			f := frame.Field{Name: k, Kind: frame.KindString}
			if i := s.FieldIndex(k); i >= 0 {
				f = s.Fields[i]
			}
			out = append(out, f)
		}
	}
	return out
}

func (s *Spool) add(c *Change, n int64) error { return s.addTo(0, c, n) }

func (s *Spool) addTo(part int, c *Change, n int64) error {
	if len(s.runs) == 0 || s.runs[len(s.runs)-1].schema != c.Schema {
		run, err := spill.NewRun(s.mem.Budget.Dir, "cdc", s.parts, spoolFields(c.Schema), s.rows)
		if err != nil {
			return err
		}
		if len(s.runs) == 0 {
			// Whatever drops the transaction, a reconnect in the middle of
			// it included, its files go.
			runtime.SetFinalizer(s, (*Spool).Close)
		}
		s.runs = append(s.runs, spoolRun{schema: c.Schema, run: run})
	}
	r := &s.runs[len(s.runs)-1]
	has := int64(0)
	r.buf = append(r.buf[:0], frame.Int(int64(c.Op)), frame.Value{})
	put := func(bit int64, row []frame.Value, fields func(i int) frame.Kind, width int) {
		if row != nil && len(row) == width {
			has |= bit
			r.buf = append(r.buf, row...)
			return
		}
		for i := range width {
			r.buf = append(r.buf, frame.NullOf(fields(i)))
		}
	}
	all := r.run.Fields()
	w, k := len(c.Schema.Fields), len(c.Schema.Key)
	put(hasBefore, c.Before, func(i int) frame.Kind { return all[2+i].Kind }, w)
	put(hasAfter, c.After, func(i int) frame.Kind { return all[2+i].Kind }, w)
	put(hasKey, c.Key, func(i int) frame.Kind { return all[2+2*w+i].Kind }, k)
	put(hasOldKey, c.OldKey, func(i int) frame.Kind { return all[2+2*w+i].Kind }, k)
	r.buf[1] = frame.Int(has)
	if err := r.run.AppendRow(part, r.buf, int64(s.n)); err != nil {
		return err
	}
	s.n++
	s.bytes += n
	// Rows are counted by the average seen when the spool began; ones much
	// wider than that are written sooner.
	if s.held[part] += n; s.held[part] >= s.mem.Batch/int64(s.parts) {
		s.held[part] = 0
		return r.run.Flush(part)
	}
	return nil
}

func (s *Spool) seal(src Source) error {
	s.src = src
	for _, r := range s.runs {
		if err := r.run.Seal(); err != nil {
			return err
		}
	}
	return nil
}

// Close removes the files.
func (s *Spool) Close() error {
	runtime.SetFinalizer(s, nil)
	var first error
	for _, r := range s.runs {
		if err := r.run.Close(); err != nil && first == nil {
			first = err
		}
	}
	s.runs = nil
	return first
}

// changes reads one partition back in the order it was written.
func (s *Spool) changes(part int) iter.Seq2[Change, error] {
	return func(yield func(Change, error) bool) {
		for _, r := range s.runs {
			rd, err := r.run.Reader(part)
			if err != nil {
				yield(Change{}, err)
				return
			}
			w, k := len(r.schema.Fields), len(r.schema.Key)
			var row []frame.Value
			for {
				f, _, ok, err := rd.Next()
				if err != nil {
					rd.Close()
					yield(Change{}, err)
					return
				}
				if !ok {
					break
				}
				for i := range f.NumRows() {
					row = f.RowInto(i, row)
					has := row[1].I
					cut := func(bit int64, at, n int) []frame.Value {
						if has&bit == 0 {
							return nil
						}
						return append(make([]frame.Value, 0, n), row[at:at+n]...)
					}
					c := Change{Op: Op(row[0].I), Schema: r.schema, Source: s.src, // #nosec G115 -- the operation this spool wrote
						Before: cut(hasBefore, 2, w), After: cut(hasAfter, 2+w, w),
						Key: cut(hasKey, 2+2*w, k), OldKey: cut(hasOldKey, 2+2*w+k, k)}
					c.Source.Table = r.schema.Table
					if !yield(c, nil) {
						rd.Close()
						return
					}
				}
			}
			rd.Close()
		}
	}
}

var spoolSeed = maphash.MakeSeed()

// maxSpoolParts bounds the open files of a split; each holds a 64 KiB write
// buffer and a gob encoder, so a small budget gets fewer.
const maxSpoolParts = 512

// Split divides the transaction by key, so that Collapse can take it a
// partition at a time. Every change of a key is in one partition, in order; an
// update that moved a row to another key is the old key's delete in its
// partition and the new key's update in its own. truncated says the
// transaction emptied the table, after which only what followed is kept.
func (s *Spool) Split() (out *Spool, truncated bool, err error) {
	parts := int(min(max(2*s.bytes/max(s.mem.Batch, 1)+1, 1), maxSpoolParts, max(s.mem.Budget.Allocated/(1<<20), 1)))
	fresh := func() *Spool { return newSpool(s.mem, parts, s.bytes/int64(max(s.n, 1))) }
	out = fresh()
	defer func() {
		if err != nil {
			_ = out.Close()
		}
	}()
	put := func(c *Change, key []frame.Value) error {
		sig, ok := KeySig(key)
		if !ok {
			return Errorf(ErrNullKey, "a %s of %s carries a null key", c.Op, c.Source.Table)
		}
		return out.addTo(int(maphash.String(spoolSeed, sig)%uint64(parts)), c, ChangeBytes(c)) // #nosec G115 -- the hash modulo parts is below parts
	}
	for c, cerr := range s.changes(0) {
		if cerr != nil {
			return out, false, cerr
		}
		if c.Op == Truncate {
			truncated = true
			if err := out.Close(); err != nil {
				return out, false, err
			}
			out = fresh()
			continue
		}
		if c.Op == Update && len(c.OldKey) > 0 {
			gone := Change{Op: Delete, Schema: c.Schema, Before: c.Before, Key: c.OldKey, Source: c.Source}
			if err := put(&gone, c.OldKey); err != nil {
				return out, false, err
			}
			c.OldKey = nil
		}
		if err := put(&c, c.Key); err != nil {
			return out, false, err
		}
	}
	return out, truncated, out.seal(s.src)
}

// Parts is how many partitions a split spool has.
func (s *Spool) Parts() int { return s.parts }

// Collapse is Collapse of one partition of a split spool. It holds the last row
// of each of the partition's keys, and is refused when those do not fit.
func (s *Spool) Collapse(part int) (*Collapsed, error) {
	c := newCollapser()
	held := int64(0)
	for ch, err := range s.changes(part) {
		if err != nil {
			return nil, err
		}
		if err := c.add(&ch); err != nil {
			return nil, err
		}
		if held += ChangeBytes(&ch); held < s.mem.Batch {
			continue
		}
		// Measured again now and then: most of what was read may have been
		// superseded since.
		held = 0
		live := int64(0)
		for i := range c.order {
			if c.live[i] {
				live += memory.SizeOfRow(c.order[i].Row) + memory.SizeOfRow(c.order[i].Key)
			}
		}
		if err := s.mem.Hold("one part of a transaction of "+ch.Source.Table, live, "Raise --memory"); err != nil {
			return nil, err
		}
	}
	return c.done(), nil
}
