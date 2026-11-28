package targets

import (
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	arrowmem "github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// writeBatchRows is how many rows one Arrow record carries on the way into a
// table. A frame of ten million rows is written as ten records built one at
// a time, so the write never holds the whole frame twice — once as the frame
// and once as Arrow — which is what pushed a day's SCD2 build past a pod's
// memory while the same run fitted a laptop's.
const writeBatchRows = 1 << 20

// frameBatches is a RecordReader over a frame: each Next builds the next
// batch from the frame's columns and releases the one before it.
type frameBatches struct {
	refs   atomic.Int64
	schema *arrow.Schema
	fields []frame.Field
	f      *frame.Frame
	rows   int
	at     int
	batch  int
	cur    arrow.RecordBatch
	err    error
}

func newFrameBatches(f *frame.Frame, batch int) *frameBatches {
	r := &frameBatches{
		schema: arrowSchemaOf(f.Fields),
		fields: f.Fields,
		f:      f,
		rows:   f.NumRows(),
		batch:  batch,
	}
	r.refs.Store(1)
	return r
}

func (r *frameBatches) Retain() { r.refs.Add(1) }
func (r *frameBatches) Release() {
	if r.refs.Add(-1) == 0 && r.cur != nil {
		r.cur.Release()
		r.cur = nil
	}
}

func (r *frameBatches) Schema() *arrow.Schema { return r.schema }
func (r *frameBatches) Err() error            { return r.err }

func (r *frameBatches) RecordBatch() arrow.RecordBatch { return r.cur }
func (r *frameBatches) Record() arrow.RecordBatch      { return r.cur }

func (r *frameBatches) Next() bool {
	if r.cur != nil {
		r.cur.Release()
		r.cur = nil
	}
	if r.err != nil || r.at >= r.rows {
		return false
	}
	n := r.batch
	if r.rows-r.at < n {
		n = r.rows - r.at
	}
	bld := array.NewRecordBuilder(arrowmem.NewGoAllocator(), r.schema)
	defer bld.Release()
	for i := range r.fields {
		appendColumnRange(bld.Field(i), r.f.Col(i), r.fields[i].Kind, r.at, r.at+n)
	}
	rec := bld.NewRecord()
	if int(rec.NumRows()) != n {
		rec.Release()
		r.err = errBuiltRows(int(rec.NumRows()), n)
		return false
	}
	r.cur = rec
	r.at += n
	return true
}
