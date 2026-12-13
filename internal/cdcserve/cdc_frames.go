package cdcserve

import (
	"fmt"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

func metaFields() []frame.Field {
	return []frame.Field{
		{Name: CDCOp, Kind: frame.KindString},
		{Name: CDCSeq, Kind: frame.KindInt},
		{Name: CDCTs, Kind: frame.KindTimestamp},
	}
}

func contractType(f frame.Field) string {
	if f.Kind == frame.KindDecimal {
		return fmt.Sprintf("decimal(%d,%d)", f.Precision(), f.Scale())
	}
	return f.Kind.String()
}

// withMeta appends the change columns to a frame of rows, every row the same.
func withMeta(f *frame.Frame, fields []frame.Field, _ []int, op string, seq int64, ts time.Time) *frame.Frame {
	all := append(append([]frame.Field(nil), fields...), metaFields()...)
	out := frame.NewSized(all, f.NumRows())
	row := make([]frame.Value, len(all))
	n := len(fields)
	for r := 0; r < f.NumRows(); r++ {
		for c := 0; c < n; c++ {
			row[c] = f.Col(c).At(r)
		}
		row[n], row[n+1], row[n+2] = frame.Str(op), frame.Int(seq), frame.Time(ts)
		_ = out.Append(row)
	}
	return out
}

// changesFrame lays a batch's final rows out in the batch's schema with the
// change columns appended. A row written under an older shape of the table is
// read by column name, so a batch that straddles an ALTER is still one frame.
func changesFrame(s *cdc.Schema, finals []cdc.Final) *frame.Frame {
	all := append(append([]frame.Field(nil), s.Fields...), metaFields()...)
	out := frame.NewSized(all, len(finals))
	n := len(s.Fields)
	row := make([]frame.Value, len(all))
	for _, f := range finals {
		src := f.Row
		if f.Schema != nil && f.Schema != s && f.Schema.Version != s.Version {
			src = make([]frame.Value, n)
			for i, fl := range s.Fields {
				if j := f.Schema.FieldIndex(fl.Name); j >= 0 {
					src[i] = f.Row[j]
				} else {
					src[i] = frame.NullOf(fl.Kind)
				}
			}
		}
		copy(row, src)
		op := "I"
		switch f.Op {
		case cdc.Update:
			op = "U"
		case cdc.Delete:
			op = "D"
		}
		seq := int64(0)
		if q, ok := f.Source.Position.(cdc.Sequenced); ok {
			seq = q.Sequence()
		}
		row[n], row[n+1], row[n+2] = frame.Str(op), frame.Int(seq), frame.Time(f.Source.CommitTime.UTC())
		_ = out.Append(row)
	}
	return out
}
