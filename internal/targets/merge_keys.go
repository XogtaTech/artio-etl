package targets

import (
	"fmt"
	"iter"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	arrowmem "github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func indexOfField(f *frame.Frame, name string) int {
	for i, fl := range f.Fields {
		if fl.Name == name {
			return i
		}
	}
	return -1
}

// equalityFieldIDs resolves the merge keys to the table's own field IDs, which
// is what an equality delete is written against — names are a schema's current
// spelling, IDs are what survives a rename.
func equalityFieldIDs(tbl *icetable.Table, keys []string) ([]int, error) {
	schema := tbl.Schema()
	ids := make([]int, len(keys))
	for i, k := range keys {
		fld, ok := schema.FindFieldByName(k)
		if !ok {
			return nil, fmt.Errorf(
				"UNKNOWN_MERGE_KEY: %q is not a column of table %s", k, tbl.Identifier())
		}
		ids[i] = fld.ID
	}
	return ids, nil
}

// keyFilter builds the predicate matching every key the batch carries.
//
// A single-column key becomes one IN over the batch's distinct values: one
// predicate however many rows there are, which Iceberg prunes manifests and
// files with. A composite key becomes an OR of ANDs — one term per row —
// because there is no row-constructor IN in the expression grammar, and an IN
// per column would match the cross product rather than the rows. That OR is
// built as a balanced tree, not a chain: iceberg-go visits an expression
// recursively, and a chain of ten million terms is ten million frames deep.
// A day-one snapshot of ten million profiles overflowed the stack that way.
func keyFilter(f *frame.Frame, spec MergeSpec) (iceberg.BooleanExpression, error) {
	keys := spec.Keys
	if f.NumRows() == 0 {
		// Nothing to supersede. AlwaysFalse leaves the table untouched, where
		// AlwaysTrue would empty it.
		return iceberg.AlwaysFalse{}, nil
	}

	idx := make([]int, len(keys))
	for i, k := range keys {
		idx[i] = indexOfField(f, k)
	}

	var out iceberg.BooleanExpression
	if len(keys) == 1 {
		set, err := keySet(keys[0], f.Col(idx[0]))
		if err != nil {
			return nil, err
		}
		out = set
	} else {
		var terms []iceberg.BooleanExpression
		seen := make(map[string]bool, f.NumRows())
		for r := 0; r < f.NumRows(); r++ {
			var row iceberg.BooleanExpression
			sig := ""
			for i, ci := range idx {
				v := f.Col(ci).At(r)
				if v.Null {
					// A null key matches nothing under SQL semantics, so a row
					// carrying one supersedes nothing and must not widen the
					// filter. Skipping it here keeps that rule in one place.
					row = nil
					break
				}
				term, s, err := keyEqual(keys[i], v)
				if err != nil {
					return nil, err
				}
				sig += s + "|"
				if row == nil {
					row = term
				} else {
					row = iceberg.NewAnd(row, term)
				}
			}
			if row == nil || seen[sig] {
				continue
			}
			seen[sig] = true
			terms = append(terms, row)
		}
		out = orTree(terms)
	}
	if out == nil {
		return iceberg.AlwaysFalse{}, nil
	}
	// Scoped to the open row last, so it constrains every key term rather than
	// only the final one. Without it the filter matches a key's closed versions
	// too, and a copy-on-write merge overwrites the history it was supposed to
	// extend.
	if open := spec.openRow(); open != nil {
		out = iceberg.NewAnd(out, open)
	}
	return out, nil
}

// orTree joins terms with OR as a balanced tree, so its depth is logarithmic
// in the number of terms. nil for no terms.
func orTree(terms []iceberg.BooleanExpression) iceberg.BooleanExpression {
	switch len(terms) {
	case 0:
		return nil
	case 1:
		return terms[0]
	}
	mid := len(terms) / 2
	return iceberg.NewOr(orTree(terms[:mid]), orTree(terms[mid:]))
}

// keySet is the IN predicate over a single key column's distinct non-null
// values. Iceberg's IsIn is generic over its literal type, so the set is
// collected inside a type switch on the column's kind, exactly as keyEqual is.
func keySet(name string, col *frame.Column) (iceberg.BooleanExpression, error) {
	ref := iceberg.Reference(name)
	n := col.Len()
	first := -1
	for r := 0; r < n; r++ {
		if !col.At(r).Null {
			first = r
			break
		}
	}
	if first < 0 {
		return nil, nil
	}
	switch col.At(first).Kind {
	case frame.KindInt:
		seen := make(map[int64]struct{}, n)
		vals := make([]int64, 0, n)
		for r := 0; r < n; r++ {
			if v := col.At(r); !v.Null {
				if _, dup := seen[v.I]; !dup {
					seen[v.I] = struct{}{}
					vals = append(vals, v.I)
				}
			}
		}
		return iceberg.IsIn(ref, vals...), nil
	case frame.KindString:
		seen := make(map[string]struct{}, n)
		vals := make([]string, 0, n)
		for r := 0; r < n; r++ {
			if v := col.At(r); !v.Null {
				if _, dup := seen[v.S]; !dup {
					seen[v.S] = struct{}{}
					vals = append(vals, v.S)
				}
			}
		}
		return iceberg.IsIn(ref, vals...), nil
	case frame.KindBool:
		var t, fls bool
		for r := 0; r < n; r++ {
			if v := col.At(r); !v.Null {
				if v.B {
					t = true
				} else {
					fls = true
				}
			}
		}
		switch {
		case t && fls:
			return iceberg.IsIn(ref, true, false), nil
		case t:
			return iceberg.EqualTo(ref, true), nil
		default:
			return iceberg.EqualTo(ref, false), nil
		}
	default:
		return nil, fmt.Errorf(
			"UNSUPPORTED_MERGE_KEY: column %q is %s; a merge key is int, string or bool",
			name, col.At(first).Kind)
	}
}

// keyEqual builds the equality term for one key column of one row, and a
// signature that identifies the value so duplicate keys in a batch collapse to
// one term.
//
// Iceberg's EqualTo is generic over its literal types, so the predicate has to
// be built inside the type switch rather than from a value carried out of it.
//
// Only int, string and bool are accepted. A float key is refused for the reason
// the join's fast path refuses one — every NaN bit pattern compares alike — and
// date and timestamp are refused because the unit the frame stores them in
// (microseconds since epoch) has not been round-tripped against Iceberg's own
// date and timestamp literals here; a key that is silently a thousand times off
// would match nothing and supersede nothing. Both are additions waiting on a
// test, not exclusions on principle.
func keyEqual(name string, v frame.Value) (iceberg.BooleanExpression, string, error) {
	ref := iceberg.Reference(name)
	switch v.Kind {
	case frame.KindInt:
		return iceberg.EqualTo(ref, v.I), fmt.Sprintf("i:%d", v.I), nil
	case frame.KindString:
		return iceberg.EqualTo(ref, v.S), "s:" + v.S, nil
	case frame.KindBool:
		return iceberg.EqualTo(ref, v.B), fmt.Sprintf("b:%t", v.B), nil
	default:
		return nil, "", fmt.Errorf(
			"UNSUPPORTED_MERGE_KEY: column %q is %s; a merge key is int, string or bool",
			name, v.Kind)
	}
}

// frameRecord materialises a frame as one Arrow record, reusing the schema and
// column conversion the Parquet writer already defines so a merge and a landed
// file cannot disagree about a type or a null.
func frameRecord(f *frame.Frame) (arrow.Record, error) {
	return recordOf(f.Fields, f)
}

// mergeOnReadDeleteKeys is what the equality delete matches on.
//
// A historized merge adds the current flag, so only the open version is
// superseded. It has to be the flag rather than the end date: an equality
// delete matches values, and "the row whose effectiveTo is null" is not a value
// every reader agrees to match on. A historized table with only an end date can
// still merge — under copy-on-write, whose filter does express IS NULL.
func (s MergeSpec) mergeOnReadDeleteKeys() ([]string, error) {
	if s.Retention != RetainHistory {
		return s.Keys, nil
	}
	if s.History.CurrentFlag == "" {
		return nil, fmt.Errorf(
			"UNSUPPORTED_MERGE_ENCODING: a historized merge-on-read needs a currentFlag "+
				"column to isolate the open row; %q alone is expressible only under %q",
			s.History.EffectiveTo, EncodingCopyOnWrite)
	}
	return append(append([]string{}, s.Keys...), s.History.CurrentFlag), nil
}

// keyRecord materialises only the columns the delete matches on.
//
// The current flag is synthesised rather than read from the frame: the batch
// carries incoming rows, which have no opinion about the flag on the rows they
// supersede. What the delete needs is "the open one", which is the flag set
// true for every row.
func keyRecord(f *frame.Frame, spec MergeSpec, deleteKeys []string) (arrow.Record, error) {
	fields := make([]frame.Field, 0, len(deleteKeys))
	cols := make([]*frame.Column, 0, len(deleteKeys))
	for _, k := range deleteKeys {
		if spec.Retention == RetainHistory && k == spec.History.CurrentFlag {
			fld := frame.Field{Name: k, Kind: frame.KindBool}
			c := frame.NewColumnFor(fld, f.NumRows())
			for i := 0; i < f.NumRows(); i++ {
				c.Append(frame.Bool(true))
			}
			fields = append(fields, fld)
			cols = append(cols, c)
			continue
		}
		j := indexOfField(f, k)
		fields = append(fields, f.Fields[j])
		cols = append(cols, f.Col(j))
	}
	return recordOfColumns(fields, cols, f.NumRows())
}

func recordOf(fields []frame.Field, f *frame.Frame) (arrow.Record, error) {
	cols := make([]*frame.Column, len(fields))
	for i := range fields {
		cols[i] = f.Col(i)
	}
	return recordOfColumns(fields, cols, f.NumRows())
}

func errBuiltRows(built, want int) error {
	return fmt.Errorf("WRITE_FAILED: built %d rows from a frame of %d", built, want)
}

func recordOfColumns(fields []frame.Field, cols []*frame.Column, rows int) (arrow.Record, error) {
	schema := arrowSchemaOf(fields)
	bld := array.NewRecordBuilder(arrowmem.NewGoAllocator(), schema)
	defer bld.Release()
	for i := range fields {
		appendColumn(bld.Field(i), cols[i], fields[i].Kind)
	}
	rec := bld.NewRecord()
	if int(rec.NumRows()) != rows {
		rec.Release()
		return nil, fmt.Errorf(
			"WRITE_FAILED: built %d rows from a frame of %d", rec.NumRows(), rows)
	}
	return rec, nil
}

// oneBatch adapts a single record to the sequence the delete writer consumes.
func oneBatch(rec arrow.Record) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		yield(rec, nil)
	}
}
