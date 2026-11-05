package frame

import (
	"fmt"
	"strings"
)

// GenKind is which of Spark's row-expanding generators an expansion is.
// Whether it is the _outer form is a separate flag, because the two forms
// differ in one place only: a null or empty input.
type GenKind uint8

const (
	// GenExplode is explode: one row per array element, or per map entry.
	GenExplode GenKind = iota
	// GenPosExplode is posexplode: explode with the element's position first.
	GenPosExplode
	// GenInline is inline: one row per struct element of an array<struct>,
	// the struct's fields as the generated columns.
	GenInline
)

// TypeName spells a field's type the way Spark does in an error message.
func TypeName(f Field) string {
	switch f.Kind {
	case KindList:
		if f.Elem != nil {
			return "ARRAY<" + TypeName(*f.Elem) + ">"
		}
		return "ARRAY"
	case KindMap:
		if f.Elem != nil && len(f.Elem.Child) == 2 {
			return "MAP<" + TypeName(f.Elem.Child[0]) + ", " + TypeName(f.Elem.Child[1]) + ">"
		}
		return "MAP"
	case KindStruct:
		parts := make([]string, len(f.Child))
		for i, c := range f.Child {
			parts[i] = c.Name + ":" + TypeName(c)
		}
		return "STRUCT<" + strings.Join(parts, ", ") + ">"
	case KindInt:
		return "BIGINT"
	case KindFloat:
		return "DOUBLE"
	case KindBool:
		return "BOOLEAN"
	case KindString:
		return "STRING"
	case KindDate:
		return "DATE"
	case KindTimestamp:
		return "TIMESTAMP"
	case KindDecimal:
		return fmt.Sprintf("DECIMAL(%d,%d)", f.precision, f.scale)
	}
	return strings.ToUpper(f.Kind.String())
}

// GeneratedFields is the schema a generator produces over a column of type
// src, with names as the aliases when given (an empty slice means Spark's
// defaults: col, or key and value, or pos and col, or the struct's own field
// names).
//
// The errors are Spark's: an input that is not an array or a map (an array of
// structs for inline) is DATATYPE_MISMATCH, and an alias list of the wrong
// length is UDTF_ALIAS_NUMBER_MISMATCH.
func GeneratedFields(src Field, kind GenKind, names []string) ([]Field, error) {
	var out []Field
	fn := map[GenKind]string{GenExplode: "explode", GenPosExplode: "posexplode", GenInline: "inline"}[kind]
	switch kind {
	case GenInline:
		if src.Kind != KindList || src.Elem == nil || src.Elem.Kind != KindStruct {
			return nil, fmt.Errorf("DATATYPE_MISMATCH: %s needs an ARRAY<STRUCT> input, but %q has the type %s",
				fn, src.Name, TypeName(src))
		}
		out = append(out, src.Elem.Child...)
	default:
		switch {
		case src.Kind == KindList && src.Elem != nil:
			if kind == GenPosExplode {
				out = append(out, Field{Name: "pos", Kind: KindInt})
			}
			e := *src.Elem
			e.Name = "col"
			out = append(out, e)
		case src.Kind == KindMap && src.Elem != nil && len(src.Elem.Child) == 2:
			if kind == GenPosExplode {
				out = append(out, Field{Name: "pos", Kind: KindInt})
			}
			out = append(out, src.Elem.Child...)
		default:
			return nil, fmt.Errorf("DATATYPE_MISMATCH: %s needs an ARRAY or a MAP input, but %q has the type %s",
				fn, src.Name, TypeName(src))
		}
	}
	if len(names) > 0 {
		if len(names) != len(out) {
			return nil, fmt.Errorf("UDTF_ALIAS_NUMBER_MISMATCH: %s outputs %d column(s) but %d alias(es) were given",
				fn, len(out), len(names))
		}
		for i := range out {
			out[i].Name = names[i]
		}
	}
	return out, nil
}

// Generate is Spark's row-expanding generator over one column of f.
//
// The result holds the columns keep names, each repeated once per generated
// row of its input row, followed by the generated columns described by gen
// (from GeneratedFields). Rows come out in input order and, within an input
// row, element order. A null or empty input produces no rows; with outer it
// produces one row whose generated columns are null, position included.
//
// Nothing is built a cell at a time that has flat storage. The expansion is
// two index vectors — which input row each output row repeats, and which
// element of the input's child column it takes — and every column is one
// Gather of one of them: repeated columns by the first, generated columns by
// the second. The position column is the only one written directly, since
// there is no source column to gather it from.
func (f *Frame) Generate(src int, kind GenKind, outer bool, gen []Field, keep []int) (*Frame, error) {
	c := f.cols[src]
	n := f.NumRows()

	var elems []*Column // the child columns generated columns gather from
	switch {
	case kind == GenInline:
		if c.kind != KindList || c.child == nil || c.child.kind != KindStruct {
			if n == 0 && c.kind == KindList {
				break
			}
			return nil, fmt.Errorf("DATATYPE_MISMATCH: inline needs an ARRAY<STRUCT> input, but %q is a %s column",
				f.Fields[src].Name, c.kind)
		}
		elems = c.child.children
	case c.kind == KindList:
		elems = []*Column{c.child}
	case c.kind == KindMap:
		elems = c.children
	default:
		return nil, fmt.Errorf("DATATYPE_MISMATCH: explode needs an ARRAY or a MAP input, but %q is a %s column",
			f.Fields[src].Name, c.kind)
	}

	// Count first, so both index vectors are allocated once at their size.
	total := 0
	if n > 0 && (len(elems) > 0 || outer) {
		for r := 0; r < n; r++ {
			cnt := 0
			if !c.IsNull(r) {
				cnt = int(c.offsets[r+1] - c.offsets[r])
			}
			if cnt == 0 && outer {
				cnt = 1
			}
			total += cnt
		}
	}
	if f2, ok := f.generateContiguous(src, kind, outer, gen, keep, total); ok {
		return f2, nil
	}
	rowIdx := make([]int32, 0, total)
	elemIdx := make([]int32, 0, total)
	var pos []int64
	var posNull []bool
	if kind == GenPosExplode {
		pos = make([]int64, 0, total)
		posNull = make([]bool, 0, total)
	}
	if total > 0 {
		var structCol *Column
		if kind == GenInline {
			structCol = c.child
		}
		for r := 0; r < n; r++ {
			cnt := 0
			var start int32
			if !c.IsNull(r) {
				start = c.offsets[r]
				cnt = int(c.offsets[r+1] - start)
			}
			if cnt == 0 {
				if outer {
					rowIdx = append(rowIdx, int32(r))
					elemIdx = append(elemIdx, -1)
					if pos != nil {
						pos = append(pos, 0)
						posNull = append(posNull, true)
					}
				}
				continue
			}
			for j := 0; j < cnt; j++ {
				rowIdx = append(rowIdx, int32(r))
				e := start + int32(j)
				// A null struct element inline-expands to a row of nulls
				// (Spark does the same), which is a null gather index.
				if structCol != nil && structCol.IsNull(int(e)) {
					e = -1
				}
				elemIdx = append(elemIdx, e)
				if pos != nil {
					pos = append(pos, int64(j))
					posNull = append(posNull, false)
				}
			}
		}
	}

	// Output layout: keep..., then gen. The position column, when there is
	// one, is gen[0] and is built directly; the rest go through Gather.
	genGather := gen
	if kind == GenPosExplode {
		genGather = gen[1:]
	}
	if len(genGather) != len(elems) && total > 0 {
		return nil, fmt.Errorf("INTERNAL: a generator over %q produced %d columns, planned %d",
			f.Fields[src].Name, len(elems), len(genGather))
	}
	fields := make([]Field, 0, len(keep)+len(genGather))
	parts := make([][]GatherPart, 0, len(keep)+len(genGather))
	for _, k := range keep {
		fields = append(fields, f.Fields[k])
		parts = append(parts, []GatherPart{{Src: f.cols[k], Idx: rowIdx}})
	}
	for i, g := range genGather {
		fields = append(fields, g)
		var e *Column
		if i < len(elems) {
			e = elems[i]
		}
		if e == nil {
			// An empty frame never built its child; there is nothing to gather.
			parts = append(parts, []GatherPart{{Src: NewColumnFor(g, 0), Idx: elemIdx}})
			continue
		}
		parts = append(parts, []GatherPart{{Src: e, Idx: elemIdx}})
	}
	g := Gather(fields, parts, DefaultGatherWorkers())

	cols := make([]*Column, 0, len(keep)+len(gen))
	outFields := make([]Field, 0, len(keep)+len(gen))
	for i := range keep {
		cols = append(cols, g.cols[i])
		outFields = append(outFields, fields[i])
	}
	if kind == GenPosExplode {
		pc := NewColumnFor(gen[0], 0)
		pc.AppendFixed(pos, func(i int) bool { return posNull[i] })
		cols = append(cols, pc)
		outFields = append(outFields, gen[0])
	}
	for i := range genGather {
		cols = append(cols, g.cols[len(keep)+i])
		outFields = append(outFields, fields[len(keep)+i])
	}
	if len(cols) == 0 {
		return &Frame{Fields: outFields, n: total}, nil
	}
	out := &Frame{Fields: outFields, cols: cols, n: total}
	return out, nil
}

// generateContiguous is Generate for the common case: an explode (not outer)
// of a list of scalars. The elements of the non-null lists, in row order, are
// exactly the child column from the first row's first element to the last
// row's end (a null or empty cell has an empty run), so the generated column
// is a window of the child (no cell is copied, and a string element keeps
// pointing into the buffer it was decoded into) and only the repeated columns
// need an index vector. It reports false for every other shape, having
// changed nothing.
func (f *Frame) generateContiguous(src int, kind GenKind, outer bool, gen []Field, keep []int, total int) (*Frame, bool) {
	c := f.cols[src]
	n := f.NumRows()
	if kind != GenExplode || outer || c.kind != KindList || c.child == nil || len(gen) != 1 || n == 0 || total == 0 {
		return nil, false
	}
	child := c.child
	switch child.kind {
	case KindList, KindStruct, KindMap:
		return nil, false
	}
	if !child.Uniform() || child.kind != gen[0].Kind || child.scale != gen[0].scale || len(c.offsets) < n+1 {
		return nil, false
	}
	if child.kind == KindString {
		if len(child.text) != child.n {
			return nil, false
		}
	} else if len(child.fixed) != child.n {
		return nil, false
	}
	first, last := int(c.offsets[0]), int(c.offsets[n])
	if last-first != total || last > child.n {
		return nil, false
	}
	rowIdx := make([]int32, 0, total)
	for r := 0; r < n; r++ {
		if c.IsNull(r) {
			continue
		}
		for j := c.offsets[r]; j < c.offsets[r+1]; j++ {
			rowIdx = append(rowIdx, int32(r))
		}
	}
	if len(rowIdx) != total {
		return nil, false
	}
	fields := make([]Field, 0, len(keep)+1)
	cols := make([]*Column, 0, len(keep)+1)
	if len(keep) > 0 {
		kf := make([]Field, len(keep))
		parts := make([][]GatherPart, len(keep))
		for i, k := range keep {
			kf[i] = f.Fields[k]
			parts[i] = []GatherPart{{Src: f.cols[k], Idx: rowIdx}}
		}
		g := Gather(kf, parts, DefaultGatherWorkers())
		fields = append(fields, kf...)
		cols = append(cols, g.cols...)
	}
	fields = append(fields, gen[0])
	cols = append(cols, child.slice(first, last))
	return &Frame{Fields: fields, cols: cols, n: total}, true
}
