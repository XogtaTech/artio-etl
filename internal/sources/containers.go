package sources

// Container columns — lists, structs and maps — through the Arrow read path.
//
// A container cell is not readable one cell at a time the way a scalar is:
// its value lives in child storage behind offsets, so conversion runs
// column-wise. The work mirrors Arrow's own layout almost one-to-one — same
// offsets, same flat element run, nulls in the same bitmaps — which is the
// payoff of choosing Arrow's representation for the frame's containers.

import (
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// isContainerArrow reports whether an Arrow type converts column-wise rather
// than cell by cell.
func isContainerArrow(t arrow.DataType) bool {
	switch t.ID() {
	case arrow.LIST, arrow.STRUCT, arrow.MAP:
		return true
	}
	return false
}

// fieldFromArrow builds a frame field from an Arrow type, recursing into
// element and child types so list<struct<...>> and map<string, ...> declare
// themselves fully. Scalar leaves map through kindFromArrow as before.
func fieldFromArrow(name string, dt arrow.DataType) frame.Field {
	if name == "" {
		name = "$" // nested positions often have no name of their own
	}
	switch t := dt.(type) {
	case *arrow.ListType:
		elem := fieldFromArrow("element", t.Elem())
		return frame.Field{Name: name, Kind: frame.KindList, Elem: &elem}
	case *arrow.MapType:
		key := fieldFromArrow("key", t.KeyType())
		val := fieldFromArrow("value", t.ItemType())
		return frame.Field{Name: name, Kind: frame.KindMap, Elem: &frame.Field{
			Kind:  frame.KindStruct,
			Child: []frame.Field{key, val},
		}}
	case *arrow.StructType:
		var children []frame.Field
		for _, af := range t.Fields() {
			children = append(children, fieldFromArrow(af.Name, af.Type))
		}
		return frame.Field{Name: name, Kind: frame.KindStruct, Child: children}
	default:
		return frame.Field{Name: name, Kind: kindFromArrow(dt)}
	}
}

// fillColumn converts one Arrow array into the frame column declared by f,
// handling scalars per cell and containers per column.
//
// Containers convert through temporary child columns built recursively: a
// list's elements land in one child run, a struct's fields in aligned child
// columns, a map's keys and values in twin children — then each cell reads
// back through the ordinary builder calls, which deep-copy into the
// destination's own storage.
func fillColumn(c *frame.Column, arr arrow.Array, f frame.Field) error {
	n := arr.Len()
	switch va := arr.(type) {

	case *array.List:
		elemF := frame.Field{Kind: frame.KindString}
		if f.Elem != nil {
			elemF = *f.Elem
		}
		child := frame.NewColumnFor(elemF, va.Len())
		if err := fillColumn(child, va.ListValues(), elemF); err != nil {
			return err
		}
		offsets := va.Offsets()
		for r := 0; r < n; r++ {
			if va.IsNull(r) {
				c.AppendNull()
				continue
			}
			start, end := int(offsets[r]), int(offsets[r+1])
			elems := make([]frame.Value, 0, end-start)
			for j := start; j < end; j++ {
				elems = append(elems, child.At(j))
			}
			c.AppendList(elems)
		}
		return nil

	case *array.Struct:
		st, ok := arr.DataType().(*arrow.StructType)
		if !ok || st.NumFields() != len(f.Child) || len(f.Child) != len(c.Children()) {
			return fmt.Errorf(
				"READ_FAILED: struct column does not match its declared fields")
		}
		for i, cf := range f.Child {
			cc := c.Children()[i]
			if err := fillColumn(cc, va.Field(i), cf); err != nil {
				return err
			}
		}
		for r := 0; r < n; r++ {
			if va.IsNull(r) {
				c.AppendNull()
				continue
			}
			vals := make([]frame.Value, len(c.Children()))
			for i := range c.Children() {
				vals[i] = c.Children()[i].At(r)
			}
			c.AppendStruct(vals)
		}
		return nil

	case *array.Map:
		if f.Elem == nil || len(f.Elem.Child) != 2 {
			return fmt.Errorf("READ_FAILED: map column without key/value declarations")
		}
		keyF := f.Elem.Child[0]
		valF := f.Elem.Child[1]
		keysArr := va.Keys()
		valsArr := va.Items()
		offsets := va.Offsets()

		keysCol := frame.NewColumnFor(keyF, int(va.Len()))
		valsCol := frame.NewColumnFor(valF, int(va.Len()))
		if err := fillColumn(keysCol, keysArr, keyF); err != nil {
			return err
		}
		if err := fillColumn(valsCol, valsArr, valF); err != nil {
			return err
		}

		for r := 0; r < n; r++ {
			if va.IsNull(r) {
				c.AppendNull()
				continue
			}
			start, end := int(offsets[r]), int(offsets[r+1])
			var ks, vs []frame.Value
			for j := start; j < end; j++ {
				ks = append(ks, keysCol.At(j))
				vs = append(vs, valsCol.At(j))
			}
			c.AppendMap(ks, vs)
		}
		return nil
	}

	for r := 0; r < n; r++ {
		c.Append(valueFromArrow(arr, r, f.Kind))
	}
	return nil
}
