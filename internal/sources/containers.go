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
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/predicate"
)

// The iceberg expression namespace is referenced through the table package's
// re-exports where possible; predicates come from the root package.
var _ = icetable.WithRowFilter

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

// isContainerKind reports whether k is a list, struct or map.
func isContainerKind(k frame.Kind) bool {
	return k == frame.KindList || k == frame.KindStruct || k == frame.KindMap
}

// fillContainer fills c from a container array. A field that declares the
// column as a container takes the cells as they are; one that declares it as
// text takes each cell rendered the way the engine renders a container as a
// string, so the column holds what its field says it holds.
func fillContainer(c *frame.Column, arr arrow.Array, f frame.Field) error {
	if isContainerKind(f.Kind) {
		return fillColumn(c, arr, f)
	}
	if f.Kind != frame.KindString {
		return fmt.Errorf("READ_FAILED: column %q is a container and cannot be read as %v", f.Name, f.Kind)
	}
	tf := fieldFromArrow(f.Name, arr.DataType())
	tmp := frame.NewColumnFor(tf, arr.Len())
	if err := fillColumn(tmp, arr, tf); err != nil {
		return err
	}
	for r := 0; r < arr.Len(); r++ {
		if tmp.IsNull(r) {
			c.AppendNull()
			continue
		}
		c.Append(frame.Str(tmp.At(r).String()))
	}
	return nil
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
		offsets := va.Offsets()
		if fillListBulk(c, va, elemF, offsets) {
			return nil
		}
		child := frame.NewColumnFor(elemF, va.Len())
		if err := fillColumn(child, va.ListValues(), elemF); err != nil {
			return err
		}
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
		c.Append(valueFromArrow(arr, r, f))
	}
	return nil
}

// compileFilters translates declared block filters into an Iceberg row
// filter, which prunes manifests, partitions and data files before any byte
// is read. Literals are typed by the declared column kinds.
func compileFilters(filters []string, cols []contract.Column) (iceberg.BooleanExpression, error) {
	vocab := filterVocabulary(cols)
	kindByName, resolve := vocab.kinds, vocab.resolve

	var combined iceberg.BooleanExpression
	for i, text := range filters {
		e, err := predicate.Compile(text)
		if err != nil {
			return nil, fmt.Errorf("READ_FAILED: %v", err)
		}
		root, err := e.Root()
		if err != nil {
			return nil, fmt.Errorf("READ_FAILED: %v", err)
		}
		expr, err := toIcebergExpr(root, kindByName, resolve)
		if err != nil {
			return nil, fmt.Errorf("READ_FAILED: filter %d (%q): %v", i+1, text, err)
		}
		if combined == nil {
			combined = expr
		} else {
			combined = iceberg.NewAnd(combined, expr)
		}
	}
	if combined == nil {
		return iceberg.AlwaysTrue{}, nil
	}
	return combined, nil
}

// filterVocab is how a filter names the table's columns: by their declared
// kind, and by whichever spelling resolves to the source column.
type filterVocab struct {
	kinds   map[string]frame.Kind
	resolve func(string) string
}

func filterVocabulary(cols []contract.Column) filterVocab {
	// Filter literals type by the DECLARED column kinds — the contract is the
	// vocabulary both the document and the table are read against.
	kindByName := map[string]frame.Kind{}
	// A filter may name a column by its alias — a clause the planner pushed
	// down from a join is written in the names the block EXPOSES — while the
	// table knows the source name only, case and all. Both spellings resolve
	// to the source column here, so the scan binds what the table has.
	sourceName := map[string]string{}
	for _, c := range cols {
		fld := frame.FieldFromContract(c.Name, c.Type)
		walkDeclared(fld, func(fd frame.Field) { kindByName[strings.ToLower(fd.Name)] = fd.Kind })
		sourceName[strings.ToLower(c.Name)] = c.Name
		if c.Alias != "" {
			sourceName[strings.ToLower(c.Alias)] = c.Name
			kindByName[strings.ToLower(c.Alias)] = kindByName[strings.ToLower(c.Name)]
		}
	}
	return filterVocab{kinds: kindByName, resolve: func(column string) string {
		if src, ok := sourceName[strings.ToLower(column)]; ok {
			return src
		}
		return column
	}}
}

func walkDeclared(f frame.Field, fn func(frame.Field)) {
	fn(f)
	if f.Elem != nil {
		walkDeclared(*f.Elem, fn)
	}
	for _, ch := range f.Child {
		walkDeclared(ch, fn)
	}
}

// toIcebergExpr compiles one filter tree onto iceberg-go's expression
// builders. Literals are typed by the declared column's kind — an untyped
// string literal against a long column would prune nothing.
func toIcebergExpr(n predicate.FilterNode, kinds map[string]frame.Kind, resolve func(string) string) (iceberg.BooleanExpression, error) {
	switch t := n.(type) {
	case *predicate.AndNode:
		l, err := toIcebergExpr(t.Left, kinds, resolve)
		if err != nil {
			return nil, err
		}
		r, err := toIcebergExpr(t.Right, kinds, resolve)
		if err != nil {
			return nil, err
		}
		return iceberg.NewAnd(l, r), nil
	case *predicate.OrNode:
		l, err := toIcebergExpr(t.Left, kinds, resolve)
		if err != nil {
			return nil, err
		}
		r, err := toIcebergExpr(t.Right, kinds, resolve)
		if err != nil {
			return nil, err
		}
		return iceberg.NewOr(l, r), nil
	case *predicate.NotNode:
		child, err := toIcebergExpr(t.Child, kinds, resolve)
		if err != nil {
			return nil, err
		}
		return iceberg.NewNot(child), nil
	case *predicate.CompareNode:
		term := iceberg.Reference(resolve(t.Column))
		k := kinds[strings.ToLower(t.Column)]
		op := t.Op
		text := t.Lit
		if t.IsNum {
			// Numeric literals compare as numbers whatever their declared
			// kind; the text keeps its own rendering.
			_ = text
			text = strings.TrimSpace(text)
		}
		switch k {
		case frame.KindInt:
			n, ok := int64Text(text)
			if !ok {
				return nil, fmt.Errorf("%q is not an integer", text)
			}
			return comparePredicates(op, term, n)
		case frame.KindFloat:
			fl, ok := float64Text(text)
			if !ok {
				return nil, fmt.Errorf("%q is not a number", text)
			}
			return comparePredicates(op, term, fl)
		case frame.KindBool:
			b := strings.EqualFold(text, "true")
			return comparePredicates(op, term, b)
		default:
			return comparePredicates(op, term, text)
		}
	case *predicate.NullNode:
		ref := iceberg.Reference(resolve(t.Column))
		if t.Negated {
			return iceberg.NotNull(ref), nil
		}
		return iceberg.IsNull(ref), nil
	case *predicate.InNode:
		k := kinds[strings.ToLower(t.Column)]
		switch k {
		case frame.KindInt:
			ints := make([]int64, 0, len(t.Values))
			for _, v := range t.Values {
				n, ok := int64Text(v)
				if !ok {
					return nil, fmt.Errorf("%q is not an integer", v)
				}
				ints = append(ints, n)
			}
			if t.Negated {
				return notInNonNull(iceberg.Reference(resolve(t.Column)), ints...), nil
			}
			return iceberg.IsIn(iceberg.Reference(resolve(t.Column)), ints...), nil
		case frame.KindFloat:
			fs := make([]float64, 0, len(t.Values))
			for _, v := range t.Values {
				fl, ok := float64Text(v)
				if !ok {
					return nil, fmt.Errorf("%q is not a number", v)
				}
				fs = append(fs, fl)
			}
			if t.Negated {
				return notInNonNull(iceberg.Reference(resolve(t.Column)), fs...), nil
			}
			return iceberg.IsIn(iceberg.Reference(resolve(t.Column)), fs...), nil
		default:
			if t.Negated {
				return notInNonNull(iceberg.Reference(resolve(t.Column)), t.Values...), nil
			}
			return iceberg.IsIn(iceberg.Reference(resolve(t.Column)), t.Values...), nil
		}
	case *predicate.BetweenNode:
		// BETWEEN composes from the two comparison forms, typed by the
		// declared column kind.
		term := iceberg.Reference(resolve(t.Column))
		k := kinds[strings.ToLower(t.Column)]
		opLo := ">="
		opHi := "<="
		if t.Negated {
			opLo, opHi = "<", ">"
		}
		switch k {
		case frame.KindInt:
			lo, ok1 := int64Text(t.Low)
			hi, ok2 := int64Text(t.High)
			if !ok1 || !ok2 {
				return nil, fmt.Errorf("BETWEEN bounds %q..%q are not integers", t.Low, t.High)
			}
			loE, _ := comparePredicates(opLo, term, lo)
			hiE, _ := comparePredicates(opHi, term, hi)
			return betweenExpr(loE, hiE, t.Negated), nil
		case frame.KindFloat:
			lo, ok1 := float64Text(t.Low)
			hi, ok2 := float64Text(t.High)
			if !ok1 || !ok2 {
				return nil, fmt.Errorf("BETWEEN bounds %q..%q are not numbers", t.Low, t.High)
			}
			loE, _ := comparePredicates(opLo, term, lo)
			hiE, _ := comparePredicates(opHi, term, hi)
			return betweenExpr(loE, hiE, t.Negated), nil
		default:
			loE, _ := comparePredicates(opLo, term, t.Low)
			hiE, _ := comparePredicates(opHi, term, t.High)
			return betweenExpr(loE, hiE, t.Negated), nil
		}
	case *predicate.LikeNode:
		// Only prefix patterns translate: 'abc%' prunes; '%abc' cannot. A
		// negated pattern has no Iceberg form (it would need NOT with SQL's
		// null behaviour), and must not be read as its positive.
		if !t.Negated && !t.Escaped && strings.HasSuffix(t.Pattern, "%") && !strings.Contains(strings.TrimSuffix(t.Pattern, "%"), "%") &&
			!strings.Contains(t.Pattern, "_") {
			return iceberg.StartsWith(iceberg.Reference(resolve(t.Column)),
				strings.TrimSuffix(t.Pattern, "%")), nil
		}
		return nil, fmt.Errorf(
			"LIKE pattern %q has no Iceberg pushdown form; only prefix patterns ('abc%%') do", t.Pattern)
	}
	return nil, fmt.Errorf("cannot translate %T to an Iceberg filter", n)
}

// notInNonNull is NOT IN as SQL means it. Iceberg's notIn is the complement of
// in, so it is true for a null value; SQL's is unknown, and a filter keeps only
// what is true.
func notInNonNull[T iceberg.LiteralType](term iceberg.UnboundTerm, vals ...T) iceberg.BooleanExpression {
	return iceberg.NewAnd(iceberg.NotNull(term), iceberg.NotIn(term, vals...))
}

// betweenExpr joins the two bounds of a BETWEEN. The bounds are already the
// right operators for the form asked for: >= and <= to keep a range, < and >
// to keep what lies outside it — which are alternatives, not a conjunction.
func betweenExpr(lo, hi iceberg.BooleanExpression, negated bool) iceberg.BooleanExpression {
	if negated {
		return iceberg.NewOr(lo, hi)
	}
	return iceberg.NewAnd(lo, hi)
}

// comparePredicates applies one of the six comparison operators with a typed
// literal; the generics need the literal's Go type to build a real Iceberg
// literal.
func comparePredicates[T iceberg.LiteralType](op string, term iceberg.UnboundTerm, v T) (iceberg.BooleanExpression, error) {
	switch op {
	case "=":
		return iceberg.EqualTo(term, v), nil
	case "!=":
		return iceberg.NotEqualTo(term, v), nil
	case ">":
		return iceberg.GreaterThan(term, v), nil
	case ">=":
		return iceberg.GreaterThanEqual(term, v), nil
	case "<":
		return iceberg.LessThan(term, v), nil
	case "<=":
		return iceberg.LessThanEqual(term, v), nil
	}
	return nil, fmt.Errorf("operator %q has no Iceberg comparison form", op)
}

func float64Text(s string) (float64, bool) {
	f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	return f, err == nil
}

func int64Text(s string) (int64, bool) {
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	return n, err == nil
}

// IcebergFilter compiles one filter, as a block writes it, into an Iceberg
// expression over columns of the given kinds. A target's overwrite filter
// is translated the same way a source's pushdown is.
func IcebergFilter(text string, kinds map[string]frame.Kind) (iceberg.BooleanExpression, error) {
	e, err := predicate.Compile(text)
	if err != nil {
		return nil, err
	}
	root, err := e.Root()
	if err != nil {
		return nil, err
	}
	return toIcebergExpr(root, kinds, func(c string) string { return c })
}

// fillListBulk fills a list column whose elements are strings or integers with
// no null among them, without building a Value per element: the elements are
// read once into a slice and each cell takes a window of it. It reports false,
// having touched nothing, for every other shape.
func fillListBulk(c *frame.Column, va *array.List, elemF frame.Field, offsets []int32) bool {
	vals := va.ListValues()
	if vals.NullN() > 0 {
		return false
	}
	switch ev := vals.(type) {
	case *array.String:
		if elemF.Kind != frame.KindString {
			return false
		}
		strs := make([]string, ev.Len())
		for i := range strs {
			strs[i] = ev.Value(i)
		}
		for r := 0; r < va.Len(); r++ {
			if va.IsNull(r) {
				c.AppendNull()
				continue
			}
			c.AppendListText(strs[offsets[r]:offsets[r+1]])
		}
		return true
	case *array.Int64:
		if elemF.Kind != frame.KindInt {
			return false
		}
		ints := ev.Int64Values()
		for r := 0; r < va.Len(); r++ {
			if va.IsNull(r) {
				c.AppendNull()
				continue
			}
			c.AppendListFixed(ints[offsets[r]:offsets[r+1]])
		}
		return true
	}
	return false
}
