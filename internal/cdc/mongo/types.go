package mongo

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"math"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// A collection has no schema, so the block's declared columns are the
// projection: each is read out of a document by name, a dotted name
// ("address.city", "items.0.sku") reaching into sub-documents and array
// elements, and converted to its declared type. A field that is absent, null
// or undefined is NULL. A field that is there with a type the declared type
// cannot hold is an error that names the document's _id (CDC_TYPE_MISMATCH),
// never a silent NULL: a column of nulls where a number was meant is the
// failure this driver exists not to have.
//
//	declared    accepts (BSON)
//	string      String, ObjectId (hex), Binary (base64), Array and Document (as JSON)
//	bigint      Int32, Int64, and a Double that is a whole number
//	double      Double, Int32, Int64
//	decimal     Decimal128 and Int32/Int64, exact at the declared scale
//	boolean     Boolean
//	timestamp   DateTime (UTC)
//	date        DateTime (UTC, truncated to the day)
//
// Declared array<>, struct<> and map<> columns are refused when the connector
// opens: the change model has no way to carry a container value yet; declare
// the column string and the array or document arrives as JSON.

// column is one projected field.
type column struct {
	field frame.Field
	name  string
	path  []string // nil when the name has no dot
	// lenient is a key column the block gave no type for: it reads as text
	// whatever the _id holds, so a collection keyed by integers or UUIDs can
	// be merged on without declaring it.
	lenient bool
}

// projector turns documents into rows of the declared columns.
type projector struct {
	cols   []column
	fields []frame.Field
	// keyIdx are the key columns' positions in cols.
	keyIdx []int
	// roots are the top-level names a snapshot needs to read.
	roots []string
}

// newProjector orders the columns: _id first, the rest by name, so two runs of
// one block agree on the layout.
func newProjector(declared map[string]string, keys []string) (*projector, error) {
	names := map[string]bool{}
	for n := range declared {
		names[n] = true
	}
	for _, k := range keys {
		names[k] = true
	}
	if len(keys) == 0 {
		names["_id"] = true
	}
	var order []string
	for n := range names {
		order = append(order, n)
	}
	sort.Slice(order, func(i, j int) bool {
		if (order[i] == "_id") != (order[j] == "_id") {
			return order[i] == "_id"
		}
		return order[i] < order[j]
	})
	p := &projector{}
	seen := map[string]bool{}
	for _, n := range order {
		c := column{name: n}
		if t, ok := declared[n]; ok && t != "" {
			c.field = frame.FieldFromContract(n, t)
			switch c.field.Kind {
			case frame.KindList, frame.KindStruct, frame.KindMap:
				return nil, cdc.Errorf(cdc.ErrUnsupportedType,
					"column %q is declared %s; a mongodb cdc column carries scalars, so declare it string and the array or document arrives as JSON", n, t)
			}
		} else {
			c.field = frame.Field{Name: n, Kind: frame.KindString}
			c.lenient = true
		}
		if strings.Contains(n, ".") {
			c.path = strings.Split(n, ".")
		}
		p.cols = append(p.cols, c)
		p.fields = append(p.fields, c.field)
		root := n
		if i := strings.IndexByte(n, '.'); i > 0 {
			root = n[:i]
		}
		if !seen[root] {
			seen[root] = true
			p.roots = append(p.roots, root)
		}
	}
	for _, k := range keys {
		for i, c := range p.cols {
			if c.name == k {
				p.keyIdx = append(p.keyIdx, i)
			}
		}
	}
	if len(keys) == 0 {
		p.keyIdx = []int{0}
	}
	return p, nil
}

// lookup finds a column's value in a document. A name that is itself a field
// (MongoDB allows dots in names) wins over the same name read as a path.
func (c column) lookup(doc bson.Raw) (bson.RawValue, bool) {
	if v, err := doc.LookupErr(c.name); err == nil {
		return v, true
	}
	if c.path != nil {
		if v, err := doc.LookupErr(c.path...); err == nil {
			return v, true
		}
	}
	return bson.RawValue{}, false
}

// row projects one document. id describes the document for an error.
func (p *projector) row(doc bson.Raw, into []frame.Value) ([]frame.Value, error) {
	if cap(into) < len(p.cols) {
		into = make([]frame.Value, len(p.cols))
	}
	into = into[:len(p.cols)]
	for i, c := range p.cols {
		v, ok := c.lookup(doc)
		if !ok || v.Type == bson.TypeNull || v.Type == bson.TypeUndefined {
			into[i] = frame.NullOf(c.field.Kind)
			continue
		}
		val, err := convert(v, c)
		if err != nil {
			return nil, cdc.Errorf(cdc.ErrTypeMismatch, "document _id %s: column %q is declared %s but the field holds %s",
				idOf(doc), c.name, declaredName(c.field), err.Error())
		}
		into[i] = val
	}
	return into, nil
}

func declaredName(f frame.Field) string {
	if f.Kind == frame.KindDecimal {
		return fmt.Sprintf("decimal(%d,%d)", f.Precision(), f.Scale())
	}
	return f.Kind.String()
}

// idOf renders a document's _id for an error.
func idOf(doc bson.Raw) string {
	v, err := doc.LookupErr("_id")
	if err != nil {
		return "(none)"
	}
	switch v.Type {
	case bson.TypeInt32:
		return strconv.FormatInt(int64(v.Int32()), 10)
	case bson.TypeInt64:
		return strconv.FormatInt(v.Int64(), 10)
	case bson.TypeString:
		return strconv.Quote(v.StringValue())
	case bson.TypeObjectID:
		return `ObjectId("` + v.ObjectID().Hex() + `")`
	}
	return v.String()
}

// convert reads one BSON value as a column's type. The error text completes
// "the field holds ...".
func convert(v bson.RawValue, c column) (frame.Value, error) {
	f := c.field
	switch f.Kind {
	case frame.KindString:
		return toString(v, c.lenient)
	case frame.KindInt:
		switch v.Type {
		case bson.TypeInt32:
			return frame.Int(int64(v.Int32())), nil
		case bson.TypeInt64:
			return frame.Int(v.Int64()), nil
		case bson.TypeDouble:
			x := v.Double()
			if x == math.Trunc(x) && math.Abs(x) < 1<<63 {
				return frame.Int(int64(x)), nil
			}
			return frame.Value{}, fmt.Errorf("a double %v that is not a whole number", x)
		}
	case frame.KindFloat:
		switch v.Type {
		case bson.TypeDouble:
			return frame.Float(v.Double()), nil
		case bson.TypeInt32:
			return frame.Float(float64(v.Int32())), nil
		case bson.TypeInt64:
			return frame.Float(float64(v.Int64())), nil
		}
	case frame.KindBool:
		if v.Type == bson.TypeBoolean {
			return frame.Bool(v.Boolean()), nil
		}
	case frame.KindTimestamp:
		if v.Type == bson.TypeDateTime {
			return frame.Time(time.UnixMilli(v.DateTime()).UTC()), nil
		}
	case frame.KindDate:
		if v.Type == bson.TypeDateTime {
			t := time.UnixMilli(v.DateTime()).UTC()
			return frame.Date(time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)), nil
		}
	case frame.KindDecimal:
		switch v.Type {
		case bson.TypeDecimal128:
			u, err := decimalUnscaled(v.Decimal128(), f.Scale(), f.Precision())
			if err != nil {
				return frame.Value{}, err
			}
			return frame.DecimalOf(u, f.Scale(), 0), nil
		case bson.TypeInt32, bson.TypeInt64:
			n := int64(0)
			if v.Type == bson.TypeInt32 {
				n = int64(v.Int32())
			} else {
				n = v.Int64()
			}
			u, err := decimal.RescaleWide(decimal.I128(n), 0, f.Scale())
			if err != nil || !u.FitsPrecision(f.Precision()) {
				return frame.Value{}, fmt.Errorf("an integer too large for the declared scale")
			}
			return frame.DecimalOf(u, f.Scale(), 0), nil
		}
	}
	return frame.Value{}, fmt.Errorf("%s", typeName(v.Type))
}

func typeName(t bson.Type) string {
	switch t {
	case bson.TypeString:
		return "a string"
	case bson.TypeInt32:
		return "an int32"
	case bson.TypeInt64:
		return "an int64"
	case bson.TypeDouble:
		return "a double"
	case bson.TypeBoolean:
		return "a boolean"
	case bson.TypeDateTime:
		return "a date"
	case bson.TypeDecimal128:
		return "a decimal128"
	case bson.TypeObjectID:
		return "an ObjectId"
	case bson.TypeBinary:
		return "binary data"
	case bson.TypeArray:
		return "an array"
	case bson.TypeEmbeddedDocument:
		return "a document"
	case bson.TypeTimestamp:
		return "a BSON timestamp"
	}
	return "a " + t.String()
}

// decimalUnscaled is a Decimal128 as the unscaled integer at scale, exact or
// an error: more fractional digits than the scale holds, more digits than the
// precision, or NaN and infinity.
func decimalUnscaled(d bson.Decimal128, scale, precision int32) (decimal.Int128, error) {
	coef, exp, err := d.BigInt()
	if err != nil {
		return decimal.Int128{}, fmt.Errorf("a decimal128 that is not a finite number")
	}
	shift := int64(exp) + int64(scale)
	ten := big.NewInt(10)
	switch {
	case coef.Sign() == 0:
		return decimal.Int128{}, nil
	case shift >= 0:
		if shift > 40 {
			return decimal.Int128{}, fmt.Errorf("a decimal128 too large for the declared precision")
		}
		coef.Mul(coef, new(big.Int).Exp(ten, big.NewInt(shift), nil))
	default:
		if -shift > 40 {
			return decimal.Int128{}, fmt.Errorf("a decimal128 with more fractional digits than scale %d", scale)
		}
		q, r := new(big.Int).QuoRem(coef, new(big.Int).Exp(ten, big.NewInt(-shift), nil), new(big.Int))
		if r.Sign() != 0 {
			return decimal.Int128{}, fmt.Errorf("a decimal128 with more fractional digits than scale %d", scale)
		}
		coef = q
	}
	u, ok := decimal.FromBig(coef)
	if !ok || !u.FitsPrecision(decimal.MaxPrecision) {
		return decimal.Int128{}, fmt.Errorf("a decimal128 too large for the declared precision")
	}
	if precision > 0 && !u.FitsPrecision(precision) {
		return decimal.Int128{}, fmt.Errorf("a decimal128 wider than precision %d", precision)
	}
	return u, nil
}

// toString reads a value as text. A declared string takes a string, an
// ObjectId, Binary (base64) and containers (JSON); a key column the block gave
// no type for takes any scalar, so an integer or UUID _id still merges.
func toString(v bson.RawValue, lenient bool) (frame.Value, error) {
	switch v.Type {
	case bson.TypeString:
		return frame.Str(v.StringValue()), nil
	case bson.TypeObjectID:
		oid := v.ObjectID()
		return frame.Str(hex.EncodeToString(oid[:])), nil
	case bson.TypeBinary:
		_, b := v.Binary()
		return frame.Str(base64.StdEncoding.EncodeToString(b)), nil
	case bson.TypeArray, bson.TypeEmbeddedDocument:
		s, err := jsonOf(v)
		if err != nil {
			return frame.Value{}, err
		}
		return frame.Str(s), nil
	}
	if !lenient {
		return frame.Value{}, fmt.Errorf("%s", typeName(v.Type))
	}
	switch v.Type {
	case bson.TypeInt32:
		return frame.Str(strconv.FormatInt(int64(v.Int32()), 10)), nil
	case bson.TypeInt64:
		return frame.Str(strconv.FormatInt(v.Int64(), 10)), nil
	case bson.TypeDouble:
		return frame.Str(strconv.FormatFloat(v.Double(), 'g', -1, 64)), nil
	case bson.TypeBoolean:
		return frame.Str(strconv.FormatBool(v.Boolean())), nil
	case bson.TypeDateTime:
		return frame.Str(time.UnixMilli(v.DateTime()).UTC().Format(time.RFC3339Nano)), nil
	case bson.TypeDecimal128:
		return frame.Str(v.Decimal128().String()), nil
	}
	return frame.Str(v.String()), nil
}

// jsonOf renders an array or document as relaxed extended JSON.
func jsonOf(v bson.RawValue) (string, error) {
	b, err := bson.MarshalExtJSON(bson.D{{Key: "v", Value: v}}, false, false)
	if err != nil {
		return "", fmt.Errorf("a value that has no JSON form")
	}
	s := string(b)
	s = strings.TrimPrefix(s, `{"v":`)
	s = strings.TrimSuffix(s, "}")
	return strings.TrimSpace(s), nil
}
