package transforms

// Avro encode/decode for the payload shapes that travel through pipelines:
// primitives, records of primitives, and ["null", T] nullable unions.
//
// The carrier is a base64 string rather than Spark's binary return type,
// because this engine's frames hold no binary kind and a byte array has no
// honest rendering in CSV or JSONL. Everything else follows the Avro object
// container-less binary specification exactly — same schema JSON, same
// zigzag varints, same wire bytes — so a payload encoded here decodes in
// Spark (wrapped in unbase64) and vice versa.
//
// Record decoding needs struct kinds this frame does not have yet, so
// from_avro extracts one named field instead of materialising a record;
// to_avro builds full records positionally from its arguments.

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/xogtatech/artio-etl/internal/frame"
)

type avroField struct {
	name string
	typ  avroType
}

type avroType struct {
	primitive string // "null","boolean","int","long","float","double","bytes","string"
	fields    []avroField
	union     []avroType // non-null branch of a ["null", T] union
	nullable  bool
}

func parseAvroSchema(raw string) (avroType, error) {
	var node any
	if err := json.Unmarshal([]byte(strings.TrimSpace(raw)), &node); err != nil {
		return avroType{}, fmt.Errorf("INVALID_SCHEMA: %v", err)
	}
	return avroTypeOf(node)
}

func avroTypeOf(node any) (avroType, error) {
	switch t := node.(type) {
	case string:
		return avroType{primitive: strings.ToLower(t)}, nil
	case []any:
		// A union is honoured only in the CDC shape ["null", T]: exactly two
		// branches, one of them null. Anything wider needs real unions.
		if len(t) != 2 {
			return avroType{}, fmt.Errorf(
				"INVALID_SCHEMA: only two-branch [\"null\", T] unions are supported")
		}
		var base, other avroType
		var haveBase bool
		for _, branch := range t {
			at, err := avroTypeOf(branch)
			if err != nil {
				return avroType{}, err
			}
			if at.primitive == "null" && at.fields == nil {
				base = at
				haveBase = true
			} else {
				other = at
			}
		}
		if !haveBase || other.primitive == "" && other.fields == nil {
			return avroType{}, fmt.Errorf(
				"INVALID_SCHEMA: only two-branch [\"null\", T] unions are supported")
		}
		return avroType{nullable: true, union: []avroType{base, other}}, nil
	case map[string]any:
		typ, _ := t["type"].(string)
		switch typ {
		case "record":
			rawFields, _ := t["fields"].([]any)
			var fields []avroField
			for _, rf := range rawFields {
				fm, ok := rf.(map[string]any)
				if !ok {
					return avroType{}, fmt.Errorf("INVALID_SCHEMA: record fields must be objects")
				}
				name, _ := fm["name"].(string)
				sub, err := avroTypeOf(fm["type"])
				if err != nil {
					return avroType{}, err
				}
				fields = append(fields, avroField{name: name, typ: sub})
			}
			if len(fields) == 0 {
				return avroType{}, fmt.Errorf("INVALID_SCHEMA: a record needs at least one field")
			}
			return avroType{fields: fields}, nil
		default:
			return avroType{primitive: typ}, nil
		}
	default:
		return avroType{}, fmt.Errorf("INVALID_SCHEMA: unreadable schema node")
	}
}

// ---- wire format -----------------------------------------------------------

func avroWriteLong(out *[]byte, n int64) {
	un := uint64(n>>63) ^ uint64(n)<<1 // #nosec G115 -- Avro zigzag encoding of a long: the sign bit is reinterpreted by definition of the format
	for un >= 0x80 {
		*out = append(*out, byte(un)|0x80)
		un >>= 7
	}
	*out = append(*out, byte(un))
}

func avroReadLong(data []byte, pos *int) (int64, error) {
	var un uint64
	var shift uint
	for {
		if *pos >= len(data) {
			return 0, fmt.Errorf("INVALID_AVRO: truncated varint")
		}
		b := data[*pos]
		*pos++
		un |= uint64(b&0x7f) << shift
		if b < 0x80 {
			break
		}
		shift += 7
		if shift > 63 {
			return 0, fmt.Errorf("INVALID_AVRO: varint too long")
		}
	}
	return int64(un>>1) ^ -int64(un&1), nil
}

func avroEncodeValue(out *[]byte, t avroType, v frame.Value) error {
	nullable := t.nullable
	actual := t
	if nullable {
		if v.Null {
			*out = append(*out, 0) // union branch index 0 = null
			return nil
		}
		*out = append(*out, 1) // branch index 1 = the value's type
		actual = t.union[1]
	}
	if actual.fields != nil {
		return fmt.Errorf(
			"INVALID_SCHEMA: a nested record needs one value per field; give each as an argument")
	}
	if v.Null {
		return fmt.Errorf("INVALID_VALUE: non-null value required for %q", actual.primitive)
	}
	switch actual.primitive {
	case "null":
		// encoded as nothing; only reachable through a non-["null",...] shape
	case "boolean":
		if v.Kind != frame.KindBool || !v.B {
			*out = append(*out, 0)
			return nil
		}
		*out = append(*out, 1)
	case "int", "long":
		f, ok := v.AsFloat()
		if !ok {
			return fmt.Errorf("INVALID_VALUE: %q needs a number", actual.primitive)
		}
		avroWriteLong(out, int64(f))
	case "float", "double":
		f, ok := v.AsFloat()
		if !ok {
			return fmt.Errorf("INVALID_VALUE: %q needs a number", actual.primitive)
		}
		bits := math.Float64bits(f)
		if actual.primitive == "float" {
			var b [4]byte
			binary.LittleEndian.PutUint32(b[:], uint32(math.Float32bits(float32(f))))
			*out = append(*out, b[:]...)
		} else {
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], bits)
			*out = append(*out, b[:]...)
		}
	case "bytes":
		s := v.String()
		avroWriteLong(out, int64(len(s)))
		*out = append(*out, s...)
	case "string":
		s := v.String()
		avroWriteLong(out, int64(len(s)))
		*out = append(*out, s...)
	default:
		return fmt.Errorf("INVALID_SCHEMA: unsupported primitive %q", actual.primitive)
	}
	return nil
}

func init() {
	// to_avro(value..., schema): values map positionally onto the schema —
	// a primitive takes one value, a record takes one per field.
	register("to_avro", "conversion", frame.KindString, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: to_avro needs an Avro schema")
		}
		t, err := parseAvroSchema(args[len(args)-1].asString())
		if err != nil {
			return frame.Value{}, err
		}
		values := make([]frame.Value, 0, len(args))
		values = append(values, o)
		for _, a := range args[:len(args)-1] {
			if a.isNull() {
				// A null argument means the union's null branch; its kind
				// does not matter, only that it stays null.
				values = append(values, frame.NullOf(frame.KindString))
				continue
			}
			values = append(values, a.asValue())
		}
		var out []byte
		switch {
		case t.fields != nil:
			if len(values) != len(t.fields) {
				return frame.Value{}, fmt.Errorf(
					"ARGUMENT_COUNT: record schema has %d fields, got %d values",
					len(t.fields), len(values))
			}
			for i, f := range t.fields {
				if err := avroEncodeValue(&out, f.typ, values[i]); err != nil {
					return frame.Value{}, fmt.Errorf("%s: %v", f.name, err)
				}
			}
		default:
			if len(values) != 1 {
				return frame.Value{}, fmt.Errorf(
					"ARGUMENT_COUNT: primitive schema takes one value, got %d", len(values))
			}
			if err := avroEncodeValue(&out, t, values[0]); err != nil {
				return frame.Value{}, err
			}
		}
		return frame.Str(base64.StdEncoding.EncodeToString(out)), nil
	})

	// from_avro(payload, schema[, fieldName]): decodes a base64 payload. A
	// primitive schema answers the value; a record answers one named field,
	// because a whole record needs struct kinds this frame does not have.
	register("from_avro", "conversion", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: from_avro needs an Avro schema")
		}
		if o.Null || args[0].isNull() {
			return frame.NullOf(frame.KindString), nil
		}
		t, err := parseAvroSchema(args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		wantField := ""
		wantPrimitive := t.fields == nil
		if !wantPrimitive {
			if len(args) < 2 {
				return frame.Value{}, fmt.Errorf(
					"ARGUMENT_COUNT: decoding a record names its field: from_avro(payload, schema, 'field')")
			}
			wantField = args[1].asString()
			found := false
			for _, f := range t.fields {
				if f.name == wantField {
					found = true
					break
				}
			}
			if !found {
				return frame.Value{}, fmt.Errorf(
					"INVALID_SCHEMA: %q is not a field of this record", wantField)
			}
		}
		data, err := base64.StdEncoding.DecodeString(o.String())
		if err != nil {
			return frame.NullOf(frame.KindString), nil
		}
		pos := 0

		readValue := func(at avroType) (frame.Value, error) {
			if at.nullable {
				if pos >= len(data) {
					return frame.NullOf(frame.KindString), nil
				}
				branch, err := avroReadLong(data, &pos)
				if err != nil {
					return frame.NullOf(frame.KindString), nil
				}
				if branch == 0 {
					return frame.NullOf(frame.KindString), nil
				}
				at = at.union[1]
			}
			if at.fields != nil {
				return frame.Value{}, fmt.Errorf(
					"UNSUPPORTED_SCHEMA: nested records need struct kinds this frame does not have")
			}
			switch at.primitive {
			case "null":
				return frame.NullOf(frame.KindString), nil
			case "boolean":
				if pos >= len(data) {
					return frame.Value{}, fmt.Errorf("INVALID_AVRO: truncated boolean")
				}
				b := data[pos] == 1
				pos++
				return frame.Bool(b), nil
			case "int", "long":
				n, err := avroReadLong(data, &pos)
				if err != nil {
					return frame.Value{}, err
				}
				return frame.Int(n), nil
			case "float":
				if pos+4 > len(data) {
					return frame.Value{}, fmt.Errorf("INVALID_AVRO: truncated float")
				}
				bits := binary.LittleEndian.Uint32(data[pos : pos+4])
				pos += 4
				return frame.Float(float64(math.Float32frombits(bits))), nil
			case "double":
				if pos+8 > len(data) {
					return frame.Value{}, fmt.Errorf("INVALID_AVRO: truncated double")
				}
				bits := binary.LittleEndian.Uint64(data[pos : pos+8])
				pos += 8
				return frame.Float(math.Float64frombits(bits)), nil
			case "bytes", "string":
				n, err := avroReadLong(data, &pos)
				if err != nil {
					return frame.Value{}, err
				}
				if n < 0 || pos+int(n) > len(data) {
					return frame.Value{}, fmt.Errorf("INVALID_AVRO: truncated bytes/string")
				}
				s := string(data[pos : pos+int(n)])
				pos += int(n)
				if at.primitive == "bytes" {
					return frame.Str(s), nil
				}
				return frame.Str(s), nil
			}
			return frame.Value{}, fmt.Errorf("INVALID_SCHEMA: unsupported primitive %q", at.primitive)
		}

		if wantPrimitive {
			return readValue(t)
		}
		var target avroType
		for _, f := range t.fields {
			if f.name == wantField {
				target = f.typ
				break
			}
			// Fields before the target still sit on the wire; skip them.
			if err := skipAvroValue(f.typ, data, &pos); err != nil {
				return frame.Value{}, fmt.Errorf("%s: %v", f.name, err)
			}
		}
		return readValue(target)
	})
}

// skipAvroValue advances past one encoded value without materialising it.
func skipAvroValue(t avroType, data []byte, pos *int) error {
	if t.nullable && *pos < len(data) {
		branch, err := avroReadLong(data, pos)
		if err != nil {
			return err
		}
		if branch == 0 {
			return nil
		}
		t = t.union[1]
	}
	if t.fields != nil {
		for _, f := range t.fields {
			if err := skipAvroValue(f.typ, data, pos); err != nil {
				return err
			}
		}
		return nil
	}
	switch t.primitive {
	case "null":
		return nil
	case "boolean":
		*pos++
		return nil
	case "int", "long":
		_, err := avroReadLong(data, pos)
		return err
	case "float":
		*pos += 4
		return nil
	case "double":
		*pos += 8
		return nil
	case "bytes", "string":
		n, err := avroReadLong(data, pos)
		if err != nil {
			return err
		}
		if n < 0 || *pos+int(n) > len(data) {
			return fmt.Errorf("INVALID_AVRO: truncated bytes/string")
		}
		*pos += int(n)
		return nil
	}
	return fmt.Errorf("INVALID_SCHEMA: unsupported primitive %q", t.primitive)
}
