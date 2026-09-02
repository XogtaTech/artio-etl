package transforms

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/xogtatech/snook-etl/internal/frame"
)

func init() {
	// to_json renders a container as JSON text.
	//
	// Spark refuses a scalar — "Input schema INT must be a struct, an array, a
	// map or a variant" — and so does this, at the row rather than at analysis
	// because that is where this engine learns the value's kind. A null
	// container renders as NULL, not as the text "null".
	register("to_json", "json", frame.KindString, true, func(o frame.Value, _ []resolved) (frame.Value, error) {
		switch o.Kind {
		case frame.KindList, frame.KindStruct, frame.KindMap:
		default:
			return frame.Value{}, fmt.Errorf(
				"INVALID_JSON_SCHEMA: to_json needs a struct, array or map, not %v", o.Kind)
		}
		if o.Null {
			return frame.NullOf(frame.KindString), nil
		}
		var b strings.Builder
		writeJSON(&b, o)
		return frame.Str(b.String()), nil
	})
}

// writeJSON renders one value.
//
// The null rule is not uniform and is the thing most easily got wrong: a
// struct's null fields are omitted from the object entirely, while nulls inside
// an array or a map's values are written as null. Measured against Spark 4.2 —
// named_struct('a',null,'b',2) renders {"b":2}, array(1,null,3) renders
// [1,null,3], and map('k',null) renders {"k":null}.
func writeJSON(b *strings.Builder, v frame.Value) {
	if v.Null {
		b.WriteString("null")
		return
	}
	switch v.Kind {
	case frame.KindList:
		b.WriteByte('[')
		for i := 0; i < v.ListLen(); i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			writeJSON(b, v.ListAt(i))
		}
		b.WriteByte(']')
	case frame.KindStruct:
		b.WriteByte('{')
		first := true
		for i, name := range v.StructNames() {
			f := v.StructAt(i)
			if f.Null {
				continue // a struct's null fields do not appear at all
			}
			if !first {
				b.WriteByte(',')
			}
			first = false
			writeJSONString(b, name)
			b.WriteByte(':')
			writeJSON(b, f)
		}
		b.WriteByte('}')
	case frame.KindMap:
		b.WriteByte('{')
		for i := 0; i < v.MapLen(); i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			// A JSON object's keys are text whatever the map's key type is.
			writeJSONString(b, v.MapKey(i).String())
			b.WriteByte(':')
			writeJSON(b, v.MapValue(i))
		}
		b.WriteByte('}')
	case frame.KindString:
		writeJSONString(b, v.S)
	case frame.KindInt:
		b.WriteString(strconv.FormatInt(v.I, 10))
	case frame.KindFloat:
		b.WriteString(jsonFloat(v.F))
	case frame.KindBool:
		b.WriteString(strconv.FormatBool(v.B))
	case frame.KindDate:
		writeJSONString(b, v.T.UTC().Format("2006-01-02"))
	case frame.KindTimestamp:
		// Always three decimal places and the session's zone, which this engine
		// pins to UTC: 2026-09-02T10:11:12.000Z.
		writeJSONString(b, v.T.UTC().Format("2006-01-02T15:04:05.000Z07:00"))
	default:
		writeJSONString(b, v.String())
	}
}

// writeJSONString quotes and escapes a string.
//
// Through encoding/json for the escaping, with HTML escaping off: Marshal turns
// < > and & into < and friends, which is right for embedding in a page and
// wrong for matching another engine's output.
func writeJSONString(b *strings.Builder, s string) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(s); err != nil {
		b.WriteString(`""`)
		return
	}
	b.Write(bytes.TrimRight(buf.Bytes(), "\n"))
}

// jsonFloat renders a double the way Spark does, which is Java's
// Double.toString: a decimal point is always present, so 1.0 stays "1.0" rather
// than collapsing to "1", and magnitudes outside [1e-3, 1e7) switch to
// exponent form.
func jsonFloat(f float64) string {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		// Not JSON numbers. Spark writes them as quoted text.
		return `"` + strconv.FormatFloat(f, 'g', -1, 64) + `"`
	}
	abs := math.Abs(f)
	if f != 0 && (abs < 1e-3 || abs >= 1e7) {
		s := strconv.FormatFloat(f, 'E', -1, 64)
		// Go writes E+07 where Java writes E7.
		s = strings.Replace(s, "E+0", "E", 1)
		s = strings.Replace(s, "E+", "E", 1)
		s = strings.Replace(s, "E-0", "E-", 1)
		if i := strings.IndexByte(s, 'E'); i >= 0 && !strings.Contains(s[:i], ".") {
			s = s[:i] + ".0" + s[i:]
		}
		return s
	}
	s := strconv.FormatFloat(f, 'f', -1, 64)
	if !strings.ContainsAny(s, ".") {
		s += ".0"
	}
	return s
}
