package transforms

// json_tuple, json_object_keys and schema_of_json, over an order-preserving
// JSON parser.
//
// get_json_object (json.go) decodes into Go maps, which forgets key order and
// collapses duplicate keys; these three need both — json_object_keys lists
// keys in document order with duplicates, and schema_of_json sorts and merges
// them by Spark's rules — so they parse into jnode trees instead.
//
// What the parser accepts is strict JSON plus what is cheap and verified
// against Spark: a first value followed by anything (the rest is ignored, as
// Jackson does), and raw control characters inside strings. Spark's parser is
// more lenient in ways this one is not (single-quoted strings; NaN and
// Infinity in schema_of_json), and where the text shows one of those the
// function refuses with UNSUPPORTED_JSON_SYNTAX rather than answer differently.

import (
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/xogtatech/artio-etl/internal/frame"
)

type jnode struct {
	kind  byte // o object, a array, s string, n number, b bool, z null
	s     string
	b     bool
	keys  []string
	vals  []*jnode // object members, parallel to keys
	elems []*jnode
}

type jparser struct {
	strictCtl bool // reject raw control characters in strings
	src       string
	pos       int
	depth     int
}

func (p *jparser) ws() {
	for p.pos < len(p.src) {
		switch p.src[p.pos] {
		case ' ', '\t', '\n', '\r':
			p.pos++
		default:
			return
		}
	}
}

// parseJSONFirst parses the first JSON value in text and ignores whatever
// follows it.
func parseJSONFirst(text string) (*jnode, error) { return parseJSON(text, false) }

func parseJSON(text string, strictCtl bool) (*jnode, error) {
	p := &jparser{src: text, strictCtl: strictCtl}
	p.ws()
	if p.pos >= len(p.src) {
		return nil, fmt.Errorf("no content")
	}
	return p.value()
}

func (p *jparser) value() (*jnode, error) {
	p.depth++
	defer func() { p.depth-- }()
	if p.depth > 1000 {
		return nil, fmt.Errorf("nesting too deep")
	}
	if p.pos >= len(p.src) {
		return nil, fmt.Errorf("unexpected end")
	}
	switch c := p.src[p.pos]; {
	case c == '{':
		p.pos++
		n := &jnode{kind: 'o'}
		p.ws()
		if p.pos < len(p.src) && p.src[p.pos] == '}' {
			p.pos++
			return n, nil
		}
		for {
			p.ws()
			if p.pos >= len(p.src) || p.src[p.pos] != '"' {
				return nil, fmt.Errorf("expected a field name")
			}
			k, err := p.str()
			if err != nil {
				return nil, err
			}
			p.ws()
			if p.pos >= len(p.src) || p.src[p.pos] != ':' {
				return nil, fmt.Errorf("expected ':'")
			}
			p.pos++
			p.ws()
			v, err := p.value()
			if err != nil {
				return nil, err
			}
			n.keys, n.vals = append(n.keys, k), append(n.vals, v)
			p.ws()
			if p.pos >= len(p.src) {
				return nil, fmt.Errorf("unexpected end")
			}
			if p.src[p.pos] == ',' {
				p.pos++
				continue
			}
			if p.src[p.pos] == '}' {
				p.pos++
				return n, nil
			}
			return nil, fmt.Errorf("expected ',' or '}'")
		}
	case c == '[':
		p.pos++
		n := &jnode{kind: 'a'}
		p.ws()
		if p.pos < len(p.src) && p.src[p.pos] == ']' {
			p.pos++
			return n, nil
		}
		for {
			p.ws()
			v, err := p.value()
			if err != nil {
				return nil, err
			}
			n.elems = append(n.elems, v)
			p.ws()
			if p.pos >= len(p.src) {
				return nil, fmt.Errorf("unexpected end")
			}
			if p.src[p.pos] == ',' {
				p.pos++
				continue
			}
			if p.src[p.pos] == ']' {
				p.pos++
				return n, nil
			}
			return nil, fmt.Errorf("expected ',' or ']'")
		}
	case c == '"':
		s, err := p.str()
		if err != nil {
			return nil, err
		}
		return &jnode{kind: 's', s: s}, nil
	case c == 't' && strings.HasPrefix(p.src[p.pos:], "true"):
		p.pos += 4
		return &jnode{kind: 'b', b: true}, nil
	case c == 'f' && strings.HasPrefix(p.src[p.pos:], "false"):
		p.pos += 5
		return &jnode{kind: 'b'}, nil
	case c == 'n' && strings.HasPrefix(p.src[p.pos:], "null"):
		p.pos += 4
		return &jnode{kind: 'z'}, nil
	case c == '-' || (c >= '0' && c <= '9'):
		return p.number()
	}
	return nil, fmt.Errorf("unexpected character")
}

func (p *jparser) number() (*jnode, error) {
	start := p.pos
	if p.src[p.pos] == '-' {
		p.pos++
	}
	digits := func() int {
		n := 0
		for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
			p.pos++
			n++
		}
		return n
	}
	if p.pos < len(p.src) && p.src[p.pos] == '0' {
		p.pos++
		if p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
			return nil, fmt.Errorf("leading zero")
		}
	} else if digits() == 0 {
		return nil, fmt.Errorf("bad number")
	}
	if p.pos < len(p.src) && p.src[p.pos] == '.' {
		p.pos++
		if digits() == 0 {
			return nil, fmt.Errorf("bad number")
		}
	}
	if p.pos < len(p.src) && (p.src[p.pos] == 'e' || p.src[p.pos] == 'E') {
		p.pos++
		if p.pos < len(p.src) && (p.src[p.pos] == '+' || p.src[p.pos] == '-') {
			p.pos++
		}
		if digits() == 0 {
			return nil, fmt.Errorf("bad number")
		}
	}
	return &jnode{kind: 'n', s: p.src[start:p.pos]}, nil
}

func (p *jparser) str() (string, error) {
	p.pos++ // opening quote
	var b strings.Builder
	for p.pos < len(p.src) {
		c := p.src[p.pos]
		switch {
		case c == '"':
			p.pos++
			return b.String(), nil
		case c == '\\':
			p.pos++
			if p.pos >= len(p.src) {
				return "", fmt.Errorf("unterminated escape")
			}
			e := p.src[p.pos]
			p.pos++
			switch e {
			case '"', '\\', '/':
				b.WriteByte(e)
			case 'b':
				b.WriteByte('\b')
			case 'f':
				b.WriteByte('\f')
			case 'n':
				b.WriteByte('\n')
			case 'r':
				b.WriteByte('\r')
			case 't':
				b.WriteByte('\t')
			case 'u':
				r, err := p.hex4()
				if err != nil {
					return "", err
				}
				if utf16.IsSurrogate(r) && p.pos+1 < len(p.src) && p.src[p.pos] == '\\' && p.src[p.pos+1] == 'u' {
					save := p.pos
					p.pos += 2
					r2, err := p.hex4()
					if err == nil {
						if d := utf16.DecodeRune(r, r2); d != utf8.RuneError {
							b.WriteRune(d)
							continue
						}
					}
					p.pos = save
				}
				b.WriteRune(r)
			default:
				return "", fmt.Errorf("bad escape")
			}
		default:
			// Raw control characters are accepted inside strings, as Spark's
			// JSON factory does for get_json_object and json_tuple.
			if c < 0x20 && p.strictCtl {
				return "", fmt.Errorf("control character in string")
			}
			b.WriteByte(c)
			p.pos++
		}
	}
	return "", fmt.Errorf("unterminated string")
}

func (p *jparser) hex4() (rune, error) {
	if p.pos+4 > len(p.src) {
		return 0, fmt.Errorf("bad \\u escape")
	}
	n, err := strconv.ParseUint(p.src[p.pos:p.pos+4], 16, 32)
	if err != nil {
		return 0, fmt.Errorf("bad \\u escape")
	}
	p.pos += 4
	return rune(n), nil // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
}

// jsonText renders a node the way Spark's generator writes a copied value:
// compact, strings escaped minimally, numbers in their canonical form.
func jsonText(n *jnode) string {
	var b strings.Builder
	writeJNode(&b, n)
	return b.String()
}

func writeJNode(b *strings.Builder, n *jnode) {
	switch n.kind {
	case 'o':
		b.WriteByte('{')
		for i, k := range n.keys {
			if i > 0 {
				b.WriteByte(',')
			}
			writeJSONString(b, k)
			b.WriteByte(':')
			writeJNode(b, n.vals[i])
		}
		b.WriteByte('}')
	case 'a':
		b.WriteByte('[')
		for i, e := range n.elems {
			if i > 0 {
				b.WriteByte(',')
			}
			writeJNode(b, e)
		}
		b.WriteByte(']')
	case 's':
		writeJSONString(b, n.s)
	case 'n':
		b.WriteString(canonicalJSONNumber(n.s))
	case 'b':
		b.WriteString(strconv.FormatBool(n.b))
	default:
		b.WriteString("null")
	}
}

// canonicalJSONNumber is how Jackson writes a number it parsed: an integer as
// its digits (-0 is 0), anything with a fraction or exponent as a double.
func canonicalJSONNumber(tok string) string {
	if !strings.ContainsAny(tok, ".eE") {
		if tok == "-0" {
			return "0"
		}
		return tok
	}
	f, _ := strconv.ParseFloat(tok, 64)
	return javaDoubleString(f)
}

// jsonRefusal reports text this parser rejects but Spark's might accept.
func jsonRefusal(fn, text string, nonNumeric bool) error {
	if strings.Contains(text, "'") || (nonNumeric && (strings.Contains(text, "NaN") || strings.Contains(text, "Infinity"))) {
		return fmt.Errorf("UNSUPPORTED_JSON_SYNTAX: %s was given text that is not strict JSON and may be read "+
			"differently by Spark's lenient parser (single quotes or non-numeric numbers); it is refused rather than answered", fn)
	}
	return nil
}

func wantJSONText(fn string, o frame.Value) error {
	if o.Kind == frame.KindString {
		return nil
	}
	return mismatch(fn, fmt.Sprintf("UNEXPECTED_INPUT_TYPE: the first parameter requires the STRING type, however the value has the type %s", kindWord(o)))
}

func init() {
	// json_tuple(json, f1, f2, ...) is a generator in Spark: it yields one row
	// whose columns are named c0, c1, ... and are all strings. A generator has
	// no scalar form, so the engine's nearest shape is the same row as one
	// struct<c0:string, c1:string, ...>, which a document reads field by field.
	// Missing keys, JSON nulls, a malformed document and a null document are
	// all null columns, as in Spark; a nested value is its compact JSON text.
	register("json_tuple", "json", frame.KindStruct, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: json_tuple needs at least one field name")
		}
		fields := make([]string, len(args))
		fieldNull := make([]bool, len(args))
		for i, a := range args {
			if a.isNull() {
				fieldNull[i] = true
				continue
			}
			v := a.asValue()
			if v.Kind != frame.KindString {
				return frame.Value{}, mismatch("json_tuple", "NON_STRING_TYPE: all arguments must be strings")
			}
			fields[i] = v.S
		}
		var doc *jnode
		if !o.Null {
			if err := wantJSONText("json_tuple", o); err != nil {
				return frame.Value{}, err
			}
			var perr error
			doc, perr = parseJSONFirst(o.S)
			if perr != nil {
				if err := jsonRefusal("json_tuple", o.S, false); err != nil {
					return frame.Value{}, err
				}
				doc = nil
			}
		}
		names := make([]string, len(args))
		vals := make([]frame.Value, len(args))
		for i := range args {
			names[i] = "c" + strconv.Itoa(i)
			vals[i] = frame.NullOf(frame.KindString)
			if doc == nil || doc.kind != 'o' || fieldNull[i] {
				continue
			}
			for j, k := range doc.keys {
				if k != fields[i] {
					continue
				}
				v := doc.vals[j] // the last duplicate wins
				switch v.kind {
				case 'z':
					vals[i] = frame.NullOf(frame.KindString)
				case 's':
					vals[i] = frame.Str(v.s)
				default:
					vals[i] = frame.Str(jsonText(v))
				}
			}
		}
		return structValueOf(names, vals)
	})

	register("json_object_keys", "json", frame.KindList, false, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) > 0 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: json_object_keys takes the document alone")
		}
		if err := wantJSONText("json_object_keys", o); err != nil {
			return frame.Value{}, err
		}
		doc, err := parseJSONFirst(o.S)
		if err != nil {
			if rerr := jsonRefusal("json_object_keys", o.S, false); rerr != nil {
				return frame.Value{}, rerr
			}
			return frame.NullOf(frame.KindList), nil
		}
		if doc.kind != 'o' {
			return frame.NullOf(frame.KindList), nil
		}
		keys := make([]frame.Value, len(doc.keys))
		for i, k := range doc.keys {
			keys[i] = frame.Str(k)
		}
		return listValueTyped(keys, &frame.Field{Kind: frame.KindString}), nil
	})

	register("schema_of_json", "json", frame.KindString, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) > 0 {
			return frame.Value{}, fmt.Errorf("UNSUPPORTED_OPTION: schema_of_json options are not implemented by this engine")
		}
		if o.Null {
			return frame.Value{}, mismatch("schema_of_json", "UNEXPECTED_NULL: the json must not be null")
		}
		if err := wantJSONText("schema_of_json", o); err != nil {
			return frame.Value{}, err
		}
		if strings.TrimSpace(o.S) == "" {
			return frame.Str("STRING"), nil
		}
		doc, err := parseJSON(o.S, true)
		if err != nil {
			if rerr := jsonRefusal("schema_of_json", o.S, true); rerr != nil {
				return frame.Value{}, rerr
			}
			return frame.Value{}, fmt.Errorf("MALFORMED_JSON: schema_of_json could not parse the document: %v", err)
		}
		t := canonicalJType(inferJType(doc))
		if t == nil {
			t = fallbackJType(inferJType(doc))
		}
		return frame.Str(t.ddl()), nil
	})
}

// ---- schema inference ----------------------------------------------------------

const (
	jtNull = iota
	jtBool
	jtLong
	jtDouble
	jtDecimal
	jtString
	jtArray
	jtStruct
)

type jtype struct {
	kind   int
	prec   int
	scale  int
	elem   *jtype
	names  []string
	fields []*jtype
}

func inferJType(n *jnode) *jtype {
	switch n.kind {
	case 'z':
		return &jtype{kind: jtNull}
	case 'b':
		return &jtype{kind: jtBool}
	case 's':
		return &jtype{kind: jtString}
	case 'n':
		if strings.ContainsAny(n.s, ".eE") {
			return &jtype{kind: jtDouble}
		}
		bi, _ := new(big.Int).SetString(n.s, 10)
		if bi.IsInt64() {
			return &jtype{kind: jtLong}
		}
		digits := len(strings.TrimPrefix(n.s, "-"))
		if digits > 38 {
			return &jtype{kind: jtDouble}
		}
		return &jtype{kind: jtDecimal, prec: digits}
	case 'a':
		el := &jtype{kind: jtNull}
		for _, e := range n.elems {
			el = mergeJType(el, inferJType(e))
		}
		return &jtype{kind: jtArray, elem: el}
	}
	t := &jtype{kind: jtStruct}
	idx := make([]int, len(n.keys))
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool { return n.keys[idx[a]] < n.keys[idx[b]] })
	for _, i := range idx {
		t.names = append(t.names, n.keys[i])
		t.fields = append(t.fields, inferJType(n.vals[i]))
	}
	return t
}

// decimalOf reads a long or a decimal as a decimal, as Spark widens them.
func decimalOf(t *jtype) (prec, scale int) {
	if t.kind == jtLong {
		return 20, 0
	}
	return t.prec, t.scale
}

func mergeJType(a, b *jtype) *jtype {
	switch {
	case a.kind == jtNull:
		return b
	case b.kind == jtNull:
		return a
	case a.kind == b.kind && a.kind != jtDecimal && a.kind != jtArray && a.kind != jtStruct:
		return a
	}
	isNum := func(t *jtype) bool { return t.kind == jtLong || t.kind == jtDouble || t.kind == jtDecimal }
	if isNum(a) && isNum(b) {
		if a.kind == jtDouble || b.kind == jtDouble {
			return &jtype{kind: jtDouble}
		}
		ap, as := decimalOf(a)
		bp, bs := decimalOf(b)
		scale := as
		if bs > scale {
			scale = bs
		}
		rng := ap - as
		if bp-bs > rng {
			rng = bp - bs
		}
		if rng+scale > 38 {
			return &jtype{kind: jtDouble}
		}
		if a.kind == jtLong && b.kind == jtLong {
			return &jtype{kind: jtLong}
		}
		return &jtype{kind: jtDecimal, prec: rng + scale, scale: scale}
	}
	if a.kind == jtArray && b.kind == jtArray {
		return &jtype{kind: jtArray, elem: mergeJType(a.elem, b.elem)}
	}
	if a.kind == jtStruct && b.kind == jtStruct {
		byName := map[string]*jtype{}
		var order []string
		for _, side := range []*jtype{a, b} {
			for i, n := range side.names {
				if prev, ok := byName[n]; ok {
					byName[n] = mergeJType(prev, side.fields[i])
				} else {
					byName[n] = side.fields[i]
					order = append(order, n)
				}
			}
		}
		sort.Strings(order)
		t := &jtype{kind: jtStruct}
		for _, n := range order {
			t.names = append(t.names, n)
			t.fields = append(t.fields, byName[n])
		}
		return t
	}
	return &jtype{kind: jtString}
}

// canonicalJType drops what Spark's inference drops: fields with no name,
// empty structs, and arrays of them; a null type becomes string. A nil result
// means "nothing left".
func canonicalJType(t *jtype) *jtype {
	switch t.kind {
	case jtNull:
		return &jtype{kind: jtString}
	case jtArray:
		el := canonicalJType(t.elem)
		if el == nil {
			return nil
		}
		return &jtype{kind: jtArray, elem: el}
	case jtStruct:
		out := &jtype{kind: jtStruct}
		for i, n := range t.names {
			if n == "" {
				continue
			}
			if f := canonicalJType(t.fields[i]); f != nil {
				out.names, out.fields = append(out.names, n), append(out.fields, f)
			}
		}
		if len(out.names) == 0 {
			return nil
		}
		return out
	}
	return t
}

func (t *jtype) ddl() string {
	switch t.kind {
	case jtBool:
		return "BOOLEAN"
	case jtLong:
		return "BIGINT"
	case jtDouble:
		return "DOUBLE"
	case jtDecimal:
		return fmt.Sprintf("DECIMAL(%d,%d)", t.prec, t.scale)
	case jtArray:
		return "ARRAY<" + t.elem.ddl() + ">"
	case jtStruct:
		parts := make([]string, len(t.names))
		for i, n := range t.names {
			parts[i] = quoteIdent(n) + ": " + t.fields[i].ddl()
		}
		return "STRUCT<" + strings.Join(parts, ", ") + ">"
	}
	return "STRING"
}

func quoteIdent(n string) string {
	plain := n != ""
	for i, r := range n {
		if !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || (i > 0 && r >= '0' && r <= '9')) {
			plain = false
		}
	}
	if plain {
		return n
	}
	return "`" + strings.ReplaceAll(n, "`", "``") + "`"
}

// fallbackJType is what a root type with nothing left becomes: the shape
// survives (an array stays an array) and the empty struct stands in.
func fallbackJType(t *jtype) *jtype {
	if t.kind == jtArray {
		return &jtype{kind: jtArray, elem: fallbackJType(t.elem)}
	}
	return &jtype{kind: jtStruct}
}
