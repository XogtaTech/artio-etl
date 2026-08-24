package transforms

// JSON extraction: get_json_object and json_array_length.
//
// A column holding a JSON payload is how half the world's event data travels,
// so these run against the *string* form — no struct kinds required. The path
// language is Spark's documented subset of JSONPath:
//
//	$                 the whole document
//	.key  ['key']     object members, chained as deep as needed
//	[2]               array position
//	[*]               every element (objects spread their values)
//
// When a wildcard matches more than one value the answer is those values as a
// JSON array, which is also what Spark does. Missing paths answer null.
// Scalars render exactly as they appear in the document — strings keep their
// quotes, because that is what get_json_object has always returned and what
// downstream code compares against.

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

func init() {
	register("get_json_object", "json", frame.KindString, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: get_json_object needs a path")
		}
		if o.Null || args[0].isNull() {
			return frame.NullOf(frame.KindString), nil
		}
		segs, err := parseJSONPath(args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		doc, err := decodeJSON(o.String())
		if err != nil {
			return frame.NullOf(frame.KindString), nil // malformed payload answers null, not an error
		}
		found := walkJSONPath(doc, segs)
		switch {
		case len(found) == 0 || (len(found) == 1 && found[0] == nil):
			// A missing path and an explicit JSON null both answer SQL null,
			// which is what this Spark version does.
			return frame.NullOf(frame.KindString), nil
		case len(found) == 1:
			return frame.Str(renderJSON(found[0])), nil
		default:
			parts := make([]string, len(found))
			for i, v := range found {
				parts[i] = renderJSON(v)
			}
			return frame.Str("[" + strings.Join(parts, ",") + "]"), nil
		}
	})

	register("json_array_length", "json", frame.KindInt, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		// Spark 4.2 takes exactly one argument — there is no path parameter,
		// so accepting one would let a document run here and fail there.
		if len(args) > 0 {
			return frame.Value{}, fmt.Errorf(
				"ARGUMENT_COUNT: json_array_length takes the payload alone; "+
					"extract the array with get_json_object first")
		}
		if o.Null {
			return frame.NullOf(frame.KindInt), nil
		}
		// Malformed payloads and non-array roots answer SQL null, which is
		// what this Spark version does — not the -1 older docs describe.
		doc, derr := decodeJSON(o.String())
		if derr != nil {
			return frame.NullOf(frame.KindInt), nil
		}
		found := walkJSONPath(doc, nil)
		if len(found) != 1 {
			return frame.NullOf(frame.KindInt), nil
		}
		arr, ok := found[0].([]any)
		if !ok {
			return frame.NullOf(frame.KindInt), nil
		}
		return frame.Int(int64(len(arr))), nil
	})
}

type jsonSeg struct {
	key   string
	index int
	wild  bool
	isKey bool
}

// parseJSONPath reads the supported subset: `$` then a chain of `.key`,
// `['key']`, `[n]` and `[*]`.
func parseJSONPath(p string) ([]jsonSeg, error) {
	p = strings.TrimSpace(p)
	if p == "" || p[0] != '$' {
		return nil, fmt.Errorf(
			"INVALID_PATH: %q must start with $; this engine implements $, .key, [n], [*] and their chains", p)
	}
	var segs []jsonSeg
	rest := p[1:]
	for rest != "" {
		switch {
		case strings.HasPrefix(rest, ".*"):
			return nil, fmt.Errorf(
				"INVALID_PATH: %q uses .* over an object, which Spark answers with null; "+
					"use [*] over arrays instead", p)
		case rest[0] == '.':
			rest = rest[1:]
			end := strings.IndexAny(rest, ".[")
			var key string
			if end < 0 {
				key, rest = rest, ""
			} else {
				key, rest = rest[:end], rest[end:]
			}
			if key == "*" {
				segs = append(segs, jsonSeg{wild: true})
			} else {
				segs = append(segs, jsonSeg{key: key, isKey: true})
			}
		case strings.HasPrefix(rest, "[*]"):
			segs = append(segs, jsonSeg{wild: true})
			rest = rest[3:]
		case rest[0] == '[':
			end := strings.Index(rest, "]")
			if end < 0 {
				return nil, fmt.Errorf("INVALID_PATH: %q has an unterminated bracket", p)
			}
			inner := strings.Trim(strings.TrimSpace(rest[1:end]), "'\"")
			if n, err := strconv.Atoi(inner); err == nil {
				segs = append(segs, jsonSeg{index: n})
			} else {
				segs = append(segs, jsonSeg{key: inner, isKey: true})
			}
			rest = rest[end+1:]
		default:
			return nil, fmt.Errorf("INVALID_PATH: %q cannot be read at %q", p, rest)
		}
	}
	return segs, nil
}

// walkJSONPath collects every value the segments select.
func walkJSONPath(doc any, segs []jsonSeg) []any {
	current := []any{doc}
	for _, seg := range segs {
		var next []any
		if seg.wild {
			for _, cur := range current {
				switch t := cur.(type) {
				case []any:
					next = append(next, t...)
				case map[string]any:
					for _, v := range t {
						next = append(next, v)
					}
				}
			}
			current = next
			continue
		}
		for _, cur := range current {
			switch t := cur.(type) {
			case map[string]any:
				if seg.isKey {
					if v, ok := t[seg.key]; ok {
						next = append(next, v)
					}
				}
			case []any:
				if !seg.isKey && seg.index >= 0 && seg.index < len(t) {
					next = append(next, t[seg.index])
				}
			}
		}
		current = next
	}
	return current
}

// decodeJSON parses with UseNumber so every number renders back exactly as
// the payload wrote it — get_json_object answers with the document's own
// text, not a float that has been through a conversion.
func decodeJSON(s string) (any, error) {
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	return doc, nil
}

// renderJSON puts a selected value back on the wire the way Spark prints it:
// strings bare, numbers verbatim, objects and arrays compact.
func renderJSON(v any) string {
	if v == nil {
		return "null"
	}
	switch t := v.(type) {
	case json.Number:
		return string(t)
	case string:
		return t
	case bool:
		if t {
			return "true"
		}
		return "false"
	default:
		b, _ := json.Marshal(v)
		return string(b)
	}
}

func init() {
	register("from_json", "json", frame.KindString, true, func(o frame.Value, args []resolved) (frame.Value, error) {
		if len(args) < 1 {
			return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: from_json needs a schema")
		}
		if o.Null {
			return frame.NullOf(frame.KindString), nil
		}
		name, kind, err := singleFieldSchema(args[0].asString())
		if err != nil {
			return frame.Value{}, err
		}
		doc, derr := decodeJSON(o.String())
		if derr != nil {
			return frame.NullOf(frame.KindString), nil
		}
		obj, ok := doc.(map[string]any)
		if !ok {
			return frame.NullOf(frame.KindString), nil
		}
		raw, ok := obj[name]
		if !ok || raw == nil {
			return frame.NullOf(frame.KindString), nil
		}
		switch kind {
		case frame.KindInt:
			if n, ok := raw.(json.Number); ok {
				f, _ := n.Float64()
				return frame.Int(int64(f)), nil
			}
			return frame.NullOf(frame.KindInt), nil
		case frame.KindFloat:
			if n, ok := raw.(json.Number); ok {
				f, _ := n.Float64()
				return frame.Float(f), nil
			}
			return frame.NullOf(frame.KindFloat), nil
		case frame.KindBool:
			if b, ok := raw.(bool); ok {
				return frame.Bool(b), nil
			}
			return frame.NullOf(frame.KindBool), nil
		default:
			if s, ok := raw.(string); ok {
				return frame.Str(s), nil
			}
			return frame.Str(renderJSON(raw)), nil
		}
	})
}

// singleFieldSchema reads a one-column schema in either spelling — the DDL
// form `amount double` or the JSON struct form — which is the only from_json
// schema this engine's value model can honour.
func singleFieldSchema(ddl string) (string, frame.Kind, error) {
	if strings.HasPrefix(strings.TrimSpace(ddl), "{") {
		return singleFieldSchemaJSON(ddl)
	}
	trimmed := strings.TrimSuffix(strings.TrimSpace(ddl), ">")
	trimmed = strings.TrimPrefix(strings.TrimPrefix(trimmed, "struct<"), "STRUCT<")
	fields := strings.Fields(trimmed)
	if len(fields) != 2 || strings.Contains(ddl, ",") {
		return "", frame.KindString, fmt.Errorf(
			"INVALID_SCHEMA: from_json supports exactly one primitive field (`field type`); "+
				"a multi-field record needs struct kinds this frame does not have")
	}
	return fields[0], ddlKind(fields[1]), nil
}

func singleFieldSchemaJSON(raw string) (string, frame.Kind, error) {
	var s struct {
		Type   string `json:"type"`
		Fields []struct {
			Name string `json:"name"`
			Type any    `json:"type"`
		} `json:"fields"`
	}
	if err := json.Unmarshal([]byte(raw), &s); err != nil || len(s.Fields) != 1 {
		return "", frame.KindString, fmt.Errorf(
			"INVALID_SCHEMA: from_json supports exactly one primitive field; "+
				"a multi-field record needs struct kinds this frame does not have")
	}
	typeName := s.Fields[0].Type
	if t, ok := typeName.(map[string]any); ok {
		typeName = t["type"]
	}
	name, _ := typeName.(string)
	if name == "" {
		return "", frame.KindString, fmt.Errorf("INVALID_SCHEMA: unreadable field type")
	}
	return s.Fields[0].Name, ddlKind(name), nil
}

// ddlKind maps a SQL type name onto this engine's kinds; anything it does not
// recognise arrives as text, which is how the sources treat vague types too.
func ddlKind(name string) frame.Kind {
	switch strings.ToUpper(strings.TrimSpace(name)) {
	case "INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT":
		return frame.KindInt
	case "FLOAT", "DOUBLE", "DECIMAL":
		return frame.KindFloat
	case "BOOLEAN":
		return frame.KindBool
	}
	return frame.KindString
}
