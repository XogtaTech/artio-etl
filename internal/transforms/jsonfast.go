package transforms

import (
	"encoding/json"
	"unicode/utf8"
	"unsafe"
)

// jsonFastGet answers get_json_object for the common case without decoding the
// document into Go values: a path of object keys, over a payload that is valid
// JSON, ending at a string with no escapes, a number, or a boolean or null. The
// decoder-and-map route allocated a map, a boxed value per member and a Decoder
// per cell; this one allocates nothing.
//
// It must agree with that route exactly, so it answers only where it can be
// sure it does and says ok=false otherwise, whereupon the caller runs the
// general path on the same cell:
//
//   - the whole payload is checked with json.Valid, so a payload the decoder
//     would reject (null in SQL) or read only the first value of (trailing
//     text) is the general path's;
//   - a payload with invalid UTF-8 is the general path's, where the decoder
//     replaces the bytes;
//   - an escape in a key or in the selected string is the general path's, where
//     the decoder unescapes;
//   - the last of duplicate keys wins at each level, as in the decoder's map;
//   - a selected object or array is the general path's, which renders it
//     through json.Marshal's key order and escaping.
//
// found=false with ok=true is a missing path or a JSON null; both are SQL null.
func jsonFastGet(s string, keys []string) (val string, found, ok bool) {
	b := unsafe.Slice(unsafe.StringData(s), len(s))
	if !(jsonValidFast(s) || json.Valid(b)) || !utf8.ValidString(s) {
		return "", false, false
	}
	i := skipJSONSpace(s, 0)
	for _, key := range keys {
		if i >= len(s) || s[i] != '{' {
			return "", false, true // not an object: the path selects nothing
		}
		vs, ve, hit, clean := jsonObjectMember(s, i, key)
		if !clean {
			return "", false, false
		}
		if !hit {
			return "", false, true
		}
		i = vs
		_ = ve
	}
	if i >= len(s) {
		return "", false, false
	}
	switch c := s[i]; {
	case c == '"':
		end, esc := jsonStringEnd(s, i)
		if esc {
			return "", false, false
		}
		return s[i+1 : end], true, true
	case c == '{' || c == '[':
		return "", false, false
	default:
		end := jsonScalarEnd(s, i)
		lit := s[i:end]
		if lit == "null" {
			return "", false, true
		}
		return lit, true, true
	}
}

func skipJSONSpace(s string, i int) int {
	for i < len(s) && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r') {
		i++
	}
	return i
}

// jsonStringEnd is the index of the closing quote of the string opening at i,
// and whether the string contains an escape.
func jsonStringEnd(s string, i int) (end int, escaped bool) {
	for j := i + 1; j < len(s); j++ {
		switch s[j] {
		case '"':
			return j, escaped
		case '\\':
			escaped = true
			j++
		}
	}
	return len(s), escaped
}

func jsonScalarEnd(s string, i int) int {
	for i < len(s) {
		switch s[i] {
		case ',', '}', ']', ' ', '\t', '\n', '\r':
			return i
		}
		i++
	}
	return i
}

// jsonValueEnd is the index just past the value starting at i.
func jsonValueEnd(s string, i int) int {
	switch s[i] {
	case '"':
		end, _ := jsonStringEnd(s, i)
		return end + 1
	case '{', '[':
		depth := 0
		for j := i; j < len(s); j++ {
			switch s[j] {
			case '"':
				end, _ := jsonStringEnd(s, j)
				j = end
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return j + 1
				}
			}
		}
		return len(s)
	}
	return jsonScalarEnd(s, i)
}

// jsonObjectMember finds the last member named key in the object opening at i.
// clean is false when a key had an escape and the question cannot be answered
// here.
func jsonObjectMember(s string, i int, key string) (vs, ve int, hit, clean bool) {
	i = skipJSONSpace(s, i+1)
	for i < len(s) && s[i] != '}' {
		if s[i] != '"' {
			return 0, 0, false, false
		}
		kend, esc := jsonStringEnd(s, i)
		if esc {
			return 0, 0, false, false
		}
		name := s[i+1 : kend]
		i = skipJSONSpace(s, kend+1)
		if i >= len(s) || s[i] != ':' {
			return 0, 0, false, false
		}
		i = skipJSONSpace(s, i+1)
		end := jsonValueEnd(s, i)
		if name == key {
			vs, ve, hit = i, end, true
		}
		i = skipJSONSpace(s, end)
		if i < len(s) && s[i] == ',' {
			i = skipJSONSpace(s, i+1)
		}
	}
	return vs, ve, hit, true
}

// jsonValidFast reports true only for text that is certainly one valid JSON
// value (RFC 8259, as encoding/json reads it, the UTF-8 check aside). False
// means "not proven": the caller asks json.Valid, which stays the authority
// for the documents this strict single pass declines (nesting beyond 64, or
// anything malformed).
func jsonValidFast(s string) bool {
	i := skipJSONSpace(s, 0)
	i, ok := jsonValidValue(s, i, 0)
	if !ok {
		return false
	}
	return skipJSONSpace(s, i) == len(s)
}

func jsonValidValue(s string, i, depth int) (int, bool) {
	if i >= len(s) || depth > 64 {
		return 0, false
	}
	switch c := s[i]; {
	case c == '{':
		i = skipJSONSpace(s, i+1)
		if i < len(s) && s[i] == '}' {
			return i + 1, true
		}
		for {
			if i >= len(s) || s[i] != '"' {
				return 0, false
			}
			var ok bool
			if i, ok = jsonValidString(s, i); !ok {
				return 0, false
			}
			i = skipJSONSpace(s, i)
			if i >= len(s) || s[i] != ':' {
				return 0, false
			}
			i = skipJSONSpace(s, i+1)
			if i, ok = jsonValidValue(s, i, depth+1); !ok {
				return 0, false
			}
			i = skipJSONSpace(s, i)
			if i >= len(s) {
				return 0, false
			}
			if s[i] == '}' {
				return i + 1, true
			}
			if s[i] != ',' {
				return 0, false
			}
			i = skipJSONSpace(s, i+1)
		}
	case c == '[':
		i = skipJSONSpace(s, i+1)
		if i < len(s) && s[i] == ']' {
			return i + 1, true
		}
		for {
			var ok bool
			if i, ok = jsonValidValue(s, i, depth+1); !ok {
				return 0, false
			}
			i = skipJSONSpace(s, i)
			if i >= len(s) {
				return 0, false
			}
			if s[i] == ']' {
				return i + 1, true
			}
			if s[i] != ',' {
				return 0, false
			}
			i = skipJSONSpace(s, i+1)
		}
	case c == '"':
		return jsonValidString(s, i)
	case c == '-' || (c >= '0' && c <= '9'):
		return jsonValidNumber(s, i)
	case c == 't':
		if len(s)-i >= 4 && s[i:i+4] == "true" {
			return i + 4, true
		}
	case c == 'f':
		if len(s)-i >= 5 && s[i:i+5] == "false" {
			return i + 5, true
		}
	case c == 'n':
		if len(s)-i >= 4 && s[i:i+4] == "null" {
			return i + 4, true
		}
	}
	return 0, false
}

func jsonValidString(s string, i int) (int, bool) {
	for j := i + 1; j < len(s); j++ {
		switch c := s[j]; {
		case c == '"':
			return j + 1, true
		case c < 0x20:
			return 0, false
		case c == '\\':
			j++
			if j >= len(s) {
				return 0, false
			}
			switch s[j] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
			case 'u':
				if len(s)-j < 5 {
					return 0, false
				}
				for _, h := range []byte(s[j+1 : j+5]) {
					if !(h >= '0' && h <= '9' || h >= 'a' && h <= 'f' || h >= 'A' && h <= 'F') {
						return 0, false
					}
				}
				j += 4
			default:
				return 0, false
			}
		}
	}
	return 0, false
}

func jsonValidNumber(s string, i int) (int, bool) {
	if s[i] == '-' {
		i++
	}
	if i >= len(s) {
		return 0, false
	}
	if s[i] == '0' {
		i++
	} else if s[i] >= '1' && s[i] <= '9' {
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	} else {
		return 0, false
	}
	if i < len(s) && s[i] == '.' {
		i++
		d := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == d {
			return 0, false
		}
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		d := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == d {
			return 0, false
		}
	}
	return i, true
}
