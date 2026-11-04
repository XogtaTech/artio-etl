package contract

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// UnmarshalJSON reads an argument and types its literal the way Spark types a
// SQL literal: 2 is an integer, 2.0 and 2e3 are doubles. encoding/json would
// hand every number over as a float64, and an integer literal that arrives as a
// double is a different value (date_add needs an integer, try_element_at needs
// an integer index, and lead's default is stored through the column's type).
func (a *Arg) UnmarshalJSON(raw []byte) error {
	var wire struct {
		Kind  string          `json:"kind"`
		Value json.RawMessage `json:"value"`
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		return err
	}
	a.Kind = wire.Kind
	a.Value = nil
	if len(wire.Value) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(wire.Value))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return err
	}
	typed, err := TypeLiteral(v)
	if err != nil {
		return err
	}
	a.Value = typed
	return nil
}

// TypeLiteral converts a value decoded with UseNumber into the Go types the
// engine reads: int64 for a number written without a fraction or exponent,
// float64 for any other number, and the same applied inside arrays and objects.
// An integer beyond int64 has no integer type here and becomes a float64.
func TypeLiteral(v any) (any, error) {
	switch t := v.(type) {
	case json.Number:
		return typeNumber(t)
	case []any:
		for i := range t {
			x, err := TypeLiteral(t[i])
			if err != nil {
				return nil, err
			}
			t[i] = x
		}
		return t, nil
	case map[string]any:
		for k := range t {
			x, err := TypeLiteral(t[k])
			if err != nil {
				return nil, err
			}
			t[k] = x
		}
		return t, nil
	}
	return v, nil
}

func typeNumber(n json.Number) (any, error) {
	s := n.String()
	if !strings.ContainsAny(s, ".eE") {
		if i, err := n.Int64(); err == nil {
			return i, nil
		}
	}
	f, err := n.Float64()
	if err != nil {
		return nil, fmt.Errorf("%q is not a number this engine can read", s)
	}
	return f, nil
}
