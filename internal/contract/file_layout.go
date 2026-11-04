package contract

import (
	"bytes"
	"encoding/json"
	"strings"
)

// FileLayout is a file source's `layout` object: how a fixed-width, EBCDIC or
// self-describing file is read. It mirrors the PySpark engine's LayoutSpec.
type FileLayout struct {
	// Kind is "copybook", "file-layout" or "extracted".
	Kind string `json:"kind"`
	// Ref is the repo path to the copybook or layout file; absent for extracted.
	Ref string `json:"ref,omitempty"`
}

// FileLayoutKinds are the values of source.layout.kind on a file source.
var FileLayoutKinds = map[string]bool{"copybook": true, "file-layout": true, "extracted": true}

// The key `layout` means two things in the schema: a file source's object, and
// a changetable cdc source's string (db2-sqlrep or generic). Source keeps the
// string in Layout and the object in FileLayout, so both decode and re-encode.
type sourcePlain Source

// UnmarshalJSON reads a source, sending an object `layout` to FileLayout and a
// string one to Layout.
func (s *Source) UnmarshalJSON(raw []byte) error {
	var wrap struct {
		*sourcePlain
		Layout json.RawMessage `json:"layout"`
	}
	p := sourcePlain{}
	wrap.sourcePlain = &p
	if err := json.Unmarshal(raw, &wrap); err != nil {
		return err
	}
	out := Source(p)
	lay := bytes.TrimSpace(wrap.Layout)
	switch {
	case len(lay) == 0 || string(lay) == "null":
	case lay[0] == '{':
		dec := json.NewDecoder(bytes.NewReader(lay))
		dec.DisallowUnknownFields()
		var fl FileLayout
		if err := dec.Decode(&fl); err != nil {
			return errAt("MALFORMED_DOCUMENT", "/source/layout", "%v", err)
		}
		out.FileLayout = &fl
	case lay[0] == '"':
		if err := json.Unmarshal(lay, &out.Layout); err != nil {
			return err
		}
	default:
		return errAt("MALFORMED_DOCUMENT", "/source/layout", "layout is an object (a file source) or a string (a changetable source)")
	}
	*s = out
	return nil
}

// MarshalJSON writes whichever form of `layout` the source holds.
func (s Source) MarshalJSON() ([]byte, error) {
	var wrap struct {
		sourcePlain
		Layout any `json:"layout,omitempty"`
	}
	wrap.sourcePlain = sourcePlain(s)
	switch {
	case s.FileLayout != nil:
		wrap.Layout = s.FileLayout
	case s.Layout != "":
		wrap.Layout = s.Layout
	}
	return json.Marshal(wrap)
}

// validateFileLayout applies the schema's rules for a file source's layout.
func (s Source) validateFileLayout(sp string) error {
	l := s.FileLayout
	if s.Layout != "" {
		return errAt("INVALID_LAYOUT", sp+"/layout", "a file source's layout is an object {kind, ref}, not the string %q", s.Layout)
	}
	if l != nil && !FileLayoutKinds[l.Kind] {
		return errAt("INVALID_LAYOUT", sp+"/layout/kind", "layout kind is copybook, file-layout or extracted, not %q", l.Kind)
	}
	need := func(kind string) error {
		if l == nil {
			return errAt("MISSING_LAYOUT", sp+"/layout", "a %s file needs a layout of kind %q", s.Format, kind)
		}
		if l.Kind != kind {
			return errAt("INVALID_LAYOUT", sp+"/layout/kind", "a %s file reads through a layout of kind %q, not %q", s.Format, kind, l.Kind)
		}
		if strings.TrimSpace(l.Ref) == "" {
			return errAt("MISSING_LAYOUT_REF", sp+"/layout/ref", "a layout of kind %q names the file it reads in ref", kind)
		}
		return nil
	}
	switch s.Format {
	case "ebcdic":
		return need("copybook")
	case "fixed":
		return need("file-layout")
	case "avro", "parquet", "orc":
		if l != nil {
			if l.Kind != "extracted" {
				return errAt("INVALID_LAYOUT", sp+"/layout/kind", "a %s file carries its own schema; its layout, if given, is kind \"extracted\"", s.Format)
			}
			if l.Ref != "" {
				return errAt("INVALID_LAYOUT", sp+"/layout/ref", "an extracted layout has no ref; a %s file carries its own schema", s.Format)
			}
		}
	case "csv":
		if l != nil {
			return errAt("INVALID_LAYOUT", sp+"/layout", "a csv file declares its columns in the block, not in a layout")
		}
	}
	return nil
}
