package transforms

// to_binary, try_to_binary and the binary cast.
//
// The frame has no binary kind, so a binary value is carried as a string of
// its bytes — the same carrier unhex, unbase64 and encode already use, and the
// same known difference of type name ("binary-as-string" in
// testdata/conformance/known-divergences.json). The bytes themselves are what
// Spark returns.
//
// Formats are Spark's four, case-insensitively: hex, utf-8, utf8, base64. Any
// other format is refused the way Spark refuses it for to_binary (an analysis
// error) and answers null for try_to_binary, as Spark does.

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// castToBinary is CAST(x AS BINARY) under ANSI: only strings (and binary,
// which is a string here) convert. An integer is refused with the ANSI form of
// the message, every other type with the plain one.
func castToBinary(o frame.Value) (frame.Value, error) {
	if o.Kind == frame.KindString {
		return o, nil
	}
	if o.Kind == frame.KindInt {
		return frame.Value{}, fmt.Errorf(
			"DATATYPE_MISMATCH: CAST_WITH_CONF_SUGGESTION: cannot cast %q to \"BINARY\" with ANSI mode on", kindWordWide(o))
	}
	return frame.Value{}, fmt.Errorf(
		"DATATYPE_MISMATCH: CAST_WITHOUT_SUGGESTION: cannot cast %q to \"BINARY\"", kindWord(o))
}

var base64Strict = regexp.MustCompile(`^[A-Za-z0-9+/]*={0,2}$`)

func malformedBinary(text, format string) error {
	return fmt.Errorf("CONVERSION_INVALID_INPUT: the value %q ('%s') cannot be converted to \"BINARY\" because it is malformed. "+
		"Use `try_to_binary` to tolerate malformed input and return NULL instead", text, format)
}

// decodeBinary converts text by format. ok is false only for a format Spark
// does not know.
func decodeBinary(text, format string) (out string, known bool, err error) {
	switch strings.ToLower(format) {
	case "hex":
		s := text
		if len(s)%2 == 1 {
			s = "0" + s
		}
		b, derr := hex.DecodeString(s)
		if derr != nil {
			return "", true, malformedBinary(text, "HEX")
		}
		return string(b), true, nil
	case "utf-8", "utf8":
		return text, true, nil
	case "base64":
		// Spark's decoder skips whitespace between groups; this one does not
		// model that, so a payload with any is refused as its own error
		// rather than decoded differently from Spark.
		if strings.ContainsAny(text, " \t\r\n\f\v") {
			return "", true, fmt.Errorf("UNSUPPORTED_INPUT: base64 text containing whitespace is not decoded by this engine")
		}
		if !base64Strict.MatchString(text) {
			return "", true, malformedBinary(text, "BASE64")
		}
		pads := strings.Count(text, "=")
		body := strings.TrimRight(text, "=")
		if pads > 0 && (len(body)+pads)%4 != 0 || len(body)%4 == 1 {
			return "", true, malformedBinary(text, "BASE64")
		}
		b, derr := base64.RawStdEncoding.DecodeString(body)
		if derr != nil {
			return "", true, malformedBinary(text, "BASE64")
		}
		return string(b), true, nil
	}
	return "", false, nil
}

func init() {
	toBinary := func(name string, try bool) {
		register(name, "conversion", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
			if len(args) > 1 {
				return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: %s takes a string and an optional format", name)
			}
			format := "hex"
			if len(args) == 1 {
				if !args[0].lit {
					return frame.Value{}, mismatch(name, "NON_FOLDABLE_INPUT: the format must be a literal")
				}
				if args[0].isNull() {
					return frame.NullOf(frame.KindString), nil
				}
				format = args[0].asString()
			}
			if o.Kind != frame.KindString && o.Kind != frame.KindInt {
				if try {
					return frame.NullOf(frame.KindString), nil
				}
				return frame.Value{}, mismatch(name, fmt.Sprintf(
					"UNEXPECTED_INPUT_TYPE: the first parameter requires the STRING type, however the value has the type %s", kindWord(o)))
			}
			out, known, err := decodeBinary(o.String(), format)
			if !known {
				if try {
					return frame.NullOf(frame.KindString), nil
				}
				return frame.Value{}, mismatch(name, fmt.Sprintf(
					"INVALID_ARG_VALUE: the fmt value must be a case-insensitive STRING literal of 'hex', 'utf-8', 'utf8', or 'base64', but got '%s'", format))
			}
			if err != nil {
				if try && strings.HasPrefix(err.Error(), "CONVERSION_INVALID_INPUT") {
					return frame.NullOf(frame.KindString), nil
				}
				return frame.Value{}, err
			}
			return frame.Str(out), nil
		})
	}
	toBinary("to_binary", false)
	toBinary("try_to_binary", true)
}
