package avro

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unsafe"
)

// maxJSONValueNesting is how deep decodeSchemaAny goes, the same as
// encoding/json. A schema's text has the far lower maxSchemaJSONDepth, but a
// default in a struct tag does not.
const maxJSONValueNesting = 10000

var errJSONValueTooDeep = errors.New("exceeded max depth")

// decodeSchemaAny decodes one JSON value as encoding/json does into an any, but
// with a json.Number for each number. Only the type of a default says how to
// parse it: a "-0" as an int64 would lose its sign, and a long literal would
// get shorter and pass the length cap.
//
// A number or a string without escapes is a substring of schema, which a
// [Schema] keeps anyway.
func decodeSchemaAny(schema string) (any, error) { return decodeJSONText(schema, false) }

// unmarshalAnyPreservePrecision is decodeSchemaAny with each number as
// normalizeJSONNumber has it.
func unmarshalAnyPreservePrecision(schema string) (any, error) { return decodeJSONText(schema, true) }

func decodeJSONText(schema string, goNumbers bool) (any, error) {
	s := &jsonScanner{data: unsafe.Slice(unsafe.StringData(schema), len(schema)), replaceUTF8: true, goNumbers: goNumbers}
	v, err := s.value(0)
	if err == nil {
		if s.skipWhitespace(); s.pos < len(s.data) {
			return nil, errors.New("invalid schema: unexpected trailing content")
		}
		return v, nil
	}
	// The error of encoding/json is io.EOF for text with no value, and
	// io.ErrUnexpectedEOF for text that ends inside one.
	if jerr := json.NewDecoder(strings.NewReader(schema)).Decode(new(json.RawMessage)); jerr != nil && err != errJSONValueTooDeep {
		err = jerr
	}
	return nil, fmt.Errorf("invalid schema json: %w", err)
}

// value decodes the next value. Only an array or an object counts toward depth,
// as in encoding/json.
func (s *jsonScanner) value(depth int) (any, error) {
	switch p := s.peek(); p {
	case 't', 'f':
		return s.consumeBool()
	case 'n':
		return nil, s.consumeNull()
	case '"':
		return s.consumeStringZeroCopy()
	case '[', '{':
		if depth == maxJSONValueNesting {
			return nil, errJSONValueTooDeep
		}
		s.pos++
		if p == '[' {
			a := []any{} // not nil if empty
			for {
				if more, err := s.next(len(a), ']'); !more {
					return a, err
				}
				v, err := s.value(depth + 1)
				if err != nil {
					return nil, err
				}
				a = append(a, v)
			}
		}
		m := make(map[string]any)
		for i := 0; ; i++ {
			if more, err := s.next(i, '}'); !more {
				return m, err
			}
			k, err := s.consumeStringZeroCopy()
			if err == nil {
				err = s.expect(':')
			}
			if err == nil {
				m[k], err = s.value(depth + 1) // the last of two equal keys wins
			}
			if err != nil {
				return nil, err
			}
		}
	}
	n, err := s.consumeNumber()
	if err == nil && s.goNumbers {
		return normalizeJSONNumber(n), nil
	}
	return n, err
}
