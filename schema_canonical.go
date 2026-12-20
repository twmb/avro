package avro

import (
	"strconv"
	"unicode/utf8"
)

// canonicalBytes serializes the first-occurrence-rewritten, stripped schema
// tree to its Parsing Canonical Form bytes in one O(n) pass. Strings go out
// as raw UTF-8 per the PCF [STRINGS] rule: only the mandatory JSON escapes
// (quote, backslash, controls) are escaped, and <, >, &, U+2028 and U+2029 go
// out verbatim, matching Java's SchemaNormalization.
func canonicalBytes(root aschema) []byte {
	dst := make([]byte, 0, 256)
	return appendCanonSchema(dst, &root)
}

func appendCanonSchema(dst []byte, s *aschema) []byte {
	switch {
	case s.primitive != "":
		return appendCanonString(dst, s.primitive)
	case s.object != nil:
		return appendCanonObject(dst, s.object)
	case s.union != nil:
		// Non-nil discriminates union-ness so a zero-branch union emits
		// `[]` rather than falling into the default arm.
		dst = append(dst, '[')
		for i := range s.union {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendCanonSchema(dst, &s.union[i])
		}
		return append(dst, ']')
	default:
		// An empty aschema cannot occur in a built canon tree; emit an
		// empty string so callers never see truncated JSON.
		return append(dst, '"', '"')
	}
}

// appendCanonObject writes an aobject in PCF key order, with the
// required-empty-array rules (record/error always emit "fields", enum always
// emits "symbols").
func appendCanonObject(dst []byte, o *aobject) []byte {
	dst = append(dst, '{')
	first := true
	key := func(dst []byte, k string) []byte {
		if !first {
			dst = append(dst, ',')
		}
		first = false
		dst = appendCanonString(dst, k)
		return append(dst, ':')
	}

	// A named kind always emits its name, including the empty fullname a
	// WithLaxNames fn can accept ("name":""), as fastavro's PCF does. Only a
	// named kind has a name in the canon tree.
	if isNamedKind(o.Type) {
		dst = key(dst, "name")
		dst = appendCanonString(dst, o.Name)
	}
	dst = key(dst, "type")
	dst = appendCanonString(dst, o.Type)

	// A kind that requires the key always emits it, even empty (a record
	// with no "fields" or an enum with no "symbols" is unparseable). In the
	// canon tree only a record has "fields" and only an enum has "symbols".
	if isRecordKind(o.Type) {
		dst = key(dst, "fields")
		dst = append(dst, '[')
		for i := range o.Fields {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendCanonField(dst, &o.Fields[i])
		}
		dst = append(dst, ']')
	}

	if o.Type == "enum" {
		dst = key(dst, "symbols")
		dst = appendCanonStringArray(dst, o.Symbols)
	}
	if o.Items != nil {
		dst = key(dst, "items")
		dst = appendCanonSchema(dst, o.Items)
	}
	if o.Values != nil {
		dst = key(dst, "values")
		dst = appendCanonSchema(dst, o.Values)
	}
	if o.Size != nil {
		dst = key(dst, "size")
		dst = strconv.AppendInt(dst, int64(*o.Size), 10)
	}
	return append(dst, '}')
}

// appendCanonField writes an afield, which in the canon tree has only a name
// and a type.
func appendCanonField(dst []byte, f *afield) []byte {
	dst = append(dst, `{"name":`...)
	dst = appendCanonString(dst, f.Name)
	dst = append(dst, `,"type":`...)
	dst = appendCanonSchema(dst, f.Type)
	return append(dst, '}')
}

func appendCanonStringArray(dst []byte, ss []string) []byte {
	dst = append(dst, '[')
	for i, s := range ss {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendCanonString(dst, s)
	}
	return append(dst, ']')
}

const hexDigits = "0123456789abcdef"

// appendCanonString writes s as a JSON string with only the mandatory escapes
// (PCF [STRINGS], i.e. raw UTF-8). We match encoding/json with
// SetEscapeHTML(false) and no U+2028/U+2029 escaping: <, >, &, the
// line/paragraph separators, and every other valid code point go out verbatim.
// Only ", \, and the control characters (< 0x20) are escaped, in the forms
// encoding/json uses. Invalid UTF-8 becomes U+FFFD, again matching
// encoding/json, so the canonical bytes and the fingerprint stay identical for
// every well-formed schema.
func appendCanonString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		if b := s[i]; b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' {
				i++
				continue
			}
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			switch b {
			case '"':
				dst = append(dst, '\\', '"')
			case '\\':
				dst = append(dst, '\\', '\\')
			case '\b':
				dst = append(dst, '\\', 'b')
			case '\f':
				dst = append(dst, '\\', 'f')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0xf])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, 0xef, 0xbf, 0xbd) // U+FFFD, as encoding/json emits
			i += size
			start = i
			continue
		}
		i += size
	}
	if start < len(s) {
		dst = append(dst, s[start:]...)
	}
	return append(dst, '"')
}
