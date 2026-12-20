package avro

import (
	"bytes"
	"iter"
	"strconv"
	"unicode/utf8"
)

// canonicalBytes writes the stripped schema tree root as its Parsing Canonical
// Form. Strings go out as raw UTF-8 per the PCF [STRINGS] rule: only the
// mandatory JSON escapes (quote, backslash, controls) are escaped, and <, >, &,
// U+2028, and U+2029 go out verbatim, matching Java's SchemaNormalization.
func canonicalBytes(root aschema) []byte {
	w := canonWriter{defs: map[nameKey]*aobject{}, seen: map[nameKey]bool{}}
	collectCanonDefs(root, w.defs)
	return w.schema(make([]byte, 0, 256), &root)
}

// canonChunks yields root's canonical form in pieces of about 4 KiB, so that a
// reader of the form does not keep all of it in memory. A piece is longer where
// one string, or one enum's symbols, is longer.
func canonChunks(root aschema) iter.Seq[[]byte] {
	return func(yield func([]byte) bool) {
		w := canonWriter{defs: map[nameKey]*aobject{}, seen: map[nameKey]bool{}, flush: yield}
		collectCanonDefs(root, w.defs)
		if dst := w.schema(make([]byte, 0, 4096), &root); !w.stopped && len(dst) > 0 {
			yield(dst)
		}
	}
}

// canonEqual reports whether a and b have the same canonical form. We compare
// the two forms as we write them, so neither is built whole.
func canonEqual(a, b aschema) bool {
	next, stop := iter.Pull(canonChunks(b))
	defer stop()
	var pend []byte // what b wrote that we have not compared yet
	equal := true
	for p := range canonChunks(a) {
		for len(p) > 0 {
			if len(pend) == 0 {
				c, ok := next()
				if !ok {
					equal = false
					break
				}
				pend = c
			}
			n := min(len(p), len(pend))
			if !bytes.Equal(p[:n], pend[:n]) {
				equal = false
				break
			}
			p, pend = p[n:], pend[n:]
		}
		if !equal {
			break
		}
	}
	if !equal || len(pend) > 0 {
		return false
	}
	for c, ok := next(); ok; c, ok = next() {
		if len(c) > 0 {
			return false
		}
	}
	return true
}

// appendCanonName appends k's fullname as a canonical string. The dot is
// ASCII, so escaping the namespace and the short name apart escapes the
// fullname.
func appendCanonName(dst []byte, k nameKey) []byte {
	if k.ns == "" {
		return appendCanonString(dst, k.short)
	}
	dst = appendCanonString(dst, k.ns)
	dst[len(dst)-1] = '.'
	n := len(dst)
	dst = appendCanonString(dst, k.short)
	return append(dst[:n], dst[n+1:]...) // drop the short name's opening quote
}

// canonWriter writes each named type's definition at its first occurrence in
// field-walk order and its fullname at every later one, Apache Avro's
// SchemaNormalization rule. The parse-time tree has the definition where the
// text defines it, which differs on a forward reference, and the parse
// writes each reference as the fullname that it bound.
type canonWriter struct {
	defs map[nameKey]*aobject // every definition, by name
	seen map[nameKey]bool     // the definitions written so far

	// flush, where set, takes what we wrote so far, and we write on into
	// the same buffer. stopped is set once flush returns false, and we write
	// nothing after that.
	flush   func([]byte) bool
	stopped bool
}

func (w *canonWriter) schema(dst []byte, s *aschema) []byte {
	if w.flush != nil && len(dst) >= 4096 {
		w.stopped = w.stopped || !w.flush(dst)
		dst = dst[:0]
	}
	if w.stopped {
		return dst
	}
	switch {
	case s.primitive != "" || s.ns != "":
		// A name outside defs is a real primitive, or a type defined outside
		// this schema (a SchemaCache cross-reference): we write it as is.
		k := nameKey{s.ns, s.primitive}
		if _, prim := serPrimitive[s.primitive]; !prim || k.ns != "" {
			if def := w.defs[k]; def != nil && !w.seen[def.key] {
				return w.object(dst, def)
			}
		}
		return appendCanonName(dst, k)
	case s.object != nil:
		if o := s.object; isNamedKind(o.Type) && o.key != (nameKey{}) && w.seen[o.key] {
			return appendCanonName(dst, o.key)
		}
		return w.object(dst, s.object)
	case s.union != nil:
		// Non-nil discriminates union-ness so a zero-branch union emits
		// `[]` rather than falling into the default arm.
		dst = append(dst, '[')
		for i := range s.union {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = w.schema(dst, &s.union[i])
		}
		return append(dst, ']')
	default:
		// An empty aschema cannot occur in a built canon tree; emit an
		// empty string so callers never see truncated JSON.
		return append(dst, '"', '"')
	}
}

// object writes an aobject in PCF key order, with the required-empty-array
// rules (record/error always emit "fields", enum always emits "symbols").
func (w *canonWriter) object(dst []byte, o *aobject) []byte {
	if isNamedKind(o.Type) && o.key != (nameKey{}) {
		w.seen[o.key] = true
	}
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
		dst = appendCanonName(dst, o.key)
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
			f := &o.Fields[i]
			dst = append(dst, `{"name":`...)
			dst = appendCanonString(dst, f.Name)
			dst = append(dst, `,"type":`...)
			dst = append(w.schema(dst, f.Type), '}')
		}
		dst = append(dst, ']')
	}

	if o.Type == "enum" {
		dst = key(dst, "symbols")
		dst = appendCanonStringArray(dst, o.Symbols)
	}
	if o.Items != nil {
		dst = key(dst, "items")
		dst = w.schema(dst, o.Items)
	}
	if o.Values != nil {
		dst = key(dst, "values")
		dst = w.schema(dst, o.Values)
	}
	if o.Size != nil {
		dst = key(dst, "size")
		dst = strconv.AppendInt(dst, int64(*o.Size), 10)
	}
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
