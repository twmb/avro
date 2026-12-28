package avro

import (
	"iter"
	"strconv"
	"unicode/utf8"
)

// canonicalBytes returns the Parsing Canonical Form of s, with the escapes that
// appendCanonString has, as in Java.
func (s *Schema) canonicalBytes() []byte {
	w := canonWriter{own: s.textDefines, seen: map[nameKey]bool{}}
	return w.write(make([]byte, 0, 256), s.node)
}

// canonChunks yields the canonical form in pieces of about 4 KiB, or more for
// one long string or enum.
func (s *Schema) canonChunks() iter.Seq[[]byte] {
	return func(yield func([]byte) bool) {
		w := canonWriter{own: s.textDefines, seen: map[nameKey]bool{}, flush: yield}
		if dst := w.write(make([]byte, 0, 4096), s.node); !w.stopped && len(dst) > 0 {
			yield(dst)
		}
	}
}

// canonEqual reports whether a and b have the same canonical form, where the
// texts of both define every type that they name.
func canonEqual(a, b *Schema) bool {
	return sameCompiledTypes(a.node, b.node, func(_, _ *schemaNode) bool { return true }, make(map[[2]*schemaNode]bool))
}

// appendCanonName appends the fullname of k as a string.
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

// canonWriter writes a named type's definition the first time, and its name
// after that, as in Java.
type canonWriter struct {
	own  map[nameKey]bool // Schema.textDefines
	seen map[nameKey]bool // the definitions written so far

	// flush, if set, takes what we wrote, and we then reuse the buffer. We stop
	// once it returns false.
	flush   func([]byte) bool
	stopped bool
}

// write writes n in PCF key order. A kind always has its key, even an empty
// one: a record with no "fields" does not parse.
func (w *canonWriter) write(dst []byte, n *schemaNode) []byte {
	if w.flush != nil && len(dst) >= 4096 {
		w.stopped = w.stopped || !w.flush(dst)
		dst = dst[:0]
	}
	if w.stopped {
		return dst
	}
	if n == nil {
		return appendCanonString(dst, "") // the zero Schema
	}
	if n.kind == "union" {
		dst = append(dst, '[')
		for i, b := range n.branches {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = w.write(dst, b)
		}
		return append(dst, ']')
	}
	if !isComplexKind(n.kind) {
		return appendCanonString(dst, n.kind)
	}
	dst = append(dst, '{')
	if isNamedKind(n.kind) {
		// Nothing can reference the empty name, which [WithLaxNames] can allow.
		if n.name != (nameKey{}) {
			if w.seen[n.name] || w.own != nil && !w.own[n.name] {
				return appendCanonName(dst[:len(dst)-1], n.name)
			}
			w.seen[n.name] = true
		}
		dst = append(appendCanonName(append(dst, `"name":`...), n.name), ',')
	}
	dst = appendCanonString(append(dst, `"type":`...), n.kind)
	switch n.kind {
	case "record":
		dst = append(dst, `,"fields":[`...)
		for i, f := range n.fields {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendCanonString(append(dst, `{"name":`...), f.name)
			dst = append(w.write(append(dst, `,"type":`...), f.node), '}')
		}
		dst = append(dst, ']')
	case "enum":
		dst = appendCanonStringArray(append(dst, `,"symbols":`...), n.symbols)
	case "array":
		dst = w.write(append(dst, `,"items":`...), n.items)
	case "map":
		dst = w.write(append(dst, `,"values":`...), n.values)
	case "fixed":
		dst = strconv.AppendInt(append(dst, `,"size":`...), int64(n.size), 10)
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

// appendCanonString appends s as a string, where only a quote, a backslash, and
// control characters are escaped. encoding/json always escapes U+2028 and
// U+2029 as well, which would change the fingerprint. Invalid UTF-8 becomes
// U+FFFD, as in encoding/json.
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
