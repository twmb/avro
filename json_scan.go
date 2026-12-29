package avro

import (
	"encoding/json"
	"fmt"
	"unicode/utf8"
	"unsafe"
)

// jsonScanner reads the JSON tokens of data in order.
type jsonScanner struct {
	data []byte
	pos  int
	// replaceUTF8 has consumeStringRaw return a string with invalid UTF-8 as
	// one with escapes, and appendUnescaped then writes a U+FFFD for each
	// invalid byte. Such a string is otherwise an error.
	replaceUTF8 bool
	// goNumbers has value return each number as normalizeJSONNumber has it.
	goNumbers bool
}

func (s *jsonScanner) skipWhitespace() {
	for s.pos < len(s.data) {
		switch s.data[s.pos] {
		case ' ', '\t', '\n', '\r':
			s.pos++
		default:
			return
		}
	}
}

// peek returns the next non-whitespace byte, or 0 if at EOF.
func (s *jsonScanner) peek() byte {
	s.skipWhitespace()
	if s.pos >= len(s.data) {
		return 0
	}
	return s.data[s.pos]
}

// peekAt returns the byte n past the next token's start.
func (s *jsonScanner) peekAt(n int) byte {
	s.skipWhitespace()
	if s.pos+n >= len(s.data) {
		return 0
	}
	return s.data[s.pos+n]
}

func (s *jsonScanner) expect(b byte) error {
	s.skipWhitespace()
	if s.pos >= len(s.data) {
		return fmt.Errorf("avro json: unexpected EOF, expected %q", b)
	}
	if s.data[s.pos] != b {
		return fmt.Errorf("avro json: expected %q, got %q at offset %d", b, s.data[s.pos], s.pos)
	}
	s.pos++
	return nil
}

// next moves to item i of the array or object that closer ends, or past closer,
// where it returns false.
func (s *jsonScanner) next(i int, closer byte) (bool, error) {
	switch c := s.peek(); {
	case c == closer:
		s.pos++
		return false, nil
	case i == 0:
		return true, nil
	case c == ',':
		s.pos++
		return true, nil
	case s.pos == len(s.data):
		return false, s.expect(closer)
	}
	return false, fmt.Errorf("avro json: expected ',' or %q at offset %d", closer, s.pos)
}

func (s *jsonScanner) consumeNull() error {
	s.skipWhitespace()
	if s.pos+4 > len(s.data) || string(s.data[s.pos:s.pos+4]) != "null" {
		return fmt.Errorf("avro json: expected null at offset %d", s.pos)
	}
	s.pos += 4
	return nil
}

// consumeBareSpecialFloat consumes letters with an optional '-', for
// parseSpecialFloat.
func (s *jsonScanner) consumeBareSpecialFloat() string {
	s.skipWhitespace()
	start := s.pos
	if s.pos < len(s.data) && s.data[s.pos] == '-' {
		s.pos++
	}
	for s.pos < len(s.data) {
		c := s.data[s.pos]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') {
			s.pos++
			continue
		}
		break
	}
	return string(s.data[start:s.pos])
}

func (s *jsonScanner) consumeBool() (bool, error) {
	s.skipWhitespace()
	if s.pos+4 <= len(s.data) && string(s.data[s.pos:s.pos+4]) == "true" {
		s.pos += 4
		return true, nil
	}
	if s.pos+5 <= len(s.data) && string(s.data[s.pos:s.pos+5]) == "false" {
		s.pos += 5
		return false, nil
	}
	return false, fmt.Errorf("avro json: expected boolean at offset %d", s.pos)
}

// consumeStringRaw returns where the string's content starts and ends in
// s.data, with its escapes as they are.
func (s *jsonScanner) consumeStringRaw() (start, end int, hasEscapes bool, err error) {
	s.skipWhitespace()
	if s.pos >= len(s.data) || s.data[s.pos] != '"' {
		return 0, 0, false, fmt.Errorf("avro json: expected string at offset %d", s.pos)
	}
	s.pos++ // skip opening quote
	start = s.pos
	sawHighByte := false
	for s.pos < len(s.data) {
		b := s.data[s.pos]
		if b == '\\' {
			hasEscapes = true
			s.pos += 2 // skip escape + next char
			if s.pos > len(s.data) {
				return 0, 0, false, fmt.Errorf("avro json: unterminated escape at offset %d", s.pos-2)
			}
			continue
		}
		if b == '"' {
			end = s.pos
			s.pos++ // skip closing quote
			// JSON is UTF-8. We need not look at ASCII, nor at an escape, which
			// walkJSONEscapes checks.
			if sawHighByte && !utf8.Valid(s.data[start:end]) {
				if !s.replaceUTF8 {
					return 0, 0, false, fmt.Errorf("avro json: invalid UTF-8 in string at offset %d", start)
				}
				hasEscapes = true
			}
			return start, end, hasEscapes, nil
		}
		// RFC 8259: U+0000 to U+001F must be escaped.
		if b < 0x20 {
			return 0, 0, false, fmt.Errorf("avro json: unescaped control character %#x in string at offset %d", b, s.pos)
		}
		if b >= 0x80 {
			sawHighByte = true
		}
		s.pos++
	}
	return 0, 0, false, fmt.Errorf("avro json: unterminated string at offset %d", start-1)
}

// consumeStringZeroCopy returns a string backed by the scanner's input. You
// can write to the input of DecodeJSON after it returns, so its decoder must
// *not* store the string in output. A string with escapes is a copy.
func (s *jsonScanner) consumeStringZeroCopy() (string, error) {
	start, end, hasEscapes, err := s.consumeStringRaw()
	if err != nil {
		return "", err
	}
	if !hasEscapes {
		return unsafe.String(unsafe.SliceData(s.data[start:end]), end-start), nil
	}
	text, err := appendUnescaped(nil, s.data[start:end])
	return string(text), err
}

func (s *jsonScanner) consumeNumberBytes() ([]byte, error) {
	s.skipWhitespace()
	start := s.pos
	if s.pos < len(s.data) && s.data[s.pos] == '-' {
		s.pos++
	}
	if s.pos >= len(s.data) || s.data[s.pos] < '0' || s.data[s.pos] > '9' {
		return nil, fmt.Errorf("avro json: expected number at offset %d", start)
	}
	// RFC 8259: a number has no leading zero.
	if s.data[s.pos] == '0' && s.pos+1 < len(s.data) {
		next := s.data[s.pos+1]
		if next >= '0' && next <= '9' {
			return nil, fmt.Errorf("avro json: leading zeros not permitted at offset %d", start)
		}
	}
	for s.pos < len(s.data) {
		b := s.data[s.pos]
		if (b >= '0' && b <= '9') || b == '.' || b == 'e' || b == 'E' || b == '+' || b == '-' {
			s.pos++
			continue
		}
		break
	}
	return s.data[start:s.pos], nil
}

// skipValue skips the next value, and checks its whole grammar, or an unknown
// field could have what is an error elsewhere: 1.2.3, "\q", or [1,2,]. We take
// the same bare NaN and infinities that decodeJSONFloat does. A loop, with one
// byte for each open bracket, cannot overflow the stack.
func (s *jsonScanner) skipValue() error {
	var open []byte // the closer of each array and object we are in
	n := 0          // 0 before the first item of the innermost one
	for {
		if len(open) > 0 {
			closer := open[len(open)-1]
			more, err := s.next(n, closer)
			if err != nil {
				return err
			}
			n = 1
			if !more {
				if open = open[:len(open)-1]; len(open) == 0 {
					return nil
				}
				continue
			}
			if closer == '}' {
				if err := s.skipString(); err != nil {
					return err
				}
				if err := s.expect(':'); err != nil {
					return err
				}
			}
		}
		var err error
		switch p := s.peek(); {
		case p == '[' || p == '{':
			s.pos++
			open, n = append(open, p+2), 0 // ']' is '[' + 2, and '}' is '{' + 2
			continue
		case p == '"':
			err = s.skipString()
		case p == 't' || p == 'f':
			_, err = s.consumeBool()
		case p == 'n':
			err = s.consumeNull()
		case isBareSpecialFloatStart(s, p):
			// A '-' starts both a number and -Infinity.
			_, err = parseSpecialFloat(s.consumeBareSpecialFloat())
		default:
			_, err = s.consumeNumber()
		}
		if err != nil || len(open) == 0 {
			return err
		}
	}
}

// skipString checks the escapes too, which consumeStringRaw does not.
func (s *jsonScanner) skipString() error {
	start, end, hasEscapes, err := s.consumeStringRaw()
	if err != nil || !hasEscapes {
		return err
	}
	return walkJSONEscapes(s.data[start:end], func(rune) error { return nil })
}

// consumeNumber returns the next number, which aliases the input, and checks
// its grammar, which consumeNumberBytes does not.
func (s *jsonScanner) consumeNumber() (json.Number, error) {
	nb, err := s.consumeNumberBytes()
	if err != nil {
		return "", err
	}
	n := unsafe.String(unsafe.SliceData(nb), len(nb))
	if !isJSONNumber(n) {
		return "", fmt.Errorf("avro json: invalid JSON number %q", truncForError(n))
	}
	return json.Number(n), nil
}

// parseJSONInt parses the JSON number b as an integer of size bits.
func parseJSONInt(b []byte, bits int) (int64, error) {
	n, err := parseIntLenient(unsafe.String(unsafe.SliceData(b), len(b)), bits)
	if err != nil {
		return 0, fmt.Errorf("avro json: %w", err)
	}
	return n, nil
}

// walkJSONEscapes calls emit for each character of raw, a string's content. An
// Avro bytes has one byte for each character and not for each byte of UTF-8:
// U+00E9 is the byte 0xE9.
func walkJSONEscapes(raw []byte, emit func(r rune) error) error {
	for i := 0; i < len(raw); {
		if raw[i] != '\\' {
			// Invalid UTF-8, which only a schema's text can have here, is one
			// utf8.RuneError for each byte.
			r, size := utf8.DecodeRune(raw[i:])
			if err := emit(r); err != nil {
				return err
			}
			i += size
			continue
		}
		i++
		if i >= len(raw) {
			return fmt.Errorf("avro json: unterminated escape")
		}
		var r rune
		switch raw[i] {
		case '"', '\\', '/':
			r = rune(raw[i])
		case 'b':
			r = '\b'
		case 'f':
			r = '\f'
		case 'n':
			r = '\n'
		case 'r':
			r = '\r'
		case 't':
			r = '\t'
		case 'u':
			if i+4 >= len(raw) {
				return fmt.Errorf("avro json: short \\u escape")
			}
			var err error
			r, err = parseHex4(raw[i+1 : i+5])
			if err != nil {
				return err
			}
			i += 4
			if r >= 0xD800 && r <= 0xDBFF && i+2 < len(raw) && raw[i+1] == '\\' && raw[i+2] == 'u' {
				if i+6 < len(raw) {
					r2, err := parseHex4(raw[i+3 : i+7])
					if err == nil && r2 >= 0xDC00 && r2 <= 0xDFFF {
						r = 0x10000 + (r-0xD800)*0x400 + (r2 - 0xDC00)
						i += 6
					}
				}
			}
		default:
			// Java and fastavro refuse any other escape too.
			return fmt.Errorf("avro json: invalid escape sequence \\%c", raw[i])
		}
		if err := emit(r); err != nil {
			return err
		}
		i++
	}
	return nil
}

// appendUnescaped appends the text of raw, a string's content, to buf.
func appendUnescaped(buf, raw []byte) ([]byte, error) {
	err := walkJSONEscapes(raw, func(r rune) error {
		buf = utf8.AppendRune(buf, r)
		return nil
	})
	return buf, err
}

// scanAvroJSONBytes resolves a raw JSON string content into Avro bytes.
// In Avro's convention, each code point maps to a single byte (<= 255).
func scanAvroJSONBytes(raw []byte) ([]byte, error) {
	if len(raw) == 0 {
		return []byte{}, nil
	}
	var buf []byte
	err := walkJSONEscapes(raw, func(r rune) error {
		if r > 255 {
			return fmt.Errorf("avro json: \\u%04X exceeds byte range in bytes field", r)
		}
		buf = append(buf, byte(r))
		return nil
	})
	if err != nil {
		return nil, err
	}
	return buf, nil
}

func parseHex4(b []byte) (rune, error) {
	if len(b) < 4 {
		return 0, fmt.Errorf("avro json: short hex escape")
	}
	var r rune
	for _, c := range b[:4] {
		r <<= 4
		switch {
		case c >= '0' && c <= '9':
			r |= rune(c - '0')
		case c >= 'a' && c <= 'f':
			r |= rune(c - 'a' + 10)
		case c >= 'A' && c <= 'F':
			r |= rune(c - 'A' + 10)
		default:
			return 0, fmt.Errorf("avro json: invalid hex digit %q", c)
		}
	}
	return r, nil
}
