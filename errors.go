package avro

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
)

// SemanticError indicates a Go type is incompatible with an Avro schema type
// during encoding or decoding.
type SemanticError struct {
	// GoType is the Go type involved, if applicable.
	GoType reflect.Type
	// AvroType is the Avro schema type (e.g. "int", "record", "boolean").
	AvroType string
	// Field is the dotted path to the record field (e.g. "address.zip"),
	// if the error occurred within a record.
	Field string
	// Err is the underlying error.
	Err error
}

func (e *SemanticError) Error() string {
	gt := formatGoType(e.GoType)
	var s string
	switch {
	case e.Field != "" && gt != "" && e.AvroType != "":
		// A field's name has no length cap, so we cap it here. e.Field has all
		// of it.
		s = fmt.Sprintf("avro: field %s: cannot use %s with Avro type %s", truncForError(e.Field), gt, e.AvroType)
	case e.Field != "":
		// Without a type mismatch there is no Avro type, and a record in an any
		// has no Go type.
		s = fmt.Sprintf("avro: field %s", truncForError(e.Field))
		if e.Err == nil && e.AvroType != "" {
			s += ": unsupported Avro type " + e.AvroType
		}
	case gt != "" && e.AvroType != "":
		s = fmt.Sprintf("avro: cannot use %s with Avro type %s", gt, e.AvroType)
	case gt != "":
		s = fmt.Sprintf("avro: unsupported type %s", gt)
	case e.AvroType != "":
		s = fmt.Sprintf("avro: unsupported Avro type %s", e.AvroType)
	default:
		s = "avro: semantic error"
	}
	if e.Err != nil {
		s += ": " + causeText(e.Err)
	}
	return s
}

// causeText returns err's text without the "avro: " or "avro json: " that our
// own errors start with, so that a chain says it once.
func causeText(err error) string {
	s := err.Error()
	if t, ok := strings.CutPrefix(s, "avro: "); ok {
		return t
	}
	return strings.TrimPrefix(s, "avro json: ")
}

// causeError is an error "msg: cause" that unwraps to the cause.
type causeError struct {
	msg   string
	cause error
}

func (e *causeError) Error() string { return e.msg + ": " + causeText(e.cause) }
func (e *causeError) Unwrap() error { return e.cause }

// boundedError unwraps to the error whose message it shortens.
type boundedError struct {
	msg string
	err error
}

func (e *boundedError) Error() string { return e.msg }
func (e *boundedError) Unwrap() error { return e.err }

func formatGoType(t reflect.Type) string {
	if t == nil {
		return ""
	}
	return strings.ReplaceAll(t.String(), "interface {}", "any")
}

func (e *SemanticError) Unwrap() error { return e.Err }

// semErr is the error for a v that cannot be avroType. If v is a pointer, it is
// past maxIndirectDepth, which the error then says.
func semErr(v reflect.Value, avroType string) error {
	if v.Kind() == reflect.Pointer {
		return &SemanticError{GoType: v.Type(), AvroType: avroType, Err: errIndirectDeep}
	}
	return &SemanticError{GoType: v.Type(), AvroType: avroType}
}

func semErrW(v reflect.Value, avroType string, err error) error {
	return &SemanticError{GoType: v.Type(), AvroType: avroType, Err: err}
}

// semErrText is semErr for a string or an enum. If v's type has a text method
// for the other direction only, the error names the missing one.
func semErrText(v reflect.Value, avroType string, decode bool) error {
	switch enc, dec := implementsTextMarshaler(v.Type()), implementsTextUnmarshaler(v.Type()); {
	case decode && enc && !dec:
		return semErrW(v, avroType, errNoTextUnmarshaler)
	case !decode && dec && !enc:
		return semErrW(v, avroType, errNoTextMarshaler)
	}
	return semErr(v, avroType)
}

var (
	errNoTextUnmarshaler = errors.New("decoding needs the Go type to implement TextUnmarshaler")
	errNoTextMarshaler   = errors.New("encoding needs the Go type to implement TextMarshaler or TextAppender")
)

var errNonPointerTarget = errors.New("avro: decode requires a non-nil pointer")

// The binary and the JSON code share the functions below, so that one failure
// has one error.

// nilEncodeError is the error for a nil of a kind that has no null.
func nilEncodeError(kind string) error {
	return &SemanticError{AvroType: kind, Err: errEncodeNil}
}

// errEncodeNil is what indirect returns for a nil. Its caller adds the kind
// with nilAs.
var errEncodeNil = errors.New("cannot encode nil")

func nilAs(err error, kind string) error {
	if err == errEncodeNil {
		return nilEncodeError(kind)
	}
	return err
}

func unknownSymbolError(t reflect.Type, symbol string) error {
	return &SemanticError{GoType: t, AvroType: "enum", Err: fmt.Errorf("unknown symbol %q", truncForError(symbol))}
}

// fixedSizeError is the error of a t with got bytes for a fixed of size need.
func fixedSizeError(t reflect.Type, got, need int) error {
	return &SemanticError{GoType: t, AvroType: "fixed", Err: fmt.Errorf("size mismatch: got %d bytes, need %d", got, need)}
}

// byteArrayLenError is the error of n bytes for the array t of another length.
func byteArrayLenError(t reflect.Type, avroType string, n int) error {
	return &SemanticError{GoType: t, AvroType: avroType, Err: fmt.Errorf("cannot decode %d bytes into array of length %d", n, t.Len())}
}

// missingKeyError is the error for a map of type t, encoded as a record, that
// has no key for field, a field with no default.
func missingKeyError(t reflect.Type, field string) error {
	return &SemanticError{GoType: t, AvroType: "record", Field: field, Err: errors.New("missing key")}
}

// branchErr returns which error a union keeps: prev if it names a missing text
// method, or else err.
func branchErr(prev, err error) error {
	if errors.Is(prev, errNoTextUnmarshaler) || errors.Is(prev, errNoTextMarshaler) {
		return prev
	}
	return err
}

// recordFieldError puts fieldName before the path of an inner SemanticError,
// which keeps its types. Any other err is no type mismatch, so there is no Avro
// type.
func recordFieldError(goType reflect.Type, fieldName string, err error) error {
	var inner *SemanticError
	if errors.As(err, &inner) {
		field := fieldName
		if inner.Field != "" {
			field = fieldName + "." + inner.Field
		}
		return &SemanticError{
			GoType:   inner.GoType,
			AvroType: inner.AvroType,
			Field:    field,
			Err:      inner.Err,
		}
	}
	return &SemanticError{GoType: goType, Field: fieldName, Err: err}
}

// defaultFieldError is the error of a default that does not fit the target. It
// says "default", so that you do not look in the data.
func defaultFieldError(goType reflect.Type, fieldName string, err error) error {
	return &SemanticError{GoType: goType, Field: fieldName, Err: &causeError{"default", err}}
}

// ShortBufferError indicates the input buffer is too short for the value
// being decoded.
type ShortBufferError struct {
	// Type is what was being read (e.g. "boolean", "string", "uint32").
	Type string
	// Need is the number of bytes required (0 if unknown).
	Need int
	// Have is the number of bytes available.
	Have int
}

// shortBuffer returns the error for a typ whose size in the data is need, which
// can be any number.
func shortBuffer(typ string, need int64, have int) error {
	return &ShortBufferError{Type: typ, Need: int(min(max(need, 0), math.MaxInt)), Have: have}
}

func (e *ShortBufferError) Error() string {
	if e.Need > 0 {
		return fmt.Sprintf("avro: short buffer for %s: need %d, have %d", e.Type, e.Need, e.Have)
	}
	return fmt.Sprintf("avro: short buffer for %s", e.Type)
}

// CompatibilityError describes an incompatibility between a reader and writer
// schema, as returned by [CheckCompatibility] and [Resolve].
type CompatibilityError struct {
	// Path is the dotted path to the incompatible element, e.g. "address.zip".
	Path string
	// ReaderType is the Avro type in the reader schema.
	ReaderType string
	// WriterType is the Avro type in the writer schema.
	WriterType string
	// Detail describes the specific incompatibility.
	Detail string
}

func (e *CompatibilityError) Error() string {
	// The names have no length cap, so we cap them here. The fields have all of
	// them, and Detail has capped its own.
	return fmt.Sprintf("avro: incompatible at %s: reader %s vs writer %s: %s",
		truncForError(e.Path), truncForError(e.ReaderType), truncForError(e.WriterType), e.Detail)
}
