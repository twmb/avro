package avro

import (
	"errors"
	"fmt"
	"reflect"
)

// ErrSkipCustomType is returned from a [CustomType] Encode or Decode
// function to say this custom type does not handle the value. We fall
// through to the next matching custom type, or to built-in behavior.
var ErrSkipCustomType = errors.New("avro: skip custom type")

// CustomType defines a custom conversion between a Go type and an Avro type.
// [NewCustomType] is the simpler form for types backed by a primitive Avro
// type; this struct is the general form, and the only way to handle records,
// fixed types, and property-based dispatch.
//
// Pass a CustomType to [Parse] or [SchemaFor] as a [SchemaOpt].
//
// At parse time we match LogicalType and AvroType against schema nodes. All
// non-empty criteria must match:
//   - LogicalType only: matches any schema node with that logicalType
//   - LogicalType + AvroType: matches that logicalType on that Avro type
//   - AvroType only: matches all nodes of that Avro type
//   - Neither: matches every schema node (use with [ErrSkipCustomType]
//     for property-based dispatch like Kafka Connect types)
//
// At encode time we check GoType too: we only call your Encode function when
// the value's type matches GoType. The GoType check keeps a custom type from
// intercepting native values (e.g. a raw int64 passes through without
// conversion for a custom-typed long field).
//
// A matching CustomType replaces our built-in logical type deserializer.
// Among your registrations, the first match wins.
//
// If the Avro type is complex, your Encode function returns map[string]any,
// []any, and so on.
type CustomType struct {
	// LogicalType narrows matching to schema nodes with this logicalType.
	LogicalType string

	// AvroType narrows matching to schema nodes of this Avro type (e.g.
	// "long", "bytes", "record"). SchemaFor also uses AvroType to infer
	// the underlying Avro type.
	AvroType string

	// GoType adds an encode-time filter: when set, we only call your
	// Encode function when the value's concrete type matches GoType.
	// The built-in encoder takes values of other types. If nil, we call
	// Encode for all values on matched schema nodes (those matching
	// LogicalType/AvroType).
	//
	// In a union, GoType also picks the branch: we write a value of this type
	// in the branch this custom type matches. If the built-in types of another
	// branch include GoType, such as a [time.Time] for a timestamp, or another
	// custom type has the same GoType, we write the first such branch.
	// A type that no package declares, such as string or []byte, does not pick
	// a branch.
	//
	// [SchemaFor] uses GoType to match T and the type of each field, item,
	// map value, and pointer target in T: where one equals GoType, we emit
	// AvroType + LogicalType (or Schema) instead of the default type
	// mapping. Because the custom type supplies the whole field schema, a
	// logical-type tag on a matched field has no effect and is rejected: set
	// LogicalType (or Schema) here instead. If nil, the custom type does not
	// affect schema generation, but we still use it in the returned
	// [*Schema] for encode/decode.
	//
	// A union with this custom type on a branch knows from GoType which
	// values in an any your Decode returned, so the next value of the union
	// replaces such a value, whichever branch it has. If nil, a value your
	// Decode returned is decoded into like any other pointer, map, or slice
	// in an any.
	GoType reflect.Type

	// Schema is the full schema to emit in SchemaFor. You only need it
	// for types requiring extra metadata (fixed needs name+size, decimal
	// needs precision+scale, records need fields). If nil, we infer from
	// AvroType + LogicalType.
	//
	// We preserve every fullname the schema declares: a namespaced type
	// keeps its namespace, and a null-namespace type embedded under
	// [WithNamespace] keeps its null namespace (the emitted definition
	// carries a "namespace":"" escape). Under a dotted [WithName] without
	// WithNamespace, a null-namespace type takes the namespace of that name
	// instead, as the record's other types do. A short name that the schema
	// does not define itself names the type that [Parse] reads there: of the
	// types defined before it, and then of all types, one in the namespace
	// around the name, or else one in the null namespace. If there is neither,
	// it names a type that took the namespace of a dotted WithName.
	//
	// We work on a private copy, so SchemaFor never mutates your
	// SchemaNode or anything reachable from it. A schema over the
	// schema-tree budgets, or a schema with an unnamed pointer cycle,
	// fails the build with an error.
	//
	// A union branch may be written either as a bare name ("null") or as
	// a wrapped object ({"type":"null"}); we treat the two as the same
	// type. A null branch is recognized in both spellings, whatever
	// properties or logicalType the wrapped form carries (Avro defines no
	// null logical type), so a nullable union collapses through a pointer
	// field and receives its null default the same way either way.
	Schema *SchemaNode

	// Encode converts your Go value to an Avro-native value. We call it
	// before serialization with the value you passed to [Schema.Encode]
	// (e.g. a custom Money type), behind a pointer only when GoType is a
	// pointer; return the corresponding Avro-native value (e.g. int64
	// cents). Return [ErrSkipCustomType] to fall through to the next
	// matching custom type or built-in behavior. Any other non-nil error is
	// fatal. We do not call Encode for a nil pointer, which is a null.
	//
	// If nil, we use the built-in logical type encoder, which accepts
	// both enriched types ([time.Time], [time.Duration]) and raw
	// values (int64, int32, etc.).
	//
	// We build the schema argument once at Parse and share it across all
	// concurrent invocations. Treat the schema argument as read-only; in
	// particular, do not mutate schema.Props or schema.Symbols, whose
	// slices and maps alias the parser's internal state: concurrent writes
	// from multiple goroutines decoding the same [*Schema] will race.
	//
	// For a named type, the schema argument's Name is the type's short name
	// and its Namespace is the type's namespace, as [Schema.Root] reports
	// them.
	Encode func(v any, schema *SchemaNode) (any, error)

	// Decode converts a raw Avro-native value to your Go value. We call
	// it after deserialization with the raw Avro-native value (int32 for
	// int, int64 for long, []byte for bytes/fixed, etc.); return the
	// type you want. Into an any, your result replaces the value the any
	// has, a pointer included. Return [ErrSkipCustomType] to fall
	// through. Any other non-nil error is fatal.
	//
	// A CustomType with neither LogicalType nor AvroType does not replace the
	// built-in logical types, so we call it with what an any gets: a
	// [time.Time] for a timestamp-millis, and an int64 for a plain long.
	//
	// When all matching decoders skip at a node, we decode the value as if no
	// CustomType matched, except into an any. If one that matched sets
	// LogicalType or AvroType, an any gets the raw Avro-native value: an int64
	// for a timestamp-millis, and not a [time.Time]. A CustomType with neither
	// leaves an any the type we decode into it without one.
	//
	// We do not call Decode for a null in a union.
	//
	// A wildcard custom (empty LogicalType and AvroType) that matches leaf
	// nodes but skips containers makes decoding into a deeply-nested *typed*
	// target (struct/slice/map) cost O(depth^2), and the same for an any that
	// is not nil. For untrusted deeply-nested data, decode into a nil any
	// (single-pass) or register against a specific LogicalType/AvroType.
	//
	// If nil, we bypass the built-in logical type handler and use the
	// base Avro type decoder directly, producing raw Avro-native values
	// (int32, int64, etc.) rather than enriched types ([time.Time],
	// [time.Duration], etc.), whatever the target.
	//
	// The schema argument is shared across concurrent callback invocations;
	// see [CustomType.Encode] for the read-only contract.
	//
	// Under [AliasInput], a []byte v points into the decode input, and a
	// field filled from its schema default points into the parsed
	// [Schema], which every decode of that schema shares. Read v or copy
	// from v, but do not write through v. Returning v is fine.
	Decode func(v any, schema *SchemaNode) (any, error)

	// Set by NewCustomType, for Parse to refuse an A that is no Avro type.
	needsAvroType bool
}

func (CustomType) schemaOpt() {}

// WithCustomType registers a custom type conversion for [Parse],
// [SchemaCache.Parse], or [SchemaFor]. [CustomType] and [NewCustomType]
// satisfy [SchemaOpt] directly, so this wrapper is optional.
func WithCustomType(ct CustomType) SchemaOpt { return ct }

// matches reports whether ct is for a node of this kind and logical type.
func (ct CustomType) matches(kind, logical string) bool {
	return (ct.LogicalType == "" || ct.LogicalType == logical) && (ct.AvroType == "" || ct.AvroType == kind)
}

// NewCustomType returns a type-safe [CustomType] for the common case of
// mapping a custom Go type to/from a primitive Avro type.
//
// G is your custom Go type (e.g. Money). A is the Avro-native Go type: int32
// for int, int64 for long, float32 for float, float64 for double, string for
// string, []byte for bytes, bool for boolean. A may also be a named type over
// one of the listed types (e.g. type Cents int64), or a slice of a named byte
// type; we infer the Avro type from A's kind and convert the decoded value to
// A.
//
// We infer GoType and AvroType from the type parameters. If A is not a
// supported Avro-native type, [Parse] or [SchemaFor] returns an error.
//
// Note that we infer AvroType from A's Go kind, which may not match the
// Avro schema's type for logical types backed by smaller types. For
// example, time-millis uses Avro "int" but time.Duration is int64, which
// infers "long". Use int32 as A, or use the [CustomType] struct directly
// with an explicit AvroType.
//
// For fixed, records, or types needing extra schema metadata, use the
// [CustomType] struct directly.
func NewCustomType[G, A any](
	logicalType string,
	encode func(G, *SchemaNode) (A, error),
	decode func(A, *SchemaNode) (G, error),
) CustomType {
	goType := reflect.TypeFor[G]()
	avroType := inferAvroType(reflect.TypeFor[A]())

	var encFn func(any, *SchemaNode) (any, error)
	if encode != nil {
		encFn = func(v any, sn *SchemaNode) (any, error) {
			return encode(v.(G), sn)
		}
	}
	var decFn func(any, *SchemaNode) (any, error)
	if decode != nil {
		aType := reflect.TypeFor[A]()
		decFn = func(v any, sn *SchemaNode) (any, error) {
			a, ok := v.(A)
			if !ok {
				// v has the plain Go type of its Avro kind, and A can be a
				// named one (type UnixMillis int64), so v.(A) could panic. We
				// convert v, or for a slice of a named byte type, which does
				// not convert, set its bytes.
				rv := reflect.ValueOf(v)
				switch b, isBytes := v.([]byte); {
				case isBytes && aType.Kind() == reflect.Slice && aType.Elem().Kind() == reflect.Uint8:
					out := reflect.New(aType).Elem()
					out.SetBytes(b)
					a = out.Interface().(A)
				case !rv.IsValid() || !rv.Type().ConvertibleTo(aType):
					return nil, fmt.Errorf("avro: custom decode: cannot convert %T to %s", v, aType)
				default:
					a = rv.Convert(aType).Interface().(A)
				}
			}
			return decode(a, sn)
		}
	}

	return CustomType{
		LogicalType:   logicalType,
		AvroType:      avroType,
		GoType:        goType,
		Encode:        encFn,
		Decode:        decFn,
		needsAvroType: true,
	}
}

// inferAvroType returns the primitive Avro type that Decode decodes to t's
// kind, or "" for an unsupported type, which Parse validates.
func inferAvroType(t reflect.Type) string {
	typ := primitiveOf(t)
	if typ == "int" && t.Kind() != reflect.Int32 || typ == "long" && t.Kind() != reflect.Int64 {
		return ""
	}
	return typ
}

// setCustomResult stores a custom type's result in v, allocating pointers, or
// returns an error if it does not fit.
func setCustomResult(v reflect.Value, result any, avroType string) error {
	if result == nil {
		v.SetZero()
		return nil
	}
	rv := reflect.ValueOf(result)
	// We stop at the first pointer that takes result, and after
	// maxIndirectDepth, since a type can point to itself (type P *P).
	for i := 0; v.Kind() == reflect.Pointer; i++ {
		if rv.Type().AssignableTo(v.Type()) {
			v.Set(rv)
			return nil
		}
		if i >= maxIndirectDepth {
			return &SemanticError{GoType: v.Type(), AvroType: avroType}
		}
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		v = v.Elem()
	}
	if !rv.Type().AssignableTo(v.Type()) {
		return &SemanticError{GoType: v.Type(), AvroType: avroType}
	}
	v.Set(rv)
	return nil
}

// runDecoders gives val to each decoder until one does not skip it, stores that
// result in v, and returns true. If all skip, v stays as it is.
func runDecoders(v reflect.Value, val any, decoders []func(any, *SchemaNode) (any, error), sn *SchemaNode, sl *slab) (bool, error) {
	for _, dec := range decoders {
		result, err := dec(val, sn)
		if errors.Is(err, ErrSkipCustomType) {
			continue
		}
		if err != nil {
			return true, err
		}
		sl.customMatches++
		return true, setCustomResult(v, result, sn.Type)
	}
	return false, nil
}

// wrapDeserWithCustomDecoders returns inner with decoders run on its result.
func wrapDeserWithCustomDecoders(inner deserfn, decoders []func(any, *SchemaNode) (any, error), sn *SchemaNode) deserfn {
	return func(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
		var rest []byte
		err := decodeCustom(v, decoders, sn, sl, func(v reflect.Value) (err error) {
			rest, err = inner(src, v, sl)
			return err
		})
		return rest, err
	}
}

// decodeCustom decodes one value into v through decoders. decode decodes the
// value into what it is given, from the value's start on every call.
func decodeCustom(
	v reflect.Value, decoders []func(any, *SchemaNode) (any, error), sn *SchemaNode, sl *slab,
	decode func(v reflect.Value) error,
) error {
	// The caller found that no custom type matches in here, or wants none.
	if sl.bypassCustom {
		return decode(v)
	}
	// A nil any decodes in place, and is nil again while the decoders run, so
	// that one that fails or panics leaves it nil. An any with a value would
	// decode into that value, so it goes below.
	if v.Kind() == reflect.Interface && v.Type().NumMethod() == 0 && v.IsNil() {
		if err := decode(v); err != nil {
			return err
		}
		val := v.Interface()
		v.SetZero()
		took, err := runDecoders(v, val, decoders, sn, sl)
		if err == nil && !took {
			setAny(v, val)
		}
		return err
	}
	// Any other target decodes into a throwaway any for the decoders. We do not
	// follow v's pointers, so that a *T result can go into a *T target.
	var tmp any
	matches, items := sl.customMatches, sl.zeroByteItems
	if err := decode(reflect.ValueOf(&tmp).Elem()); err != nil {
		return err
	}
	if took, err := runDecoders(v, tmp, decoders, sn, sl); took || err != nil {
		return err
	}
	// All skipped, so we decode again, into v. If none matched further in, we
	// skip them all, or each level would decode everything below it twice.
	sl.zeroByteItems = items // the same items again
	sl.bypassCustom = sl.customMatches == matches
	err := decode(v)
	sl.bypassCustom = false
	return err
}
