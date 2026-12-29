package avro

import (
	"encoding"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"
	"unsafe"
)

var (
	textAppenderType    = reflect.TypeFor[encoding.TextAppender]()
	textMarshalerType   = reflect.TypeFor[encoding.TextMarshaler]()
	textUnmarshalerType = reflect.TypeFor[encoding.TextUnmarshaler]()
	isZeroerType        = reflect.TypeFor[interface{ IsZero() bool }]()
)

// addressOf returns where v is, for you only to read. A v with no address came
// from an interface, which has a pointer to v, or v itself if v is one pointer:
// we copy such a v.
func addressOf(v reflect.Value) unsafe.Pointer {
	if v.CanAddr() {
		return unsafe.Pointer(v.UnsafeAddr())
	}
	if isOnePointer(v.Type()) {
		at := reflect.New(v.Type())
		at.Elem().Set(v)
		return at.UnsafePointer()
	}
	x := v.Interface()
	return (*eface)(unsafe.Pointer(&x)).data
}

// isOnePointer reports whether a t can be one pointer and nothing else.
func isOnePointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Map, reflect.Chan, reflect.Func:
		return true
	case reflect.Array:
		return t.Size() == unsafe.Sizeof(uintptr(0)) && isOnePointer(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if t.Size() == unsafe.Sizeof(uintptr(0)) && isOnePointer(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

// arrayBytes returns the bytes of v, an array of any byte type.
func arrayBytes(v reflect.Value) []byte {
	return unsafe.Slice((*byte)(addressOf(v)), v.Len())
}

// anyTarget returns the map or slice that the interface v has, where a value of
// avroType decodes into it, or else a nil t, which is the type of the new value
// that v gets.
func anyTarget(v reflect.Value, avroType string, t reflect.Type) (reflect.Value, error) {
	if old := v.Elem(); v.CanInterface() && isTargetValue(old) {
		if old.Kind() == t.Kind() || avroType == "record" && old.Type() == arrayRecordType {
			return old, nil
		}
		return old, semErr(old, avroType)
	}
	if v.NumMethod() != 0 && !t.AssignableTo(v.Type()) {
		return v, semErr(v, avroType)
	}
	return reflect.Zero(t), nil
}

// sliceTarget returns the slice, a t, that an array decodes into for v, which
// is no pointer. For an interface it is a copy of the header, which you put in
// v with setBoxed after the decode.
func sliceTarget(v reflect.Value) (to *sliceHeader, t reflect.Type, err error) {
	in := v
	if v.Kind() == reflect.Interface {
		if in, err = anyTarget(v, "array", anySliceType); err != nil {
			return nil, nil, err
		}
	}
	if t = in.Type(); t.Kind() != reflect.Slice || t == arrayRecordType {
		return nil, nil, semErr(in, "array")
	}
	to = (*sliceHeader)(addressOf(in))
	if v.Kind() == reflect.Interface {
		to = &sliceHeader{to.data, to.len, to.cap}
	}
	return to, t, nil
}

// setBoxed puts the slice `to`, a t, in the interface v without the copy of its
// header that v.Set makes. You must not write to the header afterward.
func setBoxed(v reflect.Value, to *sliceHeader, t reflect.Type) {
	x := reflect.Zero(t).Interface()
	(*eface)(unsafe.Pointer(&x)).data = unsafe.Pointer(to)
	v.Set(reflect.ValueOf(x))
}

// isTarget reports whether we decode into x, the value of an any, rather than
// replace it: a non-nil pointer, map, or slice other than []byte.
func isTarget(x any) bool {
	switch x.(type) {
	case nil, int64, int32, string, float64, float32, bool, []byte, time.Time, time.Duration:
		return false
	case map[string]any:
		return x.(map[string]any) != nil
	case []any:
		return x.([]any) != nil
	}
	return isTargetValue(reflect.ValueOf(x))
}

func isTargetValue(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Pointer, reflect.Map:
		return !v.IsNil()
	case reflect.Slice:
		return !v.IsNil() && v.Type().Elem().Kind() != reflect.Uint8
	}
	return false
}

// reusesMapValue reports whether a value of type t that a map has for a key
// matters to the decode of a new one: a pointer, a map, an any, or a slice
// other than []byte does. We overwrite any other.
func reusesMapValue(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Interface:
		return true
	case reflect.Slice:
		return t.Elem().Kind() != reflect.Uint8
	}
	return false
}

// setAny sets the interface v to x, which can be nil, where v.Set would panic.
func setAny(v reflect.Value, x any) {
	if x == nil {
		v.SetZero()
		return
	}
	v.Set(reflect.ValueOf(x))
}

// tryTextUnmarshal decodes b with v's UnmarshalText, if v has one. The type
// needs no MarshalText. b must be yours to give away, since we do not copy it.
func tryTextUnmarshal(v reflect.Value, b []byte) error {
	if !v.CanAddr() || !implementsTextUnmarshaler(v.Type()) {
		return nil
	}
	return v.Addr().Interface().(encoding.TextUnmarshaler).UnmarshalText(b)
}

// textOutFor returns v's text-out methods. A caller prefers the TextAppender,
// which allocates nothing. We look at the methods of *T, which has those of T
// as well, so that Encode(v) and Encode(&v) agree, and copy a value that has no
// address.
//
// Every encode site asks before it reads a string or an enum, so a type with no
// such method must allocate nothing.
func textOutFor(v reflect.Value) (encoding.TextAppender, encoding.TextMarshaler) {
	if !implementsTextMarshaler(v.Type()) {
		return nil, nil
	}
	if !v.CanAddr() {
		box := reflect.New(v.Type()).Elem()
		box.Set(v)
		v = box
	}
	x := v.Addr().Interface()
	a, _ := x.(encoding.TextAppender)
	m, _ := x.(encoding.TextMarshaler)
	return a, m
}

// appendTextValue appends v's text and returns true, or false if v has no
// method for it. An error from the method is a SemanticError.
func appendTextValue(dst []byte, v reflect.Value, avroType string) ([]byte, bool, error) {
	a, m := textOutFor(v)
	if a == nil && m == nil {
		return dst, false, nil
	}
	var err error
	if a != nil {
		dst, err = appendText(dst, a)
	} else {
		var text []byte
		text, err = m.MarshalText()
		dst = append(dst, text...)
	}
	if err != nil {
		return nil, false, &SemanticError{GoType: v.Type(), AvroType: avroType, Err: err}
	}
	return dst, true, nil
}

// appendText appends a's text to dst. We give AppendText the spare room of dst,
// and copy the result only if it is somewhere else.
func appendText(dst []byte, a encoding.TextAppender) ([]byte, error) {
	n := len(dst)
	spare := dst[n:]
	text, err := a.AppendText(spare)
	if err != nil {
		return nil, err
	}
	if len(text) <= cap(spare) && unsafe.SliceData(text) == unsafe.SliceData(spare) {
		return dst[:n+len(text)], nil
	}
	return append(dst, text...), nil
}

// implementsTextMarshaler reports whether *t implements TextMarshaler or
// TextAppender. The fast string-encode paths read the underlying string
// directly, so keeping such types off them makes a type encode its marshaled
// form in a struct field as it does as a scalar.
func implementsTextMarshaler(t reflect.Type) bool {
	// One NumMethod read beats two Implements scans on the per-element encode
	// path, where string and enum types with no method dominate.
	pt := reflect.PointerTo(t)
	return pt.NumMethod() > 0 && (pt.Implements(textMarshalerType) || pt.Implements(textAppenderType))
}

// implementsTextUnmarshaler reports whether *t has UnmarshalText. The fast
// string paths ask it, since they never call the method.
func implementsTextUnmarshaler(t reflect.Type) bool {
	// Only a type that a package declares has methods, or a struct that
	// embeds one.
	if t.PkgPath() == "" && t.Kind() != reflect.Struct {
		return false
	}
	return reflect.PointerTo(t).Implements(textUnmarshalerType)
}

// stringFastPathEligibleEncode reports whether we can encode a t of the string
// kind by its string alone. We cannot for a json.Number, which is an error, nor
// for a type with a text method.
func stringFastPathEligibleEncode(t reflect.Type) bool {
	return t != jsonNumberType && !implementsTextMarshaler(t)
}

// stringFastPathEligibleDecode is stringFastPathEligibleEncode for decode.
func stringFastPathEligibleDecode(t reflect.Type) bool {
	return t != jsonNumberType && !implementsTextUnmarshaler(t)
}

var (
	errIndirectNil  = errors.New("invalid nil in non-union, non-null")
	errIndirectDeep = errors.New("avro: pointer/interface chain on input is cyclic or nests deeper than supported")
)

// maxIndirectDepth is how many pointers we follow in a row. A Go value can
// point to itself (`var p any; p = &p`).
const maxIndirectDepth = 5

// followsIndirect reports whether you may follow v, a pointer or an interface,
// after ptrs pointers. An interface does not count, since it never has another
// interface, so every cycle has a pointer.
func followsIndirect(v reflect.Value, ptrs *int) bool {
	if v.Kind() != reflect.Pointer {
		return true
	}
	*ptrs++
	return *ptrs <= maxIndirectDepth
}

// indirect returns the value behind v's pointers and interfaces, or an error
// for a nil or for too many pointers. We count the pointers here, since
// followsIndirect takes the address of its count, which keeps the count out of
// a register.
func indirect(v reflect.Value) (reflect.Value, error) {
	for ptrs := 0; ; {
		switch v.Kind() {
		case reflect.Invalid:
			// An untyped nil, as reflect.ValueOf(nil) gives.
			return v, errEncodeNil
		case reflect.Pointer:
			if ptrs++; ptrs > maxIndirectDepth {
				return v, errIndirectDeep
			}
			if v.IsNil() {
				return v, errIndirectNil
			}
			v = v.Elem()
		case reflect.Interface:
			if v.IsNil() {
				return v, errEncodeNil
			}
			v = v.Elem()
		default:
			return v, nil
		}
	}
}

// nilPointerOnPath returns the nil pointer that indirectAlloc would allocate at
// v, for you to set back to nil if the decode fails, or the zero Value. We call
// nilPointerAt for the walk, so that nilPointerOnPath inlines.
func nilPointerOnPath(v reflect.Value) reflect.Value {
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		return nilPointerAt(v)
	}
	return reflect.Value{}
}

// nilPointerAt is nilPointerOnPath for a pointer or an interface. It walks as
// indirectAlloc does.
func nilPointerAt(v reflect.Value) reflect.Value {
	for ptrs := 0; v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface; v = v.Elem() {
		if v.IsNil() {
			if v.Kind() == reflect.Pointer && v.CanSet() {
				return v
			}
			break
		}
		if !followsIndirect(v, &ptrs) {
			break
		}
	}
	return reflect.Value{}
}

func indirectAlloc(v reflect.Value) reflect.Value {
	for ptrs := 0; followsIndirect(v, &ptrs); {
		switch v.Kind() {
		case reflect.Pointer:
			if v.IsNil() {
				v.Set(reflect.New(v.Type().Elem()))
			}
			v = v.Elem()
		case reflect.Interface:
			if v.IsNil() {
				return v
			}
			// What an interface has is not addressable, so a decoder could not
			// set it, unless it is a pointer. We return the interface itself
			// for anything but a non-nil pointer.
			inner := v.Elem()
			if inner.Kind() != reflect.Pointer || inner.IsNil() {
				return v
			}
			v = inner
		default:
			return v
		}
	}
	return v
}

// setIface sets the interface v to rv, or returns an error where v.Set would
// panic: rv lacks v's methods, or v is no interface.
func setIface(v, rv reflect.Value, avroType string) error {
	if v.Kind() != reflect.Interface {
		return &SemanticError{GoType: v.Type(), AvroType: avroType}
	}
	// A map or slice that v has is a target. A value that fits it decodes into
	// it and never gets here, so rv does not fit.
	if old := v.Elem(); old.IsValid() && old.Type() != rv.Type() && isTargetValue(old) {
		return &SemanticError{GoType: old.Type(), AvroType: avroType}
	}
	if v.Type().NumMethod() == 0 || rv.Type().AssignableTo(v.Type()) {
		v.Set(rv)
		return nil
	}
	return &SemanticError{GoType: v.Type(), AvroType: avroType}
}

// fieldByIndex is reflect.Value.FieldByIndex, except we allocate nil embedded
// pointer structs along the path. Decoding needs that. fresh is the first one
// that we allocate: a decode whose value fails sets it back to nil.
func fieldByIndex(v reflect.Value, index []int) (field, fresh reflect.Value, err error) {
	for _, i := range index {
		if v.Kind() == reflect.Pointer {
			if v.IsNil() {
				// reflect cannot set a nil pointer to an unexported struct.
				// encoding/json returns an error too.
				if !v.CanSet() {
					if fresh.IsValid() {
						fresh.SetZero()
					}
					return reflect.Value{}, reflect.Value{}, fmt.Errorf("avro: cannot decode into a field promoted through a nil unexported embedded pointer")
				}
				v.Set(reflect.New(v.Type().Elem()))
				if !fresh.IsValid() {
					fresh = v
				}
			}
			v = v.Elem()
		}
		v = v.Field(i)
	}
	// An unexported embedded struct with a name tag is a field like any other,
	// but reflect does not set it. The unsafe decoders do.
	if !v.CanSet() && v.CanAddr() {
		v = reflect.NewAt(v.Type(), unsafe.Pointer(v.UnsafeAddr())).Elem()
	}
	return v, fresh, nil
}

// fieldByIndexZero is fieldByIndex for encode: it returns a zero value where
// the path has a nil embedded pointer, so the fields of a nil embedded struct
// encode as zeros.
func fieldByIndexZero(v reflect.Value, index []int) reflect.Value {
	root := v
	for n, i := range index {
		if v.Kind() == reflect.Pointer {
			if v.IsNil() {
				return reflect.Zero(v.Type().Elem().FieldByIndex(index[n:]).Type)
			}
			v = v.Elem()
		}
		v = v.Field(i)
	}
	if !v.CanInterface() {
		return readableField(root, v, index)
	}
	return v
}

// readableField returns v, the field of root at index, as a value that has
// Interface and methods. reflect refuses both on a field that we read through
// an unexported embedded struct.
func readableField(root, v reflect.Value, index []int) reflect.Value {
	if !v.CanAddr() {
		box := reflect.New(root.Type()).Elem()
		box.Set(root)
		v = box.FieldByIndex(index)
	}
	return reflect.NewAt(v.Type(), unsafe.Pointer(v.UnsafeAddr())).Elem()
}

type cachedMapping struct {
	indices  [][]int
	omitzero []bool
	err      *SemanticError // set if the type does not fit, with no indices
}

// unmapped reports whether schema field i has no Go field, which only
// [SkipUnknown] allows.
func (m *cachedMapping) unmapped(i int) bool { return len(m.indices[i]) == 0 }

// typeFieldMapping is typeFieldMappingSkip with every schema field required, as
// encode needs: a missing field would go out as a zero.
func typeFieldMapping(fieldNames []string, cache *byType[*cachedMapping], t reflect.Type) (*cachedMapping, error) {
	return typeFieldMappingSkip(fieldNames, cache, t, false)
}

// typeFieldMappingSkip returns the path in t of the Go field for each schema
// field. With skipUnknown, a field that t lacks has an empty path, and is an
// error without. An ambiguous one is always an error. cache is for one value of
// skipUnknown.
func typeFieldMappingSkip(fieldNames []string, cache *byType[*cachedMapping], t reflect.Type, skipUnknown bool) (*cachedMapping, error) {
	m := loadFieldMapping(fieldNames, cache, t, skipUnknown)
	if m.err != nil {
		err := *m.err // the caller can add a field path to it
		return nil, &err
	}
	return m, nil
}

// loadFieldMapping returns the shared mapping, with its error inside.
func loadFieldMapping(fieldNames []string, cache *byType[*cachedMapping], t reflect.Type, skipUnknown bool) (result *cachedMapping) {
	if cache != nil {
		if c := cache.get(t); c != nil {
			return c.val
		}
		defer func() { result = cache.put(t, result) }()
	}

	// The walk is lenient: a tag SchemaFor refuses never stopped an encode
	// or decode, and a name the schema never asks for costs nothing.
	var fields []promotedField
	walkPromotedFields(t, nil, make(map[reflect.Type]bool), false, func(f promotedField) error {
		fields = append(fields, f)
		return nil
	})
	winners, ambiguous := resolvePromotedFields(t, fields)
	byName := make(map[string]int, len(winners))
	for _, w := range winners {
		byName[fields[w].name()] = w
	}

	ats := make([][]int, 0, len(fieldNames))
	ozs := make([]bool, 0, len(fieldNames))
	for _, name := range fieldNames {
		if names, amb := ambiguous[name]; amb {
			return &cachedMapping{err: &SemanticError{GoType: t, AvroType: "record", Err: ambiguousFieldError(t, name, names)}}
		}
		w, exists := byName[name]
		if !exists {
			if skipUnknown {
				ats = append(ats, nil)
				ozs = append(ozs, false)
				continue
			}
			// Nothing else bounds the length of name here.
			return &cachedMapping{err: &SemanticError{GoType: t, AvroType: "record", Err: fmt.Errorf("missing field %s", truncForError(name))}}
		}
		ats = append(ats, fields[w].index)
		ozs = append(ozs, fields[w].hasOption("omitzero"))
	}

	return &cachedMapping{indices: ats, omitzero: ozs}
}

// promotedField is one Go field that is an Avro field: its path from the root
// type, and its tag's name and options.
type promotedField struct {
	sf    reflect.StructField
	index []int
	parts []string // parts[0] is the tag name, "" when untagged
}

func (f *promotedField) name() string {
	if f.parts[0] != "" {
		return f.parts[0]
	}
	return f.sf.Name
}

func (f *promotedField) tagged() bool { return f.parts[0] != "" }

func (f *promotedField) hasOption(opt string) bool { return slices.Contains(f.parts[1:], opt) }

func structBehind(t reflect.Type) (reflect.Type, bool) {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t, t.Kind() == reflect.Struct
}

// walkPromotedFields calls visit for every Avro field of t: its exported
// fields, and those of its embedded and inline structs. SchemaFor, Encode, and
// Decode share it, so that a schema from SchemaFor has exactly the fields that
// we encode and decode.
//
// strict returns an error for a tag that SchemaFor refuses. Without it, a
// malformed tag has its name up to the first comma and no options, and inline
// works on any struct but an embedded one with a name.
//
// visited has the types on the current path only. A type that two paths reach
// must be visited on both, or resolvePromotedFields would miss the shallower
// one.
func walkPromotedFields(t reflect.Type, index []int, visited map[reflect.Type]bool, strict bool, visit func(promotedField) error) error {
	if visited[t] {
		return nil
	}
	visited[t] = true
	defer delete(visited, t)
	for i := range t.NumField() {
		sf := t.Field(i)
		ft, isStruct := structBehind(sf.Type)
		// An unexported embedded struct can have exported fields.
		embedded := sf.Anonymous && isStruct
		if !embedded && !sf.IsExported() {
			continue
		}
		tag := sf.Tag.Get("avro")
		if tag == "-" {
			continue
		}
		if err := checkSkipDirectiveExact(sf.Name, tag); err != nil && strict {
			return err
		}
		parts, err := splitTag(tag, false)
		if err != nil {
			if strict {
				return err
			}
			name, _, _ := strings.Cut(tag, ",")
			parts = []string{name}
		}
		idx := make([]int, len(index)+1)
		copy(idx, index)
		idx[len(index)] = i
		f := promotedField{sf: sf, index: idx, parts: parts}
		inline := f.hasOption("inline")
		switch {
		case embedded && f.tagged():
			// An embedded struct with a name is a field of its own.
			if strict && inline {
				return inlineNameError(sf, tag)
			}
		case embedded:
			// An embedded struct without a name is no Avro field, so a field's
			// option on it would do nothing.
			if strict {
				for _, p := range parts[1:] {
					if p != "inline" {
						return inlineOptionError(sf, tag, p, "the anonymous embed flattens")
					}
				}
			}
			if err := walkPromotedFields(ft, idx, visited, strict, visit); err != nil {
				return err
			}
			continue
		case inline:
			if strict {
				if f.tagged() {
					return inlineNameError(sf, tag)
				}
				for _, p := range parts[1:] {
					if p != "inline" {
						return inlineOptionError(sf, tag, p, "inline flattens the embed")
					}
				}
				if !isStruct {
					return fmt.Errorf("avro: field %s has tag %q: inline requires a struct or pointer-to-struct field type; got %s (inline flattens the embed; there is no struct here to flatten)",
						sf.Name, truncForError(tag), ft)
				}
			}
			if isStruct {
				if err := walkPromotedFields(ft, idx, visited, strict, visit); err != nil {
					return err
				}
				continue
			}
		}
		if err := visit(f); err != nil {
			return err
		}
	}
	return nil
}

func inlineNameError(sf reflect.StructField, tag string) error {
	return fmt.Errorf("avro: field %s has tag %q: inline is incompatible with an explicit field name (inline flattens the embed; there is no field at this position to name)",
		sf.Name, truncForError(tag))
}

func inlineOptionError(sf reflect.StructField, tag, opt, why string) error {
	return fmt.Errorf("avro: field %s has tag %q: inline is incompatible with option %q (%s; there is no field at this position for the option to apply to)",
		sf.Name, truncForError(tag), truncForError(opt), why)
}

// resolvePromotedFields returns which field has each Avro name: a tagged one
// before an untagged one, and then the shallowest. If two are left, ambiguous
// has the names of both Go fields. fields must have every field of the walk,
// since a later one can be shallower. winners has positions in fields, in the
// order that the names came.
func resolvePromotedFields(t reflect.Type, fields []promotedField) (winners []int, ambiguous map[string][2]string) {
	owner := make(map[string]int, len(fields))
	ambiguous = make(map[string][2]string)
	for i := range fields {
		f := &fields[i]
		name := f.name()
		cur, ok := owner[name]
		if !ok {
			owner[name] = i
			continue
		}
		existing := &fields[cur]
		switch {
		case f.tagged() && !existing.tagged():
			owner[name] = i
			delete(ambiguous, name)
		case !f.tagged() && existing.tagged():
		case len(f.index) < len(existing.index):
			owner[name] = i
			delete(ambiguous, name)
		case len(f.index) == len(existing.index):
			ambiguous[name] = [2]string{t.FieldByIndex(existing.index).Name, t.FieldByIndex(f.index).Name}
		}
	}
	seen := make(map[string]bool, len(owner))
	for i := range fields {
		name := fields[i].name()
		if seen[name] {
			continue
		}
		seen[name] = true
		winners = append(winners, owner[name])
	}
	return winners, ambiguous
}

// ambiguousFieldError is the error of an Avro name that two fields of t claim.
func ambiguousFieldError(t reflect.Type, name string, fields [2]string) error {
	return fmt.Errorf("duplicate field name %q in type %s (fields %q and %q both map to the same Avro name)",
		truncForError(name), t.String(), truncForError(fields[0]), truncForError(fields[1]))
}

// valueIsZero reports whether v is zero, or says so with an IsZero method.
func valueIsZero(v reflect.Value) bool {
	// An IsZero on a nil *time.Time would panic.
	p := v
	if p.Kind() == reflect.Interface {
		p = p.Elem()
	}
	if !p.IsValid() || p.Kind() == reflect.Pointer && p.IsNil() {
		return true
	}
	if v.CanInterface() {
		if z, ok := v.Interface().(interface{ IsZero() bool }); ok {
			return z.IsZero()
		}
		// The IsZero of a *T. We copy a v that has no address, so that
		// Encode(v) and Encode(&v) agree.
		if reflect.PointerTo(v.Type()).Implements(isZeroerType) {
			if !v.CanAddr() {
				box := reflect.New(v.Type())
				box.Elem().Set(v)
				v = box.Elem()
			}
			return v.Addr().Interface().(interface{ IsZero() bool }).IsZero()
		}
	}
	return v.IsZero()
}
