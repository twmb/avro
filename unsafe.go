package avro

import (
	"fmt"
	"math"
	"reflect"
	"sync/atomic"
	"unsafe"
)

// userfn encodes the value at p, which we only read, and appends it to dst.
type userfn func(dst []byte, p unsafe.Pointer, depth int) ([]byte, error)

// udeserfn decodes a value into p.
type udeserfn func(src []byte, p unsafe.Pointer, sl *slab) ([]byte, error)

// structSer encodes a struct of one type as a record.
type structSer struct {
	typ    reflect.Type
	fields []structFieldSer
}

type structFieldSer struct {
	offset uintptr // where the value that ser takes is in the struct
	name   string
	ser    userfn
}

// structFor returns the encoder for the struct type t, or nil if the record
// does not fit t.
func (s *serRecord) structFor(t reflect.Type) *structSer {
	if c := s.structs.get(t); c != nil {
		return c.val
	}
	return s.structs.put(t, s.compile(t))
}

func (s *serRecord) compile(t reflect.Type) *structSer {
	mapping, err := typeFieldMapping(s.names, &s.mapped, t)
	if err != nil {
		return nil
	}
	c, at := &structSer{t, make([]structFieldSer, len(s.fields))}, valuesOf(t)
	for i := range s.fields {
		f, index := &s.fields[i], mapping.indices[i]
		offset, goType, ok := computeFieldOffset(t, index)
		omitzero := mapping.omitzero[i] && f.omitsZero()
		if ok && !omitzero {
			c.fields[i] = structFieldSer{offset, f.name, compileSer(f.meta, &f.fn, goType)}
			continue
		}
		c.fields[i] = structFieldSer{0, f.name, func(dst []byte, p unsafe.Pointer, depth int) ([]byte, error) {
			fv := fieldByIndexZero(at(p), index)
			if omitzero && valueIsZero(fv) {
				return f.appendOmitted(dst, depth-1) // which takes the record's depth
			}
			return f.fn(dst, fv, depth)
		}}
	}
	return c
}

// serStruct encodes the struct at base. dst comes first in it as in the encoder
// of a field, so that each field finds dst where the one before left it.
func serStruct(dst []byte, c *structSer, base unsafe.Pointer, depth int) ([]byte, error) {
	if tooDeep(depth) {
		return nil, errTooDeep
	}
	var err error
	for i := range c.fields {
		f := &c.fields[i]
		if dst, err = f.ser(dst, unsafe.Add(base, f.offset), depth+1); err != nil {
			return nil, recordFieldError(c.typ, f.name, err)
		}
	}
	return dst, nil
}

// structDeser decodes a record into a struct of one type.
type structDeser struct {
	typ    reflect.Type
	fields []structFieldDeser
}

type structFieldDeser struct {
	offset uintptr // where the value that deser takes is in the struct
	name   string
	deser  udeserfn
	lacks  bool // the reader lacks the field, so an error does not name it
}

// mapping returns the fields of the struct type t for the record's fields.
func (s *deserRecord) mapping(t reflect.Type, skipUnknown bool) (*cachedMapping, error) {
	mapped := &s.mapped[0]
	if skipUnknown {
		mapped = &s.mapped[1]
	}
	return typeFieldMappingSkip(s.names, mapped, t, skipUnknown)
}

// structFor returns the decoder for the struct type t, or nil if the record
// does not fit t.
func (s *deserRecord) structFor(t reflect.Type, skipUnknown bool) *structDeser {
	structs := &s.structs[0]
	if skipUnknown {
		structs = &s.structs[1]
	}
	if c := structs.get(t); c != nil {
		return c.val
	}
	return structs.put(t, s.compile(t, skipUnknown))
}

func (s *deserRecord) compile(t reflect.Type, skipUnknown bool) *structDeser {
	mapping, err := s.mapping(t, skipUnknown)
	if err != nil {
		return nil
	}
	c, at := &structDeser{t, make([]structFieldDeser, len(s.fields))}, valuesOf(t)
	for i := range s.fields {
		f, to := &s.fields[i], &c.fields[i]
		to.name, to.lacks = f.name, f.idx < 0
		if to.lacks {
			to.deser = func(src []byte, _ unsafe.Pointer, sl *slab) ([]byte, error) { return f.fn(src, reflect.Value{}, sl) }
			continue
		}
		if mapping.unmapped(f.idx) {
			skip := s.skips.compiled()[i]
			to.deser = func(src []byte, _ unsafe.Pointer, sl *slab) ([]byte, error) { return skip(src, sl) }
			continue
		}
		index := mapping.indices[f.idx]
		offset, goType, ok := computeFieldOffset(t, index)
		if ok {
			to.offset, to.deser = offset, compileDeser(f.meta, &f.fn, goType)
			continue
		}
		to.deser = func(src []byte, p unsafe.Pointer, sl *slab) ([]byte, error) {
			fv, fresh, err := fieldByIndex(at(p), index)
			if err != nil {
				return nil, err
			}
			if src, err = f.fn.into(src, fv, sl); err != nil && fresh.IsValid() {
				fresh.SetZero()
			}
			return src, err
		}
	}
	return c
}

// deserStruct decrements sl.depth on each return rather than in a defer, since
// every record in an array runs it.
func deserStruct(src []byte, c *structDeser, base unsafe.Pointer, sl *slab) ([]byte, error) {
	if sl.depth >= maxDepth {
		return nil, errTooDeep
	}
	sl.depth++
	var err error
	for i := range c.fields {
		f := &c.fields[i]
		if src, err = f.deser(src, unsafe.Add(base, f.offset), sl); err != nil {
			sl.depth--
			if f.lacks {
				return nil, err
			}
			return nil, recordFieldError(c.typ, f.name, err)
		}
	}
	sl.depth--
	return src, nil
}

// computeFieldOffset returns the offset of the field at index, or false if the
// path goes through a pointer.
func computeFieldOffset(t reflect.Type, index []int) (uintptr, reflect.Type, bool) {
	var offset uintptr
	for _, i := range index {
		if t.Kind() == reflect.Pointer {
			return 0, nil, false
		}
		f := t.Field(i)
		offset += f.Offset
		t = f.Type
	}
	return offset, t, true
}

// compileSer returns the encoder of a Go value of type t for the schema that
// meta describes: codecFor's, or fn, the schema's own. A forward reference sets
// fn later.
func compileSer(meta *fieldMeta, fn *serfn, t reflect.Type) userfn {
	if u := codecFor(meta, t).ser; u != nil {
		return u
	}
	at := valuesOf(t)
	return func(dst []byte, p unsafe.Pointer, depth int) ([]byte, error) { return (*fn)(dst, at(p), depth) }
}

// valuesOf returns a function that returns the t at an address. It is
// reflect.NewAt(t, p).Elem(), which looks the type *t up at each call.
func valuesOf(t reflect.Type) func(unsafe.Pointer) reflect.Value {
	pointer := reflect.Zero(reflect.PointerTo(t)).Interface()
	return func(p unsafe.Pointer) reflect.Value {
		x := pointer
		(*eface)(unsafe.Pointer(&x)).data = p
		return reflect.ValueOf(x).Elem()
	}
}

// compileDeser is compileSer for Decode.
func compileDeser(meta *fieldMeta, fn *deserfn, t reflect.Type) udeserfn {
	if u := codecFor(meta, t).deser; u != nil {
		return u
	}
	at := valuesOf(t)
	if k := t.Kind(); k != reflect.Pointer && k != reflect.Interface {
		return func(src []byte, p unsafe.Pointer, sl *slab) ([]byte, error) { return (*fn)(src, at(p), sl) }
	}
	return func(src []byte, p unsafe.Pointer, sl *slab) ([]byte, error) { return fn.into(src, at(p), sl) }
}

// codec encodes and decodes a Go value at an address. Either can be nil.
type codec struct {
	ser   userfn
	deser udeserfn
}

// codecFor returns the codec of t for the schema that meta describes.
func codecFor(meta *fieldMeta, t reflect.Type) codec {
	if meta == nil || meta.hasCustomType {
		return codec{}
	}
	k := t.Kind()
	if k == reflect.Pointer || meta.avroType == "nullunion" {
		return pointerCodec(meta, t)
	}
	if meta.time != nil {
		if c, ok := meta.time.codec(t); ok {
			return c
		}
	}
	uuid := meta.logical == "uuid"
	switch meta.avroType {
	case "record":
		if k == reflect.Struct {
			return recordCodec(meta, t)
		}
	case "boolean":
		if k == reflect.Bool {
			return codec{usBool, udBool}
		}
	case "int":
		return integerCodec[int32](t)
	case "long":
		return integerCodec[int64](t)
	case "float":
		return floatCodec[float32](t)
	case "double":
		return floatCodec[float64](t)
	case "string":
		if k == reflect.String {
			return stringCodec(t, codec{usString, udStringDeser})
		}
		if uuid && isUUIDType(t) {
			return codec{usUUID, udUUID}
		}
	case "bytes":
		if meta.logical == "" && k == reflect.Slice && t.Elem().Kind() == reflect.Uint8 {
			return codec{usBytes, udBytesDeser}
		}
	case "fixed":
		if uuid && k == reflect.String {
			return stringCodec(t, codec{usFixedUUIDString, udFixedUUIDString})
		}
		if uuid && isUUIDType(t) {
			return codec{deser: udFixedUUID}
		}
		if meta.logical == "duration" && t == avroDurationType {
			return codec{usDuration, udDuration}
		}
	}
	return codec{}
}

// stringCodec returns c without what t has to do itself: a json.Number is not a
// string, and a type with a text method has its own text.
func stringCodec(t reflect.Type, c codec) codec {
	if !stringFastPathEligibleEncode(t) {
		c.ser = nil
	}
	if !stringFastPathEligibleDecode(t) {
		c.deser = nil
	}
	return c
}

// recordCodec returns the codec of the struct type t. We compile t's fields at
// the first value, since a record can contain itself.
func recordCodec(meta *fieldMeta, t reflect.Type) (c codec) {
	if rec := meta.serRecord; rec != nil {
		var compiled atomic.Pointer[structSer]
		c.ser = func(dst []byte, p unsafe.Pointer, depth int) ([]byte, error) {
			if s := compiled.Load(); s != nil {
				return serStruct(dst, s, p, depth)
			}
			compiled.Store(rec.structFor(t))
			return rec.ser(dst, reflect.NewAt(t, p).Elem(), depth)
		}
	}
	if rec := meta.deserRecord; rec != nil {
		var compiled, skipping atomic.Pointer[structDeser] // skipping is for SkipUnknown
		c.deser = func(src []byte, p unsafe.Pointer, sl *slab) ([]byte, error) {
			to := &compiled
			if sl.skipUnknown {
				to = &skipping
			}
			if s := to.Load(); s != nil {
				return deserStruct(src, s, p, sl)
			}
			to.Store(rec.structFor(t, sl.skipUnknown))
			return rec.deser(src, reflect.NewAt(t, p).Elem(), sl)
		}
	}
	return c
}

// pointerCodec returns the codec of a *T: a null union, where a nil is the
// null, or what meta describes.
func pointerCodec(meta *fieldMeta, t reflect.Type) (c codec) {
	// The reflect path follows at most maxIndirectDepth pointers, and a pointer
	// type can contain itself (type P *P).
	levels := 0
	for e := t; e.Kind() == reflect.Pointer; e = e.Elem() {
		if levels++; levels > maxIndirectDepth {
			return c
		}
	}
	if levels == 0 {
		return c
	}
	t = t.Elem()
	union, valIdx := meta.avroType == "nullunion", 1
	nullByte, valByte := nullUnionBytes(meta.nullSecond)
	if meta.nullSecond {
		valIdx = 0
	}
	if union {
		meta = meta.inner
	}
	to := codecFor(meta, t)
	// We decline a *T of a null union where T has a nil of its own, since a
	// non-nil pointer to a nil is a null as well (isNilValue).
	if to.ser != nil && !(union && isNilableKind(t.Kind())) {
		c.ser = func(dst []byte, p unsafe.Pointer, depth int) ([]byte, error) {
			pp := *(*unsafe.Pointer)(p)
			switch {
			case union && pp == nil:
				return append(dst, nullByte), nil
			case pp == nil:
				return nil, errIndirectNil
			case union:
				dst = append(dst, valByte)
			}
			return to.ser(dst, pp, depth)
		}
	}
	// We decline a **T, which the schema's own decoder allocates level by
	// level. A nil pointer whose value fails stays nil.
	if to.deser != nil && levels == 1 {
		c.deser = func(src []byte, p unsafe.Pointer, sl *slab) ([]byte, error) {
			if union {
				isVal, rest, err := readNullUnionIndex(src, valIdx, nullByte, valByte)
				if err != nil {
					return nil, err
				}
				if !isVal {
					*(*unsafe.Pointer)(p) = nil
					return rest, nil
				}
				src = rest
			}
			pp := *(*unsafe.Pointer)(p)
			fresh := pp == nil
			if fresh {
				pp = reflect.New(t).UnsafePointer()
				*(*unsafe.Pointer)(p) = pp
			}
			src, err := to.deser(src, pp, sl)
			if err != nil && fresh {
				*(*unsafe.Pointer)(p) = nil
			}
			return src, err
		}
	}
	return c
}

// ---- Logical types ----

func usDuration(dst []byte, p unsafe.Pointer, depth int) ([]byte, error) {
	b := (*(*Duration)(p)).Bytes()
	return append(dst, b[:]...), nil
}

func udDuration(src []byte, p unsafe.Pointer, sl *slab) ([]byte, error) {
	if err := needLen(src, 12, "duration"); err != nil {
		return nil, err
	}
	*(*Duration)(p) = DurationFromBytes(src[:12])
	return src[12:], nil
}

func usUUID(dst []byte, p unsafe.Pointer, depth int) ([]byte, error) {
	u := *(*[16]byte)(p)
	return doSerString(dst, uuidToString(u)), nil
}

func udUUID(src []byte, p unsafe.Pointer, sl *slab) ([]byte, error) {
	n, src, err := readLength(src, "string")
	if err != nil {
		return nil, err
	}
	u, err := parseUUIDBytes(src[:n])
	if err != nil {
		return nil, err
	}
	*(*[16]byte)(p) = u
	return src[n:], nil
}

// readFixedUUID returns the 16 bytes at the start of src.
func readFixedUUID(src []byte) ([16]byte, []byte, error) {
	if err := needLen(src, 16, "uuid"); err != nil {
		return [16]byte{}, nil, err
	}
	return [16]byte(src[:16]), src[16:], nil
}

func udFixedUUID(src []byte, p unsafe.Pointer, sl *slab) ([]byte, error) {
	u, src, err := readFixedUUID(src)
	if err == nil {
		*(*[16]byte)(p) = u
	}
	return src, err
}

func udFixedUUIDString(src []byte, p unsafe.Pointer, sl *slab) ([]byte, error) {
	u, src, err := readFixedUUID(src)
	if err == nil {
		*(*string)(p) = uuidToString(u)
	}
	return src, err
}

func usFixedUUIDString(dst []byte, p unsafe.Pointer, depth int) ([]byte, error) {
	s := *(*string)(p)
	u, err := parseUUID(s)
	if err != nil {
		return nil, err
	}
	return append(dst, u[:]...), nil
}

// ---- Unsafe serializers ----

func usBool(dst []byte, p unsafe.Pointer, depth int) ([]byte, error) {
	if *(*bool)(p) {
		return append(dst, 1), nil
	}
	return append(dst, 0), nil
}

type intLike interface {
	~int | ~int8 | ~int16 | ~int32 | ~int64 |
		~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64
}

// intRange returns the least and the greatest T as an int64, where the top of a
// uint64 is MaxInt64. It is right for int and uint on a 32-bit build.
func intRange[T intLike]() (lo, hi int64) {
	bits := unsafe.Sizeof(T(0)) * 8
	if ^T(0) > 0 {
		if bits == 64 {
			return 0, math.MaxInt64
		}
		return 0, int64(uint64(1)<<bits - 1)
	}
	hi = int64(uint64(1)<<(bits-1) - 1)
	return -hi - 1, hi
}

func wireName[W int32 | int64]() (avroType, goType string) {
	if unsafe.Sizeof(W(0)) == 4 {
		return "int", "int32"
	}
	return "long", "int64"
}

// usIntegerFrom encodes a T as a W. A uint64 can be past MaxInt64, so we
// compare it as one. t is the field's type, for the error.
func usIntegerFrom[W int32 | int64, T intLike](t reflect.Type) userfn {
	lo, hi := intRange[W]()
	avroType, wireGo := wireName[W]()
	return func(dst []byte, p unsafe.Pointer, depth int) ([]byte, error) {
		n := *(*T)(p)
		if ^T(0) > 0 && uint64(n) > uint64(hi) || ^T(0) < 0 && (int64(n) < lo || int64(n) > hi) {
			return nil, &SemanticError{GoType: t, AvroType: avroType, Err: fmt.Errorf("value %d overflows %s", n, wireGo)}
		}
		if unsafe.Sizeof(W(0)) == 4 {
			return appendVarint(dst, int32(n)), nil
		}
		return appendVarlong(dst, int64(n)), nil
	}
}

// integerCodec returns the codec of the Go integer t for the wire integer W.
func integerCodec[W int32 | int64](t reflect.Type) codec {
	switch t.Kind() {
	case reflect.Int:
		return codec{usIntegerFrom[W, int](t), udIntegerTo[W, int](t)}
	case reflect.Int8:
		return codec{usIntegerFrom[W, int8](t), udIntegerTo[W, int8](t)}
	case reflect.Int16:
		return codec{usIntegerFrom[W, int16](t), udIntegerTo[W, int16](t)}
	case reflect.Int32:
		return codec{usIntegerFrom[W, int32](t), udIntegerTo[W, int32](t)}
	case reflect.Int64:
		return codec{usIntegerFrom[W, int64](t), udIntegerTo[W, int64](t)}
	case reflect.Uint:
		return codec{usIntegerFrom[W, uint](t), udIntegerTo[W, uint](t)}
	case reflect.Uint8:
		return codec{usIntegerFrom[W, uint8](t), udIntegerTo[W, uint8](t)}
	case reflect.Uint16:
		return codec{usIntegerFrom[W, uint16](t), udIntegerTo[W, uint16](t)}
	case reflect.Uint32:
		return codec{usIntegerFrom[W, uint32](t), udIntegerTo[W, uint32](t)}
	case reflect.Uint64:
		return codec{usIntegerFrom[W, uint64](t), udIntegerTo[W, uint64](t)}
	}
	return codec{}
}

// usFloating encodes a T as the wire float W. A float64 past float32's range
// becomes +/-Inf on a float32 wire; see avroFloat.
func usFloating[W, T float32 | float64](dst []byte, p unsafe.Pointer, depth int) ([]byte, error) {
	if unsafe.Sizeof(W(0)) == 4 {
		return appendUint32(dst, math.Float32bits(float32(*(*T)(p)))), nil
	}
	return appendUint64(dst, math.Float64bits(float64(*(*T)(p)))), nil
}

// floatCodec returns the codec of the Go float t for the wire float W.
func floatCodec[W float32 | float64](t reflect.Type) codec {
	switch t.Kind() {
	case reflect.Float32:
		return codec{usFloating[W, float32], udFloatTo[W, float32](t)}
	case reflect.Float64:
		return codec{usFloating[W, float64], udFloatTo[W, float64](t)}
	}
	return codec{}
}

func usString(dst []byte, p unsafe.Pointer, depth int) ([]byte, error) {
	return doSerString(dst, *(*string)(p)), nil
}

func usBytes(dst []byte, p unsafe.Pointer, depth int) ([]byte, error) {
	b := *(*[]byte)(p)
	dst = appendVarlong(dst, int64(len(b)))
	return append(dst, b...), nil
}

// ---- Unsafe deserializers ----
//
// We store a string or a []byte through a typed pointer, for the write barrier.

func udBool(src []byte, p unsafe.Pointer, sl *slab) ([]byte, error) {
	if len(src) < 1 {
		return nil, &ShortBufferError{Type: "boolean"}
	}
	*(*bool)(p) = src[0] == 1
	return src[1:], nil
}

// udIntegerTo decodes the wire integer W into a T.
func udIntegerTo[W int32 | int64, T intLike](t reflect.Type) udeserfn {
	lo, hi := intRange[T]()
	avroType, _ := wireName[W]()
	return func(src []byte, p unsafe.Pointer, sl *slab) ([]byte, error) {
		v, src, err := readInt(src, int(unsafe.Sizeof(W(0))*8))
		if err != nil {
			return nil, err
		}
		if v < lo || v > hi {
			return nil, &SemanticError{GoType: t, AvroType: avroType, Err: fmt.Errorf("value %d overflows %s", v, t)}
		}
		*(*T)(p) = T(v)
		return src, nil
	}
}

// udFloatTo decodes the wire float W into a T. As setFloatValue does, we refuse
// a finite float64 that a float32 would make +/-Inf.
func udFloatTo[W, T float32 | float64](t reflect.Type) udeserfn {
	return func(src []byte, p unsafe.Pointer, sl *slab) ([]byte, error) {
		if unsafe.Sizeof(W(0)) == 4 {
			u, src, err := readUint32(src)
			if err != nil {
				return nil, err
			}
			*(*T)(p) = T(math.Float32frombits(u))
			return src, nil
		}
		u, src, err := readUint64(src)
		if err != nil {
			return nil, err
		}
		f := math.Float64frombits(u)
		if unsafe.Sizeof(T(0)) == 4 && finiteFloat32Overflows(f) {
			return nil, &SemanticError{GoType: t, AvroType: "double", Err: fmt.Errorf("value %g overflows float32", f)}
		}
		*(*T)(p) = T(f)
		return src, nil
	}
}

func udStringDeser(src []byte, p unsafe.Pointer, sl *slab) ([]byte, error) {
	n, src, err := readLength(src, "string")
	if err != nil {
		return nil, err
	}
	*(*string)(p) = sl.string(src, n)
	return src[n:], nil
}

// udBytesDeser copies the bytes, unless [AliasInput] is set.
func udBytesDeser(src []byte, p unsafe.Pointer, sl *slab) ([]byte, error) {
	n, src, err := readLength(src, "bytes")
	if err != nil {
		return nil, err
	}
	if sl.aliases() {
		*(*[]byte)(p) = sl.bytes(src, n)
		return src[n:], nil
	}
	b := make([]byte, n)
	copy(b, src[:n])
	*(*[]byte)(p) = b
	return src[n:], nil
}

// nullUnionBytes returns the encoded index of each branch of a null union: 0x00
// for the first and 0x02 for the second.
func nullUnionBytes(nullSecond bool) (nullByte, valByte byte) {
	if nullSecond {
		return 2, 0
	}
	return 0, 2
}
