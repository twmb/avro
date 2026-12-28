package avro

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/twmb/avro/internal/blockcount"
)

type deserfn func(src []byte, v reflect.Value, sl *slab) ([]byte, error)

// into decodes into v. A nil pointer on the way to the value stays nil when the
// value fails.
func (fn deserfn) into(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
	fresh := nilPointerOnPath(v)
	src, err := fn(src, v, sl)
	if err != nil && fresh.IsValid() {
		fresh.SetZero()
	}
	return src, err
}

// readLength reads a length that is not negative and not past the end of src.
// typeName is for the error. We compare as int64, which stays correct on a
// 32-bit build.
func readLength(src []byte, typeName string) (int, []byte, error) {
	length, src, err := readVarlong(src)
	if err != nil {
		return 0, nil, err
	}
	if length < 0 {
		return 0, nil, fmt.Errorf("invalid negative %s length %d", typeName, length)
	}
	if length > int64(len(src)) {
		return 0, nil, shortBuffer(typeName, length, len(src))
	}
	return int(length), src, nil
}

// readBlockHeader reads the header of a block of an array or a map: a count,
// which is 0 at the end and which we return without its sign, and the block's
// size in bytes, or 0 if it has none. The size is unchecked.
func readBlockHeader(src []byte, kind string) (count, size int64, _ []byte, err error) {
	if count, src, err = readVarlong(src); err != nil || count >= 0 {
		return count, 0, src, err
	}
	if count = -count; count < 0 {
		return 0, 0, nil, fmt.Errorf("invalid %s block count", kind)
	}
	size, src, err = readVarlong(src)
	return count, size, src, err
}

var anyType = reflect.TypeFor[any]()

// slab batches small allocations: strings, byte slices, and numbers decoded
// into an any. It also has the state of one decode.
type slab struct {
	buf []byte
	// nums is the rest of the current number slab. See boxNum.
	nums            []uint64
	depth           int // recursion depth; bumped at recursive dispatch sites
	taggedUnions    bool
	tagLogicalTypes bool
	skipUnknown     bool
	// alias is [AliasInput]: a string or bytes is a view of the input.
	alias bool
	// customMatches counts the custom decoders that returned a result and not
	// ErrSkipCustomType. A wrapper compares it before and after a probe: no
	// change means that the re-decode can set bypassCustom. See
	// wrapDeserWithCustomDecoders.
	customMatches int
	// zeroByteItems counts toward maxZeroByteItems.
	zeroByteItems int64
	// bypassCustom has custom-decoder wrappers use their base decoder without a
	// probe, where a probe has shown that no custom matches in the subtree.
	// Without it, nested wrappers would probe again at every level.
	bypassCustom bool
	// cells are the anys that a field of a map[string]any decodes into before
	// the map gets it.
	cells []*any
	key   string // the key of a map's entry; see mapTarget
	text  []byte // the text of a JSON string that had escapes; see consumeText
	// promoted has the bytes of a number that a promotion rewrote, while the
	// reader's decoder reads them.
	promoted [8]byte
}

// slabSize is how many bytes of short strings and byte slices share one
// allocation. It is for speed alone.
const slabSize = 1024

// carve returns the next n bytes of the slab, and never the same byte twice, so
// that string can use unsafe.String. A value you keep keeps its whole slab
// alive, so a large one has its own allocation.
func (s *slab) carve(n int) []byte {
	if n > slabSize/4 {
		return make([]byte, n)
	}
	if len(s.buf) < n {
		s.buf = make([]byte, slabSize)
	}
	b := s.buf[:n:n]
	s.buf = s.buf[n:]
	return b
}

// numSlabLen is how many numbers decoded into an any share one allocation. One
// number you keep keeps all of them alive, so they are few.
const numSlabLen = 8

// eface is the layout of an interface value with no methods: a type word and
// a data word.
type eface struct{ typ, data unsafe.Pointer }

// sliceHeader is the layout of a slice, which a decode into a typed slice
// copies and puts back when the decode fails.
type sliceHeader struct {
	data     unsafe.Pointer
	len, cap int
}

// These fail to compile if an any is not the size of an eface.
var (
	_ [unsafe.Sizeof(eface{}) - unsafe.Sizeof(any(nil))]struct{}
	_ [unsafe.Sizeof(any(nil)) - unsafe.Sizeof(eface{})]struct{}
	_ [unsafe.Sizeof(sliceHeader{}) - unsafe.Sizeof([]byte(nil))]struct{}
	_ [unsafe.Sizeof([]byte(nil)) - unsafe.Sizeof(sliceHeader{})]struct{}
)

// numSlabOK reports whether an any that we point at a number reads back as
// that number. It is false only for a toolchain whose interface value is not
// laid out as eface is, and boxNum then boxes with any(v).
var numSlabOK = func() bool {
	const want = int64(1) << 40
	slot := want
	boxed := any(int64(0))
	(*eface)(unsafe.Pointer(&boxed)).data = unsafe.Pointer(&slot)
	return boxed == any(want)
}()

// hasTarget reports whether isTarget is true for an element of s. Most elements
// have one type, so we ask isTarget only when the type word differs from that
// of the last element whose type is never a target. names are a union's
// envelope keys with TaggedUnions, or nil.
func hasTarget(s []any, names []tagName) bool {
	if !numSlabOK || names != nil {
		for _, x := range s {
			// With TaggedUnions, an envelope of an earlier decode stands
			// for the value inside it.
			if m, ok := x.(map[string]any); ok && len(m) == 1 && names != nil {
				for k, in := range m {
					if isTag(names, k) {
						x = in
					}
				}
			}
			if isTarget(x) {
				return true
			}
		}
		return false
	}
	var never unsafe.Pointer
	for i := range s {
		typ := (*eface)(unsafe.Pointer(&s[i])).typ
		if typ == nil || typ == never {
			continue
		}
		switch s[i].(type) {
		case int64, int32, string, float64, float32, bool, []byte, time.Time, time.Duration:
			never = typ
			continue
		}
		if isTarget(s[i]) {
			return true
		}
	}
	return false
}

// numLike is a number type we decode into an any. ~int64 takes in
// time.Duration, the any value of a time-millis or time-micros.
type numLike interface {
	int32 | ~int64 | float32 | float64
}

// boxNum returns any(v), with v in the slab, so that numSlabLen numbers share
// one allocation. We never write a slot again, since the runtime treats the
// value behind an any as immutable. With no slab, or for a value whose bits are
// under 256, which the runtime boxes with no allocation, we use any(v) itself.
func boxNum[T numLike](sl *slab, v T) any {
	var small bool
	if unsafe.Sizeof(v) == 4 {
		small = *(*uint32)(unsafe.Pointer(&v)) < 256
	} else {
		small = *(*uint64)(unsafe.Pointer(&v)) < 256
	}
	if sl == nil || small || !numSlabOK {
		return v
	}
	if len(sl.nums) == 0 {
		sl.nums = make([]uint64, numSlabLen)
	}
	slot := unsafe.Pointer(&sl.nums[0])
	sl.nums = sl.nums[1:]
	*(*T)(slot) = v
	// A zero T is boxed with no allocation and has T's type word.
	boxed := any(T(0))
	(*eface)(unsafe.Pointer(&boxed)).data = slot
	return boxed
}

// cell returns a nil any to decode into, which putCell takes back.
func (s *slab) cell() *any {
	n := len(s.cells)
	if n == 0 {
		return new(any)
	}
	c := s.cells[n-1]
	s.cells = s.cells[:n-1]
	return c
}

func (s *slab) putCell(c *any) {
	*c = nil
	s.cells = append(s.cells, c)
}

// aliases reports whether a string or bytes may point into the input. s can be
// nil, as setDecimalBytes passes it.
func (s *slab) aliases() bool { return s != nil && s.alias }

func (s *slab) string(src []byte, n int) string {
	if s.alias {
		return unsafe.String(unsafe.SliceData(src), n)
	}
	b := s.carve(n)
	copy(b, src[:n])
	return unsafe.String(unsafe.SliceData(b), n)
}

func (s *slab) bytes(src []byte, n int) []byte {
	if s == nil || n == 0 {
		// Empty bytes must not be nil, as carve(0) of a new slab is.
		b := make([]byte, n)
		copy(b, src[:n])
		return b
	}
	if s.alias {
		return src[:n:n]
	}
	b := s.carve(n)
	copy(b, src[:n])
	return b
}

var slabPool = sync.Pool{New: func() any { return &slab{} }}

// put resets sl's per-call state and returns it to the pool. We keep buf and
// nums so the next caller reuses their backing memory.
func (sl *slab) put() {
	sl.depth = 0
	sl.taggedUnions = false
	sl.tagLogicalTypes = false
	sl.skipUnknown = false
	sl.alias = false
	sl.customMatches = 0
	sl.zeroByteItems = 0
	sl.bypassCustom = false
	sl.key = "" // can be part of your src
	if cap(sl.text) > 1<<16 {
		sl.text = nil
	}
	slabPool.Put(sl)
}

// Decode reads Avro binary from src into v and returns the remaining bytes.
// v must be a non-nil pointer to a type compatible with the schema:
//
//   - null: any (always decodes to nil)
//   - boolean: bool, any
//   - int, long: int, int8-int64, uint8-uint64, any
//   - float: float32, float64, any
//   - double: float64, float32, any
//   - string: string, []byte, any; also [encoding.TextUnmarshaler]
//   - bytes: []byte, string, any
//   - enum: string, int/uint (ordinal), any
//   - fixed: [N]byte, []byte, any
//   - array: slice, any
//   - map: map[string]T, any
//   - union: any, *T (for ["null", T] unions), or the matched branch type
//   - record: struct (matched by field name or `avro` tag), map[string]any,
//     [ArrayRecord] (matched by slice index), any
//
// When decoding into *any, primitive types become nil, bool, int32, int64,
// float32, float64, string, []byte, []any, or map[string]any (for records).
// Logical types decode to their natural Go equivalents:
//
//   - date, timestamp-millis/micros/nanos: [time.Time] (UTC)
//   - local-timestamp-millis/micros/nanos: [time.Time] (UTC; wall-clock
//     fields encode/decode as if UTC, matching Java's reference impl)
//   - time-millis, time-micros: [time.Duration]
//   - decimal: [*math/big.Rat]
//   - uuid on string: string
//   - uuid on fixed(16): [16]byte
//   - duration: [Duration]
//
// Decode reuses addressable values in v, with the following rules:
//
//   - A map keeps the keys it already has.
//   - When a union has two or more Avro records or maps, decoding one of
//     them into a Go map always creates a new map.
//
// Into an any:
//
//   - Decoding into an existing pointer, map, or slice, where the type is
//     incompatible, is an error.
//   - Avro primitives are replaced (including []byte).
//   - In a union, Decode replaces a value in the any that has another
//     branch's type.
//
// If you reuse v, copy out what you need before you decode into v again.
//
// We limit what a few bytes of src can make us allocate. Array items that take
// no bytes, such as nulls, are limited to 1,048,576 in one value, all its
// arrays together, and a big-decimal's scale is limited to 16,384.
//
// To produce JSON from decoded *any data use [Schema.EncodeJSON], not a
// generic JSON encoder: EncodeJSON is schema-aware and converts decoded values
// back to their Avro representations (time.Time to epoch integers, []byte to
// \uXXXX strings).
//
// Decode is liberal in what it accepts: we tolerate non-canonical input rather
// than rejecting it, such as a non-0/1 boolean byte that Java also reads as
// false. Encode is canonical, so such input round-trips to the canonical form.
func (s *Schema) Decode(src []byte, v any, opts ...Opt) ([]byte, error) {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return nil, errNonPointerTarget
	}
	sl := slabPool.Get().(*slab)
	if len(opts) > 0 {
		cfg := parseOpts(opts)
		sl.taggedUnions = cfg.tagged
		sl.tagLogicalTypes = cfg.tagLogical
		sl.skipUnknown = cfg.skipUnknown
		sl.alias = cfg.alias
	}
	rest, err := s.deser.into(src, rv.Elem(), sl)
	sl.put()
	if err != nil {
		return nil, err
	}
	return rest, nil
}

///////////
// UNION //
///////////

type deserUnion struct {
	fns []deserfn
	// branchNames and logicalNames are the tags we write for each branch: its
	// name, and its name with its logical type. A branch with no logical type,
	// or whose logical name is another branch's name, has its plain name in
	// both.
	branchNames  []tagName
	logicalNames []tagName
	// noWrap disables maybeWrap. Resolve sets it where only the writer has a
	// union: a tag would name a branch of a union that your schema lacks.
	noWrap bool
	// shape is what each branch decodes to in an any, which the `branch`
	// method reads to apply the union rules.
	shape unionShape
}

// unionShape says what each branch decodes to in an any, for two rules about
// the value a target already has: a value with another branch's type is
// replaced, and a union with two or more records or maps always decodes one
// into a new map.
type unionShape struct {
	class              []byte // per branch: 'm', 'a', 'r', 'n' for null, or 0
	maps, arrays, rats int    // how many branches have each class
	// customGo has the GoType of each CustomType with a Decode on a branch.
	customGo []reflect.Type
	// names are the keys of a TaggedUnions envelope. A one-key map with another
	// key is no envelope.
	names []tagName
}

func unionClass(n *schemaNode) byte {
	if n == nil {
		return 0
	}
	if n.logical == "decimal" || n.logical == "big-decimal" {
		return 'r'
	}
	switch n.kind {
	case "record", "map":
		return 'm'
	case "array":
		return 'a'
	case "null":
		return 'n'
	}
	return 0
}

// newUnionShape returns the shape of a union with these branches, where custom
// is the custom-type overlay of the schema the union is in.
func newUnionShape(branches []*schemaNode, custom map[*schemaNode]*customWiring) unionShape {
	u := unionShape{class: make([]byte, len(branches))}
	for i, b := range branches {
		u.class[i] = unionClass(b)
		if w := custom[b]; w != nil {
			// We add each type once, or a wide union would make a long list.
			for _, t := range w.goTypes {
				if !slices.Contains(u.customGo, t) {
					u.customGo = append(u.customGo, t)
				}
			}
		}
		switch u.class[i] {
		case 'm':
			u.maps++
		case 'a':
			u.arrays++
		case 'r':
			u.rats++
		}
	}
	return u
}

// replaces reports whether a value of a branch of class c replaces x, the value
// of an any: x has the type of another branch, and a decode of c outside a
// union would decode into x or fail.
func (u *unionShape) replaces(x any, c byte) bool {
	if x == nil {
		return false
	}
	// A custom type on a branch decodes to the Go type it declares.
	if len(u.customGo) > 0 && slices.Contains(u.customGo, reflect.TypeOf(x)) {
		return true
	}
	switch x.(type) {
	case map[string]any, ArrayRecord:
		return c != 'm' && u.maps > 0 || c == 'm' && u.maps > 1
	case []any:
		return c != 'a' && u.arrays > 0
	case *big.Rat:
		return c != 'r' && u.rats > 0
	}
	switch v := reflect.ValueOf(x); v.Kind() {
	case reflect.Map:
		return c != 'm' && u.maps > 0 || c == 'm' && u.maps > 1
	case reflect.Slice:
		return v.Type().Elem().Kind() != reflect.Uint8 && c != 'a' && u.arrays > 0
	}
	return false
}

// unionTarget says where a branch's value goes: straight into the target, or
// into a cell, a new value of slot's type that starts as seed. store puts the
// cell in the target once the decode worked, so that one that fails or panics
// leaves the target alone.
type unionTarget struct {
	slot   reflect.Value // the any or the map the value goes in
	seed   any           // what the value decodes into: what slot has, or nil
	env    reflect.Value // an any whose TaggedUnions envelope has a pointer to slot
	inside any           // that pointer
}

// target sets t to where a value of a branch of class c goes, given what v
// already has, and reports whether it decodes straight into the target, at dst.
// tagged is whether TaggedUnions wraps the value, in which case an envelope in
// v stands for the value inside it.
func (u *unionShape) target(t *unionTarget, v reflect.Value, c byte, tagged bool) (direct bool) {
	// A null decodes into no value, so it decodes straight into v.
	if c == 'n' {
		return true
	}
	direct = true
	// We follow the pointers that the decoders follow, and allocate none.
	for ptrs := 0; followsIndirect(v, &ptrs); {
		if v.Kind() == reflect.Pointer && !v.IsNil() {
			v = v.Elem()
			continue
		}
		if v.Kind() != reflect.Interface || !v.CanSet() || !v.CanInterface() {
			break
		}
		x := v.Interface()
		env := false
		if w, ok := x.(map[string]any); ok && len(w) == 1 && tagged {
			for k, in := range w {
				// The rules apply to the value inside an envelope.
				if isTag(u.names, k) {
					tagged, env, direct = false, true, false
					x = in
				}
			}
		}
		replace := u.replaces(x, c)
		if p := reflect.ValueOf(x); !replace && p.Kind() == reflect.Pointer && !p.IsNil() {
			if !followsIndirect(p, &ptrs) {
				break
			}
			if env {
				t.env, t.inside = v, x
			}
			v = p.Elem()
			continue
		}
		t.slot, t.seed = v, x
		if replace {
			t.seed, direct = nil, false
			// A record gets a new row, as it gets a new map.
			if _, ok := x.(ArrayRecord); ok && c == 'm' {
				t.seed = ArrayRecord{}
			}
		}
		return direct
	}
	switch {
	case (v.Kind() == reflect.Map || v.Type() == arrayRecordType) && c == 'm' && u.maps > 1 && !v.IsNil() && v.CanSet():
		t.slot, direct = v, false
	case t.env.IsValid():
		// A typed value behind the envelope's pointer decodes through it.
		t.slot, t.seed, t.env = t.env, t.inside, reflect.Value{}
	}
	return direct
}

// dst returns where a value that decodes straight into the target v goes: the
// any that target stopped at, which is where v's pointers lead, so that a
// custom type's branch decodes into the same any as every other branch.
func (t *unionTarget) dst(v reflect.Value) reflect.Value {
	if t.slot.IsValid() {
		return t.slot
	}
	return v
}

// cell returns a new value of slot's type that has seed.
func (t *unionTarget) cell() reflect.Value {
	if t.slot.Type() == anyType {
		p := new(any)
		*p = t.seed
		return reflect.ValueOf(p).Elem()
	}
	c := reflect.New(t.slot.Type()).Elem()
	if t.seed != nil {
		c.Set(reflect.ValueOf(t.seed))
	}
	return c
}

// store puts the decoded c in the target, behind the pointer that an envelope
// had, if any.
func (t *unionTarget) store(c reflect.Value) {
	t.slot.Set(c)
	if t.env.IsValid() {
		t.env.Set(reflect.ValueOf(t.inside))
	}
}

// wrapEnvelope wraps the any at v, or behind v's pointers, in an envelope named
// name. A nil any, an interface with methods, which a map[string]any lacks, and
// any other target keep the bare value.
func wrapEnvelope(v reflect.Value, name string) {
	v = derefNoAlloc(v)
	if v.Kind() != reflect.Interface || !v.Elem().IsValid() || !mapStringAnyType.AssignableTo(v.Type()) {
		return
	}
	v.Set(reflect.ValueOf(map[string]any{name: v.Elem().Interface()}))
}

// unionShapeOf returns n's shape as a union, which is empty for a reader that
// is no union where the writer is one.
func unionShapeOf(n *schemaNode) *unionShape {
	if n.kind != "union" {
		return new(unionShape)
	}
	return &n.tags.shape
}

// readerShape returns the shape of the reader union r for a resolved decoder.
// branches are the reader branches that the writer's values decode as, and
// custom is the reader's overlay.
func readerShape(r *schemaNode, custom map[*schemaNode]*customWiring, branches ...*schemaNode) unionShape {
	u := newUnionShape(r.branches, custom)
	u.names = unionShapeOf(r).names
	u.class = make([]byte, len(branches))
	for i, b := range branches {
		u.class[i] = unionClass(b)
	}
	return u
}

func (s *deserUnion) deser(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
	idx, src, err := readVarint(src)
	if err != nil {
		return nil, err
	}
	if idx < 0 || int(idx) >= len(s.fns) {
		return nil, fmt.Errorf("union index %d out of range [0, %d)", idx, len(s.fns))
	}
	return s.branch(src, v, sl, int(idx), s.fns[idx])
}

// branch decodes a value of branch idx into v with fn. The union rules apply
// to the value v has, and TaggedUnions wraps the result.
func (s *deserUnion) branch(src []byte, v reflect.Value, sl *slab, idx int, fn deserfn) ([]byte, error) {
	var t unionTarget
	var fresh reflect.Value // see nilPointerOnPath
	dst, inCell := v, false
	if v.Kind() != reflect.Interface || !v.IsNil() {
		var c byte
		if idx < len(s.shape.class) {
			c = s.shape.class[idx]
		}
		if s.shape.target(&t, v, c, sl.taggedUnions && !s.noWrap) {
			dst = t.dst(v)
		} else {
			dst, inCell = t.cell(), true
		}
		fresh = nilPointerOnPath(dst)
	}
	src, err := fn(src, dst, sl)
	if err != nil {
		if fresh.IsValid() {
			fresh.SetZero()
		}
		return src, err
	}
	if inCell {
		t.store(dst)
	}
	s.maybeWrap(v, sl, int32(idx))
	return src, nil
}

func (s *deserUnion) maybeWrap(v reflect.Value, sl *slab, idx int32) {
	if s.noWrap || !sl.taggedUnions {
		return
	}
	name := s.branchNames[idx]
	if sl.tagLogicalTypes {
		name = s.logicalNames[idx]
	}
	wrapEnvelope(v, name.text())
}

// deserNullUnion decodes ["null", T].
func deserNullUnion(u *deserUnion) deserfn { return deserNullUnionAt(u, 1, 0, 2) }

func deserNullSecondUnion(u *deserUnion) deserfn { return deserNullUnionAt(u, 0, 2, 0) }

// readNullUnionIndex reads the branch index of a 2-branch null union. It is a
// varint, and we accept a longer spelling of it, such as 0x80 0x00, as Java
// does.
func readNullUnionIndex(src []byte, valIdx int, nullByte, valByte byte) (bool, []byte, error) {
	if len(src) < 1 {
		return false, nil, &ShortBufferError{Type: "union index"}
	}
	if src[0]&0x80 == 0 {
		switch src[0] {
		case nullByte:
			return false, src[1:], nil
		case valByte:
			return true, src[1:], nil
		default:
			return false, nil, fmt.Errorf("invalid null-union index byte 0x%02x", src[0])
		}
	}
	i, rest, err := readVarint(src)
	if err != nil {
		return false, nil, err
	}
	switch i {
	case int32(valIdx):
		return true, rest, nil
	case int32(1 - valIdx):
		return false, rest, nil
	default:
		return false, nil, fmt.Errorf("union index %d out of range [0,2)", i)
	}
}

// deserNullUnionAt decodes a null union whose T is at valIdx. nullByte and
// valByte are the one-byte indexes.
func deserNullUnionAt(u *deserUnion, valIdx int, nullByte, valByte byte) deserfn {
	return func(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
		isVal, src, err := readNullUnionIndex(src, valIdx, nullByte, valByte)
		if err != nil {
			return nil, err
		}
		if !isVal {
			v.Set(reflect.Zero(v.Type()))
			return src, nil
		}
		// fn follows v's pointers itself, so that a CustomType can return a
		// pointer for a *T target.
		return u.branch(src, v, sl, valIdx, u.fns[valIdx])
	}
}

// deserNullUnionIface returns the deserIfaceFn of a null union that fn decodes,
// or nil unless its T is a plain primitive. With TaggedUnions it calls fn, so
// that only maybeWrap tags a value.
func deserNullUnionIface(meta *fieldMeta, fn deserfn) deserIfaceFn {
	inner := ifaceFnForPrimitive(meta.inner)
	if inner == nil {
		return nil
	}
	nullByte, valByte := nullUnionBytes(meta.nullSecond)
	valIdx := 1
	if meta.nullSecond {
		valIdx = 0
	}
	return func(src []byte, sl *slab) (any, []byte, error) {
		if sl.taggedUnions {
			cell := reflect.New(anyType).Elem()
			src, err := fn(src, cell, sl)
			if err != nil {
				return nil, nil, err
			}
			return cell.Interface(), src, nil
		}
		isVal, src, err := readNullUnionIndex(src, valIdx, nullByte, valByte)
		if err != nil {
			return nil, nil, err
		}
		if !isVal {
			return nil, src, nil
		}
		return inner(src, sl)
	}
}

////////////////
// PRIMITIVES //
////////////////

var deserPrimitive = map[string]deserfn{
	"null":    deserNull,
	"boolean": deserBoolean,
	"int":     deserInteger[int32],
	"long":    deserInteger[int64],
	"float":   deserFloat,
	"double":  deserDouble,
	"bytes":   deserLen("bytes", setBytes("bytes")),
	"string":  deserLen("string", setString),
}

// setter stores b, the content of a string, a bytes, or a fixed, in v as its
// schema's type and logical type ask. b can be your input.
type setter func(v reflect.Value, b []byte, sl *slab) error

// deserLen decodes a string or a bytes, and deserSize a fixed of size bytes.
// name is what an error calls it.
func deserLen(name string, set setter) deserfn {
	return func(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
		n, src, err := readLength(src, name)
		if err != nil {
			return nil, err
		}
		return src[n:], set(v, src[:n], sl)
	}
}

func deserSize(name string, size int, set setter) deserfn {
	return func(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
		if err := needLen(src, size, name); err != nil {
			return nil, err
		}
		return src[size:], set(v, src[:size], sl)
	}
}

func deserNull(src []byte, v reflect.Value, _ *slab) ([]byte, error) {
	v.Set(reflect.Zero(v.Type()))
	return src, nil
}

func deserBoolean(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
	if len(src) < 1 {
		return nil, &ShortBufferError{Type: "boolean"}
	}
	// Only 1 is true, as in Java. The spec has 0 and 1.
	b := src[0] == 1
	return src[1:], setBool(indirectAlloc(v), b)
}

func setBool(v reflect.Value, b bool) error {
	switch v.Kind() {
	case reflect.Interface:
		return setIface(v, reflect.ValueOf(b), "boolean")
	case reflect.Bool:
		v.SetBool(b)
		return nil
	}
	return semErr(v, "boolean")
}

func deserInteger[W int32 | int64](src []byte, v reflect.Value, sl *slab) ([]byte, error) {
	n, src, err := readInt(src, int(unsafe.Sizeof(W(0))*8))
	if err != nil {
		return nil, err
	}
	avroType, _ := wireName[W]()
	return src, setIntegerWire(indirectAlloc(v), W(n), avroType, sl)
}

// deserFloat stores a float32 as it is, since a signaling NaN does not survive
// a float64.
func deserFloat(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
	u, src, err := readUint32(src)
	if err != nil {
		return nil, err
	}
	x := math.Float32frombits(u)
	switch v = indirectAlloc(v); v.Kind() {
	case reflect.Interface:
		return src, setIface(v, reflect.ValueOf(boxNum(sl, x)), "float")
	case reflect.Float32:
		*(*float32)(unsafe.Pointer(v.UnsafeAddr())) = x
		return src, nil
	}
	return src, setFloatValue(v, float64(x), "float", 32, sl)
}

func deserDouble(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
	u, src, err := readUint64(src)
	if err != nil {
		return nil, err
	}
	return src, setFloatValue(indirectAlloc(v), math.Float64frombits(u), "double", 64, sl)
}

/////////////
// COMPLEX //
/////////////

// deserIfaceFn decodes a primitive to an any, without the allocation that a
// deserfn makes for a reflect.Value of an any. It is nil where there is none,
// and you use the deserfn.
type deserIfaceFn func(src []byte, sl *slab) (any, []byte, error)

type deserRecordField struct {
	name    string
	fn      deserfn
	fnIface deserIfaceFn // non-nil iff f.fn handles a primitive that benefits from iface-direct decode
	meta    *fieldMeta   // nil in a resolved record

	// idx is the field's index in deserRecord.names. It is -1 for a writer's
	// field that the reader lacks, whose value fn only skips.
	idx int
}

// deserRecord decodes a record. The fields are in wire order, and names is the
// record's fields as a target has them, which differ in a resolved record.
type deserRecord struct {
	fields  []deserRecordField
	names   []string
	mapped  [2]byType[*cachedMapping] // the second is for SkipUnknown
	structs [2]byType[*structDeser]   // as mapped
	skips   skipRecordFields          // for the fields that SkipUnknown skips
}

func (s *deserRecord) deser(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
	v = indirectAlloc(v)
	if v.Kind() == reflect.Struct {
		if c := s.structFor(v.Type(), sl.skipUnknown); c != nil {
			return deserStruct(src, c, unsafe.Pointer(v.UnsafeAddr()), sl)
		}
	}
	if sl.depth >= maxDepth {
		return nil, errTooDeep
	}
	var to recordTarget
	err := s.target(&to, v, sl)
	if err != nil {
		return nil, err
	}
	sl.depth++
	for i := range s.fields {
		f := &s.fields[i]
		if f.idx < 0 {
			if src, err = f.fn(src, reflect.Value{}, sl); err != nil {
				sl.depth--
				return nil, err
			}
			continue
		}
		// fnIface gives a new value, so it is not for a field whose old value
		// is a target. Only a target can have a pointer, which into is for.
		if takesAny := to.takesAny(f.idx, f.name); takesAny && f.fnIface != nil {
			var x any
			if x, src, err = f.fnIface(src, sl); err == nil {
				to.setAny(f.idx, f.name, x)
			}
		} else {
			err = to.field(f.idx, f.name, func(v reflect.Value) (err error) {
				if takesAny {
					src, err = f.fn(src, v, sl)
				} else {
					src, err = f.fn.into(src, v, sl)
				}
				return err
			})
		}
		if err != nil {
			sl.depth--
			return nil, recordFieldError(to.typ, f.name, err)
		}
	}
	sl.depth--
	to.done()
	return src, nil
}

// mapTarget is a map that Decode or DecodeJSON puts entries into.
type mapTarget struct {
	v     reflect.Value  // the target: a map, or an any
	in    reflect.Value  // the map: the one that v has, or a new one
	anys  bool           // the map is a map[string]any, which is m rather than in
	m     map[string]any // see anys
	made  bool           // the map is new, and v does not have it yet
	reuse bool           // the map had entries, so a value can decode into the one it has
	key   reflect.Value  // sl.key, as a key of in
	elem  reflect.Value  // where a value decodes, except one for m
	kind  string
	sl    *slab
}

// init makes t the target in, which is the map of v, or a nil map.
func (t *mapTarget) init(v, in reflect.Value, kind string, sl *slab) error {
	t.v, t.in, t.kind, t.sl = v, in, kind, sl
	typ := in.Type()
	if t.anys = typ == mapStringAnyType; t.anys {
		if !in.IsNil() {
			t.m = in.Interface().(map[string]any)
		}
		t.reuse = len(t.m) > 0
		return nil
	}
	if typ.Kind() != reflect.Map || typ.Key().Kind() != reflect.String {
		return semErr(in, kind)
	}
	t.reuse = in.Len() > 0 && reusesMapValue(typ.Elem())
	return nil
}

// grow makes the map, with room for n entries, if there is none.
func (t *mapTarget) grow(n int) {
	switch {
	case t.anys && t.m == nil:
		t.m, t.made = make(map[string]any, n), true
	case !t.anys && t.in.IsNil():
		t.in, t.made = reflect.MakeMapWithSize(t.in.Type(), n), true
	}
}

// takesAny reports whether the value of key can go into the map as a new any:
// the map takes one, and has nothing for the value to decode into.
func (t *mapTarget) takesAny(key string) bool {
	return t.anys && !(t.reuse && isTarget(t.m[key]))
}

// entry decodes the value of key with decode, which gets the value to decode
// into, and stores it in the map.
func (t *mapTarget) entry(key string, decode func(reflect.Value) error) error {
	if t.anys {
		cell := t.sl.cell()
		if t.reuse {
			if old := t.m[key]; isTarget(old) {
				*cell = old
			}
		}
		if err := decode(reflect.ValueOf(cell).Elem()); err != nil {
			return err
		}
		t.m[key] = *cell
		t.sl.putCell(cell)
		return nil
	}
	if !t.elem.IsValid() {
		typ := t.in.Type()
		t.elem = reflect.New(typ.Elem()).Elem()
		t.key = reflect.NewAt(typ.Key(), unsafe.Pointer(&t.sl.key)).Elem()
	}
	if err := validateJSONNumberMapKey(key, t.key.Type(), t.kind); err != nil {
		return err
	}
	if t.reuse {
		t.sl.key = key
		if old := t.in.MapIndex(t.key); old.IsValid() {
			t.elem.Set(old)
		}
	}
	if err := decode(t.elem); err != nil {
		return err
	}
	t.sl.key = key // a map in the value can have set it
	t.in.SetMapIndex(t.key, t.elem)
	t.elem.SetZero()
	return nil
}

// done stores a new map in v, so that a nil map gets one only from a decode
// that worked.
func (t *mapTarget) done() {
	t.grow(0)
	switch {
	case t.made && t.anys:
		t.v.Set(reflect.ValueOf(t.m))
	case t.made:
		t.v.Set(t.in)
	}
}

// recordTarget is what a record decodes into: a map, an ArrayRecord, or a
// struct. Decode has structDeser for a struct.
type recordTarget struct {
	mapTarget
	typ     reflect.Type // what the error of a field names, or nil for a map
	row     ArrayRecord
	mapping *cachedMapping // of a struct, which is in
}

// target makes t the target of a record in v, which is no pointer.
func (s *deserRecord) target(t *recordTarget, v reflect.Value, sl *slab) (err error) {
	in := v
	if v.Kind() == reflect.Interface {
		if in, err = anyTarget(v, "record", mapStringAnyType); err != nil {
			return err
		}
	}
	switch typ := in.Type(); {
	case typ == arrayRecordType && (v.CanAddr() || v.Kind() == reflect.Interface):
		t.typ, t.v, t.row = typ, v, reuseOrMakeArrayRecord(*(*ArrayRecord)(addressOf(in)), len(s.names))
		return nil
	case typ.Kind() == reflect.Struct:
		t.typ, t.in = typ, in
		t.mapping, err = s.mapping(typ, sl.skipUnknown)
		return err
	}
	if err = t.init(v, in, "record", sl); err == nil {
		t.grow(len(s.names))
	}
	return err
}

// takesAny and setAny are those of a mapTarget, for field i.
func (t *recordTarget) takesAny(i int, name string) bool {
	if t.row != nil {
		return !isTarget(t.row[i])
	}
	return t.mapTarget.takesAny(name)
}

func (t *recordTarget) setAny(i int, name string, x any) {
	if t.row != nil {
		t.row[i] = x
	} else {
		t.m[name] = x
	}
}

// field decodes field i of a map or an ArrayRecord with decode, which gets the
// value to decode into.
func (t *recordTarget) field(i int, name string, decode func(reflect.Value) error) error {
	if t.row != nil {
		return decode(reflect.ValueOf(&t.row[i]).Elem())
	}
	return t.entry(name, decode)
}

// done is that of a mapTarget.
func (t *recordTarget) done() {
	switch {
	case t.row != nil && t.v.Kind() == reflect.Slice:
		*(*ArrayRecord)(unsafe.Pointer(t.v.UnsafeAddr())) = t.row
	case t.row != nil:
		t.v.Set(reflect.ValueOf(t.row))
	case t.mapping == nil:
		t.mapTarget.done()
	}
}

// reuseOrMakeArrayRecord returns n slots in row's backing array if they fit,
// for you to decode a stream into one row, or in a new one. A slot keeps its
// value, which its field decodes into. The result is never nil, even with no
// fields, since a nil ArrayRecord is null.
func reuseOrMakeArrayRecord(row ArrayRecord, n int) ArrayRecord {
	if row == nil || cap(row) < n {
		return make(ArrayRecord, n)
	}
	return row[:n]
}

type deserEnum struct {
	symbols []string
	// boxed has each symbol in an any, so that boxing one never allocates.
	boxed []any
}

func newDeserEnum(symbols []string) *deserEnum {
	boxed := make([]any, len(symbols))
	for i, s := range symbols {
		boxed[i] = s
	}
	return &deserEnum{symbols: symbols, boxed: boxed}
}

// setEnumTarget stores an enum's symbol in v, or its index idx in an integer.
func setEnumTarget(v reflect.Value, idx int, symbol string) error {
	if v.Kind() == reflect.Interface {
		return setIface(v, reflect.ValueOf(symbol), "enum")
	}
	// A text method comes before the kind, as in serEnum. We ask for one before
	// we convert symbol, which allocates.
	if v.CanAddr() && implementsTextUnmarshaler(v.Type()) {
		return tryTextUnmarshal(v, []byte(symbol))
	}
	switch {
	case v.Kind() == reflect.String:
		return setStringTarget(v, symbol, "enum")
	case v.CanInt() || v.CanUint():
		return setInteger(v, int64(idx), "enum")
	}
	return semErrText(v, "enum", true)
}

func (s *deserEnum) deser(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
	idx, src, err := readVarint(src)
	if err != nil {
		return nil, err
	}
	if idx < 0 || int(idx) >= len(s.symbols) {
		return nil, fmt.Errorf("enum index %d out of range [0, %d)", idx, len(s.symbols))
	}
	if v = indirectAlloc(v); v.Kind() == reflect.Interface {
		return src, setIface(v, reflect.ValueOf(s.boxed[idx]), "enum")
	}
	return src, setEnumTarget(v, int(idx), s.symbols[idx])
}

// maxZeroByteItems caps the array items that take no bytes in one value, all
// its arrays together, or a 10-byte input could claim 10 billion nulls: a 160
// GB []any. Both encoders and both decoders count toward it, so that none
// writes a value that another refuses. An OCF reader caps a block of values
// that take no bytes at it as well.
const maxZeroByteItems = 1 << 20

var errZeroByteItems = fmt.Errorf("the arrays of one value have more than %d zero-byte items", maxZeroByteItems)

func init() { blockcount.Max = maxBlockRecords }

// maxBlockRecords is blockcount.Max.
func maxBlockRecords(s any, n int) int64 {
	if m := s.(*Schema).node.minBytes; m > 0 {
		return int64(n / m)
	}
	return maxZeroByteItems
}

// checkBlock refuses the count of a block that left bytes cannot have, where an
// item takes at least min bytes. Items that can take none count toward
// maxZeroByteItems instead, so min must never be rounded up.
func checkBlock(kind string, count int64, left, min int, sl *slab) error {
	if min <= 0 {
		return sl.chargeZeroByteItems(count)
	}
	if count > int64(left)/int64(min) {
		return fmt.Errorf("%s block count %d exceeds remaining buffer length %d (min %d byte/item): %w", kind, count, left, min, &ShortBufferError{Type: kind + " block", Have: left})
	}
	return nil
}

// chargeZeroByteItems counts items toward maxZeroByteItems. We compare before
// we add, since the sum could wrap.
func (s *slab) chargeZeroByteItems(count int64) error {
	if count > maxZeroByteItems-s.zeroByteItems {
		return errZeroByteItems
	}
	s.zeroByteItems += count
	return nil
}

// decimalScaleLimit caps the scale of a decimal, so that hostile input cannot
// make us compute a huge 10^scale. 10^(1<<14) is 6.8 KB. Java and avro-rs never
// compute 10^scale, but a big.Rat needs it.
const decimalScaleLimit = 1 << 14

// maxRatInputLen caps what we give big.Rat.SetString, which is quadratic. A
// decimal has at most maxDecimalPrecision digits, about 79,000.
const maxRatInputLen = 1 << 17 // 128 KiB

// maxDecimalUnscaledBytes caps an unscaled value, on decode and encode, since
// converting it to base 10 is superlinear, which Java, fastavro, and avro-rs do
// not do.
const maxDecimalUnscaledBytes = 32 << 10

// maxDecimalPrecision is the most digits that a precision may name: those of
// the longest unscaled value that maxDecimalUnscaledBytes allows.
var maxDecimalPrecision = maxDecimalDigits(maxDecimalUnscaledBytes)

// checkDecimalUnscaledLen returns an error for an unscaled value over the cap.
// Every decimal path that can go over the cap calls it or
// checkDecimalUnscaledSize, so that encode and decode refuse the same values.
func checkDecimalUnscaledLen(b []byte) error {
	return checkDecimalUnscaledSize(decimalSignificantLen(b))
}

// decimalSignificantLen returns the length of b without the leading bytes that
// only extend its sign, such as the padding of a fixed, which cost nothing to
// convert. For a b within the cap, we return len(b).
func decimalSignificantLen(b []byte) int {
	if len(b) <= maxDecimalUnscaledBytes {
		return len(b)
	}
	i := 0
	for i+1 < len(b) && (b[i] == 0 && b[i+1]&0x80 == 0 || b[i] == 0xff && b[i+1]&0x80 != 0) {
		i++
	}
	return len(b) - i
}

// checkDecimalUnscaledSize is checkDecimalUnscaledLen for a length.
func checkDecimalUnscaledSize(n int) error {
	if n > maxDecimalUnscaledBytes {
		return fmt.Errorf("decimal unscaled value of %d bytes exceeds %d byte limit", n, maxDecimalUnscaledBytes)
	}
	return nil
}

// isJSONNumber reports whether s is a JSON number. big.Rat.SetString also takes
// hex, underscores, and fractions, so we ask this first. json.Valid allows
// whitespace around the number, which we do not.
func isJSONNumber(s string) bool {
	if len(s) == 0 {
		return false
	}
	if first := s[0]; first != '-' && (first < '0' || first > '9') {
		return false
	}
	switch s[len(s)-1] {
	case ' ', '\t', '\n', '\r':
		return false
	}
	// json.Valid only reads, so we give it s's own bytes.
	return json.Valid(unsafe.Slice(unsafe.StringData(s), len(s)))
}

// numberExponent splits s, a JSON number, into its digits, with their sign and
// decimal point, and the power of ten that they are times as a whole number.
func numberExponent(s string) (digits string, exp int64, err error) {
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		if exp, err = strconv.ParseInt(s[i+1:], 10, 64); err != nil {
			// The grammar is valid, so ParseInt can fail only on range.
			return "", 0, fmt.Errorf("decimal exponent %s overflows int64", truncForError(s[i+1:]))
		}
		s = s[:i]
	}
	if i := strings.IndexByte(s, '.'); i >= 0 {
		fracLen := int64(len(s) - i - 1)
		if exp < math.MinInt64+fracLen {
			return "", 0, errors.New("decimal exponent overflow")
		}
		exp -= fracLen
	}
	return s, exp, nil
}

// boundedRatFromString parses the JSON number s. It returns false with no error
// for an s that is no number, and an error for a number that is too long, is
// invalid JSON, or has an exponent past decimalScaleLimit, since SetString
// would compute 10^|exp|.
func boundedRatFromString(s string) (*big.Rat, bool, error) {
	s, _, ok, err := boundedNumber(s)
	if !ok {
		return nil, false, err
	}
	r, ok := new(big.Rat).SetString(s)
	return r, ok, nil
}

// boundedNumber checks s as boundedRatFromString does, and returns the same
// number for big.Rat.SetString, with the smallest scale that can write it. It
// reads only digits: a number of a few bytes can have a power of ten of 6.8 KB.
func boundedNumber(s string) (num string, scale int, ok bool, err error) {
	if len(s) > maxRatInputLen {
		return "", 0, false, fmt.Errorf("decimal value exceeds %d byte length cap", maxRatInputLen)
	}
	if !isJSONNumber(s) {
		// Input that looks like a number but is not one in JSON ("0x10", "+5",
		// ".5") gets an error that says so.
		if len(s) > 0 {
			c := s[0]
			if c == '-' || c == '+' || c == '.' || (c >= '0' && c <= '9') {
				return "", 0, false, fmt.Errorf("invalid JSON number %q", truncForError(s))
			}
		}
		return "", 0, false, nil
	}
	body, netExp, err := numberExponent(s)
	if err != nil {
		return "", 0, false, err
	}
	if digits, exp := cancelZeros(body, netExp); exp != netExp {
		s, netExp = digits+"e"+strconv.FormatInt(exp, 10), exp
	}
	if netExp > decimalScaleLimit || netExp < -decimalScaleLimit {
		return "", 0, false, fmt.Errorf("decimal value 10^%d magnitude exceeds %d limit", netExp, decimalScaleLimit)
	}
	return s, max(0, int(-netExp)), true, nil
}

// cancelZeros moves the zeros that end digits into a negative exp, so that
// SetString computes no larger a power of ten than the number needs.
func cancelZeros(digits string, exp int64) (string, int64) {
	if strings.Trim(digits, "-0.") == "" {
		return "0", 0
	}
	if exp >= 0 || digits[len(digits)-1] != '0' && digits[len(digits)-1] != '.' {
		return digits, exp
	}
	digits = strings.Replace(digits, ".", "", 1)
	n := len(digits)
	for exp < 0 && digits[n-1] == '0' {
		n, exp = n-1, exp+1
	}
	return digits[:n], exp
}

// magnitudeWidestMultiplier is the largest factor that we multiply a schema's
// number by: bits per byte, in maxDecimalDigits. A wider one must go here,
// since maxSchemaMagnitude depends on it.
const magnitudeWidestMultiplier = 8

// maxSchemaMagnitude caps a fixed's size, and a sum in setMinBytes, so that
// arithmetic cannot wrap: a short schema can make both huge. 1<<27 times
// magnitudeWidestMultiplier fits a 32-bit int. Capping a huge fixed only
// loosens a bound on a block's count, and the item then fails to decode.
const maxSchemaMagnitude = 1 << 27

// saturateSchemaMagnitude clamps n to [0, maxSchemaMagnitude]. That bounds
// arithmetic, not an allocation: a length to make needs a far smaller bound of
// its own.
func saturateSchemaMagnitude(n int) int {
	if n < 0 {
		return 0
	}
	if n > maxSchemaMagnitude {
		return maxSchemaMagnitude
	}
	return n
}

// setMinBytes stores on each node reachable from roots the least number of
// bytes that a value of it encodes to. We never write a node that has one: it
// is from an earlier parse through a SchemaCache, and another goroutine may be
// reading it.
//
// A record's minimum is the sum of its fields', and a union's is 1 plus that of
// its least branch. An array or a map is 1, for the count that ends it. This is
// Knuth's generalization of Dijkstra's algorithm: a node leaves the heap with
// its minimum, a union enters it when its first branch leaves, and a record
// when all of its fields have.
//
// sites has the copies of a named node. A copy waits on its node alone, or a
// schema with many references to a wide record would cost its width for each.
//
// A node with no finite value, such as a record that must contain itself, never
// enters the heap. It gets a minimum of 1, so that an array of it is bounded by
// the bytes left, and noMinBytes, so that a later parse keeps it out of the
// heap too.
func setMinBytes(roots []*schemaNode, sites map[*schemaNode][]*schemaNode) (steps int) {
	copyOf := make(map[*schemaNode]*schemaNode)
	for n, copies := range sites {
		for _, c := range copies {
			copyOf[c] = n
		}
	}
	idx := make(map[*schemaNode]int)
	var nodes []*schemaNode
	add := func(n *schemaNode) {
		if _, ok := idx[n]; n != nil && !ok {
			idx[n] = len(nodes)
			nodes = append(nodes, n)
		}
	}
	for _, n := range roots {
		add(n)
	}
	edges := 0 // the waits below: one per field, branch, and copy
	for i := 0; i < len(nodes); i++ {
		n := nodes[i]
		if n.hasMinBytes {
			continue // so does everything it reaches
		}
		if c := copyOf[n]; c != nil {
			add(c)
			edges++
			continue
		}
		edges += len(n.fields) + len(n.branches)
		for j := range n.fields {
			add(n.fields[j].node)
		}
		for _, b := range n.branches {
			add(b)
		}
		add(n.items)
		add(n.values)
	}

	// A node's users are the records and unions that contain it, once per field
	// or branch, and its copies. users has the first in waits, and each wait
	// has the next. left is how many a node still waits on, and acc its sum so
	// far; it enters the heap when left reaches 0. A union waits on one branch,
	// the first to leave the heap, and its later ones take left below 0.
	users := make([]int, len(nodes))
	for i := range users {
		users[i] = -1
	}
	waits := make([]struct{ user, next int }, 0, edges)
	left := make([]int, len(nodes))
	acc := make([]int, len(nodes))
	wait := func(u int, c *schemaNode) {
		if c != nil {
			k := idx[c]
			users[k], waits = len(waits), append(waits, struct{ user, next int }{u, users[k]})
		}
	}
	h := make(minBytesHeap, 0, len(nodes))
	for i, n := range nodes {
		if n.hasMinBytes {
			if !n.noMinBytes {
				h.push(n.minBytes, i)
			}
			continue
		}
		if c := copyOf[n]; c != nil {
			wait(i, c)
			left[i] = 1
			continue
		}
		switch n.kind {
		case "record":
			for j := range n.fields {
				wait(i, n.fields[j].node)
			}
			if left[i] = len(n.fields); left[i] == 0 {
				h.push(0, i)
			}
		case "union":
			for _, b := range n.branches {
				wait(i, b)
			}
			if acc[i], left[i] = 1, 1; len(n.branches) == 0 {
				h.push(1, i) // no branch to add to its index byte
			}
		case "null":
			h.push(0, i)
		case "float":
			h.push(4, i)
		case "double":
			h.push(8, i)
		case "fixed":
			h.push(saturateSchemaMagnitude(n.size), i)
		default:
			h.push(1, i)
		}
	}
	for len(h) > 0 {
		v, top := h.pop()
		steps++
		if nd := nodes[top]; !nd.hasMinBytes {
			nd.minBytes, nd.hasMinBytes = v, true
		}
		for w := users[top]; w >= 0; w = waits[w].next {
			steps++
			u := waits[w].user
			acc[u] = saturateSchemaMagnitude(acc[u] + v)
			if left[u]--; left[u] == 0 {
				h.push(acc[u], u)
			}
		}
	}
	for _, n := range nodes {
		if !n.hasMinBytes {
			n.minBytes, n.hasMinBytes, n.noMinBytes = 1, true, true
		}
	}
	return steps
}

type minBytesHeap []struct{ minBytes, node int }

func (h *minBytesHeap) push(minBytes, node int) {
	*h = append(*h, struct{ minBytes, node int }{minBytes, node})
	s := *h
	for k := len(s) - 1; k > 0; {
		p := (k - 1) / 2
		if s[p].minBytes <= s[k].minBytes {
			break
		}
		s[p], s[k] = s[k], s[p]
		k = p
	}
}

func (h *minBytesHeap) pop() (minBytes, node int) {
	s := *h
	top := s[0]
	s[0] = s[len(s)-1]
	s = s[:len(s)-1]
	for k := 0; ; {
		c := 2*k + 1
		if c >= len(s) {
			break
		}
		if c+1 < len(s) && s[c+1].minBytes < s[c].minBytes {
			c++
		}
		if s[k].minBytes <= s[c].minBytes {
			break
		}
		s[k], s[c] = s[c], s[k]
		k = c
	}
	*h = s
	return top.minBytes, top.node
}

// deserItems decodes the items of an array, or the values of a map.
type deserItems struct {
	deserItem deserfn
	meta      *fieldMeta   // nil in a resolved schema
	iface     deserIfaceFn // decodes one into an any, if it is not nil; see ifaceFnFor
	elems     byType[*elemDeser]
	items     *schemaNode // an array's items, for the envelopes of a union
	// min is the least bytes of an item or an entry, for checkBlock.
	min int
}

// elemDeser decodes into an element of one Go type.
type elemDeser struct {
	deser  udeserfn
	size   uintptr
	native *native // the loops for the type, if it has them
}

func (s *deserItems) elem(t reflect.Type) *elemDeser {
	if e := s.elems.get(t); e != nil {
		return e.val
	}
	return s.elems.put(t, &elemDeser{compileDeser(s.meta, &s.deserItem, t), t.Size(), s.meta.nativeFor(t)})
}

func (s *deserItems) array(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
	if sl.depth >= maxDepth {
		return nil, errTooDeep
	}
	v = indirectAlloc(v)
	if v.Kind() == reflect.Array {
		sl.depth++
		src, err := s.deserFixedArray(src, v, sl)
		sl.depth--
		return src, err
	}
	to, t, err := sliceTarget(v)
	if err != nil {
		return nil, err
	}
	sl.depth++
	src, err = s.deserSlice(src, to, t, sl)
	sl.depth--
	if err == nil && v.Kind() == reflect.Interface {
		setBoxed(v, to, t)
	}
	return src, err
}

// deserSlice decodes an array into the slice to, a t.
func (s *deserItems) deserSlice(src []byte, to *sliceHeader, t reflect.Type, sl *slab) ([]byte, error) {
	// Your slice header stays as it was if the decode fails or panics.
	saved, ok := *to, false
	defer func() {
		if !ok {
			*to = saved
		}
	}()
	to.len = 0
	elem := t.Elem()
	for {
		count, _, rest, err := readBlockHeader(src, "array")
		if err == nil {
			err = checkBlock("array", count, len(rest), s.min, sl)
		}
		if err != nil {
			return nil, err
		}
		src = rest
		if count == 0 {
			// An empty array gives you a non-nil empty slice, as on every
			// other decode path, so you can tell it from an absent value.
			if to.data == nil {
				to.data = reflect.MakeSlice(t, 0, 0).UnsafePointer()
			}
			ok = true
			return src, nil
		}
		// We fill the room that the slice has before we grow it, as DecodeJSON
		// does, so that a failed decode writes the same items into your backing
		// array on both.
		for n := int(count); n > 0; {
			if to.len == to.cap {
				reflect.NewAt(t, unsafe.Pointer(to)).Elem().Grow(n)
			}
			start, k := to.len, min(n, to.cap-to.len)
			to.len += k
			if src, err = s.block(src, to.data, elem, start, k, sl); err != nil {
				return nil, err
			}
			n -= k
		}
	}
}

// block decodes n items into the elements from start on of the slice or array
// of t at data.
func (s *deserItems) block(src []byte, data unsafe.Pointer, t reflect.Type, start, n int, sl *slab) ([]byte, error) {
	if s.iface != nil && t == anyType {
		// iface makes a new element without reading the old one.
		var envelopes []tagName
		if sl.taggedUnions && s.items != nil && s.items.kind == "union" {
			envelopes = s.items.tags.shape.names
		}
		if anys := unsafe.Slice((*any)(data), start+n)[start:]; !hasTarget(anys, envelopes) {
			for i := range anys {
				x, rest, err := s.iface(src, sl)
				if err != nil {
					return nil, err
				}
				anys[i], src = x, rest
			}
			return src, nil
		}
	}
	e := s.elem(t)
	if e.native != nil {
		return e.native.deserItems(src, data, start, n, sl)
	}
	if t.Kind() == reflect.Pointer {
		return s.pointerBlock(src, unsafe.Slice((*unsafe.Pointer)(data), start+n)[start:], t.Elem(), e.deser, sl)
	}
	var err error
	for i := start; i < start+n; i++ {
		if src, err = e.deser(src, unsafe.Add(data, uintptr(i)*e.size), sl); err != nil {
			return nil, err
		}
	}
	return src, nil
}

// pointerBlock decodes an item into each pointer to a t in ptrs. The nil ones
// share one allocation, and get their part just before their item decodes. The
// deferred call sets one back to nil if its item fails or panics.
func (s *deserItems) pointerBlock(src []byte, ptrs []unsafe.Pointer, t reflect.Type, deser udeserfn, sl *slab) ([]byte, error) {
	var need int
	for _, p := range ptrs {
		if p == nil {
			need++
		}
	}
	var backing unsafe.Pointer
	if need > 0 {
		backing = reflect.MakeSlice(reflect.SliceOf(t), need, need).UnsafePointer()
	}
	var err error
	fresh := -1 // the index of a pointer that is new while its item decodes
	defer func() {
		if fresh >= 0 {
			ptrs[fresh] = nil
		}
	}()
	size, used := t.Size(), 0
	for i := range ptrs {
		if ptrs[i] == nil {
			ptrs[i] = unsafe.Add(backing, uintptr(used)*size)
			used++
			fresh = i
		}
		if src, err = deser(src, unsafe.Pointer(&ptrs[i]), sl); err != nil {
			return nil, err
		}
		fresh = -1
	}
	return src, nil
}

func (s *deserItems) deserFixedArray(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
	arrLen := v.Len()
	idx := 0
	var err error
	for {
		var count int64
		if count, _, src, err = readBlockHeader(src, "array"); err != nil {
			return nil, err
		}
		if count == 0 {
			if idx != arrLen {
				return nil, &SemanticError{GoType: v.Type(), AvroType: "array", Err: fmt.Errorf("expected %d elements, got %d", arrLen, idx)}
			}
			return src, nil
		}
		// DecodeJSON counts the items up to the array's length before it
		// finds one too many, so we count those first too.
		if s.min == 0 {
			if err := sl.chargeZeroByteItems(min(count, int64(arrLen-idx))); err != nil {
				return nil, err
			}
		}
		// idx+int(count) could wrap for a huge count, so we compare as int64.
		if count > int64(arrLen-idx) {
			return nil, &SemanticError{GoType: v.Type(), AvroType: "array", Err: fmt.Errorf("expected %d elements, got more", arrLen)}
		}
		n := int(count)
		if src, err = s.block(src, unsafe.Pointer(v.UnsafeAddr()), v.Type().Elem(), idx, n, sl); err != nil {
			return nil, err
		}
		idx += n
	}
}

// The readOne functions decode a plain primitive, and check src's length.
func readOneString(src []byte, sl *slab) (string, []byte, error) {
	return readText(src, sl, "string")
}

// readText decodes a string, which an error calls name.
func readText(src []byte, sl *slab, name string) (string, []byte, error) {
	n, src, err := readLength(src, name)
	if err != nil {
		return "", nil, err
	}
	return sl.string(src, n), src[n:], nil
}

func readOneBool(src []byte, _ *slab) (bool, []byte, error) {
	if len(src) < 1 {
		return false, nil, &ShortBufferError{Type: "boolean"}
	}
	return src[0] == 1, src[1:], nil
}

func readOneInt(src []byte, _ *slab) (int32, []byte, error) {
	return readVarint(src)
}

func readOneLong(src []byte, _ *slab) (int64, []byte, error) {
	return readVarlong(src)
}

func readOneFloat(src []byte, _ *slab) (float32, []byte, error) {
	u, src, err := readUint32(src)
	if err != nil {
		return 0, nil, err
	}
	return math.Float32frombits(u), src, nil
}

func readOneDouble(src []byte, _ *slab) (float64, []byte, error) {
	u, src, err := readUint64(src)
	if err != nil {
		return 0, nil, err
	}
	return math.Float64frombits(u), src, nil
}

// maxMapPreAllocSize caps the size that a block's count gives a new map, which
// can still grow.
const maxMapPreAllocSize = 4 << 10

func (s *deserItems) entries(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
	if sl.depth >= maxDepth {
		return nil, errTooDeep
	}
	sl.depth++
	defer func() { sl.depth-- }()
	v = indirectAlloc(v)
	var to mapTarget
	if err := to.initMap(v, sl); err != nil {
		return nil, err
	}
	typ := to.in.Type()
	e := s.elem(typ.Elem())
	for {
		count, _, rest, err := readBlockHeader(src, "map")
		if err == nil {
			err = checkBlock("map", count, len(rest), s.min, sl)
		}
		if err != nil {
			return nil, err
		}
		src = rest
		n := int(count)
		if n == 0 {
			to.done()
			return src, nil
		}
		// We size a new map by the first block. Without the cap, each byte of
		// input could allocate 40.
		to.grow(min(n, maxMapPreAllocSize))
		if e.native != nil && e.native.mapTyp == typ {
			if src, err = e.native.deserMap(src, to.in, n, sl); err != nil {
				return nil, err
			}
			continue
		}
		for range n {
			var key string
			if key, src, err = readText(src, sl, "map key"); err != nil {
				return nil, err
			}
			if s.iface != nil && to.takesAny(key) {
				var x any
				if x, src, err = s.iface(src, sl); err == nil {
					to.m[key] = x
				}
			} else {
				err = to.entry(key, func(v reflect.Value) (err error) {
					src, err = e.deser(src, unsafe.Pointer(v.UnsafeAddr()), sl)
					return err
				})
			}
			if err != nil {
				return nil, err
			}
		}
	}
}

// initMap makes t the target of a map in v, which is no pointer.
func (t *mapTarget) initMap(v reflect.Value, sl *slab) (err error) {
	in := v
	if v.Kind() == reflect.Interface {
		if in, err = anyTarget(v, "map", mapStringAnyType); err != nil {
			return err
		}
	}
	return t.init(v, in, "map", sl)
}

// deserIface returns readOne as a deserIfaceFn.
func deserIface[T any](readOne func(src []byte, sl *slab) (T, []byte, error)) deserIfaceFn {
	return func(src []byte, sl *slab) (any, []byte, error) {
		v, src, err := readOne(src, sl)
		if err != nil {
			return nil, nil, err
		}
		return v, src, nil
	}
}

// deserNumIface is deserIface for a number, which boxNum boxes.
func deserNumIface[T numLike](readOne func(src []byte, sl *slab) (T, []byte, error)) deserIfaceFn {
	return func(src []byte, sl *slab) (any, []byte, error) {
		v, src, err := readOne(src, sl)
		if err != nil {
			return nil, nil, err
		}
		return boxNum(sl, v), src, nil
	}
}

var (
	deserBooleanIface = deserIface(readOneBool)
	deserIntIface     = deserNumIface(readOneInt)
	deserLongIface    = deserNumIface(readOneLong)
	deserFloatIface   = deserNumIface(readOneFloat)
	deserDoubleIface  = deserNumIface(readOneDouble)
	deserStringIface  = deserIface(readOneString)
)

// deserBytesIface decodes a bytes into an any.
func deserBytesIface(src []byte, sl *slab) (any, []byte, error) {
	n, src, err := readLength(src, "bytes")
	if err != nil {
		return nil, nil, err
	}
	return sl.bytes(src, n), src[n:], nil
}

// ifaceFnFor returns the iface-direct decoder for meta: a plain primitive's,
// or a null union's (see fieldMeta.iface). It is nil otherwise.
func ifaceFnFor(meta *fieldMeta) deserIfaceFn {
	if meta != nil && meta.iface != nil {
		return meta.iface
	}
	return ifaceFnForPrimitive(meta)
}

// ifaceFnForPrimitive returns the deserIfaceFn of a plain primitive, or nil for
// any other kind, a logical type, or a custom decoder.
func ifaceFnForPrimitive(meta *fieldMeta) deserIfaceFn {
	if !meta.plain() {
		return nil
	}
	return deserIfaceFnByKind[meta.avroType]
}

var deserIfaceFnByKind = map[string]deserIfaceFn{
	"bytes":   deserBytesIface,
	"boolean": deserBooleanIface,
	"int":     deserIntIface,
	"long":    deserLongIface,
	"float":   deserFloatIface,
	"double":  deserDoubleIface,
	"string":  deserStringIface,
}

// setFixedUUID stores the 16 bytes of a UUID: as they are in an any, a
// [16]byte, and a []byte, and as text in a string.
func setFixedUUID(v reflect.Value, raw []byte, sl *slab) error {
	v = indirectAlloc(v)
	b := [16]byte(raw)
	switch {
	case v.Kind() == reflect.Interface:
		return setIface(v, reflect.ValueOf(b), "fixed")
	case isUUIDType(v.Type()):
		// The bytes *are* the UUID, so we do not go through UnmarshalText.
		copy(arrayBytes(v), b[:])
		return nil
	case v.CanAddr() && implementsTextUnmarshaler(v.Type()):
		// We give it the hex-dash text, so that one Go type decodes from both a
		// fixed and a string.
		return tryTextUnmarshal(v, []byte(uuidToString(b)))
	case v.Kind() == reflect.String:
		return setStringTarget(v, uuidToString(b), "fixed")
	}
	return setBytesValue(v, raw, "fixed", sl)
}

///////////////////////////////
// LOGICAL TYPE DESERIALIZERS //
///////////////////////////////

// rejectJSONNumberStringTarget returns an error if v is a json.Number, since
// content is text. json.Marshal would refuse text in one later, far from here.
func rejectJSONNumberStringTarget(v reflect.Value, content, avroType string) error {
	if v.Type() != jsonNumberType {
		return nil
	}
	return &SemanticError{GoType: v.Type(), AvroType: avroType,
		Err: fmt.Errorf("string-like value %q has no JSON number representation", truncForError(content))}
}

// setStringTarget sets v, a target of the string kind, to the text s. Set text
// only through setStringTarget, since it refuses a json.Number.
func setStringTarget(v reflect.Value, s, avroType string) error {
	if err := rejectJSONNumberStringTarget(v, s, avroType); err != nil {
		return err
	}
	v.SetString(s)
	return nil
}

// validateJSONNumberMapKey returns an error if keyType is json.Number and key
// is no JSON number. Encode and decode both call it, so that a key which
// encodes also decodes.
func validateJSONNumberMapKey(key string, keyType reflect.Type, avroType string) error {
	if keyType != jsonNumberType {
		return nil
	}
	if !isJSONNumber(key) {
		return &SemanticError{GoType: keyType, AvroType: avroType,
			Err: fmt.Errorf("map key %q is not a valid JSON number literal", truncForError(key))}
	}
	return nil
}

// setFloatValue sets v to f: an any, a float, a json.Number, or an integer for
// a whole number. bits is the size on the wire. A NaN or an Inf is an error for
// the last two, which have none.
func setFloatValue(v reflect.Value, f float64, avroType string, bits int, sl *slab) error {
	if v.Kind() == reflect.Interface {
		var boxed any
		if bits == 32 {
			boxed = boxNum(sl, float32(f))
		} else {
			boxed = boxNum(sl, f)
		}
		return setIface(v, reflect.ValueOf(boxed), avroType)
	}
	if v.CanFloat() {
		if bits == 64 && v.Kind() == reflect.Float32 && finiteFloat32Overflows(f) {
			return &SemanticError{GoType: v.Type(), AvroType: avroType, Err: fmt.Errorf("value %g overflows float32", f)}
		}
		v.SetFloat(f)
		return nil
	}
	// The reverse of avroFloat: a whole number can go into an integer.
	if v.CanInt() || v.CanUint() {
		// We compare f as a float, since what an integer conversion that
		// overflows gives depends on the platform.
		why := "value %g overflows"
		switch {
		case math.IsNaN(f) || math.IsInf(f, 0):
			why = "non-finite %g into"
		case f != math.Trunc(f):
			why = "non-whole %g into"
		case f >= -(1<<63) && f < 1<<63:
			return setInteger(v, int64(f), avroType)
		case v.CanUint() && f > 0 && f < 1<<64 && !v.OverflowUint(uint64(f)):
			v.SetUint(uint64(f))
			return nil
		}
		return &SemanticError{GoType: v.Type(), AvroType: avroType, Err: fmt.Errorf(why+" %s", f, v.Type())}
	}
	if v.Type() == jsonNumberType {
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return &SemanticError{GoType: v.Type(), AvroType: avroType, Err: fmt.Errorf("non-finite %g has no JSON number representation", f)}
		}
		v.Set(reflect.ValueOf(json.Number(strconv.FormatFloat(f, 'g', -1, bits))))
		return nil
	}
	return semErr(v, avroType)
}

// setBytes returns the setter of a bytes or a fixed, as kind says.
func setBytes(kind string) setter {
	return func(v reflect.Value, b []byte, sl *slab) error { return setBytesValue(indirectAlloc(v), b, kind, sl) }
}

// setBytesValue sets v to b, which can be your input: to a copy of b, or with
// [AliasInput] to a view of it.
func setBytesValue(v reflect.Value, b []byte, avroType string, sl *slab) error {
	switch v.Kind() {
	case reflect.Interface:
		// Empty bytes must not be nil, or they would encode as null in a union.
		return setIface(v, reflect.ValueOf(sl.bytes(b, len(b))), avroType)
	case reflect.Slice:
		if v.Type().Elem().Kind() != reflect.Uint8 {
			return semErr(v, avroType)
		}
		v.SetBytes(sl.bytes(b, len(b)))
	case reflect.Array:
		if v.Type().Elem().Kind() != reflect.Uint8 {
			return semErr(v, avroType)
		}
		if v.Len() != len(b) {
			return byteArrayLenError(v.Type(), avroType, len(b))
		}
		copy(arrayBytes(v), b)
	case reflect.String:
		// With AliasInput, b's string can be a view of your input. Without it,
		// we need no slab.
		if sl.aliases() {
			return setStringTarget(v, sl.string(b, len(b)), avroType)
		}
		return setStringTarget(v, string(b), avroType)
	default:
		return semErr(v, avroType)
	}
	return nil
}

// setString stores the text of a string. A type with an UnmarshalText gets the
// text from it, before its kind counts, as in appendAvroString and
// encoding/json. This covers a named []byte type too, such as net.IP.
func setString(v reflect.Value, b []byte, sl *slab) error {
	v = indirectAlloc(v)
	if v.Kind() == reflect.Interface {
		return setIface(v, reflect.ValueOf(sl.string(b, len(b))), "string")
	}
	if v.CanAddr() && implementsTextUnmarshaler(v.Type()) {
		return tryTextUnmarshal(v, append(make([]byte, 0, len(b)), b...))
	}
	if v.Kind() == reflect.String {
		return setStringTarget(v, sl.string(b, len(b)), "string")
	}
	if v.Kind() == reflect.Slice && v.Type().Elem().Kind() == reflect.Uint8 {
		v.SetBytes(sl.bytes(b, len(b)))
		return nil
	}
	return semErrText(v, "string", true)
}

// setIntegerWire stores an int or a long in v.
func setIntegerWire[W int32 | int64](v reflect.Value, val W, avroType string, sl *slab) error {
	if v.Kind() == reflect.Interface {
		return setIface(v, reflect.ValueOf(boxNum(sl, val)), avroType)
	}
	v64 := int64(val)
	if v.CanInt() || v.CanUint() {
		return setInteger(v, v64, avroType)
	}
	if v.CanFloat() {
		// A number past floatMantissaLimit is an error, since the float may not
		// have it exactly. A promotion rounds instead, since there your schema
		// asks for a float.
		f, err := intFitsFloat(v64, v.Type().Bits())
		if err != nil {
			return &SemanticError{GoType: v.Type(), AvroType: avroType, Err: err}
		}
		v.SetFloat(f)
		return nil
	}
	if v.Type() == jsonNumberType {
		v.Set(reflect.ValueOf(json.Number(strconv.FormatInt(v64, 10))))
		return nil
	}
	return semErr(v, avroType)
}

// setInteger stores n in v, a Go integer, or returns an error if n does not
// fit.
func setInteger(v reflect.Value, n int64, avroType string) error {
	switch {
	case v.CanInt() && !v.OverflowInt(n):
		v.SetInt(n)
	case v.CanUint() && n >= 0 && !v.OverflowUint(uint64(n)):
		v.SetUint(uint64(n))
	default:
		return &SemanticError{GoType: v.Type(), AvroType: avroType, Err: fmt.Errorf("value %d overflows %s", n, v.Type())}
	}
	return nil
}

func setDuration(v reflect.Value, b []byte, sl *slab) error {
	switch v = indirectAlloc(v); {
	case v.Kind() == reflect.Interface:
		return setIface(v, reflect.ValueOf(DurationFromBytes(b)), "fixed")
	case v.Type() == avroDurationType:
		v.Set(reflect.ValueOf(DurationFromBytes(b)))
		return nil
	}
	return setBytesValue(v, b, "fixed", sl)
}

// setDecimal returns the setter of a decimal on kind, a bytes or a fixed. A
// decimal decodes in place into a *big.Rat that v has, which reuses the storage
// of its numerator.
//
// A []byte or an array gets the bytes of the unscaled value. A string gets the
// number, since Encode takes a string for a decimal only as a number.
func setDecimal(kind string, scale int) setter {
	return func(v reflect.Value, b []byte, sl *slab) error {
		if err := checkDecimalUnscaledLen(b); err != nil {
			return err
		}
		if r := ratTarget(v); r != nil {
			setRat(r, b, scale)
			return nil
		}
		v = indirectAlloc(v)
		if ok, err := setDecimalRat(v, bytesToRat(b, scale), scale, kind); ok {
			return err
		}
		return setDecimalBytes(v, b, kind, sl)
	}
}

// setDecimalBytes stores a copy of the bytes of a decimal or a big-decimal,
// even with [AliasInput].
func setDecimalBytes(v reflect.Value, b []byte, kind string, sl *slab) error {
	if sl.aliases() {
		sl = nil
	}
	return setBytesValue(v, b, kind, sl)
}

// ratTarget returns the *big.Rat that a decimal decodes into in place: one
// behind a pointer, or the one in an any. A big.Rat stored by value is not one,
// since a copy of it shares its storage, and we would change every copy you
// kept. The big.Rat of Decode(src, r) counts as one by value, since we cannot
// tell it from a field. v is the target before indirectAlloc.
func ratTarget(v reflect.Value) *big.Rat {
	for ptrs := 0; followsIndirect(v, &ptrs) && (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) && !v.IsNil(); v = v.Elem() {
		if v.Type() == bigRatPtrType && v.CanInterface() {
			return v.Interface().(*big.Rat)
		}
	}
	return nil
}

// setDecimalRat stores a decimal's value into v, and reports false for a target
// that takes the decimal's bytes instead.
func setDecimalRat(v reflect.Value, r *big.Rat, scale int, avroType string) (bool, error) {
	if v.Kind() == reflect.Interface {
		return true, setIface(v, reflect.ValueOf(r), avroType)
	}
	if v.Type() == bigRatType {
		v.Set(reflect.ValueOf(*r))
		return true, nil
	}
	if v.Type() == jsonNumberType {
		v.Set(reflect.ValueOf(json.Number(r.FloatString(scale))))
		return true, nil
	}
	if v.CanFloat() {
		f, _ := r.Float64()
		// Float64 returns an Inf for a value too large for it.
		if math.IsInf(f, 0) {
			return true, &SemanticError{GoType: v.Type(), AvroType: "decimal", Err: fmt.Errorf("decimal value %s overflows %s", truncRatForError(r), v.Kind())}
		}
		if v.Kind() == reflect.Float32 {
			// Rounding the float64 again can miss the nearest float32.
			f32, _ := r.Float32()
			if math.IsInf(float64(f32), 0) {
				return true, &SemanticError{GoType: v.Type(), AvroType: "decimal", Err: fmt.Errorf("value %g overflows float32", f)}
			}
			f = float64(f32)
		}
		v.SetFloat(f)
		return true, nil
	}
	if v.Kind() == reflect.String {
		v.SetString(r.FloatString(scale))
		return true, nil
	}
	return false, nil
}

// setBigDecimal stores the number in the framing b, or b itself in a []byte or
// an array.
func setBigDecimal(v reflect.Value, b []byte, sl *slab) error {
	v = indirectAlloc(v)
	r, scale, err := parseBigDecimalPayload(b)
	if err == nil {
		if ok, err := setDecimalRat(v, r, scale, "bytes"); ok {
			return err
		}
	} else if v.Kind() != reflect.Slice && v.Kind() != reflect.Array {
		// A string has a big-decimal's digits, as Encode requires of one, so
		// it never gets the raw bytes.
		return err
	}
	return setDecimalBytes(v, b, "bytes", sl)
}

// parseBigDecimalPayload parses the framing of a big-decimal: a length, the
// unscaled value, and a scale. A negative scale is 0 in the int we return,
// which is for FloatString.
func parseBigDecimalPayload(payload []byte) (*big.Rat, int, error) {
	uLen, p, err := readLength(payload, "big-decimal unscaled")
	if err != nil {
		return nil, 0, err
	}
	uBytes := p[:uLen]
	p = p[uLen:]
	if err := checkDecimalUnscaledLen(uBytes); err != nil {
		return nil, 0, fmt.Errorf("big-decimal is too large: %w", err)
	}
	scale, p, err := readVarlong(p)
	if err != nil {
		return nil, 0, fmt.Errorf("big-decimal scale: %w", err)
	}
	if len(p) != 0 {
		return nil, 0, fmt.Errorf("big-decimal: %d trailing bytes after scale", len(p))
	}
	if scale > decimalScaleLimit || scale < -decimalScaleLimit {
		return nil, 0, fmt.Errorf("big-decimal is too large: big-decimal scale %d exceeds %d limit", scale, decimalScaleLimit)
	}
	r := setRat(new(big.Rat), uBytes, int(scale))
	displayScale := max(int(scale), 0)
	return r, displayScale, nil
}

// RatFromBytes converts Avro decimal bytes (big-endian two's complement) to a
// *big.Rat with the given scale. Use RatFromBytes in a [CustomType] Decode
// callback that overrides our built-in decimal handling, since such a callback
// receives the raw []byte.
//
// We read a negative scale as unscaled * 10^|scale|, matching Java and
// avro-rs. We bound |scale| and the unscaled byte length; input past either
// bound returns a zero *big.Rat rather than allocating unbounded.
func RatFromBytes(b []byte, scale int) *big.Rat {
	return bytesToRat(b, scale)
}

func bytesToRat(b []byte, scale int) *big.Rat {
	if scale > decimalScaleLimit || scale < -decimalScaleLimit {
		// Only RatFromBytes gets here: a parse refuses such a scale.
		return new(big.Rat)
	}
	if decimalSignificantLen(b) > maxDecimalUnscaledBytes {
		// Only RatFromBytes gets here: setDecimal checks the length first.
		return new(big.Rat)
	}
	return setRat(new(big.Rat), b, scale)
}

// setRat sets r to unscaled * 10^(-scale), in r's own storage, and returns r.
// The scale of a big-decimal, or of a call to RatFromBytes, can be negative.
func setRat(r *big.Rat, unscaled []byte, scale int) *big.Rat {
	num := setSigned(r.Num(), unscaled)
	if scale < 0 {
		return r.SetInt(num.Mul(num, pow10(-scale)))
	}
	return r.SetFrac(num, pow10(scale))
}

// setSigned sets z to the two's complement big-endian integer b, in z's own
// storage, and returns z.
func setSigned(z *big.Int, b []byte) *big.Int {
	if len(b) == 0 || b[0]&0x80 == 0 {
		// Without the leading zeros, a decoded zero is the zero that
		// big.NewRat gives, also to reflect.DeepEqual.
		return z.SetBytes(bytes.TrimLeft(b, "\x00"))
	}
	// A negative value: its magnitude is the two's complement of b.
	var stack [64]byte
	mag := append(stack[:0], b...)
	carry := byte(1)
	for i := len(mag) - 1; i >= 0; i-- {
		mag[i] = ^mag[i] + carry
		if mag[i] != 0 {
			carry = 0
		}
	}
	return z.Neg(z.SetBytes(mag))
}

// parseUUID parses the hex-dash text of a UUID, and does not allocate.
func parseUUID(s string) ([16]byte, error) {
	return parseUUIDBytes(unsafe.Slice(unsafe.StringData(s), len(s)))
}

// parseUUIDBytes is parseUUID for bytes, which it only reads.
func parseUUIDBytes(s []byte) ([16]byte, error) {
	var u [16]byte
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return u, fmt.Errorf("invalid UUID %q", truncBytesForError(s))
	}
	var digits [32]byte
	copy(digits[:8], s)
	copy(digits[8:12], s[9:])
	copy(digits[12:16], s[14:])
	copy(digits[16:20], s[19:])
	copy(digits[20:], s[24:])
	if _, err := hex.Decode(u[:], digits[:]); err != nil {
		return u, fmt.Errorf("invalid UUID %q: %w", truncBytesForError(s), err)
	}
	return u, nil
}

// setUUID stores the text of a UUID, which only a [16]byte needs to be one: any
// other type gets what a plain string gives it, as serUUID takes one.
func setUUID(v reflect.Value, b []byte, sl *slab) error {
	v = indirectAlloc(v)
	if !isUUIDType(v.Type()) {
		return setString(v, b, sl)
	}
	u, err := parseUUIDBytes(b)
	if err != nil {
		return err
	}
	copy(arrayBytes(v), u[:])
	return nil
}
