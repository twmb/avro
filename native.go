package avro

import (
	"math"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"unsafe"
)

// native has the loops over a []V and a map[string]V, where V is the Go type
// that a plain Avro type decodes into. They use no reflect.Value for an
// element.
type native struct {
	typ, mapTyp reflect.Type // V, map[string]V

	serItems      func(dst []byte, data unsafe.Pointer, n int) []byte
	serMap        func(dst []byte, v reflect.Value) []byte
	jsonItems     func(buf []byte, data unsafe.Pointer, n int, linkedin bool) []byte
	jsonMap       func(buf []byte, v reflect.Value, linkedin bool) []byte
	deserItems    func(src []byte, data unsafe.Pointer, start, n int, sl *slab) ([]byte, error)
	deserMap      func(src []byte, v reflect.Value, n int, sl *slab) ([]byte, error)
	decodeSlice   func(ctx *jsonDecoder, v reflect.Value) error
	decodeEntries func(ctx *jsonDecoder, v reflect.Value) error
}

// The int row is only right where an int has 64 bits; see nativeFor.
var (
	nativeString  = []*native{nativeOf(serStrings, doSerString, ignoreOpts(appendJSONString), readOneString, jsonReadString)}
	nativeBoolean = []*native{nativeOf(serBools, appendBool, ignoreOpts(strconv.AppendBool), readOneBool, jsonReadBool)}
	nativeInt     = []*native{nativeOf(serInt32s, appendVarint, appendJSONInt, readOneInt, jsonReadInteger[int32])}
	nativeLong    = []*native{
		nativeOf(serInt64s, appendVarlong, appendJSONInt, readOneLong, jsonReadInteger[int64]),
		nativeOf(serInts, func(dst []byte, x int) []byte { return appendVarlong(dst, int64(x)) }, appendJSONInt,
			func(src []byte, sl *slab) (int, []byte, error) {
				x, src, err := readVarlong(src)
				return int(x), src, err
			},
			func(c *jsonDecoder) (int, error) { x, err := jsonReadInteger[int64](c); return int(x), err }),
	}
	nativeFloat = []*native{nativeOf(serFloat32s, func(dst []byte, x float32) []byte { return appendUint32(dst, math.Float32bits(x)) },
		func(buf []byte, x float32, linkedin bool) []byte {
			return appendJSONFloat(buf, float64(x), 32, linkedin)
		}, readOneFloat, jsonReadFloat32)}
	nativeDouble = []*native{nativeOf(serFloat64s, func(dst []byte, x float64) []byte { return appendUint64(dst, math.Float64bits(x)) },
		func(buf []byte, x float64, linkedin bool) []byte { return appendJSONFloat(buf, x, 64, linkedin) }, readOneDouble, jsonReadFloat64)}
)

// plain reports whether m has no logical type and no CustomType. A nil m says
// nothing of either, and is not plain.
func (m *fieldMeta) plain() bool {
	return m != nil && m.logical == "" && !m.hasCustomType
}

// nativeFor returns the loops for elements of type t that m describes, or nil.
func (m *fieldMeta) nativeFor(t reflect.Type) *native {
	if !m.plain() {
		return nil
	}
	return nativeFor(m.avroType, t)
}

// nativeFor returns the loops for elements of type t and a plain kind, or nil.
func nativeFor(kind string, t reflect.Type) *native {
	var rows []*native
	switch kind {
	case "string":
		rows = nativeString
	case "boolean":
		rows = nativeBoolean
	case "int":
		rows = nativeInt
	case "long":
		rows = nativeLong
	case "float":
		rows = nativeFloat
	case "double":
		rows = nativeDouble
	}
	for _, n := range rows {
		if n.typ == t && (t != intType || strconv.IntSize == 64) {
			return n
		}
	}
	return nil
}

// nativeOf returns the loops for V. items is a loop written for V alone, since
// a call of one for each element would cost more than the element.
func nativeOf[V any](
	items func([]byte, []V) []byte,
	one func([]byte, V) []byte,
	json func([]byte, V, bool) []byte,
	read func([]byte, *slab) (V, []byte, error),
	decode func(*jsonDecoder) (V, error),
) *native {
	return &native{
		typ:    reflect.TypeFor[V](),
		mapTyp: reflect.TypeFor[map[string]V](),
		serItems: func(dst []byte, data unsafe.Pointer, n int) []byte {
			return items(dst, unsafe.Slice((*V)(data), n))
		},
		serMap: func(dst []byte, v reflect.Value) []byte {
			for k, x := range v.Interface().(map[string]V) {
				dst = one(doSerString(dst, k), x)
			}
			return dst
		},
		jsonItems: func(buf []byte, data unsafe.Pointer, n int, linkedin bool) []byte {
			for i, x := range unsafe.Slice((*V)(data), n) {
				if i > 0 {
					buf = append(buf, ',')
				}
				buf = json(buf, x, linkedin)
			}
			return buf
		},
		jsonMap: func(buf []byte, v reflect.Value, linkedin bool) []byte {
			first := true
			for k, x := range v.Interface().(map[string]V) {
				if !first {
					buf = append(buf, ',')
				}
				first = false
				buf = json(append(appendJSONString(buf, k), ':'), x, linkedin)
			}
			return buf
		},
		deserItems: func(src []byte, data unsafe.Pointer, start, n int, sl *slab) ([]byte, error) {
			s := unsafe.Slice((*V)(data), start+n)[start:]
			for i := range s {
				x, rest, err := read(src, sl)
				if err != nil {
					return nil, err
				}
				s[i], src = x, rest
			}
			return src, nil
		},
		deserMap: func(src []byte, v reflect.Value, n int, sl *slab) ([]byte, error) {
			m := v.Interface().(map[string]V)
			for range n {
				k, rest, err := readText(src, sl, "map key")
				if err != nil {
					return nil, err
				}
				x, rest, err := read(rest, sl)
				if err != nil {
					return nil, err
				}
				m[k], src = x, rest
			}
			return src, nil
		},
		decodeSlice: func(ctx *jsonDecoder, v reflect.Value) error {
			to := (*[]V)(unsafe.Pointer(v.UnsafeAddr()))
			// The array must end before v gets s, so that a decode that fails
			// leaves v's length.
			s := (*to)[:0]
			for {
				more, err := ctx.scanner.next(len(s), ']')
				if err != nil {
					return err
				} else if !more {
					break
				}
				x, err := decode(ctx)
				if err != nil {
					return err
				}
				s = append(s, x)
			}
			if s == nil {
				s = []V{}
			}
			*to = s
			return nil
		},
		decodeEntries: func(ctx *jsonDecoder, v reflect.Value) error {
			m := v.Interface().(map[string]V)
			for i := 0; ; i++ {
				key, more, err := ctx.nextKey(i)
				if !more {
					return err
				}
				x, err := decode(ctx)
				if err != nil {
					return err
				}
				m[key] = x
			}
		},
	}
}

func ignoreOpts[V any](fn func([]byte, V) []byte) func([]byte, V, bool) []byte {
	return func(buf []byte, x V, _ bool) []byte { return fn(buf, x) }
}

func appendJSONInt[V int | int32 | int64](buf []byte, x V, _ bool) []byte {
	return strconv.AppendInt(buf, int64(x), 10)
}

func appendBool(dst []byte, x bool) []byte {
	if x {
		return append(dst, 1)
	}
	return append(dst, 0)
}

func serStrings(dst []byte, s []string) []byte {
	for _, x := range s {
		dst = doSerString(dst, x)
	}
	return dst
}

func serBools(dst []byte, s []bool) []byte {
	for _, x := range s {
		dst = appendBool(dst, x)
	}
	return dst
}

func serInt32s(dst []byte, s []int32) []byte {
	for _, x := range s {
		dst = appendVarint(dst, x)
	}
	return dst
}

func serInt64s(dst []byte, s []int64) []byte {
	for _, x := range s {
		dst = appendVarlong(dst, x)
	}
	return dst
}

func serInts(dst []byte, s []int) []byte {
	for _, x := range s {
		dst = appendVarlong(dst, int64(x))
	}
	return dst
}

// We write the bits as they are, which keeps a signaling NaN.
func serFloat32s(dst []byte, s []float32) []byte {
	for _, x := range s {
		dst = appendUint32(dst, math.Float32bits(x))
	}
	return dst
}

func serFloat64s(dst []byte, s []float64) []byte {
	for _, x := range s {
		dst = appendUint64(dst, math.Float64bits(x))
	}
	return dst
}

// byType has what we compiled for each Go type that a schema met. We look at
// the first type before the map, since most schemas meet one.
type byType[T any] struct {
	first atomic.Pointer[compiledFor[T]]
	all   sync.Map // reflect.Type => *compiledFor[T]
}

type compiledFor[T any] struct {
	typ reflect.Type
	val T
}

// get returns the entry of t, or nil.
func (c *byType[T]) get(t reflect.Type) *compiledFor[T] {
	if e := c.first.Load(); e != nil && e.typ == t {
		return e
	}
	e, _ := c.all.Load(t)
	of, _ := e.(*compiledFor[T])
	return of
}

// put stores and returns val for t, or returns what another goroutine stored
// first.
func (c *byType[T]) put(t reflect.Type, val T) T {
	e, _ := c.all.LoadOrStore(t, &compiledFor[T]{t, val})
	c.first.CompareAndSwap(nil, e.(*compiledFor[T]))
	return e.(*compiledFor[T]).val
}
