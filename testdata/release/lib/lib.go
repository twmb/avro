// Package lib calls one version of twmb/avro. The test builds it twice, for the
// last release and for this tree, and the program gives both copies the same
// indexes, so every list here must have a fixed order.
package lib

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/avro"
)

// Result is what an operation returns: the bytes or the dumped value, or the
// error.
type Result struct {
	Out, Err string
	Panic    bool
}

type (
	MyStr string
	MyInt int32
	Money struct{ C int64 }
	TextV struct{ S string }
	TextP struct{ S string }
)

func (t TextV) MarshalText() ([]byte, error)  { return []byte(t.S), nil }
func (t *TextV) UnmarshalText(b []byte) error { t.S = string(b); return nil }
func (t *TextP) MarshalText() ([]byte, error) { return []byte(t.S), nil }

func rat(s string) *big.Rat { r, _ := new(big.Rat).SetString(s); return r }

// Values returns values of many Go types, at the edges of each type, for Encode
// to take or refuse. The tagged unions come after the first Plain of them.
func Values() []any {
	vs := plain()
	for _, n := range Tags {
		for _, v := range []any{nil, 1, 1.5, "a", "A", []byte("abcd"), true, time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC), time.Hour, rat("5/4"), []any{1}, map[string]any{"a": 1}, map[string]any{"f": 1}} {
			vs = append(vs, map[string]any{n: v})
		}
	}
	return vs
}

// Plain is how many of Values come before the tagged unions.
var Plain = len(plain())

func plain() []any {
	a, b := 0.1, 0.2
	noon := time.Date(2024, 1, 2, 3, 4, 5, 123456789, time.UTC)
	vs := []any{
		nil, (*int)(nil), (*string)(nil), []byte(nil), map[string]any(nil), []any(nil), (*time.Time)(nil), (*big.Rat)(nil),
		true, false, new(bool),
		0, 1, -1, 65, 200, 1<<24 + 1, math.MaxInt32, math.MaxInt32 + 1, 1<<53 + 1, math.MaxInt64, math.MinInt64, new(int),
		int8(-128), int16(-32768), int32(1), int32(math.MinInt32), MyInt(3), int64(1), int64(86399999), int64(math.MaxInt64),
		uint(math.MaxUint64), uint8(200), uint16(65535), uint32(math.MaxUint32), uint64(1), uint64(math.MaxInt64) + 1,
		float32(1), float32(1.1), float32(math.NaN()), float32(math.Inf(1)),
		0.0, 1.0, 1.5, 1.25, 1.255, a + b, 16777217.0, 1e18, 1e19, 1e300, 5e-324, math.Copysign(0, -1), math.NaN(), math.Inf(-1), new(float64),
		"", "a", "A", "abcd", "1", "1.25", "1.255", "1e2", "0x10", "1/3", "NaN", "true", "2024-01-02T03:04:05.123456789-05:00", "2024-01-02", "03:04:05",
		"12345678-1234-1234-1234-123456789abc", "0123456789abcdef", "0123456789ab", "\xff\xfe", "ÿ", "Ā", " <&>\"\\\n", strings.Repeat("x", 300), MyStr("a"), new(string),
		[]byte{}, []byte("a"), []byte("abcd"), []byte{0, 0, 0, 0x7d}, []byte("0123456789ab"), []byte("0123456789abcdef"), json.RawMessage("1"),
		[1]byte{1}, [4]byte{0, 0, 0, 5}, [12]byte{1}, [16]byte{1, 2, 3}, [2]int{1, 2},
		noon, noon.In(time.FixedZone("X", -5*3600)), time.Time{}, time.Unix(0, 0).UTC(), time.Date(1969, 12, 31, 23, 59, 59, 999999999, time.UTC), time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC), &noon,
		time.Duration(0), time.Nanosecond, 1500 * time.Microsecond, 25 * time.Hour, 1000 * time.Hour, -time.Second, time.Duration(math.MaxInt64),
		rat("0"), rat("5/4"), rat("-5/4"), rat("251/200"), rat("1/3"), rat("123456789012.34"), *rat("5/4"), big.NewInt(5),
		avro.Duration{Months: 1, Days: 2, Milliseconds: 3}, &avro.Duration{},
		TextV{"a"}, &TextV{"A"}, &TextP{"A"}, TextV{"1.25"}, Money{5},
		map[string]any{}, map[string]any{"a": 1}, map[string]any{"f": 1}, map[string]any{"f": "a"}, map[string]int{"a": 1}, map[string]string{"a": "b"},
		[]any{}, []any{1}, []any{nil}, []any{"a"}, []int{1, 2}, []string{"a"}, []float64{1.5}, [][]byte{[]byte("a")},
		struct {
			F int `avro:"f"`
		}{1}, struct{ X int }{1}, struct{}{}, make(chan int), complex(1, 1),
	}
	for _, n := range []string{"0", "1", "-1", "1.0", "1.5", "1.255", "0.30000000000000004", "1e2", "1E-2", "2147483648", "9223372036854775808", "9.5e17", "1e400", "123456789012.34", "", "abc", "NaN", "01"} {
		vs = append(vs, json.Number(n))
	}
	return vs
}

// Tags are the names that a tagged union can write.
var Tags = []string{"null", "boolean", "int", "long", "float", "double", "string", "bytes", "array", "map", "E", "F4", "D4", "R", "int.date", "date", "int.time-millis", "long.timestamp-millis", "timestamp-millis", "bytes.decimal", "decimal", "D4.decimal", "string.uuid", "nope"}

// Targets returns new targets for Decode: pointers to the Go types that Decode
// takes, some with a value already there, and at the end a nil, an int, and a
// nil *int.
func Targets() []any {
	type f[T any] struct {
		F T `avro:"f"`
	}
	has := func(v any) any { return &v }
	one, old := 9, "old"
	return []any{
		new(any), new(bool), new(int), new(int8), new(int32), new(int64), new(uint8), new(uint32), new(uint64), new(float32), new(float64),
		new(string), new([]byte), new([4]byte), new([12]byte), new([16]byte), new(json.Number), new(time.Time), new(time.Duration), new(big.Rat), new(*big.Rat), new(avro.Duration),
		new(MyStr), new(MyInt), new(TextV), new(fmt.Stringer), new(*int), new(**string), new(*float64), new(*[]byte), new(*time.Time), new(*any),
		new(map[string]any), new(map[string]int), new(map[string]*string), new([]any), new([]int32), new([]string), new([2]int), new([]time.Time),
		new(f[any]), new(f[int]), new(f[string]), new(f[*big.Rat]), new(struct{}), new(chan int),
		has(map[string]any{"old": 1, "f": "x"}), has([]any{"o1", "o2", "o3"}), has("old"), has(&one), has(&old), has(&f[any]{"old"}), has([]int{9, 9, 9}), has(new(time.Time)), has((*int)(nil)),
		&map[string]any{"old": 1, "a": "x"}, &[]any{"o1", "o2", "o3"}, nil, 5, (*int)(nil),
	}
}

// The indexes of Opts.
const (
	NoOpts = iota
	Tagged
	TaggedLogical
	Linkedin
	SkipUnknown
	AliasInput
	RejectUnknownKeys
)

// Opts are the options that an operation takes.
var Opts = [...][]avro.Opt{
	NoOpts:            nil,
	Tagged:            {avro.TaggedUnions()},
	TaggedLogical:     {avro.TaggedUnions(), avro.TagLogicalTypes()},
	Linkedin:          {avro.LinkedinFloats()},
	SkipUnknown:       {avro.SkipUnknown()},
	AliasInput:        {avro.AliasInput()},
	RejectUnknownKeys: {avro.RejectUnknownKeys()},
}

// Customs are the CustomTypes a schema is parsed with. The first is none.
var Customs = func() [][]avro.SchemaOpt {
	skip := func(any, *avro.SchemaNode) (any, error) { return nil, avro.ErrSkipCustomType }
	show := func(v any, _ *avro.SchemaNode) (any, error) { return "custom:" + Dump(v), nil }
	sets := [][]avro.SchemaOpt{nil, {avro.CustomType{
		GoType: reflect.TypeFor[Money](),
		Encode: func(v any, n *avro.SchemaNode) (any, error) {
			if n.Type == "string" {
				return strconv.FormatInt(v.(Money).C, 10), nil
			}
			return v.(Money).C, nil
		},
		Decode: func(v any, n *avro.SchemaNode) (any, error) {
			if c, ok := v.(int64); ok {
				return Money{c}, nil
			}
			return nil, avro.ErrSkipCustomType
		},
	}}}
	for _, match := range [][2]string{{"", ""}, {"decimal", ""}, {"date", ""}, {"", "long"}, {"", "bytes"}} {
		sets = append(sets, []avro.SchemaOpt{avro.CustomType{LogicalType: match[0], AvroType: match[1], Encode: skip, Decode: skip}}, []avro.SchemaOpt{avro.CustomType{LogicalType: match[0], AvroType: match[1], Decode: show}})
	}
	return sets
}()

var values = Values()

// Schema is a schema, or the error of parsing it.
type Schema struct {
	s   *avro.Schema
	err error
}

// Parse parses text with the CustomTypes at index custom of Customs. A text of
// "W => R" is R resolved for W.
func Parse(text string, custom int) *Schema {
	w, r, resolve := strings.Cut(text, " => ")
	s, err := avro.Parse(w, Customs[custom]...)
	if resolve && err == nil {
		var reader *avro.Schema
		if reader, err = avro.Parse(r, Customs[custom]...); err == nil {
			s, err = avro.Resolve(s, reader)
		}
	}
	return &Schema{s, err}
}

func guard(r *Result) {
	if e := recover(); e != nil {
		*r = Result{Err: fmt.Sprint("panic: ", e), Panic: true}
	}
}

// Canonical returns the canonical form and the fingerprint.
func (s *Schema) Canonical() (r Result) {
	if s.err != nil {
		return Result{Err: s.err.Error()}
	}
	defer guard(&r)
	return Result{Out: fmt.Sprintf("%s %x", s.s.Canonical(), s.s.Fingerprint(avro.NewRabin()))}
}

// Encode encodes the value at index val of Values at pos, in an any or as its
// own type.
func (s *Schema) Encode(opt, val int, pos string, typed, asJSON bool) (r Result) {
	if s.err != nil {
		return Result{Err: s.err.Error()}
	}
	defer guard(&r)
	v := reflect.ValueOf(&values[val]).Elem()
	if typed && !v.IsNil() {
		v = v.Elem()
	}
	in := place(pos, v).Interface()
	if pos == "" && !typed {
		in = values[val]
	}
	var b []byte
	var err error
	if asJSON {
		b, err = s.s.EncodeJSON(in, Opts[opt]...)
	} else {
		b, err = s.s.Encode(in, Opts[opt]...)
	}
	if err != nil {
		return Result{Err: err.Error()}
	}
	return Result{Out: string(b)}
}

// Decode decodes data into target at pos.
func (s *Schema) Decode(opt int, target any, pos string, data []byte, asJSON bool) (r Result) {
	if s.err != nil {
		return Result{Err: s.err.Error()}
	}
	defer guard(&r)
	if v := reflect.ValueOf(target); v.Kind() == reflect.Pointer && !v.IsNil() {
		target = place(pos, v.Elem()).Interface()
	}
	var rest []byte
	var err error
	if asJSON {
		err = s.s.DecodeJSON(data, target, Opts[opt]...)
	} else {
		rest, err = s.s.Decode(data, target, Opts[opt]...)
	}
	if err != nil {
		return Result{Err: err.Error()}
	}
	return Result{Out: Dump(target) + fmt.Sprintf(" rest=%x", rest)}
}

// place returns a pointer to a copy of v, or to a struct, slice, or map with the
// copy in it.
func place(pos string, v reflect.Value) reflect.Value {
	var p reflect.Value
	switch pos {
	case "field":
		p = reflect.New(reflect.StructOf([]reflect.StructField{{Name: "F", Type: v.Type(), Tag: `avro:"f"`}}))
		p.Elem().Field(0).Set(v)
	case "item":
		p = reflect.New(reflect.SliceOf(v.Type()))
		p.Elem().Set(reflect.Append(p.Elem(), v))
	case "value":
		p = reflect.New(reflect.MapOf(reflect.TypeFor[string](), v.Type()))
		p.Elem().Set(reflect.MakeMap(p.Type().Elem()))
		p.Elem().SetMapIndex(reflect.ValueOf("k"), v)
	default:
		p = reflect.New(v.Type())
		p.Elem().Set(v)
	}
	return p
}

// Dump returns v as text with the type of each value in it, so two values of
// different types never dump the same.
func Dump(v any) string {
	var b strings.Builder
	dump(&b, reflect.ValueOf(v))
	return b.String()
}

func dump(b *strings.Builder, v reflect.Value) {
	if !v.IsValid() {
		b.WriteString("nil")
		return
	}
	t := v.Type()
	name := strings.ReplaceAll(t.String(), ` "avro:\"f\""`, "")
	if v.Kind() == reflect.Struct {
		switch x := v.Interface().(type) {
		case time.Time:
			_, offset := x.Zone()
			fmt.Fprintf(b, "%s(%s %d %s)", name, x.Format(time.RFC3339Nano), offset, x.Location())
			return
		case big.Rat:
			fmt.Fprintf(b, "%s(%s)", name, &x)
			return
		}
	}
	switch k := v.Kind(); k {
	case reflect.Interface, reflect.Pointer:
		b.WriteString(map[reflect.Kind]string{reflect.Interface: "any:", reflect.Pointer: "&"}[k])
		if v.IsNil() {
			b.WriteString("nil")
			return
		}
		dump(b, v.Elem())
	case reflect.Map:
		keys := v.MapKeys()
		slices.SortFunc(keys, func(a, b reflect.Value) int { return strings.Compare(a.String(), b.String()) })
		fmt.Fprintf(b, "%s(%v){", name, v.IsNil())
		for _, k := range keys {
			fmt.Fprintf(b, "%q:", k.String())
			dump(b, v.MapIndex(k))
			b.WriteString(",")
		}
		b.WriteString("}")
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			if k == reflect.Slice {
				fmt.Fprintf(b, "%s(%v %s)", name, v.IsNil(), hex.EncodeToString(v.Bytes()))
			} else {
				fmt.Fprintf(b, "%s(%x)", name, v.Interface())
			}
			return
		}
		fmt.Fprintf(b, "%s(%v)[", name, k == reflect.Slice && v.IsNil())
		for i := range v.Len() {
			dump(b, v.Index(i))
			b.WriteString(",")
		}
		b.WriteString("]")
	case reflect.Struct:
		b.WriteString(name + "{")
		for i := range v.NumField() {
			dump(b, v.Field(i))
			b.WriteString(",")
		}
		b.WriteString("}")
	case reflect.Float32, reflect.Float64:
		fmt.Fprintf(b, "%s(%v %x)", name, v.Float(), math.Float64bits(v.Float()))
	case reflect.Chan, reflect.Func:
		b.WriteString(name)
	default:
		fmt.Fprintf(b, "%s(%#v)", name, v)
	}
}
