package avro_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/twmb/avro"
	"github.com/twmb/avro/internal/avrotest"
)

// ---------- dark_sweep_test.go ----------
//
// Cells for code paths the rest of the suite executes with *nothing*. We
// derive them from a coverage census that unions every Test, net and fuzz
// seed and then subtracts. A block reached by nothing is the only place a
// behavioral defect can hide. So each cell drives an input that lands on one
// and checks the result against an oracle *outside* this package:
// encoding/json, big.Int arithmetic for the timestamp bounds, the binary
// auto-fill for the metadata default surface, and json.Valid for the strict
// skipper.
//
// The axes decide which arm runs, not which value: carrier shape, container
// shape, nesting parity, and wire path. Parity is what makes the recursion
// guards reachable at all. A record, an array, and a map each cost one depth
// unit, so a node's distance from the root decides which node lands on the
// limit depth.

// ---------------------------------------------------------------------------
// Timestamp scaling: the int64 overflow boundary on both sides.
//
// timeToTimestampScaled has three guards: the negative-second adjustment
// branch's floor, that branch's residual-underflow check, and the positive
// side's sub-second-carry check. Which one fires depends on the sign of the
// second and on how much room the scale leaves at the extreme. So we cross
// (unit) x (side) and compute the answer independently with math/big.
// ---------------------------------------------------------------------------

func TestMatrix_TimestampScaledOverflowBoundaries(t *testing.T) {
	t.Parallel()

	units := []struct {
		logical  string
		scale    int64 // ticks per second
		subScale int64 // nanoseconds per tick
		local    bool  // wall-clock fields are re-anchored at UTC first
	}{
		{"timestamp-millis", 1e3, 1e6, false},
		{"timestamp-micros", 1e6, 1e3, false},
		{"timestamp-nanos", 1e9, 1, false},
		{"local-timestamp-millis", 1e3, 1e6, true},
		{"local-timestamp-micros", 1e6, 1e3, true},
		{"local-timestamp-nanos", 1e9, 1, true},
	}

	// The local-* logicals encode *wall clock*, not an instant. The Go time's
	// calendar fields are re-read as if they were UTC before scaling. The
	// oracle has to make the same move or it compares two different instants.
	asEncoded := func(local bool, t time.Time) time.Time {
		if !local {
			return t
		}
		return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(),
			t.Second(), t.Nanosecond(), time.UTC)
	}

	// Oracle: exact arithmetic, no int64 anywhere. The wire value for a time
	// is sec*scale + nsec/subScale (integer division). The encode must
	// succeed exactly when that lands in [MinInt64, MaxInt64].
	oracle := func(sec, nsec, scale, subScale int64) (*big.Int, bool) {
		want := new(big.Int).Mul(big.NewInt(sec), big.NewInt(scale))
		want.Add(want, big.NewInt(nsec/subScale))
		min := new(big.Int).SetInt64(math.MinInt64)
		max := new(big.Int).SetInt64(math.MaxInt64)
		return want, want.Cmp(min) >= 0 && want.Cmp(max) <= 0
	}

	for _, u := range units {
		t.Run(u.logical, func(t *testing.T) {
			t.Parallel()
			s := avrotest.MustParse(t, fmt.Sprintf(`{"type":"long","logicalType":%q}`, u.logical))
			maxSec := int64(math.MaxInt64) / u.scale

			// Every side of both guards. We choose the nanosecond so the
			// sub-second term is non-zero, which is what routes the negative
			// case into the adjustment branch at all. The positive case then
			// straddles the MaxInt64 remainder.
			cells := []struct {
				name string
				sec  int64
				nsec int64
			}{
				{"neg/below-floor", -maxSec - 2, 1},
				{"neg/at-floor", -maxSec - 1, 1},
				{"neg/at-floor-carrying", -maxSec - 1, u.subScale * (u.scale - 1)},
				{"neg/inside", -maxSec, 1},
				{"pos/inside", maxSec - 1, 0},
				{"pos/at-max-no-sub", maxSec, 0},
				{"pos/at-max-sub-fits", maxSec, (math.MaxInt64 - maxSec*u.scale) * u.subScale},
				{"pos/at-max-sub-overflows", maxSec, (math.MaxInt64 - maxSec*u.scale + 1) * u.subScale},
				{"pos/above-max", maxSec + 1, 0},
			}
			for _, c := range cells {
				if c.nsec < 0 || c.nsec >= 1e9 {
					continue // not expressible as a time.Time nanosecond
				}
				tv := time.Unix(c.sec, c.nsec)
				// time.Unix normalizes. Re-read what it actually holds so the
				// oracle sees the same input the encoder does.
				enc := asEncoded(u.local, tv)
				gotSec, gotNsec := enc.Unix(), int64(enc.Nanosecond())
				want, wantOK := oracle(gotSec, gotNsec, u.scale, u.subScale)

				b, err := s.Encode(tv)
				if wantOK != (err == nil) {
					t.Fatalf("%s sec=%d nsec=%d: encode err=%v, exact value %s fits=%v",
						c.name, gotSec, gotNsec, err, want, wantOK)
				}
				if !wantOK {
					if !strings.Contains(err.Error(), "overflows int64") {
						t.Fatalf("%s: want overflow error, got %v", c.name, err)
					}
					continue
				}
				var back time.Time
				if _, err := s.Decode(b, &back); err != nil {
					t.Fatalf("%s: decode: %v", c.name, err)
				}
				// The decoded time must carry the same tick count the oracle
				// computed. We compare in the wire domain, not the Go domain.
				// A Time far outside the monotonic range still round-trips
				// its tick value.
				var raw int64
				rawSchema, err := avro.Parse(`"long"`)
				if err != nil {
					t.Fatalf("parse long: %v", err)
				}
				if _, err := rawSchema.Decode(b, &raw); err != nil {
					t.Fatalf("%s: raw decode: %v", c.name, err)
				}
				if want.Cmp(big.NewInt(raw)) != 0 {
					t.Fatalf("%s sec=%d nsec=%d: wire %d, exact %s", c.name, gotSec, gotNsec, raw, want)
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Schema-tree values: the render's canonicalization must agree with
// encoding/json on every carrier shape.
//
// SchemaNode.Props holds any Go value, and SchemaNode.Schema() re-emits it.
// The render canonicalizes the shapes that have a marshal-identical canonical
// twin and leaves the rest opaque. It separately charges each value against a
// byte budget. Both walks branch on carrier shape, so the axes are (carrier)
// x (position: top-level, or nested under a value that forces the fixup walk
// to recurse). The oracle is encoding/json itself.
// ---------------------------------------------------------------------------

type darkPtrMarshaler struct{ V int }

func (m *darkPtrMarshaler) MarshalJSON() ([]byte, error) {
	return []byte(fmt.Sprintf(`"pm%d"`, m.V)), nil
}

// darkMixedMarshaler has a MarshalText on the value and a MarshalJSON on the
// pointer, so json calls MarshalJSON on a slice element and MarshalText on
// the element in an interface.
type darkMixedMarshaler struct{ V int }

func (m darkMixedMarshaler) MarshalText() ([]byte, error) {
	return []byte(fmt.Sprintf("mt%d", m.V)), nil
}

func (m *darkMixedMarshaler) MarshalJSON() ([]byte, error) {
	return []byte(fmt.Sprintf(`"mj%d"`, m.V)), nil
}

// darkPtrTextMarshaler has its MarshalText on the pointer alone.
type darkPtrTextMarshaler struct{ V int }

func (m *darkPtrTextMarshaler) MarshalText() ([]byte, error) {
	return []byte(fmt.Sprintf("pt%d", m.V)), nil
}

type darkSepMarshaler struct{}

// Emits the two JSON line/paragraph separators, which encoding/json's
// compactor escapes from three bytes to six.
func (darkSepMarshaler) MarshalJSON() ([]byte, error) {
	return []byte("\"a\u2028b\u2029c\""), nil
}

type darkFailKey int

func (darkFailKey) MarshalText() ([]byte, error) { return nil, errors.New("darkFailKey: no") }

type darkOKKey int

func (k darkOKKey) MarshalText() ([]byte, error) { return []byte(fmt.Sprint(int(k))), nil }

// A string-*kind* key with a MarshalText that fails. The package names every
// key by its MarshalText (mapKeyName), so this is refused on every toolchain.
// The v1 encoding/json would have marshaled it by the raw string and the v2
// one refuses it, which is why the cell is pinned rather than read from the
// oracle.
type darkFailStringKey string

func (darkFailStringKey) MarshalText() ([]byte, error) {
	return nil, errors.New("darkFailStringKey: no")
}

type darkUnexported struct {
	Exported   int
	unexported int //nolint:unused // presence is the point: json.Marshal skips it
}

type darkNamedMap map[string]any

type darkNamedFloats []float64

type darkNamedBytes []byte

func TestMatrix_SchemaTreeValueRenderMatchesEncodingJSON(t *testing.T) {
	t.Parallel()

	type carrier struct {
		name   string
		v      any
		refuse string // non-empty: the render must refuse, with this text
	}
	carriers := []carrier{
		// Elements whose marshal is reachable only through the addressable
		// slot. Boxing them into []any would change the output, so the
		// container has to stay opaque.
		{name: "ptr-receiver-marshaler-slice", v: []darkPtrMarshaler{{1}, {2}}},
		{name: "ptr-receiver-marshaler-array", v: [2]darkPtrMarshaler{{1}, {2}}},
		{name: "named-byte-slice", v: darkNamedBytes{1, 2, 3}},
		{name: "named-map", v: darkNamedMap{"k": "v"}},
		{name: "named-float-slice", v: darkNamedFloats{1, 2}},
		{name: "text-key-map", v: map[darkOKKey]int{1: 2}},
		{name: "string-kind-key-with-failing-text", v: map[darkFailStringKey]int{"k": 1}, refuse: "darkFailStringKey: no"},
		{name: "unexported-field-struct", v: darkUnexported{Exported: 1}},
		{name: "separator-marshaler", v: darkSepMarshaler{}},
		{name: "pointer-to-slice", v: &[]any{1.0}},
		{name: "nil-pointer", v: (*int)(nil)},
		{name: "int-array", v: [2]int{1, 2}},
		{name: "float32-plain", v: float32(1.5)},
		{name: "float64-plain", v: 1.5},
	}

	// Every nesting of up to three containers around a type that json
	// marshals by a method of the pointer. json calls such a method only on
	// an addressable value: one in a slice, one behind a pointer, and one in
	// an array or a struct that is addressable. reflect returns no value
	// that it read through an unexported field, and json skips such a field.
	type shape struct {
		name  string
		t     reflect.Type
		build func() reflect.Value
	}
	wrap := func(kind string, s shape) shape {
		var t reflect.Type
		switch kind {
		case "slice":
			t = reflect.SliceOf(s.t)
		case "array":
			t = reflect.ArrayOf(1, s.t)
		case "pointer":
			t = reflect.PointerTo(s.t)
		case "map":
			t = reflect.MapOf(reflect.TypeFor[string](), s.t)
		case "struct":
			t = reflect.StructOf([]reflect.StructField{{Name: "F", Type: s.t}})
		case "hidden": // a struct with one unexported field, which json skips
			t = reflect.StructOf([]reflect.StructField{{Name: "f", PkgPath: "github.com/twmb/avro_test", Type: s.t}})
		case "any":
			t = reflect.TypeFor[any]()
		}
		return shape{kind + "-of-" + s.name, t, func() reflect.Value {
			in, v := s.build(), reflect.New(t).Elem()
			switch kind {
			case "slice":
				v = reflect.Append(v, in)
			case "array":
				v.Index(0).Set(in)
			case "pointer":
				v.Set(reflect.New(s.t))
				v.Elem().Set(in)
			case "map":
				v.Set(reflect.MakeMap(t))
				v.SetMapIndex(reflect.ValueOf("k"), in)
			case "struct":
				v.Field(0).Set(in)
			case "hidden":
				reflect.NewAt(s.t, v.Field(0).Addr().UnsafePointer()).Elem().Set(in)
			case "any":
				v.Set(in)
			}
			return v
		}}
	}
	var level []shape
	for _, leaf := range []any{darkPtrMarshaler{1}, darkMixedMarshaler{1}, darkPtrTextMarshaler{1}} {
		level = append(level, shape{reflect.TypeOf(leaf).Name(), reflect.TypeOf(leaf), func() reflect.Value { return reflect.ValueOf(leaf) }})
	}
	for range 3 {
		var next []shape
		for _, s := range level {
			for _, kind := range []string{"slice", "array", "pointer", "map", "struct", "hidden", "any"} {
				w := wrap(kind, s)
				next = append(next, w)
				carriers = append(carriers, carrier{name: w.name, v: w.build().Interface()})
			}
		}
		level = next
	}

	// Position axis: alone, or as a sibling of a value that forces the walk
	// to rebuild the whole container. A +Inf needs the numeric fixup, so
	// every sibling is revisited through the by-kind conversion arms rather
	// than passed through. path says where to find the carrier again in the
	// re-emitted tree. That keeps the comparison about the carrier alone: the
	// trigger itself has no encoding/json image to compare against.
	positions := []struct {
		name string
		wrap func(v any) any
		path []string
	}{
		{"top-level", func(v any) any { return v }, nil},
		{"beside-fixup", func(v any) any {
			return map[string]any{"inf": math.Inf(1), "v": v}
		}, []string{"v"}},
		{"nested-twice", func(v any) any {
			return map[string]any{"outer": map[string]any{"inf": math.Inf(1), "v": v}}
		}, []string{"outer", "v"}},
	}

	for _, c := range carriers {
		for _, pos := range positions {
			t.Run(c.name+"/"+pos.name, func(t *testing.T) {
				t.Parallel()
				s, err := avro.Parse(`{"type":"record","name":"R","fields":[]}`)
				if err != nil {
					t.Fatalf("parse: %v", err)
				}
				n := s.Root()
				if n.Props == nil {
					n.Props = map[string]any{}
				}
				val := pos.wrap(c.v)
				n.Props["p"] = val

				// Oracle: what encoding/json makes of the carrier, *not* of
				// the wrapper, whose +Inf trigger encoding/json refuses by
				// design. The one documented substitution is the byte slice,
				// which Avro renders as its codepoint string rather than
				// base64.
				if c.refuse != "" {
					_, err := n.Schema()
					if err == nil || !strings.Contains(err.Error(), c.refuse) {
						t.Fatalf("the render must refuse %T with %q on every toolchain; got err=%v", c.v, c.refuse, err)
					}
					return
				}

				oracleBytes, oracleErr := json.Marshal(c.v)

				out, err := n.Schema()
				if oracleErr != nil {
					if err == nil {
						t.Fatalf("json.Marshal rejects %T (%v) but the render accepted it", val, oracleErr)
					}
					if !strings.Contains(err.Error(), oracleErr.Error()) {
						t.Fatalf("render error %v does not carry the json.Marshal cause %v", err, oracleErr)
					}
					return
				}
				if err != nil {
					t.Fatalf("render: %v (json.Marshal was fine: %s)", err, oracleBytes)
				}

				// UseNumber: the render emits 1e1000 for the +Inf trigger,
				// which overflows float64 on a plain Unmarshal.
				var got map[string]any
				dec := json.NewDecoder(strings.NewReader(out.String()))
				dec.UseNumber()
				if err := dec.Decode(&got); err != nil {
					t.Fatalf("re-emitted schema is not JSON: %v (%s)", err, out.String())
				}
				gotProp, ok := got["p"]
				if !ok {
					t.Fatalf("re-emitted schema dropped the prop: %s", out.String())
				}
				for _, step := range pos.path {
					m, ok := gotProp.(map[string]any)
					if !ok {
						t.Fatalf("re-emitted prop is not an object at %q: %#v", step, gotProp)
					}
					if gotProp, ok = m[step]; !ok {
						t.Fatalf("re-emitted prop lost key %q: %s", step, out.String())
					}
				}
				gotBytes, _ := json.Marshal(gotProp)

				var wantAny any
				odec := json.NewDecoder(bytes.NewReader(oracleBytes))
				odec.UseNumber()
				if err := odec.Decode(&wantAny); err != nil {
					t.Fatalf("oracle output is not JSON: %v", err)
				}
				want := darkSubstituteAvroImages(wantAny, c.v)
				wantBytes, _ := json.Marshal(want)
				if string(gotBytes) != string(wantBytes) {
					t.Fatalf("prop image mismatch\n got: %s\nwant: %s", gotBytes, wantBytes)
				}
			})
		}
	}
}

// darkSubstituteAvroImages applies the two documented differences between the
// re-emitted schema and a plain json.Marshal. +Inf/-Inf render as the 1e1000
// number forms. json.Marshal refuses them outright, so they only reach here
// from a sibling position where the outer container marshaled. A byte slice
// renders as Avro's codepoint-per-byte string rather than base64.
func darkSubstituteAvroImages(want any, orig any) any {
	switch w := want.(type) {
	case map[string]any:
		om, _ := orig.(map[string]any)
		out := make(map[string]any, len(w))
		for k, v := range w {
			var ov any
			if om != nil {
				ov = om[k]
			}
			out[k] = darkSubstituteAvroImages(v, ov)
		}
		return out
	case []any:
		return w
	case string:
		if b, ok := darkAsByteSlice(orig); ok {
			r := make([]rune, len(b))
			for i, c := range b {
				r[i] = rune(c)
			}
			return string(r)
		}
		return w
	case float64:
		if math.IsInf(w, 0) {
			return w
		}
		return w
	}
	if f, ok := orig.(float64); ok && math.IsInf(f, 0) {
		return json.Number(map[bool]string{true: "1e1000", false: "-1e1000"}[f > 0])
	}
	return want
}

func darkAsByteSlice(v any) ([]byte, bool) {
	if v == nil {
		return nil, false
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Slice || rv.Type().Elem().Kind() != reflect.Uint8 {
		return nil, false
	}
	b := make([]byte, rv.Len())
	for i := range b {
		b[i] = byte(rv.Index(i).Uint())
	}
	return b, true
}

// Non-finite and signed-zero floats have no encoding/json image at all.
// Marshal refuses +Inf/-Inf outright and renders -0.0 with integer syntax
// that re-parses sign-less. The render substitutes the JSON number forms Avro
// uses instead, so the oracle here is the *round trip*. Re-parsing the
// emitted schema has to give back a schema whose canonical bytes and prop
// image are stable. The emitted literal has to be the documented one.
func TestMatrix_SchemaTreeNonFiniteFloatImages(t *testing.T) {
	t.Parallel()

	cells := []struct {
		name string
		v    any
		want string
	}{
		{"float64-pos-inf", math.Inf(1), "1e1000"},
		{"float64-neg-inf", math.Inf(-1), "-1e1000"},
		{"float64-neg-zero", math.Copysign(0, -1), "-0.0"},
		{"float32-pos-inf", float32(math.Inf(1)), "1e1000"},
		{"float32-neg-inf", float32(math.Inf(-1)), "-1e1000"},
		{"float32-neg-zero", float32(math.Copysign(0, -1)), "-0.0"},
	}
	positions := []struct {
		name string
		wrap func(v any) any
		path []string
	}{
		{"scalar", func(v any) any { return v }, nil},
		{"in-map", func(v any) any { return map[string]any{"v": v} }, []string{"v"}},
		{"in-slice", func(v any) any { return []any{v} }, []string{"0"}},
	}

	for _, c := range cells {
		for _, pos := range positions {
			t.Run(c.name+"/"+pos.name, func(t *testing.T) {
				t.Parallel()
				// json.Marshal has no image for these. That is why the render
				// substitutes one.
				if _, err := json.Marshal(c.v); err == nil && strings.Contains(c.want, "e1000") {
					t.Fatalf("oracle precondition broken: json.Marshal accepted %v", c.v)
				}
				s, err := avro.Parse(`{"type":"record","name":"R","fields":[]}`)
				if err != nil {
					t.Fatalf("parse: %v", err)
				}
				n := s.Root()
				if n.Props == nil {
					n.Props = map[string]any{}
				}
				n.Props["p"] = pos.wrap(c.v)
				out, err := n.Schema()
				if err != nil {
					t.Fatalf("render: %v", err)
				}
				emitted := out.String()
				if !strings.Contains(emitted, c.want) {
					t.Fatalf("emitted %s, want it to carry %s", emitted, c.want)
				}
				// Re-parsing and re-emitting is idempotent: the substituted
				// literal survives a full round trip rather than degrading.
				again, err := out.Root().Schema()
				if err != nil {
					t.Fatalf("re-render: %v", err)
				}
				if again.String() != emitted {
					t.Fatalf("round trip changed the tree:\n got %s\nwant %s", again.String(), emitted)
				}
				if string(again.Canonical()) != string(out.Canonical()) {
					t.Fatalf("round trip changed the canonical form")
				}
			})
		}
	}
}

// A key type that json.Marshal itself rejects must be reported with
// json.Marshal's own cause. Nothing is silently charged or dropped.
func TestMatrix_SchemaTreeMapKeyMarshalFailureSurfacesJSONCause(t *testing.T) {
	t.Parallel()
	s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[]}`)
	n := s.Root()
	if n.Props == nil {
		n.Props = map[string]any{}
	}
	v := map[darkFailKey]int{1: 2}
	n.Props["p"] = v

	_, oracleErr := json.Marshal(v)
	if oracleErr == nil {
		t.Fatal("oracle precondition broken: json.Marshal accepted a failing MarshalText key")
	}
	if _, err := n.Schema(); err == nil {
		t.Fatal("render accepted a value json.Marshal rejects")
	} else if !strings.Contains(err.Error(), "nope") && !strings.Contains(err.Error(), "darkFailKey") {
		t.Fatalf("render error %v does not carry the MarshalText cause %v", err, oracleErr)
	}
}

// ---------------------------------------------------------------------------
// Union defaults: the metadata branch selector against the wire auto-fill.
//
// Root().Fields[i].Default reports the default after choosing a union branch.
// The binary decoder fills the same field from the same default when the
// writer omits it. These are two separate implementations. So we drive *both*
// across (branch kind) x (default shape) and require that they name the same
// branch.
// ---------------------------------------------------------------------------

func TestMatrix_UnionDefaultMetadataSelectionMatchesWireFill(t *testing.T) {
	t.Parallel()

	// Each cell is a two-branch union with a default that either matches the
	// first branch or does not, so selection is observable.
	cells := []struct {
		name    string
		branch  string // first branch, written into the union
		def     string // JSON default
		wantGo  string // Go type Root().Default must carry
		wantVal any    // and its value, when comparable
	}{
		{"null-first-null-default", `"null"`, `null`, "<nil>", nil},
		{"boolean-match", `"boolean"`, `true`, "bool", true},
		{"boolean-miss", `"boolean"`, `1`, "int32", int32(1)},
		{"enum-match", `{"type":"enum","name":"E2","symbols":["A","B"]}`, `"B"`, "string", "B"},
		{"enum-miss-nonstring", `{"type":"enum","name":"E2","symbols":["A"]}`, `1`, "int32", int32(1)},
		{"enum-miss-nonmember", `{"type":"enum","name":"E2","symbols":["A"]}`, `"Z"`, "", nil},
		{"record-match", `{"type":"record","name":"Inner","fields":[]}`, `{}`, "map[string]interface {}", nil},
		{"record-miss-nonmap", `{"type":"record","name":"Inner","fields":[]}`, `1`, "int32", int32(1)},
		{"record-defaulted-field-absent", `{"type":"record","name":"Inner","fields":[{"name":"x","type":"int","default":7}]}`, `{}`, "map[string]interface {}", nil},
		{"record-required-field-absent", `{"type":"record","name":"Inner","fields":[{"name":"x","type":"int"}]}`, `{}`, "", nil},
		{"array-match", `{"type":"array","items":"int"}`, `[1]`, "[]interface {}", nil},
		{"array-miss-nonarray", `{"type":"array","items":"int"}`, `1`, "int32", int32(1)},
		{"map-match", `{"type":"map","values":"int"}`, `{"k":1}`, "map[string]interface {}", nil},
		{"map-miss-nonmap", `{"type":"map","values":"int"}`, `1`, "int32", int32(1)},
		{"nameref-record-branch", `{"type":"record","name":"Inner","fields":[{"name":"e","type":"E"}]}`, `{"e":"B"}`, "map[string]interface {}", nil},
		{"nameref-array-branch", `{"type":"array","items":"E"}`, `["B"]`, "[]interface {}", nil},
		{"record-unknown-key", `{"type":"record","name":"Inner","fields":[{"name":"x","type":"int"}]}`, `{"x":1,"zz":9}`, "map[string]interface {}", map[string]any{"x": int32(1), "zz": int64(9)}},
	}

	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			// "E" is declared up front so a name-referenced branch resolves.
			reader := fmt.Sprintf(`{"type":"record","name":"R","fields":[
				{"name":"e0","type":{"type":"enum","name":"E","symbols":["A","B"]}},
				{"name":"f","type":[%s,"int"],"default":%s}]}`, c.branch, c.def)
			rs, err := avro.Parse(reader)
			if err != nil {
				if c.wantGo == "" {
					return // schema-invalid default; nothing to compare
				}
				t.Fatalf("parse: %v", err)
			}
			if c.wantGo == "" {
				t.Fatalf("expected the default to be rejected, but the schema parsed")
			}
			got := rs.Root().Fields[1].Default
			if fmt.Sprintf("%T", got) != c.wantGo {
				t.Fatalf("Default is %T(%v), want %s", got, got, c.wantGo)
			}
			if c.wantVal != nil && !reflect.DeepEqual(got, c.wantVal) {
				t.Fatalf("Default = %v, want %v", got, c.wantVal)
			}

			// Oracle: the wire auto-fill. A writer without "f" makes the
			// reader materialize the default. The branch the *wire* picked
			// must produce a value of the same Go type the metadata reported.
			writer := `{"type":"record","name":"R","fields":[
				{"name":"e0","type":{"type":"enum","name":"E","symbols":["A","B"]}}]}`
			ws, err := avro.Parse(writer)
			if err != nil {
				t.Fatalf("parse writer: %v", err)
			}
			res, err := avro.Resolve(ws, rs)
			if err != nil {
				t.Fatalf("resolve: %v", err)
			}
			wire, err := ws.Encode(map[string]any{"e0": "A"})
			if err != nil {
				t.Fatalf("encode writer: %v", err)
			}
			var filled map[string]any
			if _, err := res.Decode(wire, &filled); err != nil {
				t.Fatalf("resolved decode: %v", err)
			}
			if !darkSameBranchShape(filled["f"], got) {
				t.Fatalf("wire auto-fill produced %T(%v); metadata Default is %T(%v)",
					filled["f"], filled["f"], got, got)
			}
		})
	}
}

// darkSameBranchShape reports whether the wire auto-fill and the metadata
// Default named the same union branch. It compares the branch *class*, not
// the exact Go type. The wire materializes a decoded value: a record fills
// every field, an enum arrives as a string. The metadata surfaces the default
// as written. That leaves the record/array/map/scalar class as the shared
// question.
func darkSameBranchShape(wire, meta any) bool {
	class := func(v any) string {
		switch v.(type) {
		case nil:
			return "null"
		case bool:
			return "bool"
		case int32, int64:
			return "int"
		case float32, float64:
			return "float"
		case string:
			return "string"
		case []byte:
			return "bytes"
		case map[string]any:
			return "map"
		case []any:
			return "array"
		}
		return fmt.Sprintf("%T", v)
	}
	return class(wire) == class(meta)
}

// ---------------------------------------------------------------------------
// The recursion limit, across container shapes and nesting parity.
//
// A record, an array, and a map each cost one depth unit, and a union costs
// none. A recursive schema of a record and a container therefore puts its
// records on one parity and its arrays or maps on the other. Only whichever
// lands *on* the limit trips, so a single recursive shape exercises exactly
// one guard. We shift the whole tree by one level to reach the other. The
// assertion is the same on both sides. Deep input is refused with the
// recursion-limit error and nothing panics. Shallow input of the same shape
// round-trips.
//
// A leaf is not a level: only a record, an array, or a map is charged. For
// every shape here, the deepest value Encode accepts nests the most levels
// that fit in the limit, it is the deepest EncodeJSON accepts, and each wire
// decodes what it wrote there. Two shapes end in a leaf, one supplied and one
// filled from a default, since a leaf is what a wire that charged every node
// would refuse one level early.
// ---------------------------------------------------------------------------

type darkNullNext struct {
	Next *darkNullNext `avro:"next"`
}

type darkArrKids struct {
	Kids []darkArrKids `avro:"kids"`
}

// The shift=1 wrappers: one extra record level moves the union / array node
// onto the depth the recursion guard trips at.
type darkWrapNullNext struct {
	O darkNullNext `avro:"o"`
}

type darkWrapArrKids struct {
	O darkArrKids `avro:"o"`
}

type darkPtrKids struct {
	Kids []*darkPtrKids `avro:"kids"`
}

type darkMapKids struct {
	Kids map[string]darkMapKids `avro:"kids"`
}

type darkPrimArr struct {
	Next *darkPrimArr `avro:"next"`
	Xs   []int32      `avro:"xs"`
}

// The fill carriers: a record that is not a map[string]any, whose deepest
// level leaves a field for the encoder to fill.
type darkOmitNext struct {
	Next *darkOmitNext `avro:"next,omitzero"`
}

type darkOmitDefault struct {
	Next *darkOmitDefault `avro:"next"`
	U    any              `avro:"u,omitzero"`
}

func TestMatrix_RecursionLimitAcrossShapesAndParity(t *testing.T) {
	t.Parallel()

	const deep = 1200 // > the package's depth limit
	const shallow = 4
	const maxDepth = 1000 // the package's depth limit

	// A value nested d levels by mk has d+1 records, or two levels for each
	// where a record holds a container, and its last record can hold one or
	// two more levels.
	nodes := func(d int) int { return d + 1 }
	nodesAndOne := func(d int) int { return d + 2 }
	nodesAndTwo := func(d int) int { return d + 3 }
	twoPerNode := func(d int) int { return 2*d + 2 }

	// links nests innermost under d records that are maps. Each level also
	// carries every key of extra.
	links := func(innermost any, extra map[string]any) func(d int) any {
		return func(d int) any {
			cur := innermost
			for range d {
				m := map[string]any{"next": cur}
				for k, v := range extra {
					m[k] = v
				}
				cur = m
			}
			return cur
		}
	}
	// chainWire is the binary form of links for a record whose only field is
	// next: d records that take the record branch, and one that takes null.
	chainWire := func(record, null byte) func(d int) []byte {
		return func(d int) []byte { return append(bytes.Repeat([]byte{record}, d), null) }
	}
	const (
		nextOnly      = `{"name":"next","type":["null","T"]}`
		nullSecond    = `{"name":"next","type":["T","null"]}`
		recordDefault = nextOnly + `,{"name":"u","type":[{"type":"record","name":"X","fields":[]},"null"],"default":{}}`
	)

	shapes := []struct {
		name string
		// levels is how many records, arrays, and maps the value that mk
		// builds at d nests, with what the encoder fills in.
		levels func(d int) int
		// body is the recursive record's field list, named "T". The writer
		// form appends one extra trailing field, so the reader must skip
		// through the same depth.
		body string
		// mk builds a Go value nested d levels.
		mk func(d int) any
		// wire builds a binary encoding nested d levels, or nil.
		wire func(d int) []byte
		// wwire is the same nesting in the *writer's* shape (one extra
		// trailing int field per level), or nil to skip the resolve case.
		wwire func(d int) []byte
		// mkTarget allocates a *concrete* decode target for the given shift.
		// That compiles a different (unsafe, field-offset) decoder than the
		// any/map targets.
		mkTarget func(shift int) any
		// json builds the JSON text nested d levels, or nil.
		json func(d int) string
	}{
		{
			name:   "null-union-record",
			levels: nodes,
			body:   `{"name":"next","type":["null","T"]}`,
			mk: func(d int) any {
				root := &darkNullNext{}
				cur := root
				for range d {
					cur.Next = &darkNullNext{}
					cur = cur.Next
				}
				return *root
			},
			wire: func(d int) []byte {
				b := make([]byte, 0, d+1)
				for range d {
					b = append(b, 2)
				}
				return append(b, 0)
			},
			// f(0) = [null-union][extra=0]; f(n) = [non-null] f(n-1) [extra=0]
			wwire: func(d int) []byte {
				b := make([]byte, 0, 2*d+2)
				for range d {
					b = append(b, 2)
				}
				b = append(b, 0, 0)
				for range d {
					b = append(b, 0)
				}
				return b
			},
			mkTarget: func(shift int) any {
				if shift == 1 {
					return new(darkWrapNullNext)
				}
				return new(darkNullNext)
			},
		},
		{
			name:   "array-record",
			levels: twoPerNode,
			body:   `{"name":"kids","type":{"type":"array","items":"T"}}`,
			mk: func(d int) any {
				cur := darkArrKids{}
				for range d {
					cur = darkArrKids{Kids: []darkArrKids{cur}}
				}
				return cur
			},
			wire: func(d int) []byte {
				b := make([]byte, 0, 2*d+1)
				for range d {
					b = append(b, 2)
				}
				b = append(b, 0)
				for range d {
					b = append(b, 0)
				}
				return b
			},
			// g(0) = [empty block][extra=0]; g(n) = [count 1] g(n-1) [end][extra=0]
			wwire: func(d int) []byte {
				b := make([]byte, 0, 3*d+2)
				for range d {
					b = append(b, 2)
				}
				b = append(b, 0, 0)
				for range d {
					b = append(b, 0, 0)
				}
				return b
			},
			mkTarget: func(shift int) any {
				if shift == 1 {
					return new(darkWrapArrKids)
				}
				return new(darkArrKids)
			},
		},
		{
			name:   "array-ptr-record",
			levels: twoPerNode,
			body:   `{"name":"kids","type":{"type":"array","items":"T"}}`,
			mk: func(d int) any {
				cur := &darkPtrKids{}
				for range d {
					cur = &darkPtrKids{Kids: []*darkPtrKids{cur}}
				}
				return *cur
			},
		},
		{
			name:   "array-null-union-record",
			levels: twoPerNode,
			body:   `{"name":"kids","type":{"type":"array","items":["null","T"]}}`,
			mk: func(d int) any {
				cur := &darkPtrKids{}
				for range d {
					cur = &darkPtrKids{Kids: []*darkPtrKids{cur}}
				}
				return *cur
			},
		},
		{
			name:   "map-record",
			levels: twoPerNode,
			body:   `{"name":"kids","type":{"type":"map","values":"T"}}`,
			mk: func(d int) any {
				cur := darkMapKids{Kids: map[string]darkMapKids{}}
				for range d {
					cur = darkMapKids{Kids: map[string]darkMapKids{"k": cur}}
				}
				return cur
			},
		},
		{
			// The deepest node is a leaf under a union: the innermost record
			// holds the int branch.
			name:   "record-or-int-union",
			levels: nodes,
			body:   `{"name":"next","type":["null","T","int"]}`,
			mk: func(d int) any {
				var cur any = int32(7)
				for range d + 1 {
					cur = map[string]any{"next": cur}
				}
				return cur
			},
			// d records pick the T branch, and the innermost picks the int 7.
			wire: func(d int) []byte {
				b := make([]byte, 0, d+2)
				for range d {
					b = append(b, 2)
				}
				return append(b, 4, 14)
			},
			json: func(d int) string {
				return strings.Repeat(`{"next":`, d+1) + "7" + strings.Repeat("}", d+1)
			},
		},
		{
			// The deepest node is a leaf filled from a default: no level
			// supplies "u".
			name:   "leaf-default",
			levels: nodes,
			body:   `{"name":"next","type":["null","T"]},{"name":"u","type":["int","null"],"default":7}`,
			mk: func(d int) any {
				var cur any
				for range d + 1 {
					cur = map[string]any{"next": cur}
				}
				return cur
			},
		},
		// The rest end in a value the encoder fills in or writes through a
		// loop of its own: a default, a null for an omitted or zero field,
		// or a container of a primitive type. A decoder charges a level for
		// each record, array, and map in one, so an encoder that did not
		// would write what it cannot read.
		{name: "fill/default-record/map", levels: nodesAndOne, body: recordDefault, mk: links(map[string]any{"next": nil}, nil)},
		{name: "fill/default-record/named-map", levels: nodesAndOne, body: recordDefault, mk: links(darkNamedMap{"next": nil}, nil)},
		{name: "fill/default-record/omitzero-struct", levels: nodesAndOne, body: recordDefault, mk: links(darkOmitDefault{}, nil)},
		{name: "fill/default-record/omitzero-struct-pointer", levels: nodesAndTwo, body: recordDefault, mk: links(&darkOmitDefault{Next: &darkOmitDefault{}}, nil)},
		{name: "fill/default-empty-array", levels: nodesAndOne, body: nextOnly + `,{"name":"u","type":[{"type":"array","items":"int"},"null"],"default":[]}`, mk: links(map[string]any{"next": nil}, nil)},
		{name: "fill/default-map", levels: nodesAndOne, body: nextOnly + `,{"name":"u","type":[{"type":"map","values":"int"},"null"],"default":{"k":1}}`, mk: links(map[string]any{"next": nil}, nil)},
		{name: "fill/default-null", levels: nodes, body: `{"name":"next","type":["null","T"],"default":null}`, mk: links(map[string]any{}, nil), wire: chainWire(2, 0)},
		// A zero omitzero field takes its default, which a union with null
		// first always has, and otherwise the null branch.
		{name: "fill/omitzero/null-first/struct", levels: nodes, body: nextOnly, mk: links(darkOmitNext{}, nil)},
		{name: "fill/omitzero/null-first/struct-pointer", levels: nodesAndOne, body: nextOnly, mk: links(&darkOmitNext{Next: &darkOmitNext{}}, nil)},
		{name: "fill/omitzero/null-second/struct", levels: nodes, body: nullSecond, mk: links(darkOmitNext{}, nil), wire: chainWire(0, 2)},
		{name: "fill/omitzero/null-second/struct-pointer", levels: nodesAndOne, body: nullSecond, mk: links(&darkOmitNext{Next: &darkOmitNext{}}, nil)},
		// A container of a primitive type as the deepest node, under a union
		// so that nothing else sits at its depth.
		{
			name: "fill/primitive-array", levels: nodesAndOne, body: nextOnly + `,{"name":"xs","type":["null",{"type":"array","items":"int"}]}`,
			mk: links(map[string]any{"next": nil, "xs": []int32{1}}, map[string]any{"xs": nil}),
		},
		{
			name: "fill/primitive-map", levels: nodesAndOne, body: nextOnly + `,{"name":"xs","type":["null",{"type":"map","values":"int"}]}`,
			mk: links(map[string]any{"next": nil, "xs": map[string]int32{"k": 1}}, map[string]any{"xs": nil}),
		},
		{
			name:   "null-union-with-primitive-array",
			levels: nodesAndOne,
			body:   `{"name":"next","type":["null","T"]},{"name":"xs","type":{"type":"array","items":"int"}}`,
			mk: func(d int) any {
				cur := &darkPrimArr{Xs: []int32{1}}
				for range d {
					cur = &darkPrimArr{Next: cur, Xs: []int32{1}}
				}
				return *cur
			},
		},
	}

	for _, sh := range shapes {
		for _, shift := range []int{0, 1} {
			t.Run(fmt.Sprintf("%s/shift=%d", sh.name, shift), func(t *testing.T) {
				t.Parallel()
				inner := fmt.Sprintf(`{"type":"record","name":"T","fields":[%s]}`, sh.body)
				schema := inner
				mk := sh.mk
				if shift == 1 {
					schema = fmt.Sprintf(`{"type":"record","name":"W","fields":[{"name":"o","type":%s}]}`, inner)
					inner := sh.mk
					mk = func(d int) any { return map[string]any{"o": inner(d)} }
				}
				s, err := avro.Parse(schema)
				if err != nil {
					t.Fatalf("parse: %v", err)
				}

				// Shallow: the same shape must work, so the deep failure is
				// the limit and not the shape.
				if _, err := s.Encode(mk(shallow)); err != nil {
					t.Fatalf("shallow encode: %v", err)
				}
				if _, err := s.EncodeJSON(mk(shallow)); err != nil {
					t.Fatalf("shallow encode json: %v", err)
				}

				// Deep: refused, and refused by the recursion limit.
				if _, err := s.Encode(mk(deep)); err == nil {
					t.Fatal("deep binary encode accepted")
				} else if !strings.Contains(err.Error(), "recursion limit exceeded") {
					t.Fatalf("deep binary encode: want recursion limit, got %v", err)
				}
				if _, err := s.EncodeJSON(mk(deep)); err == nil {
					t.Fatal("deep JSON encode accepted")
				} else if !strings.Contains(err.Error(), "recursion limit exceeded") {
					t.Fatalf("deep JSON encode: want recursion limit, got %v", err)
				}

				// The boundary: Encode and EncodeJSON accept the same deepest
				// value, and each wire decodes what it encoded there. lo is
				// the deepest nesting Encode accepts.
				lo, hi := shallow, deep
				for hi-lo > 1 {
					mid := (lo + hi) / 2
					if _, err := s.Encode(mk(mid)); err == nil {
						lo = mid
					} else {
						hi = mid
					}
				}
				if at, past := sh.levels(lo)+shift, sh.levels(lo+1)+shift; at > maxDepth || past <= maxDepth {
					t.Fatalf("Encode accepts depth %d, %d levels, and refuses %d levels; want it to accept the most levels up to %d", lo, at, past, maxDepth)
				}
				bin, err := s.Encode(mk(lo))
				if err != nil {
					t.Fatalf("encode at the boundary %d: %v", lo, err)
				}
				js, err := s.EncodeJSON(mk(lo))
				if err != nil {
					t.Fatalf("Encode accepts %d levels and EncodeJSON refuses them: %v", lo, err)
				}
				if _, err := s.EncodeJSON(mk(lo + 1)); err == nil {
					t.Fatalf("EncodeJSON accepts %d levels and Encode refuses them", lo+1)
				} else if !strings.Contains(err.Error(), "recursion limit exceeded") {
					t.Fatalf("EncodeJSON past the boundary: want recursion limit, got %v", err)
				}
				var fromBin, fromJSON any
				if _, err := s.Decode(bin, &fromBin); err != nil {
					t.Fatalf("Decode refuses the %d levels Encode wrote: %v", lo, err)
				}
				if err := s.DecodeJSON(js, &fromJSON); err != nil {
					t.Fatalf("DecodeJSON refuses the %d levels EncodeJSON wrote: %v", lo, err)
				}
				if sh.json != nil {
					// Hand-built text stops where EncodeJSON stops.
					text := func(d int) []byte {
						if shift == 1 {
							return []byte(`{"o":` + sh.json(d) + `}`)
						}
						return []byte(sh.json(d))
					}
					var atLimit, pastLimit any
					if err := s.DecodeJSON(text(lo), &atLimit); err != nil {
						t.Fatalf("DecodeJSON refuses hand-built text of %d levels, which EncodeJSON accepts: %v", lo, err)
					}
					if err := s.DecodeJSON(text(lo+1), &pastLimit); err == nil {
						t.Fatalf("DecodeJSON accepts hand-built text of %d levels, which EncodeJSON refuses", lo+1)
					} else if !strings.Contains(err.Error(), "recursion limit exceeded") {
						t.Fatalf("DecodeJSON past the boundary: want recursion limit, got %v", err)
					}
				}

				if sh.wire == nil {
					return
				}
				// The hand-built wire stops where Encode stops.
				var atLimit, pastLimit any
				if _, err := s.Decode(sh.wire(lo), &atLimit); err != nil {
					t.Fatalf("Decode refuses a hand-built wire of %d levels, which Encode accepts: %v", lo, err)
				}
				if _, err := s.Decode(sh.wire(lo+1), &pastLimit); err == nil {
					t.Fatalf("Decode accepts a hand-built wire of %d levels, which Encode refuses", lo+1)
				}
				wire := sh.wire(deep)
				targets := []struct {
					name string
					mk   func() any
				}{
					{"any", func() any { return new(any) }},
					{"map", func() any { return &map[string]any{} }},
				}
				if sh.mkTarget != nil {
					targets = append(targets, struct {
						name string
						mk   func() any
					}{"struct", func() any { return sh.mkTarget(shift) }})
				}
				for _, target := range targets {
					out := target.mk()
					if _, err := s.Decode(wire, out); err == nil {
						t.Fatalf("deep decode into %s accepted", target.name)
					} else if !strings.Contains(err.Error(), "recursion limit exceeded") {
						t.Fatalf("deep decode into %s: want recursion limit, got %v", target.name, err)
					}
				}

				if sh.wwire == nil {
					return
				}
				// The skip path: a writer with one extra trailing field makes
				// the resolved reader skip through the same depth.
				winner := fmt.Sprintf(`{"type":"record","name":"T","fields":[%s,{"name":"extra","type":"int"}]}`, sh.body)
				wschema := winner
				if shift == 1 {
					wschema = fmt.Sprintf(`{"type":"record","name":"W","fields":[{"name":"o","type":%s}]}`, winner)
				}
				ws, err := avro.Parse(wschema)
				if err != nil {
					t.Fatalf("parse writer: %v", err)
				}
				res, err := avro.Resolve(ws, s)
				if err != nil {
					t.Fatalf("resolve: %v", err)
				}
				var skipped any
				if _, err := res.Decode(sh.wwire(deep), &skipped); err == nil {
					t.Fatal("deep resolved decode accepted")
				} else if !strings.Contains(err.Error(), "recursion limit exceeded") {
					t.Fatalf("deep resolved decode: want recursion limit, got %v", err)
				}
			})
		}
	}
}

// ---------------------------------------------------------------------------
// The strict JSON skipper on malformed tails.
//
// We skip unknown fields in Avro JSON with a strict scanner rather than a
// permissive one, so every malformed continuation has to be an error. Oracle:
// encoding/json's own json.Valid. An input the stdlib calls invalid must not
// decode here either.
// ---------------------------------------------------------------------------

func TestMatrix_StrictJSONSkipperRejectsMalformedSkippedValues(t *testing.T) {
	t.Parallel()

	skipped := []struct {
		name string
		body string
	}{
		{"unterminated-array", `[1`},
		{"unterminated-array-after-comma", `[1,`},
		{"unterminated-object", `{"a`},
		{"unterminated-object-value", `{"a":1`},
		{"bad-object-separator", `{"a":1 2}`},
		{"bad-object-key", `{a:1}`},
		{"missing-colon", `{"a" 1}`},
		{"bad-string-escape", `"a\q"`},
		{"nested-unterminated", `[[{"a":[1`},
		{"well-formed-array", `[1,2]`},
		{"well-formed-object", `{"a":{"b":[1,2]}}`},
	}

	s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[{"name":"keep","type":"int"}]}`)
	// Closing axis: a malformed value followed by the record's own '}' is a
	// different scanner state than the same value truncated at EOF. The first
	// has a byte to reject, the second has none.
	for _, closing := range []struct {
		name string
		tail string
	}{{"closed", "}"}, {"truncated", ""}} {
		for _, c := range skipped {
			t.Run(c.name+"/"+closing.name, func(t *testing.T) {
				t.Parallel()
				in := `{"keep":1,"extra":` + c.body + closing.tail
				wantOK := json.Valid([]byte(in))
				var out map[string]any
				err := s.DecodeJSON([]byte(in), &out)
				if wantOK != (err == nil) {
					t.Fatalf("json.Valid=%v but DecodeJSON err=%v for %s", wantOK, err, in)
				}
				if wantOK && out["keep"] != int32(1) {
					t.Fatalf("kept field lost: %#v", out)
				}
			})
		}
	}
}

// ---------------------------------------------------------------------------
// Enum carriers, both wires.
//
// The enum encoders dispatch on the Go carrier. The builtin string takes a
// fast path, a text-marshaling type takes the name path, a *named* string
// type with no text method takes the generic string path, and an integer
// takes the ordinal path. The two wires implement this separately, so the
// cell crosses (carrier) x (wire) and requires the same accept/reject verdict
// from both.
// ---------------------------------------------------------------------------

type darkNamedEnum string

type darkTextEnum struct{ S string }

func (e darkTextEnum) MarshalText() ([]byte, error) { return []byte(e.S), nil }

func TestMatrix_EnumCarrierAcceptanceAgreesAcrossWires(t *testing.T) {
	t.Parallel()

	s := avrotest.MustParse(t, `{"type":"enum","name":"E","symbols":["RED","BLUE"]}`)
	cells := []struct {
		name    string
		v       any
		wantOK  bool
		wantSym string
	}{
		{"builtin-string-member", "RED", true, "RED"},
		{"builtin-string-nonmember", "PINK", false, ""},
		{"named-string-member", darkNamedEnum("BLUE"), true, "BLUE"},
		{"named-string-nonmember", darkNamedEnum("PINK"), false, ""},
		{"text-marshaler-member", darkTextEnum{"RED"}, true, "RED"},
		{"text-marshaler-nonmember", darkTextEnum{"PINK"}, false, ""},
		{"ordinal-in-range", int32(1), true, "BLUE"},
		{"ordinal-out-of-range", int32(9), false, ""},
		{"json-number-carrier", json.Number("0"), false, ""},
	}
	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			bin, binErr := s.Encode(c.v)
			jsn, jsnErr := s.EncodeJSON(c.v)
			if (binErr == nil) != (jsnErr == nil) {
				t.Fatalf("wire disagreement: binary err=%v, json err=%v", binErr, jsnErr)
			}
			if c.wantOK != (binErr == nil) {
				t.Fatalf("want ok=%v, got binary err=%v", c.wantOK, binErr)
			}
			if !c.wantOK {
				return
			}
			var sym string
			avrotest.MustDecode(t, s, bin, &sym)
			if sym != c.wantSym {
				t.Fatalf("binary decoded %q, want %q", sym, c.wantSym)
			}
			if got := string(jsn); got != `"`+c.wantSym+`"` {
				t.Fatalf("json encoded %s, want %q", got, c.wantSym)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Records carried by a map whose key type is not plain string.
//
// map[string]any has a fast path. Every other string-*kind* key type takes
// the generic map arm, on both wires. json.Number is a string-kind type whose
// values must remain valid number literals. A record field name that is not
// one has to be refused rather than silently written.
// ---------------------------------------------------------------------------

type darkMapKey string

func TestMatrix_RecordFromNonCanonicalMapCarrier(t *testing.T) {
	t.Parallel()

	s, err := avro.Parse(`{"type":"record","name":"R","fields":[{"name":"f","type":"string"}]}`)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	// A field name that *is* a valid JSON number literal needs a relaxed name
	// validator, because the Avro grammar forbids a leading digit. That is
	// exactly the shape a json.Number-keyed carrier can actually round-trip.
	numeric, err := avro.Parse(`{"type":"record","name":"R","fields":[{"name":"12","type":"string"}]}`,
		avro.WithLaxNames(nil))
	if err != nil {
		t.Fatalf("parse numeric-named: %v", err)
	}

	cells := []struct {
		name   string
		schema *avro.Schema
		v      any
		wantOK bool
	}{
		{"named-string-key-good-value", s, map[darkMapKey]any{"f": "hi"}, true},
		{"named-string-key-bad-value", s, map[darkMapKey]any{"f": 3}, false},
		{"plain-map-typed-value", s, map[string]string{"f": "hi"}, true},
		{"plain-map-bad-typed-value", s, map[string]int{"f": 3}, false},
		{"json-number-key-nonnumeric-field", s, map[json.Number]any{json.Number("f"): "hi"}, false},
		{"json-number-key-numeric-field", numeric, map[json.Number]any{json.Number("12"): "hi"}, true},
	}
	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			_, binErr := c.schema.Encode(c.v)
			_, jsnErr := c.schema.EncodeJSON(c.v)
			if (binErr == nil) != (jsnErr == nil) {
				t.Fatalf("wire disagreement: binary err=%v, json err=%v", binErr, jsnErr)
			}
			if c.wantOK != (binErr == nil) {
				t.Fatalf("want ok=%v, got %v", c.wantOK, binErr)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Resolved JSON decode: we transform the writer-shaped JSON through the
// writer's own binary form before the resolving decode. A writer JSON the
// writer schema rejects therefore has to fail there rather than
// half-transform.
// ---------------------------------------------------------------------------

func TestMatrix_ResolvedJSONDecodeRejectsBadWriterJSON(t *testing.T) {
	t.Parallel()

	ws, err := avro.Parse(`{"type":"record","name":"R","fields":[{"name":"a","type":"int"},{"name":"b","type":"string"}]}`)
	if err != nil {
		t.Fatalf("parse writer: %v", err)
	}
	rs, err := avro.Parse(`{"type":"record","name":"R","fields":[{"name":"a","type":"long"}]}`)
	if err != nil {
		t.Fatalf("parse reader: %v", err)
	}
	res, err := avro.Resolve(ws, rs)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	cells := []struct {
		name   string
		in     string
		wantOK bool
	}{
		{"well-formed", `{"a":1,"b":"x"}`, true},
		{"wrong-type", `{"a":"notanint","b":"x"}`, false},
		{"missing-writer-field", `{"a":1}`, false},
		{"malformed-json", `{"a":1,`, false},
		{"trailing-garbage", `{"a":1,"b":"x"}}`, false},
	}
	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var out map[string]any
			err := res.DecodeJSON([]byte(c.in), &out)
			if c.wantOK != (err == nil) {
				t.Fatalf("want ok=%v, got %v", c.wantOK, err)
			}
			if c.wantOK && out["a"] != int64(1) {
				t.Fatalf("resolved value %#v", out)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Field-level logicalType: where the lift points.
//
// A logicalType written as a *sibling* of "type" on a field object is lifted
// into the type definition. The metadata API reports it on the node the lift
// targets, and keeps the field-level attributes in the field's Props as
// written. Which node the lift targets depends on the field's type shape. A
// bare primitive takes it. A union hands it to the first non-null branch. An
// object takes it unless it already carries one. A union with no non-null
// branch has nowhere to put it. The oracle is the equivalent nested-form
// schema.
// ---------------------------------------------------------------------------

func TestMatrix_FieldLevelLogicalLiftTargetShapes(t *testing.T) {
	t.Parallel()

	const dec = `,"logicalType":"decimal","precision":4,"scale":2`

	cells := []struct {
		name string
		// flat carries the annotation on the *field*; nested is the same
		// schema written the spec-blessed way, and is the oracle.
		flatType, flatExtra string
		nestedType          string
	}{
		{"primitive-target", `"bytes"`, dec,
			`{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}`},
		{"union-first-nonnull-target", `["null","bytes"]`, dec,
			`["null",{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}]`},
		{"object-target", `{"type":"fixed","name":"F","size":8}`, dec,
			`{"type":"fixed","name":"F","size":8,"logicalType":"decimal","precision":4,"scale":2}`},
		{"object-own-logical-wins", `{"type":"bytes","logicalType":"big-decimal"}`, dec,
			`{"type":"bytes","logicalType":"big-decimal"}`},
		{"union-all-null-no-target", `["null"]`, dec, `["null"]`},
		{"union-all-null-uuid-no-target", `["null"]`, `,"logicalType":"uuid"`, `["null"]`},
	}

	rat := new(big.Rat)
	rat.SetString("12/1")

	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			flat, err := avro.Parse(fmt.Sprintf(
				`{"type":"record","name":"R","fields":[{"name":"f","type":%s%s}]}`, c.flatType, c.flatExtra))
			if err != nil {
				t.Fatalf("parse flat: %v", err)
			}
			nested, err := avro.Parse(fmt.Sprintf(
				`{"type":"record","name":"R","fields":[{"name":"f","type":%s}]}`, c.nestedType))
			if err != nil {
				t.Fatalf("parse nested oracle: %v", err)
			}

			// The lift is a wire-path rewrite. The flat form has to behave
			// *exactly* like the nested form it stands in for, including when
			// it rejects.
			gotBin, gotErr := flat.Encode(map[string]any{"f": rat})
			wantBin, wantErr := nested.Encode(map[string]any{"f": rat})
			if (gotErr == nil) != (wantErr == nil) {
				t.Fatalf("binary verdict differs: flat err=%v, nested err=%v", gotErr, wantErr)
			}
			if gotErr == nil && string(gotBin) != string(wantBin) {
				t.Fatalf("binary bytes differ: flat %v, nested %v", gotBin, wantBin)
			}
			gotJSON, gotJErr := flat.EncodeJSON(map[string]any{"f": rat})
			wantJSON, wantJErr := nested.EncodeJSON(map[string]any{"f": rat})
			if (gotJErr == nil) != (wantJErr == nil) {
				t.Fatalf("json verdict differs: flat err=%v, nested err=%v", gotJErr, wantJErr)
			}
			if gotJErr == nil && string(gotJSON) != string(wantJSON) {
				t.Fatalf("json bytes differ: flat %s, nested %s", gotJSON, wantJSON)
			}
			if string(flat.Canonical()) != string(nested.Canonical()) {
				t.Fatalf("canonical differs:\n flat %s\nnested %s", flat.Canonical(), nested.Canonical())
			}

			// The lift target reports the logical type the lift puts there,
			// so it reports what the nested form's node reports, while a
			// field-level annotation stays in the field's Props as written.
			f := flat.Root().Fields[0]
			nf := nested.Root().Fields[0]
			logicals := func(n avro.SchemaNode) []string {
				out := []string{fmt.Sprintf("%s/%d/%d", n.LogicalType, n.Precision, n.Scale)}
				for _, b := range n.Branches {
					out = append(out, fmt.Sprintf("%s/%d/%d", b.LogicalType, b.Precision, b.Scale))
				}
				return out
			}
			if got, want := logicals(f.Type), logicals(nf.Type); !reflect.DeepEqual(got, want) {
				t.Fatalf("metadata type logical/precision/scale = %v, want the nested form's %v", got, want)
			}
			if c.flatExtra != "" {
				if _, ok := f.Props["logicalType"]; !ok {
					t.Fatalf("field-level logicalType left no Props trace: %#v", f.Props)
				}
			}
			// The re-emitted schema still round-trips to the same canonical
			// bytes, so nothing the lift did is lost or doubled.
			out, err := flat.Root().Schema()
			if err != nil {
				t.Fatalf("re-emit: %v", err)
			}
			if string(out.Canonical()) != string(flat.Canonical()) {
				t.Fatalf("re-emitted canonical differs:\n got %s\nwant %s", out.Canonical(), flat.Canonical())
			}
		})
	}
}
