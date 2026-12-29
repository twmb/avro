package avro_test

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/big"
	"math/rand/v2"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/twmb/avro"
	"github.com/twmb/avro/internal/avrotest"
	"github.com/twmb/avro/internal/ocftest"
	"github.com/twmb/avro/ocf"
)

// ---------- matrix_core_test.go ----------

// ---------------------------------------------------------------------------
// Combinatorial matrix: schema fragments x composition contexts x wire paths.
//
// The core invariant is calibration-free: whatever Go form the binary decoder
// produces (a1) is canonical, and every path must agree with it:
//
//	w1 = binEnc(v_in)   a1 = binDec(w1)
//	binEnc(a1)  == w1                      (binary re-encode stability)
//	j1 = jsonEnc(a1)    aj = jsonDec(j1)
//	aj ≈ a1                                (cross-wire value agreement)
//	binEnc(aj)  == w1                      (JSON round-trip lands on same wire)
//	jsonEnc(aj) == j1                      (JSON re-encode stability)
//
// plus, per composed schema:
//	s2 = s.Root().Schema():  fingerprint(s2)==fingerprint(s),
//	    s2-binEnc(a1)==w1, s2-jsonEnc(a1)==j1, s2-binDec(w1)≈a1
//	realResolve(s): resolved binDec(w1) ≈ a1
// ---------------------------------------------------------------------------

// matEqual is reflect.DeepEqual over decoded any-trees, except that a
// *big.Rat compares by value and any NaN equals any NaN. JSON writes every
// NaN as "NaN", so it cannot carry a NaN's payload.
func matEqual(a, b any) bool {
	switch av := a.(type) {
	case nil:
		return b == nil
	case []any:
		bv, ok := b.([]any)
		if !ok || len(av) != len(bv) || (av == nil) != (bv == nil) {
			return false
		}
		for i := range av {
			if !matEqual(av[i], bv[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		bv, ok := b.(map[string]any)
		if !ok || len(av) != len(bv) || (av == nil) != (bv == nil) {
			return false
		}
		for k, v := range av {
			bvv, ok := bv[k]
			if !ok || !matEqual(v, bvv) {
				return false
			}
		}
		return true
	case float64:
		bv, ok := b.(float64)
		return ok && (math.Float64bits(av) == math.Float64bits(bv) || math.IsNaN(av) && math.IsNaN(bv))
	case float32:
		bv, ok := b.(float32)
		return ok && (math.Float32bits(av) == math.Float32bits(bv) || av != av && bv != bv)
	case *big.Rat:
		bv, ok := b.(*big.Rat)
		return ok && av.Cmp(bv) == 0
	case avro.ArrayRecord:
		bv, ok := b.(avro.ArrayRecord)
		if !ok || len(av) != len(bv) || (av == nil) != (bv == nil) {
			return false
		}
		for i := range av {
			if !matEqual(av[i], bv[i]) {
				return false
			}
		}
		return true
	default:
		return reflect.DeepEqual(a, b)
	}
}

// uniq hands out unique name suffixes, so one fragment can appear at several
// positions in one schema without named-type collisions.
type uniq struct{ n int }

func (u *uniq) name(base string) string {
	u.n++
	return fmt.Sprintf("%s_%d", base, u.n)
}

// tokenClass buckets Avro kinds by the JSON token that begins their bare
// (untagged) encoding. That mirrors the documented bare-union dispatch. Unions
// built by contexts only mix class-distinct branches, so the untagged JSON
// round-trip stays information-preserving.
func tokenClass(kind string) string {
	switch kind {
	case "null":
		return "null"
	case "boolean":
		return "bool"
	case "int", "long", "float", "double",
		"date", "time-millis", "time-micros",
		"timestamp-millis", "timestamp-micros", "timestamp-nanos",
		"local-timestamp-millis", "local-timestamp-micros", "local-timestamp-nanos":
		return "digit"
	case "string", "bytes", "fixed", "enum", "uuid", "decimal", "duration", "big-decimal":
		return "string"
	case "array":
		return "array"
	case "record", "map":
		return "object"
	}
	return "other"
}

// frag is one schema fragment plus driving values. Lenient input forms are
// fine: we calibrate the canonical form from the binary decoder.
type frag struct {
	label  string
	kind   string // token-class + null-guard dispatch
	schema func(u *uniq) string
	values []any
}

func prim(label, kind string, values ...any) frag {
	return frag{label: label, kind: kind, schema: func(*uniq) string { return fmt.Sprintf("%q", kind) }, values: values}
}

func mustTime(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		panic(err)
	}
	return t
}

func matFrags() []frag {
	return []frag{
		prim("null", "null", nil),
		prim("boolean", "boolean", true, false),
		prim("int", "int", int32(0), int32(1), int32(-1), int32(math.MaxInt32), int32(math.MinInt32)),
		prim("long", "long", int64(0), int64(-1), int64(math.MaxInt64), int64(math.MinInt64), int64(1<<53+1)),
		prim("float", "float", float32(0), float32(math.Copysign(0, -1)), float32(1.5), float32(math.Inf(1)), float32(math.Inf(-1)), float32(math.NaN()), float32(math.SmallestNonzeroFloat32), float32(math.MaxFloat32)),
		prim("double", "double", float64(0), math.Copysign(0, -1), 1.5, math.Inf(1), math.Inf(-1), math.NaN(), math.SmallestNonzeroFloat64, math.MaxFloat64),
		prim("string", "string", "", "a", "héllo 日本 🎉", "with\nnewline\ttab", "\x00nul", "  ", strings.Repeat("x", 300)),
		prim("bytes", "bytes", []byte{}, []byte{0}, []byte{0xFF, 0x00, 0x7F}, bytes.Repeat([]byte{0xAB}, 64)),
		{label: "enum3", kind: "enum",
			schema: func(u *uniq) string {
				return fmt.Sprintf(`{"type":"enum","name":%q,"symbols":["A","B","C"]}`, u.name("E"))
			},
			values: []any{"A", "C"}},
		{label: "enum1", kind: "enum",
			schema: func(u *uniq) string {
				return fmt.Sprintf(`{"type":"enum","name":%q,"symbols":["Only"]}`, u.name("E1"))
			},
			values: []any{"Only"}},
		{label: "fixed0", kind: "fixed",
			schema: func(u *uniq) string {
				return fmt.Sprintf(`{"type":"fixed","name":%q,"size":0}`, u.name("F0"))
			},
			values: []any{[]byte{}}},
		{label: "fixed1", kind: "fixed",
			schema: func(u *uniq) string {
				return fmt.Sprintf(`{"type":"fixed","name":%q,"size":1}`, u.name("F1"))
			},
			values: []any{[]byte{0x00}, []byte{0xFF}}},
		{label: "fixed16", kind: "fixed",
			schema: func(u *uniq) string {
				return fmt.Sprintf(`{"type":"fixed","name":%q,"size":16}`, u.name("F16"))
			},
			values: []any{bytes.Repeat([]byte{0x5A}, 16)}},
		{label: "uuid-string", kind: "uuid",
			schema: func(*uniq) string { return `{"type":"string","logicalType":"uuid"}` },
			values: []any{"6ba7b810-9dad-11d1-80b4-00c04fd430c8", ""}},
		{label: "uuid-fixed", kind: "uuid",
			schema: func(u *uniq) string {
				return fmt.Sprintf(`{"type":"fixed","name":%q,"size":16,"logicalType":"uuid"}`, u.name("U"))
			},
			values: []any{"6ba7b810-9dad-11d1-80b4-00c04fd430c8"}},
		{label: "date", kind: "date",
			schema: func(*uniq) string { return `{"type":"int","logicalType":"date"}` },
			values: []any{mustTime("2024-01-01T00:00:00Z"), mustTime("1969-07-20T00:00:00Z"), mustTime("1970-01-01T00:00:00Z")}},
		{label: "time-millis", kind: "time-millis",
			schema: func(*uniq) string { return `{"type":"int","logicalType":"time-millis"}` },
			values: []any{time.Duration(0), 3*time.Hour + 7*time.Millisecond}},
		{label: "time-micros", kind: "time-micros",
			schema: func(*uniq) string { return `{"type":"long","logicalType":"time-micros"}` },
			values: []any{time.Duration(0), 23*time.Hour + 59*time.Minute + 5*time.Microsecond}},
		{label: "timestamp-millis", kind: "timestamp-millis",
			schema: func(*uniq) string { return `{"type":"long","logicalType":"timestamp-millis"}` },
			values: []any{mustTime("2024-06-01T12:34:56.789Z"), mustTime("1955-11-05T06:15:00Z")}},
		{label: "timestamp-micros", kind: "timestamp-micros",
			schema: func(*uniq) string { return `{"type":"long","logicalType":"timestamp-micros"}` },
			values: []any{mustTime("2024-06-01T12:34:56.789012Z")}},
		{label: "timestamp-nanos", kind: "timestamp-nanos",
			schema: func(*uniq) string { return `{"type":"long","logicalType":"timestamp-nanos"}` },
			values: []any{mustTime("2024-06-01T12:34:56.789012345Z")}},
		{label: "local-ts-millis", kind: "local-timestamp-millis",
			schema: func(*uniq) string { return `{"type":"long","logicalType":"local-timestamp-millis"}` },
			values: []any{mustTime("2024-06-01T12:34:56.789Z")}},
		{label: "decimal-bytes", kind: "decimal",
			schema: func(*uniq) string {
				return `{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}`
			},
			values: []any{big.NewRat(12345, 100), big.NewRat(-1, 4), big.NewRat(0, 1)}},
		{label: "decimal-fixed", kind: "decimal",
			schema: func(u *uniq) string {
				return fmt.Sprintf(`{"type":"fixed","name":%q,"size":8,"logicalType":"decimal","precision":10,"scale":2}`, u.name("DF"))
			},
			values: []any{big.NewRat(99999, 100), big.NewRat(-12345, 100)}},
		{label: "duration", kind: "duration",
			schema: func(u *uniq) string {
				return fmt.Sprintf(`{"type":"fixed","name":%q,"size":12,"logicalType":"duration"}`, u.name("DUR"))
			},
			values: []any{avro.Duration{Months: 1, Days: 2, Milliseconds: 3}, avro.Duration{}}},
		{label: "big-decimal", kind: "big-decimal",
			schema: func(*uniq) string { return `{"type":"bytes","logicalType":"big-decimal"}` },
			values: []any{big.NewRat(314159, 100000), big.NewRat(-7, 8)}},
		{label: "rec2", kind: "record",
			schema: func(u *uniq) string {
				return fmt.Sprintf(`{"type":"record","name":%q,"fields":[{"name":"x","type":"int"},{"name":"y","type":"string"}]}`, u.name("Rec"))
			},
			values: []any{map[string]any{"x": int32(7), "y": "v"}, map[string]any{"x": int32(-3), "y": ""}}},
		{label: "rec0", kind: "record",
			schema: func(u *uniq) string {
				return fmt.Sprintf(`{"type":"record","name":%q,"fields":[]}`, u.name("Empty"))
			},
			values: []any{map[string]any{}}},
		{label: "arr-int", kind: "array",
			schema: func(*uniq) string { return `{"type":"array","items":"int"}` },
			values: []any{[]any{}, []any{int32(1), int32(2), int32(3)}}},
		{label: "map-str", kind: "map",
			schema: func(*uniq) string { return `{"type":"map","values":"string"}` },
			values: []any{map[string]any{}, map[string]any{"": "e"}, map[string]any{"k": "v"}}},
	}
}

// ctx composes a fragment into a larger schema. wrap/unwrapKind describe the
// value transformation; skip filters fragment kinds the context cannot hold.
type ctx struct {
	label  string
	skip   func(kind string) bool
	schema func(inner, kind string, u *uniq) string
	wrap   func(v any) any
}

func matCtxs() []ctx {
	// pad returns a union-padding branch whose bare-JSON token class differs
	// from the fragment's. Untagged round-trips then stay
	// information-preserving, under the documented first-token-class-match
	// dispatch.
	pad := func(kind string) string {
		switch tokenClass(kind) {
		case "digit":
			return `"string"`
		default:
			return `"long"`
		}
	}
	return []ctx{
		{label: "top",
			schema: func(in, _ string, _ *uniq) string { return in },
			wrap:   func(v any) any { return v }},
		{label: "field",
			schema: func(in, kind string, u *uniq) string {
				return fmt.Sprintf(`{"type":"record","name":%q,"fields":[{"name":"f","type":%s}]}`, u.name("W"), in)
			},
			wrap: func(v any) any { return map[string]any{"f": v} }},
		{label: "field-mid",
			schema: func(in, kind string, u *uniq) string {
				return fmt.Sprintf(`{"type":"record","name":%q,"fields":[{"name":"a","type":"int"},{"name":"f","type":%s},{"name":"z","type":"string"}]}`, u.name("W"), in)
			},
			wrap: func(v any) any { return map[string]any{"a": int32(1), "f": v, "z": "zz"} }},
		{label: "field-deep3",
			schema: func(in, kind string, u *uniq) string {
				inner := fmt.Sprintf(`{"type":"record","name":%q,"fields":[{"name":"f","type":%s}]}`, u.name("D3"), in)
				mid := fmt.Sprintf(`{"type":"record","name":%q,"fields":[{"name":"m","type":%s},{"name":"n","type":"long"}]}`, u.name("D2"), inner)
				return fmt.Sprintf(`{"type":"record","name":%q,"fields":[{"name":"o","type":%s}]}`, u.name("D1"), mid)
			},
			wrap: func(v any) any {
				return map[string]any{"o": map[string]any{"m": map[string]any{"f": v}, "n": int64(9)}}
			}},
		{label: "array",
			schema: func(in, kind string, u *uniq) string { return fmt.Sprintf(`{"type":"array","items":%s}`, in) },
			wrap:   func(v any) any { return []any{v, v} }},
		{label: "array-of-array",
			schema: func(in, kind string, u *uniq) string {
				return fmt.Sprintf(`{"type":"array","items":{"type":"array","items":%s}}`, in)
			},
			wrap: func(v any) any { return []any{[]any{v}, []any{}, []any{v, v}} }},
		{label: "map",
			schema: func(in, kind string, u *uniq) string { return fmt.Sprintf(`{"type":"map","values":%s}`, in) },
			wrap:   func(v any) any { return map[string]any{"k1": v} }},
		{label: "map-of-array",
			schema: func(in, kind string, u *uniq) string {
				return fmt.Sprintf(`{"type":"map","values":{"type":"array","items":%s}}`, in)
			},
			wrap: func(v any) any { return map[string]any{"k": []any{v}} }},
		{label: "nullfirst-union",
			skip: func(k string) bool { return k == "null" },
			schema: func(in, kind string, u *uniq) string {
				return fmt.Sprintf(`["null",%s]`, in)
			},
			wrap: func(v any) any { return v }},
		{label: "nullsecond-union",
			skip: func(k string) bool { return k == "null" },
			schema: func(in, kind string, u *uniq) string {
				return fmt.Sprintf(`[%s,"null"]`, in)
			},
			wrap: func(v any) any { return v }},
		{label: "multibranch-union",
			skip: func(k string) bool { return k == "null" || k == "boolean" },
			schema: func(in, kind string, u *uniq) string {
				return fmt.Sprintf(`["null","boolean",%s,%s]`, in, pad(kind))
			},
			wrap: func(v any) any { return v }},
		{label: "array-of-nullunion",
			skip: func(k string) bool { return k == "null" },
			schema: func(in, kind string, u *uniq) string {
				return fmt.Sprintf(`{"type":"array","items":["null",%s]}`, in)
			},
			wrap: func(v any) any { return []any{v, nil, v} }},
		{label: "map-of-nullunion",
			skip: func(k string) bool { return k == "null" },
			schema: func(in, kind string, u *uniq) string {
				return fmt.Sprintf(`{"type":"map","values":["null",%s]}`, in)
			},
			wrap: func(v any) any { return map[string]any{"a": v} }},
		{label: "field-nullunion",
			skip: func(k string) bool { return k == "null" },
			schema: func(in, kind string, u *uniq) string {
				return fmt.Sprintf(`{"type":"record","name":%q,"fields":[{"name":"u","type":["null",%s]}]}`, u.name("WU"), in)
			},
			wrap: func(v any) any { return map[string]any{"u": v} }},
	}
}

// uniq handles pad fragments whose schema text embeds the fragment twice or
// more. The pad helper itself lives in matCtxs.

// runCore runs the calibration-free six-step core plus the rebuild and
// resolved-decode axes for one composed (schema, value).
func runCore(t *testing.T, schemaJSON string, vin any, opts ...avro.Opt) {
	t.Helper()
	s, err := avro.Parse(schemaJSON)
	if err != nil {
		t.Fatalf("Parse: %v\nschema: %s", err, schemaJSON)
	}
	// Encoding must leave vin as it was. The steps below compare a1 with
	// what they decode, so they catch an encode that changes a1.
	vinSnap := paritySnap(reflect.ValueOf(vin))
	w1, err := s.AppendEncode(nil, vin, opts...)
	if err != nil {
		t.Fatalf("binEnc(vin): %v\nschema: %s\nvin: %#v", err, schemaJSON, vin)
	}
	if after := paritySnap(reflect.ValueOf(vin)); after != vinSnap {
		t.Fatalf("encoding changed vin:\nbefore: %s\nafter:  %s\nschema: %s", vinSnap, after, schemaJSON)
	}
	var a1 any
	rest, err := s.Decode(w1, &a1, opts...)
	if err != nil || len(rest) != 0 {
		t.Fatalf("binDec: err=%v rest=%d\nschema: %s", err, len(rest), schemaJSON)
	}
	w2, err := s.AppendEncode(nil, a1, opts...)
	if err != nil {
		t.Fatalf("binEnc(a1): %v\nschema: %s\na1: %#v", err, schemaJSON, a1)
	}
	if !bytes.Equal(w2, w1) {
		t.Fatalf("binary re-encode unstable:\n w1=%x\n w2=%x\nschema: %s\na1: %#v", w1, w2, schemaJSON, a1)
	}
	j1, err := s.AppendEncodeJSON(nil, a1, opts...)
	if err != nil {
		t.Fatalf("jsonEnc(a1): %v\nschema: %s\na1: %#v", err, schemaJSON, a1)
	}
	var aj any
	if err := s.DecodeJSON(j1, &aj, opts...); err != nil {
		t.Fatalf("jsonDec: %v\nschema: %s\nj1: %s", err, schemaJSON, j1)
	}
	if !matEqual(aj, a1) {
		t.Fatalf("cross-wire value disagreement:\n bin=%#v\njson=%#v\nschema: %s\nj1: %s", a1, aj, schemaJSON, j1)
	}
	wj, err := s.AppendEncode(nil, aj, opts...)
	if err != nil {
		t.Fatalf("binEnc(aj): %v\nschema: %s\naj: %#v", err, schemaJSON, aj)
	}
	if !bytes.Equal(wj, w1) {
		t.Fatalf("JSON round-trip lands on different wire:\n w1=%x\n wj=%x\nschema: %s", w1, wj, schemaJSON)
	}
	j2, err := s.AppendEncodeJSON(nil, aj, opts...)
	if err != nil {
		t.Fatalf("jsonEnc(aj): %v", err)
	}
	if !bytes.Equal(j2, j1) {
		t.Fatalf("JSON re-encode unstable:\n j1=%s\n j2=%s\nschema: %s", j1, j2, schemaJSON)
	}

	// Metadata rebuild: Root().Schema() must fingerprint-match and must produce
	// byte-identical wires in both formats.
	root := s.Root()
	if root.Type == "record" {
		runCoreArrayRecord(t, s, schemaJSON, w1, j1, len(root.Fields), opts)
	}
	s2, err := root.Schema()
	if err != nil {
		t.Fatalf("Root().Schema(): %v\nschema: %s", err, schemaJSON)
	}
	if !bytes.Equal(s.Fingerprint(avro.NewRabin()), s2.Fingerprint(avro.NewRabin())) {
		t.Fatalf("rebuild fingerprint mismatch:\norig:    %s\nrebuilt: %s", schemaJSON, s2.String())
	}
	w3, err := s2.AppendEncode(nil, a1, opts...)
	if err != nil || !bytes.Equal(w3, w1) {
		t.Fatalf("rebuilt-schema binary differs: err=%v\n w1=%x\n w3=%x\nschema: %s", err, w1, w3, schemaJSON)
	}
	j3, err := s2.AppendEncodeJSON(nil, a1, opts...)
	if err != nil || !bytes.Equal(j3, j1) {
		t.Fatalf("rebuilt-schema JSON differs: err=%v\n j1=%s\n j3=%s", err, j1, j3)
	}
	var a3 any
	if _, err := s2.Decode(w1, &a3, opts...); err != nil || !matEqual(a3, a1) {
		t.Fatalf("rebuilt-schema decode differs: err=%v\n a1=%#v\n a3=%#v", err, a1, a3)
	}

	// Parse(String()) idempotence: the stored schema text re-parses to a
	// schema with the identical fingerprint and wire output.
	sStr, err := avro.Parse(s.String())
	if err != nil {
		t.Fatalf("Parse(String()): %v\nschema: %s", err, s.String())
	}
	if !bytes.Equal(sStr.Fingerprint(avro.NewRabin()), s.Fingerprint(avro.NewRabin())) {
		t.Fatalf("Parse(String()) fingerprint differs\nschema: %s", schemaJSON)
	}
	wStr, err := sStr.AppendEncode(nil, a1, opts...)
	if err != nil || !bytes.Equal(wStr, w1) {
		t.Fatalf("Parse(String()) wire differs: err=%v", err)
	}

	// Append semantics: encoding onto a non-empty dst appends exactly the
	// same bytes after the prefix, and leaves the prefix untouched.
	prefix := []byte{0xDE, 0xAD, 0xBE, 0xEF}
	wPre, err := s.AppendEncode(append([]byte{}, prefix...), a1, opts...)
	if err != nil || !bytes.HasPrefix(wPre, prefix) || !bytes.Equal(wPre[len(prefix):], w1) {
		t.Fatalf("append-to-prefix violated: err=%v\n got=%x\nwant=%x%x", err, wPre, prefix, w1)
	}

	// Concatenated stream: three values back-to-back decode sequentially,
	// each consuming exactly its own bytes.
	stream := append(append(append([]byte{}, w1...), w1...), w1...)
	rem := stream
	for k := 0; k < 3; k++ {
		var av any
		rem, err = s.Decode(rem, &av, opts...)
		if err != nil || !matEqual(av, a1) {
			t.Fatalf("stream decode #%d: err=%v", k, err)
		}
	}
	if len(rem) != 0 {
		t.Fatalf("stream left %d bytes", len(rem))
	}

	// Single Object Encoding: the framed message round-trips the same
	// canonical value through the same schema.
	soe, err := s.AppendSingleObject(nil, a1, opts...)
	if err != nil {
		t.Fatalf("AppendSingleObject: %v\nschema: %s", err, schemaJSON)
	}
	var aSoe any
	soeRest, err := s.DecodeSingleObject(soe, &aSoe, opts...)
	if err != nil || len(soeRest) != 0 || !matEqual(aSoe, a1) {
		t.Fatalf("SOE round-trip differs: err=%v rest=%d\n a1=%#v\nsoe=%#v\nschema: %s", err, len(soeRest), a1, aSoe, schemaJSON)
	}

	// The resolved decoders read the same wire to the same value.
	var ar any
	if _, err := realResolve(t, schemaJSON).Decode(w1, &ar, opts...); err != nil || !matEqual(ar, a1) {
		t.Fatalf("resolved decode differs: err=%v\n a1=%#v\n ar=%#v\nschema: %s", err, a1, ar, schemaJSON)
	}
}

// TestMatrix_FragmentsByContext (fragment × context × value through runCore)
// was reconciled into the axis-complete generator. TestMatrix_Generative in
// matrix_generative_test.go runs the identical runCore battery over a gtypes
// table. That table is a strict superset of matFrags (every primitive, every
// logical, container) crossed with these same matCtxs. It also drives the
// boundary-value axis, an independent wire oracle, and the metadata-API
// agreement that this loop omitted. We keep matFrags/matCtxs/runCore here as
// the shared generative tables the broader matrix suite (and the generator)
// consume.

// runCoreArrayRecord is runCore's positional half, for a schema whose root is
// a record: the canonical wires decode into an ArrayRecord, on both formats
// to the same value, and that value encodes back to the same wires. So an
// ArrayRecord is the same record as a map of the same values, for every
// field type runCore composes.
func runCoreArrayRecord(t *testing.T, s *avro.Schema, schemaJSON string, w1, j1 []byte, fields int, opts []avro.Opt) {
	t.Helper()
	var row avro.ArrayRecord
	rest, err := s.Decode(w1, &row, opts...)
	if err != nil || len(rest) != 0 {
		t.Fatalf("binDec into ArrayRecord: err=%v rest=%d\nschema: %s", err, len(rest), schemaJSON)
	}
	if len(row) != fields {
		t.Fatalf("ArrayRecord has %d values for %d fields\nschema: %s", len(row), fields, schemaJSON)
	}
	wr, err := s.AppendEncode(nil, row, opts...)
	if err != nil || !bytes.Equal(wr, w1) {
		t.Fatalf("ArrayRecord re-encode differs: err=%v\n w1=%x\n wr=%x\nschema: %s\nrow: %#v", err, w1, wr, schemaJSON, row)
	}
	var rowJ avro.ArrayRecord
	if err := s.DecodeJSON(j1, &rowJ, opts...); err != nil {
		t.Fatalf("jsonDec into ArrayRecord: %v\nschema: %s\nj1: %s", err, schemaJSON, j1)
	}
	if !matEqual(rowJ, row) {
		t.Fatalf("ArrayRecord cross-wire value disagreement:\n bin=%#v\njson=%#v\nschema: %s", row, rowJ, schemaJSON)
	}
	wj, err := s.AppendEncode(nil, rowJ, opts...)
	if err != nil || !bytes.Equal(wj, w1) {
		t.Fatalf("ArrayRecord JSON round-trip lands on a different wire: err=%v\n w1=%x\n wj=%x\nschema: %s", err, w1, wj, schemaJSON)
	}
	// The row decoded again into itself reuses its backing array and gives
	// the same value, with no slot left over from the first decode.
	var first *any
	if fields > 0 {
		first = &row[0]
	}
	if _, err := s.Decode(w1, &row, opts...); err != nil || !matEqual(row, rowJ) {
		t.Fatalf("ArrayRecord decode into a used row: err=%v\n got=%#v\nwant=%#v\nschema: %s", err, row, rowJ, schemaJSON)
	}
	if fields > 0 && first != &row[0] {
		t.Fatalf("ArrayRecord decode into a row with room made a new backing array\nschema: %s", schemaJSON)
	}
}

// arRuleHolder holds an ArrayRecord in a struct field, and an any after it.
type arRuleHolder struct {
	R     avro.ArrayRecord `avro:"r"`
	After any              `avro:"after"`
}

// TestMatrix_ArrayRecordRules pins what is ArrayRecord's own: where we refuse
// it, that a union takes it as it takes a map, that each of its values
// decodes as any other any, and that nil is null while empty is a record.
// That an ArrayRecord is the same record as a map of the same values is
// runCoreArrayRecord's, for every field type the matrices compose, and an
// ArrayRecord behind pointers and inside other values is
// TestMatrix_GenerativePointerIndirection's. Neither has a place for a
// refusal or for a second record branch, which is why these are their own
// test.
func TestMatrix_ArrayRecordRules(t *testing.T) {
	const (
		r1    = `{"type":"record","name":"R1","fields":[{"name":"a","type":"long"},{"name":"b","type":"string"}]}`
		r2    = `{"type":"record","name":"R2","fields":[{"name":"x","type":"long"},{"name":"y","type":"string"}]}`
		longs = `{"type":"array","items":"long"}`
		// The row {long, string} fits R1 and R2, and not R3 or E.
		r3 = `{"type":"record","name":"R3","fields":[{"name":"s","type":"string"},{"name":"n","type":"long"}]}`
		e  = `{"type":"record","name":"E","fields":[]}`
		// Every position a record can sit at, under one record.
		nest = `{"type":"record","name":"Out","fields":[{"name":"id","type":"long"},{"name":"in","type":` + r1 + `},` +
			`{"name":"opt","type":["null","R1"]},{"name":"list","type":{"type":"array","items":"R1"}},` +
			`{"name":"byk","type":{"type":"map","values":"R1"}},{"name":"nums","type":` + longs + `}]}`
	)
	holder := func(typ string) string {
		return `{"type":"record","name":"H","fields":[{"name":"r","type":` + typ + `},{"name":"after","type":["null",` + r2 + `],"default":null}]}`
	}
	row := avro.ArrayRecord{int64(1), "x"}
	byName := map[string]any{"a": int64(1), "b": "x"}
	type byStruct struct {
		A int64  `avro:"a"`
		B string `avro:"b"`
	}
	nestByName := map[string]any{"id": int64(7), "in": byName, "opt": byName,
		"list": []any{byName}, "byk": map[string]any{"k": byName}, "nums": []any{int64(9)}}
	nestRow := avro.ArrayRecord{int64(7), row, row, []any{row}, map[string]any{"k": row}, []any{int64(9)}}

	// Encode: same is a value the two wires must match, and errHas, when
	// set, is what both wires must refuse with.
	for _, c := range []struct {
		name, schema string
		v, same      any
		errHas       string
	}{
		{"record", r1, row, byName, ""},
		{"record behind a pointer", r1, &row, byName, ""},
		{"nullable record", `["null",` + r1 + `]`, row, byName, ""},
		{"nil is null", `["null",` + r1 + `]`, avro.ArrayRecord(nil), nil, ""},
		{"nil is null, empty is the record with no fields", `["null",` + e + `]`, avro.ArrayRecord(nil), nil, ""},
		{"empty is the record with no fields", `["null",` + e + `]`, avro.ArrayRecord{}, map[string]any{"E": map[string]any{}}, ""},
		{"record before an array branch", `[` + r1 + `,` + longs + `]`, row, map[string]any{"R1": byName}, ""},
		{"record after an array branch", `[` + longs + `,` + r1 + `]`, row, map[string]any{"R1": byName}, ""},
		{"a []any is still the array branch", `[` + r1 + `,` + longs + `]`, []any{int64(1), int64(2)}, map[string]any{"array": []any{int64(1), int64(2)}}, ""},
		// In a union an ArrayRecord is the first record branch its values
		// fit, in declaration order, as a map whose keys fit two is.
		{"the first of two record branches that fit", `[` + r1 + `,` + r2 + `]`, row, map[string]any{"R1": byName}, ""},
		{"the first of two, the other way round", `[` + r2 + `,` + r1 + `]`, row, map[string]any{"R2": map[string]any{"x": int64(1), "y": "x"}}, ""},
		{"the first of two, behind a pointer", `[` + r1 + `,` + r2 + `]`, &row, map[string]any{"R1": byName}, ""},
		{"a branch its values do not fit is passed over", `[` + r3 + `,` + e + `,` + r1 + `]`, row, map[string]any{"R1": byName}, ""},
		{"a tag picks among record branches", `[` + r1 + `,` + r2 + `]`, map[string]any{"R2": row}, map[string]any{"R2": map[string]any{"x": int64(1), "y": "x"}}, ""},
		{"every position, by position", nest, nestRow, nestByName, ""},
		{"every position, carriers mixed", nest,
			avro.ArrayRecord{int64(7), byName, &byStruct{1, "x"}, []any{byStruct{1, "x"}}, map[string]any{"k": row}, []any{int64(9)}}, nestByName, ""},
		{"struct field", holder(r1), &arRuleHolder{R: row}, map[string]any{"r": byName}, ""},
		{"struct field, struct by value", holder(r1), arRuleHolder{R: row}, map[string]any{"r": byName}, ""},

		{"a []any is not a record", r1, []any{int64(1), "x"}, nil, "with Avro type record"},
		{"one value short", r1, avro.ArrayRecord{int64(1)}, nil, "record has 2 fields, value has 1"},
		{"one value long", r1, avro.ArrayRecord{int64(1), "x", "y"}, nil, "record has 2 fields, value has 3"},
		{"nil against a record with fields", r1, avro.ArrayRecord(nil), nil, "record has 2 fields, value has 0"},
		{"not an array", longs, avro.ArrayRecord{int64(1), int64(2)}, nil, "with Avro type array"},
		{"not an array of records", `{"type":"array","items":` + r1 + `}`, avro.ArrayRecord{row}, nil, "with Avro type array"},
		{"not the array branch", `["null",` + longs + `]`, avro.ArrayRecord{int64(1)}, nil, "with Avro type array"},
		{"no record branch fits", `[` + r3 + `,` + e + `]`, row, nil, "cannot use avro.ArrayRecord with Avro type union"},
		{"struct field, not an array", holder(longs), &arRuleHolder{R: avro.ArrayRecord{int64(1)}}, nil, "with Avro type array"},
		{"struct field, not an array of records", holder(`{"type":"array","items":` + r1 + `}`), &arRuleHolder{R: avro.ArrayRecord{row}}, nil, "with Avro type array"},
		{"struct field by value, not an array of records", holder(`{"type":"array","items":` + r1 + `}`), arRuleHolder{R: avro.ArrayRecord{row}}, nil, "with Avro type array"},
	} {
		t.Run("encode/"+c.name, func(t *testing.T) {
			s := avro.MustParse(c.schema)
			bin, binErr := s.Encode(c.v)
			js, jsErr := s.EncodeJSON(c.v, avro.TaggedUnions())
			if c.errHas != "" {
				for wire, err := range map[string]error{"binary": binErr, "JSON": jsErr} {
					if err == nil || !strings.Contains(err.Error(), c.errHas) {
						t.Errorf("%s: got %v, want an error with %q", wire, err, c.errHas)
					}
				}
				return
			}
			wantBin, err := s.Encode(c.same)
			if err != nil {
				t.Fatalf("control encode: %v", err)
			}
			wantJS, _ := s.EncodeJSON(c.same, avro.TaggedUnions())
			if binErr != nil || !bytes.Equal(bin, wantBin) {
				t.Errorf("binary: got %x err %v, want %x", bin, binErr, wantBin)
			}
			if jsErr != nil || !bytes.Equal(js, wantJS) {
				t.Errorf("JSON: got %s err %v, want %s", js, jsErr, wantJS)
			}
		})
	}

	// Decode, from both wires: the canonical wires of the by-name value.
	both := func(t *testing.T, s *avro.Schema, v any, opts []avro.Opt, check func(wire string, decode func(target any) error)) {
		t.Helper()
		bin, err := s.Encode(v)
		if err != nil {
			t.Fatalf("control encode: %v", err)
		}
		js, err := s.EncodeJSON(v, avro.TaggedUnions())
		if err != nil {
			t.Fatalf("control JSON encode: %v", err)
		}
		check("binary", func(target any) error { _, err := s.Decode(bin, target, opts...); return err })
		check("JSON", func(target any) error { return s.DecodeJSON(js, target, opts...) })
	}
	// Each value of an ArrayRecord is an any, and decodes as any other any
	// does: slot i is what a map target holds under field i's name, with
	// and without union tags. So a nested record is a map[string]any.
	for _, o := range []struct {
		name string
		opts []avro.Opt
	}{{"plain", nil}, {"tagged unions", []avro.Opt{avro.TaggedUnions()}}} {
		t.Run("decode/each value is what an any gets/"+o.name, func(t *testing.T) {
			both(t, avro.MustParse(nest), nestByName, o.opts, func(wire string, decode func(any) error) {
				var got avro.ArrayRecord
				var byKey map[string]any
				if err := decode(&got); err != nil {
					t.Fatalf("%s: %v", wire, err)
				}
				if err := decode(&byKey); err != nil {
					t.Fatalf("%s, map target: %v", wire, err)
				}
				names := []string{"id", "in", "opt", "list", "byk", "nums"}
				if len(got) != len(names) {
					t.Fatalf("%s: %d values for %d fields: %#v", wire, len(got), len(names), got)
				}
				for i, name := range names {
					if !reflect.DeepEqual(got[i], byKey[name]) {
						t.Errorf("%s: value %d is %#v, and a map target holds %#v under %q", wire, i, got[i], byKey[name], name)
					}
				}
				if _, isMap := got[1].(map[string]any); !isMap {
					t.Errorf("%s: the nested record is a %T, want a map[string]any", wire, got[1])
				}
			})
		})
	}
	t.Run("decode/an any target is still a map", func(t *testing.T) {
		both(t, avro.MustParse(nest), nestByName, nil, func(wire string, decode func(any) error) {
			var got any
			if err := decode(&got); err != nil || !matEqual(got, nestByName) {
				t.Errorf("%s: err=%v got=%#v", wire, err, got)
			}
		})
	})
	t.Run("decode/an any beside an ArrayRecord field is still a map", func(t *testing.T) {
		in := map[string]any{"r": byName, "after": map[string]any{"x": int64(2), "y": "z"}}
		both(t, avro.MustParse(holder(r1)), in, nil, func(wire string, decode func(any) error) {
			var got arRuleHolder
			want := arRuleHolder{R: row, After: map[string]any{"x": int64(2), "y": "z"}}
			if err := decode(&got); err != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("%s: err=%v\n got=%#v\nwant=%#v", wire, err, got, want)
			}
		})
	})
	t.Run("decode/not an array target", func(t *testing.T) {
		both(t, avro.MustParse(longs), []any{int64(1)}, nil, func(wire string, decode func(any) error) {
			var got avro.ArrayRecord
			if err := decode(&got); err == nil || !strings.Contains(err.Error(), "with Avro type array") {
				t.Errorf("%s: got %v with %#v, want an array refusal", wire, err, got)
			}
		})
		both(t, avro.MustParse(holder(longs)), map[string]any{"r": []any{int64(1)}}, nil, func(wire string, decode func(any) error) {
			var got arRuleHolder
			if err := decode(&got); err == nil || !strings.Contains(err.Error(), "with Avro type array") {
				t.Errorf("%s, struct field: got %v with %#v, want an array refusal", wire, err, got)
			}
		})
	})
	t.Run("decode/a []any is not a record target", func(t *testing.T) {
		both(t, avro.MustParse(r1), byName, nil, func(wire string, decode func(any) error) {
			var got []any
			if err := decode(&got); err == nil || !strings.Contains(err.Error(), "with Avro type record") {
				t.Errorf("%s: got %v with %#v, want a record refusal", wire, err, got)
			}
		})
	})
	t.Run("decode/a used row is decoded into", func(t *testing.T) {
		// A slot of a used row is an any, so a decode writes through a
		// pointer in the slot and replaces a string.
		s := avro.MustParse(`{"type":"record","name":"U","fields":[{"name":"nums","type":` + longs + `},{"name":"b","type":"string"}]}`)
		both(t, s, map[string]any{"nums": []any{int64(9)}, "b": "x"}, nil, func(wire string, decode func(any) error) {
			kept := &[]int64{42}
			got := avro.ArrayRecord{kept, "old", "extra"}[:2]
			want := avro.ArrayRecord{kept, "x"}
			if err := decode(&got); err != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("%s: err=%v got=%#v want=%#v", wire, err, got, want)
			}
			if len(*kept) != 1 || (*kept)[0] != 9 {
				t.Errorf("%s: the decode did not write through your pointer in the used row: %v", wire, *kept)
			}
			if cap(got) != 3 {
				t.Errorf("%s: a row with room was not reused: cap %d", wire, cap(got))
			}
		})
	})
	t.Run("decode/JSON keys in any order", func(t *testing.T) {
		var got avro.ArrayRecord
		if err := avro.MustParse(r1).DecodeJSON([]byte(`{"b":"x","a":1}`), &got); err != nil || !reflect.DeepEqual(got, row) {
			t.Errorf("err=%v got=%#v want=%#v", err, got, row)
		}
	})
	t.Run("decode/positions follow the reader schema", func(t *testing.T) {
		// The writer has a field the reader drops and lacks one the reader
		// fills from its default, and the reader orders the shared two the
		// other way round. The nested record is a map of the reader's fields.
		writer := avro.MustParse(`{"type":"record","name":"W","fields":[{"name":"a","type":"long"},{"name":"gone","type":"string"},` +
			`{"name":"b","type":"string"},{"name":"in","type":{"type":"record","name":"In","fields":[{"name":"p","type":"long"},{"name":"q","type":"long"}]}}]}`)
		reader := avro.MustParse(`{"type":"record","name":"W","fields":[{"name":"b","type":"string"},{"name":"a","type":"long"},` +
			`{"name":"added","type":"long","default":9},{"name":"in","type":{"type":"record","name":"In","fields":[{"name":"q","type":"long"},{"name":"p","type":"long"}]}}]}`)
		res := avrotest.MustResolve(t, writer, reader)
		in := map[string]any{"a": int64(1), "gone": "g", "b": "x", "in": map[string]any{"p": int64(5), "q": int64(6)}}
		want := avro.ArrayRecord{"x", int64(1), int64(9), map[string]any{"q": int64(6), "p": int64(5)}}
		bin := avrotest.MustAppendEncode(t, writer, nil, in)
		var got avro.ArrayRecord
		if _, err := res.Decode(bin, &got); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("binary: err=%v\n got=%#v\nwant=%#v", err, got, want)
		}
		js := avrotest.MustAppendEncodeJSON(t, writer, nil, in)
		var gotJ avro.ArrayRecord
		if err := res.DecodeJSON(js, &gotJ); err != nil || !reflect.DeepEqual(gotJ, want) {
			t.Errorf("JSON: err=%v\n got=%#v\nwant=%#v", err, gotJ, want)
		}
	})
	t.Run("decode/null is nil and a record with no fields is not", func(t *testing.T) {
		// Whatever was in the target, at the top of a value and in a struct
		// field. The value then encodes back to the bytes it came from.
		type holder struct {
			R avro.ArrayRecord `avro:"r"`
		}
		top := avro.MustParse(`["null",` + e + `]`)
		field := avro.MustParse(`{"type":"record","name":"H","fields":[{"name":"r","type":["null",` + e + `]}]}`)
		starts := map[string]func() avro.ArrayRecord{
			"nil":   func() avro.ArrayRecord { return nil },
			"empty": func() avro.ArrayRecord { return avro.ArrayRecord{} },
			"used":  func() avro.ArrayRecord { return avro.ArrayRecord{"stale"} },
		}
		for _, c := range []struct {
			name    string
			v       any // the union's value, by name
			wantNil bool
		}{{"null", nil, true}, {"record", map[string]any{"E": map[string]any{}}, false}} {
			for start, mk := range starts {
				both(t, top, c.v, nil, func(wire string, decode func(any) error) {
					got := mk()
					if err := decode(&got); err != nil || (got == nil) != c.wantNil || len(got) != 0 {
						t.Errorf("%s, top, %s into %s: err=%v got=%#v, want nil=%v", wire, c.name, start, err, got, c.wantNil)
					}
					back, err := top.Encode(got)
					want, _ := top.Encode(c.v)
					if err != nil || !bytes.Equal(back, want) {
						t.Errorf("%s, top, %s into %s: encodes back to %x err=%v, want %x", wire, c.name, start, back, err, want)
					}
				})
				both(t, field, map[string]any{"r": c.v}, nil, func(wire string, decode func(any) error) {
					got := holder{R: mk()}
					if err := decode(&got); err != nil || (got.R == nil) != c.wantNil || len(got.R) != 0 {
						t.Errorf("%s, field, %s into %s: err=%v got=%#v, want nil=%v", wire, c.name, start, err, got.R, c.wantNil)
					}
					back, err := field.Encode(&got)
					want, _ := field.Encode(map[string]any{"r": c.v})
					if err != nil || !bytes.Equal(back, want) {
						t.Errorf("%s, field, %s into %s: encodes back to %x err=%v, want %x", wire, c.name, start, back, err, want)
					}
				})
			}
		}
	})
	t.Run("SchemaFor has no schema for it", func(t *testing.T) {
		if s, err := avro.SchemaFor[avro.ArrayRecord](); err == nil {
			t.Errorf("SchemaFor[ArrayRecord] = %s, want an error", s)
		}
	})
}

// Two-level composition: a representative outer set around every (fragment ×
// inner context) pair, exploding the nesting combinations.
func TestMatrix_TwoLevelComposition(t *testing.T) {
	t.Parallel()
	frags := matFrags()
	ctxs := matCtxs()
	outers := map[string]bool{
		"field": true, "array": true, "map": true,
		"nullfirst-union": true, "field-nullunion": true, "array-of-nullunion": true,
	}
	unionFamily := map[string]bool{
		"nullfirst-union": true, "nullsecond-union": true, "multibranch-union": true,
		"field-nullunion": false, "array-of-nullunion": false, "map-of-nullunion": false,
	}
	for _, fr := range frags {
		for _, inner := range ctxs {
			if inner.skip != nil && inner.skip(fr.kind) {
				continue
			}
			innerKind := innerCtxKind(inner.label)
			if innerKind == "top" {
				innerKind = fr.kind
			}
			for _, outer := range ctxs {
				if !outers[outer.label] {
					continue
				}
				if outer.skip != nil && outer.skip(innerKind) {
					continue
				}
				// A union-producing inner cannot sit directly inside a
				// union-wrapping outer (unions may not contain unions).
				if innerKind == "union" && (unionFamily[outer.label] ||
					outer.label == "field-nullunion" || outer.label == "array-of-nullunion") {
					continue
				}
				t.Run(fr.label+"/"+inner.label+"/"+outer.label, func(t *testing.T) {
					v := fr.values[0]
					u := &uniq{}
					schema := outer.schema(inner.schema(fr.schema(u), fr.kind, u), innerKind, u)
					vin := outer.wrap(inner.wrap(v))
					runCore(t, schema, vin)
				})
			}
		}
	}
}

// innerCtxKind reports the Avro kind of a context's output schema. The outer
// context's skip filter needs it, since unions cannot directly nest unions.
func innerCtxKind(label string) string {
	switch label {
	case "top":
		return "top" // outer skip sees the fragment's own kind via union guard below
	case "field", "field-mid", "field-deep3", "field-nullunion":
		return "record"
	case "array", "array-of-array", "array-of-nullunion":
		return "array"
	case "map", "map-of-array", "map-of-nullunion":
		return "map"
	default: // the union contexts
		return "union"
	}
}

// ---------- matrix_generative_test.go ----------

// ===========================================================================
// The axis-complete generative codec matrix.
//
// One generator, not hand-cases. The axes are tables, and a new failing cell is
// a generator gap, fixed by extending a table, never by a hand-written round.
// Here we reconcile (consume and extend) the existing generative
// infrastructure: matFrags / matCtxs / runCore / matEqual / uniq, typedFrags /
// typedPositions, customFrags / customPositions, recShapes, and
// resurrectionCells. We add the axes those omit: underlying-validity {valid,
// wrong-kind, wrong-size}, CustomType config {absent, passive, encode-only,
// decode-only, both}, and the boundary values current generators skip {2^53±1,
// MaxInt64/MinInt64, ±Inf, signaling-NaN, empty, large}.
//
// Per generated cell the matrix asserts three things:
//   (a) every codec path (binary-safe, binary-unsafe on an addressable struct,
//       JSON, resolved) plus the []T / map[string]T specializations agree
//       byte-identically within a wire format and value-identically across
//       them. They also match an independent wire oracle where one can be
//       computed. The calibration-free runCore cannot see encode-side
//       canonicalization; the oracle can, e.g. a float32 encoder that quiets
//       a signaling NaN.
//   (b) the wire round-trips through the schema's own reader, natural and
//       resolved.
//   (c) parse-time / metadata-API observations agree with the wire and are
//       deterministic.
// ===========================================================================

// gval is one boundary-classified value for a type. It carries the generic
// (any-tree) form the reflect path consumes, an optional strongly-typed Go
// form for the unsafe/typed path, and an optional independent wire oracle.
// The oracle is the exact Avro binary bytes for the value at top context, and
// we compute it without the code under test.
type gval struct {
	boundary string // normal | 2^53 | maxint | inf | snan | nzero | empty | large | ...
	generic  any    // the form the generic/reflect path encodes
	oracle   []byte // independent top-context wire bytes (nil => no oracle)
	// jsonLossy marks a value whose exact binary wire is provably not
	// representable in Avro JSON text. Every NaN, quiet or signaling and
	// whatever the payload, encodes to the single token "NaN" and decodes
	// back to one canonical quiet NaN (Java convention). The binary path
	// stays bit-exact, and the oracle checks that. The JSON path round-trips
	// only to a value-equal NaN, never the same wire. This is a fact about
	// the format, not an assumption about inputs.
	jsonLossy bool
}

// gtype is one Avro type in its spec-valid placement, enriched with the
// boundary-value axis the legacy frag tables omit.
type gtype struct {
	label  string
	kind   string // ctx.skip + token-class key (same vocabulary as matFrags kinds)
	schema func(u *uniq) string
	values []gval
}

// ---- independent wire-oracle builders (no code-under-test) -----------------

func jsonNum(s string) json.Number { return json.Number(s) }

func leF32(f float32) []byte {
	b := math.Float32bits(f)
	return []byte{byte(b), byte(b >> 8), byte(b >> 16), byte(b >> 24)}
}

func leF64(f float64) []byte {
	b := math.Float64bits(f)
	return []byte{byte(b), byte(b >> 8), byte(b >> 16), byte(b >> 24), byte(b >> 32), byte(b >> 40), byte(b >> 48), byte(b >> 56)}
}

// avroLen prefixes b with its zigzag-varlong length, as a bytes/string wire.
func avroLen(b []byte) []byte { return append(appendZig(nil, int64(len(b))), b...) }

// signaling NaNs: exponent all ones, top mantissa bit clear, a low bit set.
// math.NaN() is quiet (top mantissa bit set). These are a distinct bit pattern
// that a NaN-canonicalizing encoder would silently rewrite.
var (
	sNaN32 = math.Float32frombits(0x7f800001)
	sNaN64 = math.Float64frombits(0x7ff0000000000001)
)

func gtypes() []gtype {
	return []gtype{
		{"null", "null", func(*uniq) string { return `"null"` }, []gval{
			{boundary: "normal", generic: nil, oracle: []byte{}},
		}},
		{"boolean", "boolean", func(*uniq) string { return `"boolean"` }, []gval{
			{boundary: "true", generic: true, oracle: []byte{0x01}},
			{boundary: "false", generic: false, oracle: []byte{0x00}},
		}},
		{"int", "int", func(*uniq) string { return `"int"` }, []gval{
			{boundary: "zero", generic: int32(0), oracle: appendZig(nil, 0)},
			{boundary: "one", generic: int32(1), oracle: appendZig(nil, 1)},
			{boundary: "neg", generic: int32(-1), oracle: appendZig(nil, -1)},
			{boundary: "maxint", generic: int32(math.MaxInt32), oracle: appendZig(nil, math.MaxInt32)},
			{boundary: "minint", generic: int32(math.MinInt32), oracle: appendZig(nil, math.MinInt32)},
		}},
		{"long", "long", func(*uniq) string { return `"long"` }, []gval{
			{boundary: "zero", generic: int64(0), oracle: appendZig(nil, 0)},
			{boundary: "neg", generic: int64(-1), oracle: appendZig(nil, -1)},
			{boundary: "2^53-1", generic: int64(1<<53 - 1), oracle: appendZig(nil, 1<<53-1)},
			{boundary: "2^53", generic: int64(1 << 53), oracle: appendZig(nil, 1<<53)},
			{boundary: "2^53+1", generic: int64(1<<53 + 1), oracle: appendZig(nil, 1<<53+1)},
			{boundary: "maxint", generic: int64(math.MaxInt64), oracle: appendZig(nil, math.MaxInt64)},
			{boundary: "minint", generic: int64(math.MinInt64), oracle: appendZig(nil, math.MinInt64)},
		}},
		{"float", "float", func(*uniq) string { return `"float"` }, []gval{
			{boundary: "zero", generic: float32(0), oracle: leF32(0)},
			{boundary: "nzero", generic: float32(math.Copysign(0, -1)), oracle: leF32(float32(math.Copysign(0, -1)))},
			{boundary: "normal", generic: float32(1.5), oracle: leF32(1.5)},
			{boundary: "inf", generic: float32(math.Inf(1)), oracle: leF32(float32(math.Inf(1)))},
			{boundary: "ninf", generic: float32(math.Inf(-1)), oracle: leF32(float32(math.Inf(-1)))},
			{boundary: "qnan", generic: float32(math.NaN()), oracle: leF32(float32(math.NaN()))},
			{boundary: "snan", generic: sNaN32, oracle: leF32(sNaN32), jsonLossy: true},
			{boundary: "smallest", generic: float32(math.SmallestNonzeroFloat32), oracle: leF32(math.SmallestNonzeroFloat32)},
			{boundary: "max", generic: float32(math.MaxFloat32), oracle: leF32(math.MaxFloat32)},
		}},
		{"double", "double", func(*uniq) string { return `"double"` }, []gval{
			{boundary: "zero", generic: float64(0), oracle: leF64(0)},
			{boundary: "nzero", generic: math.Copysign(0, -1), oracle: leF64(math.Copysign(0, -1))},
			{boundary: "normal", generic: 1.5, oracle: leF64(1.5)},
			{boundary: "inf", generic: math.Inf(1), oracle: leF64(math.Inf(1))},
			{boundary: "ninf", generic: math.Inf(-1), oracle: leF64(math.Inf(-1))},
			{boundary: "qnan", generic: math.NaN(), oracle: leF64(math.NaN())},
			{boundary: "snan", generic: sNaN64, oracle: leF64(sNaN64), jsonLossy: true},
			{boundary: "smallest", generic: math.SmallestNonzeroFloat64, oracle: leF64(math.SmallestNonzeroFloat64)},
			{boundary: "max", generic: math.MaxFloat64, oracle: leF64(math.MaxFloat64)},
		}},
		{"string", "string", func(*uniq) string { return `"string"` }, []gval{
			{boundary: "empty", generic: "", oracle: avroLen(nil)},
			{boundary: "ascii", generic: "a", oracle: avroLen([]byte("a"))},
			{boundary: "unicode", generic: "héllo 日本 🎉", oracle: avroLen([]byte("héllo 日本 🎉"))},
			{boundary: "nul", generic: "\x00nul", oracle: avroLen([]byte("\x00nul"))},
			{boundary: "controls", generic: "with\nnewline\ttab", oracle: avroLen([]byte("with\nnewline\ttab"))},
			{boundary: "spaces", generic: "  ", oracle: avroLen([]byte("  "))},
			{boundary: "large", generic: strings.Repeat("x", 70000), oracle: avroLen([]byte(strings.Repeat("x", 70000)))},
		}},
		{"bytes", "bytes", func(*uniq) string { return `"bytes"` }, []gval{
			{boundary: "empty", generic: []byte{}, oracle: avroLen(nil)},
			{boundary: "zerobyte", generic: []byte{0x00}, oracle: avroLen([]byte{0x00})},
			{boundary: "highbytes", generic: []byte{0xFF, 0x00, 0x7F}, oracle: avroLen([]byte{0xFF, 0x00, 0x7F})},
			{boundary: "large", generic: bytes.Repeat([]byte{0xAB}, 70000), oracle: avroLen(bytes.Repeat([]byte{0xAB}, 70000))},
		}},
		{"enum3", "enum", func(u *uniq) string {
			return fmt.Sprintf(`{"type":"enum","name":%q,"symbols":["A","B","C"]}`, u.name("GE"))
		}, []gval{
			{boundary: "first", generic: "A", oracle: appendZig(nil, 0)},
			{boundary: "last", generic: "C", oracle: appendZig(nil, 2)},
		}},
		{"fixed0", "fixed", func(u *uniq) string {
			return fmt.Sprintf(`{"type":"fixed","name":%q,"size":0}`, u.name("GF0"))
		}, []gval{
			{boundary: "empty", generic: []byte{}, oracle: []byte{}},
		}},
		{"fixed16", "fixed", func(u *uniq) string {
			return fmt.Sprintf(`{"type":"fixed","name":%q,"size":16}`, u.name("GF16"))
		}, []gval{
			{boundary: "zero", generic: make([]byte, 16), oracle: make([]byte, 16)},
			{boundary: "high", generic: bytes.Repeat([]byte{0xFF}, 16), oracle: bytes.Repeat([]byte{0xFF}, 16)},
		}},
		// ---- logicals in their spec-valid placement (enriched round-trip) ----
		{"uuid-string", "uuid", func(*uniq) string { return `{"type":"string","logicalType":"uuid"}` }, []gval{
			{boundary: "normal", generic: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", oracle: avroLen([]byte("6ba7b810-9dad-11d1-80b4-00c04fd430c8"))},
		}},
		{"date", "date", func(*uniq) string { return `{"type":"int","logicalType":"date"}` }, []gval{
			{boundary: "epoch", generic: time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC), oracle: appendZig(nil, 0)},
			{boundary: "pre-epoch", generic: time.Date(1969, 7, 20, 0, 0, 0, 0, time.UTC)},
			{boundary: "far", generic: time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC)},
		}},
		{"timestamp-millis", "timestamp-millis", func(*uniq) string { return `{"type":"long","logicalType":"timestamp-millis"}` }, []gval{
			{boundary: "normal", generic: time.UnixMilli(1717243496789).UTC()},
			{boundary: "epoch", generic: time.UnixMilli(0).UTC(), oracle: appendZig(nil, 0)},
		}},
		{"timestamp-micros", "timestamp-micros", func(*uniq) string { return `{"type":"long","logicalType":"timestamp-micros"}` }, []gval{
			{boundary: "normal", generic: time.UnixMicro(1717243496789012).UTC()},
		}},
		{"decimal-bytes", "decimal", func(*uniq) string {
			return `{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}`
		}, []gval{
			{boundary: "normal", generic: big.NewRat(12345, 100)},
			{boundary: "neg", generic: big.NewRat(-1, 4)},
			{boundary: "zero", generic: big.NewRat(0, 1)},
		}},
		{"decimal-fixed", "decimal", func(u *uniq) string {
			return fmt.Sprintf(`{"type":"fixed","name":%q,"size":8,"logicalType":"decimal","precision":10,"scale":2}`, u.name("GDF"))
		}, []gval{
			{boundary: "normal", generic: big.NewRat(99999, 100)},
			{boundary: "neg", generic: big.NewRat(-12345, 100)},
		}},
		{"duration", "duration", func(u *uniq) string {
			return fmt.Sprintf(`{"type":"fixed","name":%q,"size":12,"logicalType":"duration"}`, u.name("GDUR"))
		}, []gval{
			{boundary: "normal", generic: avro.Duration{Months: 1, Days: 2, Milliseconds: 3}},
			{boundary: "zero", generic: avro.Duration{}},
			{boundary: "maxu32", generic: avro.Duration{Months: math.MaxUint32, Days: math.MaxUint32, Milliseconds: math.MaxUint32}},
		}},
		{"big-decimal", "big-decimal", func(*uniq) string { return `{"type":"bytes","logicalType":"big-decimal"}` }, []gval{
			{boundary: "normal", generic: big.NewRat(314159, 100000)},
			{boundary: "neg", generic: big.NewRat(-7, 8)},
		}},
		// Every remaining logical (axis-completeness: "every logical").
		{"time-millis", "time-millis", func(*uniq) string { return `{"type":"int","logicalType":"time-millis"}` }, []gval{
			{boundary: "zero", generic: time.Duration(0), oracle: appendZig(nil, 0)},
			{boundary: "max", generic: 23*time.Hour + 59*time.Minute + 59*time.Second + 999*time.Millisecond},
		}},
		{"time-micros", "time-micros", func(*uniq) string { return `{"type":"long","logicalType":"time-micros"}` }, []gval{
			{boundary: "zero", generic: time.Duration(0), oracle: appendZig(nil, 0)},
			{boundary: "max", generic: 23*time.Hour + 59*time.Minute + 59*time.Second + 999999*time.Microsecond},
		}},
		{"timestamp-nanos", "timestamp-nanos", func(*uniq) string { return `{"type":"long","logicalType":"timestamp-nanos"}` }, []gval{
			{boundary: "normal", generic: time.Unix(0, 1717243496789012345).UTC()},
			{boundary: "maxnanos", generic: time.Unix(0, math.MaxInt64).UTC()},
			{boundary: "minnanos", generic: time.Unix(0, math.MinInt64).UTC()},
		}},
		{"local-ts-millis", "local-timestamp-millis", func(*uniq) string { return `{"type":"long","logicalType":"local-timestamp-millis"}` }, []gval{
			{boundary: "normal", generic: time.UnixMilli(1717243496789).UTC()},
		}},
		{"local-ts-micros", "local-timestamp-micros", func(*uniq) string { return `{"type":"long","logicalType":"local-timestamp-micros"}` }, []gval{
			{boundary: "normal", generic: time.UnixMicro(1717243496789012).UTC()},
		}},
		{"local-ts-nanos", "local-timestamp-nanos", func(*uniq) string { return `{"type":"long","logicalType":"local-timestamp-nanos"}` }, []gval{
			{boundary: "normal", generic: time.Unix(0, 1717243496789012345).UTC()},
		}},
		{"uuid-fixed", "uuid", func(u *uniq) string {
			return fmt.Sprintf(`{"type":"fixed","name":%q,"size":16,"logicalType":"uuid"}`, u.name("GUF"))
		}, []gval{
			{boundary: "normal", generic: "6ba7b810-9dad-11d1-80b4-00c04fd430c8"},
		}},
		// Cardinality boundaries of enum/fixed the legacy gtypes set omits.
		{"enum1", "enum", func(u *uniq) string {
			return fmt.Sprintf(`{"type":"enum","name":%q,"symbols":["Only"]}`, u.name("GE1"))
		}, []gval{
			{boundary: "only", generic: "Only", oracle: appendZig(nil, 0)},
		}},
		{"fixed1", "fixed", func(u *uniq) string {
			return fmt.Sprintf(`{"type":"fixed","name":%q,"size":1}`, u.name("GF1"))
		}, []gval{
			{boundary: "zero", generic: []byte{0x00}, oracle: []byte{0x00}},
			{boundary: "high", generic: []byte{0xFF}, oracle: []byte{0xFF}},
		}},
		// ---- containers ----
		{"rec2", "record", func(u *uniq) string {
			return fmt.Sprintf(`{"type":"record","name":%q,"fields":[{"name":"x","type":"int"},{"name":"y","type":"string"}]}`, u.name("GRec"))
		}, []gval{
			{boundary: "normal", generic: map[string]any{"x": int32(7), "y": "v"}},
		}},
		{"rec0", "record", func(u *uniq) string {
			return fmt.Sprintf(`{"type":"record","name":%q,"fields":[]}`, u.name("GEmpty"))
		}, []gval{
			{boundary: "empty", generic: map[string]any{}, oracle: []byte{}},
		}},
		{"arr-int", "array", func(*uniq) string { return `{"type":"array","items":"int"}` }, []gval{
			{boundary: "empty", generic: []any{}, oracle: []byte{0x00}},
			{boundary: "some", generic: []any{int32(1), int32(2), int32(3)}},
		}},
		{"map-str", "map", func(*uniq) string { return `{"type":"map","values":"string"}` }, []gval{
			{boundary: "empty", generic: map[string]any{}, oracle: []byte{0x00}},
			{boundary: "one", generic: map[string]any{"k": "v"}},
		}},
	}
}

// gMetadata asserts (c) for the parse-time / metadata-API surface. Canonical()
// is deterministic, Canonical-equality implies Fingerprint-equality, and the
// metadata rebuild Root().Schema() preserves both. runCore already checks the
// rebuild's wire; this adds the canonical/fingerprint determinism axis.
func gMetadata(t *testing.T, schemaJSON string) {
	t.Helper()
	s := avro.MustParse(schemaJSON)
	c1 := s.Canonical()
	s2 := avro.MustParse(schemaJSON)
	c2 := s2.Canonical()
	if !bytes.Equal(c1, c2) {
		t.Fatalf("Canonical() not deterministic:\n a=%s\n b=%s\nschema: %s", c1, c2, schemaJSON)
	}
	// Same canonical form => same Rabin fingerprint.
	if !bytes.Equal(s.Fingerprint(avro.NewRabin()), s2.Fingerprint(avro.NewRabin())) {
		t.Fatalf("equal Canonical but different Fingerprint\nschema: %s", schemaJSON)
	}
	// The metadata rebuild's canonical form must match the original's, so Root()
	// observed structure agrees with the parsed wire schema.
	root := s.Root()
	rebuilt, err := root.Schema()
	if err != nil {
		t.Fatalf("Root().Schema(): %v\nschema: %s", err, schemaJSON)
	}
	if !bytes.Equal(c1, rebuilt.Canonical()) {
		t.Fatalf("rebuilt Canonical differs:\n orig=%s\n reb =%s\nschema: %s", c1, rebuilt.Canonical(), schemaJSON)
	}
}

// gNaNCell runs the binary-bit-exact battery for a jsonLossy (NaN-payload)
// value. We assert binary bit-exact (independent oracle + stable re-encode +
// SOE + resolved) and JSON only value-equal (a NaN), never wire-stable. This
// is the provable split runCore's stricter JSON-wire check cannot express.
func gNaNCell(t *testing.T, schemaJSON string, top bool, mv gval, vin any) {
	t.Helper()
	s := avro.MustParse(schemaJSON)
	w1, err := s.AppendEncode(nil, vin)
	if err != nil {
		t.Fatalf("binEnc: %v", err)
	}
	if top && mv.oracle != nil && !bytes.Equal(w1, mv.oracle) {
		t.Fatalf("binary wire diverges from independent NaN oracle (canonicalized?):\n got=%x\nwant=%x", w1, mv.oracle)
	}
	var a1 any
	if _, err := s.Decode(w1, &a1); err != nil {
		t.Fatalf("binDec: %v", err)
	}
	w2, err := s.AppendEncode(nil, a1)
	if err != nil || !bytes.Equal(w2, w1) {
		t.Fatalf("binary re-encode not bit-stable for NaN payload: err=%v\n w1=%x\n w2=%x", err, w1, w2)
	}
	// SOE preserves the exact binary body.
	soe, err := s.AppendSingleObject(nil, a1)
	if err != nil {
		t.Fatalf("AppendSingleObject: %v", err)
	}
	var aSoe any
	if _, err := s.DecodeSingleObject(soe, &aSoe); err != nil || !matEqual(aSoe, a1) {
		t.Fatalf("SOE NaN round-trip: err=%v", err)
	}
	// The resolved binary decode is bit-exact too.
	res := realResolve(t, schemaJSON)
	var ar any
	if _, err := res.Decode(w1, &ar); err != nil {
		t.Fatalf("resolved decode: %v", err)
	}
	wr, err := s.AppendEncode(nil, ar)
	if err != nil || !bytes.Equal(wr, w1) {
		t.Fatalf("resolved NaN re-encode not bit-stable: err=%v\n w1=%x\n wr=%x", err, w1, wr)
	}
	// JSON: round-trips to a value-equal NaN (the achievable invariant), not
	// the same wire, since the format cannot carry the payload.
	j1, err := s.AppendEncodeJSON(nil, a1)
	if err != nil {
		t.Fatalf("jsonEnc: %v", err)
	}
	var aj any
	if err := s.DecodeJSON(j1, &aj); err != nil {
		t.Fatalf("jsonDec: %v\n j=%s", err, j1)
	}
	if !matEqual(aj, a1) {
		t.Fatalf("JSON NaN round-trip not value-equal:\n bin=%#v\njson=%#v", a1, aj)
	}
}

// TestMatrix_Generative is the master cross: every type (boundary-rich) × every
// composition context × every boundary value. Each cell runs the calibration-free
// core battery (runCore: binary/JSON/resolved/rebuild/SOE/stream/append), the
// independent wire oracle, and the metadata-API agreement.
func TestMatrix_Generative(t *testing.T) {
	t.Parallel()
	ctxs := matCtxs()
	for _, gt := range gtypes() {
		for _, cx := range ctxs {
			if cx.skip != nil && cx.skip(gt.kind) {
				continue
			}
			t.Run(gt.label+"/"+cx.label, func(t *testing.T) {
				for _, mv := range gt.values {
					t.Run(mv.boundary, func(t *testing.T) {
						u := &uniq{}
						schema := cx.schema(gt.schema(u), gt.kind, u)
						vin := cx.wrap(mv.generic)
						if mv.jsonLossy {
							gNaNCell(t, schema, cx.label == "top", mv, vin)
							gMetadata(t, schema)
							return
						}
						runCore(t, schema, vin)
						gMetadata(t, schema)
						// Independent wire oracle: only at top context, where no
						// framing intervenes, and only when the value carries one.
						if cx.label == "top" && mv.oracle != nil {
							s := avro.MustParse(schema)
							w, err := s.AppendEncode(nil, mv.generic)
							if err != nil {
								t.Fatalf("encode for oracle: %v", err)
							}
							if !bytes.Equal(w, mv.oracle) {
								t.Fatalf("wire diverges from independent oracle (encode-side rewrite?):\n got=%x\nwant=%x\ntype=%s boundary=%s", w, mv.oracle, gt.label, mv.boundary)
							}
						}
					})
				}
			})
		}
	}
}

// ===========================================================================
// Layer 2: the typed/unsafe path and container specializations.
//
// Assertion (a) demands all four codec paths agree byte-identically. The
// binary-unsafe path (addressable struct fields) and the per-element container
// fast paths are reached only with strongly-typed Go targets. This layer drives
// every typed scalar through five positions (bare top, struct field, []T,
// map[string]T, and *T) at the boundary values the legacy typed table omits.
// The float32 signaling-NaN cell is the sharp one. The float32 encoder has a
// documented fast/slow split keyed on "float32->float64->float32 is bit-exact
// for all non-NaN values". A signaling NaN therefore takes the slow path, and
// every typed position must still emit the exact payload. The independent
// oracle catches that, calibration does not.
// ===========================================================================

// gtyped is one typed scalar: the field/element schema, the Go type for the
// unsafe/typed targets, and boundary-tagged values in typed + generic form.
type gtyped struct {
	label  string
	schema string
	goType reflect.Type
	values []gtval
}

type gtval struct {
	boundary string
	typed    any    // assignable to goType
	generic  any    // generic-path equivalent (map[string]any/[]any/scalar)
	oracle   []byte // bare top-context wire bytes (nil => no independent oracle)
}

func gtypedTypes() []gtyped {
	rat := big.NewRat(123, 4)
	ts := time.Date(2024, 6, 1, 12, 34, 56, 789000000, time.UTC)
	// A date is the calendar date in the time's own location, and a timestamp
	// is the instant. Each of these is 2024-01-01 where it is and another day
	// in UTC.
	west, east := time.FixedZone("UTC-7", -7*3600), time.FixedZone("UTC+9", 9*3600)
	jan1West := time.Date(2024, 1, 1, 23, 30, 0, 0, west)
	jan1East := time.Date(2024, 1, 1, 0, 30, 0, 0, east)
	uuid16 := [16]byte{0x6b, 0xa7, 0xb8, 0x10, 0x9d, 0xad, 0x11, 0xd1, 0x80, 0xb4, 0x00, 0xc0, 0x4f, 0xd4, 0x30, 0xc8}
	return []gtyped{
		{"boolean", `"boolean"`, reflect.TypeOf(true), []gtval{
			{boundary: "true", typed: true, generic: true, oracle: []byte{0x01}},
			{boundary: "false", typed: false, generic: false, oracle: []byte{0x00}},
		}},
		{"int", `"int"`, reflect.TypeOf(int32(0)), []gtval{
			{boundary: "neg", typed: int32(-5), generic: int32(-5), oracle: appendZig(nil, -5)},
			{boundary: "maxint", typed: int32(math.MaxInt32), generic: int32(math.MaxInt32), oracle: appendZig(nil, math.MaxInt32)},
			{boundary: "minint", typed: int32(math.MinInt32), generic: int32(math.MinInt32), oracle: appendZig(nil, math.MinInt32)},
		}},
		{"int-as-int16", `"int"`, reflect.TypeOf(int16(0)), []gtval{
			{boundary: "normal", typed: int16(300), generic: int32(300), oracle: appendZig(nil, 300)},
			{boundary: "minint16", typed: int16(math.MinInt16), generic: int32(math.MinInt16), oracle: appendZig(nil, math.MinInt16)},
		}},
		{"long", `"long"`, reflect.TypeOf(int64(0)), []gtval{
			{boundary: "2^53+1", typed: int64(1<<53 + 1), generic: int64(1<<53 + 1), oracle: appendZig(nil, 1<<53+1)},
			{boundary: "maxint", typed: int64(math.MaxInt64), generic: int64(math.MaxInt64), oracle: appendZig(nil, math.MaxInt64)},
			{boundary: "minint", typed: int64(math.MinInt64), generic: int64(math.MinInt64), oracle: appendZig(nil, math.MinInt64)},
		}},
		{"long-as-uint32", `"long"`, reflect.TypeOf(uint32(0)), []gtval{
			{boundary: "big", typed: uint32(4000000000), generic: int64(4000000000), oracle: appendZig(nil, 4000000000)},
		}},
		{"float", `"float"`, reflect.TypeOf(float32(0)), []gtval{
			{boundary: "normal", typed: float32(2.5), generic: float32(2.5), oracle: leF32(2.5)},
			{boundary: "nzero", typed: float32(math.Copysign(0, -1)), generic: float32(math.Copysign(0, -1)), oracle: leF32(float32(math.Copysign(0, -1)))},
			{boundary: "inf", typed: float32(math.Inf(1)), generic: float32(math.Inf(1)), oracle: leF32(float32(math.Inf(1)))},
			{boundary: "qnan", typed: float32(math.NaN()), generic: float32(math.NaN()), oracle: leF32(float32(math.NaN()))},
			{boundary: "snan", typed: sNaN32, generic: sNaN32, oracle: leF32(sNaN32)},
			{boundary: "max", typed: float32(math.MaxFloat32), generic: float32(math.MaxFloat32), oracle: leF32(math.MaxFloat32)},
		}},
		{"double", `"double"`, reflect.TypeOf(float64(0)), []gtval{
			{boundary: "normal", typed: 6.25, generic: 6.25, oracle: leF64(6.25)},
			{boundary: "nzero", typed: math.Copysign(0, -1), generic: math.Copysign(0, -1), oracle: leF64(math.Copysign(0, -1))},
			{boundary: "inf", typed: math.Inf(-1), generic: math.Inf(-1), oracle: leF64(math.Inf(-1))},
			{boundary: "snan", typed: sNaN64, generic: sNaN64, oracle: leF64(sNaN64)},
			{boundary: "max", typed: math.MaxFloat64, generic: math.MaxFloat64, oracle: leF64(math.MaxFloat64)},
		}},
		{"string", `"string"`, reflect.TypeOf(""), []gtval{
			{boundary: "normal", typed: "typ", generic: "typ", oracle: avroLen([]byte("typ"))},
			{boundary: "empty", typed: "", generic: "", oracle: avroLen(nil)},
		}},
		{"bytes", `"bytes"`, reflect.TypeOf([]byte(nil)), []gtval{
			{boundary: "normal", typed: []byte{9, 8}, generic: []byte{9, 8}, oracle: avroLen([]byte{9, 8})},
			{boundary: "empty", typed: []byte{}, generic: []byte{}, oracle: avroLen(nil)},
		}},
		{"enum", `{"type":"enum","name":"GTYE","symbols":["A","B"]}`, reflect.TypeOf(""), []gtval{
			{boundary: "B", typed: "B", generic: "B", oracle: appendZig(nil, 1)},
		}},
		{"fixed2", `{"type":"fixed","name":"GTYF","size":2}`, reflect.TypeOf([2]byte{}), []gtval{
			{boundary: "normal", typed: [2]byte{1, 2}, generic: []byte{1, 2}, oracle: []byte{1, 2}},
		}},
		{"uuid-fixed16", `{"type":"fixed","name":"GTYU","size":16,"logicalType":"uuid"}`, reflect.TypeOf([16]byte{}), []gtval{
			{boundary: "normal", typed: uuid16, generic: "6ba7b810-9dad-11d1-80b4-00c04fd430c8", oracle: uuid16[:]},
		}},
		{"date", `{"type":"int","logicalType":"date"}`, reflect.TypeOf(time.Time{}), []gtval{
			{boundary: "normal", typed: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), generic: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)},
			{boundary: "west-of-utc", typed: jan1West, generic: jan1West, oracle: appendZig(nil, 19723)},
			{boundary: "east-of-utc", typed: jan1East, generic: jan1East, oracle: appendZig(nil, 19723)},
		}},
		{"time-millis", `{"type":"int","logicalType":"time-millis"}`, reflect.TypeOf(time.Duration(0)), []gtval{
			{boundary: "normal", typed: 3 * time.Hour, generic: 3 * time.Hour},
		}},
		{"timestamp-millis", `{"type":"long","logicalType":"timestamp-millis"}`, reflect.TypeOf(time.Time{}), []gtval{
			{boundary: "normal", typed: ts, generic: ts},
			{boundary: "west-of-utc", typed: jan1West, generic: jan1West, oracle: appendZig(nil, jan1West.UnixMilli())},
			{boundary: "east-of-utc", typed: jan1East, generic: jan1East, oracle: appendZig(nil, jan1East.UnixMilli())},
		}},
		{"decimal", `{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}`, reflect.TypeOf(&big.Rat{}), []gtval{
			{boundary: "normal", typed: rat, generic: rat},
		}},
		{"duration", `{"type":"fixed","name":"GTYD","size":12,"logicalType":"duration"}`, reflect.TypeOf(avro.Duration{}), []gtval{
			{boundary: "normal", typed: avro.Duration{Months: 3, Days: 1, Milliseconds: 9}, generic: avro.Duration{Months: 3, Days: 1, Milliseconds: 9}},
		}},
	}
}

// gEncEq encodes v against s on the binary path, asserts equality to want, and
// returns the wire for further checks.
func gEncEq(t *testing.T, s *avro.Schema, v any, want []byte, what string) []byte {
	t.Helper()
	w, err := s.AppendEncode(nil, v)
	if err != nil {
		t.Fatalf("%s: encode: %v", what, err)
	}
	if want != nil && !bytes.Equal(w, want) {
		t.Fatalf("%s: wire mismatch:\n got=%x\nwant=%x", what, w, want)
	}
	return w
}

// gTypedCell drives one typed scalar value through the bare, struct (unsafe),
// []T, map[string]T, and *T positions. It asserts byte-identity across the
// safe, unsafe, generic, and container paths, plus the independent oracle and
// the JSON twin parity.
func gTypedCell(t *testing.T, gd gtyped, tv gtval) {
	t.Helper()

	// Encoding must leave its input as it was. keep prints each input before
	// its first encode, and the end of the cell compares.
	type input struct {
		what string
		v    any
		snap string
	}
	var inputs []input
	keep := func(what string, v any) {
		inputs = append(inputs, input{what, v, paritySnap(reflect.ValueOf(v))})
	}
	keep("typed value", tv.typed)
	keep("generic value", tv.generic)

	// ---- P1: bare top scalar (the typed scalar encoder; float32 slow path). ----
	sTop := avro.MustParse(gd.schema)
	wTop := gEncEq(t, sTop, tv.typed, tv.oracle, "bare-typed")
	wGen := gEncEq(t, sTop, tv.generic, tv.oracle, "bare-generic")
	if !bytes.Equal(wTop, wGen) {
		t.Fatalf("bare typed vs generic differ:\n t=%x\n g=%x", wTop, wGen)
	}
	// Decode into a fresh typed target, re-encode byte-stable.
	backTop := reflect.New(gd.goType)
	if _, err := sTop.Decode(wTop, backTop.Interface()); err != nil {
		t.Fatalf("bare typed decode: %v", err)
	}
	gEncEq(t, sTop, backTop.Elem().Interface(), wTop, "bare typed re-encode")

	// ---- P2: struct field (addressable => unsafe fast path; non-addr => reflect). ----
	st := reflect.StructOf([]reflect.StructField{{Name: "F", Type: gd.goType, Tag: `avro:"f"`}})
	recSchema := fmt.Sprintf(`{"type":"record","name":"GS","fields":[{"name":"f","type":%s}]}`, gd.schema)
	sRec := avro.MustParse(recSchema)
	pStruct := reflect.New(st)
	pStruct.Elem().Field(0).Set(reflect.ValueOf(tv.typed))
	keep("struct", pStruct.Interface())
	wAddr := gEncEq(t, sRec, pStruct.Interface(), nil, "struct addressable (unsafe)")  // *struct => addressable
	wNon := gEncEq(t, sRec, pStruct.Elem().Interface(), nil, "struct non-addressable") // struct value => reflect
	wRecGen := gEncEq(t, sRec, map[string]any{"f": tv.generic}, nil, "struct generic")
	if !bytes.Equal(wAddr, wNon) || !bytes.Equal(wAddr, wRecGen) {
		t.Fatalf("struct safe/unsafe/generic diverge:\n addr=%x\n non =%x\n gen =%x", wAddr, wNon, wRecGen)
	}
	backStruct := reflect.New(st)
	if _, err := sRec.Decode(wAddr, backStruct.Interface()); err != nil {
		t.Fatalf("struct typed decode: %v", err)
	}
	gEncEq(t, sRec, backStruct.Interface(), wAddr, "struct decode→re-encode")

	// ---- P3: []T container specialization. ----
	arrSchema := avro.MustParse(fmt.Sprintf(`{"type":"array","items":%s}`, gd.schema))
	slice := reflect.MakeSlice(reflect.SliceOf(gd.goType), 0, 2)
	slice = reflect.Append(slice, reflect.ValueOf(tv.typed), reflect.ValueOf(tv.typed))
	keep("[]T", slice.Interface())
	wSlice := gEncEq(t, arrSchema, slice.Interface(), nil, "[]T")
	wSliceGen := gEncEq(t, arrSchema, []any{tv.generic, tv.generic}, nil, "[]any")
	if !bytes.Equal(wSlice, wSliceGen) {
		t.Fatalf("[]T vs []any diverge:\n t=%x\n g=%x", wSlice, wSliceGen)
	}
	backSlice := reflect.New(reflect.SliceOf(gd.goType))
	if _, err := arrSchema.Decode(wSlice, backSlice.Interface()); err != nil {
		t.Fatalf("[]T decode: %v", err)
	}
	gEncEq(t, arrSchema, backSlice.Interface(), wSlice, "[]T decode→re-encode")

	// ---- P4: map[string]T container specialization. ----
	mapSchema := avro.MustParse(fmt.Sprintf(`{"type":"map","values":%s}`, gd.schema))
	mt := reflect.MapOf(reflect.TypeOf(""), gd.goType)
	m := reflect.MakeMap(mt)
	m.SetMapIndex(reflect.ValueOf("k"), reflect.ValueOf(tv.typed))
	keep("map[string]T", m.Interface())
	wMap := gEncEq(t, mapSchema, m.Interface(), nil, "map[string]T")
	wMapGen := gEncEq(t, mapSchema, map[string]any{"k": tv.generic}, nil, "map[string]any")
	if !bytes.Equal(wMap, wMapGen) {
		t.Fatalf("map[string]T vs map[string]any diverge:\n t=%x\n g=%x", wMap, wMapGen)
	}
	backMap := reflect.New(mt)
	if _, err := mapSchema.Decode(wMap, backMap.Interface()); err != nil {
		t.Fatalf("map[string]T decode: %v", err)
	}
	gEncEq(t, mapSchema, backMap.Interface(), wMap, "map[string]T decode→re-encode")

	// ---- P5: *T via a ["null",T] union (pointer typed path). ----
	if gd.label != "bytes" { // a nil []byte is the null branch already; *[]byte is redundant
		ptrUnionSchema := avro.MustParse(fmt.Sprintf(`["null",%s]`, gd.schema))
		p := reflect.New(gd.goType)
		p.Elem().Set(reflect.ValueOf(tv.typed))
		keep("*T", p.Interface())
		wPtr := gEncEq(t, ptrUnionSchema, p.Interface(), nil, "*T")
		wPtrGen := gEncEq(t, ptrUnionSchema, tv.generic, nil, "*T generic")
		if !bytes.Equal(wPtr, wPtrGen) {
			t.Fatalf("*T vs generic diverge:\n t=%x\n g=%x", wPtr, wPtrGen)
		}
	}

	// ---- JSON twins: typed-JSON == generic-JSON byte-identical, true even
	// for NaN, since both emit "NaN", and DecodeJSON gives the value Decode
	// gives. ----
	jTyped, err := sRec.AppendEncodeJSON(nil, pStruct.Interface())
	if err != nil {
		t.Fatalf("struct typed encodeJSON: %v", err)
	}
	jGen, err := sRec.AppendEncodeJSON(nil, map[string]any{"f": tv.generic})
	if err != nil || !bytes.Equal(jTyped, jGen) {
		t.Fatalf("typed vs generic JSON differ: err=%v\n t=%s\n g=%s", err, jTyped, jGen)
	}
	jBack := reflect.New(st)
	if err := sRec.DecodeJSON(jTyped, jBack.Interface()); err != nil {
		t.Fatalf("struct typed decodeJSON: %v", err)
	}
	if j, b := paritySnap(jBack), paritySnap(backStruct); j != b {
		t.Fatalf("typed DecodeJSON differs from Decode:\n json=%s\n  bin=%s", j, b)
	}
	for _, in := range inputs {
		if after := paritySnap(reflect.ValueOf(in.v)); after != in.snap {
			t.Fatalf("encoding changed the %s:\nbefore: %s\nafter:  %s", in.what, in.snap, after)
		}
	}
}

func TestMatrix_GenerativeTyped(t *testing.T) {
	for _, gd := range gtypedTypes() {
		for _, tv := range gd.values {
			t.Run(gd.label+"/"+tv.boundary, func(t *testing.T) {
				gTypedCell(t, gd, tv)
			})
		}
	}
}

// ===========================================================================
// Layer 3a: resurrection regime x context axis.
//
// A logical placed on an underlying it is not spec-valid for is soft-dropped,
// unless a CustomType with the matching LogicalType resurrects it. A
// resurrected wrong-kind/wrong-size logical must then fall through to the raw
// kind/size-checked codec on every axis. custom_resurrection_parity_test.go
// proves this at top level. Here we add the axis it omits, composition
// context: as an array element, map value, union branch, record field, or
// nested field, the value reaches the per-element / per-branch fast paths.
// That is a different dispatch, where a re-applied logical surfaces as a
// wire-byte or value divergence from the plain schema.
//
// Oracle: the plain schema, same JSON with no CustomType. The *any decode
// targets catch a wrongly-enriched value.
// ===========================================================================

func TestMatrix_CustomResurrectedLogicalInContext(t *testing.T) {
	t.Parallel()
	ctxs := []struct {
		label  string
		schema func(inner string) string
		wrap   func(v any) any
	}{
		{"field", func(in string) string {
			return fmt.Sprintf(`{"type":"record","name":"RC","fields":[{"name":"a","type":"long"},{"name":"f","type":%s}]}`, in)
		}, func(v any) any { return map[string]any{"a": int64(3), "f": v} }},
		{"array", func(in string) string {
			return fmt.Sprintf(`{"type":"array","items":%s}`, in)
		}, func(v any) any { return []any{v, v} }},
		{"map", func(in string) string {
			return fmt.Sprintf(`{"type":"map","values":%s}`, in)
		}, func(v any) any { return map[string]any{"k": v} }},
		{"union", func(in string) string {
			return fmt.Sprintf(`["null",%s]`, in)
		}, func(v any) any { return v }},
		{"nested", func(in string) string {
			return fmt.Sprintf(`{"type":"record","name":"RO","fields":[{"name":"o","type":{"type":"record","name":"RI","fields":[{"name":"f","type":%s}]}}]}`, in)
		}, func(v any) any { return map[string]any{"o": map[string]any{"f": v}} }},
	}
	anyTgt := func() any { return new(any) }
	for _, c := range resurrectionCells() {
		for _, cx := range ctxs {
			schema := cx.schema(c.schema)
			// Skip a context that cannot hold this cell's underlying, e.g. a
			// composed schema that fails to parse. None expected, but guard.
			if _, err := avro.Parse(schema); err != nil {
				continue
			}
			for _, sh := range []struct {
				name string
				opt  avro.SchemaOpt
			}{
				{"wildcard", avro.CustomType{LogicalType: c.logical}},
				{"avrotype-match", avro.CustomType{LogicalType: c.logical, AvroType: c.kind}},
				{"avrotype-mismatch", avro.CustomType{LogicalType: c.logical, AvroType: "boolean"}},
			} {
				t.Run(c.name+"/"+cx.label+"/"+sh.name, func(t *testing.T) {
					plain := avro.MustParse(schema)
					cs, err := avro.Parse(schema, sh.opt)
					if err != nil {
						t.Fatalf("parse custom: %v\nschema: %s", err, schema)
					}
					plainR := realResolve(t, schema)
					csR := realResolve(t, schema, sh.opt)
					for _, in := range c.inputs {
						v := cx.wrap(in)
						pbin, peb := plain.Encode(v)
						cbin, ceb := cs.Encode(v)
						if got, want := encResult(cbin, ceb), encResult(pbin, peb); got != want {
							t.Errorf("binary encode %T in %s: custom=%s plain=%s — logical ser applied to wrong kind/size", in, cx.label, got, want)
						}
						pjsn, pej := plain.EncodeJSON(v)
						cjsn, cej := cs.EncodeJSON(v)
						if got, want := encResult(cjsn, cej), encResult(pjsn, pej); got != want {
							t.Errorf("JSON encode %T in %s: custom=%q plain=%q — logical ser applied to wrong kind/size", in, cx.label, got, want)
						}
						if peb == nil && ceb == nil {
							if got, want := decBin(cs, cbin, anyTgt), decBin(plain, pbin, anyTgt); got != want {
								t.Errorf("binary decode natural %T in %s: custom=%s plain=%s — logical deser applied to wrong kind/size", in, cx.label, got, want)
							}
							if got, want := decBin(csR, cbin, anyTgt), decBin(plainR, pbin, anyTgt); got != want {
								t.Errorf("binary decode RESOLVED %T in %s: custom=%s plain=%s", in, cx.label, got, want)
							}
							var sink any
							if _, err := cs.Decode(cbin, &sink); err != nil {
								t.Errorf("custom binary wire (%T in %s) not self-readable: %v", in, cx.label, err)
							}
						}
						if pej == nil && cej == nil {
							if got, want := decJSON(cs, cjsn, anyTgt), decJSON(plain, pjsn, anyTgt); got != want {
								t.Errorf("JSON decode natural %T in %s: custom=%s plain=%s — logical deser applied to wrong kind/size", in, cx.label, got, want)
							}
							if got, want := decJSON(csR, cjsn, anyTgt), decJSON(plainR, pjsn, anyTgt); got != want {
								t.Errorf("JSON decode RESOLVED %T in %s: custom=%s plain=%s", in, cx.label, got, want)
							}
							var sink any
							if err := cs.DecodeJSON(cjsn, &sink); err != nil {
								t.Errorf("custom JSON wire (%T in %s) not self-readable: %v", in, cx.label, err)
							}
						}
					}
				})
			}
		}
	}
}

// ===========================================================================
// Layer 3b: the CustomType callback-config axis on valid logicals.
//
// The five configs are {absent, passive, encode-only, decode-only, both}. The
// gtypes round trip covers absent, and matrix_custom_test.go covers passive,
// both, and count. This layer adds the two they omit, encode-only and
// decode-only. A match that is not a wildcard makes the decoder give raw
// values, and leaves the encoder as it is.
//
// The oracles are anchored so the fixed/decimal JSON-suppression nuance cannot
// false-fail: the plain schema's wire and the passive schema's raw decode. A
// cbox callback proves the custom side actually fired.
// ===========================================================================

func TestMatrix_GenerativeCustomConfigs(t *testing.T) {
	notEnriched := func(t *testing.T, v any, what string) {
		t.Helper()
		switch v.(type) {
		case time.Time, time.Duration, *big.Rat, avro.Duration:
			t.Fatalf("%s: raw value is enriched %T (logical deser fired where it must not)", what, v)
		}
	}
	for _, fr := range customFrags() {
		for _, pos := range customPositions() {
			posSchema := pos.schema(fr.schema)
			if pos.label == "multibranch" {
				posSchema = fmt.Sprintf(`["null","boolean",%s,%s]`, fr.schema, customPad(fr))
				if _, err := avro.Parse(posSchema); err != nil {
					continue
				}
			}
			plain := avro.MustParse(posSchema)
			vin := pos.wrap(fr.enriched)
			plainWire, err := plain.AppendEncode(nil, vin)
			if err != nil {
				t.Fatalf("%s/%s plain encode: %v", fr.label, pos.label, err)
			}
			plainJSON, err := plain.AppendEncodeJSON(nil, vin)
			if err != nil {
				t.Fatalf("%s/%s plain encodeJSON: %v", fr.label, pos.label, err)
			}
			// Calibrate the raw underlying tree via a passive (suppress) decode.
			passive := avro.MustParse(posSchema, avro.CustomType{LogicalType: fr.logical})
			var rawTree any
			if _, err := passive.Decode(plainWire, &rawTree); err != nil {
				t.Fatalf("%s/%s raw calibration: %v", fr.label, pos.label, err)
			}

			// ---- decode-only: built-in encode (byte-identical to plain),
			// custom Decode boxes the raw underlying. ----
			t.Run(fr.label+"/"+pos.label+"/decode-only", func(t *testing.T) {
				ct := avro.CustomType{
					LogicalType: fr.logical,
					Decode:      func(v any, _ *avro.SchemaNode) (any, error) { return cbox{Raw: v}, nil },
				}
				s := avro.MustParse(posSchema, ct)
				// Encode is built-in => byte-identical wire and JSON to plain.
				if w, err := s.AppendEncode(nil, vin); err != nil || !bytes.Equal(w, plainWire) {
					t.Fatalf("decode-only encode not built-in: err=%v\n got=%x\nwant=%x", err, w, plainWire)
				}
				if j, err := s.AppendEncodeJSON(nil, vin); err != nil || !bytes.Equal(j, plainJSON) {
					t.Fatalf("decode-only encodeJSON not built-in: err=%v\n got=%s\nwant=%s", err, j, plainJSON)
				}
				// Decode boxes the raw underlying on both wire formats, equally.
				var aBin any
				if _, err := s.Decode(plainWire, &aBin); err != nil {
					t.Fatalf("decode-only binary decode: %v", err)
				}
				boxBin, ok := pos.unwrap(aBin).(cbox)
				if !ok {
					t.Fatalf("decode-only did not box (binary): %T", pos.unwrap(aBin))
				}
				notEnriched(t, boxBin.Raw, "decode-only binary")
				var aJSON any
				if err := s.DecodeJSON(plainJSON, &aJSON); err != nil {
					t.Fatalf("decode-only JSON decode: %v", err)
				}
				boxJSON, ok := pos.unwrap(aJSON).(cbox)
				if !ok {
					t.Fatalf("decode-only did not box (JSON): %T", pos.unwrap(aJSON))
				}
				if !matEqual(boxBin.Raw, boxJSON.Raw) {
					t.Fatalf("decode-only binary/JSON raw diverge:\n bin=%#v\njson=%#v", boxBin.Raw, boxJSON.Raw)
				}
			})

			// ---- encode-only: custom Encode unboxes to raw (built-in encode
			// suppressed), Decode is raw (suppressed). ----
			t.Run(fr.label+"/"+pos.label+"/encode-only", func(t *testing.T) {
				ct := avro.CustomType{
					LogicalType: fr.logical,
					Encode: func(v any, _ *avro.SchemaNode) (any, error) {
						if b, ok := v.(cbox); ok {
							return b.Raw, nil
						}
						return nil, avro.ErrSkipCustomType
					},
				}
				s := avro.MustParse(posSchema, ct)
				// Decode is suppressed => raw, identical to the passive schema.
				var aBin any
				if _, err := s.Decode(plainWire, &aBin); err != nil {
					t.Fatalf("encode-only binary decode: %v", err)
				}
				notEnriched(t, pos.unwrap(aBin), "encode-only binary decode")
				if !matEqual(aBin, rawTree) {
					t.Fatalf("encode-only decode not raw:\n got=%#v\nraw=%#v", aBin, rawTree)
				}
				// Encode the boxed raw tree: unbox => base encode => plain wire.
				boxed := boxRawTree(pos, rawTree)
				if w, err := s.AppendEncode(nil, boxed); err != nil || !bytes.Equal(w, plainWire) {
					t.Fatalf("encode-only boxed encode not raw-equivalent: err=%v\n got=%x\nwant=%x", err, w, plainWire)
				}
				// JSON encode of the boxed raw tree round-trips back to raw.
				jb, err := s.AppendEncodeJSON(nil, boxed)
				if err != nil {
					t.Fatalf("encode-only boxed encodeJSON: %v", err)
				}
				var jBack any
				if err := s.DecodeJSON(jb, &jBack); err != nil {
					t.Fatalf("encode-only JSON round-trip decode: %v\n j=%s", err, jb)
				}
				if !matEqual(jBack, rawTree) {
					t.Fatalf("encode-only JSON round-trip not raw:\n got=%#v\nraw=%#v", jBack, rawTree)
				}
			})
		}
	}
}

// boxRawTree wraps the inner (unwrapped) raw value of a position's raw tree in
// a cbox, leaving the surrounding structure intact. The encode-only callback
// unboxes exactly that inner value.
func boxRawTree(pos customPos, rawTree any) any {
	inner := pos.unwrap(rawTree)
	boxedInner := cbox{Raw: inner}
	switch pos.label {
	case "top", "nullunion", "multibranch":
		return boxedInner
	case "field":
		return map[string]any{"a": int64(4), "f": boxedInner}
	case "array":
		return []any{boxedInner, boxedInner}
	}
	return boxedInner
}

// ===========================================================================
// Layer 4: metadata-API agreement with the wire (assertion (c) completion).
//
// gMetadata pins Canonical/Fingerprint determinism. Here we pin the two
// remaining metadata surfaces: Fields[].Default and Root().Props. For
// Fields[].Default the contract is that the metadata default value, used as a
// field value, encodes to the same wire as resolution/auto fill. That is
// crossed with the resolution default-fill (writer lacks the field) and
// Resolve <-> CheckCompatibility agreement.
// ===========================================================================

func TestMatrix_GenerativeDefaultFill(t *testing.T) {
	kinds := []struct {
		label      string
		fieldType  string
		defaultLit string
	}{
		{"boolean", `"boolean"`, `true`},
		{"int", `"int"`, `7`},
		{"long", `"long"`, `9007199254740993`},
		{"float", `"float"`, `1.5`},
		{"double", `"double"`, `-2.25`},
		{"string", `"string"`, `"d"`},
		{"bytes", `"bytes"`, `"\u00ff"`},
		{"bytes-empty", `"bytes"`, `""`},
		{"enum", `{"type":"enum","name":"GDE","symbols":["A","B"]}`, `"B"`},
		{"fixed1", `{"type":"fixed","name":"GDF","size":1}`, `"\u00ab"`},
		{"fixed0", `{"type":"fixed","name":"GDF0","size":0}`, `""`},
		{"date", `{"type":"int","logicalType":"date"}`, `19723`},
		{"timestamp", `{"type":"long","logicalType":"timestamp-millis"}`, `1717243496789`},
		{"nullunion", `["null","int"]`, `null`},
		{"union-int-first", `["int","string"]`, `42`},
		{"array", `{"type":"array","items":"int"}`, `[1,2]`},
		{"map", `{"type":"map","values":"string"}`, `{"k":"v"}`},
		{"record", `{"type":"record","name":"GDR","fields":[{"name":"i","type":"int"}]}`, `{"i":3}`},
		{"empty-record", `{"type":"record","name":"GDER","fields":[]}`, `{}`},
	}
	for _, k := range kinds {
		t.Run(k.label, func(t *testing.T) {
			rSchema := fmt.Sprintf(`{"type":"record","name":"R","fields":[
				{"name":"pre","type":"string"},
				{"name":"f","type":%s,"default":%s}]}`, k.fieldType, k.defaultLit)
			wSchema := `{"type":"record","name":"R","fields":[{"name":"pre","type":"string"}]}`
			r := avro.MustParse(rSchema)
			w := avro.MustParse(wSchema)
			res, err := resolveBoth(t, w, r)
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}

			// Metadata observation: locate field "f" and its typed Default.
			root := r.Root()
			var fld *avro.SchemaField
			for i := range root.Fields {
				if root.Fields[i].Name == "f" {
					fld = &root.Fields[i]
				}
			}
			if fld == nil || !fld.HasDefault {
				t.Fatalf("metadata: field f missing or has no default; HasDefault must be true")
			}

			// (c) The metadata Default, used as the field value, must encode to
			// the same wire as the reader's own auto-fill of the missing field.
			autoWire, err := r.AppendEncode(nil, map[string]any{"pre": "p"})
			if err != nil {
				t.Fatalf("reader auto-fill encode: %v", err)
			}
			explicitWire, err := r.AppendEncode(nil, map[string]any{"pre": "p", "f": fld.Default})
			if err != nil {
				t.Fatalf("encode with metadata Default as the value: %v\ndefault=%#v", err, fld.Default)
			}
			if !bytes.Equal(autoWire, explicitWire) {
				t.Fatalf("metadata Fields[].Default disagrees with the wire:\n auto    =%x\n explicit=%x\n default =%#v", autoWire, explicitWire, fld.Default)
			}

			// Resolution default-fill lands on the same auto-fill wire. The
			// reader's JSON fill agrees too: the three fill paths converge.
			wWire, err := w.AppendEncode(nil, map[string]any{"pre": "p"})
			if err != nil {
				t.Fatalf("writer encode: %v", err)
			}
			var got map[string]any
			if _, err := res.Decode(wWire, &got); err != nil {
				t.Fatalf("resolved default fill: %v", err)
			}
			gotWire, err := r.AppendEncode(nil, got)
			if err != nil || !bytes.Equal(gotWire, autoWire) {
				t.Fatalf("resolution fill wire differs from auto-fill: err=%v\n got =%x\n auto=%x", err, gotWire, autoWire)
			}
			var jfill map[string]any
			if err := r.DecodeJSON([]byte(`{"pre":"p"}`), &jfill); err != nil {
				t.Fatalf("reader JSON fill: %v", err)
			}
			if !matEqual(got, jfill) {
				t.Fatalf("resolution fill diverges from JSON fill:\n res =%#v\n json=%#v", got, jfill)
			}
		})
	}
}

// TestMatrix_GenerativeUnionContainerDefaultFill is the durable net for the
// union-default metadata/wire class. When a union field's branches are
// containers holding a leaf and the field has a default, the branch+value the
// metadata selector reports must match the branch+value the wire auto-fill
// produces, on both wire formats. Two findings landed from the same uncovered
// cells: a float string->float coercion in a nested branch, and then an
// int64->int32 overflow wrap. Both stayed hidden because the prior nets drove
// only in-range values. Here we cross the boundary/overflow classes those miss.
//
// Wire-as-oracle (the AUDIT_CORE matrix contract). Per cell x container:
//   - Root().Schema() rebuild re-encodes the auto-fill byte-identically on both
//     wires. The severe surface: a wrapped or wrong-branch default silently
//     changes the schema's own wire through the documented "Root preserves all
//     metadata" round-trip. That is representation-agnostic, so it holds for a
//     logical leaf whose Default carries the raw Avro-native value.
//   - the direct JSON decode auto-fill agrees with the binary auto-fill.
//   - for non-logical leaves, Root().Fields[].Default equals the binary
//     auto-fill decode type-exactly, the pin the int64->int32 wrap violated.
//
// Each cell pairs a leaf branch with a value-admitting wider sibling so the
// schema parses. An overflow default the leaf rejects is held by the sibling,
// and the divergence surfaces. A same-class-rejecting sibling would reject at
// parse and hide the cell, which is exactly how these escaped.
func TestMatrix_GenerativeUnionContainerDefaultFill(t *testing.T) {
	for _, c := range udfCells() {
		for _, cont := range udfContainers() {
			t.Run(c.name+"/"+cont.name, func(t *testing.T) {
				branchA := fmt.Sprintf(`{"type":"record","name":"A","fields":[{"name":"x","type":%s},{"name":"n","type":"int"}]}`, cont.wrap(c.leaf))
				branchB := fmt.Sprintf(`{"type":"record","name":"B","fields":[{"name":"x","type":%s},{"name":"n","type":"int"}]}`, cont.wrap(c.sib))
				schema := fmt.Sprintf(`{"type":"record","name":"Outer","fields":[{"name":"f","type":[%s,%s],"default":%s}]}`,
					branchA, branchB, cont.def(c.defLit))
				udInvariant(t, schema, `{}`, map[string]any{}, udfIsLogical(c.leaf),
					func(s *avro.Schema, a1 map[string]any) [][2]any {
						return [][2]any{{s.Root().Fields[0].Default, a1["f"]}}
					})
			})
			// The same leaf and sibling as one union inside the default: f is
			// a record, and its field x holds [leaf, sibling] directly, as an
			// array's items, or as a map's values. The field after f is a
			// union we do supply, which both wires must still choose by the
			// value's Go type: a string is the string branch, not the enum.
			t.Run(c.name+"/"+cont.name+"/nested", func(t *testing.T) {
				union := "[" + c.leaf + "," + c.sib + "]"
				schema := fmt.Sprintf(`{"type":"record","name":"Outer","fields":[{"name":"f","type":`+
					`{"type":"record","name":"NU","fields":[{"name":"x","type":%s},{"name":"n","type":"int"}]},"default":%s},`+
					`{"name":"g","type":[{"type":"enum","name":"AfterEnum","symbols":["A","B"]},"string"]}]}`,
					cont.wrap(union), cont.def(c.defLit))
				udInvariant(t, schema, `{"g":"A"}`, map[string]any{"g": "A"}, udfIsLogical(c.leaf),
					func(s *avro.Schema, a1 map[string]any) [][2]any {
						return [][2]any{{s.Root().Fields[0].Default, a1["f"]}}
					})
			})
		}
	}
}

// TestMatrix_GenerativeUnionContainerDefaultFillRecursive runs the same
// union-default invariant when the leaf-bearing branch is a self-referential
// record. The default-fill and the metadata coercion then run through a type
// that references itself: the second-occurrence path flat schemas and the core
// matrix never reach. We drive two default depths. The shallow one declares the
// self-reference but never traverses it; the one-level-deep one walks the
// recursion, so the coercion fires at both levels. The leaf-bearing branch
// pairs with a value-admitting self-referential sibling whose x is the wider
// type. A boundary default the leaf rejects is then held by the sibling, and
// the cell is reachable.
func TestMatrix_GenerativeUnionContainerDefaultFillRecursive(t *testing.T) {
	// addNext appends a "next" field value to a {"x":...} default object.
	addNext := func(obj, next string) string { return strings.TrimSuffix(obj, "}") + `,"next":` + next + "}" }
	for _, c := range udfCells() {
		for _, cont := range udfContainers() {
			for _, depth := range []string{"shallow", "deep"} {
				t.Run(c.name+"/"+cont.name+"/"+depth, func(t *testing.T) {
					branchN := fmt.Sprintf(`{"type":"record","name":"N","fields":[{"name":"x","type":%s},{"name":"n","type":"int"},{"name":"next","type":["null","N"]}]}`, cont.wrap(c.leaf))
					branchS := fmt.Sprintf(`{"type":"record","name":"S","fields":[{"name":"x","type":%s},{"name":"n","type":"int"},{"name":"next","type":["null","S"]}]}`, cont.wrap(c.sib))
					inner := cont.def(c.defLit) // {"x":<container form>}
					def := addNext(inner, "null")
					if depth == "deep" {
						def = addNext(inner, addNext(inner, "null"))
					}
					schema := fmt.Sprintf(`{"type":"record","name":"Outer","fields":[{"name":"f","type":[%s,%s],"default":%s}]}`,
						branchN, branchS, def)
					udInvariant(t, schema, `{}`, map[string]any{}, udfIsLogical(c.leaf),
						func(s *avro.Schema, a1 map[string]any) [][2]any {
							return [][2]any{{s.Root().Fields[0].Default, a1["f"]}}
						})
				})
			}
		}
	}
}

// TestMatrix_GenerativeUnionContainerDefaultFillDiamond runs the same invariant
// when the union-default-bearing record DiaT is referenced from two positions
// (Outer{a:DiaT, b:DiaT}). DiaT is defined at field a and is a bare name
// reference at field b. That reaches the second-occurrence reference path,
// where the cache self-ref and type-alias cross-record bugs lived, for the
// default-fill class. The wire must fill both a.f and b.f from DiaT's default,
// since the reference resolves to the definition's default. Root() carries the
// default on the definition (Fields[0]; a bare reference correctly surfaces as
// a name node with no inline fields, so it is not separately asserted).
// Root().Schema() must re-emit DiaT as one definition plus a reference,
// byte-identically, neither duplicated nor renamed.
func TestMatrix_GenerativeUnionContainerDefaultFillDiamond(t *testing.T) {
	for _, c := range udfCells() {
		for _, cont := range udfContainers() {
			t.Run(c.name+"/"+cont.name, func(t *testing.T) {
				recA := fmt.Sprintf(`{"type":"record","name":"DiaA","fields":[{"name":"x","type":%s},{"name":"n","type":"int"}]}`, cont.wrap(c.leaf))
				recB := fmt.Sprintf(`{"type":"record","name":"DiaB","fields":[{"name":"x","type":%s},{"name":"n","type":"int"}]}`, cont.wrap(c.sib))
				tdef := fmt.Sprintf(`{"type":"record","name":"DiaT","fields":[{"name":"f","type":[%s,%s],"default":%s}]}`,
					recA, recB, cont.def(c.defLit))
				schema := fmt.Sprintf(`{"type":"record","name":"Outer","fields":[{"name":"a","type":%s},{"name":"b","type":"DiaT"}]}`, tdef)
				fill := map[string]any{"a": map[string]any{}, "b": map[string]any{}}
				_, a1, rebuilt := udInvariant(t, schema, `{"a":{},"b":{}}`, fill, udfIsLogical(c.leaf),
					func(s *avro.Schema, a1 map[string]any) [][2]any {
						// The definition (Fields[0]=a -> DiaT -> f) carries the default.
						defT := s.Root().Fields[0].Type.Fields[0].Default
						return [][2]any{{defT, a1["a"].(map[string]any)["f"]}}
					})
				// Reference path (every leaf, incl. logical): b.f must auto-fill from
				// the same default the definition's a.f did.
				aw := a1["a"].(map[string]any)["f"]
				if bw := a1["b"].(map[string]any)["f"]; !matEqual(bw, aw) {
					t.Errorf("reference branch b.f auto-fill diverges from definition a.f:\n  a.f = %#v\n  b.f = %#v", aw, bw)
				}
				// Structural: the rebuild defines DiaT exactly once (one definition + a
				// reference, not duplicated/renamed) and re-parses.
				if n := strings.Count(rebuilt.String(), `"name":"DiaT"`); n != 1 {
					t.Errorf("rebuild defines DiaT %d times, want 1 (one definition + a reference):\n  %s", n, rebuilt.String())
				}
				if _, err := avro.Parse(rebuilt.String()); err != nil {
					t.Errorf("rebuilt schema does not re-parse (duplicate/renamed type?): %v", err)
				}
			})
		}
	}
}

// udfCell is a leaf branch paired with a value-admitting wider/other sibling
// and a default literal spanning the in-range and boundary/overflow value
// classes. The three shape tests above share this table so flat, recursive, and
// diamond cross the identical (leaf × value-class × container) axes.
type udfCell struct{ name, leaf, sib, defLit string }

func udfCells() []udfCell {
	return []udfCell{
		// int: in-range, both int32 boundaries, and the two overflow forms of
		// the int64->int32 wrap. MaxInt32+1 wraps to a negative and 2^32 to a
		// deceptively valid 0. The leaf branch must reject both, and the
		// sibling long holds it.
		{"int_in_range", `"int"`, `"long"`, `42`},
		{"int_max", `"int"`, `"long"`, `2147483647`},
		{"int_min", `"int"`, `"long"`, `-2147483648`},
		{"int_overflow_negwrap", `"int"`, `"long"`, `2147483648`},
		{"int_overflow_zerowrap", `"int"`, `"long"`, `4294967296`},
		// long: in-range, both int64 boundaries, beyond-int64 (sibling double holds it).
		{"long_in_range", `"long"`, `"double"`, `42`},
		{"long_max", `"long"`, `"double"`, `9223372036854775807`},
		{"long_min", `"long"`, `"double"`, `-9223372036854775808`},
		{"long_beyond_int64", `"long"`, `"double"`, `99999999999999999999`},
		// float/double overflow is lossy-by-destination (float32->±Inf) and
		// consistent on both surfaces. It is a control that must NOT be
		// "fixed" to reject like the int arm.
		{"float_in_range", `"float"`, `"double"`, `1.5`},
		{"float_overflow_inf", `"float"`, `"double"`, `1e300`},
		{"double_in_range", `"double"`, `"string"`, `1.5`},
		{"double_large", `"double"`, `"string"`, `1e300`},
		// stringy leaves vs a string sibling: in-range picks the leaf, the boundary
		// (codepoint>0xFF / wrong fixed size / enum non-member) picks the sibling.
		{"bytes_in_range", `"bytes"`, `"string"`, `"Aÿ"`},
		{"bytes_codepoint_over_0xFF", `"bytes"`, `"string"`, `"Ā"`},
		{"fixed_right_size", `{"type":"fixed","name":"FX","size":2}`, `"string"`, `"AB"`},
		{"fixed_wrong_size", `{"type":"fixed","name":"FX","size":4}`, `"string"`, `"AB"`},
		{"enum_member", `{"type":"enum","name":"EN","symbols":["A","B"]}`, `"string"`, `"A"`},
		{"enum_nonmember", `{"type":"enum","name":"EN","symbols":["A","B"]}`, `"string"`, `"Z"`},
		// fixed vs a bytes sibling: both hold a []byte once parsed, as enum
		// and string both hold a string, so the value's Go type alone names
		// the sibling.
		{"fixed_right_size_bytes_sibling", `{"type":"fixed","name":"FX","size":2}`, `"bytes"`, `"AB"`},
		{"fixed_wrong_size_bytes_sibling", `{"type":"fixed","name":"FX","size":4}`, `"bytes"`, `"AB"`},
		{"string_any", `"string"`, `"bytes"`, `"hello"`},
		// logical leaf (long-backed): Default surfaces the raw long while the
		// wire decodes time.Time. The representation-agnostic rebuild and the
		// JSON agreement check that.
		{"timestamp_millis_in_range", `{"type":"long","logicalType":"timestamp-millis"}`, `"double"`, `1717243496789`},
		{"timestamp_millis_beyond_int64", `{"type":"long","logicalType":"timestamp-millis"}`, `"double"`, `99999999999999999999`},
	}
}

func udfIsLogical(leaf string) bool { return strings.Contains(leaf, "logicalType") }

// udfContainer holds the leaf as a record field "x"'s value, at one of three
// container depths. A union of two such records stays legal, where a union
// cannot hold two arrays or two maps directly. Each record also has an int
// field "n", so a Default that skips narrowing carries a json.Number beside
// the leaf.
type udfContainer struct {
	name string
	wrap func(leaf string) string // the branch field "x"'s type
	def  func(lit string) string  // the default literal in field-"x" container form
}

func udfContainers() []udfContainer {
	return []udfContainer{
		{"record_field", func(l string) string { return l }, func(lit string) string { return `{"x":` + lit + `,"n":1}` }},
		{"array_element", func(l string) string { return `{"type":"array","items":` + l + `}` }, func(lit string) string { return `{"x":[` + lit + `],"n":1}` }},
		{"map_value", func(l string) string { return `{"type":"map","values":` + l + `}` }, func(lit string) string { return `{"x":{"k":` + lit + `},"n":1}` }},
	}
}

// udInvariant runs the wire-as-oracle union-default invariant for one composed
// default-fill schema. The flat, recursive, and diamond shape tests above all
// share it. The binary auto-fill decode of fillVal, an empty outer whose
// missing nested defaults materialize, is canonical; fillJSON is its JSON form
// for the direct DecodeJSON fill. metaPairs returns, per metadata surface under
// test, the (Root-derived Default, wire-decoded value) pair that must match
// type-exactly for a non-logical leaf. We call metaPairs twice, so it must
// call Root each time. A logical leaf surfaces the raw
// Avro-native value, so the rebuild + JSON-decode checks cover
// it instead. We return the parsed schema, the canonical decode, and the
// metadata rebuild, so a caller can add shape-specific checks: the diamond's
// reference path + one-definition structure.
func udInvariant(t *testing.T, schema, fillJSON string, fillVal map[string]any, logical bool,
	metaPairs func(s *avro.Schema, a1 map[string]any) [][2]any) (*avro.Schema, map[string]any, *avro.Schema) {
	t.Helper()
	s, err := avro.Parse(schema)
	if err != nil {
		t.Fatalf("parse: %v\n  %s", err, schema)
	}
	w1, err := s.Encode(fillVal)
	if err != nil {
		t.Fatalf("binary auto-fill encode: %v", err)
	}
	var a1 map[string]any
	avrotest.MustDecode(t, s, w1, &a1)
	j1, err := s.AppendEncodeJSON(nil, fillVal)
	if err != nil {
		t.Fatalf("json auto-fill encode: %v", err)
	}

	// Both wires fill the same union branch. The bare JSON form does not
	// name a branch, so we compare the tagged forms: the JSON encode's own
	// tags against the tags a decode of the binary wire reports.
	jt, err := s.AppendEncodeJSON(nil, fillVal, avro.TaggedUnions())
	if err != nil {
		t.Fatalf("tagged json auto-fill encode: %v", err)
	}
	var fromJSON, fromBinary any
	if err := s.DecodeJSON(jt, &fromJSON, avro.TaggedUnions()); err != nil {
		t.Fatalf("decode of the tagged json auto-fill %s: %v", jt, err)
	}
	if _, err := s.Decode(w1, &fromBinary, avro.TaggedUnions()); err != nil {
		t.Fatalf("tagged decode of the binary auto-fill: %v", err)
	}
	if !matEqual(fromJSON, fromBinary) {
		t.Errorf("JSON auto-fill names a different union branch than binary:\n  json   = %s\n  binary = %#v", jt, fromBinary)
	}

	// Non-logical: Root().Default equals the binary auto-fill decode, type-exactly
	// (the direct metadata pin the int64->int32 wrap violated).
	if !logical {
		for _, pr := range metaPairs(s, a1) {
			if meta, wire := pr[0], pr[1]; !matEqual(wire, meta) {
				t.Errorf("Root().Default disagrees with the binary auto-fill (wrong branch/value):\n  wire = %#v\n  meta = %#v", wire, meta)
			}
		}
	}

	// Direct JSON decode auto-fill agrees with the binary auto-fill. A direct
	// DecodeJSON of the empty outer materializes the stored default via
	// applyFieldDefault. That is NOT a JSON encode->decode round-trip, which on
	// these overlapping record branches would hit the documented bare
	// untagged-union first-match loss.
	var dj map[string]any
	if err := s.DecodeJSON([]byte(fillJSON), &dj); err != nil {
		t.Fatalf("json decode auto-fill: %v", err)
	}
	if !matEqual(dj, a1) {
		t.Errorf("JSON decode auto-fill disagrees with binary:\n  bin  = %#v\n  json = %#v", a1, dj)
	}

	// Root().Schema() rebuild re-encodes the auto-fill byte-identically on both
	// wire formats. The severe surface: a wrapped or wrong-branch default
	// silently changes the schema's own wire through the documented metadata
	// round-trip. This is representation-agnostic, so it covers logical leaves.
	rn := s.Root()
	rebuilt, err := rn.Schema()
	if err != nil {
		t.Fatalf("Root().Schema(): %v", err)
	}
	rw, err := rebuilt.Encode(fillVal)
	if err != nil {
		t.Fatalf("rebuilt binary auto-fill: %v", err)
	}
	if !bytes.Equal(rw, w1) {
		t.Errorf("Root().Schema() binary rebuild auto-fill = %x, want %x (rebuilt default selects a different branch/value)", rw, w1)
	}
	rj, err := rebuilt.AppendEncodeJSON(nil, fillVal)
	if err != nil {
		t.Fatalf("rebuilt json auto-fill: %v", err)
	}
	if !bytes.Equal(rj, j1) {
		t.Errorf("Root().Schema() JSON rebuild auto-fill = %s, want %s (original)", rj, j1)
	}

	// Root hands back a copy, so writing through one Default must not reach
	// the next Root.
	if !logical {
		for _, pr := range metaPairs(s, a1) {
			udScribble(pr[0])
		}
		for _, pr := range metaPairs(s, a1) {
			if meta, wire := pr[0], pr[1]; !matEqual(wire, meta) {
				t.Errorf("writing through one Root().Default reached the next Root:\n  wire = %#v\n  meta = %#v", wire, meta)
			}
		}
	}
	return s, a1, rebuilt
}

// udScribble overwrites every byte, slice element, and map value in v.
func udScribble(v any) {
	switch x := v.(type) {
	case []byte:
		for i := range x {
			x[i] ^= 0xff
		}
	case []any:
		for i := range x {
			udScribble(x[i])
			x[i] = "scribbled"
		}
	case map[string]any:
		for k := range x {
			udScribble(x[k])
			x[k] = "scribbled"
		}
	}
}

// TestMatrix_GenerativeProps pins Root().Props / Fields[].Props. They observe
// the parsed custom attributes, survive the metadata rebuild, and are stripped
// by Parsing Canonical Form, so they never perturb the fingerprint.
func TestMatrix_GenerativeProps(t *testing.T) {
	schema := `{"type":"record","name":"R","myrec":"v1","fields":[
		{"name":"f","type":"int","myfield":42},
		{"name":"g","type":{"type":"array","items":"long"},"tags":["a","b"]}]}`
	s := avro.MustParse(schema)
	root := s.Root()
	if root.Props["myrec"] != "v1" {
		t.Fatalf("Root().Props[myrec]=%#v want \"v1\"", root.Props["myrec"])
	}
	if len(root.Fields) != 2 || root.Fields[0].Props["myfield"] == nil {
		t.Fatalf("Fields[0].Props[myfield] missing: %#v", root.Fields[0].Props)
	}
	// PCF strips props: the fingerprint of the propful schema equals that of the
	// prop-stripped one.
	bare := avro.MustParse(`{"type":"record","name":"R","fields":[
		{"name":"f","type":"int"},
		{"name":"g","type":{"type":"array","items":"long"}}]}`)
	if !bytes.Equal(s.Fingerprint(avro.NewRabin()), bare.Fingerprint(avro.NewRabin())) {
		t.Fatalf("props perturb the canonical fingerprint:\n propful=%s\n bare   =%s", s.Canonical(), bare.Canonical())
	}
	// The rebuild preserves the props (observation survives a round-trip).
	rebuilt := avrotest.MustNodeSchema(t, root)
	rr := rebuilt.Root()
	if rr.Props["myrec"] != "v1" || rr.Fields[0].Props["myfield"] == nil {
		t.Fatalf("rebuild dropped props: root=%#v field=%#v", rr.Props, rr.Fields[0].Props)
	}
}

// ===========================================================================
// Layer 6: promotion decode-flavor x boundary values.
//
// matrix_evolution and matrix_typed cover the resolved/promoted decode-flavor
// with normal values. Here we add the boundary axis they omit, where promotion
// is width-changing and so value-lossy by design: int->float of MaxInt32
// rounds, long->double of 2^53+1 rounds, and float->double of a signaling NaN
// quiets the payload.
//
// The invariant is calibration-anchored, not bit-preserving. The resolved read
// of the writer wire, re-encoded against the reader, must equal the reader's
// own encoding of the Go-level promotion of the same value. The codec promotes
// exactly as a plain Go conversion would, with no extra corruption.
// ===========================================================================

func goPromote(wk, rk string, v any) any {
	switch wk + "->" + rk {
	case "int->long":
		return int64(v.(int32))
	case "int->float":
		return float32(v.(int32))
	case "int->double":
		return float64(v.(int32))
	case "long->float":
		return float32(v.(int64))
	case "long->double":
		return float64(v.(int64))
	case "float->double":
		return float64(v.(float32))
	case "string->bytes":
		return []byte(v.(string))
	case "bytes->string":
		return string(v.([]byte))
	}
	panic("no promotion " + wk + "->" + rk)
}

func TestMatrix_GenerativePromotionBoundary(t *testing.T) {
	pairs := []struct {
		wk, rk string
		vals   []any // writer-typed boundary values
	}{
		{"int", "long", []any{int32(math.MaxInt32), int32(math.MinInt32), int32(0)}},
		{"int", "float", []any{int32(math.MaxInt32), int32(math.MinInt32), int32(1 << 24), int32(1<<24 + 1)}},
		{"int", "double", []any{int32(math.MaxInt32), int32(math.MinInt32)}},
		{"long", "float", []any{int64(math.MaxInt64), int64(math.MinInt64)}},
		{"long", "double", []any{int64(1<<53 + 1), int64(math.MaxInt64), int64(math.MinInt64)}},
		{"float", "double", []any{float32(1.5), float32(math.Inf(1)), float32(math.Inf(-1)), float32(math.NaN()), sNaN32, float32(math.MaxFloat32), float32(math.Copysign(0, -1))}},
		{"string", "bytes", []any{"", "x", strings.Repeat("s", 70000)}},
		{"bytes", "string", []any{[]byte{}, []byte("y"), bytes.Repeat([]byte{0x41}, 70000)}},
	}
	// Representative contexts: top plus the per-element/per-field dispatches.
	ctxs := []struct {
		label  string
		schema func(kind string) string
		wrap   func(v any) any
	}{
		{"top", func(k string) string { return fmt.Sprintf("%q", k) }, func(v any) any { return v }},
		{"array", func(k string) string { return fmt.Sprintf(`{"type":"array","items":%q}`, k) }, func(v any) any { return []any{v, v} }},
		{"field", func(k string) string {
			return fmt.Sprintf(`{"type":"record","name":"PR","fields":[{"name":"f","type":%q}]}`, k)
		}, func(v any) any { return map[string]any{"f": v} }},
	}
	for _, p := range pairs {
		for _, cx := range ctxs {
			t.Run(fmt.Sprintf("%s->%s/%s", p.wk, p.rk, cx.label), func(t *testing.T) {
				w := avro.MustParse(cx.schema(p.wk))
				r := avro.MustParse(cx.schema(p.rk))
				res, err := resolveBoth(t, w, r)
				if err != nil {
					t.Fatalf("Resolve: %v", err)
				}
				for _, v := range p.vals {
					wire, err := w.AppendEncode(nil, cx.wrap(v))
					if err != nil {
						t.Fatalf("writer encode %v: %v", v, err)
					}
					var got any
					if _, err := res.Decode(wire, &got); err != nil {
						t.Fatalf("resolved decode %v: %v", v, err)
					}
					// Oracle: the reader's own encoding of the Go-level promotion.
					wantWire, err := r.AppendEncode(nil, cx.wrap(goPromote(p.wk, p.rk, v)))
					if err != nil {
						t.Fatalf("reader encode promoted %v: %v", v, err)
					}
					gotWire, err := r.AppendEncode(nil, got)
					if err != nil {
						t.Fatalf("re-encode promoted %v: %v", v, err)
					}
					if !bytes.Equal(gotWire, wantWire) {
						t.Fatalf("promotion %s->%s of %v (%s): wire diverges from Go-level promotion:\n got =%x\n want=%x\n value=%#v", p.wk, p.rk, v, cx.label, gotWire, wantWire, got)
					}
				}
			})
		}
	}
}

// ===========================================================================
// Layer 7: the json.Number overflow boundary input (the "1e1000" axis value).
//
// gtypes covers the ±Inf value. Here we cover the textual overflow input that
// must narrow to ±Inf. json.Number is a valid encode input and a bare JSON
// number a valid decode input. So "1e1000" exercises a distinct narrow-to-Inf
// path on the float/double arms, and an exact-or-reject path on the int/long
// arms. Oracle: the Go-parsed value's bits (float) or exact zigzag (integer),
// computed independently of the codec.
// ===========================================================================

func TestMatrix_GenerativeJSONNumberBoundary(t *testing.T) {
	parseF64 := func(s string) float64 { f, _ := strconv.ParseFloat(s, 64); return f }
	floatCases := []struct {
		schema string
		oracle func(s string) []byte
	}{
		{`"double"`, func(s string) []byte { return leF64(parseF64(s)) }},
		{`"float"`, func(s string) []byte { return leF32(float32(parseF64(s))) }},
	}
	floatInputs := []string{"1e1000", "-1e1000", "1.5", "0", "9007199254740993"}
	for _, fc := range floatCases {
		s := avro.MustParse(fc.schema)
		for _, in := range floatInputs {
			t.Run(fc.schema+"/"+in, func(t *testing.T) {
				// Binary encode of json.Number narrows to the IEEE bits.
				w, err := s.AppendEncode(nil, jsonNum(in))
				if err != nil {
					t.Fatalf("encode json.Number(%s): %v", in, err)
				}
				if want := fc.oracle(in); !bytes.Equal(w, want) {
					t.Fatalf("json.Number(%s) binary diverges from Go-parsed oracle:\n got=%x\nwant=%x", in, w, want)
				}
				// Bare-number JSON decode into *any narrows the same way. The
				// decoded value re-encodes onto the same wire.
				var dec any
				if err := s.DecodeJSON([]byte(in), &dec); err != nil {
					t.Fatalf("decodeJSON bare number %s: %v", in, err)
				}
				w2, err := s.AppendEncode(nil, dec)
				if err != nil || !bytes.Equal(w2, w) {
					t.Fatalf("bare-number JSON decode re-encode differs: err=%v\n got=%x\n want=%x", err, w2, w)
				}
			})
		}
	}

	// Integer arms: 2^53+1 is exact; 1e1000 (a non-integer overflow) must reject
	// with a bounded error, not silently truncate.
	t.Run("long/2^53+1-exact", func(t *testing.T) {
		s := avro.MustParse(`"long"`)
		w, err := s.AppendEncode(nil, jsonNum("9007199254740993"))
		if err != nil || !bytes.Equal(w, appendZig(nil, 1<<53+1)) {
			t.Fatalf("long json.Number 2^53+1 not exact: err=%v w=%x", err, w)
		}
	})
	for _, sc := range []string{`"int"`, `"long"`} {
		t.Run(sc+"/1e1000-rejects", func(t *testing.T) {
			s := avro.MustParse(sc)
			if _, err := s.AppendEncode(nil, jsonNum("1e1000")); err == nil {
				t.Fatalf("%s accepted overflow json.Number 1e1000 (must reject)", sc)
			}
		})
	}
}

// ===========================================================================
// Pointer-indirection depth x container context.
//
// The codec peels a pointer/interface chain on both the encode input and the
// decode target, capped at maxIndirectDepth pointers. A chain bottoming at a
// non-pointer base within the cap is accepted, one pointer more rejected. That
// single cap must hold at every context and across every path: binary encode,
// JSON encode, natural and resolved decode of both wires. Otherwise a wire one
// path emits is one another path refuses. The bug shape is a context-local peel
// that drifts by re-indirecting an already-peeled value: a union target
// indirected at two stages, or a container element unwrapped one level inline
// then handed to a full-budget indirect. Such a drift is invisible to
// round-trip-from-typed-input, where the input never nests past the cap, and to
// value/wire sweeps, where depth carries no wire bytes. Only crossing depth
// with context exposes it.
//
// We cross depth {0, 1, at-cap, past-cap} x context {top, record field, any
// record field, any field of a null union, 2-branch null union, 3+-branch
// union, array, map} x base primitive x {binary, JSON} encode x {binary, JSON}
// wire x {natural, resolved} decode. That asserts (a) all six paths agree on
// accept/reject against the explicit cap, so a "reject everything" regression
// is caught too, (b) an accepted value round-trips to the identical base on
// every path, and (c) pointer wrapping is wire-invariant.
// ===========================================================================

// ptrIndirectCap mirrors the package-internal maxIndirectDepth (reflect.go):
// the most pointers the codec peels, where an interface in the chain counts
// none. A chain bottoming at a non-pointer base within this many pointers
// round-trips on every path; one pointer more is rejected on every path. If
// the internal cap changes, the past-cap entry in the depth list below changes
// with it.
const ptrIndirectCap = 5

// ptrTypeOf wraps base in depth pointer levels (depth 0 => base unchanged).
func ptrTypeOf(base reflect.Type, depth int) reflect.Type {
	for range depth {
		base = reflect.PointerTo(base)
	}
	return base
}

// ptrChain wraps sample in depth non-nil pointer levels (depth 0 => sample).
func ptrChain(sample reflect.Value, depth int) reflect.Value {
	for range depth {
		p := reflect.New(sample.Type())
		p.Elem().Set(sample)
		sample = p
	}
	return sample
}

// derefAll fully dereferences a pointer/interface chain to its base value.
func derefAll(v reflect.Value) reflect.Value {
	for v.IsValid() && (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) {
		if v.IsNil() {
			return v
		}
		v = v.Elem()
	}
	return v
}

// ptrValEq compares a peeled base against the expected sample by type+value.
// DeepEqual rather than ==, so a slice sample compares by content.
func ptrValEq(got, want reflect.Value) bool {
	return got.IsValid() && got.Type() == want.Type() && reflect.DeepEqual(got.Interface(), want.Interface())
}

// ptrBase is one primitive base type for the pointer-indirection axis.
type ptrBase struct {
	label  string        // the Avro kind, or the logical type when there is one; several Go carriers share one
	avro   string        // the Avro schema text for this primitive
	sample reflect.Value // a representative non-zero value of the Go base type
	pad    string        // a union padding branch, token-class-distinct from avro
	wire   []byte        // the sample's binary encoding, written by hand
}

const (
	ptrRow       = `{"type":"record","name":"PtrRow","fields":[{"name":"a","type":"long"},{"name":"b","type":"string"}]}`
	ptrFixed3    = `{"type":"fixed","name":"PtrFix3","size":3}`
	ptrTimestamp = `{"type":"long","logicalType":"timestamp-micros"}`
	ptrDate      = `{"type":"int","logicalType":"date"}`
	ptrTime      = `{"type":"long","logicalType":"time-micros"}`
	ptrDuration  = `{"type":"fixed","name":"PtrDur","size":12,"logicalType":"duration"}`
)

func ptrBases() []ptrBase {
	// pad is token-class-distinct from the base so a 3+-branch union dispatches
	// the sample to its own branch, never the pad. Digit-class bases pad with a
	// string; string/boolean/bytes/fixed bases pad with a long.
	//
	// The byte carriers cross the three copies the byte encoders choose
	// between: a slice, an exact-uint8 array, and a named-byte-element array.
	// Depth 0 holds the carrier in an any, where it is not addressable; every
	// deeper chain makes it addressable.
	return []ptrBase{
		{"int", `"int"`, reflect.ValueOf(int32(7)), `"string"`, []byte{0x0e}},
		{"long", `"long"`, reflect.ValueOf(int64(7)), `"string"`, []byte{0x0e}},
		{"float", `"float"`, reflect.ValueOf(float32(1.5)), `"string"`, []byte{0x00, 0x00, 0xc0, 0x3f}},
		{"double", `"double"`, reflect.ValueOf(float64(1.5)), `"string"`, []byte{0, 0, 0, 0, 0, 0, 0xf8, 0x3f}},
		{"string", `"string"`, reflect.ValueOf("v"), `"long"`, []byte{0x02, 'v'}},
		{"boolean", `"boolean"`, reflect.ValueOf(true), `"long"`, []byte{0x01}},
		{"bytes", `"bytes"`, reflect.ValueOf([]byte{0xa1, 0xb2, 0xc3}), `"long"`, []byte{0x06, 0xa1, 0xb2, 0xc3}},
		{"bytes", `"bytes"`, reflect.ValueOf([3]byte{0xa1, 0xb2, 0xc3}), `"long"`, []byte{0x06, 0xa1, 0xb2, 0xc3}},
		{"bytes", `"bytes"`, reflect.ValueOf(nbeFix3{0xa1, 0xb2, 0xc3}), `"long"`, []byte{0x06, 0xa1, 0xb2, 0xc3}},
		{"fixed", ptrFixed3, reflect.ValueOf([]byte{0xa1, 0xb2, 0xc3}), `"long"`, []byte{0xa1, 0xb2, 0xc3}},
		{"fixed", ptrFixed3, reflect.ValueOf([3]byte{0xa1, 0xb2, 0xc3}), `"long"`, []byte{0xa1, 0xb2, 0xc3}},
		{"fixed", ptrFixed3, reflect.ValueOf(nbeFix3{0xa1, 0xb2, 0xc3}), `"long"`, []byte{0xa1, 0xb2, 0xc3}},
		// The logical carriers wider than a word. The encoders read one in
		// place when it is addressable, which every chain past depth 0 makes
		// it. The wires are 2026-11-11T12:00:00Z in microseconds, 2026-11-11
		// in days, and 90 minutes in microseconds.
		{"timestamp-micros", ptrTimestamp, reflect.ValueOf(time.Date(2026, 11, 11, 12, 0, 0, 0, time.UTC)), `"string"`,
			[]byte{0x80, 0xc0, 0xbd, 0xf3, 0xdd, 0xff, 0xaf, 0x06}},
		{"date", ptrDate, reflect.ValueOf(time.Date(2026, 11, 11, 0, 0, 0, 0, time.UTC)), `"string"`, []byte{0xc0, 0xc4, 0x02}},
		{"time-micros", ptrTime, reflect.ValueOf(90 * time.Minute), `"string"`, []byte{0x80, 0xd8, 0xeb, 0x9d, 0x28}},
		{"duration", ptrDuration, reflect.ValueOf(avro.Duration{Months: 1, Days: 2, Milliseconds: 3}), `"long"`,
			[]byte{1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0}},
		// An ArrayRecord, in every context and behind every
		// chain: the long 7, then the string "v".
		{"record", ptrRow, reflect.ValueOf(avro.ArrayRecord{int64(7), "v"}), `"long"`, []byte{0x0e, 0x02, 'v'}},
	}
}

// ptrCtx composes a base primitive into a context that holds it in one or more
// pointer-depth-D slots. It builds the encode input, a fresh decode target, and
// a round-trip checker for that context.
type ptrCtx struct {
	label  string
	schema func(b ptrBase) string
	wire   func(b ptrBase) []byte                   // the context's binary encoding, built by hand from b.wire
	input  func(b ptrBase, depth int) reflect.Value // context-shaped encode input
	target func(b ptrBase, depth int) reflect.Value // a *context-shaped fresh decode target
	check  func(t *testing.T, b ptrBase, target reflect.Value)
	// naturalOnly is set where the target has a value the decode follows,
	// which realResolved does not pass on, so only the natural decodes run.
	naturalOnly bool
}

// ptrFieldStruct is a one-field record struct whose field is a depth-deep
// pointer chain over the base, avro-tagged to the schema field "f".
func ptrFieldStruct(b ptrBase, depth int) reflect.Type {
	return reflect.StructOf([]reflect.StructField{
		{Name: "F", Type: ptrTypeOf(b.sample.Type(), depth), Tag: `avro:"f"`},
	})
}

// anyField is the context of a record field of type any that has the chain,
// where an interface counts no level of the cap. The field's type is what
// typ returns, and its wire is prefix and then the base's. The target's any
// has a chain to a zero base, which the decode follows; at depth 0 it has the
// zero base, which the decode replaces with a value of its own Go type, so we
// compare what the target encodes to.
func anyField(label string, typ func(b ptrBase) string, prefix []byte) ptrCtx {
	type rec struct {
		F any `avro:"f"`
	}
	schema := func(b ptrBase) string {
		return fmt.Sprintf(`{"type":"record","name":"PtrRec","fields":[{"name":"f","type":%s}]}`, typ(b))
	}
	wire := func(b ptrBase) []byte { return append(slices.Clip(prefix), b.wire...) }
	return ptrCtx{
		label:  label,
		schema: schema,
		wire:   wire,
		input: func(b ptrBase, depth int) reflect.Value {
			return reflect.ValueOf(rec{ptrChain(b.sample, depth).Interface()})
		},
		target: func(b ptrBase, depth int) reflect.Value {
			return reflect.ValueOf(&rec{ptrChain(reflect.New(b.sample.Type()).Elem(), depth).Interface()})
		},
		check: func(t *testing.T, b ptrBase, target reflect.Value) {
			t.Helper()
			if got, err := avro.MustParse(schema(b)).Encode(target.Interface()); err != nil || !bytes.Equal(got, wire(b)) {
				t.Fatalf("%s round-trip encodes to %x, %v; want %x", label, got, err, wire(b))
			}
		},
		naturalOnly: true,
	}
}

func ptrCtxs() []ptrCtx {
	stringType := reflect.TypeOf("")
	// top / 2-branch null union / 3+-branch union all carry the chain as the
	// value itself; only the schema (and thus the decode dispatch) differs.
	chainTop := func(b ptrBase, depth int) reflect.Value { return ptrChain(b.sample, depth) }
	newChain := func(b ptrBase, depth int) reflect.Value { return reflect.New(ptrTypeOf(b.sample.Type(), depth)) }
	checkTop := func(t *testing.T, b ptrBase, target reflect.Value) {
		t.Helper()
		if got := derefAll(target.Elem()); !ptrValEq(got, b.sample) {
			t.Fatalf("round-trip mismatch: got %v, want %v", safeIface(got), b.sample)
		}
	}
	return []ptrCtx{
		{
			label:  "top",
			schema: func(b ptrBase) string { return b.avro },
			wire:   func(b ptrBase) []byte { return b.wire },
			input:  chainTop, target: newChain, check: checkTop,
		},
		{
			label:  "union-null2",
			schema: func(b ptrBase) string { return fmt.Sprintf(`["null",%s]`, b.avro) },
			wire:   func(b ptrBase) []byte { return append([]byte{0x02}, b.wire...) }, // branch 1
			input:  chainTop, target: newChain, check: checkTop,
		},
		{
			label:  "union-multi",
			schema: func(b ptrBase) string { return fmt.Sprintf(`["null",%s,%s]`, b.avro, b.pad) },
			wire:   func(b ptrBase) []byte { return append([]byte{0x02}, b.wire...) }, // branch 1
			input:  chainTop, target: newChain, check: checkTop,
		},
		{
			label: "field",
			schema: func(b ptrBase) string {
				return fmt.Sprintf(`{"type":"record","name":"PtrRec","fields":[{"name":"f","type":%s}]}`, b.avro)
			},
			wire: func(b ptrBase) []byte { return b.wire },
			input: func(b ptrBase, depth int) reflect.Value {
				v := reflect.New(ptrFieldStruct(b, depth)).Elem()
				v.Field(0).Set(ptrChain(b.sample, depth))
				return v
			},
			target: func(b ptrBase, depth int) reflect.Value { return reflect.New(ptrFieldStruct(b, depth)) },
			check: func(t *testing.T, b ptrBase, target reflect.Value) {
				t.Helper()
				if got := derefAll(target.Elem().Field(0)); !ptrValEq(got, b.sample) {
					t.Fatalf("field round-trip mismatch: got %v, want %v", safeIface(got), b.sample)
				}
			},
		},
		anyField("any-field", func(b ptrBase) string { return b.avro }, nil),
		anyField("any-field-union-null2", func(b ptrBase) string { return fmt.Sprintf(`["null",%s]`, b.avro) }, []byte{0x02}),
		{
			label:  "array",
			schema: func(b ptrBase) string { return fmt.Sprintf(`{"type":"array","items":%s}`, b.avro) },
			wire: func(b ptrBase) []byte { // one block of 2 items, then the end marker
				return append(append(append([]byte{0x04}, b.wire...), b.wire...), 0x00)
			},
			input: func(b ptrBase, depth int) reflect.Value {
				st := reflect.SliceOf(ptrTypeOf(b.sample.Type(), depth))
				sl := reflect.MakeSlice(st, 2, 2)
				sl.Index(0).Set(ptrChain(b.sample, depth))
				sl.Index(1).Set(ptrChain(b.sample, depth))
				return sl
			},
			target: func(b ptrBase, depth int) reflect.Value {
				return reflect.New(reflect.SliceOf(ptrTypeOf(b.sample.Type(), depth)))
			},
			check: func(t *testing.T, b ptrBase, target reflect.Value) {
				t.Helper()
				sl := target.Elem()
				if sl.Len() != 2 {
					t.Fatalf("array round-trip length: got %d, want 2", sl.Len())
				}
				for i := range sl.Len() {
					if got := derefAll(sl.Index(i)); !ptrValEq(got, b.sample) {
						t.Fatalf("array[%d] round-trip mismatch: got %v, want %v", i, safeIface(got), b.sample)
					}
				}
			},
		},
		{
			label:  "map",
			schema: func(b ptrBase) string { return fmt.Sprintf(`{"type":"map","values":%s}`, b.avro) },
			wire: func(b ptrBase) []byte { // one block of 1 entry keyed "k", then the end marker
				return append(append([]byte{0x02, 0x02, 'k'}, b.wire...), 0x00)
			},
			input: func(b ptrBase, depth int) reflect.Value {
				mt := reflect.MapOf(stringType, ptrTypeOf(b.sample.Type(), depth))
				m := reflect.MakeMap(mt)
				m.SetMapIndex(reflect.ValueOf("k"), ptrChain(b.sample, depth))
				return m
			},
			target: func(b ptrBase, depth int) reflect.Value {
				return reflect.New(reflect.MapOf(stringType, ptrTypeOf(b.sample.Type(), depth)))
			},
			check: func(t *testing.T, b ptrBase, target reflect.Value) {
				t.Helper()
				got := derefAll(target.Elem().MapIndex(reflect.ValueOf("k")))
				if !ptrValEq(got, b.sample) {
					t.Fatalf("map[k] round-trip mismatch: got %v, want %v", safeIface(got), b.sample)
				}
			},
		},
	}
}

// safeIface renders a possibly-invalid/nil reflect.Value for an error message
// without panicking on the .Interface() of an unexported/invalid Value.
func safeIface(v reflect.Value) any {
	if !v.IsValid() {
		return "<invalid>"
	}
	if !v.CanInterface() {
		return v.String()
	}
	return v.Interface()
}

func TestMatrix_GenerativePointerIndirection(t *testing.T) {
	depths := []int{0, 1, ptrIndirectCap, ptrIndirectCap + 1} // {0, 1, at-cap, past-cap}
	for _, b := range ptrBases() {
		for _, pc := range ptrCtxs() {
			t.Run(b.label+"/"+b.sample.Type().String()+"/"+pc.label, func(t *testing.T) {
				s := avro.MustParse(pc.schema(b))
				res := realResolve(t, pc.schema(b))
				// Canonical wires from the bare (depth-0) base in this context;
				// depth 0 is always within the cap, so both encodes must succeed.
				cbin, err := s.AppendEncode(nil, pc.input(b, 0).Interface())
				if err != nil {
					t.Fatalf("canonical binary encode: %v", err)
				}
				// Every deeper wire is compared to cbin below, so cbin itself is
				// checked against bytes the encoder did not produce.
				if want := pc.wire(b); !bytes.Equal(cbin, want) {
					t.Fatalf("canonical binary wire:\n got=%x\nwant=%x", cbin, want)
				}
				cjson, err := s.AppendEncodeJSON(nil, pc.input(b, 0).Interface())
				if err != nil {
					t.Fatalf("canonical JSON encode: %v", err)
				}
				for _, depth := range depths {
					t.Run(fmt.Sprintf("depth=%d", depth), func(t *testing.T) {
						accept := depth <= ptrIndirectCap

						// --- encode parity: binary and JSON agree with the cap ---
						binW, binErr := s.AppendEncode(nil, pc.input(b, depth).Interface())
						jsonW, jsonErr := s.AppendEncodeJSON(nil, pc.input(b, depth).Interface())
						if (binErr == nil) != accept {
							t.Fatalf("binary encode accept=%v, want %v (err=%v)", binErr == nil, accept, binErr)
						}
						if (jsonErr == nil) != accept {
							t.Fatalf("JSON encode accept=%v, want %v (err=%v)", jsonErr == nil, accept, jsonErr)
						}
						// A chain past the cap is refused for the same reason on
						// both wires, and errors.As gives one verdict for both.
						if !accept {
							var bse, jse *avro.SemanticError
							if errors.As(binErr, &bse) != errors.As(jsonErr, &jse) {
								t.Errorf("past the cap, the wires disagree on *SemanticError:\n binary: %v\n JSON:   %v", binErr, jsonErr)
							}
							const deep = "nests deeper than supported"
							if !strings.Contains(binErr.Error(), deep) || !strings.Contains(jsonErr.Error(), deep) {
								t.Errorf("past the cap, want both wires to say %q:\n binary: %v\n JSON:   %v", deep, binErr, jsonErr)
							}
						}
						// An accepted deep input encodes to the same bytes as the
						// bare base: pointer wrapping is transparent on the wire.
						if accept {
							if !bytes.Equal(binW, cbin) {
								t.Fatalf("deep binary wire differs from bare base:\n got=%x\nwant=%x", binW, cbin)
							}
							if !bytes.Equal(jsonW, cjson) {
								t.Fatalf("deep JSON wire differs from bare base:\n got=%s\nwant=%s", jsonW, cjson)
							}
						}

						// --- decode parity: every {wire}×{natural,resolved} path
						// agrees with the cap, and an accepted value round-trips ---
						decPaths := []struct {
							name string
							dec  func(target any) error
						}{
							{"binary/natural", func(target any) error { _, e := s.Decode(cbin, target); return e }},
							{"binary/resolved", func(target any) error { _, e := res.Decode(cbin, target); return e }},
							{"json/natural", func(target any) error { return s.DecodeJSON(cjson, target) }},
							{"json/resolved", func(target any) error { return res.DecodeJSON(cjson, target) }},
						}
						for _, dp := range decPaths {
							if pc.naturalOnly && strings.HasSuffix(dp.name, "/resolved") {
								continue
							}
							target := pc.target(b, depth)
							err := dp.dec(target.Interface())
							if (err == nil) != accept {
								t.Fatalf("%s decode accept=%v, want %v (err=%v)", dp.name, err == nil, accept, err)
							}
							if accept {
								pc.check(t, b, target)
							}
						}
					})
				}
			})
		}
	}
}

// ===========================================================================
// Pointer-indirection depth x field-of-container context: the unsafe
// struct-field container fast paths.
//
// TestMatrix_GenerativePointerIndirection crosses depth x context, but its
// contexts carry the chain at top level or as a scalar struct field. They reach
// only the reflect serArray/serMap and the unsafe scalar field-pointer path,
// never an array or null union at a field's address. Those take an array /
// null-union / array-of-null-union element inside an addressable struct field.
// The recurring bug is a chain that starts counting again at the element: it
// accepts 1+maxIndirectDepth where every other context caps at
// maxIndirectDepth. That emits a wire which the same struct encoded as a
// non-addressable value, a top-level encode, and the wire's own reader refuse.
//
// This net adds a record base and field-of-container contexts that encode both
// the addressable *struct and the same struct as a non-addressable value. We
// assert both agree with each other, with the generic any-tree encode, and
// with the explicit cap at every depth. A double-peeling arm accepts past-cap
// on the *struct path while the reflect path rejects it, the divergence the
// scalar-field matrix is structurally blind to.
// ===========================================================================

// ptrIndRec is the record base for the field-of-container pointer net: a
// minimal fully-unsafe-compileable struct. A []*...*ptrIndRec / *...*ptrIndRec
// struct field therefore reaches pointerCodec around recordCodec, until the
// pointer depth is past what we follow.
type ptrIndRec struct {
	X int32 `avro:"x"`
}

const ptrIndRecSchema = `{"type":"record","name":"PIRec","fields":[{"name":"x","type":"int"}]}`

// ptrCBase is one base type for the field-of-container pointer-depth net: its
// Avro text, Go base type, a representative typed sample, and the generic
// (any-tree) form. The generic form carries no Go pointer wrapping, so it
// always encodes (depth-0-equivalent). It is the canonical wire every accepted
// typed depth must match and every decode reads.
type ptrCBase struct {
	label   string
	avro    string
	goType  reflect.Type
	sample  reflect.Value
	generic any
}

func ptrCBases() []ptrCBase {
	// A primitive base exercises pointerCodec around a number, and a record
	// base exercises it around recordCodec. We add string as a second,
	// differently-shaped primitive.
	return []ptrCBase{
		{"int", `"int"`, reflect.TypeOf(int32(0)), reflect.ValueOf(int32(7)), int32(7)},
		{"string", `"string"`, reflect.TypeOf(""), reflect.ValueOf("v"), "v"},
		{"record", ptrIndRecSchema, reflect.TypeOf(ptrIndRec{}), reflect.ValueOf(ptrIndRec{X: 7}), map[string]any{"x": int32(7)}},
	}
}

// ptrFieldCtx composes a base into an addressable struct field holding a
// container whose element / value / optional sits at pointer depth D. minDepth
// is the shallowest valid depth: 0 for array/map, 1 for the null-union arms,
// whose optional is the first pointer level.
type ptrFieldCtx struct {
	label        string
	minDepth     int
	fieldSchema  func(baseAvro string) string
	fieldType    func(baseGo reflect.Type, depth int) reflect.Type
	setField     func(field reflect.Value, baseSample reflect.Value, depth int)
	genericField func(baseGeneric any) any
	checkField   func(t *testing.T, field reflect.Value, baseSample reflect.Value)
}

func ptrFieldCtxs() []ptrFieldCtx {
	stringType := reflect.TypeOf("")
	// field-array and field-array-nullunion share the []*...*base field shape and
	// the two-element-slice input/check. Only the schema and minDepth differ: the
	// null-union element's pointer is the optional, so depth 0 is value-only.
	sliceType := func(baseGo reflect.Type, depth int) reflect.Type {
		return reflect.SliceOf(ptrTypeOf(baseGo, depth))
	}
	setSlice := func(field reflect.Value, baseSample reflect.Value, depth int) {
		sl := reflect.MakeSlice(field.Type(), 2, 2)
		sl.Index(0).Set(ptrChain(baseSample, depth))
		sl.Index(1).Set(ptrChain(baseSample, depth))
		field.Set(sl)
	}
	genSlice := func(baseGeneric any) any { return []any{baseGeneric, baseGeneric} }
	checkSlice := func(t *testing.T, field reflect.Value, baseSample reflect.Value) {
		t.Helper()
		if field.Len() != 2 {
			t.Fatalf("array field round-trip length: got %d, want 2", field.Len())
		}
		for i := range field.Len() {
			if got := derefAll(field.Index(i)); !ptrValEq(got, baseSample) {
				t.Fatalf("array field[%d] round-trip mismatch: got %v, want %v", i, safeIface(got), safeIface(baseSample))
			}
		}
	}
	return []ptrFieldCtx{
		{
			label:        "field-array",
			minDepth:     0,
			fieldSchema:  func(b string) string { return fmt.Sprintf(`{"type":"array","items":%s}`, b) },
			fieldType:    sliceType,
			setField:     setSlice,
			genericField: genSlice,
			checkField:   checkSlice,
		},
		{
			label:        "field-array-nullunion",
			minDepth:     1,
			fieldSchema:  func(b string) string { return fmt.Sprintf(`{"type":"array","items":["null",%s]}`, b) },
			fieldType:    sliceType,
			setField:     setSlice,
			genericField: genSlice,
			checkField:   checkSlice,
		},
		{
			// A nil between two values takes the null branch in the unsafe
			// array path, which must go on to the element after it.
			label:       "field-array-nullunion-nil-between",
			minDepth:    1,
			fieldSchema: func(b string) string { return fmt.Sprintf(`{"type":"array","items":["null",%s]}`, b) },
			fieldType:   sliceType,
			setField: func(field reflect.Value, baseSample reflect.Value, depth int) {
				sl := reflect.MakeSlice(field.Type(), 3, 3)
				sl.Index(0).Set(ptrChain(baseSample, depth))
				sl.Index(2).Set(ptrChain(baseSample, depth))
				field.Set(sl)
			},
			genericField: func(g any) any { return []any{g, nil, g} },
			checkField: func(t *testing.T, field reflect.Value, baseSample reflect.Value) {
				t.Helper()
				if field.Len() != 3 || !field.Index(1).IsNil() {
					t.Fatalf("array field round-trip: len %d, want 3 with nil at [1]", field.Len())
				}
				for _, i := range []int{0, 2} {
					if got := derefAll(field.Index(i)); !ptrValEq(got, baseSample) {
						t.Fatalf("array field[%d] round-trip mismatch: got %v, want %v", i, safeIface(got), safeIface(baseSample))
					}
				}
			},
		},
		{
			label:        "field-nullunion",
			minDepth:     1,
			fieldSchema:  func(b string) string { return fmt.Sprintf(`["null",%s]`, b) },
			fieldType:    func(baseGo reflect.Type, depth int) reflect.Type { return ptrTypeOf(baseGo, depth) },
			setField:     func(field reflect.Value, baseSample reflect.Value, depth int) { field.Set(ptrChain(baseSample, depth)) },
			genericField: func(baseGeneric any) any { return baseGeneric },
			checkField: func(t *testing.T, field reflect.Value, baseSample reflect.Value) {
				t.Helper()
				if got := derefAll(field); !ptrValEq(got, baseSample) {
					t.Fatalf("null-union field round-trip mismatch: got %v, want %v", safeIface(got), safeIface(baseSample))
				}
			},
		},
		{
			label:       "field-map",
			minDepth:    0,
			fieldSchema: func(b string) string { return fmt.Sprintf(`{"type":"map","values":%s}`, b) },
			fieldType: func(baseGo reflect.Type, depth int) reflect.Type {
				return reflect.MapOf(stringType, ptrTypeOf(baseGo, depth))
			},
			setField: func(field reflect.Value, baseSample reflect.Value, depth int) {
				m := reflect.MakeMap(field.Type())
				m.SetMapIndex(reflect.ValueOf("k"), ptrChain(baseSample, depth))
				field.Set(m)
			},
			genericField: func(baseGeneric any) any { return map[string]any{"k": baseGeneric} },
			checkField: func(t *testing.T, field reflect.Value, baseSample reflect.Value) {
				t.Helper()
				if got := derefAll(field.MapIndex(reflect.ValueOf("k"))); !ptrValEq(got, baseSample) {
					t.Fatalf("map field[k] round-trip mismatch: got %v, want %v", safeIface(got), safeIface(baseSample))
				}
			},
		},
	}
}

func TestMatrix_GenerativePointerIndirectionUnsafeContainers(t *testing.T) {
	depths := []int{0, 1, 2, ptrIndirectCap, ptrIndirectCap + 1} // {0,1,2,at-cap,past-cap}
	for _, b := range ptrCBases() {
		for _, cx := range ptrFieldCtxs() {
			t.Run(b.label+"/"+cx.label, func(t *testing.T) {
				recSchema := fmt.Sprintf(`{"type":"record","name":"PtrCOuter","fields":[{"name":"f","type":%s}]}`, cx.fieldSchema(b.avro))
				s := avro.MustParse(recSchema)
				res := realResolve(t, recSchema)
				// We take the canonical wires from the generic any-tree input.
				// It carries no Go pointer wrapping, so it always encodes
				// (depth-0-equivalent). It is both the wire every accepted typed
				// depth must match and the wire every decode reads. That holds
				// even at the reject depths, whose typed encode fails and so
				// cannot supply a wire.
				genVal := map[string]any{"f": cx.genericField(b.generic)}
				cbin, err := s.AppendEncode(nil, genVal)
				if err != nil {
					t.Fatalf("canonical binary encode: %v\nschema: %s", err, recSchema)
				}
				cjson, err := s.AppendEncodeJSON(nil, genVal)
				if err != nil {
					t.Fatalf("canonical JSON encode: %v\nschema: %s", err, recSchema)
				}
				for _, depth := range depths {
					if depth < cx.minDepth {
						continue
					}
					t.Run(fmt.Sprintf("depth=%d", depth), func(t *testing.T) {
						accept := depth <= ptrIndirectCap
						st := reflect.StructOf([]reflect.StructField{
							{Name: "F", Type: cx.fieldType(b.goType, depth), Tag: `avro:"f"`},
						})
						ps := reflect.New(st)
						cx.setField(ps.Elem().Field(0), b.sample, depth)

						// Encode parity: the addressable *struct (=> unsafe struct-field
						// container fast path) and the same struct as a non-addressable
						// value (=> reflect) must agree with each other. They must also
						// agree with the generic wire and with the explicit cap. A
						// double-peeling arm accepts the past-cap depth on the *struct
						// path alone.
						for _, fm := range []struct {
							name string
							in   any
						}{
							{"unsafe(*struct)", ps.Interface()},
							{"reflect(struct-value)", ps.Elem().Interface()},
						} {
							binW, binErr := s.AppendEncode(nil, fm.in)
							jsonW, jsonErr := s.AppendEncodeJSON(nil, fm.in)
							if (binErr == nil) != accept {
								t.Fatalf("%s binary encode accept=%v, want %v (err=%v)", fm.name, binErr == nil, accept, binErr)
							}
							if (jsonErr == nil) != accept {
								t.Fatalf("%s JSON encode accept=%v, want %v (err=%v)", fm.name, jsonErr == nil, accept, jsonErr)
							}
							if accept {
								if !bytes.Equal(binW, cbin) {
									t.Fatalf("%s binary wire != generic canonical (pointer wrapping not transparent):\n got=%x\nwant=%x", fm.name, binW, cbin)
								}
								if !bytes.Equal(jsonW, cjson) {
									t.Fatalf("%s JSON wire != generic canonical:\n got=%s\nwant=%s", fm.name, jsonW, cjson)
								}
							}
						}

						// Decode parity: each {wire}×{natural,resolved} path agrees with
						// the cap, decoding into a fresh depth-D typed *struct (=> the
						// unsafe container deser arm). An accepted value round-trips.
						for _, dp := range []struct {
							name string
							dec  func(target any) error
						}{
							{"binary/natural", func(target any) error { _, e := s.Decode(cbin, target); return e }},
							{"binary/resolved", func(target any) error { _, e := res.Decode(cbin, target); return e }},
							{"json/natural", func(target any) error { return s.DecodeJSON(cjson, target) }},
							{"json/resolved", func(target any) error { return res.DecodeJSON(cjson, target) }},
						} {
							target := reflect.New(st)
							err := dp.dec(target.Interface())
							if (err == nil) != accept {
								t.Fatalf("%s decode accept=%v, want %v (err=%v)", dp.name, err == nil, accept, err)
							}
							if accept {
								cx.checkField(t, target.Elem().Field(0), b.sample)
							}
						}
					})
				}
			})
		}
	}
}

// ===========================================================================
// Null-union nil-equivalence parity net (field-of-container).
//
// The 2-branch optimization picks the null branch exactly when isNilValue
// reports the value nil. isNilValue peels pointer/interface layers then
// nil-checks the bottom kind, so a non-nil pointer to a nil slice/map is null.
// Three encode paths must agree on the branch for the same value: the unsafe
// struct fast path (reached only when the struct is addressable), the reflect
// path, and JSON. Here we cross nil-equivalent base kind x container context x
// union position and assert all three pick the same branch. The unsafe fast
// path makes its nil decision on the outer pointer alone. It must therefore
// decline every isNilableKind inner to reflect, which this net proves.
// ===========================================================================

// nilEqThreeWayParity asserts that addr (addressable -> unsafe fast path) and
// val (by value -> reflect path) encode to byte-identical binary. The two JSON
// encodings must agree as well, and the binary and JSON wires must decode to
// the same value (cross-format branch agreement). target1/target2 are fresh
// decode destinations of the value's concrete type.
func nilEqThreeWayParity(t *testing.T, schemaJSON string, addr, val, target1, target2 any) {
	t.Helper()
	s := avro.MustParse(schemaJSON)

	wAddr, err := s.AppendEncode(nil, addr)
	if err != nil {
		t.Fatalf("Encode(&v) [unsafe]: %v", err)
	}
	wVal, err := s.AppendEncode(nil, val)
	if err != nil {
		t.Fatalf("Encode(v) [reflect]: %v", err)
	}
	if !bytes.Equal(wAddr, wVal) {
		t.Errorf("binary addressable-vs-value branch divergence: Encode(&v)=% x  Encode(v)=% x", wAddr, wVal)
	}

	jAddr, err := s.AppendEncodeJSON(nil, addr)
	if err != nil {
		t.Fatalf("EncodeJSON(&v): %v", err)
	}
	jVal, err := s.AppendEncodeJSON(nil, val)
	if err != nil {
		t.Fatalf("EncodeJSON(v): %v", err)
	}
	if !bytes.Equal(jAddr, jVal) {
		t.Errorf("JSON addressable-vs-value branch divergence: %s vs %s", jAddr, jVal)
	}

	if _, err := s.Decode(wAddr, target1); err != nil {
		t.Fatalf("Decode(binary wire % x): %v", wAddr, err)
	}
	if err := s.DecodeJSON(jAddr, target2); err != nil {
		t.Fatalf("DecodeJSON(%s): %v", jAddr, err)
	}
	if !reflect.DeepEqual(target1, target2) {
		t.Errorf("binary<->JSON branch divergence: binary=%#v  json=%#v  (binWire=% x jsonWire=%s)", target1, target2, wAddr, jAddr)
	}
}

func TestMatrix_NullUnionNilEquivalenceParity(t *testing.T) {
	recField := func(inner string) string {
		return `{"type":"record","name":"R","fields":[{"name":"f","type":` + inner + `}]}`
	}
	recArr := func(items string) string {
		return `{"type":"record","name":"R","fields":[{"name":"a","type":{"type":"array","items":` + items + `}}]}`
	}
	recMapVal := func(values string) string {
		return `{"type":"record","name":"R","fields":[{"name":"m","type":{"type":"map","values":` + values + `}}]}`
	}
	nf := func(x string) string { return `["null",` + x + `]` }
	ns := func(x string) string { return `[` + x + `,"null"]` }

	cases := []struct {
		name string
		run  func(t *testing.T)
	}{
		// ----- the null schema: a nil pointer at the last layer we follow -----
		{"null-schema/nil-at-the-cap", func(t *testing.T) {
			v := reflect.Zero(reflect.TypeFor[*int32]())
			for range ptrIndirectCap {
				p := reflect.New(v.Type())
				p.Elem().Set(v)
				v = p
			}
			s := avro.MustParse(`"null"`)
			bin, berr := s.Encode(v.Interface())
			js, jerr := s.EncodeJSON(v.Interface())
			if berr != nil || len(bin) != 0 {
				t.Errorf("binary: wire %x, err %v, want null", bin, berr)
			}
			if jerr != nil || string(js) != "null" {
				t.Errorf("JSON: %s, err %v, want null", js, jerr)
			}
		}},
		// ----- field context: *Inner, slice base, both positions -----
		{"field/slice/null-first/nil", func(t *testing.T) {
			var x []string
			nilEqThreeWayParity(t, recField(nf(`{"type":"array","items":"string"}`)), &rec{F: &x}, rec{F: &x}, &rec{}, &rec{})
		}},
		{"field/slice/null-second/nil", func(t *testing.T) {
			var x []string
			nilEqThreeWayParity(t, recField(ns(`{"type":"array","items":"string"}`)), &rec{F: &x}, rec{F: &x}, &rec{}, &rec{})
		}},
		{"field/slice/null-first/nonnil-control", func(t *testing.T) {
			x := []string{"a", "b"}
			nilEqThreeWayParity(t, recField(nf(`{"type":"array","items":"string"}`)), &rec{F: &x}, rec{F: &x}, &rec{}, &rec{})
		}},
		// ----- field context: bytes base (also a Slice inner) -----
		{"field/bytes/null-first/nil", func(t *testing.T) {
			type rec struct {
				F *[]byte `avro:"f"`
			}
			var x []byte
			nilEqThreeWayParity(t, recField(nf(`"bytes"`)), &rec{F: &x}, rec{F: &x}, &rec{}, &rec{})
		}},
		{"field/bytes/null-first/nonnil-control", func(t *testing.T) {
			type rec struct {
				F *[]byte `avro:"f"`
			}
			x := []byte{1, 2, 3}
			nilEqThreeWayParity(t, recField(nf(`"bytes"`)), &rec{F: &x}, rec{F: &x}, &rec{}, &rec{})
		}},
		// ----- field context: map base -----
		{"field/map/null-first/nil", func(t *testing.T) {
			type rec struct {
				F *map[string]string `avro:"f"`
			}
			var x map[string]string
			nilEqThreeWayParity(t, recField(nf(`{"type":"map","values":"string"}`)), &rec{F: &x}, rec{F: &x}, &rec{}, &rec{})
		}},
		{"field/map/null-first/nonnil-control", func(t *testing.T) {
			type rec struct {
				F *map[string]string `avro:"f"`
			}
			x := map[string]string{"k": "v"}
			nilEqThreeWayParity(t, recField(nf(`{"type":"map","values":"string"}`)), &rec{F: &x}, rec{F: &x}, &rec{}, &rec{})
		}},
		// ----- field context: **T (pointer inner), both positions -----
		{"field/ptrptr/null-first/nil", func(t *testing.T) {
			type rec struct {
				F **int `avro:"f"`
			}
			var x *int
			nilEqThreeWayParity(t, recField(nf(`"int"`)), &rec{F: &x}, rec{F: &x}, &rec{}, &rec{})
		}},
		{"field/ptrptr/null-second/nil", func(t *testing.T) {
			type rec struct {
				F **int `avro:"f"`
			}
			var x *int
			nilEqThreeWayParity(t, recField(ns(`"int"`)), &rec{F: &x}, rec{F: &x}, &rec{}, &rec{})
		}},
		{"field/ptrptr/null-first/nonnil-control", func(t *testing.T) {
			type rec struct {
				F **int `avro:"f"`
			}
			n := 7
			x := &n
			nilEqThreeWayParity(t, recField(nf(`"int"`)), &rec{F: &x}, rec{F: &x}, &rec{}, &rec{})
		}},
		// ----- field context: deep chain ***int -----
		{"field/deep-ptr/null-first/nil", func(t *testing.T) {
			type rec struct {
				F ***int `avro:"f"`
			}
			var x **int
			nilEqThreeWayParity(t, recField(nf(`"int"`)), &rec{F: &x}, rec{F: &x}, &rec{}, &rec{})
		}},
		// ----- field context: interface inner (*any) -----
		{"field/iface/null-first/nil", func(t *testing.T) {
			type rec struct {
				F *any `avro:"f"`
			}
			var x any
			nilEqThreeWayParity(t, recField(nf(`"int"`)), &rec{F: &x}, rec{F: &x}, &rec{}, &rec{})
		}},
		// ----- array-element context: []*Inner -----
		{"array-elem/slice/null-first/nil", func(t *testing.T) {
			type rec struct {
				A []*[]string `avro:"a"`
			}
			var x []string
			nilEqThreeWayParity(t, recArr(nf(`{"type":"array","items":"string"}`)), &rec{A: []*[]string{&x}}, rec{A: []*[]string{&x}}, &rec{}, &rec{})
		}},
		{"array-elem/slice/null-second/nil", func(t *testing.T) {
			type rec struct {
				A []*[]string `avro:"a"`
			}
			var x []string
			nilEqThreeWayParity(t, recArr(ns(`{"type":"array","items":"string"}`)), &rec{A: []*[]string{&x}}, rec{A: []*[]string{&x}}, &rec{}, &rec{})
		}},
		{"array-elem/bytes/null-first/nil", func(t *testing.T) {
			type rec struct {
				A []*[]byte `avro:"a"`
			}
			var x []byte
			nilEqThreeWayParity(t, recArr(nf(`"bytes"`)), &rec{A: []*[]byte{&x}}, rec{A: []*[]byte{&x}}, &rec{}, &rec{})
		}},
		{"array-elem/ptrptr/null-first/nil", func(t *testing.T) {
			type rec struct {
				A []**int `avro:"a"`
			}
			var x *int
			nilEqThreeWayParity(t, recArr(nf(`"int"`)), &rec{A: []**int{&x}}, rec{A: []**int{&x}}, &rec{}, &rec{})
		}},
		{"array-elem/slice/null-first/nonnil-control", func(t *testing.T) {
			type rec struct {
				A []*[]string `avro:"a"`
			}
			x := []string{"z"}
			nilEqThreeWayParity(t, recArr(nf(`{"type":"array","items":"string"}`)), &rec{A: []*[]string{&x}}, rec{A: []*[]string{&x}}, &rec{}, &rec{})
		}},
		// ----- map-value context: map[string]*Inner (declines to reflect both) -----
		{"map-value/slice/null-first/nil", func(t *testing.T) {
			type rec struct {
				M map[string]*[]string `avro:"m"`
			}
			var x []string
			nilEqThreeWayParity(t, recMapVal(nf(`{"type":"array","items":"string"}`)), &rec{M: map[string]*[]string{"k": &x}}, rec{M: map[string]*[]string{"k": &x}}, &rec{}, &rec{})
		}},
		// ----- nested context: nullunion field inside a nested record -----
		{"nested-record-field/slice/null-first/nil", func(t *testing.T) {
			type inner struct {
				F *[]string `avro:"f"`
			}
			type outer struct {
				M inner `avro:"m"`
			}
			var x []string
			sch := `{"type":"record","name":"O","fields":[{"name":"m","type":{"type":"record","name":"M","fields":[{"name":"f","type":["null",{"type":"array","items":"string"}]}]}}]}`
			nilEqThreeWayParity(t, sch, &outer{M: inner{F: &x}}, outer{M: inner{F: &x}}, &outer{}, &outer{})
		}},
	}

	for _, c := range cases {
		t.Run(c.name, c.run)
	}
}

// ---------- custom_resurrection_parity_test.go ----------

// The CustomType-resurrected-logical parity battery. We keep the whole matrix
// in one test, so this class can't dribble a cell at a time.
//
// validateLogical soft-drops a logical placed on an Avro underlying it is not
// spec-valid for: uuid on bytes, duration on a size!=12 fixed, a timestamp on
// string, big-decimal on fixed. That matches Java/fastavro/hamba, and a
// registered CustomType whose LogicalType matches resurrects it. The contract:
// a resurrected wrong-kind/wrong-size logical must fall through to the raw
// size/kind-checked path on every axis. We drive every cell:
//
//	  logical × {wrong-kind, wrong-size} × {encode, decode}
//	         × {binary, JSON} × {natural, resolved deser}
//	         × {decode-into-any, decode-into-logical-typed-target}
//	         × {wildcard custom, AvroType-match custom, AvroType-mismatch custom}
//
// Our oracle is independent of the code under test: the plain schema, the same
// string parsed with no CustomType, which soft-drops the logical. For every
// resurrecting shape the custom schema must be byte/value/accept-identical to
// plain on every axis. Every wire it emits must round-trip through its own
// natural and resolved reader.
//
// The three resurrecting shapes matter independently: wildcard ({LogicalType})
// resurrects and suppresses on any kind; AvroType-match resurrects and
// suppresses when the kind matches; AvroType-mismatch resurrects (LogicalType-
// keyed) but does NOT suppress. That is the decode-side gap:
// hasMatchingCustomType does not suppress there, but logicalFits must still
// keep the codec raw.
//
// Non-vacuity: each cell feeds both a raw underlying value and a "canary" the
// wrongly-applied logical serializer would accept (a UUID string, an
// avro.Duration, a time.Time, a *big.Rat). A neutered gate makes the custom
// schema diverge from plain on the canary or on the typed target. Reverting any
// single fix in schema.go / json_decode.go verifies that.

func TestCensus_CustomResurrectedLogicalFullMatrixParity(t *testing.T) {
	for _, c := range resurrectionCells() {
		t.Run(c.name, func(t *testing.T) {
			runResurrectionCell(t, c)
		})
	}
}

// resurrectionCell is one (logical, underlying) placement the logical is NOT
// spec-valid for: a soft-droppable cell a CustomType can resurrect.
type resurrectionCell struct {
	name    string
	logical string
	kind    string // bytes/int/long/string/fixed
	size    int    // fixed size; 0 otherwise
	schema  string
	// inputs is raw underlying values plus logical-shaped canaries. The plain
	// (soft-dropped) schema is the oracle for how each is encoded/rejected.
	inputs []any
	// targets are the logical-typed decode targets (besides *any) the wrongly-
	// applied logical deserializer would transform into. Each returns a fresh
	// pointer target.
	targets []func() any
}

func resurrectionCells() []resurrectionCell {
	// validOn enumerates the spec-valid placements per logical. Every other
	// placement in the probe set below soft-drops and is therefore a cell.
	// decimal hard-errors on a fixed underlying without precision, handled
	// inline by validateLogical and never soft-dropped->resurrected. We
	// therefore probe it on the non-bytes/fixed primitives only.
	type lspec struct {
		name    string
		validOn func(kind string, size int) bool
		probe   []struct {
			kind string
			size int
		}
		inputs  []any
		targets []func() any
	}

	tm := time.Date(2023, 11, 14, 22, 13, 20, 0, time.UTC)
	uuidStr := "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
	uuid16 := [16]byte{0x6b, 0xa7, 0xb8, 0x10, 0x9d, 0xad, 0x11, 0xd1, 0x80, 0xb4, 0x00, 0xc0, 0x4f, 0xd4, 0x30, 0xc8}
	dur := avro.Duration{Months: 1, Days: 2, Milliseconds: 3}
	rat := big.NewRat(12345, 100)

	timeTarget := func() any { return new(time.Time) }
	durTarget := func() any { return new(time.Duration) }
	ratTarget := func() any { return new(big.Rat) }
	strTarget := func() any { return new(string) }
	u16Target := func() any { return new([16]byte) }
	avroDurTarget := func() any { return new(avro.Duration) }

	// The full probe grid of underlyings. Each logical takes the subset that
	// soft-drops (i.e. !validOn). That subset is exactly the wrong-kind +
	// wrong-size matrix.
	grid := []struct {
		kind string
		size int
	}{
		{"int", 0}, {"long", 0}, {"string", 0}, {"bytes", 0},
		{"fixed", 8}, {"fixed", 12}, {"fixed", 16}, {"fixed", 20},
	}

	timeInputs := []any{tm}
	timeTargets := []func() any{timeTarget}
	durInputsLong := []func() any{timeTarget, durTarget} // time-millis/micros also map a duration

	specs := []lspec{
		{
			name:    "uuid",
			validOn: func(k string, s int) bool { return k == "string" || (k == "fixed" && s == 16) },
			inputs:  []any{uuidStr, uuid16},
			targets: []func() any{strTarget, u16Target},
		},
		{
			name:    "duration",
			validOn: func(k string, s int) bool { return k == "fixed" && s == 12 },
			inputs:  []any{dur},
			targets: []func() any{avroDurTarget},
		},
		{
			name:    "big-decimal",
			validOn: func(k string, s int) bool { return k == "bytes" },
			inputs:  []any{rat},
			targets: []func() any{ratTarget},
		},
		{
			// decimal soft-drops only off bytes/fixed. On fixed without
			// precision it hard-errors, so it is never resurrected there.
			name:    "decimal",
			validOn: func(k string, s int) bool { return k == "bytes" || k == "fixed" },
			inputs:  []any{rat},
			targets: []func() any{ratTarget},
		},
		{"date", func(k string, s int) bool { return k == "int" }, nil, timeInputs, timeTargets},
		{"time-millis", func(k string, s int) bool { return k == "int" }, nil, timeInputs, durInputsLong},
		{"time-micros", func(k string, s int) bool { return k == "long" }, nil, timeInputs, durInputsLong},
		{"timestamp-millis", func(k string, s int) bool { return k == "long" }, nil, timeInputs, timeTargets},
		{"timestamp-micros", func(k string, s int) bool { return k == "long" }, nil, timeInputs, timeTargets},
		{"timestamp-nanos", func(k string, s int) bool { return k == "long" }, nil, timeInputs, timeTargets},
		{"local-timestamp-millis", func(k string, s int) bool { return k == "long" }, nil, timeInputs, timeTargets},
		{"local-timestamp-micros", func(k string, s int) bool { return k == "long" }, nil, timeInputs, timeTargets},
		{"local-timestamp-nanos", func(k string, s int) bool { return k == "long" }, nil, timeInputs, timeTargets},
	}

	var cells []resurrectionCell
	for _, sp := range specs {
		probe := sp.probe
		if probe == nil {
			probe = grid
		}
		for _, g := range probe {
			if sp.validOn(g.kind, g.size) {
				continue // spec-valid placement; not a resurrection cell
			}
			// decimal on a fixed underlying without precision hard-errors at
			// Parse, never a soft-drop. Skip: it is not resurrectable.
			if sp.name == "decimal" && g.kind == "fixed" {
				continue
			}
			cells = append(cells, makeCell(sp.name, g.kind, g.size, sp.inputs, sp.targets))
		}
	}
	return cells
}

func makeCell(logical, kind string, size int, inputs []any, targets []func() any) resurrectionCell {
	name := fmt.Sprintf("%s_on_%s", logical, kind)
	var schema string
	if kind == "fixed" {
		name = fmt.Sprintf("%s_on_fixed%d", logical, size)
		nm := "F_" + strings.ReplaceAll(logical, "-", "_") + fmt.Sprintf("_%d", size)
		schema = fmt.Sprintf(`{"type":"fixed","name":%q,"size":%d,"logicalType":%q}`, nm, size, logical)
	} else {
		schema = fmt.Sprintf(`{"type":%q,"logicalType":%q}`, kind, logical)
	}
	// Add a raw underlying value the bare type accepts, so every cell encodes at
	// least one input through the plain (soft-dropped) path.
	raw := rawUnderlyingValue(kind, size)
	return resurrectionCell{
		name:    name,
		logical: logical,
		kind:    kind,
		size:    size,
		schema:  schema,
		inputs:  append([]any{raw}, inputs...),
		targets: targets,
	}
}

func rawUnderlyingValue(kind string, size int) any {
	switch kind {
	case "int":
		return int32(7)
	case "long":
		return int64(7)
	case "string":
		return "raw-underlying-text"
	case "bytes":
		return []byte{1, 2, 3, 4, 5, 6, 7, 8}
	case "fixed":
		b := make([]byte, size)
		for i := range b {
			b[i] = byte(i + 1)
		}
		return b
	}
	panic("unknown kind " + kind)
}

func runResurrectionCell(t *testing.T, c resurrectionCell) {
	plain := avro.MustParse(c.schema)
	plainR := realResolve(t, c.schema)

	// All three resurrecting CustomType shapes must reduce to the plain schema.
	shapes := []struct {
		name string
		opt  avro.SchemaOpt
	}{
		{"wildcard", avro.CustomType{LogicalType: c.logical}},
		{"avrotype-match", avro.CustomType{LogicalType: c.logical, AvroType: c.kind}},
		{"avrotype-mismatch", avro.CustomType{LogicalType: c.logical, AvroType: "boolean"}},
	}

	for _, sh := range shapes {
		t.Run(sh.name, func(t *testing.T) {
			cs := avro.MustParse(c.schema, sh.opt)
			csR := realResolve(t, c.schema, sh.opt)

			// Targets to decode into: *any plus every logical-typed target.
			targets := append([]func() any{func() any { return new(any) }}, c.targets...)

			for _, in := range c.inputs {
				// --- encode parity: byte-identical wire (or identical reject). ---
				pbin, peb := plain.Encode(in)
				cbin, ceb := cs.Encode(in)
				if got, want := encResult(cbin, ceb), encResult(pbin, peb); got != want {
					t.Errorf("binary encode %T: custom=%s plain=%s — logical serializer applied to wrong kind/size", in, got, want)
				}
				pjsn, pej := plain.EncodeJSON(in)
				cjsn, cej := cs.EncodeJSON(in)
				if got, want := encResult(cjsn, cej), encResult(pjsn, pej); got != want {
					t.Errorf("JSON encode %T: custom=%q plain=%q — logical serializer applied to wrong kind/size", in, got, want)
				}

				// --- decode parity over the schema's own wire, into every
				// target, on binary+JSON x natural+resolved. ---
				if peb == nil && ceb == nil {
					for ti, mk := range targets {
						if got, want := decBin(cs, cbin, mk), decBin(plain, pbin, mk); got != want {
							t.Errorf("binary decode natural %T target#%d: custom=%s plain=%s — logical deser applied to wrong kind/size", in, ti, got, want)
						}
						if got, want := decBin(csR, cbin, mk), decBin(plainR, pbin, mk); got != want {
							t.Errorf("binary decode RESOLVED %T target#%d: custom=%s plain=%s — resolved deser diverged from plain", in, ti, got, want)
						}
					}
					// Self-readability: cs's own binary wire reads back via cs.
					assertSelfReadableBin(t, cs, csR, cbin, in)
				}
				if pej == nil && cej == nil {
					for ti, mk := range targets {
						if got, want := decJSON(cs, cjsn, mk), decJSON(plain, pjsn, mk); got != want {
							t.Errorf("JSON decode natural %T target#%d: custom=%s plain=%s — logical deser applied to wrong kind/size", in, ti, got, want)
						}
						if got, want := decJSON(csR, cjsn, mk), decJSON(plainR, pjsn, mk); got != want {
							t.Errorf("JSON decode RESOLVED %T target#%d: custom=%s plain=%s — resolved deser diverged from plain", in, ti, got, want)
						}
					}
					assertSelfReadableJSON(t, cs, csR, cjsn, in)
				}
			}

			// --- resolved via type promotion. When the reader kind is a
			// promotion target (writer int->long, string->bytes,
			// bytes->string), the promotion stores the value with the reader's
			// logical. A resurrected wrong-kind logical must NOT be re-applied
			// there either: the promoted decode must equal the plain
			// (soft-dropped) reader's promoted decode. The resolution above
			// resolves the schema against itself, so it never promotes. ---
			if src, ok := promotionSourceFor(c.kind); ok {
				w := avro.MustParse(src.schema)
				wire, werr := w.Encode(src.value)
				plainProm, e1 := avro.Resolve(w, plain)
				csProm, e2 := avro.Resolve(w, cs)
				if werr == nil && e1 == nil && e2 == nil {
					targets := append([]func() any{func() any { return new(any) }}, c.targets...)
					for ti, mk := range targets {
						if got, want := decBin(csProm, wire, mk), decBin(plainProm, wire, mk); got != want {
							t.Errorf("binary decode RESOLVED-PROMOTION %s->%s target#%d: custom=%s plain=%s — promotion re-applied a wrong-kind logical", src.kind, c.kind, ti, got, want)
						}
						if got, want := decJSON(csProm, encodeJSONOrNil(w, src.value), mk), decJSON(plainProm, encodeJSONOrNil(w, src.value), mk); got != want {
							t.Errorf("JSON decode RESOLVED-PROMOTION %s->%s target#%d: custom=%s plain=%s — promotion re-applied a wrong-kind logical", src.kind, c.kind, ti, got, want)
						}
					}
				}
			}
		})
	}
}

// promotionSourceFor returns the bare writer type that promotes to readerKind,
// per the Avro promotion set (int->long, string->bytes, bytes->string), and a
// value to encode through it. Returns ok=false for reader kinds nothing
// promotes into (int, fixed). float/double readers carry no logical, so are
// skipped.
func promotionSourceFor(readerKind string) (struct {
	kind, schema string
	value        any
}, bool) {
	switch readerKind {
	case "long":
		return struct {
			kind, schema string
			value        any
		}{"int", `"int"`, int32(5)}, true
	case "bytes":
		return struct {
			kind, schema string
			value        any
		}{"string", `"string"`, "promo-text"}, true
	case "string":
		return struct {
			kind, schema string
			value        any
		}{"bytes", `"bytes"`, []byte{9, 8, 7}}, true
	}
	return struct {
		kind, schema string
		value        any
	}{}, false
}

// encodeJSONOrNil returns nil rather than failing, so a rejected encode
// compares equal across the two sides of a parity cell.
func encodeJSONOrNil(s *avro.Schema, v any) []byte {
	b, err := s.EncodeJSON(v)
	if err != nil {
		return nil
	}
	return b
}

// schemaDecoder is what a matrix decodes through: a *avro.Schema, or a
// realResolved.
type schemaDecoder interface {
	Decode(src []byte, v any, opts ...avro.Opt) ([]byte, error)
	DecodeJSON(src []byte, v any, opts ...avro.Opt) error
}

// realResolved decodes a schema's own wires through resolved decoders. Resolve
// returns the reader itself for two copies of one schema, so realResolve makes
// the schema the field f of a record and gives the reader a second field, zz,
// with a default. A one-field record encodes as its field, so the resolution
// reads the schema's binary wire as it is; the JSON wire becomes {"f":...}.
type realResolved struct{ res *avro.Schema }

func realResolve(t testing.TB, schemaJSON string, opts ...avro.SchemaOpt) realResolved {
	t.Helper()
	rec := func(extra string) string {
		return `{"type":"record","name":"RealResolveWrap","fields":[{"name":"f","type":` + schemaJSON + `}` + extra + `]}`
	}
	w, err := avro.Parse(rec(""), opts...)
	if err != nil {
		t.Fatalf("parse wrapped writer: %v\nschema: %s", err, schemaJSON)
	}
	r, err := avro.Parse(rec(`,{"name":"zz","type":["null","long"],"default":null}`), opts...)
	if err != nil {
		t.Fatalf("parse wrapped reader: %v\nschema: %s", err, schemaJSON)
	}
	res, err := avro.Resolve(w, r)
	if err != nil {
		t.Fatalf("Resolve: %v\nschema: %s", err, schemaJSON)
	}
	if res == r {
		t.Fatalf("Resolve returned the reader, so no resolved decoder runs\nschema: %s", schemaJSON)
	}
	return realResolved{res}
}

func (rr realResolved) Decode(src []byte, v any, opts ...avro.Opt) ([]byte, error) {
	var rest []byte
	err := rr.decode(v, func(rec any) (err error) {
		rest, err = rr.res.Decode(src, rec, opts...)
		return err
	})
	return rest, err
}

func (rr realResolved) DecodeJSON(src []byte, v any, opts ...avro.Opt) error {
	doc := append(append([]byte(`{"f":`), src...), '}')
	return rr.decode(v, func(rec any) error { return rr.res.DecodeJSON(doc, rec, opts...) })
}

// decode runs dec into a new value of the reader record, and then sets the
// value v points to from the field f. A *any v gets the record as a map, and
// any other v gets it as a struct with a field of v's element type.
func (rr realResolved) decode(v any, dec func(rec any) error) error {
	tv := reflect.ValueOf(v).Elem()
	if tv.Type() == reflect.TypeFor[any]() {
		var x any
		if err := dec(&x); err != nil {
			return err
		}
		m, ok := x.(map[string]any)
		if zz, has := m["zz"]; !ok || len(m) != 2 || !has || zz != nil {
			return fmt.Errorf("the resolved record decoded to %#v, want f and a nil zz", x)
		}
		if m["f"] == nil {
			tv.SetZero()
		} else {
			tv.Set(reflect.ValueOf(m["f"]))
		}
		return nil
	}
	p := reflect.New(reflect.StructOf([]reflect.StructField{
		{Name: "F", Type: tv.Type(), Tag: `avro:"f"`},
		{Name: "ZZ", Type: reflect.TypeFor[*int64](), Tag: `avro:"zz"`},
	}))
	if err := dec(p.Interface()); err != nil {
		return err
	}
	if zz := p.Elem().Field(1); !zz.IsNil() {
		return fmt.Errorf("the resolved record decoded zz to %d, want nil", zz.Elem().Int())
	}
	tv.Set(p.Elem().Field(0))
	return nil
}

// encResult renders an encode outcome for comparison: "<rejected>" or the hex
// wire. Comparing renders asserts identical accept and identical bytes.
func encResult(b []byte, err error) string {
	if err != nil {
		return "<rejected>"
	}
	return fmt.Sprintf("%x", b)
}

// decResult renders a decode outcome: "<rejected>" or the %#v of the decoded
// value. Error messages are not compared, since plain and custom may word a
// reject differently; accept/reject and decoded value are.
func decResult(target any, err error) string {
	if err != nil {
		return "<rejected>"
	}
	return fmt.Sprintf("%#v", reflect.ValueOf(target).Elem().Interface())
}

func decBin(s schemaDecoder, wire []byte, mk func() any) string {
	tgt := mk()
	_, err := s.Decode(wire, tgt)
	return decResult(tgt, err)
}

func decJSON(s schemaDecoder, wire []byte, mk func() any) string {
	tgt := mk()
	err := s.DecodeJSON(wire, tgt)
	return decResult(tgt, err)
}

func assertSelfReadableBin(t *testing.T, cs *avro.Schema, csR schemaDecoder, wire []byte, in any) {
	t.Helper()
	var v any
	if _, err := cs.Decode(wire, &v); err != nil {
		t.Errorf("custom binary wire (input %T) not self-readable: %v", in, err)
	}
	var v2 any
	if _, err := csR.Decode(wire, &v2); err != nil {
		t.Errorf("custom binary wire (input %T) not self-readable via RESOLVED reader: %v", in, err)
	}
}

func assertSelfReadableJSON(t *testing.T, cs *avro.Schema, csR schemaDecoder, wire []byte, in any) {
	t.Helper()
	var v any
	if err := cs.DecodeJSON(wire, &v); err != nil {
		t.Errorf("custom JSON wire (input %T) not self-readable: %v", in, err)
	}
	var v2 any
	if err := csR.DecodeJSON(wire, &v2); err != nil {
		t.Errorf("custom JSON wire (input %T) not self-readable via RESOLVED reader: %v", in, err)
	}
}

// ---------- matrix_acceptance_test.go ----------

// ---------------------------------------------------------------------------
// Schema-acceptance parity: the bug class that keeps producing interop
// regressions is not wire bytes but which schemas parse at all. Size-0 fixed,
// empty enums and empty unions were all acceptance divergences. This axis takes
// every composed matrix schema and derives structurally-broken mutants, whose
// rejection is spec-required and reference-verified against Java's parser
// source. We assert the originals parse everywhere and the mutants reject in
// twmb and Java. fastavro validates only a subset at parse, and the executed
// fastavroLaxMutants calibration witnesses which classes it accepts.
//
// Mutators deliberately avoid documented-divergence territory (quoted size
// leniency, logical soft-drop, alias grammar, forward references): those are
// policy entries, not parity targets.
// ---------------------------------------------------------------------------

type schemaMutant struct {
	label  string
	schema string
}

// mutateOnce decodes the schema JSON, applies fn to the first applicable
// node (walking objects and arrays), and re-encodes. Returns "" when no
// node was applicable.
func mutateOnce(schemaJSON string, fn func(obj map[string]any) bool) string {
	var tree any
	if err := json.Unmarshal([]byte(schemaJSON), &tree); err != nil {
		return ""
	}
	applied := false
	var walk func(n any)
	walk = func(n any) {
		if applied {
			return
		}
		switch v := n.(type) {
		case map[string]any:
			if fn(v) {
				applied = true
				return
			}
			for _, k := range []string{"type", "items", "values"} {
				if c, ok := v[k]; ok {
					walk(c)
				}
			}
			if fs, ok := v["fields"].([]any); ok {
				for _, f := range fs {
					walk(f)
				}
			}
		case []any:
			for _, b := range v {
				walk(b)
			}
		}
	}
	walk(tree)
	if !applied {
		return ""
	}
	out, err := json.Marshal(tree)
	if err != nil {
		return ""
	}
	return string(out)
}

// schemaMutants derives the reference-verified reject set for one schema.
func schemaMutants(schemaJSON string) []schemaMutant {
	var out []schemaMutant
	add := func(label, s string) {
		if s != "" && s != schemaJSON {
			out = append(out, schemaMutant{label, s})
		}
	}
	isType := func(obj map[string]any, t string) bool {
		s, _ := obj["type"].(string)
		return s == t
	}
	// defines reports whether obj is a definition of kind t that carries key.
	// A field whose type is a bare reference to a type named t is not one.
	defines := func(obj map[string]any, t, key string) bool {
		_, ok := obj[key]
		return ok && isType(obj, t)
	}

	add("fixed-missing-size", mutateOnce(schemaJSON, func(o map[string]any) bool {
		if defines(o, "fixed", "size") {
			delete(o, "size")
			return true
		}
		return false
	}))
	add("fixed-negative-size", mutateOnce(schemaJSON, func(o map[string]any) bool {
		if defines(o, "fixed", "size") {
			o["size"] = -1
			return true
		}
		return false
	}))
	add("enum-missing-symbols", mutateOnce(schemaJSON, func(o map[string]any) bool {
		if defines(o, "enum", "symbols") {
			delete(o, "symbols")
			return true
		}
		return false
	}))
	add("enum-duplicate-symbol", mutateOnce(schemaJSON, func(o map[string]any) bool {
		if isType(o, "enum") {
			if syms, ok := o["symbols"].([]any); ok && len(syms) > 0 {
				o["symbols"] = append(syms, syms[0])
				return true
			}
		}
		return false
	}))
	add("enum-default-not-member", mutateOnce(schemaJSON, func(o map[string]any) bool {
		if isType(o, "enum") {
			if syms, ok := o["symbols"].([]any); ok && len(syms) > 0 {
				o["default"] = "__not_a_symbol__"
				return true
			}
		}
		return false
	}))
	add("named-missing-name", mutateOnce(schemaJSON, func(o map[string]any) bool {
		switch {
		case isType(o, "record"), isType(o, "enum"), isType(o, "fixed"):
			if _, ok := o["name"]; ok {
				delete(o, "name")
				return true
			}
		}
		return false
	}))
	add("record-missing-fields", mutateOnce(schemaJSON, func(o map[string]any) bool {
		if defines(o, "record", "fields") {
			delete(o, "fields")
			return true
		}
		return false
	}))
	add("record-duplicate-field", mutateOnce(schemaJSON, func(o map[string]any) bool {
		if isType(o, "record") {
			if fs, ok := o["fields"].([]any); ok && len(fs) > 0 {
				o["fields"] = append(fs, fs[0])
				return true
			}
		}
		return false
	}))
	add("record-empty-field-name", mutateOnce(schemaJSON, func(o map[string]any) bool {
		if isType(o, "record") {
			if fs, ok := o["fields"].([]any); ok && len(fs) > 0 {
				if f0, ok := fs[0].(map[string]any); ok {
					f0["name"] = ""
					return true
				}
			}
		}
		return false
	}))
	add("array-missing-items", mutateOnce(schemaJSON, func(o map[string]any) bool {
		if defines(o, "array", "items") {
			delete(o, "items")
			return true
		}
		return false
	}))
	add("map-missing-values", mutateOnce(schemaJSON, func(o map[string]any) bool {
		if defines(o, "map", "values") {
			delete(o, "values")
			return true
		}
		return false
	}))
	add("missing-type-key", mutateOnce(schemaJSON, func(o map[string]any) bool {
		if _, ok := o["type"]; ok {
			delete(o, "type")
			return true
		}
		return false
	}))
	// A bare reference to a type named after a kind, written as an object:
	// {"type":"array"} declares an array, which needs items, and never names
	// the type called "array".
	add("kind-name-object", mutateOnce(schemaJSON, func(o map[string]any) bool {
		binds := map[string]string{"record": "fields", "error": "fields", "enum": "symbols", "fixed": "size", "array": "items", "map": "values"}
		for _, key := range []string{"type", "items", "values"} {
			switch v := o[key].(type) {
			case string:
				// A definition's own "type" carries the key its kind binds.
				if _, defines := o[binds[v]]; binds[v] != "" && (key != "type" || !defines) {
					o[key] = map[string]any{"type": v}
					return true
				}
			case []any:
				for i, b := range v {
					if k, _ := b.(string); binds[k] != "" {
						v[i] = map[string]any{"type": k}
						return true
					}
				}
			}
		}
		return false
	}))

	// Union mutants operate on the whole tree (the union is an array, not
	// an object the walker's fn sees).
	var tree any
	if json.Unmarshal([]byte(schemaJSON), &tree) == nil {
		if arr, ok := tree.([]any); ok && len(arr) > 0 {
			dup := append(append([]any{}, arr...), arr[0])
			if b, err := json.Marshal(dup); err == nil {
				out = append(out, schemaMutant{"union-duplicate-branch", string(b)})
			}
			nested := append([]any{}, arr...)
			nested[0] = []any{arr[0]}
			if b, err := json.Marshal(nested); err == nil {
				out = append(out, schemaMutant{"union-nested-union", string(b)})
			}
		}
	}
	return out
}

// acceptanceCells samples the composed schemas the acceptance axis sweeps:
// every fragment in each of three structural contexts, then the
// kindNamedCells.
func acceptanceCells() []string {
	var cells []string
	for _, fr := range matFrags() {
		for _, cx := range matCtxs() {
			switch cx.label {
			case "top", "field", "array":
			default:
				continue
			}
			if cx.skip != nil && cx.skip(fr.kind) {
				continue
			}
			u := &uniq{}
			cells = append(cells, cx.schema(fr.schema(u), fr.kind, u))
		}
	}
	for _, c := range kindNamedCells() {
		cells = append(cells, c.schema(c.kind))
	}
	return cells
}

// kindNamedCell is a schema that defines a type named after a complex kind or
// "union", which the spec permits, as field a, and references it by its bare
// name in field b. use places the reference in b's schema.
type kindNamedCell struct {
	kind, ns, use string
	recursive     bool // the type is a record that references itself
}

// def writes the cell's definition of the type named name.
func (c kindNamedCell) def(name string) string {
	switch {
	case c.recursive:
		return fmt.Sprintf(`{"type":"record","name":%q,"fields":[{"name":"n","type":["null",%q]}]}`, name, name)
	case c.kind == "fixed":
		return fmt.Sprintf(`{"type":"enum","name":%q,"symbols":["A"]}`, name)
	}
	return fmt.Sprintf(`{"type":"fixed","name":%q,"size":2}`, name)
}

// schema writes the cell with the type named name.
func (c kindNamedCell) schema(name string) string {
	def := c.def(name)
	nsAttr := ""
	if c.ns != "" {
		nsAttr = fmt.Sprintf(`"namespace":%q,`, c.ns)
	}
	return fmt.Sprintf(`{"type":"record","name":"R",%s"fields":[{"name":"a","type":%s},{"name":"b","type":%s}]}`,
		nsAttr, def, fmt.Sprintf(c.use, name))
}

// kindNamedCells crosses the kinds over the null namespace and a named one,
// a plain and a recursive type, and the field, array items, map values, and
// union branch positions.
func kindNamedCells() []kindNamedCell {
	var cells []kindNamedCell
	for _, kind := range []string{"record", "error", "enum", "fixed", "array", "map", "union"} {
		for _, ns := range []string{"", "ns"} {
			for _, recursive := range []bool{false, true} {
				for _, use := range []string{`"%s"`, `{"type":"array","items":"%s"}`, `{"type":"map","values":"%s"}`, `["null","%s"]`} {
					cells = append(cells, kindNamedCell{kind, ns, use, recursive})
				}
			}
		}
	}
	return cells
}

// TestMatrix_AcceptanceMutantsRejectLocally: every mutant must fail twmb's
// Parse, the local half of the parity. The oracle halves assert fastavro
// and Java agree. Every unmutated cell must also rebuild from Root() to the
// same canonical form and fingerprint.
func TestMatrix_AcceptanceMutantsRejectLocally(t *testing.T) {
	for _, cell := range acceptanceCells() {
		s, err := avro.Parse(cell)
		if err != nil {
			t.Fatalf("unmutated cell must parse: %v\n%s", err, cell)
		}
		root := s.Root()
		if rb, err := root.Schema(); err != nil {
			t.Errorf("Root().Schema() cannot rebuild the cell: %v\n%s", err, cell)
		} else if !bytes.Equal(rb.Canonical(), s.Canonical()) || !bytes.Equal(rb.Fingerprint(avro.NewRabin()), s.Fingerprint(avro.NewRabin())) {
			t.Errorf("Root().Schema() rebuilt a different schema:\n  cell    %s\n  rebuilt %s", s.Canonical(), rb.Canonical())
		}
		for _, m := range schemaMutants(cell) {
			if _, err := avro.Parse(m.schema); err == nil {
				t.Errorf("mutant %s unexpectedly parsed:\n%s", m.label, m.schema)
			}
		}
	}
}

// fastavroLaxMutants are mutator classes fastavro's parser does NOT validate,
// deferring them to read time or skipping them. Missing/duplicate/empty-named
// record fields parse there in their plain form. The laxness is class-level,
// not uniform: a specific cell can still reject when the mutation collaterally
// trips an orthogonal validation. The differential therefore requires an
// executed accept witness per lax class, rather than skipping or asserting
// uniformly. A fastavro upgrade that starts validating a class wholesale drops
// its witness count to zero and flips the calibration loudly. Java enforces
// every class, asserted by the cisuite twin.
var fastavroLaxMutants = map[string]bool{
	"record-missing-fields":   true,
	"record-duplicate-field":  true,
	"record-empty-field-name": true,
}

// TestDifferentialAcceptance: fastavro must agree on every cell (accept) and
// must reject every mutant it validates (reject). The one exception is a cell
// with a fixed of size 0, which fastavro refuses since 1.15.0. Each
// documented-lax mutant class must produce at least one observed fastavro
// accept across the sweep: the executed fastavroLaxMutants calibration. We skip
// without the oracle python.
func TestDifferentialAcceptance(t *testing.T) {
	o := startOracle(t)
	laxSeen := map[string]int{}
	laxAccepted := map[string]int{}
	for _, cell := range acceptanceCells() {
		resp := o.call(oracleJob{Op: "parse", Schema: json.RawMessage(cell)})
		if wantOK := !strings.Contains(cell, `"size":0`); resp.OK != wantOK {
			t.Fatalf("fastavro ok=%v err=%q for a schema twmb accepts; want ok=%v\n%s", resp.OK, resp.Err, wantOK, cell)
		}
		for _, m := range schemaMutants(cell) {
			resp := o.call(oracleJob{Op: "parse", Schema: json.RawMessage(m.schema)})
			if fastavroLaxMutants[m.label] {
				laxSeen[m.label]++
				if resp.OK {
					laxAccepted[m.label]++
				}
				continue
			}
			if resp.OK {
				t.Errorf("fastavro accepted mutant %s that twmb rejects:\n%s", m.label, m.schema)
			}
		}
	}
	for label := range fastavroLaxMutants {
		if laxSeen[label] > 0 && laxAccepted[label] == 0 {
			t.Errorf("fastavro now REJECTS every %s mutant (%d cells) — its parser started validating this class; recalibrate fastavroLaxMutants",
				label, laxSeen[label])
		}
	}
}

// ---------- matrix_cache_test.go ----------

// TestMatrix_CacheSelfContainedNamespaces is a generative cross-product over
// SchemaCache cross-parse references. We establish a named type's namespace
// four different ways: null, explicit, inherited, dotted fullname. Each is
// referenced from a schema in three relative namespaces at four positions.
// For every cell the cache-referenced schema's canonical form, and so its
// fingerprint, must be byte-identical to the logically-identical fully-inline
// schema parsed without a cache. That inline parse is the independent oracle,
// its path being the Java-validated PCF emitter. The canonical must also
// re-parse, and the inner type must resolve to the expected fullname. That last
// check is oracle-independent: it catches a definition silently re-namespaced
// to the reference site's scope.
//
// The cache stores each definition's JSON for splicing at the first reference.
// A definition that inherited its namespace would, without normalization,
// re-inherit the enclosing one wherever it is spliced. Neuter that
// normalization and 36 of these 144 cells fail.
func TestMatrix_CacheSelfContainedNamespaces(t *testing.T) {
	t.Parallel()
	type kind struct {
		name string
		def  func(name, nsAttr string) string
	}
	kinds := []kind{
		{"record", func(n, ns string) string {
			return fmt.Sprintf(`{"type":"record","name":%q%s,"fields":[{"name":"x","type":"int"}]}`, n, ns)
		}},
		{"enum", func(n, ns string) string {
			return fmt.Sprintf(`{"type":"enum","name":%q%s,"symbols":["A","B"]}`, n, ns)
		}},
		{"fixed", func(n, ns string) string {
			return fmt.Sprintf(`{"type":"fixed","name":%q%s,"size":4}`, n, ns)
		}},
	}
	short := func(fn string) string {
		if i := strings.LastIndex(fn, "."); i >= 0 {
			return fn[i+1:]
		}
		return fn
	}
	nsAttr := func(ns string) string { // natural form: omit attr for the null namespace
		if ns == "" {
			return ""
		}
		return fmt.Sprintf(`,"namespace":%q`, ns)
	}
	posWrap := func(pos, typeJSON string) string {
		switch pos {
		case "array":
			return `{"type":"array","items":` + typeJSON + `}`
		case "map":
			return `{"type":"map","values":` + typeJSON + `}`
		case "union":
			return `["null",` + typeJSON + `]`
		}
		return typeJSON // field
	}

	defNSs := []string{"null", "explicit", "inherited", "dotted"}
	refNSs := []string{"null", "same", "diff"}
	// The name axis: a type may take a complex kind's name or "union", and
	// the bare name then references it. Only "union" also references it
	// wrapped, alone or with a doc or a custom property, since
	// {"type":"array"} declares an array.
	var poss []struct{ pos, n string }
	for _, n := range []string{"T", "record", "error", "enum", "fixed", "array", "map", "union"} {
		for _, pos := range []string{"field", "array", "map", "union"} {
			poss = append(poss, struct{ pos, n string }{pos, n})
		}
	}
	wraps := map[string]string{"wrapped": "", "wrapped-doc": `,"doc":"x"`, "wrapped-prop": `,"foo":"bar"`}
	for _, n := range []string{"T", "union"} {
		for _, pos := range []string{"wrapped", "wrapped-doc", "wrapped-prop"} {
			poss = append(poss, struct{ pos, n string }{pos, n})
		}
	}

	for _, k := range kinds {
		for _, dns := range defNSs {
			for _, rns := range refNSs {
				for _, pn := range poss {
					pos, n := pn.pos, pn.n
					t.Run(fmt.Sprintf("%s/%s/%s/%s/%s", k.name, dns, rns, pos, n), func(t *testing.T) {
						// Resolve the definition into (fullname, resolved namespace,
						// registration schemas).
						var fullname, defns string
						var regs []string
						switch dns {
						case "null":
							fullname, defns = n, ""
							regs = []string{k.def(n, "")}
						case "explicit":
							fullname, defns = "a.b."+n, "a.b"
							regs = []string{k.def(n, `,"namespace":"a.b"`)}
						case "inherited":
							fullname, defns = "a.b."+n, "a.b"
							regs = []string{fmt.Sprintf(`{"type":"record","name":"Wrap","namespace":"a.b","fields":[{"name":"w","type":%s}]}`, k.def(n, ""))}
						case "dotted":
							fullname, defns = "a.b."+n, "a.b"
							regs = []string{k.def("a.b."+n, "")}
						}
						// The self-contained oracle definition always carries an
						// explicit namespace. That includes "" to force null
						// inside a namespaced scope.
						selfDef := k.def(short(fullname), fmt.Sprintf(`,"namespace":%q`, defns))

						refNSval := map[string]string{"null": "", "same": defns, "diff": "z.z"}[rns]
						ref := fmt.Sprintf("%q", fullname)
						if extra, ok := wraps[pos]; ok {
							pos, ref = "field", `{"type":`+ref+extra+`}`
						}
						refSchema := fmt.Sprintf(`{"type":"record","name":"Ref"%s,"fields":[{"name":"f","type":%s}]}`,
							nsAttr(refNSval), posWrap(pos, ref))
						inlineSchema := fmt.Sprintf(`{"type":"record","name":"Ref"%s,"fields":[{"name":"f","type":%s}]}`,
							nsAttr(refNSval), posWrap(pos, selfDef))

						var c avro.SchemaCache
						for _, r := range regs {
							if _, err := c.Parse(r); err != nil {
								t.Fatalf("register %q: %v", r, err)
							}
						}
						viaCache, err := c.Parse(refSchema)
						if err != nil {
							t.Fatalf("cache parse %q: %v", refSchema, err)
						}
						inline, err := avro.Parse(inlineSchema)
						if err != nil {
							t.Fatalf("inline parse %q: %v", inlineSchema, err)
						}

						cc, ic := string(viaCache.Canonical()), string(inline.Canonical())
						if cc != ic {
							t.Errorf("canonical diverges:\n cache : %s\n inline: %s", cc, ic)
						}
						if string(viaCache.Fingerprint(avro.NewRabin())) != string(inline.Fingerprint(avro.NewRabin())) {
							t.Errorf("fingerprint diverges")
						}
						if _, err := avro.Parse(cc); err != nil {
							t.Errorf("cache canonical not self-contained: %v\n  %s", err, cc)
						}
						// Oracle-independent: the inner type must resolve to the
						// expected fullname. It must NOT absorb the reference
						// site's namespace.
						if !strings.Contains(cc, fmt.Sprintf(`"name":%q`, fullname)) {
							t.Errorf("inner type not at expected fullname %q:\n  %s", fullname, cc)
						}
						if rns == "diff" && refNSval != "" &&
							strings.Contains(cc, fmt.Sprintf(`"name":"%s.%s"`, refNSval, short(fullname))) {
							t.Errorf("inner type re-namespaced to reference site %q:\n  %s", refNSval, cc)
						}
					})
				}
			}
		}
	}
}

// ---------- matrix_cache_multiparse_test.go ----------

// The generative multi-parse SchemaCache net (Family 7: 807c6d9 -> 7cab9bd ->
// de3dca3 -> 254eee0). A schema built via a SchemaCache can reference named
// types defined in prior Parse calls, and those references resolve in the node
// tree. The JSON-derived metadata forms (Fingerprint / Canonical / Root /
// String) used to keep a dangling bare reference: non-self-contained,
// fingerprint-divergent, SOE/registry-interop-broken. The four-commit dribble
// fixed it one shape at a time: splice the inherited def in, preserve
// doc/order/props, keep the spliced def namespace-stable, dedupe
// overlapping/diamond defs.
//
// The existing regressions pin those as point cases, and
// TestMatrix_CacheSelfContainedNamespaces crosses a single reference against
// namespace/position/kind. Here we add the missing cross-product over the
// reference-graph topology: single, transitive chains, diamonds, wide overlap,
// diamond-with-a-chain-arm, a nested type referenced before its container, and
// a type referencing the same leaf twice. That is crossed with the namespace
// regime, the position the shared leaf sits in, the leaf kind, and the
// reference spelling (bare "X" vs wrapped {"type":"X"}).
//
// A later fix exposed the spelling axis. A cross-parse reference is accepted
// both ways, so the self-contained metadata must be identical
// for either. Two layers: a wrapped reference that splices must be replaced as
// a whole, else it self-contains as the invalid {"type":{X-def}} and the
// rebuild falls back to a dangling reference. A later wrapped occurrence of an
// already-inlined type must collapse to bare "X". Layer 2 is invisible to every
// single-reference topology, so repeat2 / repeat_chain / local_forwardref add
// it.
//
// For every shape we compare the cache-built schema to a logically-identical
// inline twin from an independent first-occurrence oracle. That oracle is
// mpEmitTwin: DFS pre-order, full at first occurrence, bare fullname after,
// exactly Java's NamedSchema.writeNameRef rule. It is spelling-independent, so
// it anchors both spellings to one canonical form. The wire bytes for a sample
// value are the oracle-independent anchor. Equal wire proves the two schemas
// are the same logical schema, so any divergence in the metadata forms is
// provably a metadata-form bug. We verify non-vacuity by neutering each fix in
// cache.go (see the test's closing comment).

// mpNode is one named type in an abstract multi-parse reference graph.
type mpNode struct {
	full  string   // fullname ("D" in the null namespace, else "ns.D")
	kind  string   // "record" | "enum" | "fixed"
	edges []mpEdge // record children, in field order (records only)
}

// mpEdge is a reference from a record to a named child. It sits in some
// position: a plain field, or inside an array / map / union.
type mpEdge struct {
	to    string // child fullname
	field string // field name carrying the reference
	pos   string // "field" | "array" | "map" | "union"
}

// mpGraph is a reference DAG plus its root. It also tracks any types defined
// nested inside another type's parse, rather than registered standalone.
type mpGraph struct {
	nodes  map[string]*mpNode
	root   string
	nested map[string]string // child fullname -> container it is defined inside
}

func mpShort(full string) string {
	if i := strings.LastIndex(full, "."); i >= 0 {
		return full[i+1:]
	}
	return full
}

func mpNS(full string) string {
	if i := strings.LastIndex(full, "."); i >= 0 {
		return full[:i]
	}
	return ""
}

func mpFull(ns, short string) string {
	if ns == "" {
		return short
	}
	return ns + "." + short
}

// mpPosWrap places x (a type definition object or a bare fullname-reference
// string) into the chosen reference position.
func mpPosWrap(pos string, x any) any {
	switch pos {
	case "array":
		return map[string]any{"type": "array", "items": x}
	case "map":
		return map[string]any{"type": "map", "values": x}
	case "union":
		return []any{"null", x}
	default: // field
		return x
	}
}

// mpNamedObj builds the JSON object for a named type. Every named object
// carries an explicit namespace, including "" for the null-namespace escape.
// That keeps the spelling identical to what the cache stores, so the normalized
// String() forms compare byte-for-byte regardless of enclosing scope. childType
// supplies each record field's type: a nested def for a first occurrence, a
// bare fullname after.
//
// Every type and field also carries doc and a custom prop, and every field an
// "order". Those are the non-canonical attributes commit 7cab9bd preserves
// through the splice. They are stripped from Canonical but must survive in
// String()/Root(). A splice that rebuilt from the attribute-poor node tree
// would drop them.
func mpNamedObj(n *mpNode, childType func(e mpEdge) any) map[string]any {
	o := map[string]any{
		"type": n.kind, "name": mpShort(n.full), "namespace": mpNS(n.full),
		"doc": mpShort(n.full) + " doc", "io.tag": mpShort(n.full) + "-tag",
	}
	switch n.kind {
	case "record":
		if len(n.edges) == 0 {
			o["fields"] = []any{mpField("n", "int")}
		} else {
			fields := make([]any, len(n.edges))
			for i, e := range n.edges {
				fields[i] = mpField(e.field, childType(e))
			}
			o["fields"] = fields
		}
	case "enum":
		o["symbols"] = []any{"A", "B"}
	case "fixed":
		o["size"] = 2
	}
	return o
}

// mpField builds a record field object carrying doc / order / a custom prop.
// Those field-level attributes live on the field, not the type, and must
// survive the splice, which rewrites only the field's "type" value.
func mpField(name string, typ any) map[string]any {
	return map[string]any{
		"name": name, "type": typ,
		"doc": name + " fdoc", "order": "ignore", "io.fprop": name + "-fp",
	}
}

// mpEmitTwin is the independent oracle: the single self-contained inline schema
// logically identical to the cache-built one. It walks the reference graph from
// the root in DFS pre-order. Each named type gets its full definition at the
// first occurrence and a bare fullname reference at every later one. That is
// the canonical first-occurrence form, Java's writeNameRef; the cache's splice
// reaches the same shape by deduping. The oracle never consults the cache
// machinery, so a cache<->twin divergence is a real metadata-form bug.
func mpEmitTwin(g *mpGraph) string {
	seen := map[string]bool{}
	var emit func(full string) any
	emit = func(full string) any {
		if seen[full] {
			return full // already defined earlier: a bare fullname reference
		}
		seen[full] = true
		return mpNamedObj(g.nodes[full], func(e mpEdge) any { return mpPosWrap(e.pos, emit(e.to)) })
	}
	b, err := json.Marshal(emit(g.root))
	if err != nil {
		panic(err)
	}
	return string(b)
}

// mpRefSpell renders a cross-parse name reference in the chosen spelling, the
// axis we had missed in the topology cross. Avro accepts a name reference
// written two ways: the bare fullname string "X", and the
// wrapped form {"type":"X"} whose sole key is "type". Both resolve to the same
// node, so the wire is identical. The splice that self-contains a cache schema
// must reach the same metadata for either spelling. The bug surface is the
// wrapped form: a wrapped cross-parse reference once hit the splice's general
// map path, recursing into the "type" value -> invalid {"type":{X-def}}.
// String()/Canonical() then silently fell back to a dangling reference while
// the bare form self-contained.
func mpRefSpell(spelling, ref string) any {
	if spelling == "wrapped" {
		return map[string]any{"type": ref}
	}
	return ref
}

// mpEmitStandalone emits one type's standalone schema string for a cache Parse.
// References to other (already-registered) types are rendered in the given
// spelling, bare fullname or wrapped {"type":...}. A child marked
// nested-in-this-type is emitted inline, since this parse registers it.
func mpEmitStandalone(full string, g *mpGraph, spelling string) string {
	n := g.nodes[full]
	tree := mpNamedObj(n, func(e mpEdge) any {
		if g.nested[e.to] == full {
			child := mpNamedObj(g.nodes[e.to], func(ce mpEdge) any { return mpPosWrap(ce.pos, mpRefSpell(spelling, ce.to)) })
			return mpPosWrap(e.pos, child)
		}
		return mpPosWrap(e.pos, mpRefSpell(spelling, e.to))
	})
	b, err := json.Marshal(tree)
	if err != nil {
		panic(err)
	}
	return string(b)
}

// mpSampleValue builds a value the schema accepts, for the wire-equality
// anchor. Union positions take the non-null branch so the referenced type is
// exercised.
func mpSampleValue(full string, g *mpGraph) any {
	n := g.nodes[full]
	switch n.kind {
	case "enum":
		return "A"
	case "fixed":
		return make([]byte, 2)
	default: // record
		m := map[string]any{}
		if len(n.edges) == 0 {
			m["n"] = int32(0)
			return m
		}
		for _, e := range n.edges {
			cv := mpSampleValue(e.to, g)
			switch e.pos {
			case "array":
				m[e.field] = []any{cv}
			case "map":
				m[e.field] = map[string]any{"k": cv}
			default: // field, union (non-null branch)
				m[e.field] = cv
			}
		}
		return m
	}
}

// mpNormJSON re-marshals a JSON string into a canonical key-sorted form. Two
// schema strings that differ only in key order / whitespace then compare equal.
// UseNumber keeps numeric literals verbatim, matching the cache's
// precision-preserving rebuild.
func mpNormJSON(t *testing.T, s string) string {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		t.Fatalf("normalize %q: %v", s, err)
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("normalize marshal: %v", err)
	}
	return string(b)
}

// mpBuildTopo constructs one reference-graph topology in the given namespace
// regime, with the shared leaf of the given kind. The position axis applies to
// the single edge that points at the shared leaf. That way the leaf is
// exercised in a field / array / map / union. It returns the graph and the
// standalone parse order (dependencies first); ok is false for an unsupported
// combination.
func mpBuildTopo(name, regime, leafKind, pos string) (g *mpGraph, parseOrder []string, ok bool) {
	carrierNS := map[string]string{"null": "", "ns": "ns", "mixed": "a"}[regime]
	leafNS := map[string]string{"null": "", "ns": "ns", "mixed": "b"}[regime]

	mk := func(root string, nodes ...*mpNode) *mpGraph {
		g := &mpGraph{nodes: map[string]*mpNode{}, root: root, nested: map[string]string{}}
		for _, n := range nodes {
			g.nodes[n.full] = n
		}
		return g
	}
	rec := func(full string, edges ...mpEdge) *mpNode { return &mpNode{full: full, kind: "record", edges: edges} }
	leaf := func(full string) *mpNode { return &mpNode{full: full, kind: leafKind} }
	e := func(to, field, p string) mpEdge { return mpEdge{to: to, field: field, pos: p} }

	R := mpFull(carrierNS, "R")
	D := mpFull(leafNS, "D")

	switch name {
	case "single":
		return mk(R, rec(R, e(D, "d", pos)), leaf(D)), []string{D}, true

	case "chain2":
		B := mpFull(carrierNS, "B")
		return mk(R, rec(R, e(B, "b", "field")), rec(B, e(D, "d", pos)), leaf(D)),
			[]string{D, B}, true

	case "chain3":
		B, C := mpFull(carrierNS, "B"), mpFull(carrierNS, "C")
		return mk(R, rec(R, e(B, "b", "field")), rec(B, e(C, "c", "field")), rec(C, e(D, "d", pos)), leaf(D)),
			[]string{D, C, B}, true

	case "diamond":
		B, C := mpFull(carrierNS, "B"), mpFull(carrierNS, "C")
		return mk(R, rec(R, e(B, "b", "field"), e(C, "c", "field")),
				rec(B, e(D, "d", pos)), rec(C, e(D, "d", "field")), leaf(D)),
			[]string{D, B, C}, true

	case "wide3":
		B, C, E := mpFull(carrierNS, "B"), mpFull(carrierNS, "C"), mpFull(carrierNS, "E")
		return mk(R, rec(R, e(B, "b", "field"), e(C, "c", "field"), e(E, "e", "field")),
				rec(B, e(D, "d", pos)), rec(C, e(D, "d", "field")), rec(E, e(D, "d", "field")), leaf(D)),
			[]string{D, B, C, E}, true

	case "diamond_chain":
		// R->{B,C}; B->M->D, C->D. D is shared at depth 2 (via M) and depth 1
		// (via C).
		B, C, M := mpFull(carrierNS, "B"), mpFull(carrierNS, "C"), mpFull(carrierNS, "M")
		return mk(R, rec(R, e(B, "b", "field"), e(C, "c", "field")),
				rec(B, e(M, "m", "field")), rec(M, e(D, "d", pos)), rec(C, e(D, "d", "field")), leaf(D)),
			[]string{D, M, C, B}, true

	case "nested_before":
		// Outer is defined standalone with a nested Inner; R references Inner
		// first, in `pos`, then Outer. Inner's def thus arrives twice, via the
		// standalone reference and inside Outer, so the splice must dedupe it.
		Inner := mpFull(leafNS, "Inner")
		Outer := mpFull(carrierNS, "Outer")
		g := mk(R, rec(R, e(Inner, "f1", pos), e(Outer, "f2", "field")),
			rec(Outer, e(Inner, "inner", "field")), leaf(Inner))
		g.nested[Inner] = Outer
		return g, []string{Outer}, true

	case "repeat2":
		// R references the same cached leaf D twice. d0 sits at a plain field,
		// the first occurrence, which the splice inlines as a full definition.
		// d1 sits at `pos`, a later occurrence the splice must leave as a bare
		// reference. Under the wrapped spelling d1 is {"type":"D"} and reaches
		// the splice's no-splice fall-through (already-inlined). That is exactly
		// the path the single-reference topologies never exercise. The wrapper
		// must collapse to bare "D" there, else String() diverges from the
		// bare-spelled / inline twin (whose later occurrence is bare "D").
		return mk(R, rec(R, e(D, "d0", "field"), e(D, "d1", pos)), leaf(D)), []string{D}, true

	case "repeat_chain":
		// The same repeated reference one level down: a cross-parse carrier B
		// references D twice (b0 field, b1 at `pos`), and R references B. B's
		// stored self-contained definition therefore already carries a later
		// reference to D. The wrapper on that stored reference must collapse
		// when B itself is self-contained. It must also survive re-splicing into
		// R as a bare reference, not a re-wrapped one.
		B := mpFull(carrierNS, "B")
		return mk(R, rec(R, e(B, "b", "field")), rec(B, e(D, "b0", "field"), e(D, "b1", pos)), leaf(D)),
			[]string{D, B}, true
	}
	return nil, nil, false
}

// mpRootEqual deep-compares two Root() SchemaNode trees. Root() resolves
// namespaces and preserves every attribute (doc/order/props/aliases/defaults).
// Equal trees therefore mean the cache and inline String()/Root() forms
// describe the same schema down to every attribute, independent of
// bare-vs-dotted or inherited-vs-explicit spelling.
func mpRootEqual(a, b avro.SchemaNode) bool { return reflect.DeepEqual(a, b) }

// mpRunCache parses deps into a fresh SchemaCache (in order) and returns the
// schema for the final root parse.
func mpRunCache(t *testing.T, deps []string, root string) *avro.Schema {
	t.Helper()
	var c avro.SchemaCache
	for _, d := range deps {
		if _, err := c.Parse(d); err != nil {
			t.Fatalf("register %q: %v", d, err)
		}
	}
	s, err := c.Parse(root)
	if err != nil {
		t.Fatalf("cache parse root %q: %v", root, err)
	}
	return s
}

// mpAssertSelfContained is the four-form differential. A cache-built schema
// must match its logically-identical inline twin on Fingerprint / Canonical /
// Root / String, and every metadata form must re-parse standalone. The wire
// bytes and a decode round trip are the oracle-independent anchor. Equal wire
// proves the two are the same logical schema, so any metadata divergence is a
// real bug.
//
// canonReparses says whether Parse(Canonical()) is expected to succeed. PCF
// drops namespace attributes and writes fullnames, so a null-namespace type
// nested in a namespaced scope re-reads as inheriting that scope. That is an
// intentionally non-re-parseable, fingerprint-faithful form (Java
// emits byte-identical ambiguity). String() keeps the explicit "namespace":""
// escape, so it always re-parses.
func mpAssertSelfContained(t *testing.T, viaCache, inline *avro.Schema, val any, cacheSchema, twinSchema string, canonReparses bool) {
	t.Helper()

	_, perr := avro.Parse(viaCache.String(), avro.WithLaxNames(func(string) error { return nil }))
	if _, werr := ocf.NewWriter(new(bytes.Buffer), viaCache); (werr == nil) != (perr == nil) {
		t.Fatalf("ocf.NewWriter: %v, but the text parsing on its own: %v\n schema=%s", werr, perr, cacheSchema)
	}

	wc, err := viaCache.AppendEncode(nil, val)
	if err != nil {
		t.Fatalf("cache encode: %v\n schema=%s", err, cacheSchema)
	}
	wi, err := inline.AppendEncode(nil, val)
	if err != nil {
		t.Fatalf("inline encode: %v\n twin=%s", err, twinSchema)
	}
	if !bytes.Equal(wc, wi) {
		t.Fatalf("twin is not logically identical (wire differs):\n cache =%x\n inline=%x\n cacheSchema=%s\n twin=%s", wc, wi, cacheSchema, twinSchema)
	}
	var ac, ai any
	if _, err := viaCache.Decode(wc, &ac); err != nil {
		t.Fatalf("cache decode: %v", err)
	}
	if _, err := inline.Decode(wi, &ai); err != nil {
		t.Fatalf("inline decode: %v", err)
	}
	if !matEqual(ac, ai) {
		t.Errorf("decoded values differ:\n c=%#v\n i=%#v", ac, ai)
	}

	// Canonical + Fingerprint (the cross-language / SOE interop forms).
	if cc, ic := string(viaCache.Canonical()), string(inline.Canonical()); cc != ic {
		t.Errorf("Canonical diverges:\n cache : %s\n inline: %s", cc, ic)
	}
	if !bytes.Equal(viaCache.Fingerprint(avro.NewRabin()), inline.Fingerprint(avro.NewRabin())) {
		t.Errorf("Fingerprint diverges (SOE/registry interop break)")
	}

	// String: normalized byte-equality (every preserved attribute, every named
	// type at its first occurrence).
	if cs, is := mpNormJSON(t, viaCache.String()), mpNormJSON(t, inline.String()); cs != is {
		t.Errorf("String diverges:\n cache : %s\n inline: %s", cs, is)
	}

	// Root: attribute-complete, namespace-resolved structural form.
	if !mpRootEqual(*viaCache.Root(), *inline.Root()) {
		t.Errorf("Root diverges:\n cache : %+v\n inline: %+v", viaCache.Root(), inline.Root())
	}

	// Self-containment: every metadata form re-parses standalone (except a
	// canonical with PCF-lossy null-ns-in-namespaced nesting; see canonReparses).
	if canonReparses {
		if _, err := avro.Parse(string(viaCache.Canonical())); err != nil {
			t.Errorf("Parse(cache.Canonical()) FAILS — not self-contained: %v\n %s", err, viaCache.Canonical())
		}
	}
	if _, err := avro.Parse(viaCache.String()); err != nil {
		t.Errorf("Parse(cache.String()) FAILS — not self-contained: %v\n %s", err, viaCache.String())
	}
	croot := viaCache.Root()
	if _, err := croot.Schema(); err != nil {
		t.Errorf("cache.Root().Schema() FAILS to rebuild: %v", err)
	}
}

// mpJSON marshals a generic tree to a compact JSON string.
func mpJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(b)
}

// mpRecObj builds an attributed record object with the given field objects.
func mpRecObj(full string, fields ...any) map[string]any {
	return map[string]any{
		"type": "record", "name": mpShort(full), "namespace": mpNS(full),
		"doc": mpShort(full) + " doc", "io.tag": mpShort(full) + "-tag",
		"fields": fields,
	}
}

// mpFwdObj builds an attributed named def for the forward-ref family: a record
// with nf int fields (v0..), or an enum / fixed. Two same-short-name types are
// made wire-distinguishable by their field count. A mis-bound reference then
// shows up in the wire-equality anchor.
func mpFwdObj(full, kind string, nf int) map[string]any {
	o := map[string]any{
		"type": kind, "name": mpShort(full), "namespace": mpNS(full),
		"doc": mpShort(full) + " doc", "io.tag": mpShort(full) + "-tag",
	}
	switch kind {
	case "record":
		fs := make([]any, nf)
		for i := range nf {
			fs[i] = mpField(fmt.Sprintf("v%d", i), "int")
		}
		o["fields"] = fs
	case "enum":
		o["symbols"] = []any{"A", "B"}
	case "fixed":
		o["size"] = 2
	}
	return o
}

// mpFwdVal builds a value for an mpFwdObj of the given kind / field count.
func mpFwdVal(kind string, nf int) any {
	switch kind {
	case "enum":
		return "A"
	case "fixed":
		return make([]byte, 2)
	default:
		m := map[string]any{}
		for i := range nf {
			m[fmt.Sprintf("v%d", i)] = int32(0)
		}
		return m
	}
}

// mpEmitInheritedWrapper registers leafFull nested inside a wrapper record
// whose namespace the leaf inherits: the leaf definition itself carries no
// explicit "namespace". This is the de3dca3 surface: such a definition, stored
// for later cross-parse splicing, must keep its resolved (inherited) fullname
// when spliced into a differently-namespaced reference site. It must not
// re-inherit that site's namespace. (mpBuildTopo's "mixed" regime puts the leaf
// in namespace "b" and the carriers/root in "a", so the splice site's namespace
// differs.)
func mpEmitInheritedWrapper(leafFull, kind string) string {
	leafDef := mpNamedObj(&mpNode{full: leafFull, kind: kind}, func(mpEdge) any { return "int" })
	delete(leafDef, "namespace") // drop the explicit namespace -> inherit the wrapper's
	wrap := map[string]any{
		"type": "record", "name": "Wrap", "namespace": mpNS(leafFull),
		"doc": "Wrap doc", "io.tag": "Wrap-tag",
		"fields": []any{map[string]any{
			"name": "w", "type": leafDef,
			"doc": "w fdoc", "order": "ignore", "io.fprop": "w-fp",
		}},
	}
	return mpJSON(wrap)
}

func TestMatrix_SchemaCacheMultiParseSelfContained(t *testing.T) {
	t.Parallel()
	topos := []string{"single", "chain2", "chain3", "diamond", "wide3", "diamond_chain", "nested_before", "repeat2", "repeat_chain"}
	regimes := []string{"null", "ns", "mixed"}
	positions := []string{"field", "array", "map", "union"}
	kinds := []string{"record", "enum", "fixed"}
	// The spelling axis the net had missed. A cross-parse reference is written
	// either as the bare fullname "X" or the wrapped {"type":"X"}, both
	// accepted. The self-contained metadata must be identical for either,
	// since the wire is. The twin is spelling-independent, always the canonical
	// first-occurrence inline form, so it anchors both spellings. Bare is the
	// control that already self-contained; wrapped is the form whose splice was
	// the bug. The repeat2 / repeat_chain topologies make the wrapped column
	// non-vacuous: a later wrapped occurrence of an inlined type must collapse
	// to bare in String(), not survive as {"type":"X"}.
	spellings := []string{"bare", "wrapped"}

	var cells int

	// --- core net: spelling × topology × namespace regime × position × leaf kind ---
	for _, spelling := range spellings {
		for _, topo := range topos {
			for _, regime := range regimes {
				for _, pos := range positions {
					for _, kind := range kinds {
						g, parseOrder, ok := mpBuildTopo(topo, regime, kind, pos)
						if !ok {
							continue
						}
						name := fmt.Sprintf("%s/%s/%s/%s/%s", spelling, topo, regime, pos, kind)
						t.Run(name, func(t *testing.T) {
							cells++
							deps := make([]string, len(parseOrder))
							for i, fn := range parseOrder {
								deps[i] = mpEmitStandalone(fn, g, spelling)
							}
							rootSchema := mpEmitStandalone(g.root, g, spelling)
							viaCache := mpRunCache(t, deps, rootSchema)

							twinSchema := mpEmitTwin(g)
							inline, err := avro.Parse(twinSchema)
							if err != nil {
								t.Fatalf("inline twin parse %q: %v", twinSchema, err)
							}
							// The core net never nests a null-ns type in a namespaced
							// scope, a regime being all-null or all-namespaced. The
							// canonical therefore always re-parses.
							mpAssertSelfContained(t, viaCache, inline, mpSampleValue(g.root, g), rootSchema, twinSchema, true)
						})
					}
				}
			}
		}
	}

	// --- forward-ref family: positional binding of a reference relative to a
	// local definition, including the namespace-shadow corner ---
	//
	// spliceSchema binds a reference the way the parser does: eager,
	// in-scope-first, and positional. A local definition wins only for
	// references after it; a reference BEFORE it binds the cache-inherited type.
	// Below we cross the reference/def order with a distinct-name vs
	// same-short-name-across-namespaces collision. Each expressible case carries
	// an inline twin for the four-form differential.
	type fwd struct {
		name           string
		deps           []string
		root           string
		twin           string
		value          any
		canonNoReparse bool // canonical is PCF-lossy (null-ns nested in a namespaced scope)
	}
	var cases []fwd

	// The cached cross-parse reference is crossed with the spelling axis. It
	// splices in place, the local def being a distinct type or not yet in scope.
	// The rebuild therefore normalizes either spelling, and the four forms match
	// the full-def twin. Wrapped here is the splice surface reached at the
	// positional / shadow corner the single-spelling family never crossed.
	for _, spelling := range spellings {
		for _, k := range kinds {
			P, L, R := "x.P", "x.L", "x.R"
			depP := mpJSON(mpFwdObj(P, k, 1))
			// Reference to the cached type BEFORE a local def of a distinct type:
			// the ref splices, the local def stays.
			cases = append(cases, fwd{
				name:  "distinct_ref_before_def/" + spelling + "/" + k,
				deps:  []string{depP},
				root:  mpJSON(mpRecObj(R, mpField("f1", mpRefSpell(spelling, P)), mpField("f2", mpFwdObj(L, k, 1)))),
				twin:  mpJSON(mpRecObj(R, mpField("f1", mpFwdObj(P, k, 1)), mpField("f2", mpFwdObj(L, k, 1)))),
				value: map[string]any{"f1": mpFwdVal(k, 1), "f2": mpFwdVal(k, 1)},
			})
			// Local def of a distinct type BEFORE the cached reference.
			cases = append(cases, fwd{
				name:  "distinct_def_before_ref/" + spelling + "/" + k,
				deps:  []string{depP},
				root:  mpJSON(mpRecObj(R, mpField("f1", mpFwdObj(L, k, 1)), mpField("f2", mpRefSpell(spelling, P)))),
				twin:  mpJSON(mpRecObj(R, mpField("f1", mpFwdObj(L, k, 1)), mpField("f2", mpFwdObj(P, k, 1)))),
				value: map[string]any{"f1": mpFwdVal(k, 1), "f2": mpFwdVal(k, 1)},
			})
		}
	}

	// Shadow corner, expressible direction: a bare ref to a cached null-namespace
	// type appears BEFORE a local same-short-name type in the enclosing
	// namespace. Eager positional binding sends the bare ref to the cached
	// null-namespace type, the local x.T not yet being in scope. The splice must
	// inline the 1-field null-ns T, not the 2-field x.T. Field counts differ so a
	// mis-bind would change the wire.
	{
		T, xT, R := "T", "x.T", "x.R"
		depT := mpJSON(mpFwdObj(T, "record", 1))
		posVal := func(pos string, v any) any {
			switch pos {
			case "array":
				return []any{v}
			case "map":
				return map[string]any{"k": v}
			default: // field, union (non-null branch)
				return v
			}
		}
		// We cross the shadowed reference over every position and spelling.
		// spliceSchema walks fields, array items, map values, and union
		// branches through distinct arms, so the forward-shadow splice must
		// fire in each. The wrapped spelling must reach the splice as a whole
		// at the shadow corner too. The bare ref binds the cached null-ns T
		// because the local x.T is not yet in scope.
		for _, spelling := range spellings {
			for _, pos := range []string{"field", "union", "array", "map"} {
				cases = append(cases, fwd{
					name:  "shadow_nullref_before_nsdef/" + spelling + "/" + pos,
					deps:  []string{depT},
					root:  mpJSON(mpRecObj(R, mpField("f1", mpPosWrap(pos, mpRefSpell(spelling, T))), mpField("f2", mpFwdObj(xT, "record", 2)))),
					twin:  mpJSON(mpRecObj(R, mpField("f1", mpPosWrap(pos, mpFwdObj(T, "record", 1))), mpField("f2", mpFwdObj(xT, "record", 2)))),
					value: map[string]any{"f1": posVal(pos, mpFwdVal("record", 1)), "f2": mpFwdVal("record", 2)},
					// f1's spliced null-ns T nests in the namespaced x.R: its PCF form
					// is the documented lossy-but-fingerprint-faithful kind.
					canonNoReparse: true,
				})
			}
		}
		// Reverse: the local x.T is defined first, so the later bare "T" binds
		// the local x.T (in scope). The cached null-ns T is never referenced:
		// no splice, self-contained as written.
		cases = append(cases, fwd{
			name:  "shadow_nsdef_before_nullref",
			deps:  []string{depT},
			root:  mpJSON(mpRecObj(R, mpField("f1", mpFwdObj(xT, "record", 2)), mpField("f2", T))),
			twin:  mpJSON(mpRecObj(R, mpField("f1", mpFwdObj(xT, "record", 2)), mpField("f2", T))),
			value: map[string]any{"f1": mpFwdVal("record", 2), "f2": mpFwdVal("record", 2)},
		})
	}

	// Pure within-parse forward reference crossed with spelling. The parse
	// references a cached type C, which is cross-parse, so the self-containment
	// rebuild runs. It also references a local type Q before Q's own definition.
	// The forward reference must NOT splice, Q being local rather than
	// inherited, so it stays a bare reference to the later definition. The
	// wrapped spelling exercises the splice's no-splice fall-through directly:
	// {"type":"Q"} must collapse to the bare "Q" the canonical / inline twin
	// carries. The twin is written in the same reference-before-definition
	// order, the cache preserving source order, so the four forms compare
	// field-for-field.
	for _, spelling := range spellings {
		for _, k := range kinds {
			C, Q, R := "x.C", "x.Q", "x.R"
			depC := mpJSON(mpFwdObj(C, k, 1))
			cases = append(cases, fwd{
				name: "local_forwardref/" + spelling + "/" + k,
				deps: []string{depC},
				root: mpJSON(mpRecObj(R,
					mpField("f0", mpRefSpell(spelling, C)), // cross-parse ref -> splices, triggers rebuild
					mpField("f1", mpRefSpell(spelling, Q)), // forward ref to local Q (defined at f2)
					mpField("f2", mpFwdObj(Q, k, 1)))),     // Q defined here
				twin: mpJSON(mpRecObj(R,
					mpField("f0", mpFwdObj(C, k, 1)),
					mpField("f1", Q), // canonical bare reference
					mpField("f2", mpFwdObj(Q, k, 1)))),
				value: map[string]any{"f0": mpFwdVal(k, 1), "f1": mpFwdVal(k, 1), "f2": mpFwdVal(k, 1)},
			})
		}
	}

	// Shadow corner: a null-namespace D is carried (self-contained) by two
	// namespaced records F and G, while an enclosing-namespace x.D shadows its
	// short name. The splice inlines x.D, then F (with null-ns D), then G
	// (with null-ns D again). The duplicate null-ns D inside G's subtree is
	// written ".D": a bare "D" would re-bind to x.D at that position
	// (refKeys binds enclosing-first).
	{
		D, xF, xG, xD, A := "D", "x.F", "x.G", "x.D", "x.A"
		cases = append(cases, fwd{
			name: "shadow_corner",
			deps: []string{
				mpJSON(mpFwdObj(D, "record", 1)),      // null-ns D (1 field)
				mpJSON(mpRecObj(xF, mpField("d", D))), // x.F.d -> bare "D" (null-ns, x.D not yet defined)
				mpJSON(mpRecObj(xG, mpField("d", D))), // x.G.d -> bare "D"
				mpJSON(mpFwdObj(xD, "record", 2)),     // shadowing x.D (2 fields)
			},
			root: mpJSON(mpRecObj(A, mpField("p", xD), mpField("f", xF), mpField("g", xG))),
			twin: mpJSON(mpRecObj(A, mpField("p", mpFwdObj(xD, "record", 2)),
				mpField("f", mpRecObj(xF, mpField("d", mpFwdObj(D, "record", 1)))),
				mpField("g", mpRecObj(xG, mpField("d", "."+D))))),
			canonNoReparse: true,
			value: map[string]any{
				"p": mpFwdVal("record", 2),
				"f": map[string]any{"d": mpFwdVal("record", 1)},
				"g": map[string]any{"d": mpFwdVal("record", 1)},
			},
		})
	}

	// A cached definition's short name T inside namespace a binds the
	// null-namespace T where its own parse bound it: eagerly, T read before
	// a.T, or forward, with no a.T in that parse. The schema it splices into
	// can define a.T, or splice a.T from a later cache parse, before or after
	// the reference. The splice writes T's definition there, or keeps the
	// bare "T" where it still binds T. Where a.T is already defined and T is
	// too, the bare "T" binds a.T, so the splice writes ".T".
	// The fixed T and the record a.T differ on the wire.
	for _, spelling := range spellings {
		T, aT, aS := "T", "a.T", "a.S"
		ref := mpRefSpell(spelling, T)
		cases = append(cases,
			fwd{
				name: "cached_eager_nullref/" + spelling,
				deps: []string{mpJSON(mpRecObj("R",
					mpField("x", mpFwdObj(T, "fixed", 1)),
					mpField("r", mpRecObj(aS, mpField("y", ref), mpField("z", mpFwdObj(aT, "record", 1))))))},
				root: mpJSON(mpRecObj("Top", mpField("s", aS))),
				twin: mpJSON(mpRecObj("Top", mpField("s", mpRecObj(aS,
					mpField("y", mpFwdObj(T, "fixed", 1)), mpField("z", mpFwdObj(aT, "record", 1)))))),
				value:          map[string]any{"s": map[string]any{"y": mpFwdVal("fixed", 1), "z": mpFwdVal("record", 1)}},
				canonNoReparse: true,
			},
			fwd{
				name: "cached_forward_nullref/nsdef_after/" + spelling,
				deps: []string{
					mpJSON(mpRecObj("R", mpField("r", mpRecObj(aS, mpField("y", ref))), mpField("x", mpFwdObj(T, "fixed", 1)))),
					mpJSON(mpFwdObj(aT, "record", 1)),
				},
				root: mpJSON(mpRecObj("Top", mpField("s", aS), mpField("t", aT))),
				twin: mpJSON(mpRecObj("Top",
					mpField("s", mpRecObj(aS, mpField("y", mpFwdObj(T, "fixed", 1)))),
					mpField("t", mpFwdObj(aT, "record", 1)))),
				value:          map[string]any{"s": map[string]any{"y": mpFwdVal("fixed", 1)}, "t": mpFwdVal("record", 1)},
				canonNoReparse: true,
			},
			fwd{
				name: "cached_forward_nullref/nsdef_before/" + spelling,
				deps: []string{
					mpJSON(mpRecObj("R", mpField("r", mpRecObj(aS, mpField("y", ref))), mpField("x", mpFwdObj(T, "fixed", 1)))),
					mpJSON(mpFwdObj(aT, "record", 1)),
				},
				root: mpJSON(mpRecObj("Top", mpField("t", aT), mpField("s", aS))),
				twin: mpJSON(mpRecObj("Top",
					mpField("t", mpFwdObj(aT, "record", 1)),
					mpField("s", mpRecObj(aS, mpField("y", mpFwdObj(T, "fixed", 1)))))),
				value:          map[string]any{"t": mpFwdVal("record", 1), "s": map[string]any{"y": mpFwdVal("fixed", 1)}},
				canonNoReparse: true,
			},
			// a.T comes from a later cache parse and the last schema never
			// names it: y keeps the bare "T", which binds the T beside it.
			fwd{
				name: "cached_nullref_unnamed_later_nsdef/" + spelling,
				deps: []string{
					mpJSON(mpRecObj(aS, mpField("x", mpFwdObj(T, "fixed", 1)), mpField("y", ref))),
					mpJSON(mpFwdObj(aT, "record", 1)),
				},
				root: mpJSON(mpRecObj("Top", mpField("s", aS))),
				twin: mpJSON(mpRecObj("Top", mpField("s", mpRecObj(aS,
					mpField("x", mpFwdObj(T, "fixed", 1)), mpField("y", T))))),
				value:          map[string]any{"s": map[string]any{"x": mpFwdVal("fixed", 1), "y": mpFwdVal("fixed", 1)}},
				canonNoReparse: true,
			},
			// The parse that defines a.S splices the cached T at x and defines
			// a.T after a.S: the stored a.S carries T's definition and a bare
			// "T" at y.
			fwd{
				name: "cached_nullref_same_parse_nsdef/" + spelling,
				deps: []string{
					mpJSON(mpFwdObj(T, "fixed", 1)),
					mpJSON(mpRecObj("R",
						mpField("r", mpRecObj(aS, mpField("x", ref), mpField("y", ref))),
						mpField("t", mpFwdObj(aT, "record", 1)))),
				},
				root: mpJSON(mpRecObj("Top", mpField("s", aS))),
				twin: mpJSON(mpRecObj("Top", mpField("s", mpRecObj(aS,
					mpField("x", mpFwdObj(T, "fixed", 1)), mpField("y", T))))),
				value:          map[string]any{"s": map[string]any{"x": mpFwdVal("fixed", 1), "y": mpFwdVal("fixed", 1)}},
				canonNoReparse: true,
			},
			// The last schema is a.T itself, defined before the splice, so
			// inside a.S only ".T" binds the T that x defines.
			fwd{
				name: "cached_nullref_shadowed/" + spelling,
				deps: []string{mpJSON(mpRecObj(aS, mpField("x", mpFwdObj(T, "fixed", 1)), mpField("y", ref)))},
				root: mpJSON(mpRecObj(aT, mpField("s", aS))),
				twin: mpJSON(mpRecObj(aT, mpField("s", mpRecObj(aS,
					mpField("x", mpFwdObj(T, "fixed", 1)), mpField("y", "."+T))))),
				value:          map[string]any{"s": map[string]any{"x": mpFwdVal("fixed", 1), "y": mpFwdVal("fixed", 1)}},
				canonNoReparse: true,
			},
		)
	}

	// The first reference to a cached type splices its definition. A later
	// wrapped reference that carries a custom property stays a reference, and
	// keeps the property.
	for _, k := range kinds {
		P, R := "x.P", "x.R"
		wrapped := map[string]any{"type": P, "io.ref": "v"}
		cases = append(cases, fwd{
			name:  "repeat_wrapped_prop/" + k,
			deps:  []string{mpJSON(mpFwdObj(P, k, 1))},
			root:  mpJSON(mpRecObj(R, mpField("f0", P), mpField("f1", wrapped))),
			twin:  mpJSON(mpRecObj(R, mpField("f0", mpFwdObj(P, k, 1)), mpField("f1", wrapped))),
			value: map[string]any{"f0": mpFwdVal(k, 1), "f1": mpFwdVal(k, 1)},
		})
	}

	for _, fc := range cases {
		t.Run("forward/"+fc.name, func(t *testing.T) {
			cells++
			s := mpRunCache(t, fc.deps, fc.root)
			inline, err := avro.Parse(fc.twin)
			if err != nil {
				t.Fatalf("twin parse %q: %v", fc.twin, err)
			}
			mpAssertSelfContained(t, s, inline, fc.value, fc.root, fc.twin, !fc.canonNoReparse)
		})
	}

	// --- inherited-namespace family: the cross-parse-referenced leaf derives its
	// namespace from an enclosing wrapper in its defining parse (no explicit
	// "namespace"). It is then referenced from a different namespace (mixed
	// regime: leaf in "b", carriers/root in "a"). The stored definition must
	// keep its resolved fullname (b.D) when spliced into the "a" scope, not
	// re-inherit "a" (de3dca3). We cross that with topology, so the inherited
	// def is reached directly, through a chain, and through both diamond arms:
	// coverage the single-reference TestMatrix_CacheSelfContainedNamespaces does
	// not have. Spelling is crossed in too, so a wrapped reference to an
	// inherited-namespace cached leaf splices the explicit-fullname def too. ---
	for _, spelling := range spellings {
		for _, topo := range []string{"single", "chain2", "diamond"} {
			for _, kind := range kinds {
				for _, pos := range []string{"field", "union"} {
					g, parseOrder, ok := mpBuildTopo(topo, "mixed", kind, pos)
					if !ok {
						continue
					}
					name := fmt.Sprintf("inherited_ns/%s/%s/%s/%s", spelling, topo, pos, kind)
					t.Run(name, func(t *testing.T) {
						cells++
						deps := make([]string, len(parseOrder))
						for i, fn := range parseOrder {
							deps[i] = mpEmitStandalone(fn, g, spelling)
						}
						// Register the leaf (parseOrder[0]) via an inherited-namespace
						// wrapper rather than a standalone explicit-namespace def.
						deps[0] = mpEmitInheritedWrapper(parseOrder[0], kind)
						rootSchema := mpEmitStandalone(g.root, g, spelling)
						viaCache := mpRunCache(t, deps, rootSchema)
						twinSchema := mpEmitTwin(g)
						inline, err := avro.Parse(twinSchema)
						if err != nil {
							t.Fatalf("inline twin parse %q: %v", twinSchema, err)
						}
						mpAssertSelfContained(t, viaCache, inline, mpSampleValue(g.root, g), rootSchema, twinSchema, true)
					})
				}
			}
		}
	}

	// A null-namespace T referenced beside a.T, which a cached a.T defines:
	// the splice spells the reference ".T", so the text stands alone, and
	// DecodeJSON on a resolved schema gives what Decode gives.
	t.Run("null_namespace_namesake", func(t *testing.T) {
		ct := avro.CustomType{AvroType: "int", Decode: func(v any, _ *avro.SchemaNode) (any, error) { return v, nil }}
		var c avro.SchemaCache
		for _, s := range []string{
			`{"type":"fixed","name":"T","size":1}`,
			`{"type":"record","name":"T","namespace":"a","fields":[{"name":"g","type":".T"},{"name":"n","type":"int"}]}`,
		} {
			if _, err := c.Parse(s, ct); err != nil {
				t.Fatal(err)
			}
		}
		w, err := c.Parse(`{"type":"record","name":"R","fields":[{"name":"p","type":".T"},{"name":"q","type":"a.T"}]}`, ct)
		if err != nil {
			t.Fatal(err)
		}
		alone := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"p","type":{"type":"fixed","name":"T","size":1}},{"name":"q","type":{"type":"record","name":"T","namespace":"a","fields":[{"name":"g","type":".T"},{"name":"n","type":"int"}]}}]}`)
		re, err := avro.Parse(w.String())
		if err != nil {
			t.Fatalf("the writer's text does not parse on its own: %v\n%s", err, w.String())
		}
		if !bytes.Equal(w.Canonical(), alone.Canonical()) || !bytes.Equal(re.Canonical(), alone.Canonical()) {
			t.Errorf("canonical forms: cache %s, its text %s, want %s", w.Canonical(), re.Canonical(), alone.Canonical())
		}
		r, err := avro.Parse(`{"type":"record","name":"R","fields":[{"name":"p","type":{"type":"fixed","name":"T","size":1}},{"name":"q","type":{"type":"record","name":"T","namespace":"a","fields":[{"name":"g","type":".T"},{"name":"n","type":"int"}]}},{"name":"extra","type":"int","default":0}]}`, ct)
		if err != nil {
			t.Fatal(err)
		}
		res, err := avro.Resolve(w, r)
		if err != nil {
			t.Fatalf("Resolve: %v", err)
		}
		in := map[string]any{"p": []byte{1}, "q": map[string]any{"g": []byte{2}, "n": int32(3)}}
		wire, err := w.Encode(in)
		if err != nil {
			t.Fatal(err)
		}
		var got, gotJ map[string]any
		if _, err := res.Decode(wire, &got); err != nil || got["extra"] != int32(0) {
			t.Errorf("resolved decode: %v, err %v", got, err)
		}
		if err := res.DecodeJSON([]byte(`{"p":"\u0001","q":{"g":"\u0002","n":3}}`), &gotJ); err != nil || !reflect.DeepEqual(gotJ, got) {
			t.Errorf("resolved DecodeJSON: %v, err %v; want %v, as Decode gives", gotJ, err, got)
		}
		var file bytes.Buffer
		fw, err := ocf.NewWriter(&file, w)
		if err != nil {
			t.Fatalf("ocf.NewWriter: %v", err)
		}
		if err := fw.Encode(in); err != nil {
			t.Fatal(err)
		}
		if err := fw.Close(); err != nil {
			t.Fatal(err)
		}
		fr, err := ocf.NewReader(&file)
		if err != nil {
			t.Fatal(err)
		}
		defer fr.Close()
		var back any
		if err := fr.Decode(&back); err != nil || !reflect.DeepEqual(back, any(in)) {
			t.Errorf("read back %v, err %v; want %v", back, err, in)
		}
		if res, err := avro.Resolve(r, w); err != nil {
			t.Errorf("Resolve onto the cache schema: %v", err)
		} else if _, err := ocf.NewWriter(new(bytes.Buffer), res); err != nil {
			t.Errorf("ocf.NewWriter of a schema resolved onto the cache schema: %v", err)
		}
	})

	t.Logf("multi-parse self-containment net: %d cells", cells)
}

// Non-vacuity (neuter cache.go's spliceSchema, observe the failures):
//
//   - Collapse the wrapper only when the wrapped reference splices: the 76
//     repeat2 / repeat_chain / local_forwardref wrapped cells fail with "String
//     diverges", the later wrapped {"type":"X"} surviving where the twin
//     carries bare "X". Canonical/Fingerprint/Root still match, since PCF
//     emits bare, so String is the only surface, exactly the layer the
//     single-reference topologies cannot reach.
//   - Remove the whole wrapped-reference detection: all 356 wrapped cells fail
//     with every form diverging and "not self-contained". The splice produced
//     the invalid {"type":{X-def}} and the metadata fell back to a dangling
//     reference. The bare cells stay green throughout, proving the spelling
//     axis is what catches the bug.

// TestGenerative_SchemaCacheSequences builds random schemas over the naming
// axis, splits named definitions out of each into earlier SchemaCache parses,
// and checks the last parse's metadata against its encoder and decoder. Every
// name but the root's is one of three short names, in the null namespace or
// in "a", so a short name inside "a" often has two types it can bind, and
// which one it binds depends on what each parse has read. Every type's values
// name it, so a reference bound to another type changes the value.
//
// For each case, Parse(String()) decodes the codec's wire to the same values
// and encodes them to the same wire, Root().Schema() has the parse's
// canonical form, and an OCF file written with the schema reads back the same
// values. String() always parses.
//
// The last string is parsed in several ways: once on its own, again under
// WithLaxNames, twice with CustomTypes, and from its String(). In most cases
// each parse with CustomTypes has its own, so a value shows which parse's
// CustomTypes ran at each place: those of the parse whose text has the place.
// Some parses have none for a record. Each way must encode and decode every
// value the same on both wires, and as the reader of a schema from Resolve.
//
// Each seed replays: the case's subtest name is its seed.
func TestGenerative_SchemaCacheSequences(t *testing.T) {
	t.Parallel()
	const cases = 3000
	var checked, valued, rebuilt, customs, mixed int
	for seed := range uint64(cases) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			r := rand.New(rand.NewPCG(seed, 0xcace))
			seq, top, ok := cacheGenSequence(r)
			if !ok {
				return
			}
			texts := append(slices.Clone(seq), top)
			marks := make([]cacheGenMark, len(texts))
			for i := range marks {
				marks[i] = cacheGenMark{i, r.IntN(3) != 0}
			}
			if r.IntN(4) == 0 {
				marks = slices.Repeat(marks[:1], len(texts))
			}
			// We parse each string again right after its first parse, so the
			// cache has the same other types: under WithLaxNames into c, and
			// with the CustomTypes of its mark into cc. The later parse must
			// give what the first gave.
			var c, cc avro.SchemaCache
			var s, lax, ct, ctAgain *avro.Schema
			var again []string
			firsts, cts := make([]*avro.Schema, len(seq)), make([]*avro.Schema, len(seq))
			for i, text := range texts {
				var err, laxErr, ctErr, ctAgainErr error
				if s, err = c.Parse(text); err != nil {
					return // a definition split out of its scope can dangle
				}
				lax, laxErr = c.Parse(text, avro.WithLaxNames(nil))
				again = cacheGenAgain(again, "WithLaxNames", text, s, nil, lax, laxErr)
				ct, ctErr = cc.Parse(text, marks[i].opts()...)
				ctAgain, ctAgainErr = cc.Parse(text, marks[i].opts()...)
				again = cacheGenAgain(again, "a CustomType", text, ct, ctErr, ctAgain, ctAgainErr)
				if i < len(seq) {
					firsts[i], cts[i] = s, ct
				}
			}
			// We parse each string again after the strings that follow it,
			// which can define a type that a short name in the string would
			// bind. The later parse must still give what the first gave.
			for i, text := range seq {
				late, err := c.Parse(text, avro.WithLaxNames(nil))
				again = cacheGenAgain(again, "WithLaxNames after the later strings", text, firsts[i], nil, late, err)
				if cts[i] != nil {
					late, err = cc.Parse(text, marks[i].opts()...)
					again = cacheGenAgain(again, "a CustomType after the later strings", text, cts[i], nil, late, err)
				}
			}
			checked++
			if ct != nil {
				customs++
			}
			fail := func(format string, args ...any) {
				t.Helper()
				t.Errorf("cache parses:\n  %s\nlast: %s\nString(): %s\n"+format,
					append([]any{strings.Join(seq, "\n  "), top, s.String()}, args...)...)
			}
			for _, d := range again {
				fail("%s", d)
			}

			var vals []any
			var wires [][]byte
			for _, w := range cacheGenWires(r) {
				var v any
				if _, err := s.Decode(w, &v); err != nil {
					continue
				}
				enc, err := s.Encode(v)
				if err != nil {
					fail("Encode of a value Decode returned: %v", err)
					return
				}
				vals, wires = append(vals, v), append(wires, enc)
			}
			if len(vals) > 0 {
				valued++
			}
			re, reErr := avro.Parse(s.String())
			if reErr != nil {
				fail("String() does not parse: %v", reErr)
			} else {
				if mpNormJSON(t, s.String()) != mpNormJSON(t, top) {
					rebuilt++
				}
				if rs, err := s.Root().Schema(); err != nil {
					fail("Root().Schema(): %v", err)
				} else if !bytes.Equal(rs.Canonical(), s.Canonical()) {
					fail("Root().Schema() canonical form %s, want %s", rs.Canonical(), s.Canonical())
				}
				writer, err := avro.Parse(cacheGenWriter(s.String()))
				if err != nil {
					fail("the writer does not parse: %v", err)
					return
				}
				marked := func(v any) any { return cacheGenMarked(v, texts, len(seq), marks) }
				last := slices.Repeat(marks[len(seq):], len(texts))
				same := func(v any) any { return v }
				for _, p := range []struct {
					name string
					s    *avro.Schema
					want func(v any) any
				}{
					{"the parse", s, same}, {"the WithLaxNames parse", lax, same}, {"Parse(String())", re, same},
					{"the CustomType parse", ct, marked}, {"the later CustomType parse", ctAgain, marked},
				} {
					if p.s == nil {
						continue
					}
					res, err := avro.Resolve(writer, p.s)
					if err != nil {
						fail("Resolve to %s: %v", p.name, err)
						continue
					}
					for i, v := range vals {
						want := p.want(v)
						written := cacheGenWritten(v)
						js := avrotest.MustEncodeJSON(t, re, v)
						if enc, err := p.s.Encode(want); err != nil || !bytes.Equal(enc, wires[i]) {
							fail("%s: Encode of %v gives %x (err %v), want %x", p.name, want, enc, err, wires[i])
						}
						if enc, err := p.s.EncodeJSON(want); err != nil || !bytes.Equal(enc, js) {
							fail("%s: EncodeJSON of %v gives %s (err %v), want %s", p.name, want, enc, err, js)
						}
						for _, d := range []struct {
							name   string
							decode func(into any) error
						}{
							{"Decode", func(into any) error { _, err := p.s.Decode(wires[i], into); return err }},
							{"DecodeJSON", func(into any) error { return p.s.DecodeJSON(js, into) }},
							{"a resolved Decode", func(into any) error {
								_, err := res.Decode(avrotest.MustEncode(t, writer, written), into)
								return err
							}},
							{"a resolved DecodeJSON", func(into any) error {
								return res.DecodeJSON(avrotest.MustEncodeJSON(t, writer, written), into)
							}},
						} {
							var back any
							if err := d.decode(&back); err != nil || !matEqual(back, want) {
								fail("%s: %s of %s gives %v (err %v), want %v", p.name, d.name, js, back, err, want)
							}
						}
						if p.s == ct && !matEqual(want, cacheGenMarked(v, texts, 0, last)) {
							mixed++
						}
					}
				}
			}

			// An OCF file carries String() in its header.
			var buf bytes.Buffer
			w, err := ocf.NewWriter(&buf, s)
			if err != nil {
				fail("ocf.NewWriter: %v", err)
				return
			}
			for _, v := range vals {
				if err := w.Encode(v); err != nil {
					fail("ocf Encode %v: %v", v, err)
					return
				}
			}
			if err := w.Close(); err != nil {
				fail("ocf Close: %v", err)
				return
			}
			rd, err := ocf.NewReader(&buf)
			if err != nil {
				if reErr == nil {
					fail("ocf.NewReader: %v", err)
				}
				return
			}
			for _, v := range vals {
				var back any
				if err := rd.Decode(&back); err != nil || !matEqual(back, v) {
					fail("ocf reads back %v (err %v), want %v", back, err, v)
					return
				}
			}
		})
	}
	// The value checks need a wire that decodes, and the checks after
	// Parse(String()) need a rebuilt text.
	t.Logf("%d of %d cases parse: %d decode a wire, %d rebuilt, %d parse with a CustomType; %d values have the marks of two parses", checked, cases, valued, rebuilt, customs, mixed)
	if checked < cases/3 || valued < checked*3/4 || rebuilt < cases/4 || customs < checked*3/4 || mixed < cases/20 {
		t.Errorf("too few cases reach the checks")
	}
}

// cacheGenMark is what the CustomTypes of one parse do: they mark each enum
// symbol that they decode with k, and each record as well if records is set.
// They encode only a value with that mark, and take it off.
type cacheGenMark struct {
	k       int
	records bool
}

func (m cacheGenMark) opts() []avro.SchemaOpt {
	prefix := fmt.Sprintf("ct%d:", m.k)
	unmarked := func(v any) (any, error) { return nil, fmt.Errorf("%v does not have the mark %d", v, m.k) }
	opts := []avro.SchemaOpt{avro.CustomType{
		AvroType: "enum",
		Decode:   func(v any, _ *avro.SchemaNode) (any, error) { return prefix + v.(string), nil },
		Encode: func(v any, _ *avro.SchemaNode) (any, error) {
			if s, ok := v.(string); ok && strings.HasPrefix(s, prefix) {
				return s[len(prefix):], nil
			}
			return unmarked(v)
		},
	}, avro.CustomType{
		// A cache refuses a reference to a type with a match in one of the two
		// parses only. This one is in every parse, so most types have a match.
		AvroType: "int",
		Decode:   func(any, *avro.SchemaNode) (any, error) { return nil, avro.ErrSkipCustomType },
	}}
	if m.records {
		opts = append(opts, avro.CustomType{
			AvroType: "record",
			Decode:   func(v any, _ *avro.SchemaNode) (any, error) { v.(map[string]any)["by"] = m.k; return v, nil },
			Encode: func(v any, _ *avro.SchemaNode) (any, error) {
				r, _ := v.(map[string]any)
				if r["by"] != m.k {
					return unmarked(v)
				}
				r = maps.Clone(r)
				delete(r, "by")
				return r, nil
			},
		})
	}
	return opts
}

// cacheGenMarked returns v, a value decoded with no CustomType at a place in
// texts[i], as it decodes where the parse of each texts[i] has the CustomTypes
// of marks[i]. The value of a reference is at the reference, and the fields of
// a record are in the text that defines it. Every string in v is an enum
// symbol, and each field's name is in one text.
func cacheGenMarked(v any, texts []string, i int, marks []cacheGenMark) any {
	switch t := v.(type) {
	case string:
		return fmt.Sprintf("ct%d:%s", marks[i].k, t)
	case []any:
		out := make([]any, len(t))
		for j := range t {
			out[j] = cacheGenMarked(t[j], texts, i, marks)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(t)+1)
		if marks[i].records {
			out["by"] = marks[i].k
		}
		for k, x := range t {
			in := slices.IndexFunc(texts, func(text string) bool { return strings.Contains(text, `"name":"`+k+`"`) })
			out[k] = cacheGenMarked(x, texts, in, marks)
		}
		return out
	}
	return v
}

// cacheGenWriter returns text, a schema's String(), with one more field at the
// front of each record, and cacheGenWritten returns v with a value for each.
func cacheGenWriter(text string) string {
	var v any
	if err := json.Unmarshal([]byte(text), &v); err != nil {
		panic(err)
	}
	var walk func(v any)
	walk = func(v any) {
		switch t := v.(type) {
		case []any:
			for _, x := range t {
				walk(x)
			}
		case map[string]any:
			for _, x := range t {
				walk(x)
			}
			if fs, ok := t["fields"].([]any); ok {
				t["fields"] = slices.Insert(fs, 0, any(map[string]any{"name": "zz", "type": "int"}))
			}
		}
	}
	walk(v)
	return mpJSON(v)
}

func cacheGenWritten(v any) any {
	switch t := v.(type) {
	case []any:
		out := make([]any, len(t))
		for i := range t {
			out[i] = cacheGenWritten(t[i])
		}
		return out
	case map[string]any:
		out := map[string]any{"zz": 7}
		for k, x := range t {
			out[k] = cacheGenWritten(x)
		}
		return out
	}
	return v
}

// cacheGenAgain appends to diffs how `again` differs from `first`. `first` is
// the result of the first parse of text into a cache, and `again` is the result
// of parsing text into that cache again, under the options that `under` names.
func cacheGenAgain(diffs []string, under, text string, first *avro.Schema, firstErr error, again *avro.Schema, againErr error) []string {
	switch {
	case (firstErr == nil) != (againErr == nil):
		return append(diffs, fmt.Sprintf("parsing %s again under %s: error %v, first error %v", text, under, againErr, firstErr))
	case firstErr != nil:
	case !bytes.Equal(again.Canonical(), first.Canonical()):
		return append(diffs, fmt.Sprintf("parsing %s again under %s: canonical form %s, first %s", text, under, again.Canonical(), first.Canonical()))
	case again.String() != first.String():
		return append(diffs, fmt.Sprintf("parsing %s again under %s: String() %s, first %s", text, under, again.String(), first.String()))
	}
	return diffs
}

// cacheGen builds one random schema for TestGenerative_SchemaCacheSequences.
type cacheGen struct {
	r      *rand.Rand
	shorts []string        // the short names of the types
	used   map[string]bool // fullnames defined so far
	defs   []cacheGenDef   // named definitions, the root first
	budget int             // schema positions left before we write only leaves
}

// cacheGenDef is one named definition: its fullname, its object in the
// schema, the index in defs of the definition that encloses it, and how many
// definitions enclose it. shadows is set on a type in "a" that fields wrote
// after a reference to the null-namespace type of its short name.
type cacheGenDef struct {
	full    string
	obj     map[string]any
	parent  int
	depth   int
	shadows bool
}

// cacheGenRef holds the place of a reference at a position in namespace ns
// inside the definition defs[owner], until fill picks a defined type for it.
type cacheGenRef struct {
	ns    string
	owner int
}

var cacheGenSpaces = []string{"", "a"}

// oddNames are legal type names that are also words of the Avro spec or of our
// own code, which must not change what a type of that name means.
var oddNames = []string{"nullunion", "record", "error", "enum", "fixed", "array", "map", "union", "decimal", "uuid"}

// isKindWord reports whether {"type": name} declares a type, and is no
// reference to a type of that name.
func isKindWord(name string) bool {
	return slices.Contains([]string{"record", "error", "enum", "fixed", "array", "map"}, name)
}

// cacheGenSequence returns the schemas of a SchemaCache sequence: named
// definitions split out of one random schema, innermost first, and the
// schema that is left, with a reference by fullname in place of each.
func cacheGenSequence(r *rand.Rand) (seq []string, top string, ok bool) {
	g := &cacheGen{r: r, shorts: []string{"T", "U", "V"}, used: map[string]bool{}, budget: 10}
	if r.IntN(4) == 0 {
		for i, j := range r.Perm(len(oddNames))[:3] {
			g.shorts[i] = oddNames[j]
		}
	}
	// A root in the null namespace holds records in "a" that we can split
	// out, more often than a root in "a" does.
	rootNS := ""
	if r.IntN(3) == 0 {
		rootNS = "a"
	}
	root := map[string]any{"type": "record", "name": "R", "namespace": rootNS}
	g.used[mpFull(rootNS, "R")] = true
	g.defs = append(g.defs, cacheGenDef{full: mpFull(rootNS, "R"), obj: root, parent: -1})
	g.fields(root, rootNS, 0)
	g.fill(root)
	if len(g.defs) < 2 {
		return nil, "", false
	}

	// A shadowing definition that we split out parses before the record
	// around it, which then binds its short name to the shadowing type, so
	// we split one out less often.
	split := slices.DeleteFunc(slices.Clone(g.defs[1:]), func(d cacheGenDef) bool { return d.shadows && r.IntN(4) != 0 })
	if len(split) == 0 {
		return nil, "", false
	}
	r.Shuffle(len(split), func(i, j int) { split[i], split[j] = split[j], split[i] })
	split = split[:1+r.IntN(min(3, len(split)))]
	slices.SortStableFunc(split, func(a, b cacheGenDef) int { return b.depth - a.depth })

	refs := make(map[uintptr]any)
	for _, d := range split {
		def := cacheGenCopy(d.obj, refs).(map[string]any)
		def["name"], def["namespace"] = mpShort(d.full), mpNS(d.full)
		seq = append(seq, mpJSON(def))
		var ref any = d.full
		if mpNS(d.full) == "" {
			ref = "." + d.full
		}
		if r.IntN(3) == 0 {
			ref = map[string]any{"type": ref}
		}
		refs[reflect.ValueOf(d.obj).Pointer()] = ref
	}
	return seq, mpJSON(cacheGenCopy(root, refs)), true
}

// fields writes the fields of the record defs[owner], m, whose children are
// in namespace ns.
func (g *cacheGen) fields(m map[string]any, ns string, owner int) {
	// A short name inside ns, between the definitions of the null-namespace
	// type and the type in ns, binds the null-namespace type: the parse has
	// read only that one. A later parse that splices this record can have
	// read either first.
	var types []any
	short := g.shorts[g.r.IntN(len(g.shorts))]
	if ns != "" && g.r.IntN(2) == 0 && !g.used[short] && !g.used[mpFull(ns, short)] {
		var ref any = short
		if g.r.IntN(4) == 0 && !isKindWord(short) {
			ref = map[string]any{"type": short}
		}
		null := g.define(short, map[string]any{"name": short, "namespace": ""}, owner)
		inNS := g.define(mpFull(ns, short), map[string]any{"name": short}, owner)
		g.defs[slices.IndexFunc(g.defs, func(d cacheGenDef) bool { return d.full == mpFull(ns, short) })].shadows = true
		types = append(types, null, ref, inNS)
	}
	for range 1 + g.r.IntN(3) {
		types = slices.Insert(types, g.r.IntN(len(types)+1), g.schema(ns, owner))
	}
	fs := make([]any, len(types))
	for i, typ := range types {
		fs[i] = map[string]any{"name": fmt.Sprintf("%s_f%d", cacheGenTag(g.defs[owner].full), i), "type": typ}
	}
	m["fields"] = fs
}

// cacheGenTag returns the fullname full with its dots replaced, for the
// field names and symbols of the type, so that a value names its type and a
// reference bound to another type changes the value.
func cacheGenTag(full string) string { return strings.ReplaceAll(full, ".", "_") }

// schema returns a schema at a position in namespace ns inside defs[owner].
func (g *cacheGen) schema(ns string, owner int) any {
	g.budget--
	if g.budget < 0 {
		if g.r.IntN(3) == 0 {
			return "int"
		}
		return cacheGenRef{ns, owner}
	}
	switch g.r.IntN(10) {
	case 0:
		return "int"
	case 1, 2, 3, 4:
		return g.named(ns, owner)
	case 5, 6, 7:
		return cacheGenRef{ns, owner}
	case 8:
		return map[string]any{"type": "array", "items": g.schema(ns, owner)}
	default:
		return []any{"null", g.schema(ns, owner)}
	}
}

// named returns a definition of a name not defined yet, written in one of
// the ways that give it its namespace, or a reference when both names with
// the short name it picked are taken.
func (g *cacheGen) named(ns string, owner int) any {
	short := g.shorts[g.r.IntN(len(g.shorts))]
	space := cacheGenSpaces[g.r.IntN(len(cacheGenSpaces))]
	m := map[string]any{}
	switch g.r.IntN(3) {
	case 0:
		space = ns
		m["name"] = short
	case 1:
		m["name"], m["namespace"] = short, space
	default:
		m["name"] = space + "." + short // ".T" is the null namespace
	}
	full := mpFull(space, short)
	if g.used[full] {
		// The same short name in the other namespace makes the pair that a
		// short name inside "a" can bind.
		space = cacheGenSpaces[1-slices.Index(cacheGenSpaces, space)]
		m = map[string]any{"name": short, "namespace": space}
		if full = mpFull(space, short); g.used[full] {
			return cacheGenRef{ns, owner}
		}
	}
	return g.define(full, m, owner)
}

// define makes m, which holds the name keys that give it the fullname full,
// a definition of a random kind inside defs[owner], and returns m.
func (g *cacheGen) define(full string, m map[string]any, owner int) map[string]any {
	g.used[full] = true
	g.defs = append(g.defs, cacheGenDef{full: full, obj: m, parent: owner, depth: g.defs[owner].depth + 1})
	switch g.r.IntN(5) {
	case 0, 1, 2:
		m["type"] = "record"
		g.fields(m, mpNS(full), len(g.defs)-1)
	case 3:
		// Each fullname has its own size.
		m["type"], m["size"] = "fixed", 1+2*slices.Index(g.shorts, mpShort(full))+len(mpNS(full))
	default:
		m["type"], m["symbols"] = "enum", []any{cacheGenTag(full) + "0", cacheGenTag(full) + "1"}
	}
	return m
}

// fill replaces each cacheGenRef in v with a reference to a defined type. The
// type is defined inside a definition that encloses the reference, the
// innermost most often, so that the reference resolves when that definition
// is split out. A reference is bare where its short name may bind it: inside
// "a", the short name binds a.T over T when the parse has read a.T, or has
// read neither and a.T is defined.
func (g *cacheGen) fill(v any) any {
	switch t := v.(type) {
	case cacheGenRef:
		scope := t.owner
		for scope > 0 && g.r.IntN(2) == 0 {
			scope = g.defs[scope].parent
		}
		var in []int
		for i := range g.defs {
			for p := i; p >= 0; p = g.defs[p].parent {
				if p == scope {
					in = append(in, i)
					break
				}
			}
		}
		target := in[g.r.IntN(len(in))]
		d := g.defs[target]
		space, short := mpNS(d.full), mpShort(d.full)
		var ref any
		wrap := g.r.IntN(4) == 0
		switch {
		case (space == "" || space == t.ns) && g.r.IntN(4) != 0:
			ref = short
			wrap = wrap && !isKindWord(short)
		case space == "":
			ref = "." + short
		default:
			ref = d.full
		}
		if wrap {
			ref = map[string]any{"type": ref}
		}
		// A type written before the record around the reference can enclose
		// that record. An array between them ends the recursion, so the
		// all-zero wire decodes.
		if target <= t.owner {
			ref = map[string]any{"type": "array", "items": ref}
		}
		return ref
	case []any:
		for i := range t {
			t[i] = g.fill(t[i])
		}
	case map[string]any:
		if items, ok := t["items"]; ok {
			t["items"] = g.fill(items)
		}
		if fs, ok := t["fields"].([]any); ok {
			for _, f := range fs {
				fm := f.(map[string]any)
				fm["type"] = g.fill(fm["type"])
			}
		}
	}
	return v
}

// cacheGenCopy deep-copies v, writing refs[m] in place of each map m that
// refs holds.
func cacheGenCopy(v any, refs map[uintptr]any) any {
	switch t := v.(type) {
	case map[string]any:
		if ref, ok := refs[reflect.ValueOf(t).Pointer()]; ok {
			return ref
		}
		out := make(map[string]any, len(t))
		for k, x := range t {
			out[k] = cacheGenCopy(x, refs)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i := range t {
			out[i] = cacheGenCopy(t[i], refs)
		}
		return out
	}
	return v
}

// cacheGenWires returns wire inputs biased to small varints, so a decode
// often picks a union branch, fills an array, and ends inside the input.
func cacheGenWires(r *rand.Rand) [][]byte {
	out := [][]byte{make([]byte, 32)}
	for range 4 {
		w := make([]byte, 32)
		for i := range w {
			w[i] = []byte{0, 0, 2, 4, 1, 3}[r.IntN(6)]
		}
		out = append(out, w)
	}
	return out
}

// ---------- matrix_concurrent_test.go ----------

// ---------------------------------------------------------------------------
// Concurrency hammer: one *Schema shared by many goroutines doing every
// operation simultaneously. A *Schema is documented goroutine-safe. The
// risks are the lazily-initialized internals (sync.Once field tables, the
// slab pool, cached canonical bytes) and any shared scratch state. We compare
// every result byte-for-byte against the precomputed single-threaded
// answer, under the race detector in CI's race job.
// ---------------------------------------------------------------------------

func TestMatrix_ConcurrentSchemaUse(t *testing.T) {
	cases := []struct {
		label  string
		schema string
		value  any
	}{
		{"int", `"int"`, int32(7)},
		{"string", `"string"`, "concurrent"},
		{"record", `{"type":"record","name":"CC","fields":[
			{"name":"a","type":"int"},{"name":"b","type":["null","string"],"default":null}]}`,
			map[string]any{"a": int32(1), "b": "x"}},
		{"decimal", `{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}`,
			[]byte{0x30, 0x39}},
		// Every goroutine encodes the one *big.Rat, which the encoder reads
		// in place, against powers of ten it shares.
		{"decimal-rat", `{"type":"bytes","logicalType":"decimal","precision":38,"scale":10}`,
			big.NewRat(-12345, 100)},
		{"timestamp", `{"type":"long","logicalType":"timestamp-millis"}`, int64(1717243496789)},
		{"recursive", `{"type":"record","name":"CN","fields":[
			{"name":"v","type":"int"},{"name":"next","type":["null","CN"],"default":null}]}`,
			map[string]any{"v": int32(1), "next": map[string]any{"v": int32(2), "next": nil}}},
		{"array-of-union", `{"type":"array","items":["null","long","string"]}`,
			[]any{int64(5), nil, "s"}},
	}
	const goroutines = 8
	const iters = 100

	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			// fresh schema per case so the lazy once-init paths (field
			// table construction, canonical caching) are themselves raced.
			s := avro.MustParse(c.schema)
			ref := avro.MustParse(c.schema) // single-threaded reference
			wantWire, err := ref.AppendEncode(nil, c.value)
			if err != nil {
				t.Fatalf("reference encode: %v", err)
			}
			wantJSON, err := ref.AppendEncodeJSON(nil, c.value)
			if err != nil {
				t.Fatalf("reference encodeJSON: %v", err)
			}
			var wantDec any
			if _, err := ref.Decode(wantWire, &wantDec); err != nil {
				t.Fatalf("reference decode: %v", err)
			}
			wantCanon := string(ref.Canonical())

			res := realResolve(t, c.schema)

			var wg sync.WaitGroup
			errs := make(chan error, goroutines)
			for g := 0; g < goroutines; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < iters; i++ {
						w, err := s.AppendEncode(nil, c.value)
						if err != nil || !bytes.Equal(w, wantWire) {
							errs <- fmt.Errorf("encode diverged: err=%v w=%x", err, w)
							return
						}
						var a any
						if _, err := s.Decode(w, &a); err != nil || !matEqual(a, wantDec) {
							errs <- fmt.Errorf("decode diverged: err=%v a=%#v", err, a)
							return
						}
						j, err := s.AppendEncodeJSON(nil, a)
						if err != nil || !bytes.Equal(j, wantJSON) {
							errs <- fmt.Errorf("encodeJSON diverged: err=%v j=%s", err, j)
							return
						}
						var aj any
						if err := s.DecodeJSON(j, &aj); err != nil || !matEqual(aj, wantDec) {
							errs <- fmt.Errorf("decodeJSON diverged: err=%v", err)
							return
						}
						var ar any
						if _, err := res.Decode(w, &ar); err != nil || !matEqual(ar, wantDec) {
							errs <- fmt.Errorf("resolved decode diverged: err=%v", err)
							return
						}
						if i%16 == 0 {
							if got := string(s.Canonical()); got != wantCanon {
								errs <- fmt.Errorf("Canonical diverged: %s", got)
								return
							}
							root := s.Root()
							if root.Type == "" {
								errs <- fmt.Errorf("Root returned zero node")
								return
							}
						}
					}
				}()
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Error(err)
			}
		})
	}
}

// Concurrent SchemaCache use: many goroutines parse the same and
// different named schemas through one cache, then cross-reference.
func TestMatrix_ConcurrentSchemaCache(t *testing.T) {
	var cache avro.SchemaCache
	def := `{"type":"record","name":"CCD","fields":[{"name":"a","type":"int"}]}`
	if _, err := cache.Parse(def); err != nil {
		t.Fatalf("seed parse: %v", err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if _, err := cache.Parse(def); err != nil {
					errs <- fmt.Errorf("re-parse def: %v", err)
					return
				}
				ref, err := cache.Parse(`{"type":"array","items":"CCD"}`)
				if err != nil {
					errs <- fmt.Errorf("ref parse: %v", err)
					return
				}
				w, err := ref.AppendEncode(nil, []any{map[string]any{"a": int32(g)}})
				if err != nil {
					errs <- fmt.Errorf("encode: %v", err)
					return
				}
				var a any
				if _, err := ref.Decode(w, &a); err != nil {
					errs <- fmt.Errorf("decode: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

// Concurrent first use: goroutines hit a freshly parsed schema's decode path
// simultaneously, racing the lazily-built per-record skip/field tables
// (sync.Once internals).
func TestMatrix_ConcurrentFirstUse(t *testing.T) {
	for round := 0; round < 10; round++ {
		w := avro.MustParse(`{"type":"record","name":"FU","fields":[
			{"name":"drop","type":{"type":"record","name":"Inner","fields":[
				{"name":"x","type":"string"},{"name":"y","type":{"type":"array","items":"long"}}]}},
			{"name":"keep","type":"int"}]}`)
		r := avro.MustParse(`{"type":"record","name":"FU","fields":[
			{"name":"keep","type":"int"}]}`)
		res := avrotest.MustResolve(t, w, r)
		wire := avrotest.MustAppendEncode(t, w, nil, map[string]any{
			"drop": map[string]any{"x": "s", "y": []any{int64(1), int64(2)}},
			"keep": int32(9),
		})
		var wg sync.WaitGroup
		errs := make(chan error, 8)
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var got map[string]any
				if _, err := res.Decode(wire, &got); err != nil {
					errs <- fmt.Errorf("first-use resolved decode: %v", err)
					return
				}
				if got["keep"] != int32(9) {
					errs <- fmt.Errorf("first-use skip corrupted: %#v", got)
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Error(err)
		}

		// The decimal encoder computes each power of ten on first use and
		// shares it from then on. Each round encodes at a scale of its own,
		// so its goroutines race the first use of that power.
		scale := 990 + round
		dec := avro.MustParse(fmt.Sprintf(`{"type":"bytes","logicalType":"decimal","precision":1000,"scale":%d}`, scale))
		val := new(big.Rat).SetFrac(big.NewInt(-7), new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil))
		wantDec := []byte{0x02, 0xf9} // one byte, -7
		errs = make(chan error, 8)
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if got, err := dec.AppendEncode(nil, val); err != nil || !bytes.Equal(got, wantDec) {
					errs <- fmt.Errorf("first-use decimal encode at scale %d: got %x err %v, want %x", scale, got, err, wantDec)
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Error(err)
		}
	}
}

// ---------------------------------------------------------------------------
// Single-object header matrix: schema shape x construction path x first-use
// trigger, against an oracle that never reads the header.
//
// The header is hashed on first use rather than at parse. So the schema a
// caller holds may reach its first SOE call through any of three entry
// points, from any number of goroutines at once. It may also arrive after
// any of four construction paths, two of which (Resolve, SchemaCache's
// self-contained splice) install a canonical form the header must follow.
// Every cell must produce the one header the spec formula names: magic +
// little-endian CRC-64-AVRO of the canonical form.
//
// Our oracle is independent of the code under test: we hash Canonical()
// with NewRabin() directly. That is the formula, not a second reading of
// the same cached bytes. Neuter check: make computeSOEHeader skip the hash
// (or hash String() instead of Canonical()) and every cell fails.
// ---------------------------------------------------------------------------

// soeOracle returns the header the Avro spec defines for s. That is 0xC3
// 0x01, then the CRC-64-AVRO of the canonical form, little-endian.
func soeOracle(s *avro.Schema) [10]byte {
	var want [10]byte
	want[0], want[1] = 0xC3, 0x01
	h := avro.NewRabin()
	h.Write(s.Canonical())
	binary.LittleEndian.PutUint64(want[2:], h.Sum64())
	return want
}

func soeShapes() []struct {
	name   string
	schema string
	val    any
} {
	return []struct {
		name   string
		schema string
		val    any
	}{
		{"primitive", `"string"`, "hi"},
		{"record", `{"type":"record","name":"R","fields":[{"name":"a","type":"int"}]}`,
			map[string]any{"a": int32(1)}},
		{"namespaced", `{"type":"record","name":"R","namespace":"a.b","fields":[{"name":"a","type":"long"}]}`,
			map[string]any{"a": int64(1)}},
		{"nested", `{"type":"record","name":"R","fields":[{"name":"in","type":{"type":"record","name":"I","fields":[{"name":"x","type":"string"}]}}]}`,
			map[string]any{"in": map[string]any{"x": "s"}}},
		{"recursive", `{"type":"record","name":"N","fields":[{"name":"v","type":"int"},{"name":"next","type":["null","N"]}]}`,
			map[string]any{"v": int32(1), "next": nil}},
		{"diamond", `{"type":"record","name":"D","fields":[{"name":"p","type":{"type":"fixed","name":"F","size":2}},{"name":"q","type":"F"}]}`,
			map[string]any{"p": []byte{1, 2}, "q": []byte{3, 4}}},
		// A forward reference is the one shape where the parse-time canon
		// tree and Java's first-occurrence PCF disagree before rewriting.
		// We use it to pin that the lazy hash still runs over the rewritten
		// form.
		{"forwardref", `{"type":"record","name":"R","fields":[{"name":"a","type":"F"},{"name":"b","type":{"type":"fixed","name":"F","size":2}}]}`,
			map[string]any{"a": []byte{1, 2}, "b": []byte{3, 4}}},
		{"enum", `{"type":"enum","name":"E","symbols":["A","B"],"default":"A"}`, "B"},
		{"union", `["null","int"]`, int32(3)},
		{"logical", `{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}`,
			big.NewRat(123, 100)},
		{"map", `{"type":"map","values":"long"}`, map[string]any{"k": int64(1)}},
	}
}

// TestMatrix_SingleObjectHeaderLazy crosses every schema shape with every
// construction path and every first-use entry point.
func TestMatrix_SingleObjectHeaderLazy(t *testing.T) {
	t.Parallel()
	for _, sh := range soeShapes() {
		t.Run(sh.name, func(t *testing.T) {
			t.Parallel()

			// Parse: the header must be the oracle's, and a schema whose
			// first touch is Decode/Canonical/String must still produce it.
			for _, warm := range []string{"cold", "canonical-first", "encode-first", "root-first"} {
				t.Run("parse/"+warm, func(t *testing.T) {
					s := avrotest.MustParse(t, sh.schema)
					switch warm {
					case "canonical-first":
						_ = s.Canonical()
						_ = s.Fingerprint(avro.NewRabin())
					case "encode-first":
						avrotest.MustAppendEncode(t, s, nil, sh.val)
					case "root-first":
						_ = s.Root()
						_ = s.String()
					}
					want := soeOracle(s)
					got := avrotest.MustAppendSingleObject(t, s, nil, sh.val)
					if [10]byte(got[:10]) != want {
						t.Fatalf("header %x, want %x", got[:10], want)
					}
					// Entry point 2: DecodeSingleObject must accept it.
					var back any
					if rest := avrotest.MustDecodeSingleObject(t, s, got, &back); len(rest) != 0 {
						t.Fatalf("DecodeSingleObject left %d bytes", len(rest))
					}
					// Entry point 3: the exported extractor must read the
					// same 8 bytes back out.
					fp, rest, err := avro.SingleObjectFingerprint(got)
					if err != nil {
						t.Fatalf("SingleObjectFingerprint: %v", err)
					}
					if fp != [8]byte(want[2:]) || len(rest) != len(got)-10 {
						t.Fatalf("SingleObjectFingerprint %x rest %d, want %x rest %d", fp, len(rest), want[2:], len(got)-10)
					}
					// A schema that reached the header first through
					// DecodeSingleObject must produce the same bytes.
					fresh := avrotest.MustParse(t, sh.schema)
					if _, err := fresh.DecodeSingleObject(got, &back); err != nil {
						t.Fatalf("decode-first DecodeSingleObject: %v", err)
					}
					if got2 := avrotest.MustAppendSingleObject(t, fresh, nil, sh.val); [10]byte(got2[:10]) != want {
						t.Fatalf("decode-first header %x, want %x", got2[:10], want)
					}
				})
			}

			// Identity Resolve returns the reader itself, while a non-identity
			// Resolve installs the reader's canonical form on a new schema. Its
			// header must follow the canonical form it adopted, and it must also
			// accept the writer's.
			t.Run("resolve", func(t *testing.T) {
				reader := avrotest.MustParse(t, sh.schema)
				if id := avrotest.MustResolve(t, avrotest.MustParse(t, sh.schema), reader); id != reader {
					t.Fatalf("identity Resolve did not return the reader")
				}
				widened := `{"type":"record","name":"W","fields":[
					{"name":"only","type":` + sh.schema + `},
					{"name":"extra","type":"string"}]}`
				narrowed := `{"type":"record","name":"W","fields":[
					{"name":"only","type":` + sh.schema + `}]}`
				w := avrotest.MustParse(t, widened)
				r := avrotest.MustParse(t, narrowed)
				res := avrotest.MustResolve(t, w, r)
				if got, want := soeOracle(res), soeOracle(r); got != want {
					t.Fatalf("resolved oracle %x, want reader oracle %x", got, want)
				}
				// Writer-shaped SOE wire must decode through the resolved
				// schema, which forces both lazy headers.
				wire := avrotest.MustAppendSingleObject(t, w, nil, map[string]any{"only": sh.val, "extra": "e"})
				var out map[string]any
				if _, err := res.DecodeSingleObject(wire, &out); err != nil {
					t.Fatalf("resolved DecodeSingleObject(writer wire): %v", err)
				}
				// And so must reader-fingerprinted wire, with the reader's
				// bytes, since a resolved schema accepts its own header too.
				readerHdr := soeOracle(r)
				readerWire := avrotest.MustAppendEncode(t, r, append([]byte{}, readerHdr[:]...), map[string]any{"only": sh.val})
				if rest, err := res.DecodeSingleObject(readerWire, &out); err != nil || len(rest) != 0 {
					t.Fatalf("resolved DecodeSingleObject(reader header): %d bytes left, err %v", len(rest), err)
				}
				// A third schema's header must still be rejected: laziness
				// must not turn the writer slot into "accept anything".
				alien := soeOracle(avrotest.MustParse(t, `{"type":"record","name":"Z","fields":[{"name":"z","type":"int"}]}`))
				alienWire := append(append([]byte{}, alien[:]...), wire[10:]...)
				if _, err := res.DecodeSingleObject(alienWire, &out); err == nil {
					t.Fatalf("resolved DecodeSingleObject accepted an alien fingerprint")
				}
				if _, err := r.DecodeSingleObject(alienWire, &out); err == nil {
					t.Fatalf("unresolved DecodeSingleObject accepted an alien fingerprint")
				}
			})

			// SchemaCache's splice replaces the parsed canonical form with a
			// self-contained one after parse() returns. The header must describe
			// the spliced form, i.e., a standalone parse of String(), not the
			// bare-reference form parse() saw.
			t.Run("cache-splice", func(t *testing.T) {
				var c avro.SchemaCache
				if _, err := c.Parse(`{"type":"record","name":"Leaf","namespace":"n","fields":[{"name":"l","type":` + sh.schema + `}]}`); err != nil {
					t.Fatalf("cache parse leaf: %v", err)
				}
				parent, err := c.Parse(`{"type":"record","name":"Parent","namespace":"n","fields":[{"name":"p","type":"n.Leaf"}]}`)
				if err != nil {
					t.Fatalf("cache parse parent: %v", err)
				}
				val := map[string]any{"p": map[string]any{"l": sh.val}}
				got := avrotest.MustAppendSingleObject(t, parent, nil, val)
				if want := soeOracle(parent); [10]byte(got[:10]) != want {
					t.Fatalf("cache header %x, want %x", got[:10], want)
				}
				// Cross-product oracle: a cacheless parse of the spliced text
				// is a different Schema built by a different path, and it must
				// land on the same header.
				standalone := avrotest.MustParse(t, parent.String())
				alone := avrotest.MustAppendSingleObject(t, standalone, nil, val)
				if !bytes.Equal(got[:10], alone[:10]) {
					t.Fatalf("cache header %x != standalone header %x", got[:10], alone[:10])
				}
			})
		})
	}
}

// TestMatrix_ConcurrentFirstUseSOE races the lazily-hashed single-object
// header from many goroutines at once, over every entry point that can force
// it. It also races a writer schema shared by two resolved schemas, so one
// Once is raced from two owners. Every goroutine must observe the same
// header, and -race must stay silent.
func TestMatrix_ConcurrentFirstUseSOE(t *testing.T) {
	t.Parallel()
	const goroutines = 12
	schema := `{"type":"record","name":"CFU","fields":[
		{"name":"a","type":"int"},
		{"name":"b","type":{"type":"record","name":"Inner","fields":[{"name":"x","type":"string"}]}},
		{"name":"c","type":["null","Inner"]}]}`
	val := map[string]any{"a": int32(7), "b": map[string]any{"x": "s"}, "c": nil}

	for round := 0; round < 25; round++ {
		// Every goroutine reaches the header of a schema none of them has
		// touched, through a different mix of entry points.
		s := avrotest.MustParse(t, schema)
		want := soeOracle(avrotest.MustParse(t, schema)) // oracle from a separate schema
		var wg sync.WaitGroup
		errs := make(chan error, goroutines*2)
		start := make(chan struct{})
		for g := 0; g < goroutines; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				<-start
				switch g % 4 {
				case 0:
					b, err := s.AppendSingleObject(nil, val)
					if err != nil {
						errs <- fmt.Errorf("AppendSingleObject: %v", err)
						return
					}
					if [10]byte(b[:10]) != want {
						errs <- fmt.Errorf("racing header %x, want %x", b[:10], want)
					}
				case 1:
					wire := append(append([]byte{}, want[:]...), avrotest.MustAppendEncode(t, avrotest.MustParse(t, schema), nil, val)...)
					var out map[string]any
					if _, err := s.DecodeSingleObject(wire, &out); err != nil {
						errs <- fmt.Errorf("DecodeSingleObject: %v", err)
					}
				case 2:
					// Canonical() is what the header hashes. Racing it against
					// the hash pins that the hash does not mutate the tree it
					// reads.
					if !bytes.Equal(s.Canonical(), avrotest.MustParse(t, schema).Canonical()) {
						errs <- errors.New("racing Canonical differs")
					}
				default:
					// A bad header must be rejected without ever reaching
					// the payload, racing everyone else's first use.
					var out map[string]any
					bad := append(append([]byte{}, 0xC3, 0x01), make([]byte, 20)...)
					if _, err := s.DecodeSingleObject(bad, &out); err == nil {
						errs <- errors.New("bad fingerprint accepted")
					}
				}
			}(g)
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Error(err)
		}
	}

	// One writer, two resolved readers: both resolutions consult the same
	// writer schema's lazy header, so its Once is raced across owners.
	for round := 0; round < 25; round++ {
		w := avrotest.MustParse(t, `{"type":"record","name":"SW","fields":[
			{"name":"a","type":"int"},{"name":"b","type":"string"},{"name":"c","type":"long"}]}`)
		r1 := avrotest.MustParse(t, `{"type":"record","name":"SW","fields":[{"name":"a","type":"int"}]}`)
		r2 := avrotest.MustParse(t, `{"type":"record","name":"SW","fields":[{"name":"b","type":"string"}]}`)
		res1 := avrotest.MustResolve(t, w, r1)
		res2 := avrotest.MustResolve(t, w, r2)
		wire := avrotest.MustAppendSingleObject(t, avrotest.MustParse(t, w.String()), nil,
			map[string]any{"a": int32(1), "b": "s", "c": int64(2)})
		var wg sync.WaitGroup
		errs := make(chan error, goroutines)
		start := make(chan struct{})
		for g := 0; g < goroutines; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				<-start
				res := res1
				field, exp := "a", any(int32(1))
				if g%2 == 1 {
					res, field, exp = res2, "b", any("s")
				}
				var out map[string]any
				if _, err := res.DecodeSingleObject(wire, &out); err != nil {
					errs <- fmt.Errorf("shared-writer DecodeSingleObject: %v", err)
					return
				}
				if out[field] != exp {
					errs <- fmt.Errorf("shared-writer decoded %#v, want %s=%v", out, field, exp)
				}
			}(g)
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Error(err)
		}
	}
}

// ---------- matrix_custom_test.go ----------

// ---------------------------------------------------------------------------
// CustomType matrix: every logical-type fragment x five positions x three
// custom configurations. We assert binary/JSON parity of what the callbacks
// see, what suppression yields, and how often callbacks fire. The raw
// Avro-native form is calibrated, never hand-computed: a suppressing schema
// decodes the plain schema's wire, and whatever it returns is the raw form.
//
//	suppress: CustomType{LogicalType: L}, no callbacks. Both decoders must
//	          yield the same raw value tree, which must re-encode onto the
//	          plain schema's exact binary wire.
//	box:      Decode wraps raw into cbox, Encode unboxes; the boxed tree must
//	          round-trip identically through both wires.
//	count:    wildcard CustomType{} whose callbacks count and skip. The
//	          invocation counts must agree between wires, per direction: a
//	          side-effect parity value asserts cannot see.
// ---------------------------------------------------------------------------

type cbox struct{ Raw any }

type customFrag struct {
	label    string
	schema   string
	logical  string
	enriched any
}

func customFrags() []customFrag {
	return []customFrag{
		{"date", `{"type":"int","logicalType":"date"}`, "date",
			time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"time-millis", `{"type":"int","logicalType":"time-millis"}`, "time-millis",
			3*time.Hour + 7*time.Millisecond},
		{"time-micros", `{"type":"long","logicalType":"time-micros"}`, "time-micros",
			23*time.Hour + 5*time.Microsecond},
		{"timestamp-millis", `{"type":"long","logicalType":"timestamp-millis"}`, "timestamp-millis",
			time.Date(2024, 6, 1, 12, 34, 56, 789000000, time.UTC)},
		{"timestamp-micros", `{"type":"long","logicalType":"timestamp-micros"}`, "timestamp-micros",
			time.Date(2024, 6, 1, 12, 34, 56, 789012000, time.UTC)},
		{"timestamp-nanos", `{"type":"long","logicalType":"timestamp-nanos"}`, "timestamp-nanos",
			time.Date(2024, 6, 1, 12, 34, 56, 789012345, time.UTC)},
		{"local-ts-millis", `{"type":"long","logicalType":"local-timestamp-millis"}`, "local-timestamp-millis",
			time.Date(2024, 6, 1, 12, 34, 56, 789000000, time.UTC)},
		{"uuid-string", `{"type":"string","logicalType":"uuid"}`, "uuid",
			"6ba7b810-9dad-11d1-80b4-00c04fd430c8"},
		{"uuid-fixed", `{"type":"fixed","name":"CUF","size":16,"logicalType":"uuid"}`, "uuid",
			"6ba7b810-9dad-11d1-80b4-00c04fd430c8"},
		{"decimal-bytes", `{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}`, "decimal",
			big.NewRat(12345, 100)},
		{"decimal-fixed", `{"type":"fixed","name":"CDF","size":8,"logicalType":"decimal","precision":10,"scale":2}`, "decimal",
			big.NewRat(-9999, 100)},
		{"duration", `{"type":"fixed","name":"CDU","size":12,"logicalType":"duration"}`, "duration",
			avro.Duration{Months: 1, Days: 2, Milliseconds: 3}},
		{"big-decimal", `{"type":"bytes","logicalType":"big-decimal"}`, "big-decimal",
			big.NewRat(314, 100)},
	}
}

// customPos wraps a fragment schema/value into a position. It can also
// pull the inner value back out of a decoded tree.
type customPos struct {
	label  string
	skip   func(class string) bool
	schema func(inner string) string
	wrap   func(v any) any
	unwrap func(v any) any
}

func customPositions() []customPos {
	id := func(v any) any { return v }
	return []customPos{
		{"top", nil,
			func(in string) string { return in },
			id, id},
		{"field",
			nil,
			func(in string) string {
				return fmt.Sprintf(`{"type":"record","name":"CW","fields":[{"name":"a","type":"long"},{"name":"f","type":%s}]}`, in)
			},
			func(v any) any { return map[string]any{"a": int64(4), "f": v} },
			func(v any) any { return v.(map[string]any)["f"] }},
		{"array",
			nil,
			func(in string) string { return fmt.Sprintf(`{"type":"array","items":%s}`, in) },
			func(v any) any { return []any{v, v} },
			func(v any) any { return v.([]any)[0] }},
		{"nullunion",
			nil,
			func(in string) string { return fmt.Sprintf(`["null",%s]`, in) },
			id, id},
		{"multibranch",
			nil,
			func(in string) string { return fmt.Sprintf(`["null","boolean",%s,%s]`, in, `"long"`) },
			id, id},
	}
}

// customClass mirrors tokenClass for the multibranch pad: fragments whose
// bare JSON token is a digit collide with the "long" pad branch. Those swap
// the pad to "string", while string-class fragments keep "long".
func customPad(frag customFrag) string {
	switch frag.label {
	case "uuid-string", "uuid-fixed", "decimal-bytes", "decimal-fixed", "duration", "big-decimal":
		return `"long"`
	default:
		return `"string"`
	}
}

func TestMatrix_CustomTypes(t *testing.T) {
	for _, fr := range customFrags() {
		for _, pos := range customPositions() {
			posSchema := pos.schema(fr.schema)
			if pos.label == "multibranch" {
				posSchema = fmt.Sprintf(`["null","boolean",%s,%s]`, fr.schema, customPad(fr))
			}
			// The "long" pad collides with long-backed logicals' type in
			// unions (duplicate union type). Those swap to "string" via
			// customPad, but a string pad collides with uuid-string's type.
			// Skip the genuinely uncomposable pairs.
			if pos.label == "multibranch" {
				if _, err := avro.Parse(posSchema); err != nil {
					continue
				}
			}

			plain := avro.MustParse(posSchema)
			vin := pos.wrap(fr.enriched)
			plainWire, err := plain.AppendEncode(nil, vin)
			if err != nil {
				t.Fatalf("%s/%s: plain encode: %v", fr.label, pos.label, err)
			}
			plainJSON, err := plain.AppendEncodeJSON(nil, vin)
			if err != nil {
				t.Fatalf("%s/%s: plain encodeJSON: %v", fr.label, pos.label, err)
			}

			t.Run(fr.label+"/"+pos.label+"/suppress", func(t *testing.T) {
				sup, err := avro.Parse(posSchema, avro.CustomType{LogicalType: fr.logical})
				if err != nil {
					t.Fatalf("Parse: %v", err)
				}
				var aBin, aJSON any
				if _, err := sup.Decode(plainWire, &aBin); err != nil {
					t.Fatalf("suppressed binary decode: %v", err)
				}
				if err := sup.DecodeJSON(plainJSON, &aJSON); err != nil {
					t.Fatalf("suppressed JSON decode: %v", err)
				}
				if !matEqual(aBin, aJSON) {
					t.Fatalf("suppressed decode diverges:\n bin=%#v\njson=%#v", aBin, aJSON)
				}
				// Suppression means raw: the enriched Go type must be absent.
				switch pos.unwrap(aBin).(type) {
				case time.Time, time.Duration, *big.Rat, avro.Duration:
					t.Fatalf("suppressed decode yielded enriched %T", pos.unwrap(aBin))
				}
				// The raw tree re-encodes onto the plain schema's exact wire.
				w2, err := sup.AppendEncode(nil, aBin)
				if err != nil || !bytes.Equal(w2, plainWire) {
					t.Fatalf("raw re-encode differs: err=%v\n plain=%x\n raw=%x", err, plainWire, w2)
				}
			})

			t.Run(fr.label+"/"+pos.label+"/box", func(t *testing.T) {
				ct := avro.CustomType{
					LogicalType: fr.logical,
					Decode: func(v any, _ *avro.SchemaNode) (any, error) {
						return cbox{Raw: v}, nil
					},
					Encode: func(v any, _ *avro.SchemaNode) (any, error) {
						if b, ok := v.(cbox); ok {
							return b.Raw, nil
						}
						return nil, avro.ErrSkipCustomType
					},
				}
				bs, err := avro.Parse(posSchema, ct)
				if err != nil {
					t.Fatalf("Parse: %v", err)
				}
				// Custom decode fires on the plain wire (same bytes).
				var boxed any
				if _, err := bs.Decode(plainWire, &boxed); err != nil {
					t.Fatalf("boxed decode: %v", err)
				}
				inner := pos.unwrap(boxed)
				if _, ok := inner.(cbox); !ok {
					t.Fatalf("decode did not box: %T", inner)
				}
				// The boxed tree re-encodes to the identical binary wire.
				w2, err := bs.AppendEncode(nil, boxed)
				if err != nil || !bytes.Equal(w2, plainWire) {
					t.Fatalf("boxed re-encode differs: err=%v\n plain=%x\n boxed=%x", err, plainWire, w2)
				}
				// JSON round-trip within the custom schema agrees with the
				// binary decode (suppressed logical -> raw JSON forms).
				jb, err := bs.AppendEncodeJSON(nil, boxed)
				if err != nil {
					t.Fatalf("boxed encodeJSON: %v", err)
				}
				var jBack any
				if err := bs.DecodeJSON(jb, &jBack); err != nil {
					t.Fatalf("boxed decodeJSON: %v\n j=%s", err, jb)
				}
				if !matEqual(jBack, boxed) {
					t.Fatalf("boxed JSON round-trip diverges:\n bin=%#v\njson=%#v\n j=%s", boxed, jBack, jb)
				}
				// The metadata rebuild can re-wire the custom by passing it
				// through Schema(opts...): the rebuilt schema must box and
				// re-encode identically.
				root := bs.Root()
				rebuilt, err := root.Schema(ct)
				if err != nil {
					t.Fatalf("Root().Schema(ct): %v", err)
				}
				var reboxed any
				if _, err := rebuilt.Decode(plainWire, &reboxed); err != nil {
					t.Fatalf("rebuilt boxed decode: %v", err)
				}
				if !matEqual(reboxed, boxed) {
					t.Fatalf("rebuilt custom decode diverges:\n orig=%#v\n reb=%#v", boxed, reboxed)
				}
				w3, err := rebuilt.AppendEncode(nil, reboxed)
				if err != nil || !bytes.Equal(w3, plainWire) {
					t.Fatalf("rebuilt boxed re-encode differs: err=%v\n plain=%x\n reb=%x", err, plainWire, w3)
				}
			})

			t.Run(fr.label+"/"+pos.label+"/count", func(t *testing.T) {
				var encN, decN atomic.Int64
				ct := avro.CustomType{
					LogicalType: fr.logical,
					Encode: func(v any, _ *avro.SchemaNode) (any, error) {
						encN.Add(1)
						return nil, avro.ErrSkipCustomType
					},
					Decode: func(v any, _ *avro.SchemaNode) (any, error) {
						decN.Add(1)
						return nil, avro.ErrSkipCustomType
					},
				}
				cs := avrotest.MustParse(t, posSchema, ct)
				// A matching custom with Encode suppresses the built-in
				// logical encoder on fixed/decimal builds (documented
				// per-build suppression), so enriched inputs reject there
				// once the callback skips. We drive the raw tree instead,
				// calibrated by a suppressing decode of the plain wire,
				// which every build accepts.
				supCal := avro.MustParse(posSchema, avro.CustomType{LogicalType: fr.logical})
				var rawTree any
				if _, err := supCal.Decode(plainWire, &rawTree); err != nil {
					t.Fatalf("raw calibration decode: %v", err)
				}
				encN.Store(0)
				if _, err := cs.AppendEncode(nil, rawTree); err != nil {
					t.Fatalf("count encode: %v", err)
				}
				encBin := encN.Load()
				encN.Store(0)
				if _, err := cs.AppendEncodeJSON(nil, rawTree); err != nil {
					t.Fatalf("count encodeJSON: %v", err)
				}
				encJSON := encN.Load()
				if encBin != encJSON {
					t.Fatalf("encode callback count diverges: binary=%d json=%d", encBin, encJSON)
				}
				var sink any
				decN.Store(0)
				if _, err := cs.Decode(plainWire, &sink); err != nil {
					t.Fatalf("count decode: %v", err)
				}
				decBin := decN.Load()
				decN.Store(0)
				if err := cs.DecodeJSON(plainJSON, &sink); err != nil {
					t.Fatalf("count decodeJSON: %v", err)
				}
				decJSON := decN.Load()
				if decBin != decJSON {
					t.Fatalf("decode callback count diverges: binary=%d json=%d", decBin, decJSON)
				}
			})
		}
	}
}

// ---------- matrix_custom_cross_test.go ----------

// ---------------------------------------------------------------------------
// Second-order CustomType crosses: customs × schema evolution (resolution
// around a custom field, including writer-shaped resolved DecodeJSON),
// customs × SchemaCache (consistent registration across parses), and
// customs × OCF (WithSchemaOpts through the file layer). Each historical
// CustomType regression lived at one of these intersections.
// ---------------------------------------------------------------------------

// crossBoxCT returns a fresh boxing CustomType for the logical.
func crossBoxCT(logical string) avro.CustomType {
	return avro.CustomType{
		LogicalType: logical,
		Decode: func(v any, _ *avro.SchemaNode) (any, error) {
			return cbox{Raw: v}, nil
		},
		Encode: func(v any, _ *avro.SchemaNode) (any, error) {
			if b, ok := v.(cbox); ok {
				return b.Raw, nil
			}
			return nil, avro.ErrSkipCustomType
		},
	}
}

// crossRaw calibrates the raw Avro-native form of a fragment's enriched
// value (a suppressing decode of the plain wire).
func crossRaw(t *testing.T, fr customFrag) any {
	t.Helper()
	plain := avro.MustParse(fr.schema)
	w, err := plain.AppendEncode(nil, fr.enriched)
	if err != nil {
		t.Fatalf("calibrate encode: %v", err)
	}
	sup := avro.MustParse(fr.schema, avro.CustomType{LogicalType: fr.logical})
	var raw any
	if _, err := sup.Decode(w, &raw); err != nil {
		t.Fatalf("calibrate decode: %v", err)
	}
	return raw
}

// Customs × evolution: a custom field survives resolution while a sibling
// field is dropped and another is default-filled. The resolved binary
// decode, the resolved writer-shaped DecodeJSON, and the custom callbacks
// must all compose.
func TestMatrix_CustomTimesEvolution(t *testing.T) {
	for _, fr := range customFrags() {
		t.Run(fr.label, func(t *testing.T) {
			ct := crossBoxCT(fr.logical)
			raw := crossRaw(t, fr)
			wSchema := fmt.Sprintf(`{"type":"record","name":"R","fields":[
				{"name":"pre","type":"string"},
				{"name":"f","type":%s},
				{"name":"dropme","type":"int"}]}`, fr.schema)
			rSchema := fmt.Sprintf(`{"type":"record","name":"R","fields":[
				{"name":"pre","type":"string"},
				{"name":"f","type":%s},
				{"name":"added","type":"long","default":7}]}`, fr.schema)
			w, err := avro.Parse(wSchema, ct)
			if err != nil {
				t.Fatalf("writer Parse: %v", err)
			}
			r, err := avro.Parse(rSchema, ct)
			if err != nil {
				t.Fatalf("reader Parse: %v", err)
			}
			res, err := avro.Resolve(w, r)
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}

			vin := map[string]any{"pre": "p", "f": cbox{Raw: raw}, "dropme": int32(3)}
			wire, err := w.AppendEncode(nil, vin)
			if err != nil {
				t.Fatalf("writer encode: %v", err)
			}
			var got map[string]any
			if _, err := res.Decode(wire, &got); err != nil {
				t.Fatalf("resolved decode: %v", err)
			}
			b, ok := got["f"].(cbox)
			if !ok {
				t.Fatalf("custom did not fire through resolution: f=%#v", got["f"])
			}
			if !matEqual(b.Raw, raw) {
				t.Fatalf("custom payload corrupted through resolution:\n got=%#v\nwant=%#v", b.Raw, raw)
			}
			if got["added"] != int64(7) || got["pre"] != "p" {
				t.Fatalf("evolution around custom field broken: %#v", got)
			}
			if _, dropped := got["dropme"]; dropped {
				t.Fatalf("dropped field survived: %#v", got)
			}

			// Resolved DecodeJSON consumes writer-shaped JSON and must land
			// on the same tree as the resolved binary decode.
			wJSON, err := w.AppendEncodeJSON(nil, vin)
			if err != nil {
				t.Fatalf("writer encodeJSON: %v", err)
			}
			var gotJSON map[string]any
			if err := res.DecodeJSON(wJSON, &gotJSON); err != nil {
				t.Fatalf("resolved DecodeJSON: %v", err)
			}
			if !matEqual(any(gotJSON), any(got)) {
				t.Fatalf("resolved DecodeJSON diverges from resolved Decode:\n json=%#v\n bin=%#v", gotJSON, got)
			}
		})
	}
}

// Customs × SchemaCache: a named type defined in one Parse and referenced
// from a second must behave like the inline definition. Both parses register
// the same CustomType, the documented consistent-registration path.
func TestMatrix_CustomTimesCache(t *testing.T) {
	for _, fr := range customFrags() {
		t.Run(fr.label, func(t *testing.T) {
			ct := crossBoxCT(fr.logical)
			raw := crossRaw(t, fr)
			def := fmt.Sprintf(`{"type":"record","name":"CN","fields":[{"name":"f","type":%s}]}`, fr.schema)

			var cache avro.SchemaCache
			if _, err := cache.Parse(def, ct); err != nil {
				t.Fatalf("cache.Parse(def): %v", err)
			}
			viaRef, err := cache.Parse(`{"type":"array","items":"CN"}`, ct)
			if err != nil {
				t.Fatalf("cache.Parse(ref): %v", err)
			}
			inline, err := avro.Parse(fmt.Sprintf(`{"type":"array","items":%s}`, def), ct)
			if err != nil {
				t.Fatalf("inline Parse: %v", err)
			}

			vin := []any{map[string]any{"f": cbox{Raw: raw}}}
			wRef, err := viaRef.AppendEncode(nil, vin)
			if err != nil {
				t.Fatalf("cache-ref encode: %v", err)
			}
			wInl, err := inline.AppendEncode(nil, vin)
			if err != nil || !bytes.Equal(wRef, wInl) {
				t.Fatalf("cache-ref vs inline wire: err=%v\n ref=%x\n inl=%x", err, wRef, wInl)
			}
			var aRef, aInl any
			if _, err := viaRef.Decode(wRef, &aRef); err != nil {
				t.Fatalf("cache-ref decode: %v", err)
			}
			if _, err := inline.Decode(wInl, &aInl); err != nil {
				t.Fatalf("inline decode: %v", err)
			}
			if !matEqual(aRef, aInl) {
				t.Fatalf("cache-ref decode diverges:\n ref=%#v\n inl=%#v", aRef, aInl)
			}
			f := aRef.([]any)[0].(map[string]any)["f"]
			if _, ok := f.(cbox); !ok {
				t.Fatalf("custom did not fire through cache reference: %#v", f)
			}
		})
	}
}

// Customs × OCF: custom-typed schemas through the file layer, write and read,
// with the CustomType supplied to the reader via WithSchemaOpts.
func TestMatrix_CustomTimesOCF(t *testing.T) {
	for _, fr := range customFrags() {
		t.Run(fr.label, func(t *testing.T) {
			ct := crossBoxCT(fr.logical)
			raw := crossRaw(t, fr)
			schemaJSON := fmt.Sprintf(`{"type":"record","name":"OC","fields":[{"name":"f","type":%s}]}`, fr.schema)
			ws := avrotest.MustParse(t, schemaJSON, ct)
			var buf bytes.Buffer
			w := ocftest.MustNewWriter(t, &buf, ws)
			for i := 0; i < 3; i++ {
				if err := w.Encode(map[string]any{"f": cbox{Raw: raw}}); err != nil {
					t.Fatalf("Encode #%d: %v", i, err)
				}
			}
			avrotest.MustClose(t, w)

			r := ocftest.MustNewReader(t, bytes.NewReader(buf.Bytes()), ocf.WithSchemaOpts(ct))
			defer r.Close()
			var n int
			for {
				var v map[string]any
				err := r.Decode(&v)
				if err != nil {
					break
				}
				b, ok := v["f"].(cbox)
				if !ok {
					t.Fatalf("datum %d: custom did not fire through OCF: %#v", n, v["f"])
				}
				if !matEqual(b.Raw, raw) {
					t.Fatalf("datum %d payload corrupted: %#v", n, b.Raw)
				}
				n++
			}
			if n != 3 {
				t.Fatalf("read %d of 3", n)
			}
		})
	}
}

// Options cube: every combination of the three Opt flags through the
// relational core, on fragments where each opt is semantically active.
func TestMatrix_OptionsCube(t *testing.T) {
	type optCase struct {
		label  string
		schema string
		value  any
	}
	cases := []optCase{
		{"nullunion-long", `["null","long"]`, int64(42)},
		{"timestamp-union", `["null",{"type":"long","logicalType":"timestamp-millis"}]`,
			time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)},
		{"double-array", `{"type":"array","items":"double"}`, []any{1.5, -2.25}},
		{"uuid-fixed-union", `["null",{"type":"fixed","name":"OCU","size":16,"logicalType":"uuid"}]`,
			"6ba7b810-9dad-11d1-80b4-00c04fd430c8"},
	}
	flags := []struct {
		label string
		opts  []avro.Opt
	}{
		{"none", nil},
		{"tagged", []avro.Opt{avro.TaggedUnions()}},
		{"taglogical", []avro.Opt{avro.TagLogicalTypes()}},
		{"linkedin", []avro.Opt{avro.LinkedinFloats()}},
		{"tagged+taglogical", []avro.Opt{avro.TaggedUnions(), avro.TagLogicalTypes()}},
		{"tagged+linkedin", []avro.Opt{avro.TaggedUnions(), avro.LinkedinFloats()}},
		{"taglogical+linkedin", []avro.Opt{avro.TagLogicalTypes(), avro.LinkedinFloats()}},
		{"all", []avro.Opt{avro.TaggedUnions(), avro.TagLogicalTypes(), avro.LinkedinFloats()}},
	}
	for _, c := range cases {
		for _, fl := range flags {
			t.Run(c.label+"/"+fl.label, func(t *testing.T) {
				runCore(t, c.schema, c.value, fl.opts...)
			})
		}
	}
}

// ---------- matrix_dualpath_test.go ----------

// ---------------------------------------------------------------------------
// Dual-path parity net: the standing guarantee that closes the recurring
// "reflect path tested, unsafe path missed" class.
//
// twmb has two encode paths, the reflect serializers and the unsafe ones,
// selected for a value with an address. A fix to one can miss the other, so we
// compare them.
//
// For a single-field record the wire is exactly the field's encoding. So a
// value encoded top-level and encoded as the single field of an addressable
// record struct must produce byte-identical wire, and both must decode back.
// The battery crosses every concrete Go type -> schema mapping, so any new
// mapping must add a row here.

func TestMatrix_ReflectUnsafePathParity(t *testing.T) {
	type inner struct {
		N int32 `avro:"n"`
	}
	rat := func(n, d int64) *big.Rat { return big.NewRat(n, d) }

	rows := []struct {
		label  string
		schema string // the field/value schema
		value  any    // a concrete-typed value (NOT any/interface) so unsafe engages
	}{
		{"int32", `"int"`, int32(-7)},
		{"int64", `"long"`, int64(1 << 40)},
		{"float32", `"float"`, float32(1.5)},
		{"float64", `"double"`, float64(2.5)},
		{"bool", `"boolean"`, true},
		{"string", `"string"`, "héllo"},
		{"bytes", `"bytes"`, []byte{1, 2, 3}},
		{"fixed16", `{"type":"fixed","name":"F16","size":16}`, [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}},
		{"uuid-fixed", `{"type":"fixed","name":"FU","size":16,"logicalType":"uuid"}`, [16]byte{15: 1}},

		// Logical time types, both the time.Duration carrier and the time.Time
		// carrier.
		{"date", `{"type":"int","logicalType":"date"}`, time.Date(2020, 6, 1, 0, 0, 0, 0, time.UTC)},
		{"timestamp-millis", `{"type":"long","logicalType":"timestamp-millis"}`, time.UnixMilli(1234567).UTC()},
		{"timestamp-micros", `{"type":"long","logicalType":"timestamp-micros"}`, time.UnixMicro(1234567).UTC()},
		{"timestamp-nanos", `{"type":"long","logicalType":"timestamp-nanos"}`, time.Unix(0, 1234567890123).UTC()},
		// local-timestamp-* and timestamp-nanos.
		{"local-timestamp-millis", `{"type":"long","logicalType":"local-timestamp-millis"}`, time.Date(2020, 1, 2, 3, 4, 5, 6000000, time.UTC)},
		{"local-timestamp-micros", `{"type":"long","logicalType":"local-timestamp-micros"}`, time.Date(2020, 1, 2, 3, 4, 5, 6000, time.UTC)},
		{"local-timestamp-nanos", `{"type":"long","logicalType":"local-timestamp-nanos"}`, time.Date(2020, 1, 2, 3, 4, 5, 6, time.UTC)},
		{"time-millis/duration", `{"type":"int","logicalType":"time-millis"}`, 3*time.Hour + 14*time.Minute},
		{"time-micros/duration", `{"type":"long","logicalType":"time-micros"}`, 3*time.Hour + 14*time.Minute + 159*time.Microsecond},
		{"time-millis/time", `{"type":"int","logicalType":"time-millis"}`, time.Date(2020, 1, 1, 3, 14, 15, 0, time.UTC)},
		{"time-micros/time", `{"type":"long","logicalType":"time-micros"}`, time.Date(2020, 1, 1, 3, 14, 15, 926000, time.UTC)},
		{"duration-fixed", `{"type":"fixed","name":"Dur","size":12,"logicalType":"duration"}`, avro.Duration{Months: 1, Days: 2, Milliseconds: 3}},
		// avro.Duration through the unsafe container / pointer field paths: the
		// bare duration-fixed row above only reaches the scalar-field unsafe arm
		// (usDuration). A nullable *avro.Duration field, a []avro.Duration field,
		// and a map[string]avro.Duration field reach the null-union / usArray /
		// usMap element handling for the duration leaf, each held byte-identical
		// to its reflect twin.
		{"duration-ptr/nullable", `["null",{"type":"fixed","name":"DurP","size":12,"logicalType":"duration"}]`, func() *avro.Duration { d := avro.Duration{Months: 4, Days: 5, Milliseconds: 6}; return &d }()},
		{"duration-slice", `{"type":"array","items":{"type":"fixed","name":"DurA","size":12,"logicalType":"duration"}}`, []avro.Duration{{Months: 1}, {Days: 2}}},
		{"duration-map", `{"type":"map","values":{"type":"fixed","name":"DurM","size":12,"logicalType":"duration"}}`, map[string]avro.Duration{"k": {Milliseconds: 9}}},

		{"decimal", `{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}`, rat(1234, 100)},
		// uuid on a string carrier (usUUID/usFixedUUIDString string arm),
		// another unsafe twin omitted from the battery.
		{"uuid-string", `{"type":"string","logicalType":"uuid"}`, "12345678-1234-1234-1234-123456789abc"},
		// Cross-carriers: a fixed+uuid schema with a Go string field exercises
		// usFixedUUIDString. A string+uuid schema with a [16]byte field exercises
		// usUUID's byte arm. These are the two carrier/schema crossings the
		// uuid-fixed ([16]byte) and uuid-string (string) rows above don't reach.
		{"uuid-fixed/string-carrier", `{"type":"fixed","name":"FUS","size":16,"logicalType":"uuid"}`, "12345678-1234-5234-9234-123456789abc"},
		{"uuid-string/bytes-carrier", `{"type":"string","logicalType":"uuid"}`, [16]byte{0x12, 0x34, 0x56, 0x78, 0x12, 0x34, 0x52, 0x34, 0x92, 0x34, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc}},
		// Non-time.Time / non-Duration carriers fall through to the raw usLong /
		// usInt arms. We pin that the unsafe fallback matches the reflect fallback
		// for every long- and int-backed logical. A Duration or plain integer
		// carrier writes the raw wire value, no logical conversion.
		{"timestamp-millis/duration", `{"type":"long","logicalType":"timestamp-millis"}`, 90 * time.Minute},
		{"timestamp-nanos/duration", `{"type":"long","logicalType":"timestamp-nanos"}`, 90 * time.Minute},
		{"date/int32-carrier", `{"type":"int","logicalType":"date"}`, int32(19723)},
		{"time-millis/int32-carrier", `{"type":"int","logicalType":"time-millis"}`, int32(12345)},
		{"time-micros/int64-carrier", `{"type":"long","logicalType":"time-micros"}`, int64(12345678)},

		// Composites as struct fields (the unsafe array/map/union encoders).
		{"slice-int", `{"type":"array","items":"int"}`, []int32{1, 2, 3}},
		{"slice-record", `{"type":"array","items":{"type":"record","name":"AR","fields":[{"name":"n","type":"int"}]}}`, []inner{{1}, {2}}},
		{"slice-ptr-record", `{"type":"array","items":{"type":"record","name":"APR","fields":[{"name":"n","type":"int"}]}}`, []*inner{{1}, {2}}},
		{"map-int", `{"type":"map","values":"int"}`, map[string]int32{"a": 1}},
		{"nested-record", `{"type":"record","name":"NR","fields":[{"name":"n","type":"int"}]}`, inner{42}},
		{"ptr-int/nullable", `["null","int"]`, func() *int32 { x := int32(9); return &x }()},
		{"nil-ptr/nullable", `["null","int"]`, (*int32)(nil)},
		{"slice-null-union", `{"type":"array","items":["null","int"]}`, []*int32{nil, func() *int32 { x := int32(5); return &x }()}},
		{"slice-null-union/empty", `{"type":"array","items":["null","int"]}`, []*int32{}},
	}

	// Most rows round-trip value-faithfully, so the decoded field must equal the
	// input. The two time-of-day logicals are the exception: time-millis and
	// time-micros encode only the clock time (ms/µs since midnight). The decoder
	// reconstructs that time-of-day at the 1970-01-01 UTC epoch reference, so a
	// time.Time input keeps its time-of-day but NOT its date. Those rows compare
	// against the epoch-dated expected value rather than the 2020-dated input, so
	// the input stays realistic and the date drop is documented rather than
	// hidden.
	expectedDecode := map[string]any{
		"time-millis/time": time.Date(1970, 1, 1, 3, 14, 15, 0, time.UTC),
		"time-micros/time": time.Date(1970, 1, 1, 3, 14, 15, 926000, time.UTC),
	}

	for _, r := range rows {
		t.Run(r.label, func(t *testing.T) {
			fieldS := avro.MustParse(r.schema)
			recS := avro.MustParse(fmt.Sprintf(
				`{"type":"record","name":"DP","fields":[{"name":"f","type":%s}]}`, r.schema))

			// Reflect path: encode the value top-level.
			topWire, err := fieldS.AppendEncode(nil, r.value)
			if err != nil {
				t.Fatalf("reflect (top-level) encode: %v", err)
			}

			// Unsafe path: the same value as the single field of an
			// addressable record struct. A single-field record's wire is
			// exactly the field's encoding, so the two must be byte-identical.
			st := reflect.StructOf([]reflect.StructField{
				{Name: "F", Type: reflect.TypeOf(r.value), Tag: `avro:"f"`},
			})
			pv := reflect.New(st) // pointer -> addressable -> unsafe field path
			pv.Elem().Field(0).Set(reflect.ValueOf(r.value))
			recWire, err := recS.AppendEncode(nil, pv.Interface())
			if err != nil {
				t.Fatalf("unsafe (struct-field) encode: %v", err)
			}

			if string(topWire) != string(recWire) {
				t.Fatalf("REFLECT↔UNSAFE WIRE DIVERGENCE for %s:\n reflect=%x\n unsafe =%x", r.label, topWire, recWire)
			}

			// Both wires must decode back through their own path. The reflect/
			// interface decode (into *any) is left a no-error smoke check.
			// Decode-into-any yields the package's canonical Go types (int32 for
			// int, []any for arrays, map[string]any for records/maps). Those do
			// not match the concrete input types of the composite rows (inner,
			// []inner, map[string]int32), so a value comparison here would be
			// brittle. The value guarantee is enforced on the unsafe side below,
			// where the field is type-aligned with the input.
			var topBack any
			if _, err := fieldS.Decode(topWire, &topBack); err != nil {
				t.Fatalf("reflect decode of own wire: %v", err)
			}
			recBack := reflect.New(st)
			if _, err := recS.Decode(recWire, recBack.Interface()); err != nil {
				t.Fatalf("unsafe decode of own wire: %v", err)
			}

			// Decode-no-error is not enough: a value-wrong-but-non-erroring
			// unsafe field decoder (e.g., a zeroed udDuration) would pass the
			// check above while corrupting the value. We assert the decoded field
			// round-trips to the expected value: the input, except for the
			// time-of-day rows above. matEqual handles time.Time (monotonic/loc
			// via Equal), *big.Rat (Cmp), and []byte, and DeepEqual-falls-through
			// for the slice/map/pointer rows. The field is type-aligned with
			// r.value, since st was built from reflect.TypeOf.
			want := r.value
			if w, ok := expectedDecode[r.label]; ok {
				want = w
			}
			if got := recBack.Elem().Field(0).Interface(); !matEqual(got, want) {
				t.Fatalf("unsafe decode value mismatch for %s: got %#v, want %#v", r.label, got, want)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Unsafe struct-field narrowing parity.
//
// The addressable-struct-field decode path (unsafe.go's ud* closures) carries
// range guards written separately from the reflect path's. Nothing in the type
// system ties the two sets together, so each is free to drift. A missing bound
// there is a silent truncation or a sign wrap, wrong-value-no-error rather
// than a failure.
//
// A single-field record's wire is its field's wire. Our oracle is therefore
// the same bytes decoded into the same Go type through the two paths, and it
// needs no expectation table.
//
// Axes: narrowing pair (wire avro type x Go target type) x value class
// (over-max / under-min / in-range) x route (scalar field, *T field, []T field,
// []*T field). The routes are the axis a per-kind bound table cannot supply.
// The guard lives in the leaf closure, but only the composed route proves the
// leaf is still reached once a null-union or an array sits above it.
//
// We assert agreement on three things: the verdict, the rejection's shape, and
// the decoded value. An error naming the wrong Go type reads differently to a
// caller, and two paths that both accept can still land on different numbers.
// ---------------------------------------------------------------------------

// narrowRoute is one composition sitting between the record field and the
// narrowing leaf. schema wraps the leaf's schema text, goType wraps the leaf's
// Go type, and wide wraps a leaf-typed value into the shape the wrapped schema
// encodes. The three must describe the same shape or the row does not build.
type narrowRoute struct {
	name   string
	schema func(leaf string) string
	goType func(leaf reflect.Type) reflect.Type
	wide   func(leaf any) any
}

func narrowRoutes() []narrowRoute {
	one := func(t reflect.Type, v any) reflect.Value {
		s := reflect.MakeSlice(reflect.SliceOf(t), 1, 1)
		s.Index(0).Set(reflect.ValueOf(v))
		return s
	}
	ptr := func(v any) reflect.Value {
		p := reflect.New(reflect.TypeOf(v))
		p.Elem().Set(reflect.ValueOf(v))
		return p
	}
	return []narrowRoute{{
		name:   "scalar",
		schema: func(leaf string) string { return leaf },
		goType: func(leaf reflect.Type) reflect.Type { return leaf },
		wide:   func(leaf any) any { return leaf },
	}, {
		name:   "ptr",
		schema: func(leaf string) string { return `["null",` + leaf + `]` },
		goType: reflect.PointerTo,
		wide:   func(leaf any) any { return ptr(leaf).Interface() },
	}, {
		name:   "slice",
		schema: func(leaf string) string { return `{"type":"array","items":` + leaf + `}` },
		goType: reflect.SliceOf,
		wide:   func(leaf any) any { return one(reflect.TypeOf(leaf), leaf).Interface() },
	}, {
		name:   "slice-ptr",
		schema: func(leaf string) string { return `{"type":"array","items":["null",` + leaf + `]}` },
		goType: func(leaf reflect.Type) reflect.Type { return reflect.SliceOf(reflect.PointerTo(leaf)) },
		wide: func(leaf any) any {
			return one(reflect.PointerTo(reflect.TypeOf(leaf)), ptr(leaf).Interface()).Interface()
		},
	}}
}

// narrowRows is the narrowing-pair axis: one row per (wire type, Go target)
// crossing whose guard can reject. `wide` is a Go type the wire accepts without
// narrowing, so we write the probe values faithfully and only the read side
// narrows. A nil over/under means the crossing has no such value: an int32
// wire cannot exceed uint32's range. The class is skipped rather than faked.
var narrowRows = []struct {
	label              string
	wire               string
	narrow             reflect.Type
	over, under, inRng any
}{
	// int wire (int32 carrier).
	{"int/int8", `"int"`, reflect.TypeFor[int8](), int32(200), int32(-200), int32(100)},
	{"int/int16", `"int"`, reflect.TypeFor[int16](), int32(40000), int32(-40000), int32(1000)},
	{"int/int32", `"int"`, reflect.TypeFor[int32](), nil, nil, int32(1 << 30)},
	{"int/int64", `"int"`, reflect.TypeFor[int64](), nil, nil, int32(1 << 30)},
	{"int/int", `"int"`, reflect.TypeFor[int](), nil, nil, int32(1 << 30)},
	{"int/uint8", `"int"`, reflect.TypeFor[uint8](), int32(300), int32(-1), int32(7)},
	{"int/uint16", `"int"`, reflect.TypeFor[uint16](), int32(70000), int32(-1), int32(7)},
	{"int/uint32", `"int"`, reflect.TypeFor[uint32](), nil, int32(-1), int32(7)},
	{"int/uint64", `"int"`, reflect.TypeFor[uint64](), nil, int32(-1), int32(7)},
	{"int/uint", `"int"`, reflect.TypeFor[uint](), nil, int32(-1), int32(7)},

	// long wire (int64 carrier).
	{"long/int8", `"long"`, reflect.TypeFor[int8](), int64(200), int64(-200), int64(100)},
	{"long/int16", `"long"`, reflect.TypeFor[int16](), int64(40000), int64(-40000), int64(1000)},
	{"long/int32", `"long"`, reflect.TypeFor[int32](), int64(1) << 33, -(int64(1) << 33), int64(1 << 30)},
	{"long/int64", `"long"`, reflect.TypeFor[int64](), nil, nil, int64(1) << 40},
	{"long/uint8", `"long"`, reflect.TypeFor[uint8](), int64(300), int64(-1), int64(7)},
	{"long/uint16", `"long"`, reflect.TypeFor[uint16](), int64(100000), int64(-1), int64(7)},
	{"long/uint32", `"long"`, reflect.TypeFor[uint32](), int64(1) << 33, int64(-1), int64(7)},
	{"long/uint64", `"long"`, reflect.TypeFor[uint64](), nil, int64(-1), int64(7)},

	// double wire (float64 carrier): the narrowing is range, not width. A
	// finite float64 outside float32's range becomes ±Inf, a value change the
	// caller did not ask for. ±Inf and NaN are NOT overflow and must pass, so
	// they ride the in-range class of their own rows.
	{"double/float32", `"double"`, reflect.TypeFor[float32](), 1e300, -1e300, 1.5},
	{"double/float32-inf", `"double"`, reflect.TypeFor[float32](), nil, nil, math.Inf(1)},
	{"double/float32-neginf", `"double"`, reflect.TypeFor[float32](), nil, nil, math.Inf(-1)},
	{"double/float32-nan", `"double"`, reflect.TypeFor[float32](), nil, nil, math.NaN()},
	{"double/float64", `"double"`, reflect.TypeFor[float64](), nil, nil, 2.5},

	// float wire (float32 carrier): four bytes cannot overflow either Go
	// float. These rows are the control that the parity itself is not
	// vacuously satisfied by two paths that both reject everything.
	{"float/float32", `"float"`, reflect.TypeFor[float32](), nil, nil, float32(1.5)},
	{"float/float64", `"float"`, reflect.TypeFor[float64](), nil, nil, float32(1.5)},
}

// narrowEqual compares two decoded route-shaped values. It peels the pointer
// and slice compositions the routes build and leans on matEqual at the leaf.
// The leaf is where NaN's self-inequality has to be handled: reflect.DeepEqual
// reports two NaN-carrying slices unequal. So the double/float32-nan rows need
// the leaf rule carried through the composition rather than applied only at the
// scalar route.
func narrowEqual(a, b reflect.Value) bool {
	if a.Type() != b.Type() {
		return false
	}
	switch a.Kind() {
	case reflect.Pointer:
		if a.IsNil() || b.IsNil() {
			return a.IsNil() == b.IsNil()
		}
		return narrowEqual(a.Elem(), b.Elem())
	case reflect.Slice:
		if a.Len() != b.Len() {
			return false
		}
		for i := range a.Len() {
			if !narrowEqual(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
	default:
		return matEqual(a.Interface(), b.Interface())
	}
}

// semShape reports the *SemanticError fields a caller reads off a rejection.
// A non-SemanticError rejection reports ok=false, which is itself a divergence
// when the other path produced one.
func semShape(err error) (avroType string, goType reflect.Type, ok bool) {
	var se *avro.SemanticError
	if !errors.As(err, &se) {
		return "", nil, false
	}
	return se.AvroType, se.GoType, true
}

func TestMatrix_UnsafeFieldNarrowingDecodeParity(t *testing.T) {
	classes := []string{"over-max", "under-min", "in-range"}
	for _, row := range narrowRows {
		for _, rt := range narrowRoutes() {
			for _, class := range classes {
				var probe any
				switch class {
				case "over-max":
					probe = row.over
				case "under-min":
					probe = row.under
				default:
					probe = row.inRng
				}
				if probe == nil {
					continue // the crossing has no value in this class
				}
				t.Run(row.label+"/"+rt.name+"/"+class, func(t *testing.T) {
					fieldSchema := rt.schema(row.wire)
					leafS := avro.MustParse(fieldSchema)
					recS := avro.MustParse(fmt.Sprintf(
						`{"type":"record","name":"NR","fields":[{"name":"f","type":%s}]}`, fieldSchema))

					// The wire is written through the wide Go type. The
					// bytes then carry the probe value exactly, and only
					// the read side narrows.
					wire, err := leafS.AppendEncode(nil, rt.wide(probe))
					if err != nil {
						t.Fatalf("encode probe %v: %v", probe, err)
					}

					target := rt.goType(row.narrow)

					// Reflect path: a top-level target of the narrow type.
					safeDst := reflect.New(target)
					_, safeErr := leafS.Decode(wire, safeDst.Interface())

					// Unsafe path: the same bytes as the single field of an
					// addressable struct, which is what selects the ud* path.
					st := reflect.StructOf([]reflect.StructField{
						{Name: "F", Type: target, Tag: `avro:"f"`},
					})
					unsafeDst := reflect.New(st)
					_, unsafeErr := recS.Decode(wire, unsafeDst.Interface())

					if (safeErr == nil) != (unsafeErr == nil) {
						t.Fatalf("VERDICT DIVERGENCE decoding %v into %s:\n reflect=%v\n unsafe =%v",
							probe, target, safeErr, unsafeErr)
					}
					if safeErr != nil {
						sAvro, sGo, sOK := semShape(safeErr)
						uAvro, uGo, uOK := semShape(unsafeErr)
						if !sOK || !uOK {
							t.Fatalf("rejection is not a *SemanticError on both paths (reflect ok=%v, unsafe ok=%v):\n reflect=%v\n unsafe =%v",
								sOK, uOK, safeErr, unsafeErr)
						}
						if sAvro != uAvro {
							t.Errorf("AvroType divergence: reflect=%q unsafe=%q", sAvro, uAvro)
						}
						if sGo != uGo {
							t.Errorf("GoType divergence: reflect=%v unsafe=%v", sGo, uGo)
						}
						if uGo == nil {
							t.Errorf("unsafe rejection carries no GoType; the caller cannot tell which Go field overflowed")
						}
						return
					}
					if got, want := unsafeDst.Elem().Field(0), safeDst.Elem(); !narrowEqual(got, want) {
						t.Fatalf("VALUE DIVERGENCE: unsafe=%#v reflect=%#v", got.Interface(), want.Interface())
					}
				})
			}
		}
	}
}

// narrowEncodeRows is the decode matrix's mirror axis: a Go type wider than the
// wire type it is written to. The guard being crossed is the us* range check
// rather than the ud* one. The float rows are the deliberate exception and the
// control at once: the lossy-destination policy accepts a finite float64 that
// becomes ±Inf on a float wire. A matrix in which every out-of-range value
// rejected would be describing a rule this package does not have.
var narrowEncodeRows = []struct {
	label              string
	wire               string
	over, under, inRng any
}{
	{"int64/int", `"int"`, int64(math.MaxInt32) + 1, int64(math.MinInt32) - 1, int64(7)},
	{"uint32/int", `"int"`, uint32(math.MaxInt32) + 1, nil, uint32(7)},
	{"uint64/int", `"int"`, uint64(math.MaxInt32) + 1, nil, uint64(7)},
	{"uint64/long", `"long"`, uint64(math.MaxInt64) + 1, nil, uint64(7)},
	{"int8/int", `"int"`, nil, nil, int8(7)},
	{"uint8/int", `"int"`, nil, nil, uint8(7)},
	{"int16/long", `"long"`, nil, nil, int16(7)},
	{"float64/float", `"float"`, nil, nil, 1e300},
	{"float64/double", `"double"`, nil, nil, 1e300},
	{"float32/double", `"double"`, nil, nil, float32(1.5)},
	// int and uint are int32-wide on a 32-bit build, where no value of theirs
	// can overflow an int wire. math.MaxInt is an untyped constant, so the
	// guard resolves at compile time. The rows carry a probe only where one
	// exists rather than asserting an overflow that cannot happen.
	{"int/int", `"int"`, intOverflowProbe(), intUnderflowProbe(), int(7)},
	{"uint/int", `"int"`, uintOverflowProbe(), nil, uint(7)},
}

func intOverflowProbe() any {
	if math.MaxInt > math.MaxInt32 {
		// The sum is computed at run time: as a constant it overflows a
		// 32-bit int, and the compiler checks it in this dead branch too.
		v := int(math.MaxInt32)
		return v + 1
	}
	return nil
}

func intUnderflowProbe() any {
	if math.MinInt < math.MinInt32 {
		v := int(math.MinInt32)
		return v - 1
	}
	return nil
}

func uintOverflowProbe() any {
	if math.MaxUint > math.MaxInt32 {
		return uint(math.MaxInt32) + 1
	}
	return nil
}

func TestMatrix_UnsafeFieldNarrowingEncodeParity(t *testing.T) {
	classes := []string{"over-max", "under-min", "in-range"}
	for _, row := range narrowEncodeRows {
		for _, rt := range narrowRoutes() {
			for _, class := range classes {
				var probe any
				switch class {
				case "over-max":
					probe = row.over
				case "under-min":
					probe = row.under
				default:
					probe = row.inRng
				}
				if probe == nil {
					continue
				}
				t.Run(row.label+"/"+rt.name+"/"+class, func(t *testing.T) {
					fieldSchema := rt.schema(row.wire)
					leafS := avro.MustParse(fieldSchema)
					recS := avro.MustParse(fmt.Sprintf(
						`{"type":"record","name":"NE","fields":[{"name":"f","type":%s}]}`, fieldSchema))

					value := rt.wide(probe)
					goType := rt.goType(reflect.TypeOf(probe))

					// Reflect path: the value encoded at top level.
					safeWire, safeErr := leafS.AppendEncode(nil, value)

					// Unsafe path: the same value as the single field of an
					// addressable struct.
					st := reflect.StructOf([]reflect.StructField{
						{Name: "F", Type: goType, Tag: `avro:"f"`},
					})
					pv := reflect.New(st)
					pv.Elem().Field(0).Set(reflect.ValueOf(value))
					unsafeWire, unsafeErr := recS.AppendEncode(nil, pv.Interface())

					if (safeErr == nil) != (unsafeErr == nil) {
						t.Fatalf("VERDICT DIVERGENCE encoding %v (%s):\n reflect=%v\n unsafe =%v",
							probe, goType, safeErr, unsafeErr)
					}
					if safeErr != nil {
						sAvro, sGo, sOK := semShape(safeErr)
						uAvro, uGo, uOK := semShape(unsafeErr)
						if !sOK || !uOK {
							t.Fatalf("rejection is not a *SemanticError on both paths (reflect ok=%v, unsafe ok=%v):\n reflect=%v\n unsafe =%v",
								sOK, uOK, safeErr, unsafeErr)
						}
						if sAvro != uAvro {
							t.Errorf("AvroType divergence: reflect=%q unsafe=%q", sAvro, uAvro)
						}
						if sGo != uGo {
							t.Errorf("GoType divergence: reflect=%v unsafe=%v", sGo, uGo)
						}
						if uGo == nil {
							t.Errorf("unsafe rejection carries no GoType; the caller cannot tell which Go field overflowed")
						}
						return
					}
					// A single-field record's wire is its field's wire.
					if !bytes.Equal(safeWire, unsafeWire) {
						t.Fatalf("WIRE DIVERGENCE: reflect=%x unsafe=%x", safeWire, unsafeWire)
					}
				})
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Unsafe array block-count bound parity.
//
// A block header states how many items follow. Believing it allocates that many
// slots before a single item is read, so both array decoders bound the count by
// what the remaining bytes could hold. That bound is item-aware: it divides by
// the element's minimum encoded size, which the unsafe path computes its own
// copy of. A path that keeps the guard but loses the divisor still rejects the
// wildly hostile counts and admits the merely large ones. So we take the
// reflect path's error text as the oracle rather than the bare verdict. The
// text carries the minimum, which makes a drifting divisor visible where an
// accept/reject comparison reports agreement.
// ---------------------------------------------------------------------------

func TestMatrix_UnsafeArrayBlockBoundParity(t *testing.T) {
	// We choose element schemas so the per-item minimum takes several distinct
	// values: 4, 8, 1, the fixed's own size, and 0. That last one selects the
	// zero-byte element-count cap instead of the division, a different arm of the
	// same guard.
	//
	// The fixed8 and null rows are carried by the reflect decoders on all three
	// targets: dropping the unsafe path's divisor moves neither of them while it
	// moves every other row. That is how their element types are known to decline
	// the unsafe array path rather than assumed to. oneItem is the element's own
	// smallest legal encoding. The two-block cells put it in front of the
	// hostile header so the second block is reached with the slice populated.
	elems := []struct {
		name    string
		schema  string
		goElem  reflect.Type
		oneItem []byte
	}{
		{"float", `"float"`, reflect.TypeFor[float32](), []byte{0, 0, 0, 0}},
		{"double", `"double"`, reflect.TypeFor[float64](), []byte{0, 0, 0, 0, 0, 0, 0, 0}},
		{"long", `"long"`, reflect.TypeFor[int64](), []byte{0}},
		{"boolean", `"boolean"`, reflect.TypeFor[bool](), []byte{0}},
		{"string", `"string"`, reflect.TypeFor[string](), []byte{0}},
		{"fixed8", `{"type":"fixed","name":"BB8","size":8}`, reflect.TypeFor[[8]byte](), []byte{0, 0, 0, 0, 0, 0, 0, 0}},
		{"null", `"null"`, reflect.TypeFor[any](), nil},
		// Pointers to records take pointerBlock, which allocates a block of
		// elements together, so the element axis has both loops. The empty
		// record is also a second zero-minimum element, reached through that
		// loop.
		{"ptr-record-empty", `{"type":"record","name":"BPE","fields":[]}`, reflect.TypeFor[*struct{}](), nil},
		{"ptr-record-long", `{"type":"record","name":"BPL","fields":[{"name":"n","type":"long"}]}`,
			reflect.PointerTo(reflect.StructOf([]reflect.StructField{
				{Name: "N", Type: reflect.TypeFor[int64](), Tag: `avro:"n"`},
			})), []byte{0}},
	}
	// A case is a leading valid block (0 items = none) and the count the hostile
	// block that follows it declares. Three hostile counts: one that only an
	// item-aware bound rejects for the wider elements, one past every arm of the
	// guard, and one within a few thousand of MaxInt64. We drive each from both
	// block positions: a hostile first block meets a full buffer and an empty
	// slice, while a hostile second meets a shortened buffer, a non-zero
	// running total, and a slice that already has a length.
	//
	// cap-straddle is the case those six cannot express. The zero-byte element cap
	// is the only arm the running total participates in. It only shows when
	// the two blocks are individually under the cap, 1<<20 items, and jointly
	// over it.
	type boundCase struct {
		name        string
		lead, count int64
	}
	var cases []boundCase
	for _, c := range []int64{1000, 1 << 40, math.MaxInt64 - 3000} {
		cases = append(cases,
			boundCase{fmt.Sprintf("first-block/count=%d", c), 0, c},
			boundCase{fmt.Sprintf("second-block/count=%d", c), 1, c})
	}
	cases = append(cases, boundCase{"cap-straddle", 1 << 19, 1<<19 + 1})

	for _, e := range elems {
		{
			for _, pos := range cases {
				count := pos.count
				t.Run(fmt.Sprintf("%s/%s", e.name, pos.name), func(t *testing.T) {
					schema := fmt.Sprintf(`{"type":"array","items":%s}`, e.schema)
					leafS := avro.MustParse(schema)
					recS := avro.MustParse(fmt.Sprintf(
						`{"type":"record","name":"BR","fields":[{"name":"f","type":%s}]}`, schema))

					// Optionally a valid leading block, then a block whose
					// header lies, eight payload bytes, then the end-of-blocks
					// terminator.
					var wire []byte
					if pos.lead > 0 {
						wire = binary.AppendVarint(wire, pos.lead)
						for range pos.lead {
							wire = append(wire, e.oneItem...)
						}
					}
					wire = binary.AppendVarint(wire, count)
					wire = append(wire, 0, 0, 0, 0, 0, 0, 0, 0)
					wire = append(wire, 0)

					var anyDst any
					_, anyErr := leafS.Decode(wire, &anyDst)

					typedDst := reflect.New(reflect.SliceOf(e.goElem))
					_, typedErr := leafS.Decode(wire, typedDst.Interface())

					st := reflect.StructOf([]reflect.StructField{
						{Name: "F", Type: reflect.SliceOf(e.goElem), Tag: `avro:"f"`},
					})
					_, unsafeErr := recS.Decode(wire, reflect.New(st).Interface())

					for _, other := range []struct {
						name string
						err  error
					}{{"reflect-typed", typedErr}, {"unsafe-field", unsafeErr}} {
						if (anyErr == nil) != (other.err == nil) {
							t.Fatalf("VERDICT DIVERGENCE vs %s:\n reflect-any=%v\n %s=%v",
								other.name, anyErr, other.name, other.err)
						}
						// The struct-field path prefixes the field's context
						// onto whatever the field's decoder returned, so the
						// bound text is the suffix rather than the whole
						// string. Requiring it verbatim there still pins the
						// divisor: a per-item minimum that drifted would print
						// a different number.
						if anyErr != nil && !strings.HasSuffix(other.err.Error(), anyErr.Error()) {
							t.Errorf("BOUND DIVERGENCE vs %s:\n reflect-any  = %s\n %-12s = %s",
								other.name, anyErr.Error(), other.name, other.err.Error())
						}
					}
				})
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Decimal magnitude x target parity across the wire axis.
//
// setDecimalRat is shared by the binary decoder and both JSON decimal arms.
// Its float guards are the only thing between an out-of-range decimal and a
// target silently set to +Inf. Sharing a helper is not the same as reaching it:
// the JSON arms route to it from their own call sites. A route that stopped
// doing so would fall through to the byte/string handlers, which still error
// for a float target. A test that only asks "did it fail" sees nothing. The
// suite's overflow assertions were all on Decode.
//
// Our oracle is the binary decode of the same value into the same Go type. We
// keep no expectation table, and the wire axis is what it measures. Where
// both accept, the values must match too. Where Encode rejects the value, no
// binary form exists, and every decode of the bare form must give the number
// exactly: v1.10.0 and v1.11.0 accepted such a number, and JSON from other
// tools has them.
// ---------------------------------------------------------------------------

func TestMatrix_DecimalMagnitudeTargetParity(t *testing.T) {
	t.Parallel()
	// The fixed carrier is sized to hold the widest unscaled value here, so
	// every magnitude rides both carriers and the axis stays crossed. Only a
	// row that tests the size sets its own.
	const fixedSize = 176

	// The widest unscaled value the decoders take is 32768 bytes, 2^262143-1.
	one := big.NewInt(1)
	unscaledLimit := new(big.Int).Lsh(one, 8*32768-1)
	mags := []struct {
		name      string
		lit       string
		precision int
		scale     int
		size      int // the fixed carrier's size, if not fixedSize
		// raw has a decimal's wires carry the unscaled bytes, the []byte
		// form Encode takes, since no precision admits a value this wide.
		raw bool
	}{
		{"in-range", "1234.56", 10, 2, 0, false},
		// Finite in float64, +Inf in float32: the narrowing guard.
		{"float32-overflow", "1e39", 45, 0, 0, false},
		// Past float64 itself: big.Rat.Float64 returns +Inf, the other guard.
		{"float64-overflow", "1e310", 400, 0, 0, false},
		// As a float64 it is midway between two float32s.
		{"float32-midpoint", "36028799166447617", 20, 0, 0, false},
		// One less than the first whole number that is no float32: its
		// float64 is that number.
		{"float32-largest", "340282356779733661637539395458142568447", 45, 0, 0, false},
		// Decode checks no precision, on either wire.
		{"over-precision", "123456", 4, 2, 0, false},
		// Encode rejects these.
		{"finer-than-scale", "1.234", 10, 2, 0, false},
		{"rounds-up", "1.255", 10, 2, 0, false},
		{"float64-noise", "0.30000000000000004", 18, 2, 0, false},
		// The fraction ends in more zeros than the scale limit.
		{"fraction-zeros", "1.234" + strings.Repeat("0", 20000), 10, 2, 0, false},
		{"negative-exponent", "-1e-3", 10, 0, 0, false},
		{"wider-than-fixed", "1000", 2, 0, 1, false},
		// The decoders take an unscaled value of 32768 bytes, and no more.
		{"unscaled-at-limit", new(big.Int).Sub(unscaledLimit, one).String(), 1 << 14, 0, 32768, true},
		{"unscaled-over-limit", unscaledLimit.String(), 1 << 14, 0, 32769, true},
	}
	carriers := []struct {
		name   string
		schema func(size, precision, scale int) string
		// widest is a precision no row reaches, or the widest the size
		// and the parser allow.
		widest func(size int) int
	}{
		{"bytes", func(_, p, s int) string {
			return fmt.Sprintf(`{"type":"bytes","logicalType":"decimal","precision":%d,"scale":%d}`, p, s)
		}, func(int) int { return 1000 }},
		{"fixed", func(size, p, s int) string {
			return fmt.Sprintf(`{"type":"fixed","name":"DM","size":%d,"logicalType":"decimal","precision":%d,"scale":%d}`, size, p, s)
		}, func(size int) int { return min(int(float64(8*size-1)*math.Log10(2)), 1<<14) }},
		{"big-decimal", func(int, int, int) string {
			return `{"type":"bytes","logicalType":"big-decimal"}`
		}, func(int) int { return 0 }},
	}
	targets := []struct {
		name string
		make func() any
	}{
		{"big.Rat", func() any { return new(big.Rat) }},
		{"float64", func() any { return new(float64) }},
		{"float32", func() any { return new(float32) }},
		{"string", func() any { return new(string) }},
		{"json.Number", func() any { return new(json.Number) }},
		{"any", func() any { return new(any) }},
	}

	for _, mag := range mags {
		for _, c := range carriers {
			size := mag.size
			if size == 0 {
				size = fixedSize
			}
			s := avro.MustParse(c.schema(size, mag.precision, mag.scale))
			// Decode checks no precision, so the wires come from a schema
			// whose precision does not reject the value.
			wide := avro.MustParse(c.schema(size, c.widest(size), mag.scale))
			r, ok := new(big.Rat).SetString(mag.lit)
			if !ok {
				t.Fatalf("%s: bad literal", mag.name)
			}
			var enc any = r
			if mag.raw && c.name != "big-decimal" {
				// A raw row is a whole number at scale 0, so its unscaled
				// value is its numerator.
				b := r.Num().Bytes()
				if b[0]&0x80 != 0 {
					b = append([]byte{0}, b...)
				}
				if c.name == "fixed" && len(b) < size {
					b = append(make([]byte, size-len(b)), b...)
				}
				enc = b
			}
			binWire, encErr := wide.AppendEncode(nil, enc)
			if encErr != nil {
				inUnion := avro.MustParse(`["null",` + c.schema(size, mag.precision, mag.scale) + `,"double"]`)
				for _, tgt := range targets {
					for _, s := range []*avro.Schema{s, inUnion} {
						t.Run(mag.name+"/"+c.name+"/"+tgt.name+"/json-bare", func(t *testing.T) {
							dst := tgt.make()
							err := s.DecodeJSON([]byte(mag.lit), dst)
							f, _ := r.Float64()
							_, isF64 := dst.(*float64)
							_, isF32 := dst.(*float32)
							if isF64 && math.IsInf(f, 0) || isF32 && math.IsInf(float64(float32(f)), 0) {
								if err == nil {
									t.Fatalf("DecodeJSON of %.60s into a float that cannot hold it gave %v", mag.lit, reflect.ValueOf(dst).Elem())
								}
								return
							}
							if err != nil {
								t.Fatalf("DecodeJSON refuses %.60s: %v", mag.lit, err)
							}
							var ok bool
							switch dst := dst.(type) {
							case *big.Rat:
								ok = dst.Cmp(r) == 0
							case *any:
								got, isRat := (*dst).(*big.Rat)
								ok = isRat && got.Cmp(r) == 0
							case *string:
								got, parses := new(big.Rat).SetString(*dst)
								ok = parses && got.Cmp(r) == 0
							case *json.Number:
								got, parses := new(big.Rat).SetString(dst.String())
								ok = parses && got.Cmp(r) == 0
							case *float64:
								ok = *dst == f
							case *float32:
								ok = *dst == float32(f)
							}
							if !ok {
								t.Errorf("DecodeJSON of %.60s gave %.80v", mag.lit, reflect.ValueOf(dst).Elem())
							}
						})
					}
				}
				continue
			}
			specJSON, err := wide.AppendEncodeJSON(nil, enc)
			if err != nil {
				t.Fatalf("%s/%s json encode: %v", mag.name, c.name, err)
			}
			// The two JSON input forms a decimal accepts: the spec's
			// codepoint-mapped string, and the lenient bare number. Both
			// reach setDecimalRat, by different routes.
			forms := []struct {
				name string
				body []byte
			}{
				{"json-spec", specJSON},
				{"json-bare", []byte(mag.lit)},
			}

			for _, tgt := range targets {
				for _, form := range forms {
					t.Run(mag.name+"/"+c.name+"/"+tgt.name+"/"+form.name, func(t *testing.T) {
						binDst := tgt.make()
						_, binErr := s.Decode(binWire, binDst)

						jsonDst := tgt.make()
						jsonErr := s.DecodeJSON(form.body, jsonDst)

						if fmt.Sprint(binErr) != fmt.Sprint(jsonErr) {
							t.Fatalf("VERDICT DIVERGENCE:\n binary=%v\n json  =%v", binErr, jsonErr)
						}
						if binErr != nil {
							if nearest, _ := r.Float32(); tgt.name == "float32" && !math.IsInf(float64(nearest), 0) {
								t.Errorf("got %v, and the nearest float32 is %v", binErr, nearest)
							}
							return
						}
						got := reflect.ValueOf(jsonDst).Elem().Interface()
						want := reflect.ValueOf(binDst).Elem().Interface()
						if !matEqual(got, want) {
							t.Fatalf("VALUE DIVERGENCE: json=%#v binary=%#v", got, want)
						}
						if f, ok := want.(float32); ok {
							if nearest, _ := r.Float32(); f != nearest {
								t.Errorf("got %v, and the nearest float32 is %v", f, nearest)
							}
						}
						// Agreeing is not enough when the two paths agree by
						// sharing a helper. Strip setDecimalRat's guards and
						// binary and JSON accept in lockstep, so a
						// cross-wire comparison stays green while both
						// silently write +Inf. Every literal in the table is
						// finite, which makes an infinite result a value the
						// caller never supplied. The check is against the input
						// rather than against the sibling path.
						for _, v := range []struct {
							wire string
							val  any
						}{{"binary", want}, {"json", got}} {
							var f float64
							switch n := v.val.(type) {
							case float64:
								f = n
							case float32:
								f = float64(n)
							default:
								continue
							}
							if math.IsInf(f, 0) {
								t.Fatalf("%s decode of the finite decimal %s silently produced %v in a %s target",
									v.wire, mag.lit, f, tgt.name)
							}
						}
					})
				}
			}
		}
	}
}

// ---------- matrix_evolution_test.go ----------

// ---------------------------------------------------------------------------
// Evolution matrix: writer->reader schema changes across every promotion
// pair × composition context, per-kind field add (resolution default fill) /
// drop (the skip path, per kind) / reorder, union evolution (reorder,
// widening, two-pass exact-before-promotion, fail-fast narrowing), enum
// reader-defaults, and alias renames. We assert Resolve <-> CheckCompatibility
// agreement on every pair.
// ---------------------------------------------------------------------------

// resolveBoth asserts Resolve and CheckCompatibility agree on success.
func resolveBoth(t *testing.T, w, r *avro.Schema) (*avro.Schema, error) {
	t.Helper()
	res, rerr := avro.Resolve(w, r)
	cerr := avro.CheckCompatibility(w, r)
	if (rerr == nil) != (cerr == nil) {
		t.Fatalf("Resolve and CheckCompatibility disagree: resolve=%v compat=%v", rerr, cerr)
	}
	return res, rerr
}

func TestMatrix_PromotionPairsByContext(t *testing.T) {
	pairs := []struct {
		wKind, rKind string
		wVal, rVal   any
	}{
		{"int", "long", int32(-77), int64(-77)},
		{"int", "float", int32(123), float32(123)},
		{"int", "double", int32(-9), float64(-9)},
		{"long", "float", int64(1 << 10), float32(1 << 10)},
		{"long", "double", int64(-5), float64(-5)},
		{"float", "double", float32(1.5), float64(1.5)},
		{"string", "bytes", "sb", []byte("sb")},
		{"bytes", "string", []byte("bs"), "bs"},
	}
	for _, p := range pairs {
		for _, cx := range matCtxs() {
			if cx.skip != nil && (cx.skip(p.wKind) || cx.skip(p.rKind)) {
				continue
			}
			t.Run(fmt.Sprintf("%s→%s/%s", p.wKind, p.rKind, cx.label), func(t *testing.T) {
				uw, ur := &uniq{}, &uniq{}
				wSchema := cx.schema(fmt.Sprintf("%q", p.wKind), p.wKind, uw)
				rSchema := cx.schema(fmt.Sprintf("%q", p.rKind), p.rKind, ur)
				w := avro.MustParse(wSchema)
				r := avro.MustParse(rSchema)
				res, err := resolveBoth(t, w, r)
				if err != nil {
					t.Fatalf("Resolve: %v\nw: %s\nr: %s", err, wSchema, rSchema)
				}
				wire, err := w.AppendEncode(nil, cx.wrap(p.wVal))
				if err != nil {
					t.Fatalf("writer encode: %v", err)
				}
				var got any
				if _, err := res.Decode(wire, &got); err != nil {
					t.Fatalf("resolved decode: %v", err)
				}
				wantWire, err := r.AppendEncode(nil, cx.wrap(p.rVal))
				if err != nil {
					t.Fatalf("reader encode: %v", err)
				}
				gotWire, err := r.AppendEncode(nil, got)
				if err != nil || !bytes.Equal(gotWire, wantWire) {
					t.Fatalf("promoted tree wire differs: err=%v\n got=%x\nwant=%x\nvalue: %#v", err, gotWire, wantWire, got)
				}
			})
		}
	}
}

// Field drop per kind: the writer carries a field of every kind that the
// reader lacks. The resolved decode must skip it (exercising every skipfn)
// and preserve the surrounding fields. Also nested inside an array.
func TestMatrix_FieldDropPerKind(t *testing.T) {
	kinds := []struct {
		label  string
		schema string
		value  any
	}{
		{"null", `"null"`, nil},
		{"boolean", `"boolean"`, true},
		{"int", `"int"`, int32(7)},
		{"long", `"long"`, int64(1 << 60)},
		{"float", `"float"`, float32(1.5)},
		{"double", `"double"`, 2.25},
		{"string", `"string"`, "drop"},
		{"bytes", `"bytes"`, []byte{1, 2}},
		{"enum", `{"type":"enum","name":"SKE","symbols":["A","B"]}`, "B"},
		{"fixed2", `{"type":"fixed","name":"SKF","size":2}`, []byte{3, 4}},
		{"fixed0", `{"type":"fixed","name":"SKF0","size":0}`, []byte{}},
		{"array", `{"type":"array","items":"int"}`, []any{int32(1), int32(2)}},
		{"array-empty", `{"type":"array","items":"int"}`, []any{}},
		{"map", `{"type":"map","values":"string"}`, map[string]any{"k": "v"}},
		{"record", `{"type":"record","name":"SKR","fields":[{"name":"i","type":"int"},{"name":"s","type":"string"}]}`,
			map[string]any{"i": int32(9), "s": "x"}},
		{"nullunion", `["null","int"]`, int32(5)},
		{"nullunion-nil", `["null","int"]`, nil},
		{"multibranch", `["null","boolean","int","string"]`, "u"},
		{"logical-ts", `{"type":"long","logicalType":"timestamp-millis"}`, int64(1717243496789)},
		{"decimal", `{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}`, []byte{0x30, 0x39}},
		{"recursive", `{"type":"record","name":"SKN","fields":[{"name":"v","type":"int"},{"name":"next","type":["null","SKN"],"default":null}]}`,
			map[string]any{"v": int32(1), "next": map[string]any{"v": int32(2), "next": nil}}},
	}
	for _, k := range kinds {
		wSchema := fmt.Sprintf(`{"type":"record","name":"R","fields":[
			{"name":"pre","type":"string"},
			{"name":"dropme","type":%s},
			{"name":"post","type":"long"}]}`, k.schema)
		rSchema := `{"type":"record","name":"R","fields":[
			{"name":"pre","type":"string"},
			{"name":"post","type":"long"}]}`
		t.Run(k.label, func(t *testing.T) {
			w := avro.MustParse(wSchema)
			r := avro.MustParse(rSchema)
			res, err := resolveBoth(t, w, r)
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}
			wire, err := w.AppendEncode(nil, map[string]any{"pre": "p", "dropme": k.value, "post": int64(11)})
			if err != nil {
				t.Fatalf("writer encode: %v", err)
			}
			var got map[string]any
			if _, err := res.Decode(wire, &got); err != nil {
				t.Fatalf("resolved decode (skip %s): %v", k.label, err)
			}
			if got["pre"] != "p" || got["post"] != int64(11) || len(got) != 2 {
				t.Fatalf("surrounding fields corrupted by skip: %#v", got)
			}
		})
		// Same drop with the record as an array item (skip inside blocks).
		t.Run(k.label+"/in-array", func(t *testing.T) {
			w := avro.MustParse(fmt.Sprintf(`{"type":"array","items":%s}`, wSchema))
			r := avro.MustParse(fmt.Sprintf(`{"type":"array","items":%s}`, rSchema))
			res, err := resolveBoth(t, w, r)
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}
			item := map[string]any{"pre": "p", "dropme": k.value, "post": int64(3)}
			wire, err := w.AppendEncode(nil, []any{item, item})
			if err != nil {
				t.Fatalf("writer encode: %v", err)
			}
			var got []any
			if _, err := res.Decode(wire, &got); err != nil {
				t.Fatalf("resolved decode: %v", err)
			}
			if len(got) != 2 || got[1].(map[string]any)["post"] != int64(3) {
				t.Fatalf("array skip corrupted items: %#v", got)
			}
		})
	}
}

// Field add per kind: the reader declares a defaulted field the writer
// lacks. The resolution fill must agree with the reader's own JSON fill
// and re-encode onto the reader's auto-fill wire.
func TestMatrix_FieldAddPerKind(t *testing.T) {
	kinds := []struct {
		label      string
		fieldType  string
		defaultLit string
	}{
		{"boolean", `"boolean"`, `true`},
		{"int", `"int"`, `7`},
		{"long", `"long"`, `9007199254740993`},
		{"float", `"float"`, `1.5`},
		{"double", `"double"`, `-2.25`},
		{"string", `"string"`, `"d"`},
		{"bytes", `"bytes"`, `"\u00ff"`},
		{"bytes-empty", `"bytes"`, `""`},
		{"enum", `{"type":"enum","name":"ADE","symbols":["A","B"]}`, `"B"`},
		{"fixed1", `{"type":"fixed","name":"ADF","size":1}`, `"\u00ab"`},
		{"fixed0", `{"type":"fixed","name":"ADF0","size":0}`, `""`},
		{"date", `{"type":"int","logicalType":"date"}`, `19723`},
		{"timestamp", `{"type":"long","logicalType":"timestamp-millis"}`, `1717243496789`},
		{"nullunion", `["null","int"]`, `null`},
		{"union-int-first", `["int","string"]`, `42`},
		{"array", `{"type":"array","items":"int"}`, `[1,2]`},
		{"map", `{"type":"map","values":"string"}`, `{"k":"v"}`},
		{"record", `{"type":"record","name":"ADR","fields":[{"name":"i","type":"int"}]}`, `{"i":3}`},
		{"empty-record", `{"type":"record","name":"ADER","fields":[]}`, `{}`},
	}
	for _, k := range kinds {
		t.Run(k.label, func(t *testing.T) {
			wSchema := `{"type":"record","name":"R","fields":[{"name":"pre","type":"string"}]}`
			rSchema := fmt.Sprintf(`{"type":"record","name":"R","fields":[
				{"name":"pre","type":"string"},
				{"name":"f","type":%s,"default":%s}]}`, k.fieldType, k.defaultLit)
			w := avro.MustParse(wSchema)
			r := avro.MustParse(rSchema)
			res, err := resolveBoth(t, w, r)
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}
			wire, err := w.AppendEncode(nil, map[string]any{"pre": "p"})
			if err != nil {
				t.Fatalf("writer encode: %v", err)
			}
			var got any
			if _, err := res.Decode(wire, &got); err != nil {
				t.Fatalf("resolution default fill: %v", err)
			}
			// The reader's own JSON fill is the reference.
			var jfill map[string]any
			if err := r.DecodeJSON([]byte(`{"pre":"p"}`), &jfill); err != nil {
				t.Fatalf("reader JSON fill: %v", err)
			}
			if !matEqual(got, jfill) {
				t.Fatalf("resolution fill diverges from JSON fill:\n res=%#v\njson=%#v", got, jfill)
			}
			// And re-encodes onto the reader's auto-fill wire.
			wantWire, err := r.AppendEncode(nil, map[string]any{"pre": "p"})
			if err != nil {
				t.Fatalf("reader auto-fill encode: %v", err)
			}
			gotWire, err := r.AppendEncode(nil, got)
			if err != nil || !bytes.Equal(gotWire, wantWire) {
				t.Fatalf("filled tree wire differs: err=%v\n got=%x\nwant=%x", err, gotWire, wantWire)
			}
		})
	}
}

// Field reorder: same fields, different declaration order. Resolution maps
// by name; every value must land on the right reader field.
func TestMatrix_FieldReorder(t *testing.T) {
	w := avro.MustParse(`{"type":"record","name":"R","fields":[
		{"name":"a","type":"int"},
		{"name":"b","type":"string"},
		{"name":"c","type":"bytes"},
		{"name":"d","type":["null","long"],"default":null}]}`)
	r := avro.MustParse(`{"type":"record","name":"R","fields":[
		{"name":"d","type":["null","long"],"default":null},
		{"name":"c","type":"bytes"},
		{"name":"a","type":"int"},
		{"name":"b","type":"string"}]}`)
	res, err := resolveBoth(t, w, r)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	wire, err := w.AppendEncode(nil, map[string]any{
		"a": int32(1), "b": "two", "c": []byte{3}, "d": int64(4)})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	var got map[string]any
	avrotest.MustDecode(t, res, wire, &got)
	if got["a"] != int32(1) || got["b"] != "two" || !bytes.Equal(got["c"].([]byte), []byte{3}) || got["d"] != int64(4) {
		t.Fatalf("reordered fields mismatched: %#v", got)
	}
}

func TestMatrix_UnionEvolution(t *testing.T) {
	t.Run("branch-reorder", func(t *testing.T) {
		w := avro.MustParse(`["int","string"]`)
		r := avro.MustParse(`["string","int"]`)
		res, err := resolveBoth(t, w, r)
		if err != nil {
			t.Fatalf("Resolve: %v", err)
		}
		for _, v := range []any{int32(5), "s"} {
			wire, _ := w.AppendEncode(nil, v)
			var got any
			if _, err := res.Decode(wire, &got); err != nil {
				t.Fatalf("decode %v: %v", v, err)
			}
			if !matEqual(got, v) {
				t.Fatalf("reordered union value mismatch: %#v vs %#v", got, v)
			}
			// Re-encoding against the reader uses the reader's indices.
			wantWire, _ := r.AppendEncode(nil, v)
			gotWire, err := r.AppendEncode(nil, got)
			if err != nil || !bytes.Equal(gotWire, wantWire) {
				t.Fatalf("reader re-encode differs: err=%v got=%x want=%x", err, gotWire, wantWire)
			}
		}
	})
	t.Run("widening", func(t *testing.T) {
		w := avro.MustParse(`["int"]`)
		r := avro.MustParse(`["null","int","string"]`)
		res, err := resolveBoth(t, w, r)
		if err != nil {
			t.Fatalf("Resolve: %v", err)
		}
		wire, _ := w.AppendEncode(nil, int32(9))
		var got any
		if _, err := res.Decode(wire, &got); err != nil || got != int32(9) {
			t.Fatalf("widening decode: %v %#v", err, got)
		}
	})
	t.Run("narrowing-fails-fast", func(t *testing.T) {
		w := avro.MustParse(`["int","string"]`)
		r := avro.MustParse(`["int"]`)
		if _, err := resolveBoth(t, w, r); err == nil {
			t.Fatal("narrowing union must fail Resolve eagerly (documented fail-fast)")
		}
	})
	t.Run("two-pass-exact-beats-promotion", func(t *testing.T) {
		w := avro.MustParse(`"int"`)
		r := avro.MustParse(`["double","int"]`)
		res, err := resolveBoth(t, w, r)
		if err != nil {
			t.Fatalf("Resolve: %v", err)
		}
		wire, _ := w.AppendEncode(nil, int32(3))
		var got any
		avrotest.MustDecode(t, res, wire, &got)
		if _, ok := got.(int32); !ok {
			t.Fatalf("exact int branch must win over double promotion, got %T", got)
		}
	})
	t.Run("promotion-fallback-into-union", func(t *testing.T) {
		w := avro.MustParse(`"long"`)
		r := avro.MustParse(`["int","double"]`)
		res, err := resolveBoth(t, w, r)
		if err != nil {
			t.Fatalf("Resolve: %v", err)
		}
		wire, _ := w.AppendEncode(nil, int64(12))
		var got any
		avrotest.MustDecode(t, res, wire, &got)
		if _, ok := got.(float64); !ok {
			t.Fatalf("long should promote into the double branch, got %T", got)
		}
	})
}

func TestMatrix_EnumEvolutionByPosition(t *testing.T) {
	wEnum := `{"type":"enum","name":"EE","symbols":["A","B","C"]}`
	rEnum := `{"type":"enum","name":"EE","symbols":["A","B"],"default":"A"}`
	rEnumNoDefault := `{"type":"enum","name":"EE","symbols":["A","B"]}`
	positions := []struct {
		label string
		wrap  func(inner string) string
		val   func(sym string) any
		out   func(decoded any) any
	}{
		{"top", func(in string) string { return in },
			func(s string) any { return s }, func(d any) any { return d }},
		{"field", func(in string) string {
			return fmt.Sprintf(`{"type":"record","name":"ER","fields":[{"name":"e","type":%s}]}`, in)
		},
			func(s string) any { return map[string]any{"e": s} },
			func(d any) any { return d.(map[string]any)["e"] }},
		{"array", func(in string) string { return fmt.Sprintf(`{"type":"array","items":%s}`, in) },
			func(s string) any { return []any{s} },
			func(d any) any { return d.([]any)[0] }},
	}
	for _, pos := range positions {
		t.Run(pos.label, func(t *testing.T) {
			w := avro.MustParse(pos.wrap(wEnum))
			r := avro.MustParse(pos.wrap(rEnum))
			res, err := resolveBoth(t, w, r)
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}
			// Mapped symbol survives; unmapped symbol takes the reader default.
			for _, tc := range []struct{ in, want string }{{"B", "B"}, {"C", "A"}} {
				wire, _ := w.AppendEncode(nil, pos.val(tc.in))
				var got any
				if _, err := res.Decode(wire, &got); err != nil {
					t.Fatalf("decode %s: %v", tc.in, err)
				}
				if pos.out(got) != tc.want {
					t.Fatalf("symbol %s: got %v want %s", tc.in, pos.out(got), tc.want)
				}
			}
			// Without a reader default the unmappable symbol fails Resolve
			// eagerly (documented fail-fast).
			rn := avro.MustParse(pos.wrap(rEnumNoDefault))
			if _, err := resolveBoth(t, w, rn); err == nil {
				t.Fatal("unmappable enum symbol without default must fail Resolve")
			}
		})
	}
}

func TestMatrix_AliasEvolution(t *testing.T) {
	cases := []struct {
		label   string
		wSchema string
		rSchema string
		value   any
		want    any // reader-shaped decoded value (field-alias renames the field)
	}{
		{"type-alias",
			`{"type":"record","name":"Old","fields":[{"name":"a","type":"int"}]}`,
			`{"type":"record","name":"New","aliases":["Old"],"fields":[{"name":"a","type":"int"}]}`,
			map[string]any{"a": int32(1)}, map[string]any{"a": int32(1)}},
		{"type-alias-namespaced",
			`{"type":"record","name":"Old","namespace":"n1","fields":[{"name":"a","type":"int"}]}`,
			`{"type":"record","name":"New","namespace":"n2","aliases":["n1.Old"],"fields":[{"name":"a","type":"int"}]}`,
			map[string]any{"a": int32(2)}, map[string]any{"a": int32(2)}},
		{"field-alias",
			`{"type":"record","name":"R","fields":[{"name":"old","type":"string"}]}`,
			`{"type":"record","name":"R","fields":[{"name":"new","type":"string","aliases":["old"]}]}`,
			map[string]any{"old": "v"}, map[string]any{"new": "v"}},
		{"enum-alias",
			`{"type":"enum","name":"OldE","symbols":["A"]}`,
			`{"type":"enum","name":"NewE","aliases":["OldE"],"symbols":["A"]}`,
			"A", "A"},
		{"fixed-alias",
			`{"type":"fixed","name":"OldF","size":2}`,
			`{"type":"fixed","name":"NewF","aliases":["OldF"],"size":2}`,
			[]byte{7, 8}, []byte{7, 8}},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			w := avro.MustParse(c.wSchema)
			r := avro.MustParse(c.rSchema)
			res, err := resolveBoth(t, w, r)
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}
			wire, err := w.AppendEncode(nil, c.value)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			var got any
			if _, err := res.Decode(wire, &got); err != nil {
				t.Fatalf("aliased decode: %v", err)
			}
			// Not just no-error: the aliased value must land under the reader's
			// (renamed) shape. A resolution that decodes the wrong value without
			// erroring slips a no-error-only check.
			if !matEqual(got, c.want) {
				t.Fatalf("aliased value: got %#v want %#v", got, c.want)
			}
		})
		// The same alias pair nested in an array still resolves.
		t.Run(c.label+"/in-array", func(t *testing.T) {
			w := avro.MustParse(fmt.Sprintf(`{"type":"array","items":%s}`, c.wSchema))
			r := avro.MustParse(fmt.Sprintf(`{"type":"array","items":%s}`, c.rSchema))
			res, err := resolveBoth(t, w, r)
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}
			wire, err := w.AppendEncode(nil, []any{c.value})
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			var got any
			if _, err := res.Decode(wire, &got); err != nil {
				t.Fatalf("aliased decode: %v", err)
			}
			if !matEqual(got, []any{c.want}) {
				t.Fatalf("aliased array value: got %#v want %#v", got, []any{c.want})
			}
		})
	}
}

// Promotion pairs x typed reader targets: the resolved decode of a writer wire
// into a concrete Go target must agree with the natural decode into that same
// target, on verdict and value. The natural decode is the reader schema reading
// its own wire. The agreement holds across composition contexts (top level,
// record field, array element, null-union branch behind a pointer). The natural
// path is the independent oracle: the promotion arms delegate to the same
// target dispatchers. A promotion arm that hand-rolls its own target handling,
// or a resolution that drops the reader's logical wrapper, drifts observably
// here. Reject cells pin verdict parity too, and the logical-reader rows store
// a promoted value into every type its logical type takes.
func TestMatrix_PromotionTypedTargets(t *testing.T) {
	type row struct {
		name    string
		wSchema string
		rSchema string
		wVal    any // encoded against wSchema -> the promoted wire
		rVal    any // encoded against rSchema -> the natural (oracle) wire
		targets []reflect.Type
	}
	var (
		anyT = reflect.TypeFor[any]()
		i32  = reflect.TypeFor[int32]()
		i64  = reflect.TypeFor[int64]()
		u64  = reflect.TypeFor[uint64]()
		f32  = reflect.TypeFor[float32]()
		f64  = reflect.TypeFor[float64]()
		str  = reflect.TypeFor[string]()
		bs   = reflect.TypeFor[[]byte]()
		b2   = reflect.TypeFor[[2]byte]()
		b16  = reflect.TypeFor[[16]byte]()
		tt   = reflect.TypeFor[time.Time]()
		td   = reflect.TypeFor[time.Duration]()
		rat  = reflect.TypeFor[big.Rat]()
	)
	const uuidStr = "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
	rows := []row{
		// The negative value makes the uint64 target a reject-parity cell on
		// both int->long and long->double; float64 stays exact (accept).
		{"int-to-long", `"int"`, `"long"`, int32(-77), int64(-77),
			[]reflect.Type{i64, i32, u64, f64, anyT}},
		{"int-to-float", `"int"`, `"float"`, int32(123), float32(123),
			[]reflect.Type{f32, f64, anyT}},
		{"int-to-double", `"int"`, `"double"`, int32(-9), float64(-9),
			[]reflect.Type{f64, f32, anyT}},
		{"long-to-float", `"long"`, `"float"`, int64(1 << 10), float32(1 << 10),
			[]reflect.Type{f32, f64, anyT}},
		{"long-to-double", `"long"`, `"double"`, int64(-5), float64(-5),
			[]reflect.Type{f64, u64, anyT}},
		{"float-to-double", `"float"`, `"double"`, float32(1.5), float64(1.5),
			[]reflect.Type{f64, f32, anyT}},
		{"string-to-bytes", `"string"`, `"bytes"`, "sb", []byte("sb"),
			[]reflect.Type{bs, b2, str, anyT}},
		{"bytes-to-string", `"bytes"`, `"string"`, []byte("bs"), "bs",
			[]reflect.Type{str, bs, anyT}},
		// Logical readers: we read the writer's wire and store the value with
		// the reader's logical type.
		{"int-to-long-timestamp-millis", `"int"`, `{"type":"long","logicalType":"timestamp-millis"}`,
			int32(86400001), time.UnixMilli(86400001).UTC(),
			[]reflect.Type{tt, i64, anyT}},
		{"int-to-long-time-micros", `"int"`, `{"type":"long","logicalType":"time-micros"}`,
			int32(5_000_000), 5 * time.Second,
			[]reflect.Type{td, i64, anyT}},
		// The writer string's raw bytes 0x41 0x42 are the reader's unscaled
		// two's-complement payload: 16706 at scale 2 = 167.06.
		{"string-to-bytes-decimal", `"string"`, `{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}`,
			"AB", big.NewRat(16706, 100),
			[]reflect.Type{rat, bs, anyT}},
		{"bytes-to-string-uuid", `"bytes"`, `{"type":"string","logicalType":"uuid"}`,
			[]byte(uuidStr), uuidStr,
			[]reflect.Type{str, b16, bs, anyT}},
		// UUID-invalid payload: the [16]byte target must reject on both the
		// promoted and natural paths (parseUUID), while string accepts.
		{"bytes-to-string-uuid-invalid", `"bytes"`, `{"type":"string","logicalType":"uuid"}`,
			[]byte("definitely-not-a-uuid-but-36-chars-x"), "definitely-not-a-uuid-but-36-chars-x",
			[]reflect.Type{str, b16, anyT}},
	}

	type ctx struct {
		label  string
		schema func(inner string) string
		wrap   func(v any) any
		target func(elem reflect.Type) reflect.Type
		unwrap func(target reflect.Value) reflect.Value // target is the *T decode destination
	}
	ctxs := []ctx{
		{
			label:  "top",
			schema: func(s string) string { return s },
			wrap:   func(v any) any { return v },
			target: func(e reflect.Type) reflect.Type { return e },
			unwrap: func(v reflect.Value) reflect.Value { return v.Elem() },
		},
		{
			label: "record-field",
			schema: func(s string) string {
				return fmt.Sprintf(`{"type":"record","name":"PTT","fields":[{"name":"f","type":%s}]}`, s)
			},
			wrap: func(v any) any { return map[string]any{"f": v} },
			target: func(e reflect.Type) reflect.Type {
				return reflect.StructOf([]reflect.StructField{{Name: "F", Type: e, Tag: `avro:"f"`}})
			},
			unwrap: func(v reflect.Value) reflect.Value { return v.Elem().Field(0) },
		},
		{
			label:  "array-elem",
			schema: func(s string) string { return fmt.Sprintf(`{"type":"array","items":%s}`, s) },
			wrap:   func(v any) any { return []any{v} },
			target: func(e reflect.Type) reflect.Type { return reflect.SliceOf(e) },
			unwrap: func(v reflect.Value) reflect.Value { return v.Elem().Index(0) },
		},
		{
			label:  "null-union",
			schema: func(s string) string { return fmt.Sprintf(`["null",%s]`, s) },
			wrap:   func(v any) any { return v },
			target: func(e reflect.Type) reflect.Type { return reflect.PointerTo(e) },
			unwrap: func(v reflect.Value) reflect.Value { return v.Elem().Elem() },
		},
	}

	for _, rw := range rows {
		for _, cx := range ctxs {
			t.Run(rw.name+"/"+cx.label, func(t *testing.T) {
				w := avro.MustParse(cx.schema(rw.wSchema))
				r := avro.MustParse(cx.schema(rw.rSchema))
				res, err := resolveBoth(t, w, r)
				if err != nil {
					t.Fatalf("Resolve: %v", err)
				}
				promotedWire, err := w.AppendEncode(nil, cx.wrap(rw.wVal))
				if err != nil {
					t.Fatalf("writer encode: %v", err)
				}
				naturalWire, err := r.AppendEncode(nil, cx.wrap(rw.rVal))
				if err != nil {
					t.Fatalf("reader encode: %v", err)
				}
				for _, elem := range rw.targets {
					tgtType := cx.target(elem)
					promoted := reflect.New(tgtType)
					natural := reflect.New(tgtType)
					_, perr := res.Decode(promotedWire, promoted.Interface())
					_, nerr := r.Decode(naturalWire, natural.Interface())
					if (perr == nil) != (nerr == nil) {
						t.Fatalf("target %v: verdict divergence: promoted err=%v, natural err=%v",
							elem, perr, nerr)
					}
					if perr != nil {
						continue
					}
					pv := cx.unwrap(promoted)
					nv := cx.unwrap(natural)
					if !reflect.DeepEqual(pv.Interface(), nv.Interface()) {
						t.Fatalf("target %v: value divergence: promoted %#v, natural %#v",
							elem, pv.Interface(), nv.Interface())
					}
				}
			})
		}
	}
}

// ---------- matrix_extensions_test.go ----------

// ---------------------------------------------------------------------------
// Extension axes: lenient encode-input forms, metadata preservation through
// the rebuild, lax-name schemas, and nil-equivalent encode shapes across union
// arities. Every accepted Go form of a value must produce the identical wire,
// and doc/aliases/props must survive Root().Schema().
// ---------------------------------------------------------------------------

// Every accepted input form for the same logical value must produce
// byte-identical wires, in every position.
func TestMatrix_LenientInputForms(t *testing.T) {
	cases := []struct {
		label  string
		schema string
		forms  []any
	}{
		{"int", `"int"`, []any{int32(42), int64(42), int16(42), uint8(42), int(42), float64(42), json.Number("42")}},
		{"long", `"long"`, []any{int64(42), int32(42), int(42), uint32(42), float64(42), json.Number("42")}},
		{"float", `"float"`, []any{float32(1.5), float64(1.5), json.Number("1.5")}},
		{"double", `"double"`, []any{float64(1.5), float32(1.5), json.Number("1.5")}},
		{"string", `"string"`, []any{"sv", []byte("sv")}},
		{"bytes", `"bytes"`, []any{[]byte("bv"), "bv"}},
		{"fixed", `{"type":"fixed","name":"LF","size":2}`, []any{[]byte{0x61, 0x62}, "ab", [2]byte{0x61, 0x62}}},
		{"enum-symbol-or-ordinal", `{"type":"enum","name":"LE","symbols":["A","B","C"]}`, []any{"C", 2, uint8(2), int64(2)}},
		{"timestamp-forms", `{"type":"long","logicalType":"timestamp-millis"}`,
			[]any{time.UnixMilli(1717243496789).UTC(), int64(1717243496789), json.Number("1717243496789")}},
		{"decimal-forms", `{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}`,
			[]any{big.NewRat(3, 2), float64(1.5), json.Number("1.5")}},
	}
	positions := []struct {
		label  string
		schema func(in string) string
		wrap   func(v any) any
	}{
		{"top", func(in string) string { return in }, func(v any) any { return v }},
		{"field", func(in string) string {
			return fmt.Sprintf(`{"type":"record","name":"LR","fields":[{"name":"f","type":%s}]}`, in)
		}, func(v any) any { return map[string]any{"f": v} }},
		{"array", func(in string) string { return fmt.Sprintf(`{"type":"array","items":%s}`, in) },
			func(v any) any { return []any{v} }},
	}
	for _, c := range cases {
		for _, pos := range positions {
			t.Run(c.label+"/"+pos.label, func(t *testing.T) {
				s := avro.MustParse(pos.schema(c.schema))
				var want []byte
				for i, form := range c.forms {
					got, err := s.AppendEncode(nil, pos.wrap(form))
					if err != nil {
						t.Fatalf("form %d (%T): %v", i, form, err)
					}
					if i == 0 {
						want = got
						continue
					}
					if !bytes.Equal(got, want) {
						t.Fatalf("form %d (%T) wire differs:\n got=%x\nwant=%x", i, form, got, want)
					}
				}
				// JSON wires agree across forms too.
				var wantJ []byte
				for i, form := range c.forms {
					got, err := s.AppendEncodeJSON(nil, pos.wrap(form))
					if err != nil {
						t.Fatalf("json form %d (%T): %v", i, form, err)
					}
					if i == 0 {
						wantJ = got
						continue
					}
					if !bytes.Equal(got, wantJ) {
						t.Fatalf("json form %d (%T) differs:\n got=%s\nwant=%s", i, form, got, wantJ)
					}
				}
			})
		}
	}
}

// Doc strings, aliases, and custom properties survive the metadata rebuild.
// We check the type level, the field level, and named branch types.
func TestMatrix_MetadataPreservedThroughRebuild(t *testing.T) {
	schema := `{"type":"record","name":"R","namespace":"meta.ns","doc":"record doc",
		"aliases":["OldR","other.AliasedR"],"custom.top":"tv",
		"fields":[
			{"name":"f","type":"int","doc":"field doc","aliases":["oldf"],"order":"descending","custom.fld":7,"default":3},
			{"name":"e","type":{"type":"enum","name":"E","doc":"enum doc","symbols":["A","B"],"default":"B","custom.enum":true}},
			{"name":"x","type":{"type":"fixed","name":"F","size":2,"custom.fixed":"fv"}}]}`
	s := avro.MustParse(schema)
	check := func(t *testing.T, root avro.SchemaNode, tag string) {
		t.Helper()
		if root.Doc != "record doc" || root.Namespace != "meta.ns" {
			t.Fatalf("%s: doc/ns lost: %q %q", tag, root.Doc, root.Namespace)
		}
		if len(root.Aliases) != 2 {
			t.Fatalf("%s: aliases lost: %v", tag, root.Aliases)
		}
		if root.Props["custom.top"] != "tv" {
			t.Fatalf("%s: type prop lost: %v", tag, root.Props)
		}
		f := root.Fields[0]
		if f.Doc != "field doc" || len(f.Aliases) != 1 || f.Order != "descending" {
			t.Fatalf("%s: field metadata lost: %+v", tag, f)
		}
		if f.Props["custom.fld"] != int64(7) {
			t.Fatalf("%s: field prop lost or retyped: %#v", tag, f.Props["custom.fld"])
		}
		if f.Default != int32(3) || !f.HasDefault {
			t.Fatalf("%s: default lost: %#v", tag, f.Default)
		}
		e := root.Fields[1].Type
		if e.Doc != "enum doc" || e.Props["custom.enum"] != true {
			t.Fatalf("%s: enum metadata lost: %+v", tag, e)
		}
		x := root.Fields[2].Type
		if x.Props["custom.fixed"] != "fv" {
			t.Fatalf("%s: fixed prop lost: %+v", tag, x)
		}
	}
	root := s.Root()
	check(t, *root, "first Root()")
	rebuilt, err := root.Schema()
	if err != nil {
		t.Fatalf("Root().Schema(): %v", err)
	}
	check(t, *rebuilt.Root(), "rebuilt Root()")
	// Second-generation rebuild is stable too.
	rb2root := rebuilt.Root()
	rebuilt2, err := rb2root.Schema()
	if err != nil {
		t.Fatalf("second rebuild: %v", err)
	}
	check(t, *rebuilt2.Root(), "second rebuilt Root()")
}

// laxNameSamples is the character axis of the lax-name nets. It was a
// hand-picked sample of six spellings whose characters reach three of the
// canonical escaper's seven short-form arms. Backspace and formfeed, spelled
// \b and \f, were emitted by no net at all. A name is the only carrier that can
// hold them, and only under a permissive lax-name checker, so nothing else in
// the suite could reach them either. TestMatrix_CanonicalStringEscapeSweep
// sweeps the arms exhaustively; this list stays a sample, but one picked to hit
// every arm.
var laxNameSamples = []string{
	"with space", "tab\tname", `back\slash`, `qu"ote`, "uni🎉code", "1starts-digit",
	"bs\bname", "ff\fname", "nl\nname", "cr\rname", "ctl\x01name", "del\x7fname",
}

// Lax-name schemas: the wire paths work, and the names survive Canonical(),
// escaped correctly, and the metadata rebuild.
func TestMatrix_LaxNames(t *testing.T) {
	lax := avro.WithLaxNames(nil)
	for _, name := range laxNameSamples {
		t.Run(name, func(t *testing.T) {
			nameJSON, _ := json.Marshal(name)
			schema := fmt.Sprintf(`{"type":"record","name":%s,"fields":[
				{"name":"f","type":{"type":"enum","name":%s,"symbols":["A"]}}]}`,
				nameJSON, string(mustJSON(name+"E")))
			s, err := avro.Parse(schema, lax)
			if err != nil {
				t.Fatalf("lax Parse: %v", err)
			}
			vin := map[string]any{"f": "A"}
			w1, err := s.AppendEncode(nil, vin)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			var a1 any
			if _, err := s.Decode(w1, &a1); err != nil || !matEqual(a1, vin) {
				t.Fatalf("decode: %v %#v", err, a1)
			}
			j1, err := s.AppendEncodeJSON(nil, a1)
			if err != nil {
				t.Fatalf("encodeJSON: %v", err)
			}
			var aj any
			if err := s.DecodeJSON(j1, &aj); err != nil || !matEqual(aj, a1) {
				t.Fatalf("decodeJSON: %v", err)
			}
			// Canonical() must stay valid JSON with the name escaped.
			canon := s.Canonical()
			var any1 any
			if err := json.Unmarshal(canon, &any1); err != nil {
				t.Fatalf("canonical not valid JSON: %v\n%s", err, canon)
			}
			// The metadata rebuild must accept the same SchemaOpts the
			// original Parse needed. We rebuild a lax-named schema by
			// passing WithLaxNames through Schema().
			root := s.Root()
			rebuilt, err := root.Schema(lax)
			if err != nil {
				t.Fatalf("Root().Schema(lax): %v", err)
			}
			w2, err := rebuilt.AppendEncode(nil, vin)
			if err != nil || !bytes.Equal(w2, w1) {
				t.Fatalf("rebuilt lax schema wire differs: err=%v\n w1=%x\n w2=%x", err, w1, w2)
			}
		})
	}
	// A leading dot puts a name in the null namespace, beside a namespace
	// attribute too, so the record's children are in the null namespace, and
	// ".x" and "x" are one fullname. A nil fn refuses the empty namespace
	// before the dot, so these take a fn that accepts every name.
	t.Run("leading-dot", func(t *testing.T) {
		lax := avro.WithLaxNames(func(string) error { return nil })
		s, err := avro.Parse(`{"type":"record","name":".x","namespace":"foo","fields":[{"name":"f","type":{"type":"fixed","name":"Y","size":1}},{"name":"g","type":"Y"}]}`, lax)
		if err != nil {
			t.Fatal(err)
		}
		if ns := s.Root().Fields[0].Type.Namespace; ns != "" {
			t.Errorf("the fixed inside .x has namespace %q, want none", ns)
		}
		n := &avro.SchemaNode{Type: "record", Name: "R", Fields: []avro.SchemaField{
			{Name: "f", Type: avro.SchemaNode{Type: "fixed", Name: ".x", Size: 1}},
			{Name: "g", Type: avro.SchemaNode{Type: "fixed", Name: "x", Size: 1}},
		}}
		if _, err := n.Schema(lax); err != nil {
			t.Errorf("two copies of x, one written .x: %v", err)
		}
	})
}

// javaAcceptsName is Java's UTF_VALIDATOR, written as Java runs it: over the
// name's UTF-16 chars, where each half of a surrogate pair is neither a letter
// nor a digit.
func javaAcceptsName(name string) bool {
	units := utf16.Encode([]rune(name))
	if len(units) == 0 {
		return false
	}
	for i, u := range units {
		c := rune(u)
		if !(c == '_' || unicode.IsLetter(c) || i > 0 && unicode.IsDigit(c)) {
			return false
		}
	}
	return true
}

// TestMatrix_JavaNaming holds avro.JavaNaming to Java's verdicts on a table
// of names, then checks a sample of names in every position Parse validates
// a name, under WithLaxNames(avro.JavaNaming).
func TestMatrix_JavaNaming(t *testing.T) {
	for _, c := range []struct {
		name string
		java bool
	}{
		{"a", true},
		{"_a", true},
		{"a1", true},
		{"1a", false},
		{"\u00e9", true},  // a non-ASCII letter
		{"\u0663", false}, // an Arabic-Indic digit cannot lead
		{"a\u0663", true}, // but can follow
		{"a-b", false},
		{"\U0001d400", false}, // a letter outside the BMP is two surrogates
		{"", false},
	} {
		if got := avro.JavaNaming(c.name) == nil; got != c.java {
			t.Errorf("JavaNaming(%+q) accepts %v, Java accepts %v", c.name, got, c.java)
		}
	}

	names := []string{
		"a", "_", "A1", "_9", "", "1a", "a-b", "a b", "é", "名前", "a٣", "٣a",
		"ǅx", "ʰ", "á", "Ⅻ", "\U0001d400", "a\U0001d400", "a�",
	}
	positions := []struct {
		name   string
		schema func(c string) string
	}{
		{"record name", func(c string) string { return `{"type":"record","name":` + c + `,"fields":[]}` }},
		{"field name", func(c string) string {
			return `{"type":"record","name":"R","fields":[{"name":` + c + `,"type":"int"}]}`
		}},
		{"enum name", func(c string) string { return `{"type":"enum","name":` + c + `,"symbols":["A"]}` }},
		{"enum symbol", func(c string) string { return `{"type":"enum","name":"E","symbols":[` + c + `]}` }},
		{"fixed name", func(c string) string { return `{"type":"fixed","name":` + c + `,"size":1}` }},
		{"namespace component", func(c string) string {
			return `{"type":"record","name":"R","namespace":"ns.` + c[1:len(c)-1] + `","fields":[]}`
		}},
		{"fullname namespace part", func(c string) string {
			return `{"type":"record","name":"` + c[1:len(c)-1] + `.R","fields":[]}`
		}},
		{"fullname name part", func(c string) string {
			return `{"type":"record","name":"ns.` + c[1:len(c)-1] + `","fields":[]}`
		}},
		{"nested record name", func(c string) string {
			return `{"type":"record","name":"R","fields":[{"name":"f","type":{"type":"record","name":` + c + `,"fields":[]}}]}`
		}},
		{"recursive record name", func(c string) string {
			return `{"type":"record","name":` + c + `,"fields":[{"name":"next","type":["null",` + c + `]}]}`
		}},
		{"union branch record name", func(c string) string {
			return `["null",{"type":"record","name":` + c + `,"fields":[]}]`
		}},
	}
	for _, p := range positions {
		for _, name := range names {
			if name == "" && p.name == "fullname namespace part" {
				// Java reads ".R" as R in the null namespace, and Parse
				// rejects ".R" under any validator.
				continue
			}
			c := string(mustJSON(name))
			_, err := avro.Parse(p.schema(c), avro.WithLaxNames(avro.JavaNaming))
			if want := javaAcceptsName(name); (err == nil) != want {
				t.Errorf("%s %+q: Parse error %v, Java accepts %v", p.name, name, err, want)
			}
		}
	}
}

// canonShortForms are the seven characters the canonical form spells with a
// two-character escape rather than the six-character \u00xx. Every other
// character below 0x20 takes the long form. Everything at 0x20 and above rides
// raw, including the solidus, which is legal to escape and which the reference
// leaves alone. This is the reference spelling, the strings the fingerprint is
// computed over. We write it out so a cell asserts the form rather than merely
// that some escape was chosen. Two spellings of one character are both valid
// JSON and decode alike but hash differently, so a round-trip check alone
// cannot see a divergence from the reference.
var canonShortForms = map[byte]string{
	'"':  `\"`,
	'\\': `\\`,
	0x08: `\b`,
	0x0c: `\f`,
	'\n': `\n`,
	'\r': `\r`,
	'\t': `\t`,
}

// TestMatrix_CanonicalStringEscapeSweep sweeps the canonical string escaper
// over every byte it can be handed in a name. We do not settle for the
// characters a sample happened to contain. The escaper is a switch with seven
// short-form arms and a \u00xx default, and the lax-name sample historically
// reached three. The two no net reached at all were backspace and formfeed,
// whose short forms exist precisely because the reference emits them that way.
//
// We run two independent checks per character, because either alone is blind.
// The canonical bytes must decode back to the exact original string
// (form-agnostic, catching a mangled escape). The escape must also be the
// reference spelling, catching a valid-but-divergent form which round-trips
// perfectly and still changes the fingerprint. Both canonical string carriers
// are swept, a name and an enum symbol taking different routes into the
// emitter.
func TestMatrix_CanonicalStringEscapeSweep(t *testing.T) {
	t.Parallel()
	lax := avro.WithLaxNames(func(string) error { return nil })

	// want is the reference spelling of one character inside a canonical
	// string. It gives a short form where the reference defines one, the
	// six-character escape for every other C0 control, and the raw
	// character otherwise.
	want := func(b byte) string {
		if s, ok := canonShortForms[b]; ok {
			return s
		}
		if b < 0x20 {
			const hex = "0123456789abcdef"
			return `\u00` + string([]byte{hex[b>>4], hex[b&0xf]})
		}
		return string([]byte{b})
	}

	carriers := []struct {
		name string
		// build wraps the payload string into a schema; read pulls the
		// same string back out of the parsed schema.
		build func(payload string) string
		read  func(s *avro.Schema) string
	}{
		{
			"record-name",
			func(p string) string {
				return `{"type":"record","name":` + string(mustJSON(p)) + `,"fields":[]}`
			},
			func(s *avro.Schema) string { return s.Root().Name },
		},
		{
			"enum-symbol",
			func(p string) string {
				return `{"type":"enum","name":"E","symbols":[` + string(mustJSON(p)) + `]}`
			},
			func(s *avro.Schema) string { return s.Root().Symbols[0] },
		},
	}

	// Liveness floor. Every character below is generated, which says nothing
	// about whether it was exercised. A carrier that started rejecting
	// control characters would skip its way to a green sweep. We therefore
	// increment these counters inside the cell, only once the assertion has
	// actually been made against the emitted bytes. The subtests are
	// sequential (no t.Parallel below), so the counts are exact.
	shortFormHits := map[byte]int{}
	longFormHits := 0

	for _, c := range carriers {
		for b := range 0x80 {
			payload := "a" + string([]byte{byte(b)}) + "z"
			t.Run(fmt.Sprintf("%s/%#02x", c.name, b), func(t *testing.T) {
				s, err := avro.Parse(c.build(payload), lax)
				if err != nil {
					t.Skipf("carrier rejects %#02x even under a permissive lax checker: %v", b, err)
				}
				if got := c.read(s); got != payload {
					t.Fatalf("parse did not preserve the payload: %q, want %q", got, payload)
				}
				canon := s.Canonical()
				if !json.Valid(canon) {
					t.Fatalf("canonical is not valid JSON: %q", canon)
				}
				// Form-agnostic: whatever escape was chosen must decode
				// back to the character we put in.
				var back any
				if err := json.Unmarshal(canon, &back); err != nil {
					t.Fatalf("canonical does not decode: %v (%q)", err, canon)
				}
				if !bytes.Contains(canon, []byte(`a`+want(byte(b))+`z`)) {
					t.Fatalf("canonical spells %#02x as something other than the reference form %q:\n  %q", b, want(byte(b)), canon)
				}
				if _, short := canonShortForms[byte(b)]; short {
					shortFormHits[byte(b)]++
				} else if b < 0x20 {
					longFormHits++
				}
			})
		}
	}

	// All seven short-form arms must have been asserted against real emitted
	// bytes: the five C0 controls with two-character escapes, plus quote and
	// backslash. Otherwise the sweep has narrowed back toward the sample it
	// replaced.
	for b := range canonShortForms {
		if shortFormHits[b] == 0 {
			t.Errorf("short-form arm %#02x was never asserted; the escaper's %q arm is unexercised again", b, canonShortForms[b])
		}
	}
	if len(canonShortForms) != 7 {
		t.Errorf("the reference table names %d short forms, not 7; a change to it is a change to the fingerprint and needs its own ruling", len(canonShortForms))
	}
	// 32 C0 controls minus the 5 with short forms, across both carriers.
	if want := (32 - 5) * len(carriers); longFormHits != want {
		t.Errorf("%d characters took the \\u00xx default, want %d; the sweep is no longer covering the C0 range on every carrier", longFormHits, want)
	}
	t.Logf("canonical escape sweep: %d short-form arms asserted, %d long-form characters", len(shortFormHits), longFormHits)
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

// Nil-equivalent encode shapes: a typed nil pointer, an interface-wrapped
// nil pointer, and a non-nil pointer to a nil pointer. All three route to the
// null branch, on both wires, across union arities and positions.
func TestMatrix_NilShapesAcrossUnions(t *testing.T) {
	var nilPtr *int32
	shapes := []struct {
		label string
		value any
	}{
		{"nil", nil},
		{"typed-nil-ptr", nilPtr},
		{"iface-nil-ptr", any(nilPtr)},
		{"ptr-to-nil-ptr", &nilPtr},
		{"nil-byte-slice", []byte(nil)},
		{"nil-map", map[string]any(nil)},
		{"nil-any-slice", []any(nil)},
	}
	unions := []struct {
		label   string
		schema  string
		nullIdx int32
	}{
		{"null-first-2", `["null","int"]`, 0},
		{"null-second-2", `["int","null"]`, 1},
		{"null-first-3", `["null","int","string"]`, 0},
		{"null-mid-3", `["int","null","string"]`, 1},
	}
	for _, un := range unions {
		s := avro.MustParse(un.schema)
		wantWire, err := s.AppendEncode(nil, nil)
		if err != nil {
			t.Fatalf("%s: encode nil: %v", un.label, err)
		}
		wantJSON, err := s.AppendEncodeJSON(nil, nil)
		if err != nil {
			t.Fatalf("%s: encodeJSON nil: %v", un.label, err)
		}
		for _, sh := range shapes {
			t.Run(un.label+"/"+sh.label, func(t *testing.T) {
				got := avrotest.MustAppendEncode(t, s, nil, sh.value)
				if !bytes.Equal(got, wantWire) {
					t.Fatalf("binary nil-shape diverges: got=%x want=%x", got, wantWire)
				}
				gotJ := avrotest.MustAppendEncodeJSON(t, s, nil, sh.value)
				if !bytes.Equal(gotJ, wantJSON) {
					t.Fatalf("JSON nil-shape diverges: got=%s want=%s", gotJ, wantJSON)
				}
			})
		}
		// The same shapes inside a record field and array items.
		fs := avro.MustParse(fmt.Sprintf(`{"type":"record","name":"NR","fields":[{"name":"u","type":%s}]}`, un.schema))
		fWant, _ := fs.AppendEncode(nil, map[string]any{"u": nil})
		for _, sh := range shapes {
			t.Run(un.label+"/field/"+sh.label, func(t *testing.T) {
				got := avrotest.MustAppendEncode(t, fs, nil, map[string]any{"u": sh.value})
				if !bytes.Equal(got, fWant) {
					t.Fatalf("field nil-shape diverges: got=%x want=%x", got, fWant)
				}
			})
		}
	}
}

// ---------- matrix_feature_walker_test.go ----------

// The schema-feature x walker parity net.
//
// The library has one wire parser and many parallel schema consumers
// ("walkers"): String()'s re-parse, Canonical() and fingerprints, the Root()
// metadata tree and its Schema() rebuild, and the SchemaCache self-containment
// walkers. The rest are schema resolution, resolved DecodeJSON,
// CheckCompatibility, and single-object encoding. Every schema feature the wire
// parser understands must mean the same thing to every walker. Historically
// each feature x walker intersection that no test crossed drifted
// independently: a walker gates on its own re-derivation of the parser's rule,
// and covers a subset of the feature's reach.
//
// Structure: a table of feature rows x a table of walker drivers, run as the
// full cross product. Each row carries a schema spelled with the feature and
// its vanilla ("twin") spelling of the same logical schema, plus fragments for
// the cache directions and a resolve-compatible variant. The invariant in every
// cell is parity with the wire parser and the vanilla twin. We keep no
// hardcoded expectation, so rows stay cheap to add. Adding a feature is adding
// a row.
//
// Seeded families: the flat (goavro field-format) lift across all six kinds
// plus composition and the namespace-decoy trap; lax names; the three
// field-level logicalType lift shapes; case-variant reserved keys; wrapped and
// forward references (diamond + recursive); aliases-any-string; degenerate
// cardinalities; duplicate-key last-wins; implicit null defaults. Drivers skip
// explicitly, with the reason at the row or driver, where a row has no
// structural position for them. A nil sample marks a parseable-but-unusable
// kind.
//
// One walker family lives outside the row/driver shape, because its feature
// deliberately breaks twin parity on the as-written surfaces. That feature is
// stray structural keys, a reserved container key on a kind that does not bind
// it, inert to the parser and surfaced as-written by the metadata walker. Its
// nets are TestMatrix_CacheStrayStructuralKey,
// TestMatrix_CacheStrayRebuildSurface, TestMatrix_StrayBodyShapeRouting, and
// TestMatrix_SchemaForStrayStructuralKey. For simultaneous case-variant
// duplicate spellings of one reserved key, the net is
// TestMatrix_ReservedKeyDuplicateSpellings plus its field-level and
// cache-splice twins; that is the axis the single-spelling rows here never
// cross. A new walker of either tree
// representation (FIX.md item 3's checklist), owes cells there, not a row here.
type featureWalkerRow struct {
	name string

	// feature and twin spell the same logical schema with and without the
	// feature. Both parse standalone (with opts). sample is a value both
	// spellings Encode.
	feature, twin string
	opts          []avro.SchemaOpt
	sample        map[string]any

	// resolveAgainst, when non-empty, is a vanilla-spelled schema that is
	// resolve-compatible with feature/twin in both directions (fields
	// added only with defaults) but canonically different. Resolve's
	// identical-canonical fast path therefore cannot short-circuit, and
	// resolution actually recurses the feature's subtree. resolveSample is
	// a value resolveAgainst Encodes.
	resolveAgainst string
	resolveSample  map[string]any

	// Cache cross-parse reference direction: refDefs are registered first,
	// in a fresh cache per spelling. refFeature/refTwin then hold a
	// reference to a cached name inside the feature's subtree position, and
	// refSample encodes against them. Empty refFeature marks a feature
	// with no reference-bearing subtree (flat enum/fixed carry none).
	refDefs             []string
	refFeature, refTwin string
	refSample           map[string]any

	// Cache definition direction: defFeature defines a named type inside
	// the feature's subtree position, and defTwin is its vanilla twin.
	// defFollow, parsed next in the same cache, references that type and
	// must splice its definition. defFollowSample encodes against it.
	defFeature, defTwin string
	defFollow           string
	defFollowSample     map[string]any
}

const (
	fwElemDef      = `{"type":"record","name":"ns.Elem","fields":[{"name":"x","type":"int"}]}`
	fwDecoyElemDef = `{"type":"record","name":"decoy.Elem","fields":[{"name":"y","type":"long"}]}`
)

var featureWalkerRows = []featureWalkerRow{
	{
		name:    "flat-record",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"rec","type":"record","fields":[{"name":"x","type":"int"}]}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"rec","type":{"type":"record","name":"rec","fields":[{"name":"x","type":"int"}]}}]}`,
		sample:  map[string]any{"rec": map[string]any{"x": int32(7)}},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"rec","type":{"type":"record","name":"rec","fields":[{"name":"x","type":"int"},{"name":"pad","type":"int","default":5}]}}]}`,
		resolveSample:  map[string]any{"rec": map[string]any{"x": int32(7), "pad": int32(5)}},

		refDefs:    []string{fwElemDef},
		refFeature: `{"type":"record","name":"ns.Top","fields":[{"name":"rec","type":"record","fields":[{"name":"e","type":"Elem"}]}]}`,
		refTwin:    `{"type":"record","name":"ns.Top","fields":[{"name":"rec","type":{"type":"record","name":"rec","fields":[{"name":"e","type":"Elem"}]}}]}`,
		refSample:  map[string]any{"rec": map[string]any{"e": map[string]any{"x": int32(1)}}},

		defFeature:      `{"type":"record","name":"ns.H1","fields":[{"name":"drec","type":"record","fields":[{"name":"x","type":"int"}]}]}`,
		defTwin:         `{"type":"record","name":"ns.H1","fields":[{"name":"drec","type":{"type":"record","name":"drec","fields":[{"name":"x","type":"int"}]}}]}`,
		defFollow:       `{"type":"record","name":"ns.F1","fields":[{"name":"d","type":"drec"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
	{
		name:    "flat-error",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"e","type":"error","fields":[{"name":"x","type":"int"}]}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"e","type":{"type":"error","name":"e","fields":[{"name":"x","type":"int"}]}}]}`,
		sample:  map[string]any{"e": map[string]any{"x": int32(3)}},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"e","type":{"type":"error","name":"e","fields":[{"name":"x","type":"int"},{"name":"pad","type":"int","default":5}]}}]}`,
		resolveSample:  map[string]any{"e": map[string]any{"x": int32(3), "pad": int32(5)}},

		refDefs:    []string{fwElemDef},
		refFeature: `{"type":"record","name":"ns.Top","fields":[{"name":"e","type":"error","fields":[{"name":"el","type":"Elem"}]}]}`,
		refTwin:    `{"type":"record","name":"ns.Top","fields":[{"name":"e","type":{"type":"error","name":"e","fields":[{"name":"el","type":"Elem"}]}}]}`,
		refSample:  map[string]any{"e": map[string]any{"el": map[string]any{"x": int32(1)}}},

		defFeature:      `{"type":"record","name":"ns.H2","fields":[{"name":"derr","type":"error","fields":[{"name":"x","type":"int"}]}]}`,
		defTwin:         `{"type":"record","name":"ns.H2","fields":[{"name":"derr","type":{"type":"error","name":"derr","fields":[{"name":"x","type":"int"}]}}]}`,
		defFollow:       `{"type":"record","name":"ns.F2","fields":[{"name":"d","type":"derr"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
	{
		name:    "flat-enum",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"c","type":"enum","symbols":["A","B"]},{"name":"w","type":"int"}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"c","type":{"type":"enum","name":"c","symbols":["A","B"]}},{"name":"w","type":"int"}]}`,
		sample:  map[string]any{"c": "B", "w": int32(1)},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"c","type":{"type":"enum","name":"c","symbols":["A","B"]}},{"name":"w","type":"int"},{"name":"extra","type":"int","default":42}]}`,
		resolveSample:  map[string]any{"c": "B", "w": int32(1), "extra": int32(42)},

		// A flat enum field carries no sub-schema position, so there is no
		// reference into the feature. The definition direction below covers
		// the feature as a cross-parse definition.

		defFeature:      `{"type":"record","name":"ns.H3","fields":[{"name":"col","type":"enum","symbols":["R","G"]}]}`,
		defTwin:         `{"type":"record","name":"ns.H3","fields":[{"name":"col","type":{"type":"enum","name":"col","symbols":["R","G"]}}]}`,
		defFollow:       `{"type":"record","name":"ns.F3","fields":[{"name":"k","type":"col"}]}`,
		defFollowSample: map[string]any{"k": "G"},
	},
	{
		name:    "flat-fixed",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"fx","type":"fixed","size":2},{"name":"w","type":"int"}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"fx","type":{"type":"fixed","name":"fx","size":2}},{"name":"w","type":"int"}]}`,
		sample:  map[string]any{"fx": []byte{1, 2}, "w": int32(1)},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"fx","type":{"type":"fixed","name":"fx","size":2}},{"name":"w","type":"int"},{"name":"extra","type":"int","default":42}]}`,
		resolveSample:  map[string]any{"fx": []byte{1, 2}, "w": int32(1), "extra": int32(42)},

		// No sub-schema position (see flat-enum).

		defFeature:      `{"type":"record","name":"ns.H4","fields":[{"name":"dfx","type":"fixed","size":3}]}`,
		defTwin:         `{"type":"record","name":"ns.H4","fields":[{"name":"dfx","type":{"type":"fixed","name":"dfx","size":3}}]}`,
		defFollow:       `{"type":"record","name":"ns.F4","fields":[{"name":"d","type":"dfx"}]}`,
		defFollowSample: map[string]any{"d": []byte{1, 2, 3}},
	},
	{
		name:    "flat-array",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"list","type":"array","items":{"type":"record","name":"E5","fields":[{"name":"x","type":"int"}]}}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"list","type":{"type":"array","items":{"type":"record","name":"E5","fields":[{"name":"x","type":"int"}]}}}]}`,
		sample:  map[string]any{"list": []any{map[string]any{"x": int32(7)}}},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"list","type":{"type":"array","items":{"type":"record","name":"E5","fields":[{"name":"x","type":"int"},{"name":"pad","type":"int","default":5}]}}}]}`,
		resolveSample:  map[string]any{"list": []any{map[string]any{"x": int32(7), "pad": int32(5)}}},

		refDefs:    []string{fwElemDef},
		refFeature: `{"type":"record","name":"ns.Top","fields":[{"name":"list","type":"array","items":"Elem"}]}`,
		refTwin:    `{"type":"record","name":"ns.Top","fields":[{"name":"list","type":{"type":"array","items":"Elem"}}]}`,
		refSample:  map[string]any{"list": []any{map[string]any{"x": int32(1)}}},

		defFeature:      `{"type":"record","name":"ns.H5","fields":[{"name":"list","type":"array","items":{"type":"record","name":"D5","fields":[{"name":"x","type":"int"}]}}]}`,
		defTwin:         `{"type":"record","name":"ns.H5","fields":[{"name":"list","type":{"type":"array","items":{"type":"record","name":"D5","fields":[{"name":"x","type":"int"}]}}}]}`,
		defFollow:       `{"type":"record","name":"ns.F5","fields":[{"name":"d","type":"D5"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
	{
		name:    "flat-map",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"m","type":"map","values":{"type":"record","name":"E6","fields":[{"name":"x","type":"int"}]}}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"m","type":{"type":"map","values":{"type":"record","name":"E6","fields":[{"name":"x","type":"int"}]}}}]}`,
		sample:  map[string]any{"m": map[string]any{"k": map[string]any{"x": int32(7)}}},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"m","type":{"type":"map","values":{"type":"record","name":"E6","fields":[{"name":"x","type":"int"},{"name":"pad","type":"int","default":5}]}}}]}`,
		resolveSample:  map[string]any{"m": map[string]any{"k": map[string]any{"x": int32(7), "pad": int32(5)}}},

		refDefs:    []string{fwElemDef},
		refFeature: `{"type":"record","name":"ns.Top","fields":[{"name":"m","type":"map","values":"Elem"}]}`,
		refTwin:    `{"type":"record","name":"ns.Top","fields":[{"name":"m","type":{"type":"map","values":"Elem"}}]}`,
		refSample:  map[string]any{"m": map[string]any{"k": map[string]any{"x": int32(1)}}},

		defFeature:      `{"type":"record","name":"ns.H6","fields":[{"name":"m","type":"map","values":{"type":"record","name":"D6","fields":[{"name":"x","type":"int"}]}}]}`,
		defTwin:         `{"type":"record","name":"ns.H6","fields":[{"name":"m","type":{"type":"map","values":{"type":"record","name":"D6","fields":[{"name":"x","type":"int"}]}}}]}`,
		defFollow:       `{"type":"record","name":"ns.F6","fields":[{"name":"d","type":"D6"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
	{
		// The lift composes: a flat record field whose own fields hold a
		// flat array field. Walkers that handle only the first lift level
		// miss the inner one.
		name:    "flat-array-in-flat-record",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"rec","type":"record","fields":[{"name":"list","type":"array","items":{"type":"record","name":"E7","fields":[{"name":"x","type":"int"}]}}]}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"rec","type":{"type":"record","name":"rec","fields":[{"name":"list","type":{"type":"array","items":{"type":"record","name":"E7","fields":[{"name":"x","type":"int"}]}}}]}}]}`,
		sample:  map[string]any{"rec": map[string]any{"list": []any{map[string]any{"x": int32(7)}}}},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"rec","type":{"type":"record","name":"rec","fields":[{"name":"list","type":{"type":"array","items":{"type":"record","name":"E7","fields":[{"name":"x","type":"int"},{"name":"pad","type":"int","default":5}]}}}]}}]}`,
		resolveSample:  map[string]any{"rec": map[string]any{"list": []any{map[string]any{"x": int32(7), "pad": int32(5)}}}},

		refDefs:    []string{fwElemDef},
		refFeature: `{"type":"record","name":"ns.Top","fields":[{"name":"rec","type":"record","fields":[{"name":"list","type":"array","items":"Elem"}]}]}`,
		refTwin:    `{"type":"record","name":"ns.Top","fields":[{"name":"rec","type":{"type":"record","name":"rec","fields":[{"name":"list","type":{"type":"array","items":"Elem"}}]}}]}`,
		refSample:  map[string]any{"rec": map[string]any{"list": []any{map[string]any{"x": int32(1)}}}},

		defFeature:      `{"type":"record","name":"ns.H7","fields":[{"name":"drec","type":"record","fields":[{"name":"list","type":"array","items":{"type":"record","name":"D7","fields":[{"name":"x","type":"int"}]}}]}]}`,
		defTwin:         `{"type":"record","name":"ns.H7","fields":[{"name":"drec","type":{"type":"record","name":"drec","fields":[{"name":"list","type":{"type":"array","items":{"type":"record","name":"D7","fields":[{"name":"x","type":"int"}]}}}]}}]}`,
		defFollow:       `{"type":"record","name":"ns.F7","fields":[{"name":"d","type":"D7"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
	{
		// A stray "namespace" key on a flat array field is a field prop.
		// The lift drops name/namespace keys for unnamed kinds, so the
		// items sit in the record's namespace scope. A short reference
		// resolves there, never in the stray namespace. We register
		// decoy.Elem (a different shape) alongside ns.Elem. A walker that
		// wrongly honors the stray namespace then binds the wrong type
		// and diverges from the twin, rather than merely dangling.
		name:    "flat-array-ns-decoy",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"list","type":"array","items":{"type":"record","name":"E8","fields":[{"name":"x","type":"int"}]},"namespace":"decoy"}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"list","type":{"type":"array","items":{"type":"record","name":"E8","fields":[{"name":"x","type":"int"}]}},"namespace":"decoy"}]}`,
		sample:  map[string]any{"list": []any{map[string]any{"x": int32(7)}}},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"list","type":{"type":"array","items":{"type":"record","name":"E8","fields":[{"name":"x","type":"int"},{"name":"pad","type":"int","default":5}]}}}]}`,
		resolveSample:  map[string]any{"list": []any{map[string]any{"x": int32(7), "pad": int32(5)}}},

		refDefs:    []string{fwElemDef, fwDecoyElemDef},
		refFeature: `{"type":"record","name":"ns.Top","fields":[{"name":"list","type":"array","items":"Elem","namespace":"decoy"}]}`,
		refTwin:    `{"type":"record","name":"ns.Top","fields":[{"name":"list","type":{"type":"array","items":"Elem"},"namespace":"decoy"}]}`,
		refSample:  map[string]any{"list": []any{map[string]any{"x": int32(1)}}},

		defFeature:      `{"type":"record","name":"ns.H8","fields":[{"name":"list","type":"array","items":{"type":"record","name":"D8","fields":[{"name":"x","type":"int"}]},"namespace":"decoy"}]}`,
		defTwin:         `{"type":"record","name":"ns.H8","fields":[{"name":"list","type":{"type":"array","items":{"type":"record","name":"D8","fields":[{"name":"x","type":"int"}]}},"namespace":"decoy"}]}`,
		defFollow:       `{"type":"record","name":"ns.F8","fields":[{"name":"d","type":"D8"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},

	// ─── Lax names ───
	//
	// Names only a WithLaxNames user fn accepts: an empty namespace component,
	// the bare empty name, a trailing-dot fullname, and characters outside the
	// strict grammar. There is no strict spelling of these schemas, so each
	// row's twin is the same fullname spelled the other way the grammar
	// allows: split name+namespace attributes vs the inline dotted fullname.
	// Both spellings resolve to one fullname, so parity exercises the name
	// split/join and namespace-inheritance logic of every walker on components
	// the strict grammar never produces. The names survive parse verbatim and
	// reach every walker: canonical emission, String() re-parse, the Root() tree
	// and its rebuild, cache collection and splicing, resolution's name
	// matching, SOE fingerprints.
	{
		// Empty namespace component (ns "a..b"), recursive: the self
		// reference "a..b.R" exercises the second-occurrence reference
		// path through every walker, not just the definition path.
		name:    "lax-ns-empty-component",
		opts:    laxAcceptAll,
		feature: `{"type":"record","name":"R","namespace":"a..b","fields":[{"name":"x","type":"int"},{"name":"next","type":["null","a..b.R"]}]}`,
		twin:    `{"type":"record","name":"a..b.R","fields":[{"name":"x","type":"int"},{"name":"next","type":["null","a..b.R"]}]}`,
		sample:  map[string]any{"x": int32(7), "next": map[string]any{"x": int32(8), "next": nil}},

		resolveAgainst: `{"type":"record","name":"a..b.R","fields":[{"name":"x","type":"int"},{"name":"next","type":["null","a..b.R"]},{"name":"pad","type":"int","default":5}]}`,
		resolveSample:  map[string]any{"x": int32(7), "next": nil, "pad": int32(5)},

		refDefs:    []string{fwElemDef},
		refFeature: `{"type":"record","name":"R","namespace":"a..b","fields":[{"name":"e","type":"ns.Elem"}]}`,
		refTwin:    `{"type":"record","name":"a..b.R","fields":[{"name":"e","type":"ns.Elem"}]}`,
		refSample:  map[string]any{"e": map[string]any{"x": int32(1)}},

		defFeature:      `{"type":"record","name":"H","namespace":"a..b","fields":[{"name":"d","type":{"type":"record","name":"DL1","namespace":"nsd","fields":[{"name":"x","type":"int"}]}}]}`,
		defTwin:         `{"type":"record","name":"a..b.H","fields":[{"name":"d","type":{"type":"record","name":"DL1","namespace":"nsd","fields":[{"name":"x","type":"int"}]}}]}`,
		defFollow:       `{"type":"record","name":"ns.F","fields":[{"name":"d","type":"nsd.DL1"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
	{
		// Bare empty name at root (fullname ""). Twin: the explicit
		// empty-namespace escape, the one other spelling of fullname "".
		// No self/cross reference to "" is possible: the "" reference
		// spelling is structurally rejected, a documented divergence from
		// fastavro. The ref/def directions therefore use ordinary names
		// around and inside the empty-named container instead.
		name:    "lax-empty-name",
		opts:    laxAcceptAll,
		feature: `{"type":"record","name":"","fields":[{"name":"x","type":"int"}]}`,
		twin:    `{"type":"record","name":"","namespace":"","fields":[{"name":"x","type":"int"}]}`,
		sample:  map[string]any{"x": int32(7)},

		resolveAgainst: `{"type":"record","name":"","fields":[{"name":"x","type":"int"},{"name":"pad","type":"int","default":5}]}`,
		resolveSample:  map[string]any{"x": int32(7), "pad": int32(5)},

		refDefs:    []string{fwElemDef},
		refFeature: `{"type":"record","name":"","fields":[{"name":"e","type":"ns.Elem"}]}`,
		refTwin:    `{"type":"record","name":"","namespace":"","fields":[{"name":"e","type":"ns.Elem"}]}`,
		refSample:  map[string]any{"e": map[string]any{"x": int32(1)}},

		defFeature:      `{"type":"record","name":"","fields":[{"name":"d","type":{"type":"record","name":"nsd.DL2","fields":[{"name":"x","type":"int"}]}}]}`,
		defTwin:         `{"type":"record","name":"","namespace":"","fields":[{"name":"d","type":{"type":"record","name":"nsd.DL2","fields":[{"name":"x","type":"int"}]}}]}`,
		defFollow:       `{"type":"record","name":"ns.F","fields":[{"name":"d","type":"nsd.DL2"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
	{
		// Trailing-dot fullname "ok.": namespace "ok", empty final name
		// component. Twin: the split spelling (name "", namespace "ok").
		// Recursive via the "ok." self reference (the dotted reference
		// spelling is accepted; only the bare "" reference is not).
		name:    "lax-trailing-dot-name",
		opts:    laxAcceptAll,
		feature: `{"type":"record","name":"ok.","fields":[{"name":"x","type":"int"},{"name":"next","type":["null","ok."]}]}`,
		twin:    `{"type":"record","name":"","namespace":"ok","fields":[{"name":"x","type":"int"},{"name":"next","type":["null","ok."]}]}`,
		sample:  map[string]any{"x": int32(7), "next": map[string]any{"x": int32(8), "next": nil}},

		resolveAgainst: `{"type":"record","name":"ok.","fields":[{"name":"x","type":"int"},{"name":"next","type":["null","ok."]},{"name":"pad","type":"int","default":5}]}`,
		resolveSample:  map[string]any{"x": int32(7), "next": nil, "pad": int32(5)},

		refDefs:    []string{fwElemDef},
		refFeature: `{"type":"record","name":"ok.","fields":[{"name":"e","type":"ns.Elem"}]}`,
		refTwin:    `{"type":"record","name":"","namespace":"ok","fields":[{"name":"e","type":"ns.Elem"}]}`,
		refSample:  map[string]any{"e": map[string]any{"x": int32(1)}},

		defFeature:      `{"type":"record","name":"okh.","fields":[{"name":"d","type":{"type":"record","name":"nsd.DL3","fields":[{"name":"x","type":"int"}]}}]}`,
		defTwin:         `{"type":"record","name":"","namespace":"okh","fields":[{"name":"d","type":{"type":"record","name":"nsd.DL3","fields":[{"name":"x","type":"int"}]}}]}`,
		defFollow:       `{"type":"record","name":"ns.F","fields":[{"name":"d","type":"nsd.DL3"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
	{
		// Characters outside the strict grammar (space, '!'), in a diamond:
		// field a defines "my ns.we!rd", and field b references it again.
		// The weird name therefore travels the reference path as well as
		// the definition path. Feature spells the definition split and the
		// re-reference bare-short (in-scope binding). The twin spells the
		// definition inline-dotted and the re-reference fully qualified.
		name:    "lax-weird-chars",
		opts:    laxAcceptAll,
		feature: `{"type":"record","name":"Top","namespace":"my ns","fields":[{"name":"a","type":{"type":"record","name":"we!rd","fields":[{"name":"x","type":"int"}]}},{"name":"b","type":"we!rd"}]}`,
		twin:    `{"type":"record","name":"my ns.Top","fields":[{"name":"a","type":{"type":"record","name":"my ns.we!rd","fields":[{"name":"x","type":"int"}]}},{"name":"b","type":"my ns.we!rd"}]}`,
		sample:  map[string]any{"a": map[string]any{"x": int32(7)}, "b": map[string]any{"x": int32(8)}},

		resolveAgainst: `{"type":"record","name":"my ns.Top","fields":[{"name":"a","type":{"type":"record","name":"my ns.we!rd","fields":[{"name":"x","type":"int"},{"name":"pad","type":"int","default":5}]}},{"name":"b","type":"my ns.we!rd"}]}`,
		resolveSample:  map[string]any{"a": map[string]any{"x": int32(7), "pad": int32(5)}, "b": map[string]any{"x": int32(8), "pad": int32(5)}},

		refDefs:    []string{fwElemDef},
		refFeature: `{"type":"record","name":"Top","namespace":"my ns","fields":[{"name":"e","type":"ns.Elem"}]}`,
		refTwin:    `{"type":"record","name":"my ns.Top","fields":[{"name":"e","type":"ns.Elem"}]}`,
		refSample:  map[string]any{"e": map[string]any{"x": int32(1)}},

		defFeature:      `{"type":"record","name":"H","namespace":"my ns","fields":[{"name":"d","type":{"type":"record","name":"DL4","namespace":"nsd","fields":[{"name":"x","type":"int"}]}}]}`,
		defTwin:         `{"type":"record","name":"my ns.H","fields":[{"name":"d","type":{"type":"record","name":"DL4","namespace":"nsd","fields":[{"name":"x","type":"int"}]}}]}`,
		defFollow:       `{"type":"record","name":"ns.F","fields":[{"name":"d","type":"nsd.DL4"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
}

// laxAcceptAll parses names under an accept-everything user validator, the
// broadest WithLaxNames contract. Every component string, the empty string
// included, passes through verbatim.
var laxAcceptAll = []avro.SchemaOpt{avro.WithLaxNames(func(string) error { return nil })}

// fwTime is a millisecond-precision instant every timestamp-millis row
// encodes. Millisecond precision makes the round trip lossless, so
// cross-spelling decode comparisons see the identical instant.
var fwTime = time.Date(2021, 3, 4, 5, 6, 7, 891_000_000, time.UTC)

func init() {
	// The same shapes with a stray "name", for the cache walkers: a walker that
	// scoped children by the attribute would register decoy.DN instead of
	// ns.DN. These drivers never read a subtree back through Root(), so
	// TestMatrix_AttributePlacementNamespaceInert covers the SchemaNode walkers.
	strayName := featureWalkerStrayNSRows[0]
	strayName.name = "stray-name-on-container"
	strayName.feature = `{"type":"record","name":"ns.Top","fields":[
		{"name":"ar","type":{"type":"array","name":"decoy.Box","items":{"type":"record","name":"AE","fields":[{"name":"x","type":"int"}]}}},
		{"name":"mp","type":{"type":"map","name":"ns.AE","values":"AE"}}]}`
	strayName.refFeature = `{"type":"record","name":"ns.Top","fields":[{"name":"e","type":{"type":"array","name":"decoy.Box","items":"Elem"}}]}`
	strayName.defFeature = `{"type":"record","name":"ns.HN","fields":[{"name":"d","type":{"type":"array","name":"decoy.Box","items":{"type":"record","name":"DN","fields":[{"name":"x","type":"int"}]}}}]}`
	featureWalkerStrayNSRows = append(featureWalkerStrayNSRows, strayName)

	featureWalkerRows = append(featureWalkerRows, featureWalkerLiftRows...)
	featureWalkerRows = append(featureWalkerRows, featureWalkerCaseKeyRows...)
	featureWalkerRows = append(featureWalkerRows, featureWalkerRefFormRows...)
	featureWalkerRows = append(featureWalkerRows, featureWalkerAliasRows...)
	featureWalkerRows = append(featureWalkerRows, featureWalkerStrayNSRows...)
	featureWalkerRows = append(featureWalkerRows, featureWalkerDegenerateRows...)
	featureWalkerRows = append(featureWalkerRows, featureWalkerDupKeyRows...)
	featureWalkerRows = append(featureWalkerRows, featureWalkerImplicitNullRows...)
}

// Implicit null default: a ["null", T] union field with no explicit default
// implicitly defaults to null (a twmb ergonomic beyond Java/fastavro). The
// twin spells "default": null explicitly, the same logical schema here.
// The sample omits the field, so the synthesized default must drive the
// encoder's auto-fill byte-identically to the explicit twin on every
// encode-bearing driver. The resolve variant lacks the field entirely, so
// reader-side resolution must fill it from the synthesized default. The
// cache directions cross the synthesis with a null union whose branch is a
// cross-parse reference, and with one holding an inline definition.
var featureWalkerImplicitNullRows = []featureWalkerRow{
	{
		name:    "implicit-null-default",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"o","type":["null","int"]},{"name":"w","type":"int"}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"o","type":["null","int"],"default":null},{"name":"w","type":"int"}]}`,
		sample:  map[string]any{"w": int32(1)},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"w","type":"int"},{"name":"pad","type":"int","default":5}]}`,
		resolveSample:  map[string]any{"w": int32(1), "pad": int32(5)},

		refDefs:    []string{fwElemDef},
		refFeature: `{"type":"record","name":"ns.Top","fields":[{"name":"o","type":["null","Elem"]},{"name":"w","type":"int"}]}`,
		refTwin:    `{"type":"record","name":"ns.Top","fields":[{"name":"o","type":["null","Elem"],"default":null},{"name":"w","type":"int"}]}`,
		refSample:  map[string]any{"w": int32(1)},

		defFeature:      `{"type":"record","name":"ns.HK","fields":[{"name":"o","type":["null",{"type":"record","name":"DK","fields":[{"name":"x","type":"int"}]}]}]}`,
		defTwin:         `{"type":"record","name":"ns.HK","fields":[{"name":"o","type":["null",{"type":"record","name":"DK","fields":[{"name":"x","type":"int"}]}],"default":null}]}`,
		defFollow:       `{"type":"record","name":"ns.FK","fields":[{"name":"d","type":"DK"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
}

// Duplicate JSON keys in the schema document: the last occurrence wins
// (encoding/json map decode; Java's Jackson ObjectNode and fastavro's dict
// behave the same). The duplicates survive in the schema text every walker
// independently re-consumes. Each walker's own decode must therefore collapse
// to the same last value the wire parser used. A walker swapped to an
// order-sensitive scanner taking the first occurrence diverges. Twins spell the
// single-key last-value form, and first values are decoys chosen so a
// first-wins reading produces a structurally different schema. Non-vacuity
// comes from the twin-flip check rather than an arm neuter, because the
// collapse lives in the stdlib decoder.
var featureWalkerDupKeyRows = []featureWalkerRow{
	{
		// Type-defining keys duplicated: record name, fields (empty decoy
		// then real), fixed size (999 then 2), enum symbols, array items
		// (string then int).
		name:    "dupkey-structural",
		feature: `{"type":"record","name":"decoy.Top","name":"ns.Top","fields":[],"fields":[{"name":"fx","type":{"type":"fixed","name":"fx","size":999,"size":2}},{"name":"c","type":{"type":"enum","name":"decoyc","name":"c","symbols":["X"],"symbols":["A","B"]}},{"name":"list","type":{"type":"array","items":"string","items":"int"}}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"fx","type":{"type":"fixed","name":"fx","size":2}},{"name":"c","type":{"type":"enum","name":"c","symbols":["A","B"]}},{"name":"list","type":{"type":"array","items":"int"}}]}`,
		sample:  map[string]any{"fx": []byte{1, 2}, "c": "B", "list": []any{int32(1)}},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"fx","type":{"type":"fixed","name":"fx","size":2}},{"name":"c","type":{"type":"enum","name":"c","symbols":["A","B"]}},{"name":"list","type":{"type":"array","items":"int"}},{"name":"pad","type":"int","default":5}]}`,
		resolveSample:  map[string]any{"fx": []byte{1, 2}, "c": "B", "list": []any{int32(1)}, "pad": int32(5)},

		// The dup-items pair references cached types: decoy.Elem first,
		// ns.Elem last, both registered. A first-wins walker therefore
		// binds the wrong type (different field shape) instead of dangling.
		refDefs:    []string{fwElemDef, fwDecoyElemDef},
		refFeature: `{"type":"record","name":"ns.Top","fields":[{"name":"list","type":{"type":"array","items":"decoy.Elem","items":"ns.Elem"}}]}`,
		refTwin:    `{"type":"record","name":"ns.Top","fields":[{"name":"list","type":{"type":"array","items":"ns.Elem"}}]}`,
		refSample:  map[string]any{"list": []any{map[string]any{"x": int32(1)}}},

		// The definition carries duplicated name and fields keys; the
		// follow-up reference binds the last-wins name, whose last-wins
		// fields must have been collected.
		defFeature:      `{"type":"record","name":"ns.HI","fields":[{"name":"d","type":{"type":"record","name":"decoy.DD","name":"DD","fields":[],"fields":[{"name":"x","type":"int"}]}}]}`,
		defTwin:         `{"type":"record","name":"ns.HI","fields":[{"name":"d","type":{"type":"record","name":"DD","fields":[{"name":"x","type":"int"}]}}]}`,
		defFollow:       `{"type":"record","name":"ns.FI","fields":[{"name":"d","type":"DD"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
	{
		// Annotation keys duplicated: namespace (decoy then real, the
		// real one governing which cached Elem a bare reference binds),
		// and field default (an invalid first value: 7 cannot default a
		// null-first union, so a first-wins parse errors outright). Also
		// order, aliases, doc, and logicalType (time-micros then
		// timestamp-millis, the time.Time sample encoding only against
		// the last).
		name:    "dupkey-annotations",
		feature: `{"type":"record","name":"Top","namespace":"decoy","namespace":"ns","fields":[{"name":"o","type":["null","int"],"default":7,"default":null},{"name":"w","type":"int","order":"ascending","order":"descending","aliases":["a1"],"aliases":["a2"],"doc":"d1","doc":"d2"},{"name":"ts","type":{"type":"long","logicalType":"time-micros","logicalType":"timestamp-millis"}}]}`,
		twin:    `{"type":"record","name":"Top","namespace":"ns","fields":[{"name":"o","type":["null","int"],"default":null},{"name":"w","type":"int","order":"descending","aliases":["a2"],"doc":"d2"},{"name":"ts","type":{"type":"long","logicalType":"timestamp-millis"}}]}`,
		sample:  map[string]any{"w": int32(1), "ts": fwTime},

		resolveAgainst: `{"type":"record","name":"Top","namespace":"ns","fields":[{"name":"o","type":["null","int"],"default":null},{"name":"w","type":"int","order":"descending","aliases":["a2"],"doc":"d2"},{"name":"ts","type":{"type":"long","logicalType":"timestamp-millis"}},{"name":"pad","type":"int","default":5}]}`,
		resolveSample:  map[string]any{"o": nil, "w": int32(1), "ts": fwTime, "pad": int32(5)},

		refDefs:    []string{fwElemDef, fwDecoyElemDef},
		refFeature: `{"type":"record","name":"Top","namespace":"decoy","namespace":"ns","fields":[{"name":"e","type":"Elem"}]}`,
		refTwin:    `{"type":"record","name":"Top","namespace":"ns","fields":[{"name":"e","type":"Elem"}]}`,
		refSample:  map[string]any{"e": map[string]any{"x": int32(1)}},

		defFeature:      `{"type":"record","name":"HJ","namespace":"decoy","namespace":"ns","fields":[{"name":"d","type":{"type":"record","name":"DJ","aliases":["z1"],"aliases":["z2"],"fields":[{"name":"x","type":"int"}]}}]}`,
		defTwin:         `{"type":"record","name":"HJ","namespace":"ns","fields":[{"name":"d","type":{"type":"record","name":"DJ","aliases":["z2"],"fields":[{"name":"x","type":"int"}]}}]}`,
		defFollow:       `{"type":"record","name":"ns.FJ","fields":[{"name":"d","type":"DJ"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
}

// Degenerate cardinalities, all reference-legal: the empty-fields record, the
// size-0 fixed, the zero-symbol enum, and the zero-branch union. The first two
// are usable, both encoding zero bytes. The last two are
// parseable-but-unusable, no value inhabiting them, so encode-bearing drivers
// skip and only the pure schema walkers run. Where the kind can be spelled two
// ways the twin is the flat vs nested spelling, composing this family with the
// flat lift. The empty union has a single spelling, so its twin is the same
// text and parity degenerates to independent-parse determinism plus
// self-containment.
var featureWalkerDegenerateRows = []featureWalkerRow{
	{
		name:    "degenerate-empty-fields-record",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"er","type":"record","fields":[]},{"name":"w","type":"int"}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"er","type":{"type":"record","name":"er","fields":[]}},{"name":"w","type":"int"}]}`,
		sample:  map[string]any{"er": map[string]any{}, "w": int32(1)},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"er","type":{"type":"record","name":"er","fields":[]}},{"name":"w","type":"int"},{"name":"pad","type":"int","default":5}]}`,
		resolveSample:  map[string]any{"er": map[string]any{}, "w": int32(1), "pad": int32(5)},

		// An empty-fields record has no child position, so no reference
		// can sit inside the feature's subtree. The definition direction
		// registers the empty record itself as a cross-parse definition.
		defFeature:      `{"type":"record","name":"ns.HG","fields":[{"name":"der","type":"record","fields":[]}]}`,
		defTwin:         `{"type":"record","name":"ns.HG","fields":[{"name":"der","type":{"type":"record","name":"der","fields":[]}}]}`,
		defFollow:       `{"type":"record","name":"ns.FG","fields":[{"name":"d","type":"der"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{}},
	},
	{
		name:    "degenerate-size0-fixed",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"fx","type":"fixed","size":0},{"name":"w","type":"int"}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"fx","type":{"type":"fixed","name":"fx","size":0}},{"name":"w","type":"int"}]}`,
		sample:  map[string]any{"fx": []byte{}, "w": int32(1)},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"fx","type":{"type":"fixed","name":"fx","size":0}},{"name":"w","type":"int"},{"name":"pad","type":"int","default":5}]}`,
		resolveSample:  map[string]any{"fx": []byte{}, "w": int32(1), "pad": int32(5)},

		// No child position inside a fixed (see empty-fields note).
		defFeature:      `{"type":"record","name":"ns.HH","fields":[{"name":"dfx0","type":"fixed","size":0}]}`,
		defTwin:         `{"type":"record","name":"ns.HH","fields":[{"name":"dfx0","type":{"type":"fixed","name":"dfx0","size":0}}]}`,
		defFollow:       `{"type":"record","name":"ns.FH","fields":[{"name":"d","type":"dfx0"}]}`,
		defFollowSample: map[string]any{"d": []byte{}},
	},
	{
		// Parseable-but-unusable: no value encodes against a zero-symbol
		// enum, so sample is nil and the encode drivers skip. The cache
		// definition direction, whose follow-up parse would have to
		// encode through the reference, is likewise skipped; resolve
		// variants need an encodable sample too. The walkers that remain
		// must still treat flat and nested spellings identically.
		name:    "degenerate-empty-enum",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"c","type":"enum","symbols":[]},{"name":"w","type":"int"}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"c","type":{"type":"enum","name":"c","symbols":[]}},{"name":"w","type":"int"}]}`,
	},
	{
		// Zero-branch union: single spelling, twin is the same text, so
		// parity is independent-parse determinism and self-containment.
		// Unusable (nothing inhabits []), so encode-bearing drivers and
		// both cache directions skip. There is also no subtree to hold a
		// reference or definition.
		name:    "degenerate-empty-union",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"u","type":[]},{"name":"w","type":"int"}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"u","type":[]},{"name":"w","type":"int"}]}`,
	},
}

// Aliases accept any string, never name-validated, for both type and field
// aliases, including the leading-dot null-namespace escape. Aliases are
// stripped by the canonical form and inert on the wire, so the twin is the
// alias-free spelling. Parity asserts exactly that inertness through every
// walker, while the weird alias strings survive verbatim into the forms
// String(), Root() and the cache splice emit. Each self-containment re-parse
// re-accepts them, so a walker that re-validated aliases dies here. The
// alias-matching semantics are a resolution feature deliberately outside this
// net's twin-parity shape.
var featureWalkerAliasRows = []featureWalkerRow{
	{
		name:    "aliases-any-string",
		feature: `{"type":"record","name":"ns.Top","aliases":["1st!","com.example.legacy x",".NullNs"],"fields":[{"name":"w","type":"int","aliases":["9 lives","!"]},{"name":"c","type":{"type":"enum","name":"c","symbols":["A","B"],"aliases":["énum,alias"]}}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"w","type":"int"},{"name":"c","type":{"type":"enum","name":"c","symbols":["A","B"]}}]}`,
		sample:  map[string]any{"w": int32(1), "c": "B"},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"w","type":"int"},{"name":"c","type":{"type":"enum","name":"c","symbols":["A","B"]}},{"name":"pad","type":"int","default":5}]}`,
		resolveSample:  map[string]any{"w": int32(1), "c": "B", "pad": int32(5)},

		refDefs:    []string{fwElemDef},
		refFeature: `{"type":"record","name":"ns.Top","aliases":["1st!"],"fields":[{"name":"e","type":"Elem","aliases":["old e"]}]}`,
		refTwin:    `{"type":"record","name":"ns.Top","fields":[{"name":"e","type":"Elem"}]}`,
		refSample:  map[string]any{"e": map[string]any{"x": int32(1)}},

		defFeature:      `{"type":"record","name":"ns.HF","fields":[{"name":"d","type":{"type":"record","name":"DE","aliases":["!weird def","."],"fields":[{"name":"x","type":"int"}]}}]}`,
		defTwin:         `{"type":"record","name":"ns.HF","fields":[{"name":"d","type":{"type":"record","name":"DE","fields":[{"name":"x","type":"int"}]}}]}`,
		defFollow:       `{"type":"record","name":"ns.FF","fields":[{"name":"d","type":"DE"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
}

// A stray "namespace" attribute on the unnamed container kinds (array,
// map) is inert metadata: accepted at parse, surfaced as-written, stripped
// by the canonical form, and never a namespace scope. Named types defined
// or referenced under it resolve in the enclosing scope on every path
// (parser, cache walkers, metadata rebuild; fastavro executed the same
// scoping). The attrs here are decoys: a walker that scoped children by
// the stray attribute would bind decoy.AE / look up decoy-scoped names. It
// would then die on parity or a dangling reference, rather than merely
// tolerate the key. The twin is the attribute-free spelling.
var featureWalkerStrayNSRows = []featureWalkerRow{
	{
		name: "stray-namespace-on-container",
		feature: `{"type":"record","name":"ns.Top","fields":[
			{"name":"ar","type":{"type":"array","namespace":"decoy","items":{"type":"record","name":"AE","fields":[{"name":"x","type":"int"}]}}},
			{"name":"mp","type":{"type":"map","namespace":"decoy","values":"AE"}}]}`,
		twin: `{"type":"record","name":"ns.Top","fields":[
			{"name":"ar","type":{"type":"array","items":{"type":"record","name":"AE","fields":[{"name":"x","type":"int"}]}}},
			{"name":"mp","type":{"type":"map","values":"AE"}}]}`,
		sample: map[string]any{
			"ar": []any{map[string]any{"x": int32(1)}},
			"mp": map[string]any{"k": map[string]any{"x": int32(2)}},
		},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[
			{"name":"ar","type":{"type":"array","items":{"type":"record","name":"AE","fields":[{"name":"x","type":"int"}]}}},
			{"name":"mp","type":{"type":"map","values":"AE"}},
			{"name":"pad","type":"int","default":5}]}`,
		resolveSample: map[string]any{
			"ar":  []any{map[string]any{"x": int32(1)}},
			"mp":  map[string]any{"k": map[string]any{"x": int32(2)}},
			"pad": int32(5),
		},

		refDefs:    []string{fwElemDef},
		refFeature: `{"type":"record","name":"ns.Top","fields":[{"name":"e","type":{"type":"array","namespace":"decoy","items":"Elem"}}]}`,
		refTwin:    `{"type":"record","name":"ns.Top","fields":[{"name":"e","type":{"type":"array","items":"Elem"}}]}`,
		refSample:  map[string]any{"e": []any{map[string]any{"x": int32(1)}}},

		defFeature:      `{"type":"record","name":"ns.HN","fields":[{"name":"d","type":{"type":"array","namespace":"decoy","items":{"type":"record","name":"DN","fields":[{"name":"x","type":"int"}]}}}]}`,
		defTwin:         `{"type":"record","name":"ns.HN","fields":[{"name":"d","type":{"type":"array","items":{"type":"record","name":"DN","fields":[{"name":"x","type":"int"}]}}}]}`,
		defFollow:       `{"type":"record","name":"ns.FN","fields":[{"name":"d","type":"DN"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
}

// Name-reference forms: the wrapped-object reference spelling
// ({"type":"X"}, accepted where fastavro/hamba reject) and forward
// references (a reference textually preceding its definition). The parsed
// schema resolves every reference to the same named type either way. The
// as-written reference/definition positions survive in the text String(),
// Root(), and the cache splice re-consume. The canonical form must
// re-home each definition to its first-occurrence position identically for
// both spellings. Rows are deliberately multi-occurrence (diamond) or
// recursive so the second-occurrence reference path is crossed, not just
// the definition path.
var featureWalkerRefFormRows = []featureWalkerRow{
	{
		// Wrapped backward reference: field b re-references the type
		// field a defined, spelled {"type":"WB"} vs the bare "WB" twin.
		// The cache-ref direction wraps a cross-parse reference to a
		// cached type, so the splice walker must resolve the wrapped
		// spelling too.
		name:    "wrapped-backward-ref",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"a","type":{"type":"record","name":"WB","fields":[{"name":"x","type":"int"}]}},{"name":"b","type":{"type":"WB"}}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"a","type":{"type":"record","name":"WB","fields":[{"name":"x","type":"int"}]}},{"name":"b","type":"WB"}]}`,
		sample:  map[string]any{"a": map[string]any{"x": int32(7)}, "b": map[string]any{"x": int32(8)}},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"a","type":{"type":"record","name":"WB","fields":[{"name":"x","type":"int"},{"name":"pad","type":"int","default":5}]}},{"name":"b","type":"WB"}]}`,
		resolveSample:  map[string]any{"a": map[string]any{"x": int32(7), "pad": int32(5)}, "b": map[string]any{"x": int32(8), "pad": int32(5)}},

		refDefs:    []string{fwElemDef},
		refFeature: `{"type":"record","name":"ns.Top","fields":[{"name":"e","type":{"type":"Elem"}}]}`,
		refTwin:    `{"type":"record","name":"ns.Top","fields":[{"name":"e","type":"Elem"}]}`,
		refSample:  map[string]any{"e": map[string]any{"x": int32(1)}},

		defFeature:      `{"type":"record","name":"ns.HC","fields":[{"name":"a","type":{"type":"record","name":"DC","fields":[{"name":"x","type":"int"}]}},{"name":"b","type":{"type":"DC"}}]}`,
		defTwin:         `{"type":"record","name":"ns.HC","fields":[{"name":"a","type":{"type":"record","name":"DC","fields":[{"name":"x","type":"int"}]}},{"name":"b","type":"DC"}]}`,
		defFollow:       `{"type":"record","name":"ns.FC","fields":[{"name":"d","type":"DC"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
	{
		// Bare forward reference in a diamond: field a references FR
		// before field b defines it, field c references it again after.
		// The twin defines at first use. Canonical form must re-home the
		// definition to field a (first occurrence) for both spellings.
		// The position-dependent inlining is exactly where a walker that
		// re-derives the parser's resolution can drift.
		name:    "forward-ref-diamond",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"a","type":"FR"},{"name":"b","type":{"type":"record","name":"FR","fields":[{"name":"x","type":"int"}]}},{"name":"c","type":"FR"}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"a","type":{"type":"record","name":"FR","fields":[{"name":"x","type":"int"}]}},{"name":"b","type":"FR"},{"name":"c","type":"FR"}]}`,
		sample:  map[string]any{"a": map[string]any{"x": int32(1)}, "b": map[string]any{"x": int32(2)}, "c": map[string]any{"x": int32(3)}},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"a","type":{"type":"record","name":"FR","fields":[{"name":"x","type":"int"},{"name":"pad","type":"int","default":5}]}},{"name":"b","type":"FR"},{"name":"c","type":"FR"}]}`,
		resolveSample:  map[string]any{"a": map[string]any{"x": int32(1), "pad": int32(5)}, "b": map[string]any{"x": int32(2), "pad": int32(5)}, "c": map[string]any{"x": int32(3), "pad": int32(5)}},

		refDefs:    []string{fwElemDef},
		refFeature: `{"type":"record","name":"ns.Top","fields":[{"name":"a","type":"FR2"},{"name":"b","type":{"type":"record","name":"FR2","fields":[{"name":"e","type":"Elem"}]}}]}`,
		refTwin:    `{"type":"record","name":"ns.Top","fields":[{"name":"a","type":{"type":"record","name":"FR2","fields":[{"name":"e","type":"Elem"}]}},{"name":"b","type":"FR2"}]}`,
		refSample:  map[string]any{"a": map[string]any{"e": map[string]any{"x": int32(1)}}, "b": map[string]any{"e": map[string]any{"x": int32(1)}}},

		defFeature:      `{"type":"record","name":"ns.HD","fields":[{"name":"a","type":"FR3"},{"name":"b","type":{"type":"record","name":"FR3","fields":[{"name":"x","type":"int"}]}}]}`,
		defTwin:         `{"type":"record","name":"ns.HD","fields":[{"name":"a","type":{"type":"record","name":"FR3","fields":[{"name":"x","type":"int"}]}},{"name":"b","type":"FR3"}]}`,
		defFollow:       `{"type":"record","name":"ns.FD","fields":[{"name":"d","type":"FR3"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
	{
		// Wrapped forward reference, recursive: field a holds
		// {"type":"WF"} before WF exists, and WF's own definition closes
		// the loop with a wrapped self-reference inside a null union.
		name:    "wrapped-forward-ref-recursive",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"a","type":{"type":"WF"}},{"name":"b","type":{"type":"record","name":"WF","fields":[{"name":"x","type":"int"},{"name":"next","type":["null",{"type":"WF"}]}]}}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"a","type":{"type":"record","name":"WF","fields":[{"name":"x","type":"int"},{"name":"next","type":["null","WF"]}]}},{"name":"b","type":"WF"}]}`,
		sample:  map[string]any{"a": map[string]any{"x": int32(1), "next": nil}, "b": map[string]any{"x": int32(2), "next": map[string]any{"x": int32(3), "next": nil}}},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"a","type":{"type":"record","name":"WF","fields":[{"name":"x","type":"int"},{"name":"next","type":["null","WF"]},{"name":"pad","type":"int","default":5}]}},{"name":"b","type":"WF"}]}`,
		resolveSample:  map[string]any{"a": map[string]any{"x": int32(1), "next": nil, "pad": int32(5)}, "b": map[string]any{"x": int32(2), "next": nil, "pad": int32(5)}},

		refDefs:    []string{fwElemDef},
		refFeature: `{"type":"record","name":"ns.Top","fields":[{"name":"a","type":{"type":"WF2"}},{"name":"b","type":{"type":"record","name":"WF2","fields":[{"name":"e","type":"Elem"}]}}]}`,
		refTwin:    `{"type":"record","name":"ns.Top","fields":[{"name":"a","type":{"type":"record","name":"WF2","fields":[{"name":"e","type":"Elem"}]}},{"name":"b","type":"WF2"}]}`,
		refSample:  map[string]any{"a": map[string]any{"e": map[string]any{"x": int32(1)}}, "b": map[string]any{"e": map[string]any{"x": int32(1)}}},

		defFeature:      `{"type":"record","name":"ns.HE","fields":[{"name":"a","type":{"type":"WF3"}},{"name":"b","type":{"type":"record","name":"WF3","fields":[{"name":"x","type":"int"}]}}]}`,
		defTwin:         `{"type":"record","name":"ns.HE","fields":[{"name":"a","type":{"type":"record","name":"WF3","fields":[{"name":"x","type":"int"}]}},{"name":"b","type":"WF3"}]}`,
		defFollow:       `{"type":"record","name":"ns.FE","fields":[{"name":"d","type":"WF3"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
}

// Reserved Avro attribute keys spelled in non-canonical ASCII case
// ("nAmespace", "iTems") are ordinary custom properties. Reserved-attribute
// matching is exact-lowercase-only on parse and on every metadata surface, so
// a case-variant binds nothing and must ride verbatim as a prop through every
// walker. Structure is spelled exact-case, the only spelling that binds, and
// the twin is the identical text. Every driver then asserts the decoy keys
// change nothing about wire behavior, identity, or resolution.
// The decimal fixed encodes a *big.Rat and the timestamp a time.Time, so we
// keep the exact logical keys effective with decoys beside them. Field w's
// dEfault decoy is no default at all, so w must be supplied, and DA's
// nAmespace decoy must not re-scope the spliced definition.
var featureWalkerCaseKeyRows = []featureWalkerRow{
	{
		name:    "variantkey-props",
		feature: `{"type":"record","name":"Top","namespace":"ns","nAmespace":"decoy","fIelds":"decoy","fields":[{"name":"c","type":{"type":"enum","name":"c","symbols":["A","B"],"default":"A","dEfault":"B","sYmbols":["Z"]},"aLiases":["c_old"],"oRder":"descending"},{"name":"w","type":"int","dEfault":9},{"name":"list","type":{"type":"array","items":"int","iTems":"decoy"}},{"name":"m","type":{"type":"map","values":"int","vAlues":"decoy"}},{"name":"fx","type":{"type":"fixed","name":"fx","size":2,"sIze":99}},{"name":"px","type":{"type":"fixed","name":"px","size":4,"logicalType":"decimal","precision":6,"scale":2,"pRecision":60}},{"name":"ts","type":{"type":"long","logicalType":"timestamp-millis","lOgicalType":"decoy"}}]}`,
		twin:    `{"type":"record","name":"Top","namespace":"ns","nAmespace":"decoy","fIelds":"decoy","fields":[{"name":"c","type":{"type":"enum","name":"c","symbols":["A","B"],"default":"A","dEfault":"B","sYmbols":["Z"]},"aLiases":["c_old"],"oRder":"descending"},{"name":"w","type":"int","dEfault":9},{"name":"list","type":{"type":"array","items":"int","iTems":"decoy"}},{"name":"m","type":{"type":"map","values":"int","vAlues":"decoy"}},{"name":"fx","type":{"type":"fixed","name":"fx","size":2,"sIze":99}},{"name":"px","type":{"type":"fixed","name":"px","size":4,"logicalType":"decimal","precision":6,"scale":2,"pRecision":60}},{"name":"ts","type":{"type":"long","logicalType":"timestamp-millis","lOgicalType":"decoy"}}]}`,
		sample:  map[string]any{"c": "B", "w": int32(7), "list": []any{int32(1)}, "m": map[string]any{"k": int32(1)}, "fx": []byte{1, 2}, "px": big.NewRat(1234, 100), "ts": fwTime},

		resolveAgainst: `{"type":"record","name":"Top","namespace":"ns","fields":[{"name":"c","type":{"type":"enum","name":"c","symbols":["A","B"],"default":"A"},"aliases":["c_old"],"order":"descending"},{"name":"w","type":"int"},{"name":"list","type":{"type":"array","items":"int"}},{"name":"m","type":{"type":"map","values":"int"}},{"name":"fx","type":{"type":"fixed","name":"fx","size":2}},{"name":"px","type":{"type":"fixed","name":"px","size":4,"logicalType":"decimal","precision":6,"scale":2}},{"name":"ts","type":{"type":"long","logicalType":"timestamp-millis"}},{"name":"pad","type":"int","default":5}]}`,
		resolveSample:  map[string]any{"c": "B", "w": int32(7), "list": []any{int32(1)}, "m": map[string]any{"k": int32(1)}, "fx": []byte{1, 2}, "px": big.NewRat(1234, 100), "ts": fwTime, "pad": int32(5)},

		refDefs:    []string{fwElemDef},
		refFeature: `{"type":"record","name":"ns.Top","fIelds":"decoy","fields":[{"name":"e","type":"Elem","nAme":"decoy"}]}`,
		refTwin:    `{"type":"record","name":"ns.Top","fIelds":"decoy","fields":[{"name":"e","type":"Elem","nAme":"decoy"}]}`,
		refSample:  map[string]any{"e": map[string]any{"x": int32(1)}},

		defFeature:      `{"type":"record","name":"ns.HA","fields":[{"name":"d","type":{"type":"record","name":"DA","nAmespace":"decoyns","fields":[{"name":"x","type":"int"}]}}]}`,
		defTwin:         `{"type":"record","name":"ns.HA","fields":[{"name":"d","type":{"type":"record","name":"DA","nAmespace":"decoyns","fields":[{"name":"x","type":"int"}]}}]}`,
		defFollow:       `{"type":"record","name":"ns.FA","fields":[{"name":"d","type":"DA"}]}`,
		defFollowSample: map[string]any{"d": map[string]any{"x": int32(2)}},
	},
}

// Three field-level logicalType lift shapes are supported: an annotation whose
// type is a primitive string form, a union string form (first non-null branch),
// or a single object without its own annotation. Each is lifted into the type
// definition at parse, and the twins spell the canonical nested form. The lift
// happens in the wire parser, so the lifted schema reaches the codec, canonical
// form, resolution and SOE walkers, while the as-written spelling survives in
// the text String() and the Root() tree. Both sides of that split must keep
// describing the same wire behavior as the nested twin. Sample values encode
// only if the logical is effective, so we lose every encode-bearing cell if the
// lift is dropped.
var featureWalkerLiftRows = []featureWalkerRow{
	{
		// Shape 1: primitive string form. No reference can appear inside
		// the lifted subtree (the shape wraps a primitive by definition)
		// and no named type can be defined there. We skip both cache
		// directions as structurally inapplicable.
		name:    "lift-logical-primitive-form",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"ts","type":"long","logicalType":"timestamp-millis"},{"name":"w","type":"int"}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"ts","type":{"type":"long","logicalType":"timestamp-millis"}},{"name":"w","type":"int"}]}`,
		sample:  map[string]any{"ts": fwTime, "w": int32(1)},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"ts","type":{"type":"long","logicalType":"timestamp-millis"}},{"name":"w","type":"int"},{"name":"pad","type":"int","default":5}]}`,
		resolveSample:  map[string]any{"ts": fwTime, "w": int32(1), "pad": int32(5)},
	},
	{
		// Shape 2: union string form, where the lift lands on the first
		// non-null branch. Cache directions skipped as in shape 1.
		name:    "lift-logical-union-string-form",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"ts","type":["null","long"],"logicalType":"timestamp-millis"},{"name":"w","type":"int"}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"ts","type":["null",{"type":"long","logicalType":"timestamp-millis"}]},{"name":"w","type":"int"}]}`,
		sample:  map[string]any{"ts": fwTime, "w": int32(1)},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"ts","type":["null",{"type":"long","logicalType":"timestamp-millis"}]},{"name":"w","type":"int"},{"name":"pad","type":"int","default":5}]}`,
		resolveSample:  map[string]any{"ts": fwTime, "w": int32(1), "pad": int32(5)},
	},
	{
		// Shape 3: single-object form, with the decimal precision/scale
		// pair riding the lift. The main pair lifts onto bytes; the cache
		// definition direction lifts onto a named fixed. The collected
		// definition and its later splice must carry the lifted logical
		// identically to the nested twin. No reference position exists
		// inside the lifted subtree (skip documented).
		name:    "lift-logical-object-form",
		feature: `{"type":"record","name":"ns.Top","fields":[{"name":"px","type":{"type":"bytes"},"logicalType":"decimal","precision":6,"scale":2},{"name":"w","type":"int"}]}`,
		twin:    `{"type":"record","name":"ns.Top","fields":[{"name":"px","type":{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}},{"name":"w","type":"int"}]}`,
		sample:  map[string]any{"px": big.NewRat(1234, 100), "w": int32(1)},

		resolveAgainst: `{"type":"record","name":"ns.Top","fields":[{"name":"px","type":{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}},{"name":"w","type":"int"},{"name":"pad","type":"int","default":5}]}`,
		resolveSample:  map[string]any{"px": big.NewRat(1234, 100), "w": int32(1), "pad": int32(5)},

		defFeature:      `{"type":"record","name":"ns.H9","fields":[{"name":"px","type":{"type":"fixed","name":"DF9","size":4},"logicalType":"decimal","precision":6,"scale":2}]}`,
		defTwin:         `{"type":"record","name":"ns.H9","fields":[{"name":"px","type":{"type":"fixed","name":"DF9","size":4,"logicalType":"decimal","precision":6,"scale":2}}]}`,
		defFollow:       `{"type":"record","name":"ns.F9","fields":[{"name":"d","type":"DF9"}]}`,
		defFollowSample: map[string]any{"d": big.NewRat(1234, 100)},
	},
}

// fwParse parses a schema with the row's opts, failing the test on error.
func fwParse(t *testing.T, schema string, row featureWalkerRow, extra ...avro.SchemaOpt) *avro.Schema {
	t.Helper()
	opts := append(slices.Clone(row.opts), extra...)
	s, err := avro.Parse(schema, opts...)
	if err != nil {
		t.Fatalf("parse: %v\n schema=%s", err, schema)
	}
	return s
}

// fwCacheParse registers defs and then parses main in one fresh SchemaCache.
func fwCacheParse(t *testing.T, defs []string, main string, row featureWalkerRow) *avro.Schema {
	t.Helper()
	var c avro.SchemaCache
	for i, d := range defs {
		if _, err := c.Parse(d, row.opts...); err != nil {
			t.Fatalf("cache def %d: %v", i, err)
		}
	}
	s, err := c.Parse(main, row.opts...)
	if err != nil {
		t.Fatalf("cache parse: %v\n schema=%s", err, main)
	}
	return s
}

// fwAssertTwinParity asserts the full self-containment / parity contract
// between a feature-spelled schema and its twin-spelled equivalent: byte-equal
// wire encoding of val, equal Canonical() and Rabin fingerprints, a String()
// and Canonical() that re-parse standalone to the same canonical bytes, and a
// Root() tree that rebuilds to the same fingerprint.
func fwAssertTwinParity(t *testing.T, sF, sT *avro.Schema, val map[string]any, row featureWalkerRow) {
	t.Helper()

	encF, err := sF.Encode(val)
	if err != nil {
		t.Fatalf("feature encode: %v", err)
	}
	encT, err := sT.Encode(val)
	if err != nil {
		t.Fatalf("twin encode: %v", err)
	}
	if !bytes.Equal(encF, encT) {
		t.Errorf("wire bytes diverge:\n feature=%x\n twin   =%x", encF, encT)
	}

	if !bytes.Equal(sF.Canonical(), sT.Canonical()) {
		t.Errorf("Canonical() diverges:\n feature=%s\n twin   =%s", sF.Canonical(), sT.Canonical())
	}
	if !bytes.Equal(sF.Fingerprint(avro.NewRabin()), sT.Fingerprint(avro.NewRabin())) {
		t.Errorf("Rabin fingerprint diverges for the same logical schema")
	}

	rp, err := avro.Parse(sF.String(), row.opts...)
	if err != nil {
		t.Errorf("Parse(feature.String()) FAILS — not self-contained: %v", err)
	} else if !bytes.Equal(rp.Canonical(), sF.Canonical()) {
		t.Errorf("feature String() re-parses to a DIFFERENT schema:\n reparse=%s\n orig   =%s", rp.Canonical(), sF.Canonical())
	}
	if _, err := avro.Parse(string(sF.Canonical()), row.opts...); err != nil {
		t.Errorf("Parse(feature.Canonical()) FAILS — not self-contained: %v", err)
	}

	root := sF.Root()
	rebuilt, err := root.Schema(row.opts...)
	if err != nil {
		t.Errorf("feature Root().Schema() rebuild FAILS: %v", err)
	} else if !bytes.Equal(rebuilt.Fingerprint(avro.NewRabin()), sT.Fingerprint(avro.NewRabin())) {
		t.Errorf("feature Root().Schema() rebuild fingerprint diverges from twin")
	}
}

// fwCountNodes walks a Root() tree, counting nodes. Root() represents an
// already-defined named type as a bare reference node (no re-definition), so
// the walk terminates without cycle tracking for these rows.
func fwCountNodes(n *avro.SchemaNode) int {
	if n == nil {
		return 0
	}
	c := 1
	for i := range n.Fields {
		c += fwCountNodes(&n.Fields[i].Type)
	}
	c += fwCountNodes(n.Items)
	c += fwCountNodes(n.Values)
	for i := range n.Branches {
		c += fwCountNodes(&n.Branches[i])
	}
	return c
}

var featureWalkerDrivers = []struct {
	name string
	run  func(t *testing.T, row featureWalkerRow)
}{
	{
		// Control: feature and twin are the same logical schema on the
		// wire: byte-equal binary and JSON encodes, equal decodes.
		name: "wire-parity",
		run: func(t *testing.T, row featureWalkerRow) {
			if row.sample == nil {
				t.Skip("parseable-but-unusable kind: no value inhabits it, nothing encodes")
			}
			sF := fwParse(t, row.feature, row)
			sT := fwParse(t, row.twin, row)
			encF, err := sF.Encode(row.sample)
			if err != nil {
				t.Fatalf("feature encode: %v", err)
			}
			encT, err := sT.Encode(row.sample)
			if err != nil {
				t.Fatalf("twin encode: %v", err)
			}
			if !bytes.Equal(encF, encT) {
				t.Fatalf("binary wire diverges:\n feature=%x\n twin   =%x", encF, encT)
			}
			jF, err := sF.EncodeJSON(row.sample)
			if err != nil {
				t.Fatalf("feature EncodeJSON: %v", err)
			}
			jT, err := sT.EncodeJSON(row.sample)
			if err != nil {
				t.Fatalf("twin EncodeJSON: %v", err)
			}
			if !bytes.Equal(jF, jT) {
				t.Fatalf("JSON wire diverges:\n feature=%s\n twin   =%s", jF, jT)
			}
			var gotF, gotT map[string]any
			if _, err := sF.Decode(encT, &gotF); err != nil {
				t.Fatalf("feature decode of twin bytes: %v", err)
			}
			if _, err := sT.Decode(encF, &gotT); err != nil {
				t.Fatalf("twin decode of feature bytes: %v", err)
			}
			if !reflect.DeepEqual(gotF, gotT) {
				t.Errorf("cross-decoded values diverge:\n feature=%#v\n twin   =%#v", gotF, gotT)
			}
		},
	},
	{
		name: "string-reparse",
		run: func(t *testing.T, row featureWalkerRow) {
			for _, spelled := range []struct {
				which  string
				schema string
			}{{"feature", row.feature}, {"twin", row.twin}} {
				s := fwParse(t, spelled.schema, row)
				rp, err := avro.Parse(s.String(), row.opts...)
				if err != nil {
					t.Errorf("%s: Parse(String()) fails: %v", spelled.which, err)
					continue
				}
				if !bytes.Equal(rp.Canonical(), s.Canonical()) {
					t.Errorf("%s: String() re-parses to a different schema:\n reparse=%s\n orig   =%s", spelled.which, rp.Canonical(), s.Canonical())
				}
			}
		},
	},
	{
		name: "canonical-rabin",
		run: func(t *testing.T, row featureWalkerRow) {
			sF := fwParse(t, row.feature, row)
			sT := fwParse(t, row.twin, row)
			if !bytes.Equal(sF.Canonical(), sT.Canonical()) {
				t.Errorf("Canonical() diverges:\n feature=%s\n twin   =%s", sF.Canonical(), sT.Canonical())
			}
			if !bytes.Equal(sF.Fingerprint(avro.NewRabin()), sT.Fingerprint(avro.NewRabin())) {
				t.Errorf("Rabin fingerprint diverges")
			}
			if _, err := avro.Parse(string(sF.Canonical()), row.opts...); err != nil {
				t.Errorf("Parse(feature.Canonical()) fails — not self-contained: %v", err)
			}
		},
	},
	{
		name: "root-rebuild",
		run: func(t *testing.T, row featureWalkerRow) {
			sF := fwParse(t, row.feature, row)
			sT := fwParse(t, row.twin, row)
			rootF, rootT := sF.Root(), sT.Root()
			if nF, nT := fwCountNodes(rootF), fwCountNodes(rootT); nF != nT {
				t.Errorf("Root() tree size diverges: feature=%d twin=%d nodes", nF, nT)
			}
			for _, spelled := range []struct {
				which string
				s     *avro.Schema
				root  *avro.SchemaNode
			}{{"feature", sF, rootF}, {"twin", sT, rootT}} {
				rebuilt, err := spelled.root.Schema(row.opts...)
				if err != nil {
					t.Errorf("%s: Root().Schema() rebuild fails: %v", spelled.which, err)
					continue
				}
				if !bytes.Equal(rebuilt.Fingerprint(avro.NewRabin()), spelled.s.Fingerprint(avro.NewRabin())) {
					t.Errorf("%s: Root().Schema() rebuild fingerprint diverges from original", spelled.which)
				}
			}
		},
	},
	{
		// Cross-parse reference into the feature's subtree: the cache's
		// splice walkers must produce self-contained JSON forms equal to
		// the twin spelling's.
		name: "cache-ref-into",
		run: func(t *testing.T, row featureWalkerRow) {
			if row.refFeature == "" {
				t.Skip("feature has no reference-bearing subtree")
			}
			sF := fwCacheParse(t, row.refDefs, row.refFeature, row)
			sT := fwCacheParse(t, row.refDefs, row.refTwin, row)
			fwAssertTwinParity(t, sF, sT, row.refSample, row)
		},
	},
	{
		// Named definition inside the feature's subtree: the cache's
		// collection walker must capture it so a later parse's reference
		// splices.
		name: "cache-def-inside",
		run: func(t *testing.T, row featureWalkerRow) {
			if row.defFeature == "" {
				t.Skip("feature carries no definition position")
			}
			sF := fwCacheParse(t, []string{row.defFeature}, row.defFollow, row)
			sT := fwCacheParse(t, []string{row.defTwin}, row.defFollow, row)
			fwAssertTwinParity(t, sF, sT, row.defFollowSample, row)
		},
	},
	{
		// Schema resolution recursing the feature's subtree, both
		// directions (feature as writer, feature as reader).
		name: "resolve-both-directions",
		run: func(t *testing.T, row featureWalkerRow) {
			if row.resolveAgainst == "" {
				t.Skip("row has no resolve variant")
			}
			sF := fwParse(t, row.feature, row)
			sT := fwParse(t, row.twin, row)
			mod := fwParse(t, row.resolveAgainst, row)

			wire, err := sF.Encode(row.sample)
			if err != nil {
				t.Fatalf("feature encode: %v", err)
			}
			rsF, err := avro.Resolve(sF, mod)
			if err != nil {
				t.Fatalf("Resolve(feature, mod): %v", err)
			}
			rsT, err := avro.Resolve(sT, mod)
			if err != nil {
				t.Fatalf("Resolve(twin, mod): %v", err)
			}
			var gotF, gotT map[string]any
			if _, err := rsF.Decode(wire, &gotF); err != nil {
				t.Fatalf("resolved(feature-writer) decode: %v", err)
			}
			if _, err := rsT.Decode(wire, &gotT); err != nil {
				t.Fatalf("resolved(twin-writer) decode: %v", err)
			}
			if !reflect.DeepEqual(gotF, gotT) {
				t.Errorf("feature-as-writer resolved decode diverges:\n feature=%#v\n twin   =%#v", gotF, gotT)
			}

			wireMod, err := mod.Encode(row.resolveSample)
			if err != nil {
				t.Fatalf("mod encode: %v", err)
			}
			rs2F, err := avro.Resolve(mod, sF)
			if err != nil {
				t.Fatalf("Resolve(mod, feature): %v", err)
			}
			rs2T, err := avro.Resolve(mod, sT)
			if err != nil {
				t.Fatalf("Resolve(mod, twin): %v", err)
			}
			var got2F, got2T map[string]any
			if _, err := rs2F.Decode(wireMod, &got2F); err != nil {
				t.Fatalf("resolved(feature-reader) decode: %v", err)
			}
			if _, err := rs2T.Decode(wireMod, &got2T); err != nil {
				t.Fatalf("resolved(twin-reader) decode: %v", err)
			}
			if !reflect.DeepEqual(got2F, got2T) {
				t.Errorf("feature-as-reader resolved decode diverges:\n feature=%#v\n twin   =%#v", got2F, got2T)
			}
		},
	},
	{
		// Resolved JSON decoding: writer-shaped JSON through the resolving
		// schema, feature vs twin as the writer.
		name: "resolved-decode-json",
		run: func(t *testing.T, row featureWalkerRow) {
			if row.resolveAgainst == "" {
				t.Skip("row has no resolve variant")
			}
			sF := fwParse(t, row.feature, row)
			sT := fwParse(t, row.twin, row)
			mod := fwParse(t, row.resolveAgainst, row)
			jsonWire, err := sF.EncodeJSON(row.sample)
			if err != nil {
				t.Fatalf("feature EncodeJSON: %v", err)
			}
			rsF, err := avro.Resolve(sF, mod)
			if err != nil {
				t.Fatalf("Resolve(feature, mod): %v", err)
			}
			rsT, err := avro.Resolve(sT, mod)
			if err != nil {
				t.Fatalf("Resolve(twin, mod): %v", err)
			}
			var gotF, gotT map[string]any
			if err := rsF.DecodeJSON(jsonWire, &gotF); err != nil {
				t.Fatalf("resolved(feature-writer) DecodeJSON: %v", err)
			}
			if err := rsT.DecodeJSON(jsonWire, &gotT); err != nil {
				t.Fatalf("resolved(twin-writer) DecodeJSON: %v", err)
			}
			if !reflect.DeepEqual(gotF, gotT) {
				t.Errorf("resolved DecodeJSON diverges:\n feature=%#v\n twin   =%#v", gotF, gotT)
			}
		},
	},
	{
		// Custom types through resolution: a resolved JSON decode reads a
		// writer's JSON without the writer's custom types. A
		// custom-carrying reader applies its decoders through the
		// resolved decode. Both must treat the spellings identically. The
		// decode transform is value-changing (×10) so a skipped custom
		// cannot masquerade as a fired one.
		name: "resolve-custom-views",
		run: func(t *testing.T, row featureWalkerRow) {
			if row.resolveAgainst == "" {
				t.Skip("row has no resolve variant")
			}
			xform := avro.WithCustomType(avro.NewCustomType(
				"",
				(func(int32, *avro.SchemaNode) (int32, error))(nil),
				func(a int32, _ *avro.SchemaNode) (int32, error) { return a * 10, nil },
			))
			sFC := fwParse(t, row.feature, row, xform)
			sTC := fwParse(t, row.twin, row, xform)
			mod := fwParse(t, row.resolveAgainst, row)

			// Custom-baked writer, whose customs must not fire.
			jsonWire, err := sFC.EncodeJSON(row.sample)
			if err != nil {
				t.Fatalf("feature EncodeJSON: %v", err)
			}
			rsF, err := avro.Resolve(sFC, mod)
			if err != nil {
				t.Fatalf("Resolve(feature+custom, mod): %v", err)
			}
			rsT, err := avro.Resolve(sTC, mod)
			if err != nil {
				t.Fatalf("Resolve(twin+custom, mod): %v", err)
			}
			var gotF, gotT map[string]any
			if err := rsF.DecodeJSON(jsonWire, &gotF); err != nil {
				t.Fatalf("resolved(custom-writer) DecodeJSON: %v", err)
			}
			if err := rsT.DecodeJSON(jsonWire, &gotT); err != nil {
				t.Fatalf("resolved(custom-twin-writer) DecodeJSON: %v", err)
			}
			if !reflect.DeepEqual(gotF, gotT) {
				t.Errorf("custom writer decode diverges:\n feature=%#v\n twin   =%#v", gotF, gotT)
			}

			// Custom-carrying reader: reader customs fire through the
			// resolved binary decode.
			wireMod, err := mod.Encode(row.resolveSample)
			if err != nil {
				t.Fatalf("mod encode: %v", err)
			}
			rs2F, err := avro.Resolve(mod, sFC)
			if err != nil {
				t.Fatalf("Resolve(mod, feature+custom): %v", err)
			}
			rs2T, err := avro.Resolve(mod, sTC)
			if err != nil {
				t.Fatalf("Resolve(mod, twin+custom): %v", err)
			}
			var got2F, got2T map[string]any
			if _, err := rs2F.Decode(wireMod, &got2F); err != nil {
				t.Fatalf("resolved(custom-reader) decode: %v", err)
			}
			if _, err := rs2T.Decode(wireMod, &got2T); err != nil {
				t.Fatalf("resolved(custom-twin-reader) decode: %v", err)
			}
			if !reflect.DeepEqual(got2F, got2T) {
				t.Errorf("custom-reader resolved decode diverges:\n feature=%#v\n twin   =%#v", got2F, got2T)
			}
		},
	},
	{
		name: "compat",
		run: func(t *testing.T, row featureWalkerRow) {
			sF := fwParse(t, row.feature, row)
			sT := fwParse(t, row.twin, row)
			for _, pair := range []struct {
				which          string
				writer, reader *avro.Schema
			}{
				{"feature-self", sF, sF},
				{"twin-self", sT, sT},
				{"feature-writer", sF, sT},
				{"feature-reader", sT, sF},
			} {
				if err := avro.CheckCompatibility(pair.writer, pair.reader); err != nil {
					t.Errorf("CheckCompatibility(%s): %v", pair.which, err)
				}
			}
		},
	},
	{
		// Single-object encoding: byte-identical framing (the header
		// carries the writer fingerprint) and cross-spelling decode.
		name: "soe-roundtrip",
		run: func(t *testing.T, row featureWalkerRow) {
			if row.sample == nil {
				t.Skip("parseable-but-unusable kind: no value inhabits it, nothing encodes")
			}
			sF := fwParse(t, row.feature, row)
			sT := fwParse(t, row.twin, row)
			bF, err := sF.AppendSingleObject(nil, row.sample)
			if err != nil {
				t.Fatalf("feature AppendSingleObject: %v", err)
			}
			bT, err := sT.AppendSingleObject(nil, row.sample)
			if err != nil {
				t.Fatalf("twin AppendSingleObject: %v", err)
			}
			if !bytes.Equal(bF, bT) {
				t.Fatalf("single-object bytes diverge:\n feature=%x\n twin   =%x", bF, bT)
			}
			var gotF, gotT map[string]any
			if _, err := sT.DecodeSingleObject(bF, &gotT); err != nil {
				t.Fatalf("twin DecodeSingleObject(feature bytes): %v", err)
			}
			if _, err := sF.DecodeSingleObject(bT, &gotF); err != nil {
				t.Fatalf("feature DecodeSingleObject(twin bytes): %v", err)
			}
			if !reflect.DeepEqual(gotF, gotT) {
				t.Errorf("single-object cross-decodes diverge:\n feature=%#v\n twin   =%#v", gotF, gotT)
			}
		},
	},
}

func TestMatrix_FeatureWalkerParity(t *testing.T) {
	for _, row := range featureWalkerRows {
		t.Run(row.name, func(t *testing.T) {
			for _, d := range featureWalkerDrivers {
				t.Run(d.name, func(t *testing.T) { d.run(t, row) })
			}
		})
	}
}

// ---------- matrix_framing_test.go ----------

// ---------------------------------------------------------------------------
// Foreign-framing matrix: Avro permits several wire framings for the same
// array/map value: multiple blocks, negative-count blocks carrying a byte
// size, and non-canonical (overlong) varint counts. twmb's encoder emits
// only single-block canonical framing, so round-trip tests never exercise
// the alternatives. Java emits size-prefixed blocks when configured, and
// foreign writers split large containers into many blocks. We assert every
// variant decodes to the same value and re-encodes onto the canonical wire.
// ---------------------------------------------------------------------------

func putZigzag(dst []byte, n int64) []byte {
	u := uint64(n)<<1 ^ uint64(n>>63)
	for u >= 0x80 {
		dst = append(dst, byte(u)|0x80)
		u >>= 7
	}
	return append(dst, byte(u))
}

// putZigzagOverlong writes n as a deliberately non-canonical varint with one
// redundant continuation byte (e.g. 0x06 -> 0x86 0x00).
func putZigzagOverlong(dst []byte, n int64) []byte {
	u := uint64(n)<<1 ^ uint64(n>>63)
	dst = append(dst, byte(u&0x7f)|0x80)
	u >>= 7
	for u >= 0x80 {
		dst = append(dst, byte(u)|0x80)
		u >>= 7
	}
	return append(dst, byte(u))
}

// frameVariants builds alternative wire framings for a container whose
// per-item encodings are given (for maps, each "item" is key+value).
func frameVariants(items [][]byte) map[string][]byte {
	n := int64(len(items))
	cat := func(bs [][]byte) []byte {
		var out []byte
		for _, b := range bs {
			out = append(out, b...)
		}
		return out
	}
	all := cat(items)

	variants := map[string][]byte{}

	// One block per item.
	var perItem []byte
	for _, it := range items {
		perItem = putZigzag(perItem, 1)
		perItem = append(perItem, it...)
	}
	perItem = append(perItem, 0x00)
	variants["block-per-item"] = perItem

	// Split: first item alone, remainder together.
	if n >= 2 {
		var split []byte
		split = putZigzag(split, 1)
		split = append(split, items[0]...)
		split = putZigzag(split, n-1)
		split = append(split, cat(items[1:])...)
		split = append(split, 0x00)
		variants["split-1-rest"] = split
	}

	// Negative count with byte size (the size-prefixed form).
	var sized []byte
	sized = putZigzag(sized, -n)
	sized = putZigzag(sized, int64(len(all)))
	sized = append(sized, all...)
	sized = append(sized, 0x00)
	variants["size-prefixed"] = sized

	// Size-prefixed, one block per item.
	var sizedPer []byte
	for _, it := range items {
		sizedPer = putZigzag(sizedPer, -1)
		sizedPer = putZigzag(sizedPer, int64(len(it)))
		sizedPer = append(sizedPer, it...)
	}
	sizedPer = append(sizedPer, 0x00)
	variants["size-prefixed-per-item"] = sizedPer

	// Canonical count written as an overlong varint.
	var over []byte
	over = putZigzagOverlong(over, n)
	over = append(over, all...)
	over = append(over, 0x00)
	variants["overlong-count"] = over

	return variants
}

// manyBlocks is the block count the framing matrix drives its cost check at.
// It stays under the cap of 1<<20 zero-byte items.
const manyBlocks = 4000

// allocatedBy returns the bytes fn allocates.
func allocatedBy(fn func()) int64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return int64(after.TotalAlloc - before.TotalAlloc)
}

// wantBlockCountLinear decodes the same items framed as one block and as one
// block per item, and fails when the second allocates more than a constant
// factor over the first. A writer may split an array into any number of blocks
// (hamba/avro writes 100 items to a block by default), so a decoder that redoes
// work on every block, such as regrowing its slice to the exact length, turns
// quadratic and fails here by an order of magnitude.
func wantBlockCountLinear(t *testing.T, label string, item []byte, decode func(wire []byte) error) {
	t.Helper()
	const n = manyBlocks
	single := append(append(putZigzag(nil, n), bytes.Repeat(item, n)...), 0x00)
	perItem := frameVariants(slices.Repeat([][]byte{item}, n))["block-per-item"]
	// The first decode into a Go type compiles and caches its deserializer,
	// so we run one before we count.
	if err := decode(single); err != nil {
		t.Fatalf("%s: %d items in one block: %v", label, n, err)
	}
	var err error
	base := allocatedBy(func() { err = decode(single) })
	if err != nil {
		t.Fatalf("%s: %d items in one block: %v", label, n, err)
	}
	got := allocatedBy(func() { err = decode(perItem) })
	if err != nil {
		t.Fatalf("%s: %d items in %d blocks: %v", label, n, n, err)
	}
	if limit := 4*base + 512<<10; got > limit {
		t.Errorf("%s: %d items allocated %d bytes in %d blocks and %d bytes in one block, want at most %d",
			label, n, got, n, base, limit)
	}
}

func TestMatrix_ForeignContainerFraming(t *testing.T) {
	for _, fr := range matFrags() {
		t.Run(fr.label, func(t *testing.T) {
			u := &uniq{}
			itemSchemaJSON := fr.schema(u)
			itemSchema := avro.MustParse(itemSchemaJSON)
			v := fr.values[0]

			// Standalone per-item encodings.
			item, err := itemSchema.AppendEncode(nil, v)
			if err != nil {
				t.Fatalf("item encode: %v", err)
			}
			items := [][]byte{item, item, item}

			// ---- array ----
			u2 := &uniq{}
			arrSchema := avro.MustParse(fmt.Sprintf(`{"type":"array","items":%s}`, fr.schema(u2)))
			canonicalWire, err := arrSchema.AppendEncode(nil, []any{v, v, v})
			if err != nil {
				t.Fatalf("array encode: %v", err)
			}
			var want any
			if _, err := arrSchema.Decode(canonicalWire, &want); err != nil {
				t.Fatalf("canonical array decode: %v", err)
			}
			for name, wire := range frameVariants(items) {
				var got any
				rest, err := arrSchema.Decode(wire, &got)
				if err != nil || len(rest) != 0 {
					t.Fatalf("array %s decode: err=%v rest=%d\nwire=%x", name, err, len(rest), wire)
				}
				if !matEqual(got, want) {
					t.Fatalf("array %s value differs:\n got=%#v\nwant=%#v", name, got, want)
				}
				re, err := arrSchema.AppendEncode(nil, got)
				if err != nil || !bytes.Equal(re, canonicalWire) {
					t.Fatalf("array %s re-encode not canonical: err=%v\n re=%x\nwant=%x", name, err, re, canonicalWire)
				}
			}

			// ---- map (entries are key + value) ----
			u3 := &uniq{}
			mapSchema := avro.MustParse(fmt.Sprintf(`{"type":"map","values":%s}`, fr.schema(u3)))
			strSchema := avro.MustParse(`"string"`)
			var entries [][]byte
			keys := []string{"a", "b", "c"}
			for _, k := range keys {
				kb, _ := strSchema.AppendEncode(nil, k)
				entries = append(entries, append(kb, item...))
			}
			mv := map[string]any{"a": v, "b": v, "c": v}
			var mwant any
			mCanon, err := mapSchema.AppendEncode(nil, mv)
			if err != nil {
				t.Fatalf("map encode: %v", err)
			}
			if _, err := mapSchema.Decode(mCanon, &mwant); err != nil {
				t.Fatalf("canonical map decode: %v", err)
			}
			for name, wire := range frameVariants(entries) {
				var got any
				rest, err := mapSchema.Decode(wire, &got)
				if err != nil || len(rest) != 0 {
					t.Fatalf("map %s decode: err=%v rest=%d\nwire=%x", name, err, len(rest), wire)
				}
				if !matEqual(got, mwant) {
					t.Fatalf("map %s value differs:\n got=%#v\nwant=%#v", name, got, mwant)
				}
			}

			// Typed-slice targets see the same variants (the per-primitive
			// container fast loops have their own block-walking code, distinct
			// from the any-decode loop above). We assert the decoded element
			// values against the canonical any-decode (want), not just len. A
			// fast loop that mis-assembles values across
			// split/negative-count/overlong framings while still landing 3
			// slots must red here.
			wantArr := want.([]any)
			if fr.label == "int" {
				for name, wire := range frameVariants(items) {
					var typed []int32
					if _, err := arrSchema.Decode(wire, &typed); err != nil {
						t.Fatalf("typed array %s decode: %v", name, err)
					}
					if len(typed) != len(wantArr) {
						t.Fatalf("typed array %s: got len %d want %d (%v)", name, len(typed), len(wantArr), typed)
					}
					for i, e := range typed {
						if !matEqual(e, wantArr[i]) {
							t.Fatalf("typed array %s elem %d: got %v want %v", name, i, e, wantArr[i])
						}
					}
				}
			}
			if fr.label == "string" {
				for name, wire := range frameVariants(items) {
					var typed []string
					if _, err := arrSchema.Decode(wire, &typed); err != nil {
						t.Fatalf("typed string array %s decode: %v", name, err)
					}
					if len(typed) != len(wantArr) {
						t.Fatalf("typed string array %s: got len %d want %d (%v)", name, len(typed), len(wantArr), typed)
					}
					for i, e := range typed {
						if !matEqual(e, wantArr[i]) {
							t.Fatalf("typed string array %s elem %d: got %v want %v", name, i, e, wantArr[i])
						}
					}
				}
			}

			// The cost of many blocks, for every item kind into an any and
			// for each typed target that has its own block loop.
			wantBlockCountLinear(t, "any", item, func(wire []byte) error {
				var got any
				_, err := arrSchema.Decode(wire, &got)
				return err
			})
			if fr.label == "int" {
				wantBlockCountLinear(t, "[]int32", item, func(wire []byte) error {
					var got []int32
					_, err := arrSchema.Decode(wire, &got)
					return err
				})
				wantBlockCountLinear(t, "[]*int32", item, func(wire []byte) error {
					var got []*int32
					_, err := arrSchema.Decode(wire, &got)
					return err
				})
				// A record with one array field has the array's own wire.
				recSchema := avro.MustParse(`{"type":"record","name":"manyBlocks","fields":[{"name":"xs","type":{"type":"array","items":"int"}}]}`)
				wantBlockCountLinear(t, "struct field []int32", item, func(wire []byte) error {
					var got struct {
						Xs []int32 `avro:"xs"`
					}
					_, err := recSchema.Decode(wire, &got)
					return err
				})
				wantBlockCountLinear(t, "struct field []*int32", item, func(wire []byte) error {
					var got struct {
						Xs []*int32 `avro:"xs"`
					}
					_, err := recSchema.Decode(wire, &got)
					return err
				})
			}
		})
	}
}

// The same foreign framings inside a skipped field: the skip path has its
// own block walker, including the byte-size fast-skip, and that walker must
// consume every variant exactly.
func TestMatrix_ForeignFramingThroughSkip(t *testing.T) {
	wSchema := `{"type":"record","name":"R","fields":[
		{"name":"drop","type":{"type":"array","items":"string"}},
		{"name":"keep","type":"int"}]}`
	rSchema := `{"type":"record","name":"R","fields":[
		{"name":"keep","type":"int"}]}`
	w := avro.MustParse(wSchema)
	r := avro.MustParse(rSchema)
	res := avrotest.MustResolve(t, w, r)
	strSchema := avro.MustParse(`"string"`)
	var items [][]byte
	for _, s := range []string{"x", "yy", "zzz"} {
		b, _ := strSchema.AppendEncode(nil, s)
		items = append(items, b)
	}
	keepWire, _ := avro.MustParse(`"int"`).AppendEncode(nil, int32(42))
	for name, arrWire := range frameVariants(items) {
		wire := append(append([]byte{}, arrWire...), keepWire...)
		var got map[string]any
		if _, err := res.Decode(wire, &got); err != nil {
			t.Fatalf("skip %s: %v", name, err)
		}
		if got["keep"] != int32(42) {
			t.Fatalf("skip %s corrupted following field: %#v", name, got)
		}
	}
	// A writer from a SchemaCache walks its tree to decide whether it has an
	// array of zero-byte items. Without one, the skip jumps a byte-size block
	// by its size, so the one byte in each block below need not be a whole int.
	for _, c := range []struct {
		name, w, r string
		wire       []byte
	}{
		{"empty record",
			`{"type":"record","name":"S","fields":[{"name":"a","type":{"type":"array","items":"int"}},{"name":"e","type":{"type":"record","name":"E","fields":[]}},{"name":"b","type":"int"}]}`,
			`{"type":"record","name":"S","fields":[{"name":"e","type":{"type":"record","name":"E","fields":[]}},{"name":"b","type":"int"}]}`,
			[]byte{0x01, 0x02, 0xff, 0x00, 0x04}},
		{"named type used twice",
			`{"type":"record","name":"S","fields":[{"name":"a","type":{"type":"array","items":"int"}},{"name":"e","type":{"type":"fixed","name":"E","size":1}},{"name":"f","type":"E"},{"name":"b","type":"int"}]}`,
			`{"type":"record","name":"S","fields":[{"name":"e","type":{"type":"fixed","name":"E","size":1}},{"name":"f","type":"E"},{"name":"b","type":"int"}]}`,
			[]byte{0x01, 0x02, 0xff, 0x00, 0x07, 0x07, 0x04}},
	} {
		var cache avro.SchemaCache
		cw, err := cache.Parse(c.w)
		if err != nil {
			t.Fatal(err)
		}
		cres := avrotest.MustResolve(t, cw, avro.MustParse(c.r))
		var got map[string]any
		if _, err := cres.Decode(c.wire, &got); err != nil || got["b"] != int32(2) {
			t.Errorf("%s: got %v, %v; want b 2", c.name, got, err)
		}
	}
}

// Multi-block array wires into fixed-size Go array targets: the
// remaining-capacity bound in deserFixedArray (count > arrLen-idx) is only
// distinguishable from a broken one once idx > 0, i.e. on the second block,
// because at idx=0 the subtraction is inert. A second block that over-claims
// must error ("got more"), never walk past the array end; an exact
// multi-block fill must succeed; an under-fill must report the shortfall.
// Single-block over-counts cannot pin this bound.
func TestMatrix_MultiBlockIntoFixedArray(t *testing.T) {
	s := avro.MustParse(`{"type":"array","items":"int"}`)
	item := func(v int64) []byte { return putZigzag(nil, v) }
	wire := func(blocks ...[]byte) []byte {
		var w []byte
		for _, b := range blocks {
			w = append(w, b...)
		}
		return append(w, 0x00)
	}
	block := func(items ...[]byte) []byte {
		b := putZigzag(nil, int64(len(items)))
		for _, it := range items {
			b = append(b, it...)
		}
		return b
	}

	t.Run("exact-fill-across-blocks", func(t *testing.T) {
		var out [2]int32
		w := wire(block(item(7)), block(item(8)))
		if _, err := s.Decode(w, &out); err != nil {
			t.Fatalf("two 1-item blocks into [2]int32: %v", err)
		}
		if out != [2]int32{7, 8} {
			t.Fatalf("got %v", out)
		}
	})
	t.Run("second-block-overclaims", func(t *testing.T) {
		var out [2]int32
		w := wire(block(item(7)), block(item(8), item(9)))
		if _, err := s.Decode(w, &out); err == nil {
			t.Fatal("3 items across blocks into [2]int32 must error, not panic")
		}
	})
	t.Run("underfill-reports-shortfall", func(t *testing.T) {
		var out [2]int32
		w := wire(block(item(7)))
		if _, err := s.Decode(w, &out); err == nil {
			t.Fatal("1 item into [2]int32 must error")
		}
	})
	// The zero-byte items of a leave room under the cap for the one item of
	// b's second block that fits, and that block claims two.
	t.Run("second-block-overclaims-at-the-zero-byte-cap", func(t *testing.T) {
		r := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"a","type":{"type":"array","items":"null"}},{"name":"b","type":{"type":"array","items":"null"}}]}`)
		w := append(putZigzag(nil, 1<<20-2), 0)
		w = append(putZigzag(putZigzag(w, 1), 2), 0)
		var out struct {
			A []struct{}  `avro:"a"`
			B [2]struct{} `avro:"b"`
		}
		if _, err := r.Decode(w, &out); err == nil || !strings.Contains(err.Error(), "got more") {
			t.Fatalf("3 null items across blocks into [2]struct{}: %v, want got more", err)
		}
	})
	t.Run("json-parity", func(t *testing.T) {
		var out [2]int32
		if err := s.DecodeJSON([]byte(`[7,8]`), &out); err != nil {
			t.Fatalf("JSON exact fill: %v", err)
		}
		if err := s.DecodeJSON([]byte(`[7,8,9]`), &out); err == nil {
			t.Fatal("JSON 3 items into [2]int32 must error")
		}
		if err := s.DecodeJSON([]byte(`[7]`), &out); err == nil {
			t.Fatal("JSON 1 item into [2]int32 must error")
		}
	})
}

// ---------- matrix_fuzz_test.go ----------

// FuzzMatrixCore bridges the curated matrix and the fuzzer: the fuzz input
// selects a (fragment, context, value) cell and supplies wire mutations. CI
// fuzz time then explores cell combinations and hostile-byte interactions the
// curated sweeps don't enumerate. The relational core invariants must hold
// for every selected cell; mutated wires must never panic the decoder.
func FuzzMatrixCore(f *testing.F) {
	frags := matFrags()
	ctxs := matCtxs()
	f.Add(uint8(0), uint8(0), uint8(0), []byte{})
	f.Add(uint8(3), uint8(8), uint8(1), []byte{0x00, 0xFF})
	f.Add(uint8(10), uint8(4), uint8(0), []byte{0x80, 0x80, 0x80})
	f.Fuzz(func(t *testing.T, fi, ci, vi uint8, mut []byte) {
		fr := frags[int(fi)%len(frags)]
		cx := ctxs[int(ci)%len(ctxs)]
		if cx.skip != nil && cx.skip(fr.kind) {
			return
		}
		u := &uniq{}
		schemaJSON := cx.schema(fr.schema(u), fr.kind, u)
		v := fr.values[int(vi)%len(fr.values)]
		vin := cx.wrap(v)

		s, err := avro.Parse(schemaJSON)
		if err != nil {
			t.Fatalf("matrix schema failed to parse: %v\n%s", err, schemaJSON)
		}
		w1, err := s.AppendEncode(nil, vin)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		var a1 any
		avrotest.MustDecode(t, s, w1, &a1)
		w2, err := s.AppendEncode(nil, a1)
		if err != nil || string(w2) != string(w1) {
			t.Fatalf("re-encode unstable: err=%v\n w1=%x\n w2=%x\nschema: %s", err, w1, w2, schemaJSON)
		}

		// Fuzz-driven hostile mutation: XOR the fuzzer's bytes over the
		// valid wire and decode. Errors are fine, panics are findings
		// (the fuzz engine catches them itself).
		if len(mut) > 0 && len(w1) > 0 {
			hostile := append([]byte{}, w1...)
			for i, b := range mut {
				hostile[i%len(hostile)] ^= b
			}
			var sink any
			_, _ = s.Decode(hostile, &sink)
			_ = s.DecodeJSON(hostile, &sink)
		}
	})
}

// ---------- matrix_hostile_test.go ----------

// ---------------------------------------------------------------------------
// Hostile-wire matrix: deterministic, exhaustive truncation and per-byte
// corruption of every composed schema's valid wire. Unlike fuzzing (random
// sampling), every prefix and every single-byte mutant of every cell runs
// on every test execution. The invariant is defensive: never panic, and leave
// the input as it was. A typed twin, a Go type for the schema, must also reach
// the same verdict, rest, and value as an any, since the typed decoders (the
// unsafe struct paths among them) are separate code from the any decoders.
// ---------------------------------------------------------------------------

// hostileDecode decodes wire with s into an any and, when twin is not nil,
// into a new twin. We compare the two values by encoding each with plain and
// decoding the results with plain into an any. plain is s, or the reader
// schema when s is resolved, since a resolved schema decodes the writer's
// bytes.
func hostileDecode(t *testing.T, s, plain *avro.Schema, schemaJSON string, twin reflect.Type, wire []byte, what string) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("PANIC decoding %s of schema %s: %v\nwire: %x", what, schemaJSON, r, wire)
		}
	}()
	in := bytes.Clone(wire)
	var sink any
	rest, err := s.Decode(wire, &sink)
	if !bytes.Equal(wire, in) {
		t.Fatalf("decoding %s of schema %s wrote into the input:\nbefore: %x\nafter:  %x", what, schemaJSON, in, wire)
	}
	if twin == nil {
		return
	}
	typed := reflect.New(twin)
	trest, terr := s.Decode(wire, typed.Interface())
	if !bytes.Equal(wire, in) {
		t.Fatalf("decoding %s of schema %s into %s wrote into the input:\nbefore: %x\nafter:  %x", what, schemaJSON, twin, in, wire)
	}
	if (err == nil) != (terr == nil) {
		t.Fatalf("decoding %s of schema %s: any and %s disagree:\n  any: %v\ntyped: %v\nwire: %x", what, schemaJSON, twin, err, terr, wire)
	}
	if err != nil {
		return
	}
	if len(rest) != len(trest) {
		t.Fatalf("decoding %s of schema %s: any leaves %d bytes, %s leaves %d\nwire: %x", what, schemaJSON, len(rest), twin, len(trest), wire)
	}
	wa, aerr := plain.AppendEncode(nil, sink)
	wt, terr := plain.AppendEncode(nil, typed.Interface())
	if (aerr == nil) != (terr == nil) {
		t.Fatalf("decoding %s of schema %s: the any and the %s encode differently:\n  any: %v\ntyped: %v\nwire: %x", what, schemaJSON, twin, aerr, terr, wire)
	}
	if aerr != nil {
		return
	}
	var ba, bt any
	avrotest.MustDecode(t, plain, wa, &ba)
	avrotest.MustDecode(t, plain, wt, &bt)
	if !matEqual(ba, bt) {
		t.Fatalf("decoding %s of schema %s: any and %s hold different values:\n  any: %#v\ntyped: %#v\nwire: %x", what, schemaJSON, twin, ba, bt, wire)
	}
}

// hostileTwin returns the Go type a typed twin decodes matFrags fragment fr
// into, at matCtxs context cx, or nil for the multi-branch union, which has
// no Go type but any.
func hostileTwin(t *testing.T, fr, cx string) reflect.Type {
	t.Helper()
	field := func(name, tag string, typ reflect.Type) reflect.StructField {
		return reflect.StructField{Name: name, Type: typ, Tag: reflect.StructTag(`avro:"` + tag + `"`)}
	}
	var leaf reflect.Type
	switch fr {
	case "null":
		leaf = reflect.TypeFor[*struct{}]()
	case "boolean":
		leaf = reflect.TypeFor[bool]()
	case "int":
		leaf = reflect.TypeFor[int32]()
	case "long":
		leaf = reflect.TypeFor[int64]()
	case "float":
		leaf = reflect.TypeFor[float32]()
	case "double":
		leaf = reflect.TypeFor[float64]()
	case "string", "enum3", "enum1", "uuid-string":
		leaf = reflect.TypeFor[string]()
	case "bytes":
		leaf = reflect.TypeFor[[]byte]()
	case "fixed0":
		leaf = reflect.TypeFor[[0]byte]()
	case "fixed1":
		leaf = reflect.TypeFor[[1]byte]()
	case "fixed16", "uuid-fixed":
		leaf = reflect.TypeFor[[16]byte]()
	case "date", "timestamp-millis", "timestamp-micros", "timestamp-nanos", "local-ts-millis":
		leaf = reflect.TypeFor[time.Time]()
	case "time-millis", "time-micros":
		leaf = reflect.TypeFor[time.Duration]()
	case "decimal-bytes", "decimal-fixed", "big-decimal":
		leaf = reflect.TypeFor[*big.Rat]()
	case "duration":
		leaf = reflect.TypeFor[avro.Duration]()
	case "rec2":
		leaf = reflect.StructOf([]reflect.StructField{field("X", "x", reflect.TypeFor[int32]()), field("Y", "y", reflect.TypeFor[string]())})
	case "rec0":
		leaf = reflect.TypeFor[struct{}]()
	case "arr-int":
		leaf = reflect.TypeFor[[]int32]()
	case "map-str":
		leaf = reflect.TypeFor[map[string]string]()
	default:
		t.Fatalf("fragment %q has no typed twin; add one", fr)
	}
	str := reflect.TypeFor[string]()
	switch cx {
	case "top":
		return leaf
	case "field":
		return reflect.StructOf([]reflect.StructField{field("F", "f", leaf)})
	case "field-mid":
		return reflect.StructOf([]reflect.StructField{
			field("A", "a", reflect.TypeFor[int32]()), field("F", "f", leaf), field("Z", "z", str)})
	case "field-deep3":
		inner := reflect.StructOf([]reflect.StructField{field("F", "f", leaf)})
		mid := reflect.StructOf([]reflect.StructField{field("M", "m", inner), field("N", "n", reflect.TypeFor[int64]())})
		return reflect.StructOf([]reflect.StructField{field("O", "o", mid)})
	case "array":
		return reflect.SliceOf(leaf)
	case "array-of-array":
		return reflect.SliceOf(reflect.SliceOf(leaf))
	case "map":
		return reflect.MapOf(str, leaf)
	case "map-of-array":
		return reflect.MapOf(str, reflect.SliceOf(leaf))
	case "nullfirst-union", "nullsecond-union":
		return reflect.PointerTo(leaf)
	case "multibranch-union":
		return nil
	case "array-of-nullunion":
		return reflect.SliceOf(reflect.PointerTo(leaf))
	case "map-of-nullunion":
		return reflect.MapOf(str, reflect.PointerTo(leaf))
	case "field-nullunion":
		return reflect.StructOf([]reflect.StructField{field("U", "u", reflect.PointerTo(leaf))})
	}
	t.Fatalf("context %q has no typed twin; add one", cx)
	return nil
}

func hostileDecodeJSON(t *testing.T, s *avro.Schema, schemaJSON string, j []byte, what string) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("PANIC json-decoding %s of schema %s: %v\ninput: %q", what, schemaJSON, r, j)
		}
	}()
	var sink any
	_ = s.DecodeJSON(j, &sink)
}

func TestMatrix_HostileTruncationAndCorruption(t *testing.T) {
	t.Parallel()
	frags := matFrags()
	ctxs := matCtxs()
	for _, fr := range frags {
		for _, cx := range ctxs {
			if cx.skip != nil && cx.skip(fr.kind) {
				continue
			}
			t.Run(fr.label+"/"+cx.label, func(t *testing.T) {
				u := &uniq{}
				schemaJSON := cx.schema(fr.schema(u), fr.kind, u)
				s := avrotest.MustParse(t, schemaJSON)
				vin := cx.wrap(fr.values[0])
				w1 := avrotest.MustAppendEncode(t, s, nil, vin)
				j1 := avrotest.MustAppendEncodeJSON(t, s, nil, vin)
				twin := hostileTwin(t, fr.label, cx.label)

				// The valid wire, then every strict prefix of it.
				for i := 0; i <= len(w1); i++ {
					hostileDecode(t, s, s, schemaJSON, twin, w1[:i], fmt.Sprintf("prefix[:%d]", i))
				}
				// Every single-byte mutant (three mutations per position).
				mut := make([]byte, len(w1))
				for i := 0; i < len(w1); i++ {
					for _, b := range []byte{0x00, 0xFF, w1[i] + 1} {
						copy(mut, w1)
						mut[i] = b
						hostileDecode(t, s, s, schemaJSON, twin, mut, fmt.Sprintf("mutant[%d]=%#x", i, b))
					}
				}
				// JSON prefixes (capped, since JSON wires can be longer).
				step := 1
				if len(j1) > 64 {
					step = len(j1) / 64
				}
				for i := 0; i < len(j1); i += step {
					hostileDecodeJSON(t, s, schemaJSON, j1[:i], fmt.Sprintf("jsonprefix[:%d]", i))
				}
				// JSON single-byte mutants (same cap).
				jmut := make([]byte, len(j1))
				for i := 0; i < len(j1); i += step {
					for _, b := range []byte{0x00, '{', '"'} {
						copy(jmut, j1)
						jmut[i] = b
						hostileDecodeJSON(t, s, schemaJSON, jmut, fmt.Sprintf("jsonmutant[%d]=%#x", i, b))
					}
				}
			})
		}
	}
}

// The same defensive sweep through resolved schemas: promotion wrappers and
// skip paths get the hostile bytes too. A dropped trailing field makes the
// skip path consume the mutated region.
func TestMatrix_HostileThroughResolution(t *testing.T) {
	wSchema := `{"type":"record","name":"R","fields":[
		{"name":"keep","type":"int"},
		{"name":"drop","type":{"type":"array","items":["null","string",{"type":"record","name":"N","fields":[
			{"name":"v","type":"long"},{"name":"next","type":["null","N"],"default":null}]}]}},
		{"name":"tail","type":"string"}]}`
	rSchema := `{"type":"record","name":"R","fields":[
		{"name":"keep","type":"long"},
		{"name":"tail","type":"string"}]}`
	w := avro.MustParse(wSchema)
	r := avro.MustParse(rSchema)
	res := avrotest.MustResolve(t, w, r)
	vin := map[string]any{
		"keep": int32(7),
		"drop": []any{
			nil, "s",
			map[string]any{"v": int64(1), "next": map[string]any{"v": int64(2), "next": nil}},
		},
		"tail": "end",
	}
	w1 := avrotest.MustAppendEncode(t, w, nil, vin)
	twin := reflect.TypeFor[struct {
		Keep int64  `avro:"keep"`
		Tail string `avro:"tail"`
	}]()
	for i := 0; i <= len(w1); i++ {
		hostileDecode(t, res, r, "resolved(R)", twin, w1[:i], fmt.Sprintf("prefix[:%d]", i))
	}
	mut := make([]byte, len(w1))
	for i := 0; i < len(w1); i++ {
		for _, b := range []byte{0x00, 0xFF, w1[i] + 1} {
			copy(mut, w1)
			mut[i] = b
			hostileDecode(t, res, r, "resolved(R)", twin, mut, fmt.Sprintf("mutant[%d]=%#x", i, b))
		}
	}
}

// ---------- matrix_hostile_size_test.go ----------

// ---------------------------------------------------------------------------
// Hostile-size rejection axis: megabyte-scale wrong values driven at every
// encode arm. The rejection itself is correctness; the DoS posture the axis
// adds is that the error message is bounded, with no echoing of the hostile
// input back. That bound is the trunc-helper contract.
// ---------------------------------------------------------------------------

func TestMatrix_HostileSizeRejects(t *testing.T) {
	bigStr := strings.Repeat("x", 1<<20)
	bigBytes := []byte(bigStr)
	bigNum := json.Number(strings.Repeat("9", 1<<20))
	bigKeyMap := map[string]any{bigStr: int32(1)}

	cases := []struct {
		label  string
		schema string
		bad    any
	}{
		{"string-into-int", `"int"`, bigStr},
		{"bytes-into-long", `"long"`, bigBytes},
		{"string-into-boolean", `"boolean"`, bigStr},
		{"hugenum-into-int", `"int"`, bigNum},
		{"hugenum-into-long", `"long"`, bigNum},
		{"hugenum-into-float", `"float"`, bigNum},
		{"hugenum-into-timestamp", `{"type":"long","logicalType":"timestamp-millis"}`, bigNum},
		{"string-into-fixed16", `{"type":"fixed","name":"HF","size":16}`, bigStr},
		{"bytes-into-fixed16", `{"type":"fixed","name":"HF","size":16}`, bigBytes},
		{"symbol-into-enum", `{"type":"enum","name":"HE","symbols":["A","B"]}`, bigStr},
		{"hugenum-into-decimal", `{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}`, bigNum},
		{"string-into-array", `{"type":"array","items":"int"}`, bigStr},
		{"hugekey-into-record", `{"type":"record","name":"HR","fields":[{"name":"a","type":"int"}]}`, bigKeyMap},
		{"string-into-nullunion", `["null","int"]`, bigStr},
		{"string-into-uuid-fixed", `{"type":"fixed","name":"HU","size":16,"logicalType":"uuid"}`, bigStr},
	}
	const maxErrLen = 2 << 10

	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			s := avro.MustParse(c.schema)

			_, err := s.AppendEncode(nil, c.bad)
			if err == nil {
				t.Fatalf("hostile value unexpectedly accepted (binary)")
			}
			if n := len(err.Error()); n > maxErrLen {
				t.Errorf("binary reject error echoes hostile input: %d bytes", n)
			}

			_, jerr := s.AppendEncodeJSON(nil, c.bad)
			if jerr == nil {
				t.Fatalf("hostile value unexpectedly accepted (JSON)")
			}
			if n := len(jerr.Error()); n > maxErrLen {
				t.Errorf("JSON reject error echoes hostile input: %d bytes", n)
			}
			if err.Error() != jerr.Error() {
				t.Errorf("binary error %v, JSON error %v", err, jerr)
			}
		})
	}
}

// Hostile-size decode-target rejects: a valid small wire decoded into a
// mismatched target must reject with a bounded message too. That is the wire
// side of the same posture; the wire itself is small, so message size is what
// is interesting.
func TestMatrix_HostileSizeDecodeMessages(t *testing.T) {
	s := avro.MustParse(`"string"`)
	big := strings.Repeat("y", 1<<20)
	wire := avrotest.MustAppendEncode(t, s, nil, big)
	// Decoding a 1 MiB string wire into an int target: the rejection must
	// not echo the megabyte of wire content.
	var i int32
	_, derr := s.Decode(wire, &i)
	if derr == nil {
		t.Fatal("string wire into int target unexpectedly accepted")
	}
	if n := len(derr.Error()); n > 2<<10 {
		t.Errorf("decode reject error echoes wire content: %d bytes", n)
	}
}

// ---------- matrix_json_strictness_parity_test.go ----------

// ---------------------------------------------------------------------------
// JSON strictness-parity net: the standing guard for the "skip path is a second
// parser" class.
//
// DecodeJSON has two JSON parsers: the value path for known reader fields,
// fully validating, and the skip path for unknown ones (json_scan.skipValue).
// Whether a byte sequence is "valid JSON" must NOT depend on which one
// processes it. The skip path silently drifted lax, accepting 1.2.3, "\q", [}]
// and missing commas, because every strictness test drove only the value path.
// Same shape as the reflect/unsafe encode twins: two paths that must agree,
// tested on one.
//
// Our invariant is calibration-free: per fragment, the skip-path verdict must
// equal the value-path verdict. The fragment's static type matches the known
// field's schema, so a difference can only come from JSON-grammar strictness,
// the skip path being schema-less. We drive the corpus both as a leaf field and
// nested inside a skipped container, reaching the skip's validation there.
// ---------------------------------------------------------------------------

func TestMatrix_JSONStrictnessParityKnownVsSkip(t *testing.T) {
	// We pair each fragment with a reader field type that accepts its
	// well-formed form. Any known-vs-skip verdict difference is then
	// purely a JSON-grammar-strictness difference.
	corpus := []struct {
		frag      string
		knownType string
	}{
		// numbers (malformed + valid) against "double"
		{`1.2.3`, `"double"`}, {`1e`, `"double"`}, {`5.`, `"double"`}, {`01`, `"double"`},
		{`-`, `"double"`}, {`.5`, `"double"`}, {`1.`, `"double"`}, {`1e+`, `"double"`},
		{`-3.14e10`, `"double"`}, {`0`, `"double"`}, {`0.5`, `"double"`}, {`123`, `"double"`},
		// strings (malformed + valid) against "string"
		{`"\q"`, `"string"`}, {`"\x41"`, `"string"`}, {`"\u00"`, `"string"`}, {`"abc`, `"string"`},
		{`"ok"`, `"string"`}, {`"A"`, `"string"`}, {`"with \"quote\""`, `"string"`}, {`""`, `"string"`},
		// arrays (malformed + valid) against array<long>
		{`[}]`, `{"type":"array","items":"long"}`},
		{`[1 2 3]`, `{"type":"array","items":"long"}`},
		{`[1,2,]`, `{"type":"array","items":"long"}`},
		{`[,1]`, `{"type":"array","items":"long"}`},
		{`[1,2,3]`, `{"type":"array","items":"long"}`},
		{`[]`, `{"type":"array","items":"long"}`},
		// objects/maps (malformed + valid) against map<long>
		{`{]}`, `{"type":"map","values":"long"}`},
		{`{"a" 1}`, `{"type":"map","values":"long"}`},
		{`{"a"::1}`, `{"type":"map","values":"long"}`},
		{`{"a":1,}`, `{"type":"map","values":"long"}`},
		{`{a:1}`, `{"type":"map","values":"long"}`},
		{`{"a":1}`, `{"type":"map","values":"long"}`},
		{`{}`, `{"type":"map","values":"long"}`},
		// booleans / null
		{`true`, `"boolean"`}, {`tru`, `"boolean"`}, {`null`, `["null","long"]`},
	}

	for _, c := range corpus {
		t.Run(c.frag, func(t *testing.T) {
			// Reader A knows field "f" (value path); reader B does NOT, so "f"
			// is skipped (skip path). Same document fed to both.
			known := avro.MustParse(fmt.Sprintf(
				`{"type":"record","name":"R","fields":[{"name":"f","type":%s}]}`, c.knownType))
			skip := avro.MustParse(
				`{"type":"record","name":"R","fields":[{"name":"other","type":["null","long"],"default":null}]}`)

			doc := []byte(fmt.Sprintf(`{"f":%s}`, c.frag))
			var a, b any
			valueRejects := known.DecodeJSON(doc, &a) != nil
			skipRejects := skip.DecodeJSON(doc, &b) != nil

			if valueRejects != skipRejects {
				t.Fatalf("STRICTNESS DIVERGENCE for %s: value-path rejects=%v, skip-path rejects=%v (the two JSON parsers disagree)",
					c.frag, valueRejects, skipRejects)
			}

			// Cross-check the verdict against encoding/json for the leaf
			// fragment, so the parity isn't "both wrong the same way".
			if jv := json.Valid([]byte(c.frag)); jv == valueRejects {
				t.Errorf("%s: json.Valid=%v but DecodeJSON value-path rejects=%v — both twmb parsers may agree but disagree with stdlib",
					c.frag, jv, valueRejects)
			}
		})
	}
}

// TestMatrix_JSONStrictnessParityNested drives the same corpus nested inside a
// skipped container, exercising the skip of a nested array and object. The
// malformed fragment sits one level down in an unknown field.
func TestMatrix_JSONStrictnessParityNested(t *testing.T) {
	skip := avro.MustParse(
		`{"type":"record","name":"R","fields":[{"name":"keep","type":"long"}]}`)

	frags := []struct {
		frag      string
		malformed bool
	}{
		{`1.2.3`, true}, {`"\q"`, true}, {`[}]`, true}, {`{"a" 1}`, true}, {`[1,2,]`, true},
		{`42`, false}, {`"ok"`, false}, {`[1,2,3]`, false}, {`{"a":1}`, false},
	}
	for _, c := range frags {
		t.Run(c.frag, func(t *testing.T) {
			// The malformed fragment is the value of an unknown field's
			// nested array and object. The skip must validate it there.
			for _, wrap := range []string{
				`{"keep":1,"x":[%s]}`,     // inside skipped array
				`{"keep":1,"x":{"y":%s}}`, // inside skipped object
				`{"keep":1,"x":[[%s]]}`,   // doubly nested
			} {
				doc := []byte(fmt.Sprintf(wrap, c.frag))
				var out any
				err := skip.DecodeJSON(doc, &out)
				if c.malformed && err == nil {
					t.Errorf("nested skipped malformed %s in %q ACCEPTED (skip recursion not validating)", c.frag, wrap)
				}
				if !c.malformed && err != nil {
					t.Errorf("nested skipped valid %s in %q REJECTED: %v", c.frag, wrap, err)
				}
			}
		})
	}
}

// ---------- matrix_jsonnumber_test.go ----------

// ---------------------------------------------------------------------------
// Generative json.Number policy net.
//
// The documented policy (doc.go "Encoding from JSON input"): json.Number is a
// numeric carrier, accepted for numeric Avro types and their logical variants,
// rejected for stringy types on both encode and decode. Map keys are the one
// content-validated exception. Before this net that policy was asserted only by
// ~12 hand-written pins at specific call sites. Neutering any single guard was
// caught only by those pins, with the combinatorial matrix, property and
// invariant nets all staying green. The matrix carried json.Number as a numeric
// accept target but never swept the reject direction across positions.
//
// We sweep the policy as a cross-product: {numeric, stringy} schema x {top,
// field, array-item, map-value} position x {encode-source, decode-target} x
// {binary, JSON} wire. Numeric cells must accept and round-trip; stringy cells
// must reject on both wires. New fragments or positions inherit the invariant.
// ---------------------------------------------------------------------------

var jnNumericSchemas = []struct {
	label  string
	schema string
}{
	{"int", `"int"`},
	{"long", `"long"`},
	{"float", `"float"`},
	{"double", `"double"`},
	{"date", `{"type":"int","logicalType":"date"}`},
	{"time-millis", `{"type":"int","logicalType":"time-millis"}`},
	{"timestamp-millis", `{"type":"long","logicalType":"timestamp-millis"}`},
	{"timestamp-micros", `{"type":"long","logicalType":"timestamp-micros"}`},
	// decimal/big-decimal are the exempt bytes-backed case: json.Number
	// carries the RatString, RFC-8259-valid by construction, so they are
	// numeric-accept, not stringy-reject. scale 0 / precision 18 lets the
	// integer content battery round-trip exactly.
	{"decimal", `{"type":"bytes","logicalType":"decimal","precision":18,"scale":0}`},
	{"decimal-fixed", `{"type":"fixed","name":"JNDF","size":9,"logicalType":"decimal","precision":18,"scale":0}`},
	{"big-decimal", `{"type":"bytes","logicalType":"big-decimal"}`},
}

var jnStringySchemas = []struct {
	label  string
	schema string
}{
	{"string", `"string"`},
	{"bytes", `"bytes"`},
	{"fixed", `{"type":"fixed","name":"JNF","size":2}`},
	{"enum", `{"type":"enum","name":"JNE","symbols":["A","B"]}`},
}

// jnPositions wrap a leaf schema and a leaf value into a composed schema and
// value. Each also describes how to build a typed decode target carrying
// json.Number at the leaf.
var jnPositions = []struct {
	label     string
	schema    func(leaf string) string
	encodeVal func(leaf any) any                 // leaf is a json.Number
	target    func(t reflect.Type) reflect.Value // ptr to a value with json.Number leaves
}{
	{"top",
		func(leaf string) string { return leaf },
		func(leaf any) any { return leaf },
		func(t reflect.Type) reflect.Value { return reflect.New(t) }},
	{"field",
		func(leaf string) string {
			return fmt.Sprintf(`{"type":"record","name":"JNR","fields":[{"name":"f","type":%s}]}`, leaf)
		},
		func(leaf any) any { return map[string]any{"f": leaf} },
		func(t reflect.Type) reflect.Value {
			return reflect.New(reflect.MapOf(reflect.TypeFor[string](), t))
		}},
	{"array-item",
		func(leaf string) string { return fmt.Sprintf(`{"type":"array","items":%s}`, leaf) },
		func(leaf any) any { return []any{leaf} },
		func(t reflect.Type) reflect.Value { return reflect.New(reflect.SliceOf(t)) }},
	{"map-value",
		func(leaf string) string { return fmt.Sprintf(`{"type":"map","values":%s}`, leaf) },
		func(leaf any) any { return map[string]any{"k": leaf} },
		func(t reflect.Type) reflect.Value {
			return reflect.New(reflect.MapOf(reflect.TypeFor[string](), t))
		}},
	// struct-field exercises the addressable unsafe struct-field fast path
	// (unsafe.go gates on stringFastPathEligible{Encode,Decode}). The
	// map/slice/typed-map targets above never reach that code path.
	{"struct-field",
		func(leaf string) string {
			return fmt.Sprintf(`{"type":"record","name":"JNSR","fields":[{"name":"f","type":%s}]}`, leaf)
		},
		func(leaf any) any {
			st := reflect.StructOf([]reflect.StructField{
				{Name: "F", Type: reflect.TypeOf(leaf), Tag: `avro:"f"`},
			})
			p := reflect.New(st) // pointer -> addressable -> unsafe encode path
			p.Elem().Field(0).Set(reflect.ValueOf(leaf))
			return p.Interface()
		},
		func(t reflect.Type) reflect.Value {
			st := reflect.StructOf([]reflect.StructField{
				{Name: "F", Type: t, Tag: `avro:"f"`},
			})
			return reflect.New(st) // addressable struct -> unsafe path
		}},
	// nullable-union exercises union branch dispatch: a numeric branch must
	// accept json.Number; a stringy-only union must reject it.
	{"nullable-union",
		func(leaf string) string { return fmt.Sprintf(`["null",%s]`, leaf) },
		func(leaf any) any { return leaf },
		func(t reflect.Type) reflect.Value { return reflect.New(reflect.PointerTo(t)) }},
}

func TestMatrix_JSONNumberPolicy(t *testing.T) {
	jnType := reflect.TypeFor[json.Number]()

	for _, pos := range jnPositions {
		// ---- numeric schemas: json.Number must accept (encode + decode). ----
		for _, sc := range jnNumericSchemas {
			t.Run("numeric/"+sc.label+"/"+pos.label, func(t *testing.T) {
				s := avro.MustParse(pos.schema(sc.schema))
				in := pos.encodeVal(json.Number("42"))
				// Encode source: both wires must accept.
				wire, err := s.AppendEncode(nil, in)
				if err != nil {
					t.Fatalf("binary encode of json.Number source rejected for numeric schema: %v", err)
				}
				if _, err := s.AppendEncodeJSON(nil, in); err != nil {
					t.Fatalf("JSON encode of json.Number source rejected for numeric schema: %v", err)
				}
				// Decode target: a json.Number-leaf target must accept the
				// numeric wire on both formats.
				tgt := pos.target(jnType)
				if _, err := s.Decode(wire, tgt.Interface()); err != nil {
					t.Fatalf("binary decode into json.Number target rejected for numeric schema: %v", err)
				}
				jwire, _ := s.AppendEncodeJSON(nil, in)
				jtgt := pos.target(jnType)
				if err := s.DecodeJSON(jwire, jtgt.Interface()); err != nil {
					t.Fatalf("JSON decode into json.Number target rejected for numeric schema: %v", err)
				}
				if b, j := paritySnap(tgt), paritySnap(jtgt); b != j {
					t.Fatalf("binary decode gives %s, JSON %s", b, j)
				}

				// Resolved-decode path: a json.Number target must decode the
				// same through resolve.go's resolved deser, not just the
				// natural deser.
				if _, err := realResolve(t, pos.schema(sc.schema)).Decode(wire, pos.target(jnType).Interface()); err != nil {
					t.Fatalf("resolved decode into json.Number target rejected for numeric schema: %v", err)
				}

				// Non-numeric / malformed json.Number content must reject on
				// encode, by the type's RFC-8259 invariant: its underlying
				// string must be a valid number. This reaches the
				// content-validating arms, e.g. the decimal encode arm's
				// boundedRatFromString, which an integer-only battery never
				// touches. A numerically-valid value coerces identically with
				// or without the validation.
				for _, bad := range []string{"notanumber", "", "1.2.3"} {
					_, err := s.AppendEncode(nil, pos.encodeVal(json.Number(bad)))
					if err == nil {
						t.Errorf("binary encode of malformed json.Number(%q) ACCEPTED for numeric schema (must reject)", bad)
					}
					if _, jerr := s.AppendEncodeJSON(nil, pos.encodeVal(json.Number(bad))); fmt.Sprint(jerr) != fmt.Sprint(err) {
						t.Errorf("JSON encode of malformed json.Number(%q): %v, binary: %v", bad, jerr, err)
					}
				}

				// Content variety with a wire-stable round-trip: we encode
				// json.Number(content) -> decode into a json.Number target ->
				// re-encode, and that must reproduce the original wire. The check
				// is calibration-free, with no hardcoded expected string, since
				// date, timestamp and decimal each transform the content
				// differently. It catches content corruption a success-only
				// check misses: neutering the json.Number numeric-setter or
				// decimal arms lets decode still succeed but produce a wrong
				// value, which then re-encodes to different bytes.
				for _, content := range []string{"0", "-1", "127", "2147483647"} {
					cin := pos.encodeVal(json.Number(content))
					cw, cerr := s.AppendEncode(nil, cin)
					if cerr != nil {
						t.Errorf("encode json.Number(%q) rejected for numeric schema: %v", content, cerr)
						continue
					}
					ctgt := pos.target(jnType)
					if _, err := s.Decode(cw, ctgt.Interface()); err != nil {
						t.Errorf("decode json.Number(%q) wire into json.Number target failed: %v", content, err)
						continue
					}
					// Re-encode the decoded json.Number tree; must match cw.
					reW, reErr := s.AppendEncode(nil, ctgt.Elem().Interface())
					if reErr != nil {
						t.Errorf("re-encode of decoded json.Number(%q) failed: %v", content, reErr)
						continue
					}
					if !bytes.Equal(reW, cw) {
						t.Errorf("json.Number(%q) NOT wire-stable through json.Number target:\n in=%x\n out=%x", content, cw, reW)
					}
				}
			})
		}

		// ---- stringy schemas: json.Number must reject (encode + decode). ----
		for _, sc := range jnStringySchemas {
			t.Run("stringy/"+sc.label+"/"+pos.label, func(t *testing.T) {
				s := avro.MustParse(pos.schema(sc.schema))

				// Encode source: a json.Number leaf must be rejected on both
				// wires. It is a numeric carrier, so a text/binary target is
				// a type mismatch.
				in := pos.encodeVal(json.Number("42"))
				if _, err := s.AppendEncode(nil, in); err == nil {
					t.Errorf("binary encode of json.Number ACCEPTED for stringy schema %s (must reject)", sc.label)
				}
				if _, err := s.AppendEncodeJSON(nil, in); err == nil {
					t.Errorf("JSON encode of json.Number ACCEPTED for stringy schema %s (must reject)", sc.label)
				}

				// Decode target: a valid stringy wire decoded into a
				// json.Number leaf must reject on both wires. Build the wire
				// from a string-typed source the schema accepts.
				strLeaf := jnStringSample(sc.label)
				goodIn := pos.encodeVal(strLeaf)
				wire, err := s.AppendEncode(nil, goodIn)
				if err != nil {
					t.Fatalf("setup: encoding a valid stringy value failed: %v", err)
				}
				if _, err := s.Decode(wire, pos.target(jnType).Interface()); err == nil {
					t.Errorf("binary decode of stringy wire INTO json.Number target ACCEPTED for %s (must reject)", sc.label)
				}
				jwire, err := s.AppendEncodeJSON(nil, goodIn)
				if err != nil {
					t.Fatalf("setup: JSON-encoding a valid stringy value failed: %v", err)
				}
				if err := s.DecodeJSON(jwire, pos.target(jnType).Interface()); err == nil {
					t.Errorf("JSON decode of stringy wire INTO json.Number target ACCEPTED for %s (must reject)", sc.label)
				}
			})
		}
	}

	// ---- map[json.Number]V key: the documented content-validated exception. ----
	// Numeric-content keys round-trip; non-numeric keys reject, on both wires.
	t.Run("map-key-numeric-roundtrips", func(t *testing.T) {
		s := avro.MustParse(`{"type":"map","values":"int"}`)
		in := map[json.Number]int32{"7": 1, "42": 2}
		wire, err := s.AppendEncode(nil, in)
		if err != nil {
			t.Fatalf("encode map[json.Number]int32 with numeric keys: %v", err)
		}
		var out map[json.Number]int32
		if _, err := s.Decode(wire, &out); err != nil {
			t.Fatalf("decode into map[json.Number]int32: %v", err)
		}
		if out["7"] != 1 || out["42"] != 2 {
			t.Fatalf("map-key round-trip: %v", out)
		}
		// JSON parity.
		jwire, _ := s.AppendEncodeJSON(nil, in)
		var jout map[json.Number]int32
		if err := s.DecodeJSON(jwire, &jout); err != nil {
			t.Fatalf("JSON decode into map[json.Number]int32: %v", err)
		}
	})

	// map[json.Number]V with non-numeric key content must reject: this is
	// the per-key validation, distinct from the round-trip above, which
	// uses valid keys and passes regardless of the guard. A json.Number
	// whose underlying string is not a valid number violates the type's own
	// RFC 8259 contract, so it cannot be a map key.
	t.Run("map-key-nonnumeric-rejects", func(t *testing.T) {
		s := avro.MustParse(`{"type":"map","values":"int"}`)

		// Encode source: a non-numeric json.Number key rejects on both wires.
		bad := map[json.Number]int32{"notanumber": 1}
		if _, err := s.AppendEncode(nil, bad); err == nil {
			t.Error("binary encode of map[json.Number]int32 with non-numeric key ACCEPTED (must reject)")
		}
		if _, err := s.AppendEncodeJSON(nil, bad); err == nil {
			t.Error("JSON encode of map[json.Number]int32 with non-numeric key ACCEPTED (must reject)")
		}

		// Decode target: a valid map wire whose key is a non-numeric string,
		// decoded into map[json.Number]V, must reject, since the wire key has
		// no json.Number representation. The fast-path gate (deser.go:
		// mapTyp.Key() != jsonNumberType) routes that to the validating slow
		// loop, and we catch a neutered gate here.
		wire, err := s.AppendEncode(nil, map[string]int32{"notanumber": 5})
		if err != nil {
			t.Fatalf("setup: encode valid string-key map: %v", err)
		}
		var out map[json.Number]int32
		if _, err := s.Decode(wire, &out); err == nil {
			t.Error("binary decode of non-numeric-key wire INTO map[json.Number]int32 ACCEPTED (must reject)")
		}
		jwire, _ := s.AppendEncodeJSON(nil, map[string]int32{"notanumber": 5})
		var jout map[json.Number]int32
		if err := s.DecodeJSON(jwire, &jout); err == nil {
			t.Error("JSON decode of non-numeric-key wire INTO map[json.Number]int32 ACCEPTED (must reject)")
		}
	})
}

// TestMatrix_JSONNumbersFromOtherTools decodes numbers as other tools write
// them, and encodes what DecodeJSON gave. A round trip that starts from
// EncodeJSON never has a bare number for a decimal, and compares our encoder
// with our decoder. Here, the number alone says what must decode, and to what:
// an int or long takes a whole number in its range, and a float, a double, or a
// decimal takes any number.
func TestMatrix_JSONNumbersFromOtherTools(t *testing.T) {
	t.Parallel()
	a, b := 0.1, 0.2
	docs := map[string]bool{"-0": true, "9223372036854775807": true, "9223372036854775808": true, "-9223372036854775808": true, "1.000": true, "1E2": true, "12e-1": true}
	for _, f := range []float64{0, 1, -1, 1.5, a + b, 1.255, 1e15, 1e21, math.MaxInt32, math.MaxInt32 + 1, math.MinInt32, 1e-7, -2.5e-9} {
		marshaled, err := json.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		plain, exp := strconv.FormatFloat(f, 'f', -1, 64), strconv.FormatFloat(f, 'e', -1, 64)
		docs[string(marshaled)] = true       // Go, and JavaScript
		docs[fmt.Sprintf("%f", f)] = true    // C
		docs[fmt.Sprintf("%.17g", f)] = true // C, with the 17 digits that read a double back
		docs[plain], docs[exp] = true, true  // jq, and Python with an exponent
		if !strings.Contains(plain, ".") {   // Python, Java, and Ruby
			docs[plain+".0"] = true
		}
		mantissa, e, _ := strings.Cut(exp, "e") // Java with an exponent: 1.0E-7
		if !strings.Contains(mantissa, ".") {
			mantissa += ".0"
		}
		power, err := strconv.Atoi(e)
		if err != nil {
			t.Fatal(err)
		}
		docs[mantissa+"E"+strconv.Itoa(power)] = true
	}

	// leaf returns the number at the leaf of a target, as a *big.Rat.
	leaf := func(v reflect.Value) *big.Rat {
		for {
			switch x := v.Interface().(type) {
			case *big.Rat:
				return x
			case big.Rat:
				return &x
			}
			switch v.Kind() {
			case reflect.Pointer, reflect.Interface:
				v = v.Elem()
			case reflect.Map:
				v = v.MapIndex(v.MapKeys()[0])
			case reflect.Slice:
				v = v.Index(0)
			case reflect.Struct:
				v = v.Field(0)
			case reflect.Int32, reflect.Int64:
				return new(big.Rat).SetInt64(v.Int())
			case reflect.Float32, reflect.Float64:
				return new(big.Rat).SetFloat64(v.Float())
			case reflect.String:
				r, _ := new(big.Rat).SetString(v.String())
				return r
			default:
				t.Fatalf("no number in a %s", v.Type())
			}
		}
	}
	wraps := map[string][2]string{"field": {`{"f":`, `}`}, "struct-field": {`{"f":`, `}`}, "array-item": {`[`, `]`}, "map-value": {`{"k":`, `}`}}
	anyType, int64Type := reflect.TypeFor[any](), reflect.TypeFor[int64]()
	for _, sc := range jnNumericSchemas {
		if t.Failed() {
			break // one schema's failures are enough to read
		}
		targets := []reflect.Type{anyType, reflect.TypeFor[big.Rat](), reflect.TypeFor[string](), reflect.TypeFor[json.Number]()}
		bits, decimal := 0, false
		switch sc.label {
		case "int":
			bits, targets = 32, []reflect.Type{anyType, int64Type}
		case "long":
			bits, targets = 64, []reflect.Type{anyType, int64Type}
		case "date", "time-millis":
			bits, targets = 32, []reflect.Type{int64Type}
		case "timestamp-millis", "timestamp-micros":
			bits, targets = 64, []reflect.Type{int64Type}
		case "float", "double":
			targets = []reflect.Type{anyType, reflect.TypeFor[float64]()}
		default:
			decimal = true
		}
		for _, pos := range jnPositions {
			s := avro.MustParse(pos.schema(sc.schema))
			for doc := range docs {
				in := []byte(wraps[pos.label][0] + doc + wraps[pos.label][1])
				want, _ := new(big.Rat).SetString(doc)
				takes := true
				switch {
				case bits > 0:
					n := new(big.Int).Add(want.Num(), new(big.Int).Lsh(big.NewInt(1), uint(bits-1)))
					takes = want.IsInt() && n.Sign() >= 0 && n.BitLen() <= bits
				case sc.label == "float":
					f, _ := want.Float32()
					want.SetFloat64(float64(f))
				case sc.label == "double":
					f, _ := want.Float64()
					want.SetFloat64(f)
				}
				for _, typ := range targets {
					got := pos.target(typ)
					if err := s.DecodeJSON(in, got.Interface()); (err == nil) != takes {
						t.Errorf("%s, %s: DecodeJSON of %s into %s: got %v, want it to decode: %v", sc.label, pos.label, doc, typ, err, takes)
						continue
					} else if !takes {
						continue
					}
					if r := leaf(got); r == nil || r.Cmp(want) != 0 {
						t.Errorf("%s, %s: DecodeJSON of %s into %s gave %v, want %v", sc.label, pos.label, doc, typ, r, want)
					}
					if typ != anyType {
						continue
					}
					// What DecodeJSON gave must encode, and decode to the same
					// number from both wires. Encode takes for a decimal only
					// what fits its scale of 0 and precision of 18.
					fits := !decimal || sc.label == "big-decimal" || want.IsInt() && len(strings.TrimPrefix(want.Num().String(), "-")) <= 18
					wire, err := s.Encode(got.Elem().Interface())
					text, jerr := s.EncodeJSON(got.Elem().Interface())
					if (err == nil) != fits || (jerr == nil) != fits {
						t.Errorf("%s, %s: Encode and EncodeJSON of what DecodeJSON of %s gave: got %v and %v, want both to encode: %v", sc.label, pos.label, doc, err, jerr, fits)
						continue
					} else if !fits {
						continue
					}
					again, jagain := pos.target(typ), pos.target(typ)
					if _, err := s.Decode(wire, again.Interface()); err != nil || leaf(again).Cmp(want) != 0 {
						t.Errorf("%s, %s: %s came back from Encode as %v, %v", sc.label, pos.label, doc, leaf(again), err)
					}
					if err := s.DecodeJSON(text, jagain.Interface()); err != nil || leaf(jagain).Cmp(want) != 0 {
						t.Errorf("%s, %s: %s came back from EncodeJSON as %v, %v", sc.label, pos.label, doc, leaf(jagain), err)
					}
				}
			}
		}
	}
}

// jnStringSample returns a value the given stringy schema accepts, used to
// build a valid wire that is then (mis-)decoded into a json.Number target.
func jnStringSample(label string) any {
	switch label {
	case "bytes", "fixed":
		return []byte{0x41, 0x42}
	case "enum":
		return "A"
	default: // string
		return "ab"
	}
}

// ---------------------------------------------------------------------------
// Class-elimination differential net: a logical-on-numeric type must treat a
// json.Number encode source identically to its underlying numeric type.
//
// json.Number is a numeric carrier: its content must be a valid
// RFC 8259 number. A logical layered on a numeric base must never be more
// lenient about non-numeric content than the plain int/long it wraps. Our
// oracle is calibration-free, being the underlying numeric schema's own verdict
// for the same json.Number, so we keep no hardcoded "what is a number" list to
// rot.
//
// The discriminating input is content that is a valid temporal string but an
// invalid number. The date/timestamp encode string-convenience arms once fired
// for json.Number, whose Kind() is reflect.String, encoding it where the
// numeric twin rejects. A generic non-numeric battery never reaches that arm.
// ---------------------------------------------------------------------------
func TestMatrix_JSONNumberLogicalMatchesNumericTwin(t *testing.T) {
	logicals := []struct {
		label, schema, twin string
	}{
		{"date", `{"type":"int","logicalType":"date"}`, `"int"`},
		{"time-millis", `{"type":"int","logicalType":"time-millis"}`, `"int"`},
		{"time-micros", `{"type":"long","logicalType":"time-micros"}`, `"long"`},
		{"timestamp-millis", `{"type":"long","logicalType":"timestamp-millis"}`, `"long"`},
		{"timestamp-micros", `{"type":"long","logicalType":"timestamp-micros"}`, `"long"`},
		{"timestamp-nanos", `{"type":"long","logicalType":"timestamp-nanos"}`, `"long"`},
		{"local-timestamp-millis", `{"type":"long","logicalType":"local-timestamp-millis"}`, `"long"`},
		{"local-timestamp-micros", `{"type":"long","logicalType":"local-timestamp-micros"}`, `"long"`},
		{"local-timestamp-nanos", `{"type":"long","logicalType":"local-timestamp-nanos"}`, `"long"`},
	}
	// valid-number (both accept), then two temporal-shaped strings that are
	// invalid numbers. Those two are the discriminators and both must reject
	// after the fix. Garbage makes both reject via the numeric parser anyway.
	contents := []string{"19723", "2024-01-01", "2024-01-01T00:00:00Z", "xyz"}

	// verdicts returns whether (binary, JSON) encode of val against schemaJSON
	// succeeds.
	verdicts := func(schemaJSON string, val any) (binOK, jsonOK bool) {
		s := avro.MustParse(schemaJSON)
		_, be := s.AppendEncode(nil, val)
		_, je := s.AppendEncodeJSON(nil, val)
		return be == nil, je == nil
	}

	// Reuse jnPositions for the encode-context axis (top / record field /
	// array element / map value / addressable struct field / nullable-union
	// branch). A json.Number at a struct field or container element can reach
	// a different encode path than a top-level value.
	for _, pos := range jnPositions {
		for _, lg := range logicals {
			for _, content := range contents {
				t.Run(pos.label+"/"+lg.label+"/"+content, func(t *testing.T) {
					val := pos.encodeVal(json.Number(content))
					logBin, logJSON := verdicts(pos.schema(lg.schema), val)
					twBin, twJSON := verdicts(pos.schema(lg.twin), val)
					if logBin != twBin {
						t.Errorf("binary encode verdict divergence: %s(json.Number(%q))=%v but numeric twin %s=%v — a logical must match its numeric base for a json.Number source",
							lg.label, content, logBin, lg.twin, twBin)
					}
					if logJSON != twJSON {
						t.Errorf("JSON encode verdict divergence: %s(json.Number(%q))=%v but numeric twin %s=%v",
							lg.label, content, logJSON, lg.twin, twJSON)
					}
				})
			}
		}
	}
}

// ---------- matrix_logical_bounds_test.go ----------

// ---------------------------------------------------------------------------
// Logical-type boundary axis: every time/decimal logical at the edges of its
// representable range. Two relational invariants, no policy assumptions:
//
//   - known-good extremes round-trip exactly (typed in, typed out, both
//     wires, byte-stable re-encode).
//   - for raw boundary wires (MaxInt64/MinInt64 and ±1 around each unit
//     conversion), decode either errors or yields a value that re-encodes
//     onto the identical wire. Silent value corruption is the only
//     forbidden outcome.
// ---------------------------------------------------------------------------

func TestMatrix_LogicalTimeExtremes(t *testing.T) {
	cases := []struct {
		label  string
		schema string
		values []any // typed extremes that must round-trip exactly
	}{
		{"date", `{"type":"int","logicalType":"date"}`, []any{
			time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC),
			time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
			time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC),
		}},
		{"time-millis", `{"type":"int","logicalType":"time-millis"}`, []any{
			time.Duration(0),
			23*time.Hour + 59*time.Minute + 59*time.Second + 999*time.Millisecond,
		}},
		{"time-micros", `{"type":"long","logicalType":"time-micros"}`, []any{
			time.Duration(0),
			23*time.Hour + 59*time.Minute + 59*time.Second + 999999*time.Microsecond,
		}},
		{"timestamp-millis", `{"type":"long","logicalType":"timestamp-millis"}`, []any{
			time.UnixMilli(0).UTC(),
			time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
			time.Date(9999, 12, 31, 23, 59, 59, 999000000, time.UTC),
		}},
		{"timestamp-micros", `{"type":"long","logicalType":"timestamp-micros"}`, []any{
			time.UnixMicro(0).UTC(),
			time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC),
		}},
		// timestamp-nanos: int64 nanoseconds bound the instant range to
		// ~[1677, 2262]; both edges exactly.
		{"timestamp-nanos", `{"type":"long","logicalType":"timestamp-nanos"}`, []any{
			time.Unix(0, math.MaxInt64).UTC(),
			time.Unix(0, math.MinInt64).UTC(),
			time.Unix(0, 0).UTC(),
		}},
		{"local-timestamp-millis", `{"type":"long","logicalType":"local-timestamp-millis"}`, []any{
			time.Date(9999, 12, 31, 23, 59, 59, 999000000, time.UTC),
		}},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			for _, v := range c.values {
				runCore(t, c.schema, v)
			}
		})
	}
}

// Raw boundary wires through every long/int-backed logical: decode-then-
// re-encode must be the identity wherever decode succeeds.
func TestMatrix_LogicalBoundaryWires(t *testing.T) {
	longWires := [][]byte{
		appendZig(nil, math.MaxInt64),
		appendZig(nil, math.MinInt64),
		appendZig(nil, math.MaxInt64-1),
		appendZig(nil, math.MinInt64+1),
		appendZig(nil, 0),
	}
	intWires := [][]byte{
		appendZig(nil, math.MaxInt32),
		appendZig(nil, math.MinInt32),
		appendZig(nil, 0),
	}
	schemas := []struct {
		label  string
		schema string
		wires  [][]byte
	}{
		{"date", `{"type":"int","logicalType":"date"}`, intWires},
		{"time-millis", `{"type":"int","logicalType":"time-millis"}`, intWires},
		{"time-micros", `{"type":"long","logicalType":"time-micros"}`, longWires},
		{"timestamp-millis", `{"type":"long","logicalType":"timestamp-millis"}`, longWires},
		{"timestamp-micros", `{"type":"long","logicalType":"timestamp-micros"}`, longWires},
		{"timestamp-nanos", `{"type":"long","logicalType":"timestamp-nanos"}`, longWires},
		{"local-timestamp-millis", `{"type":"long","logicalType":"local-timestamp-millis"}`, longWires},
		{"local-timestamp-micros", `{"type":"long","logicalType":"local-timestamp-micros"}`, longWires},
		{"local-timestamp-nanos", `{"type":"long","logicalType":"local-timestamp-nanos"}`, longWires},
	}
	for _, sc := range schemas {
		t.Run(sc.label, func(t *testing.T) {
			s := avro.MustParse(sc.schema)
			for _, w := range sc.wires {
				var a any
				rest, err := s.Decode(w, &a)
				if err != nil {
					continue // a bounded reject is a legal outcome
				}
				if len(rest) != 0 {
					t.Fatalf("wire %x: %d leftover bytes", w, len(rest))
				}
				re, err := s.AppendEncode(nil, a)
				if err != nil {
					t.Fatalf("wire %x decoded to %#v which cannot re-encode: %v", w, a, err)
				}
				if !bytes.Equal(re, w) {
					t.Fatalf("silent boundary corruption:\n wire=%x\n re  =%x\n via %#v", w, re, a)
				}
			}
		})
	}
}

// appendZig writes a zigzag varint (test-local; mirrors the wire format).
func appendZig(dst []byte, n int64) []byte {
	u := uint64(n)<<1 ^ uint64(n>>63)
	for u >= 0x80 {
		dst = append(dst, byte(u)|0x80)
		u >>= 7
	}
	return append(dst, byte(u))
}

// Duration at the uint32 edges, and decimal at the precision boundary.
func TestMatrix_DurationAndDecimalEdges(t *testing.T) {
	t.Run("duration-uint32-max", func(t *testing.T) {
		schema := `{"type":"fixed","name":"DBE","size":12,"logicalType":"duration"}`
		for _, v := range []any{
			avro.Duration{Months: math.MaxUint32, Days: math.MaxUint32, Milliseconds: math.MaxUint32},
			avro.Duration{},
			avro.Duration{Months: 1},
		} {
			runCore(t, schema, v)
		}
	})
	t.Run("decimal-precision-boundary", func(t *testing.T) {
		s := avro.MustParse(`{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}`)
		// 99.99 = 4 digits at scale 2: the maximum magnitude.
		for _, ok := range []*big.Rat{
			big.NewRat(9999, 100), big.NewRat(-9999, 100), big.NewRat(0, 1),
		} {
			if _, err := s.AppendEncode(nil, ok); err != nil {
				t.Errorf("at-precision value %v rejected: %v", ok, err)
			}
		}
		// 100.00 needs 5 digits: one past the boundary rejects.
		for _, bad := range []*big.Rat{
			big.NewRat(10000, 100), big.NewRat(-10000, 100),
		} {
			if _, err := s.AppendEncode(nil, bad); err == nil {
				t.Errorf("over-precision value %v accepted", bad)
			}
		}
		// And the at-boundary value round-trips both wires exactly.
		runCore(t, `{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}`, big.NewRat(9999, 100))
	})
	t.Run("decimal-fixed-capacity-boundary", func(t *testing.T) {
		// fixed(2) holds 15 bits of two's complement: ±~3.27e4 unscaled.
		s := avro.MustParse(`{"type":"fixed","name":"DCF","size":2,"logicalType":"decimal","precision":4,"scale":0}`)
		for _, ok := range []*big.Rat{big.NewRat(9999, 1), big.NewRat(-9999, 1)} {
			if _, err := s.AppendEncode(nil, ok); err != nil {
				t.Errorf("fits-in-fixed value %v rejected: %v", ok, err)
			}
		}
	})
	t.Run("decimal-over-precision-wire-decodes", func(t *testing.T) {
		// Value precision, the unscaled magnitude's digit count against the
		// declared "precision", is an encode-side check only. That matches
		// Java's Conversions.DecimalConversion: toBytes/toFixed run
		// validate(), while fromBytes/fromFixed build the BigDecimal
		// unchecked. So a wire whose unscaled value exceeds the declared
		// precision but still fits the byte container must decode to a
		// *big.Rat on both wire formats. Re-encoding that same value must
		// reject with the precision error. We pin both directions: adding a
		// decode-side precision reject would refuse valid foreign wire Java
		// accepts, and relaxing the encode check would diverge from Java's
		// validate().
		overUnscaled := []byte{0x41, 0x41, 0x41, 0x41} // 1094795585: 10 digits > precision 9
		overRat := big.NewRat(1094795585, 100)         // at scale 2
		for _, tc := range []struct {
			name    string
			schema  string
			binWire []byte // binary wire carrying overUnscaled
		}{
			{"fixed", `{"type":"fixed","name":"DOP","size":4,"logicalType":"decimal","precision":9,"scale":2}`,
				overUnscaled},
			{"bytes", `{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}`,
				append([]byte{0x08}, overUnscaled...)}, // zigzag(len 4) prefix
		} {
			t.Run(tc.name, func(t *testing.T) {
				s := avro.MustParse(tc.schema)
				var fromBin big.Rat
				if _, err := s.Decode(tc.binWire, &fromBin); err != nil {
					t.Fatalf("binary decode of over-precision wire: %v", err)
				}
				if fromBin.Cmp(overRat) != 0 {
					t.Fatalf("binary decode: got %v, want %v", &fromBin, overRat)
				}
				// JSON wire: the spec codepoint-per-byte string of the unscaled
				// bytes (0x41 = "A").
				var fromJSON big.Rat
				if err := s.DecodeJSON([]byte(`"AAAA"`), &fromJSON); err != nil {
					t.Fatalf("JSON decode of over-precision wire: %v", err)
				}
				if fromJSON.Cmp(overRat) != 0 {
					t.Fatalf("JSON decode: got %v, want %v", &fromJSON, overRat)
				}
				// Re-encoding the decoded value rejects on both wire formats,
				// specifically via the precision check.
				if _, err := s.AppendEncode(nil, &fromBin); err == nil || !strings.Contains(err.Error(), "exceeds schema precision") {
					t.Fatalf("binary re-encode of over-precision value: want precision reject, got %v", err)
				}
				if _, err := s.AppendEncodeJSON(nil, &fromBin); err == nil || !strings.Contains(err.Error(), "exceeds schema precision") {
					t.Fatalf("JSON re-encode of over-precision value: want precision reject, got %v", err)
				}
				// One digit narrower (9 digits = the declared precision) both
				// decodes and re-encodes. The boundary sits between the two
				// values, so the asymmetry above is precision-driven, not
				// container-driven.
				within := big.NewRat(123456789, 100)
				wbin, err := s.AppendEncode(nil, within)
				if err != nil {
					t.Fatalf("at-precision encode: %v", err)
				}
				var back big.Rat
				if _, err := s.Decode(wbin, &back); err != nil || back.Cmp(within) != 0 {
					t.Fatalf("at-precision round-trip: err=%v got=%v want=%v", err, &back, within)
				}
			})
		}
	})
}

// The decimalScaleLimit magnitude gate in boundedRatFromString must sit at
// exactly ±16384 for string-form decimals whose exponent interacts with a
// fractional part. For "1.5e<E>" the net magnitude is E-1 (one fractional
// digit), so E=16385 is the last value the gate passes and E=16386 the
// first it rejects (mirrored on the negative side). We tell the two sides
// apart by which error fires, the gate's "magnitude exceeds" versus the
// schema's downstream precision/scale rejection. A shifted boundary
// (mis-derived fractional length) flips an assertion even though every
// input here errors. This pins the gate position itself, which no
// round-trip or oracle axis can see (the cap is twmb defense-in-depth).
func TestMatrix_DecimalStringMagnitudeBoundary(t *testing.T) {
	s := avro.MustParse(`{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}`)
	cases := []struct {
		in           string
		magnitudeErr bool   // true: the +/-16384 gate fires; false: it must NOT
		name         string // the subtest's name where in is too long for one
	}{
		{"1.5e16386", true, ""},   // netExp 16385: one past the limit
		{"1.5e16385", false, ""},  // netExp 16384: at the limit, gate passes
		{"1.5e-16384", true, ""},  // netExp -16385: one past, negative side
		{"1.5e-16383", false, ""}, // netExp -16384: at the limit, negative side
		// Zeros that end the fraction do not count toward the magnitude.
		{"1234567." + strings.Repeat("0", 20000), false, "1234567.0..."},
	}
	for _, c := range cases {
		t.Run(cmp.Or(c.name, c.in), func(t *testing.T) {
			// Encode-side caller (string/json.Number -> decimal coercion).
			_, err := s.AppendEncode(nil, json.Number(c.in))
			if err == nil {
				t.Fatalf("encode %s: expected an error (precision 6 cannot hold it)", c.in)
			}
			if got := strings.Contains(err.Error(), "magnitude exceeds"); got != c.magnitudeErr {
				t.Fatalf("encode %s: magnitude-gate fired=%v want %v (err: %v)", c.in, got, c.magnitudeErr, err)
			}
			// JSON-decode caller (bare-number decimal form). Decode has no
			// precision or scale check on this leniency path. The
			// discriminator is sharper there: an at-limit value succeeds
			// outright, and a past-limit value fails with the gate's error.
			var sink any
			derr := s.DecodeJSON([]byte(c.in), &sink)
			switch {
			case c.magnitudeErr:
				if derr == nil || !strings.Contains(derr.Error(), "magnitude exceeds") {
					t.Fatalf("decodeJSON %s: want magnitude-gate error, got %v", c.in, derr)
				}
			case derr != nil:
				t.Fatalf("decodeJSON %s: at-limit value must decode, got %v", c.in, derr)
			}
		})
	}
}

// ---------- matrix_names_test.go ----------

// ---------------------------------------------------------------------------
// Names matrix: namespaces (explicit, inherited, dotted-fullname,
// same-shortname-across-namespaces), forward references at every fixup
// position, and the documented field-level logicalType lift shapes.
// ---------------------------------------------------------------------------

func TestMatrix_Namespaces(t *testing.T) {
	cases := []struct {
		label  string
		schema string
		value  any
	}{
		{"explicit-ns",
			`{"type":"record","name":"R","namespace":"com.example","fields":[
				{"name":"e","type":{"type":"enum","name":"E","namespace":"com.example.sub","symbols":["A"]}}]}`,
			map[string]any{"e": "A"}},
		{"inherited-ns-shortref",
			`{"type":"record","name":"R","namespace":"n1","fields":[
				{"name":"a","type":{"type":"fixed","name":"F","size":1}},
				{"name":"b","type":"F"}]}`,
			map[string]any{"a": []byte{1}, "b": []byte{2}}},
		{"inherited-ns-fullref",
			`{"type":"record","name":"R","namespace":"n1","fields":[
				{"name":"a","type":{"type":"fixed","name":"F","size":1}},
				{"name":"b","type":"n1.F"}]}`,
			map[string]any{"a": []byte{1}, "b": []byte{2}}},
		{"dotted-fullname",
			`{"type":"record","name":"com.example.R","fields":[
				{"name":"x","type":"int"}]}`,
			map[string]any{"x": int32(5)}},
		{"same-shortname-two-ns",
			`{"type":"record","name":"R","namespace":"o","fields":[
				{"name":"a","type":{"type":"enum","name":"T","namespace":"n1","symbols":["X"]}},
				{"name":"b","type":{"type":"enum","name":"T","namespace":"n2","symbols":["Y","Z"]}},
				{"name":"c","type":"n1.T"},
				{"name":"d","type":"n2.T"}]}`,
			map[string]any{"a": "X", "b": "Z", "c": "X", "d": "Y"}},
		{"namespaced-recursive",
			`{"type":"record","name":"Node","namespace":"tree","fields":[
				{"name":"v","type":"int"},
				{"name":"next","type":["null","tree.Node"],"default":null}]}`,
			map[string]any{"v": int32(1), "next": map[string]any{"v": int32(2), "next": nil}}},
		{"namespaced-recursive-shortref",
			`{"type":"record","name":"Node","namespace":"tree","fields":[
				{"name":"v","type":"int"},
				{"name":"next","type":["null","Node"],"default":null}]}`,
			map[string]any{"v": int32(1), "next": map[string]any{"v": int32(2), "next": nil}}},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			runCore(t, c.schema, c.value)
		})
		t.Run(c.label+"/tagged", func(t *testing.T) {
			runCore(t, c.schema, c.value, avro.TaggedUnions())
		})
	}
}

// Forward references at every finalize-fixup position. The named type is
// used by an earlier field than the one defining it.
func TestMatrix_ForwardRefPositions(t *testing.T) {
	def := `{"type":"record","name":"Inner","fields":[{"name":"i","type":"int"}]}`
	inner := map[string]any{"i": int32(7)}
	cases := []struct {
		label  string
		early  string // the forward-referencing field type
		value  any    // value for the early field
		tagged bool
	}{
		{"union-branch", `["null","Inner"]`, inner, true},
		{"direct-field", `"Inner"`, inner, false},
		{"array-items", `{"type":"array","items":"Inner"}`, []any{inner, inner}, false},
		{"map-values", `{"type":"map","values":"Inner"}`, map[string]any{"k": inner}, false},
		{"union-of-array-of-ref", `["null",{"type":"array","items":"Inner"}]`, []any{inner}, true},
	}
	for _, c := range cases {
		schema := fmt.Sprintf(`{"type":"record","name":"W","fields":[
			{"name":"early","type":%s},
			{"name":"def","type":%s}]}`, c.early, def)
		value := map[string]any{"early": c.value, "def": inner}
		t.Run(c.label, func(t *testing.T) {
			runCore(t, schema, value)
		})
		if c.tagged {
			t.Run(c.label+"/tagged", func(t *testing.T) {
				runCore(t, schema, value, avro.TaggedUnions())
			})
		}
	}
}

// Namespaced forward reference: the early short-name reference resolves
// in-scope to the later definition, the documented eager in-scope-first rule.
func TestMatrix_ForwardRefNamespaced(t *testing.T) {
	schema := `{"type":"record","name":"W","namespace":"ns","fields":[
		{"name":"early","type":["null","Inner"],"default":null},
		{"name":"def","type":{"type":"record","name":"Inner","fields":[{"name":"i","type":"int"}]}}]}`
	value := map[string]any{
		"early": map[string]any{"i": int32(1)},
		"def":   map[string]any{"i": int32(2)},
	}
	runCore(t, schema, value)
	runCore(t, schema, value, avro.TaggedUnions())
}

// The three documented field-level logicalType lift shapes must produce
// wire bytes identical to the canonical nested form, accept the enriched
// Go type, and survive the metadata rebuild.
func TestMatrix_FieldLevelLogicalLift(t *testing.T) {
	nested := `{"type":"record","name":"R","fields":[
		{"name":"ts","type":["null",{"type":"long","logicalType":"timestamp-millis"}],"default":null}]}`
	canonical := avro.MustParse(nested)
	v := map[string]any{"ts": time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)}
	wantWire, err := canonical.AppendEncode(nil, v)
	if err != nil {
		t.Fatalf("canonical encode: %v", err)
	}

	shapes := []struct {
		label  string
		schema string
	}{
		{"string-form-union", `{"type":"record","name":"R","fields":[
			{"name":"ts","type":["null","long"],"logicalType":"timestamp-millis","default":null}]}`},
		{"primitive-form", `{"type":"record","name":"R","fields":[
			{"name":"ts","type":"long","logicalType":"timestamp-millis"}]}`},
		{"single-object-form", `{"type":"record","name":"R","fields":[
			{"name":"ts","type":{"type":"long"},"logicalType":"timestamp-millis"}]}`},
	}
	for _, sh := range shapes {
		t.Run(sh.label, func(t *testing.T) {
			s, err := avro.Parse(sh.schema)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			got, err := s.AppendEncode(nil, v)
			if err != nil {
				t.Fatalf("lifted encode of time.Time: %v", err)
			}
			if sh.label != "string-form-union" {
				// Non-union shapes have no union index byte; compare against
				// their own canonical nested form instead.
				nestedFlat := `{"type":"record","name":"R","fields":[
					{"name":"ts","type":{"type":"long","logicalType":"timestamp-millis"}}]}`
				want, _ := avro.MustParse(nestedFlat).AppendEncode(nil, v)
				if !bytes.Equal(got, want) {
					t.Fatalf("lifted wire differs from nested form:\n got=%x\nwant=%x", got, want)
				}
			} else if !bytes.Equal(got, wantWire) {
				t.Fatalf("lifted wire differs from nested form:\n got=%x\nwant=%x", got, wantWire)
			}
			// Decode parity: the enriched type comes back on both wires.
			var back map[string]any
			if _, err := s.Decode(got, &back); err != nil {
				t.Fatalf("lifted decode: %v", err)
			}
			if _, ok := back["ts"].(time.Time); !ok {
				t.Fatalf("lifted decode yielded %T, want time.Time", back["ts"])
			}
			j, err := s.AppendEncodeJSON(nil, v)
			if err != nil {
				t.Fatalf("lifted encodeJSON: %v", err)
			}
			var jback map[string]any
			if err := s.DecodeJSON(j, &jback); err != nil {
				t.Fatalf("lifted decodeJSON: %v", err)
			}
			if !matEqual(jback["ts"], back["ts"]) {
				t.Fatalf("lifted JSON decode diverges: %#v vs %#v", jback["ts"], back["ts"])
			}
			// Metadata rebuild: the field-level annotation survives in
			// Props, re-parses, re-lifts, and encodes identically.
			root := s.Root()
			rebuilt, err := root.Schema()
			if err != nil {
				t.Fatalf("Root().Schema(): %v", err)
			}
			got2, err := rebuilt.AppendEncode(nil, v)
			if err != nil || !bytes.Equal(got2, got) {
				t.Fatalf("rebuilt lifted schema wire differs: err=%v\n got=%x\nreb=%x\nrebuilt: %s", err, got, got2, rebuilt.String())
			}
			// The union's branch is written as it was where the null branch
			// has the same node under a key that does nothing there.
			if bs := root.Fields[0].Type.Branches; len(bs) == 2 {
				bs[0].Values = &bs[1]
				shared, err := root.Schema()
				if err != nil || !strings.Contains(shared.String(), `,"long"]`) {
					t.Fatalf("a node in two places: err=%v, want the bare long: %s", err, shared)
				}
			}
		})
	}
}

// ---------- matrix_phase3_test.go ----------

// ---------------------------------------------------------------------------
// Phase 3: defaults pipeline per kind × positions, same-token-class tagged
// unions, SchemaCache cross-parse references, and option axes.
// ---------------------------------------------------------------------------

// Per-kind defaulted fields: parse -> JSON fill -> binary auto-fill. The two
// fills must land on the same wire as explicitly encoding the filled value.
// Default literals use the field type's JSON encoding per the spec (underlying
// form for logical types).
func TestMatrix_DefaultsPerKind(t *testing.T) {
	cases := []struct {
		label      string
		fieldType  string
		defaultLit string
	}{
		{"null", `"null"`, `null`},
		{"boolean", `"boolean"`, `true`},
		{"int", `"int"`, `7`},
		{"int-neg", `"int"`, `-2147483648`},
		{"long", `"long"`, `9007199254740993`},
		{"float", `"float"`, `1.5`},
		{"double", `"double"`, `-2.25`},
		{"string", `"string"`, `"dflt"`},
		{"string-empty", `"string"`, `""`},
		{"bytes", `"bytes"`, `"\u0001\u00ff"`},
		{"bytes-empty", `"bytes"`, `""`},
		{"enum", `{"type":"enum","name":"DE","symbols":["A","B"]}`, `"B"`},
		{"fixed1", `{"type":"fixed","name":"DF1","size":1}`, `"\u00ab"`},
		{"fixed0", `{"type":"fixed","name":"DF0","size":0}`, `""`},
		{"date", `{"type":"int","logicalType":"date"}`, `19723`},
		{"time-millis", `{"type":"int","logicalType":"time-millis"}`, `3600000`},
		{"timestamp-millis", `{"type":"long","logicalType":"timestamp-millis"}`, `1717243496789`},
		{"decimal", `{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}`, `"\u00d2"`},
		{"nullunion", `["null","int"]`, `null`},
		{"union-int-first", `["int","string"]`, `42`},
		{"array", `{"type":"array","items":"int"}`, `[1,2]`},
		{"array-empty", `{"type":"array","items":"int"}`, `[]`},
		{"map", `{"type":"map","values":"string"}`, `{"k":"v"}`},
		{"map-empty", `{"type":"map","values":"string"}`, `{}`},
		{"record", `{"type":"record","name":"DR","fields":[{"name":"i","type":"int"}]}`, `{"i":3}`},
		{"empty-record", `{"type":"record","name":"DER","fields":[]}`, `{}`},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			schema := fmt.Sprintf(`{"type":"record","name":"W","fields":[
				{"name":"pre","type":"string"},
				{"name":"f","type":%s,"default":%s}]}`, c.fieldType, c.defaultLit)
			s, err := avro.Parse(schema)
			if err != nil {
				t.Fatalf("Parse: %v\nschema: %s", err, schema)
			}
			// JSON fill: absent field materializes the default.
			var filled map[string]any
			if err := s.DecodeJSON([]byte(`{"pre":"p"}`), &filled); err != nil {
				t.Fatalf("DecodeJSON fill: %v", err)
			}
			// Binary auto-fill on encode of a map missing the field.
			wFill, err := s.AppendEncode(nil, map[string]any{"pre": "p"})
			if err != nil {
				t.Fatalf("binary auto-fill encode: %v", err)
			}
			// Explicitly encoding the JSON-filled value must give the
			// same wire bytes.
			wExpl, err := s.AppendEncode(nil, filled)
			if err != nil {
				t.Fatalf("encode filled value %#v: %v", filled, err)
			}
			if !bytes.Equal(wFill, wExpl) {
				t.Fatalf("auto-fill wire differs from filled-value wire:\n fill=%x\n expl=%x\nfilled: %#v", wFill, wExpl, filled)
			}
			// Decode the auto-filled wire and re-encode: stable.
			var back any
			if _, err := s.Decode(wFill, &back); err != nil {
				t.Fatalf("decode auto-filled wire: %v", err)
			}
			w2, err := s.AppendEncode(nil, back)
			if err != nil || !bytes.Equal(w2, wFill) {
				t.Fatalf("re-encode of auto-filled wire differs: err=%v\n w=%x\n w2=%x", err, wFill, w2)
			}
			// The metadata Default round-trips through Root().Schema().
			root := s.Root()
			rebuilt, err := root.Schema()
			if err != nil {
				t.Fatalf("Root().Schema(): %v", err)
			}
			wReb, err := rebuilt.AppendEncode(nil, map[string]any{"pre": "p"})
			if err != nil || !bytes.Equal(wReb, wFill) {
				t.Fatalf("rebuilt-schema auto-fill differs: err=%v\n w=%x\n reb=%x\nrebuilt: %s", err, wFill, wReb, rebuilt.String())
			}
		})
	}
}

// Same-token-class union pairs are information-preserving only in tagged
// form (documented untagged first-match loss). The full core must therefore
// hold with TaggedUnions on both wires.
func TestMatrix_TaggedSameClassUnions(t *testing.T) {
	cases := []struct {
		label  string
		schema string
		values []any
	}{
		{"int-long", `["int","long"]`,
			[]any{map[string]any{"int": int32(7)}, map[string]any{"long": int64(7)}}},
		{"float-double", `["float","double"]`,
			[]any{map[string]any{"float": float32(1.5)}, map[string]any{"double": float64(1.5)}}},
		{"string-bytes", `["string","bytes"]`,
			[]any{map[string]any{"string": "x"}, map[string]any{"bytes": []byte("x")}}},
		{"two-records", `[{"type":"record","name":"R1","fields":[{"name":"a","type":"int"}]},{"type":"record","name":"R2","fields":[{"name":"a","type":"int"}]}]`,
			[]any{map[string]any{"R1": map[string]any{"a": int32(1)}}, map[string]any{"R2": map[string]any{"a": int32(2)}}}},
		{"enum-string", `[{"type":"enum","name":"TE","symbols":["A"]},"string"]`,
			[]any{map[string]any{"TE": "A"}, map[string]any{"string": "A"}}},
		{"fixed-bytes", `[{"type":"fixed","name":"TF","size":2},"bytes"]`,
			[]any{map[string]any{"TF": []byte{1, 2}}, map[string]any{"bytes": []byte{1, 2}}}},
		{"map-record", `[{"type":"map","values":"int"},{"type":"record","name":"MR","fields":[{"name":"a","type":"int"}]}]`,
			[]any{map[string]any{"map": map[string]any{"k": int32(1)}}, map[string]any{"MR": map[string]any{"a": int32(1)}}}},
	}
	for _, c := range cases {
		for vi, v := range c.values {
			t.Run(fmt.Sprintf("%s/v%d", c.label, vi), func(t *testing.T) {
				runCore(t, c.schema, v, avro.TaggedUnions())
			})
		}
	}
}

// SchemaCache: a named type defined by one Parse, then referenced by name
// from a second Parse, must behave identically to the inline definition. We
// check that across both wires, rebuild, and resolve.
func TestMatrix_SchemaCacheCrossRef(t *testing.T) {
	defs := []struct {
		label  string
		def    string
		ref    string
		inline string
		value  any
	}{
		{"record",
			`{"type":"record","name":"CR","fields":[{"name":"a","type":"int"},{"name":"b","type":["null","string"],"default":null}]}`,
			`{"type":"array","items":"CR"}`,
			`{"type":"array","items":{"type":"record","name":"CR","fields":[{"name":"a","type":"int"},{"name":"b","type":["null","string"],"default":null}]}}`,
			[]any{map[string]any{"a": int32(1), "b": "x"}, map[string]any{"a": int32(2), "b": nil}}},
		{"enum",
			`{"type":"enum","name":"CE","symbols":["X","Y"]}`,
			`{"type":"map","values":"CE"}`,
			`{"type":"map","values":{"type":"enum","name":"CE","symbols":["X","Y"]}}`,
			map[string]any{"k": "Y"}},
		{"fixed0",
			`{"type":"fixed","name":"CF0","size":0}`,
			`["null","CF0"]`,
			`["null",{"type":"fixed","name":"CF0","size":0}]`,
			[]byte{}},
		{"recursive",
			`{"type":"record","name":"CN","fields":[{"name":"v","type":"int"},{"name":"next","type":["null","CN"],"default":null}]}`,
			`{"type":"array","items":"CN"}`,
			`{"type":"array","items":{"type":"record","name":"CN","fields":[{"name":"v","type":"int"},{"name":"next","type":["null","CN"],"default":null}]}}`,
			[]any{map[string]any{"v": int32(1), "next": map[string]any{"v": int32(2), "next": nil}}}},
		// The cache records two types in a namespace longer than 16 bytes,
		// which it had no type in before.
		{"long namespace",
			`{"type":"record","name":"R","namespace":"com.example.longer.ns","fields":[{"name":"f","type":{"type":"fixed","name":"F","size":1}}]}`,
			`{"type":"record","name":"U","fields":[{"name":"r","type":"com.example.longer.ns.R"},{"name":"f","type":"com.example.longer.ns.F"}]}`,
			`{"type":"record","name":"U","fields":[{"name":"r","type":{"type":"record","name":"R","namespace":"com.example.longer.ns","fields":[{"name":"f","type":{"type":"fixed","name":"F","size":1}}]}},{"name":"f","type":"com.example.longer.ns.F"}]}`,
			map[string]any{"r": map[string]any{"f": []byte{1}}, "f": []byte{2}}},
	}
	for _, d := range defs {
		t.Run(d.label, func(t *testing.T) {
			var cache avro.SchemaCache
			if _, err := cache.Parse(d.def); err != nil {
				t.Fatalf("cache.Parse(def): %v", err)
			}
			viaCache, err := cache.Parse(d.ref)
			if err != nil {
				t.Fatalf("cache.Parse(ref): %v", err)
			}
			inline := avro.MustParse(d.inline)

			wC, err := viaCache.AppendEncode(nil, d.value)
			if err != nil {
				t.Fatalf("cache-ref encode: %v", err)
			}
			wI, err := inline.AppendEncode(nil, d.value)
			if err != nil {
				t.Fatalf("inline encode: %v", err)
			}
			if !bytes.Equal(wC, wI) {
				t.Fatalf("cache-ref wire differs from inline:\n c=%x\n i=%x", wC, wI)
			}
			var aC, aI any
			if _, err := viaCache.Decode(wC, &aC); err != nil {
				t.Fatalf("cache-ref decode: %v", err)
			}
			if _, err := inline.Decode(wI, &aI); err != nil {
				t.Fatalf("inline decode: %v", err)
			}
			if !matEqual(aC, aI) {
				t.Fatalf("decoded values differ:\n c=%#v\n i=%#v", aC, aI)
			}
			// JSON parity.
			jC, err := viaCache.AppendEncodeJSON(nil, aC)
			if err != nil {
				t.Fatalf("cache-ref encodeJSON: %v", err)
			}
			jI, err := inline.AppendEncodeJSON(nil, aI)
			if err != nil || !bytes.Equal(jC, jI) {
				t.Fatalf("JSON differs: err=%v\n c=%s\n i=%s", err, jC, jI)
			}
			// Resolve cache-ref <-> inline (identical structure).
			if _, err := avro.Resolve(viaCache, inline); err != nil {
				t.Fatalf("Resolve(cache→inline): %v", err)
			}
			if _, err := avro.Resolve(inline, viaCache); err != nil {
				t.Fatalf("Resolve(inline→cache): %v", err)
			}
			// Rebuild parity: the cache-referenced schema's metadata forms must
			// be self-contained and identical to the inline schema's. The
			// canonical form must match byte-for-byte, and with it the Rabin
			// fingerprint and the cross-language / single-object-encoding
			// identity. The canonical must re-parse, and Root().Schema() must
			// rebuild. The cache stores only the resolved node, so without
			// inlining the inherited definition these forms keep a dangling
			// bare reference.
			if !bytes.Equal(viaCache.Canonical(), inline.Canonical()) {
				t.Fatalf("canonical differs:\n c=%s\n i=%s", viaCache.Canonical(), inline.Canonical())
			}
			if !bytes.Equal(viaCache.Fingerprint(avro.NewRabin()), inline.Fingerprint(avro.NewRabin())) {
				t.Fatalf("fingerprint differs (cache-ref not self-contained)")
			}
			if _, err := avro.Parse(string(viaCache.Canonical())); err != nil {
				t.Fatalf("cache-ref canonical not self-contained: %v", err)
			}
			root := viaCache.Root()
			if _, err := root.Schema(); err != nil {
				t.Fatalf("Root().Schema() rebuild failed: %v", err)
			}
		})
	}
}

// Option axes over representative fragments: LinkedinFloats float forms and
// TagLogicalTypes envelopes must round-trip within their own convention.
func TestMatrix_OptionAxes(t *testing.T) {
	t.Run("linkedin-floats", func(t *testing.T) {
		s := avro.MustParse(`{"type":"array","items":"double"}`)
		vin := []any{1.5, -2.25}
		runCore(t, `{"type":"array","items":"double"}`, vin, avro.LinkedinFloats())
		// Non-finite specials under the goavro convention: NaN->null is
		// not value-preserving by design. Only the finite path runs through
		// runCore, so we give the specials a one-way encode check.
		j, err := s.AppendEncodeJSON(nil, []any{math.Inf(1), math.Inf(-1)}, avro.LinkedinFloats())
		_ = j
		if err != nil {
			t.Fatalf("encode specials: %v", err)
		}
	})
	t.Run("tag-logical-types", func(t *testing.T) {
		schema := `["null",{"type":"long","logicalType":"timestamp-millis"}]`
		v := time.UnixMilli(1717243496789).UTC()
		runCore(t, schema, v, avro.TaggedUnions(), avro.TagLogicalTypes())
	})
	t.Run("tag-logical-named-fixed", func(t *testing.T) {
		schema := `["null",{"type":"fixed","name":"NU","size":16,"logicalType":"uuid"}]`
		v := "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
		runCore(t, schema, v, avro.TaggedUnions(), avro.TagLogicalTypes())
	})
}

// Deep × wide stress at the boundary of interesting structure: a 5-level
// alternating record/array/map/union tower over every leaf kind.
func TestMatrix_FiveLevelTower(t *testing.T) {
	leaves := []struct {
		label  string
		schema string
		value  any
	}{
		{"int", `"int"`, int32(9)},
		{"string", `"string"`, "s"},
		{"bytes", `"bytes"`, []byte{1}},
		{"decimal", `{"type":"bytes","logicalType":"decimal","precision":4,"scale":1}`, big.NewRat(15, 10)},
		{"fixed0", `{"type":"fixed","name":"TF0","size":0}`, []byte{}},
		{"enum", `{"type":"enum","name":"TE5","symbols":["A","B"]}`, "B"},
	}
	for _, leaf := range leaves {
		t.Run(leaf.label, func(t *testing.T) {
			schema := fmt.Sprintf(`{"type":"record","name":"L1","fields":[{"name":"a","type":
				{"type":"array","items":
					{"type":"map","values":
						["null",{"type":"record","name":"L4","fields":[
							{"name":"leaf","type":%s},
							{"name":"sib","type":"long"}]}]}}}]}`, leaf.schema)
			value := map[string]any{"a": []any{
				map[string]any{"k": map[string]any{"leaf": leaf.value, "sib": int64(5)}},
				map[string]any{"e": nil},
				map[string]any{},
			}}
			runCore(t, schema, value)
		})
	}
}

// ---------- matrix_promoteprec_test.go ----------

// ---------------------------------------------------------------------------
// Generative int->float promotion-precision net.
//
// Documented rule ("Precision: the reader schema is the contract"): when the
// writer is int/long and the reader is float/double, the value converts through
// the reader's float width. That rounding is preserved when decoding into an
// any/float64 target. promoteNumber does `float64(float32(n))` for a
// 32-bit-wire reader.
//
// TestMatrix_PromotionPairsByContext misses a bug in that rounding two ways.
// Its values are small, so float64(float32(n)) == float64(n). It also
// re-encodes the promoted value against the reader's float wire, which rounds
// both sides identically and hides a wrong intermediate. A per-site neuter
// confirmed the generative nets do not catch it. Here we drive values across
// the mantissa boundary and assert the decoded-into-any value, where the
// rounding shows.
// ---------------------------------------------------------------------------

func TestMatrix_PromotionPrecision(t *testing.T) {
	const f32boundary = 1 << 24 // 16777216; +1 is not exactly float32-representable
	const f64boundary = 1 << 53 // 9007199254740992; +1 is not exactly float64-representable

	cases := []struct {
		label        string
		wKind, rKind string
		wVal         any
		want         float64 // decoded into a float64 target (reveals the intermediate rounding)
	}{
		// Decoded into a float64 target: the reader-width rounding of the
		// intermediate is observable. An any target would be float32 for a
		// float reader and re-round, hiding it.
		// int/long -> float: 2^24+1 rounds at the float32 mantissa -> 2^24.
		{"int→float@mantissa", "int", "float", int32(f32boundary + 1), float64(float32(f32boundary + 1))},
		{"long→float@mantissa", "long", "float", int64(f32boundary + 1), float64(float32(f32boundary + 1))},
		// long -> double: 2^53+1 rounds at the float64 mantissa.
		{"long→double@mantissa", "long", "double", int64(f64boundary + 1), float64(f64boundary + 1)},
		// int -> double is exact (every int32 fits the float64 mantissa).
		{"int→double-exact", "int", "double", int32(f32boundary + 1), float64(f32boundary + 1)},
	}

	positions := []struct {
		label  string
		wrap   func(leaf string) string
		val    func(v any) any
		target func() any // ptr to a tree of float64 leaves
		leaf   func(tgt any) float64
	}{
		{"top", func(l string) string { return l },
			func(v any) any { return v },
			func() any { return new(float64) },
			func(t any) float64 { return *(t.(*float64)) }},
		{"field", func(l string) string {
			return fmt.Sprintf(`{"type":"record","name":"PP","fields":[{"name":"f","type":%s}]}`, l)
		}, func(v any) any { return map[string]any{"f": v} },
			func() any {
				return &struct {
					F float64 `avro:"f"`
				}{}
			},
			func(t any) float64 {
				return t.(*struct {
					F float64 `avro:"f"`
				}).F
			}},
		{"array", func(l string) string { return fmt.Sprintf(`{"type":"array","items":%s}`, l) },
			func(v any) any { return []any{v} },
			func() any { return &[]float64{} },
			func(t any) float64 { return (*(t.(*[]float64)))[0] }},
	}

	for _, c := range cases {
		for _, pos := range positions {
			t.Run(c.label+"/"+pos.label, func(t *testing.T) {
				w := avro.MustParse(pos.wrap(fmt.Sprintf("%q", c.wKind)))
				r := avro.MustParse(pos.wrap(fmt.Sprintf("%q", c.rKind)))
				res, err := avro.Resolve(w, r)
				if err != nil {
					t.Fatalf("Resolve: %v", err)
				}
				wire, err := w.AppendEncode(nil, pos.val(c.wVal))
				if err != nil {
					t.Fatalf("writer encode: %v", err)
				}
				// Decode into any: the promoted value's precision is
				// observable here. Re-encoding against the reader's float
				// wire would re-round and hide a wrong intermediate.
				tgt := pos.target()
				if _, err := res.Decode(wire, tgt); err != nil {
					t.Fatalf("resolved decode: %v", err)
				}
				if leaf := pos.leaf(tgt); leaf != c.want {
					t.Fatalf("%s: promoted value %v, want %v (reader-width-rounded intermediate). A wrong mantissa conversion shows here.",
						c.label, leaf, c.want)
				}
			})
		}
	}
}

// ---------- matrix_recursion_test.go ----------

// ---------------------------------------------------------------------------
// Recursion matrix: we drive recursive schemas through every carrier kind, at
// several depths, through every wire path (the six-step core + rebuild +
// resolved decode from matrix_core). Then come TaggedUnions, typed-struct
// targets, and promotion-inside-recursion.
// ---------------------------------------------------------------------------

type recShape struct {
	label  string
	schema string
	// value builds a generic value chain of the given depth (depth 0 =
	// terminal node, no recursion taken).
	value func(depth int) any
}

func recShapes() []recShape {
	return []recShape{
		{label: "direct-nullunion",
			schema: `{"type":"record","name":"Node","fields":[
				{"name":"v","type":"int"},
				{"name":"next","type":["null","Node"],"default":null}]}`,
			value: func(d int) any {
				cur := map[string]any{"v": int32(d), "next": nil}
				for i := d - 1; i >= 0; i-- {
					cur = map[string]any{"v": int32(i), "next": cur}
				}
				return cur
			}},
		{label: "array-carrier",
			schema: `{"type":"record","name":"Node","fields":[
				{"name":"v","type":"int"},
				{"name":"kids","type":{"type":"array","items":"Node"}}]}`,
			value: func(d int) any {
				cur := map[string]any{"v": int32(d), "kids": []any{}}
				for i := d - 1; i >= 0; i-- {
					cur = map[string]any{"v": int32(i), "kids": []any{cur}}
				}
				return cur
			}},
		{label: "array-carrier-branch2",
			schema: `{"type":"record","name":"Node","fields":[
				{"name":"v","type":"int"},
				{"name":"kids","type":{"type":"array","items":"Node"}}]}`,
			value: func(d int) any {
				leaf := func(v int32) map[string]any { return map[string]any{"v": v, "kids": []any{}} }
				if d == 0 {
					return leaf(0)
				}
				cur := map[string]any{"v": int32(0), "kids": []any{leaf(1), leaf(2)}}
				for i := 1; i < d; i++ {
					cur = map[string]any{"v": int32(i), "kids": []any{cur, leaf(int32(100 + i))}}
				}
				return cur
			}},
		{label: "map-carrier",
			schema: `{"type":"record","name":"Node","fields":[
				{"name":"v","type":"int"},
				{"name":"kids","type":{"type":"map","values":"Node"}}]}`,
			value: func(d int) any {
				cur := map[string]any{"v": int32(d), "kids": map[string]any{}}
				for i := d - 1; i >= 0; i-- {
					cur = map[string]any{"v": int32(i), "kids": map[string]any{"c": cur}}
				}
				return cur
			}},
		{label: "nullable-array-carrier",
			schema: `{"type":"record","name":"Node","fields":[
				{"name":"v","type":"int"},
				{"name":"kids","type":["null",{"type":"array","items":"Node"}],"default":null}]}`,
			value: func(d int) any {
				cur := map[string]any{"v": int32(d), "kids": nil}
				for i := d - 1; i >= 0; i-- {
					cur = map[string]any{"v": int32(i), "kids": []any{cur}}
				}
				return cur
			}},
		{label: "multibranch-self",
			schema: `{"type":"record","name":"Node","fields":[
				{"name":"v","type":"int"},
				{"name":"next","type":["null","string","Node"],"default":null}]}`,
			value: func(d int) any {
				var cur any = "tail"
				for i := d - 1; i >= 0; i-- {
					cur = map[string]any{"v": int32(i), "next": cur}
				}
				if d == 0 {
					return map[string]any{"v": int32(0), "next": nil}
				}
				return cur
			}},
		{label: "mutual",
			schema: `{"type":"record","name":"A","fields":[
				{"name":"v","type":"int"},
				{"name":"b","type":["null",{"type":"record","name":"B","fields":[
					{"name":"w","type":"string"},
					{"name":"a","type":["null","A"],"default":null}]}],"default":null}]}`,
			value: func(d int) any {
				// Alternate A->B->A..., d levels of descent.
				var build func(level int) any
				build = func(level int) any {
					if level >= d {
						return map[string]any{"v": int32(level), "b": nil}
					}
					return map[string]any{"v": int32(level), "b": map[string]any{
						"w": fmt.Sprintf("w%d", level),
						"a": func() any {
							if level+1 >= d {
								return nil
							}
							return build(level + 1)
						}(),
					}}
				}
				return build(0)
			}},
		{label: "fwd-ref-union",
			schema: `{"type":"record","name":"Wrap","fields":[
				{"name":"early","type":["null","Node"],"default":null},
				{"name":"def","type":{"type":"record","name":"Node","fields":[
					{"name":"v","type":"int"},
					{"name":"next","type":["null","Node"],"default":null}]}}]}`,
			value: func(d int) any {
				chain := func() any {
					cur := map[string]any{"v": int32(d), "next": nil}
					for i := d - 1; i >= 0; i-- {
						cur = map[string]any{"v": int32(i), "next": cur}
					}
					return cur
				}
				return map[string]any{"early": chain(), "def": chain()}
			}},
		{label: "through-mid-record",
			schema: `{"type":"record","name":"Node","fields":[
				{"name":"v","type":"int"},
				{"name":"mid","type":{"type":"record","name":"Mid","fields":[
					{"name":"next","type":["null","Node"],"default":null}]}}]}`,
			value: func(d int) any {
				cur := map[string]any{"v": int32(d), "mid": map[string]any{"next": nil}}
				for i := d - 1; i >= 0; i-- {
					cur = map[string]any{"v": int32(i), "mid": map[string]any{"next": cur}}
				}
				return cur
			}},
	}
}

func TestMatrix_Recursion(t *testing.T) {
	depths := []int{0, 1, 3, 17}
	for _, sh := range recShapes() {
		for _, d := range depths {
			t.Run(fmt.Sprintf("%s/depth%d", sh.label, d), func(t *testing.T) {
				runCore(t, sh.schema, sh.value(d))
			})
			t.Run(fmt.Sprintf("%s/depth%d/tagged", sh.label, d), func(t *testing.T) {
				runCore(t, sh.schema, sh.value(d), avro.TaggedUnions())
			})
		}
	}
}

// Recursion composed inside outer contexts: the recursive record as array
// item, map value, union branch, and nested record field.
func TestMatrix_RecursionInContext(t *testing.T) {
	node := `{"type":"record","name":"Node","fields":[
		{"name":"v","type":"int"},
		{"name":"next","type":["null","Node"],"default":null}]}`
	chain := func(d int) any {
		cur := map[string]any{"v": int32(d), "next": nil}
		for i := d - 1; i >= 0; i-- {
			cur = map[string]any{"v": int32(i), "next": cur}
		}
		return cur
	}
	cases := []struct {
		label  string
		schema string
		value  func(d int) any
	}{
		{"array-of-recursive", fmt.Sprintf(`{"type":"array","items":%s}`, node),
			func(d int) any { return []any{chain(d), chain(0)} }},
		{"map-of-recursive", fmt.Sprintf(`{"type":"map","values":%s}`, node),
			func(d int) any { return map[string]any{"k": chain(d)} }},
		{"nullunion-of-recursive", fmt.Sprintf(`["null",%s]`, node),
			func(d int) any { return chain(d) }},
		{"field-of-recursive", fmt.Sprintf(`{"type":"record","name":"Outer","fields":[{"name":"n","type":%s},{"name":"s","type":"string"}]}`, node),
			func(d int) any { return map[string]any{"n": chain(d), "s": "x"} }},
		{"array-of-nullunion-of-recursive", fmt.Sprintf(`{"type":"array","items":["null",%s]}`, node),
			func(d int) any { return []any{chain(d), nil, chain(1)} }},
	}
	for _, c := range cases {
		for _, d := range []int{0, 2, 9} {
			t.Run(fmt.Sprintf("%s/depth%d", c.label, d), func(t *testing.T) {
				runCore(t, c.schema, c.value(d))
			})
		}
	}
}

// Typed (struct) targets for recursive shapes: the unsafe struct path and
// the reflect path must agree with the generic path byte-for-byte. That holds
// on both wire formats, for addressable and non-addressable encodes.
type recNode struct {
	V    int32    `avro:"v"`
	Next *recNode `avro:"next"`
}

type recArrNode struct {
	V    int32        `avro:"v"`
	Kids []recArrNode `avro:"kids"`
}

type recA struct {
	V int32 `avro:"v"`
	B *recB `avro:"b"`
}
type recB struct {
	W string `avro:"w"`
	A *recA  `avro:"a"`
}

func TestMatrix_RecursionTyped(t *testing.T) {
	mkChain := func(d int) *recNode {
		cur := &recNode{V: int32(d)}
		for i := d - 1; i >= 0; i-- {
			cur = &recNode{V: int32(i), Next: cur}
		}
		return cur
	}
	mkArr := func(d int) recArrNode {
		cur := recArrNode{V: int32(d), Kids: []recArrNode{}}
		for i := d - 1; i >= 0; i-- {
			cur = recArrNode{V: int32(i), Kids: []recArrNode{cur}}
		}
		return cur
	}
	mkAB := func(d int) *recA {
		var build func(level int) *recA
		build = func(level int) *recA {
			a := &recA{V: int32(level)}
			if level < d {
				b := &recB{W: fmt.Sprintf("w%d", level)}
				if level+1 < d {
					b.A = build(level + 1)
				}
				a.B = b
			}
			return a
		}
		return build(0)
	}

	directSchema := `{"type":"record","name":"Node","fields":[
		{"name":"v","type":"int"},
		{"name":"next","type":["null","Node"],"default":null}]}`
	arrSchema := `{"type":"record","name":"Node","fields":[
		{"name":"v","type":"int"},
		{"name":"kids","type":{"type":"array","items":"Node"}}]}`
	abSchema := `{"type":"record","name":"A","fields":[
		{"name":"v","type":"int"},
		{"name":"b","type":["null",{"type":"record","name":"B","fields":[
			{"name":"w","type":"string"},
			{"name":"a","type":["null","A"],"default":null}]}],"default":null}]}`

	for _, d := range []int{0, 1, 3, 17} {
		t.Run(fmt.Sprintf("direct/depth%d", d), func(t *testing.T) {
			typedCore(t, directSchema, *mkChain(d), func() any { return new(recNode) })
		})
		t.Run(fmt.Sprintf("array/depth%d", d), func(t *testing.T) {
			typedCore(t, arrSchema, mkArr(d), func() any { return new(recArrNode) })
		})
		t.Run(fmt.Sprintf("mutual/depth%d", d), func(t *testing.T) {
			typedCore(t, abSchema, *mkAB(d), func() any { return new(recA) })
		})
	}
}

// typedCore: encode the typed value, where the addressable and
// non-addressable forms must agree. Then decode generic and typed, re-encode
// from the typed decode, and run the JSON twins, all on byte-identical wires.
func typedCore(t *testing.T, schemaJSON string, typedVal any, newTarget func() any) {
	t.Helper()
	s, err := avro.Parse(schemaJSON)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	// Addressable (pointer) vs non-addressable (value) encode parity.
	wVal, err := s.AppendEncode(nil, typedVal)
	if err != nil {
		t.Fatalf("encode value-form: %v", err)
	}
	pv := newTarget()
	// Fill the pointer with the same value for the addressable encode by
	// decoding the value-form wire into it, which also exercises typed decode.
	if _, err := s.Decode(wVal, pv); err != nil {
		t.Fatalf("typed decode: %v", err)
	}
	wPtr, err := s.AppendEncode(nil, pv)
	if err != nil {
		t.Fatalf("encode pointer-form: %v", err)
	}
	if !bytes.Equal(wVal, wPtr) {
		t.Fatalf("addressable vs non-addressable wire differs:\n val=%x\n ptr=%x", wVal, wPtr)
	}
	// Generic decode agrees with typed round-trip.
	var generic any
	if _, err := s.Decode(wVal, &generic); err != nil {
		t.Fatalf("generic decode: %v", err)
	}
	wGen, err := s.AppendEncode(nil, generic)
	if err != nil || !bytes.Equal(wGen, wVal) {
		t.Fatalf("generic re-encode differs: err=%v\n val=%x\n gen=%x", err, wVal, wGen)
	}
	// JSON twins: typed encode, typed decode, generic agreement.
	jVal, err := s.AppendEncodeJSON(nil, typedVal)
	if err != nil {
		t.Fatalf("encodeJSON value-form: %v", err)
	}
	jPtr, err := s.AppendEncodeJSON(nil, pv)
	if err != nil || !bytes.Equal(jVal, jPtr) {
		t.Fatalf("JSON addressable/non-addressable differs: err=%v\n %s\n %s", err, jVal, jPtr)
	}
	pj := newTarget()
	if err := s.DecodeJSON(jVal, pj); err != nil {
		t.Fatalf("typed DecodeJSON: %v", err)
	}
	if j, b := paritySnap(reflect.ValueOf(pj)), paritySnap(reflect.ValueOf(pv)); j != b {
		t.Fatalf("typed DecodeJSON differs from Decode:\n json=%s\n  bin=%s", j, b)
	}
}

// Promotion inside recursion across carriers: writer int chains resolve into
// reader long/double chains through every recursive carrier.
func TestMatrix_RecursionPromotion(t *testing.T) {
	pairs := []struct {
		label  string
		writer string
		reader string
	}{
		{"direct int→long",
			`{"type":"record","name":"N","fields":[{"name":"v","type":"int"},{"name":"next","type":["null","N"],"default":null}]}`,
			`{"type":"record","name":"N","fields":[{"name":"v","type":"long"},{"name":"next","type":["null","N"],"default":null}]}`},
		{"array int→double",
			`{"type":"record","name":"N","fields":[{"name":"v","type":"int"},{"name":"kids","type":{"type":"array","items":"N"}}]}`,
			`{"type":"record","name":"N","fields":[{"name":"v","type":"double"},{"name":"kids","type":{"type":"array","items":"N"}}]}`},
		{"map string→bytes",
			`{"type":"record","name":"N","fields":[{"name":"v","type":"string"},{"name":"kids","type":{"type":"map","values":"N"}}]}`,
			`{"type":"record","name":"N","fields":[{"name":"v","type":"bytes"},{"name":"kids","type":{"type":"map","values":"N"}}]}`},
		{"mutual int→long",
			`{"type":"record","name":"A","fields":[{"name":"v","type":"int"},{"name":"b","type":["null",{"type":"record","name":"B","fields":[{"name":"a","type":["null","A"],"default":null}]}],"default":null}]}`,
			`{"type":"record","name":"A","fields":[{"name":"v","type":"long"},{"name":"b","type":["null",{"type":"record","name":"B","fields":[{"name":"a","type":["null","A"],"default":null}]}],"default":null}]}`},
	}
	for _, p := range pairs {
		t.Run(p.label, func(t *testing.T) {
			w := avro.MustParse(p.writer)
			r := avro.MustParse(p.reader)
			res, err := avro.Resolve(w, r)
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}
			// Build a depth-3 writer value generically against the writer.
			var v any
			switch p.label {
			case "direct int→long":
				v = map[string]any{"v": int32(1), "next": map[string]any{"v": int32(2), "next": map[string]any{"v": int32(3), "next": nil}}}
			case "array int→double":
				v = map[string]any{"v": int32(1), "kids": []any{map[string]any{"v": int32(2), "kids": []any{map[string]any{"v": int32(3), "kids": []any{}}}}}}
			case "map string→bytes":
				v = map[string]any{"v": "a", "kids": map[string]any{"k": map[string]any{"v": "b", "kids": map[string]any{}}}}
			case "mutual int→long":
				v = map[string]any{"v": int32(1), "b": map[string]any{"a": map[string]any{"v": int32(2), "b": nil}}}
			}
			wire, err := w.AppendEncode(nil, v)
			if err != nil {
				t.Fatalf("writer encode: %v", err)
			}
			var got any
			if _, err := res.Decode(wire, &got); err != nil {
				t.Fatalf("resolved decode: %v", err)
			}
			// Spot-check the promoted leaf types at the top level.
			top := got.(map[string]any)
			switch p.label {
			case "direct int→long", "mutual int→long":
				if _, ok := top["v"].(int64); !ok {
					t.Fatalf("v promoted to %T, want int64", top["v"])
				}
			case "array int→double":
				if _, ok := top["v"].(float64); !ok {
					t.Fatalf("v promoted to %T, want float64", top["v"])
				}
			case "map string→bytes":
				if _, ok := top["v"].([]byte); !ok {
					t.Fatalf("v promoted to %T, want []byte", top["v"])
				}
			}
			// And the resolved value re-encodes cleanly against the reader.
			rs := avro.MustParse(p.reader)
			if _, err := rs.AppendEncode(nil, got); err != nil {
				t.Fatalf("re-encode promoted value against reader: %v", err)
			}
		})
	}
}

// ---------- matrix_reject_test.go ----------

// ---------------------------------------------------------------------------
// Rejection-parity matrix: for values that do NOT fit a schema, the binary
// and JSON encoders must agree on rejection. For any wire, the two decoders
// must agree on target rejection. This is historically the largest bug class
// (encode accepts X / decode rejects X, or one wire format accepts what the
// other rejects). Here we assert the parity generatively instead of pinning
// single instances.
// ---------------------------------------------------------------------------

func TestMatrix_EncodeRejectionParity(t *testing.T) {
	cases := []struct {
		label  string
		schema string
		bad    []any
	}{
		{"int", `"int"`, []any{"s", true, []byte{1}, 1.5, float64(math.MaxInt32) * 4, map[string]any{}, math.NaN()}},
		{"long", `"long"`, []any{"s", true, 2.5, math.Inf(1), []any{}}},
		{"float", `"float"`, []any{"s", true, []byte{1}, map[string]any{}}},
		{"double", `"double"`, []any{"s", true, []byte{1}, []any{}}},
		{"boolean", `"boolean"`, []any{int32(1), "true", 0.0, []byte{1}}},
		{"string", `"string"`, []any{true, int32(1), 1.5, []any{}, map[string]any{}}},
		{"bytes", `"bytes"`, []any{true, int32(1), 1.5, []any{1}, map[string]any{}}},
		{"null", `"null"`, []any{int32(0), "", false, []byte{}}},
		{"enum", `{"type":"enum","name":"RJE","symbols":["A","B"]}`,
			[]any{"Z", "", int32(2), int32(-1), true, 1.5}},
		{"fixed2", `{"type":"fixed","name":"RJF","size":2}`,
			[]any{[]byte{1}, []byte{1, 2, 3}, "x", "xyz", true, int32(1)}},
		{"fixed0", `{"type":"fixed","name":"RJF0","size":0}`,
			[]any{[]byte{1}, "x", int32(0)}},
		{"date", `{"type":"int","logicalType":"date"}`, []any{"2024-13-45", true, []byte{1}}},
		{"timestamp", `{"type":"long","logicalType":"timestamp-millis"}`, []any{true, []byte{1}, map[string]any{}}},
		{"uuid-fixed", `{"type":"fixed","name":"RJU","size":16,"logicalType":"uuid"}`,
			[]any{"not-a-uuid", "6ba7b810", true, int32(1)}},
		// NOTE: a non-numeric string against bytes+decimal is accepted as
		// raw bytes: that is the documented bytes/fixed encode-side
		// string-source leniency, and numeric strings coerce to decimal
		// instead. So it stays out of the bad set.
		{"decimal", `{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}`,
			[]any{true, []any{}, map[string]any{}}},
		{"array", `{"type":"array","items":"int"}`, []any{int32(1), "s", map[string]any{"k": int32(1)}, []any{"s"}}},
		{"map", `{"type":"map","values":"int"}`, []any{int32(1), "s", []any{int32(1)}, map[string]any{"k": "s"}}},
		{"record", `{"type":"record","name":"RJR","fields":[{"name":"a","type":"int"}]}`,
			[]any{int32(1), "s", []any{}, map[string]any{"a": "s"}}},
		{"nullunion", `["null","int"]`, []any{"s", true, 1.5, []byte{1}}},
		{"multibranch", `["null","boolean","int"]`, []any{"s", []byte{1}, []any{}, 2.5}},
	}
	const optional = `{"type":"record","name":"RJO","fields":[{"name":"o","type":["null","string"],"default":null}]}`
	positions := []struct {
		label  string
		schema func(in string) string
		wrap   func(v any) any
	}{
		{"top", func(in string) string { return in }, func(v any) any { return v }},
		{"field", func(in string) string {
			return fmt.Sprintf(`{"type":"record","name":"RJW","fields":[{"name":"f","type":%s}]}`, in)
		}, func(v any) any { return map[string]any{"f": v} }},
		{"array-item", func(in string) string { return fmt.Sprintf(`{"type":"array","items":%s}`, in) },
			func(v any) any { return []any{v} }},
		// A record that needs no field takes any map that is not tagged, so a
		// tagged value that fails must not go on to it.
		{"tagged-beside-optional-record", func(in string) string { return "[" + in + "," + optional + "]" }, nil},
		{"tagged-in-tagged-map", func(in string) string {
			return `["null",{"type":"map","values":["null",` + in + "," + optional + "]}]"
		}, nil},
		{"tagged-in-optional-record", func(in string) string {
			return fmt.Sprintf(`["null",{"type":"record","name":"RJT","fields":[{"name":"f","type":["null",%s],"default":null}]}]`, in)
		}, func(v any) any { return map[string]any{"RJT": map[string]any{"f": v}} }},
	}
	for _, c := range cases {
		for _, pos := range positions {
			t.Run(c.label+"/"+pos.label, func(t *testing.T) {
				if strings.HasPrefix(pos.label, "tagged") && (c.schema[0] == '[' || c.label == "null" && pos.label != "tagged-beside-optional-record") {
					t.Skip("not a branch of this union")
				}
				if pos.wrap == nil {
					n := avro.MustParse(c.schema).Root()
					pos.wrap = func(v any) any {
						v = map[string]any{cmp.Or(n.Name, n.Type): v}
						if pos.label == "tagged-in-tagged-map" {
							v = map[string]any{"map": map[string]any{"k": v}}
						}
						return v
					}
				}
				s := avro.MustParse(pos.schema(c.schema))
				// A CustomType that skips the value changes nothing.
				skips := avro.MustParse(pos.schema(c.schema), avro.CustomType{Encode: func(any, *avro.SchemaNode) (any, error) { return nil, avro.ErrSkipCustomType }})
				for i, bad := range c.bad {
					if c.label == "map" && i == 0 && strings.HasPrefix(pos.label, "tagged-") && pos.label != "tagged-in-optional-record" {
						continue // {"map":1} is also a map of int
					}
					vin := pos.wrap(bad)
					_, binErr := s.AppendEncode(nil, vin)
					_, jsonErr := s.AppendEncodeJSON(nil, vin)
					if fmt.Sprint(binErr) != fmt.Sprint(jsonErr) {
						t.Errorf("bad[%d] %#v: encode rejection diverges: binary=%v json=%v",
							i, bad, binErr, jsonErr)
					}
					if binErr == nil {
						t.Errorf("bad[%d] %#v: unexpectedly accepted by both encoders", i, bad)
					}
					if _, err := skips.Encode(vin); err == nil {
						t.Errorf("bad[%d] %#v: accepted with a CustomType that skips it", i, bad)
					}
					if _, err := skips.EncodeJSON(vin); err == nil {
						t.Errorf("bad[%d] %#v: accepted by EncodeJSON with a CustomType that skips it", i, bad)
					}
				}
				// No branch takes an array of an array of a boolean.
				doc, err := json.Marshal(pos.wrap([]any{[]any{true}}))
				if err != nil {
					t.Fatal(err)
				}
				var out any
				if err := s.DecodeJSON(doc, &out); err == nil {
					t.Errorf("DecodeJSON(%s) = %v, want an error", doc, out)
				}
			})
		}
	}
}

// Decode-target rejection parity: for one valid wire, decoding into a
// mismatched Go target must reject on the binary and JSON paths alike.
func TestMatrix_DecodeTargetRejectionParity(t *testing.T) {
	mkTargets := func() map[string]any {
		return map[string]any{
			"int32":   new(int32),
			"int64":   new(int64),
			"float64": new(float64),
			"bool":    new(bool),
			"string":  new(string),
			"bytes":   new([]byte),
			"arr2":    new([2]byte),
			"slice":   new([]int32),
			"map":     new(map[string]int32),
		}
	}
	cases := []struct {
		label   string
		schema  string
		value   any
		accepts map[string]bool // target keys that must accept; all others must reject
	}{
		{"int", `"int"`, int32(7),
			map[string]bool{"int32": true, "int64": true, "float64": true}},
		{"boolean", `"boolean"`, true,
			map[string]bool{"bool": true}},
		{"string", `"string"`, "sv",
			map[string]bool{"string": true, "bytes": true}},
		// [2]byte is a legal exact-length target for 2-byte bytes values
		// (setBytesValue's array arm).
		{"bytes", `"bytes"`, []byte{1, 2},
			map[string]bool{"bytes": true, "string": true, "arr2": true}},
		{"fixed2", `{"type":"fixed","name":"DTF","size":2}`, []byte{1, 2},
			map[string]bool{"bytes": true, "string": true, "arr2": true}},
		// []byte is []uint8, a legitimate typed slice target for
		// array<int> whose values fit uint8.
		{"array-int", `{"type":"array","items":"int"}`, []any{int32(1)},
			map[string]bool{"slice": true, "bytes": true}},
		{"map-int", `{"type":"map","values":"int"}`, map[string]any{"k": int32(1)},
			map[string]bool{"map": true}},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			s := avro.MustParse(c.schema)
			wire := avrotest.MustAppendEncode(t, s, nil, c.value)
			j := avrotest.MustAppendEncodeJSON(t, s, nil, c.value)
			for name, target := range mkTargets() {
				_, binErr := s.Decode(wire, target)
				jsonTargets := mkTargets() // fresh, undamaged by the binary pass
				jsonErr := s.DecodeJSON(j, jsonTargets[name])
				if fmt.Sprint(binErr) != fmt.Sprint(jsonErr) {
					t.Errorf("target %s: decode rejection diverges: binary=%v json=%v", name, binErr, jsonErr)
					continue
				}
				if b, j := paritySnap(reflect.ValueOf(target)), paritySnap(reflect.ValueOf(jsonTargets[name])); b != j {
					t.Errorf("target %s: Decode leaves %s, DecodeJSON %s", name, b, j)
				}
				if want := c.accepts[name]; (binErr == nil) != want {
					t.Errorf("target %s: accept=%v want=%v (binErr=%v)", name, binErr == nil, want, binErr)
				}
			}
		})
	}
}

// ---------- matrix_resolved_json_union_test.go ----------

// ---------------------------------------------------------------------------
// Resolved-schema DecodeJSON union matrix: input form {tagged envelope, bare
// value} x colliding-branch union shapes x reader resolution {identical-branch,
// per-branch-divergent}.
//
// Our independent oracle for every cell is the resolved binary decode of the
// equivalent writer wire. DecodeJSON on a Resolve-returned schema consumes
// writer-shaped JSON, i.e. it is Java's ResolvingDecoder over a JsonDecoder
// built with the writer schema. It must land exactly where resolved.Decode
// lands on the writer binary carrying the same branch choice.
//
//   - tagged cells name a branch via the spec's {"branch": value} envelope.
//     Every shape's branch pair accepts the same value, so the envelope is the
//     only carrier of the writer's choice. Branch identity must survive even
//     though the value alone would first-match an earlier branch.
//   - bare cells carry the value without an envelope, so the decoder commits
//     to the first declaration-order branch of the matching token class, the
//     documented lossy leniency. Resolution then applies to that branch. The
//     oracle is the binary wire of the first-match branch, including where
//     that branch is an enum or fixed declared before a string/bytes sibling.
//
// Shapes include a recursive record pair and a diamond pair, so the dispatch
// is exercised on reference paths, not only on first definitions.
// ---------------------------------------------------------------------------

type resolvedUnionBranch struct {
	name  string // branch name as it appears in the tagged envelope
	value any    // the branch value for the binary-oracle encode
	json  string // the branch value as writer-shaped JSON
}

type resolvedUnionShape struct {
	name        string
	writerUnion string
	// divergentUnion is a reader union whose resolution differs per branch: a
	// dropped enum symbol falling to the reader default, an added defaulted
	// record field, reordered branches. A branch flip then changes the decoded
	// value or index mapping, not just the envelope key.
	divergentUnion string
	branches       []resolvedUnionBranch
	bareJSON       string
	bareValue      any
	bareFirstMatch string // first declaration-order branch of bareJSON's token class
}

func resolvedUnionShapes() []resolvedUnionShape {
	return []resolvedUnionShape{
		{
			name:           "enum-vs-string",
			writerUnion:    `["string",{"type":"enum","name":"E","symbols":["A"]}]`,
			divergentUnion: `["string",{"type":"enum","name":"E","symbols":["Z"],"default":"Z"}]`,
			branches: []resolvedUnionBranch{
				{"string", "A", `"A"`},
				{"E", "A", `"A"`},
			},
			bareJSON: `"A"`, bareValue: "A", bareFirstMatch: "string",
		},
		{
			// Mirrored declaration order: the enum is first, so the bare form
			// commits to the enum branch, not to the string branch. That is
			// the first token-class match in declaration order, same as an
			// unresolved DecodeJSON.
			name:           "enum-before-string",
			writerUnion:    `[{"type":"enum","name":"E","symbols":["A"]},"string"]`,
			divergentUnion: `[{"type":"enum","name":"E","symbols":["Z"],"default":"Z"},"string"]`,
			branches: []resolvedUnionBranch{
				{"E", "A", `"A"`},
				{"string", "A", `"A"`},
			},
			bareJSON: `"A"`, bareValue: "A", bareFirstMatch: "E",
		},
		{
			name:           "two-records",
			writerUnion:    `[{"type":"record","name":"R1","fields":[{"name":"f","type":"string"}]},{"type":"record","name":"R2","fields":[{"name":"f","type":"string"}]}]`,
			divergentUnion: `[{"type":"record","name":"R1","fields":[{"name":"f","type":"string"}]},{"type":"record","name":"R2","fields":[{"name":"f","type":"string"},{"name":"g","type":"int","default":9}]}]`,
			branches: []resolvedUnionBranch{
				{"R1", map[string]any{"f": "x"}, `{"f":"x"}`},
				{"R2", map[string]any{"f": "x"}, `{"f":"x"}`},
			},
			bareJSON: `{"f":"x"}`, bareValue: map[string]any{"f": "x"}, bareFirstMatch: "R1",
		},
		{
			name:           "two-enums",
			writerUnion:    `[{"type":"enum","name":"E1","symbols":["A","B"]},{"type":"enum","name":"E2","symbols":["A","C"]}]`,
			divergentUnion: `[{"type":"enum","name":"E1","symbols":["A","B"]},{"type":"enum","name":"E2","symbols":["C"],"default":"C"}]`,
			branches: []resolvedUnionBranch{
				{"E1", "A", `"A"`},
				{"E2", "A", `"A"`},
			},
			bareJSON: `"A"`, bareValue: "A", bareFirstMatch: "E1",
		},
		{
			name:        "two-fixed",
			writerUnion: `[{"type":"fixed","name":"F1","size":2},{"type":"fixed","name":"F2","size":2}]`,
			// Reordered reader branches: each writer branch maps to a
			// different reader index, so a flipped branch lands on the
			// wrong side of the index remap.
			divergentUnion: `[{"type":"fixed","name":"F2","size":2},{"type":"fixed","name":"F1","size":2}]`,
			branches: []resolvedUnionBranch{
				{"F1", []byte("ab"), `"ab"`},
				{"F2", []byte("ab"), `"ab"`},
			},
			bareJSON: `"ab"`, bareValue: []byte("ab"), bareFirstMatch: "F1",
		},
		{
			name:           "fixed-vs-bytes",
			writerUnion:    `[{"type":"fixed","name":"F","size":2},"bytes"]`,
			divergentUnion: `["bytes",{"type":"fixed","name":"F","size":2}]`,
			branches: []resolvedUnionBranch{
				{"F", []byte("ab"), `"ab"`},
				{"bytes", []byte("ab"), `"ab"`},
			},
			bareJSON: `"ab"`, bareValue: []byte("ab"), bareFirstMatch: "F",
		},
		{
			name:           "map-vs-record",
			writerUnion:    `[{"type":"map","values":"string"},{"type":"record","name":"R","fields":[{"name":"f","type":"string"}]}]`,
			divergentUnion: `[{"type":"map","values":"string"},{"type":"record","name":"R","fields":[{"name":"f","type":"string"},{"name":"g","type":"int","default":5}]}]`,
			branches: []resolvedUnionBranch{
				{"map", map[string]any{"f": "x"}, `{"f":"x"}`},
				{"R", map[string]any{"f": "x"}, `{"f":"x"}`},
			},
			bareJSON: `{"f":"x"}`, bareValue: map[string]any{"f": "x"}, bareFirstMatch: "map",
		},
		{
			// Namespaced records: the envelope key is the fullname, per the
			// spec, and fastavro emits and requires fullname keys. So the
			// wrap and the re-encode's tagged-map acceptance must agree on
			// the qualified form.
			name:           "two-records-namespaced",
			writerUnion:    `[{"type":"record","name":"com.ex.R1","fields":[{"name":"f","type":"string"}]},{"type":"record","name":"com.ex.R2","fields":[{"name":"f","type":"string"}]}]`,
			divergentUnion: `[{"type":"record","name":"com.ex.R1","fields":[{"name":"f","type":"string"}]},{"type":"record","name":"com.ex.R2","fields":[{"name":"f","type":"string"},{"name":"g","type":"int","default":9}]}]`,
			branches: []resolvedUnionBranch{
				{"com.ex.R1", map[string]any{"f": "x"}, `{"f":"x"}`},
				{"com.ex.R2", map[string]any{"f": "x"}, `{"f":"x"}`},
			},
			bareJSON: `{"f":"x"}`, bareValue: map[string]any{"f": "x"}, bareFirstMatch: "com.ex.R1",
		},
		{
			// Recursive branches: each record is self-referential, so the
			// tagged dispatch must hold on a node that re-enters itself.
			// That is the reference path, not only the definition path.
			name:           "two-records-recursive",
			writerUnion:    `[{"type":"record","name":"R1","fields":[{"name":"f","type":"string"},{"name":"next","type":["null","R1"],"default":null}]},{"type":"record","name":"R2","fields":[{"name":"f","type":"string"},{"name":"next","type":["null","R2"],"default":null}]}]`,
			divergentUnion: `[{"type":"record","name":"R1","fields":[{"name":"f","type":"string"},{"name":"next","type":["null","R1"],"default":null}]},{"type":"record","name":"R2","fields":[{"name":"f","type":"string"},{"name":"next","type":["null","R2"],"default":null},{"name":"g","type":"int","default":3}]}]`,
			branches: []resolvedUnionBranch{
				{"R1", map[string]any{"f": "x", "next": map[string]any{"R1": map[string]any{"f": "y", "next": nil}}}, `{"f":"x","next":{"R1":{"f":"y","next":null}}}`},
				{"R2", map[string]any{"f": "x", "next": map[string]any{"R2": map[string]any{"f": "y", "next": nil}}}, `{"f":"x","next":{"R2":{"f":"y","next":null}}}`},
			},
			bareJSON: `{"f":"x","next":null}`, bareValue: map[string]any{"f": "x", "next": nil}, bareFirstMatch: "R1",
		},
		{
			// Diamond: both records reference one shared enum definition, so
			// the dispatch must hold where a named type's second occurrence
			// is a name reference rather than an inline definition.
			name:           "diamond-shared-enum",
			writerUnion:    `[{"type":"record","name":"RA","fields":[{"name":"e","type":{"type":"enum","name":"E","symbols":["A"]}}]},{"type":"record","name":"RB","fields":[{"name":"e","type":"E"}]}]`,
			divergentUnion: `[{"type":"record","name":"RA","fields":[{"name":"e","type":{"type":"enum","name":"E","symbols":["A"]}}]},{"type":"record","name":"RB","fields":[{"name":"e","type":"E"},{"name":"g","type":"int","default":4}]}]`,
			branches: []resolvedUnionBranch{
				{"RA", map[string]any{"e": "A"}, `{"e":"A"}`},
				{"RB", map[string]any{"e": "A"}, `{"e":"A"}`},
			},
			bareJSON: `{"e":"A"}`, bareValue: map[string]any{"e": "A"}, bareFirstMatch: "RA",
		},
	}
}

// assertResolvedJSONMatchesBinary decodes writerJSON via the resolved
// schema's DecodeJSON. It then asserts both the plain and TaggedUnions
// projections land exactly where resolved.Decode lands on the writer binary
// wire carrying the same branch choice. oracleValue spells union choices as
// tagged maps for the writer encode, so the wire index is unambiguous.
func assertResolvedJSONMatchesBinary(t *testing.T, writer, resolved *avro.Schema, oracleValue any, writerJSON string) {
	t.Helper()
	wire, err := writer.Encode(oracleValue)
	if err != nil {
		t.Fatalf("writer Encode of oracle value: %v", err)
	}
	var binPlain, jsonPlain any
	if _, err := resolved.Decode(wire, &binPlain); err != nil {
		t.Fatalf("resolved.Decode (binary oracle): %v", err)
	}
	if err := resolved.DecodeJSON([]byte(writerJSON), &jsonPlain); err != nil {
		t.Fatalf("resolved.DecodeJSON: %v", err)
	}
	if !reflect.DeepEqual(jsonPlain, binPlain) {
		t.Errorf("resolved JSON decode != binary decode:\n  binary=%#v\n  json  =%#v", binPlain, jsonPlain)
	}
	var binTagged, jsonTagged any
	if _, err := resolved.Decode(wire, &binTagged, avro.TaggedUnions()); err != nil {
		t.Fatalf("resolved.Decode (binary oracle, TaggedUnions): %v", err)
	}
	if err := resolved.DecodeJSON([]byte(writerJSON), &jsonTagged, avro.TaggedUnions()); err != nil {
		t.Fatalf("resolved.DecodeJSON (TaggedUnions): %v", err)
	}
	if !reflect.DeepEqual(jsonTagged, binTagged) {
		t.Errorf("resolved JSON decode != binary decode under TaggedUnions (branch identity):\n  binary=%#v\n  json  =%#v", binTagged, jsonTagged)
	}
}

func TestMatrix_ResolvedJSONUnionInputForms(t *testing.T) {
	resolutions := []struct {
		name        string
		readerUnion func(s resolvedUnionShape) string
	}{
		{"identical-branch", func(s resolvedUnionShape) string { return s.writerUnion }},
		{"per-branch-divergent", func(s resolvedUnionShape) string { return s.divergentUnion }},
	}
	for _, s := range resolvedUnionShapes() {
		for _, res := range resolutions {
			writer := avro.MustParse(`{"type":"record","name":"Top","fields":[{"name":"u","type":` + s.writerUnion + `}]}`)
			// The reader always adds a defaulted field, so writer≠reader and
			// Resolve returns a resolving schema. Identical canonicals
			// short-circuit to the reader itself.
			reader := avro.MustParse(`{"type":"record","name":"Top","fields":[{"name":"u","type":` + res.readerUnion(s) + `},{"name":"pad","type":"int","default":0}]}`)
			resolved, err := avro.Resolve(writer, reader)
			if err != nil {
				t.Fatalf("%s/%s: Resolve: %v", s.name, res.name, err)
			}
			for _, b := range s.branches {
				t.Run(s.name+"/"+res.name+"/tagged-"+b.name, func(t *testing.T) {
					assertResolvedJSONMatchesBinary(t, writer, resolved,
						map[string]any{"u": map[string]any{b.name: b.value}},
						`{"u":{"`+b.name+`":`+b.json+`}}`)
				})
			}
			t.Run(s.name+"/"+res.name+"/bare", func(t *testing.T) {
				assertResolvedJSONMatchesBinary(t, writer, resolved,
					map[string]any{"u": map[string]any{s.bareFirstMatch: s.bareValue}},
					`{"u":`+s.bareJSON+`}`)
			})
		}
	}
}

// A map branch whose content is a single-entry object with a branch-named key
// is not a union envelope; schema position decides. At the union node, a
// single-key object naming a branch is the envelope. One level down, inside
// the map branch, the same shape is plain map content. The decode must keep
// the two levels apart: {"map":{"int":3}} is the map branch with the entry
// "int" -> 3, never the int branch with 3.
func TestMatrix_ResolvedJSONUnionEnvelopeShapedMapValue(t *testing.T) {
	writer := avro.MustParse(`{"type":"record","name":"Top","fields":[{"name":"u","type":["int",{"type":"map","values":"int"}]}]}`)
	reader := avro.MustParse(`{"type":"record","name":"Top","fields":[{"name":"u","type":["int",{"type":"map","values":"int"}]},{"name":"pad","type":"int","default":0}]}`)
	resolved := avrotest.MustResolve(t, writer, reader)
	cells := []struct {
		name        string
		oracleValue any
		writerJSON  string
	}{
		// The disambiguation cell: the map's only entry is keyed by a
		// sibling branch's name.
		{"tagged-map-branch-with-branch-named-key",
			map[string]any{"u": map[string]any{"map": map[string]any{"int": 3}}},
			`{"u":{"map":{"int":3}}}`},
		// At the union node the same single-key shape is the envelope.
		{"tagged-int-branch",
			map[string]any{"u": map[string]any{"int": 3}},
			`{"u":{"int":3}}`},
		// Bare map content with a non-branch key: tagged interpretation
		// fails, the bare fallback commits to the map branch.
		{"bare-map-noncolliding-key",
			map[string]any{"u": map[string]any{"map": map[string]any{"k": 3}}},
			`{"u":{"k":3}}`},
	}
	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			assertResolvedJSONMatchesBinary(t, writer, resolved, c.oracleValue, c.writerJSON)
		})
	}
}

// A resolved DecodeJSON must keep three properties together. A Decode-only
// custom on the writer does not run, a tagged union keeps its branch, and the
// reader's custom Decode fires. We pin the last with a domain type
// distinguishable from every built-in decode result, so a pass cannot come from
// plain coercion.
func TestMatrix_ResolvedJSONTaggedUnionWriterDecodeOnlyCustom(t *testing.T) {
	type domainTS struct{ ms int64 }
	ct := avro.CustomType{
		LogicalType: "timestamp-millis", AvroType: "long", GoType: reflect.TypeFor[domainTS](),
		Decode: func(v any, _ *avro.SchemaNode) (any, error) { return domainTS{ms: v.(int64)}, nil },
	}
	schemaJSON := func(extra string) string {
		return `{"type":"record","name":"Top","fields":[` +
			`{"name":"u","type":[{"type":"enum","name":"E1","symbols":["A","B"]},{"type":"enum","name":"E2","symbols":["A","C"]}]},` +
			`{"name":"ts","type":{"type":"long","logicalType":"timestamp-millis"}}` + extra + `]}`
	}
	w := avro.MustParse(schemaJSON(``), ct)
	r := avro.MustParse(schemaJSON(`,{"name":"pad","type":"int","default":0}`), ct)
	resolved, err := avro.Resolve(w, r)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	wire, err := w.Encode(map[string]any{"u": map[string]any{"E2": "A"}, "ts": time.UnixMilli(1700000000000).UTC()})
	if err != nil {
		t.Fatalf("writer Encode: %v", err)
	}
	var binOut, jsonOut any
	if _, err := resolved.Decode(wire, &binOut, avro.TaggedUnions()); err != nil {
		t.Fatalf("resolved.Decode: %v", err)
	}
	if err := resolved.DecodeJSON([]byte(`{"u":{"E2":"A"},"ts":1700000000000}`), &jsonOut, avro.TaggedUnions()); err != nil {
		t.Fatalf("resolved.DecodeJSON: %v", err)
	}
	if !reflect.DeepEqual(jsonOut, binOut) {
		t.Errorf("resolved JSON decode != binary decode:\n  binary=%#v\n  json  =%#v", binOut, jsonOut)
	}
	m, ok := jsonOut.(map[string]any)
	if !ok {
		t.Fatalf("decoded top not a map: %#v", jsonOut)
	}
	if _, ok := m["ts"].(domainTS); !ok {
		t.Errorf("reader custom Decode did not fire (vacuous pass): ts=%#v", m["ts"])
	}
	env, ok := m["u"].(map[string]any)
	if !ok || len(env) != 1 {
		t.Fatalf("union field not enveloped: %#v", m["u"])
	}
	if _, ok := env["E2"]; !ok {
		t.Errorf("tagged branch rewritten: envelope=%#v, want key E2", env)
	}
}

// Here we calibrate representative resolved-JSON union cells against
// fastavro's json_reader, with writer->reader migration (the "jsonread"
// oracle op with a reader schema). Resolution applies to the branch named by
// the tagged envelope, not the value's first-match. Skips when the fastavro
// oracle is unavailable.
func TestDifferentialFastavroResolvedJSONUnion(t *testing.T) {
	o := startOracle(t)

	// jsonNorm routes twmb's decoded value through encoding/json. It then
	// compares against the oracle's JSON-decoded values, with numbers
	// becoming float64 on both sides.
	jsonNorm := func(t *testing.T, v any) any {
		t.Helper()
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("normalize twmb value: %v", err)
		}
		var out any
		if err := json.Unmarshal(b, &out); err != nil {
			t.Fatalf("normalize twmb value: %v", err)
		}
		return out
	}

	topWriter := func(union string) string {
		return `{"type":"record","name":"Top","fields":[{"name":"u","type":` + union + `}]}`
	}
	topReader := func(union string) string {
		return `{"type":"record","name":"Top","fields":[{"name":"u","type":` + union + `},{"name":"pad","type":"int","default":0}]}`
	}
	cells := []struct {
		name   string
		writer string
		reader string
		json   string
	}{
		// The value-divergence headline: the writer names E2/"A", and
		// the reader E2 drops "A". Resolving the true branch therefore
		// yields the reader enum default "Y"; a flip to E1 would keep "A".
		{"top-level-two-enums-default-remap",
			`[{"type":"enum","name":"E1","symbols":["A"]},{"type":"enum","name":"E2","symbols":["A","Y"]}]`,
			`[{"type":"enum","name":"E1","symbols":["A"]},{"type":"enum","name":"E2","symbols":["Y"],"default":"Y"}]`,
			`{"E2":"A"}`},
		{"two-records-divergent",
			topWriter(`[{"type":"record","name":"R1","fields":[{"name":"f","type":"string"}]},{"type":"record","name":"R2","fields":[{"name":"f","type":"string"}]}]`),
			topReader(`[{"type":"record","name":"R1","fields":[{"name":"f","type":"string"}]},{"type":"record","name":"R2","fields":[{"name":"f","type":"string"},{"name":"g","type":"int","default":9}]}]`),
			`{"u":{"R2":{"f":"x"}}}`},
		{"map-vs-record-identical",
			topWriter(`[{"type":"map","values":"string"},{"type":"record","name":"R","fields":[{"name":"f","type":"string"}]}]`),
			topReader(`[{"type":"map","values":"string"},{"type":"record","name":"R","fields":[{"name":"f","type":"string"}]}]`),
			`{"u":{"R":{"f":"x"}}}`},
		{"union-of-map-envelope-shaped-value",
			topWriter(`["int",{"type":"map","values":"int"}]`),
			topReader(`["int",{"type":"map","values":"int"}]`),
			`{"u":{"map":{"int":3}}}`},
	}
	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			resp := o.call(oracleJob{Op: "jsonread",
				Schema: json.RawMessage(c.writer),
				Reader: json.RawMessage(c.reader),
				JSON:   c.json,
			})
			if !resp.OK {
				t.Fatalf("fastavro json_reader+migration: %s", resp.Err)
			}
			if len(resp.Values) != 1 {
				t.Fatalf("fastavro returned %d values: %v", len(resp.Values), resp.Values)
			}
			w := avro.MustParse(c.writer)
			r := avro.MustParse(c.reader)
			resolved := avrotest.MustResolve(t, w, r)
			var got any
			if err := resolved.DecodeJSON([]byte(c.json), &got); err != nil {
				t.Fatalf("resolved.DecodeJSON: %v", err)
			}
			if norm := jsonNorm(t, got); !reflect.DeepEqual(norm, resp.Values[0]) {
				t.Errorf("twmb resolved JSON decode != fastavro json_reader migration:\n  twmb     = %#v\n  fastavro = %#v", norm, resp.Values[0])
			}
		})
	}
}

// ---------- matrix_reuse_test.go ----------

// ---------------------------------------------------------------------------
// Target-reuse matrix: here we decode into already-populated targets. The
// matrix core always decodes into fresh targets. The reuse semantics have
// their own documented contracts, and historically their own bugs. Map targets
// retain non-schema keys while schema fields overwrite, slices are rewritten
// to the new length in their own backing array, and pointers are
// reused. A map, a []any, or a *big.Rat in an any is decoded into as well, so
// a value you took out of a target can change on the next decode. Every
// fragment kind drives a decode-twice cycle on the same target, on both wire
// formats.
// ---------------------------------------------------------------------------

func TestMatrix_TargetReusePerKind(t *testing.T) {
	for _, fr := range matFrags() {
		if fr.kind == "null" {
			continue // a null field decodes to nil regardless of reuse
		}
		if len(fr.values) < 2 {
			continue // reuse needs two distinct values
		}
		t.Run(fr.label, func(t *testing.T) {
			u := &uniq{}
			schema := fmt.Sprintf(`{"type":"record","name":"RU","fields":[{"name":"f","type":%s}]}`, fr.schema(u))
			s := avro.MustParse(schema)
			w1, err := s.AppendEncode(nil, map[string]any{"f": fr.values[0]})
			if err != nil {
				t.Fatalf("encode v0: %v", err)
			}
			w2, err := s.AppendEncode(nil, map[string]any{"f": fr.values[1]})
			if err != nil {
				t.Fatalf("encode v1: %v", err)
			}
			var want1, want2 any
			if _, err := s.Decode(w1, &want1); err != nil {
				t.Fatalf("fresh decode v0: %v", err)
			}
			if _, err := s.Decode(w2, &want2); err != nil {
				t.Fatalf("fresh decode v1: %v", err)
			}

			// Sequential binary decodes into the same *any: the second
			// value fully replaces the schema field. A pre-seeded
			// non-schema key is retained, the documented stale-key
			// contract.
			var reused any = map[string]any{"stale": "keepme"}
			if _, err := s.Decode(w1, &reused); err != nil {
				t.Fatalf("reuse decode #1: %v", err)
			}
			if _, err := s.Decode(w2, &reused); err != nil {
				t.Fatalf("reuse decode #2: %v", err)
			}
			m := reused.(map[string]any)
			if m["stale"] != "keepme" {
				t.Fatalf("non-schema key dropped on reuse: %#v", m)
			}
			if !matEqual(m["f"], want2.(map[string]any)["f"]) {
				t.Fatalf("reused decode field stale:\n got=%#v\nwant=%#v", m["f"], want2.(map[string]any)["f"])
			}
			// The reused tree re-encodes onto w2's wire after dropping the
			// foreign key (schema-driven encode ignores extra keys).
			re, err := s.AppendEncode(nil, m)
			if err != nil || !bytes.Equal(re, w2) {
				t.Fatalf("reused tree re-encode: err=%v\n re=%x\n w2=%x", err, re, w2)
			}
			// A decode that fails leaves your value in the target. A
			// truncated wire that still decodes is not checked.
			if len(w2) > 0 {
				prev := any("caller")
				if _, err := s.Decode(w2[:len(w2)-1], &prev); err != nil && prev != "caller" {
					t.Fatalf("a failed decode left %#v in the target, want the caller's value", prev)
				}
			}

			// JSON decode into the same pre-populated map behaves alike. A
			// field value that is not a map, a []any, or a pointer is replaced.
			j1 := avrotest.MustAppendEncodeJSON(t, s, nil, want1)
			j2, err := s.AppendEncodeJSON(nil, want2)
			if err != nil {
				t.Fatalf("encodeJSON: %v", err)
			}
			var jreused any = map[string]any{"stale": "keepme", "f": "overwrite-me"}
			avrotest.MustDecodeJSON(t, s, j1, &jreused)
			if !matEqual(jreused.(map[string]any)["f"], want1.(map[string]any)["f"]) {
				t.Fatalf("JSON reuse did not replace a string field value: %#v", jreused.(map[string]any)["f"])
			}
			if err := s.DecodeJSON(j2, &jreused); err != nil {
				t.Fatalf("JSON reuse decode: %v", err)
			}
			jm := jreused.(map[string]any)
			if jm["stale"] != "keepme" {
				t.Fatalf("JSON reuse dropped non-schema key: %#v", jm)
			}
			if !matEqual(jm["f"], want2.(map[string]any)["f"]) {
				t.Fatalf("JSON reuse field stale: %#v", jm["f"])
			}

			// The next decode into a []any decodes into each element the
			// array has an item for, whether the next array fits the slice
			// or outgrows it, so a map or a *big.Rat you took out of the
			// slice changes; see checkTakenOut. The second value of every
			// fragment has the keys of the first, so the used slice decodes
			// to what a new slice decodes to. A record with one array field
			// has the array's own wire.
			arr := avro.MustParse(fmt.Sprintf(`{"type":"array","items":%s}`, fr.schema(&uniq{})))
			holder := avro.MustParse(fmt.Sprintf(`{"type":"record","name":"ReuseHolder","fields":[{"name":"f","type":%s}]}`, arr.String()))
			item, err := avro.MustParse(fr.schema(&uniq{})).AppendEncode(nil, fr.values[1])
			if err != nil {
				t.Fatalf("encode item: %v", err)
			}
			firstValue, secondValue := []any{fr.values[0], fr.values[0]}, []any{fr.values[1], fr.values[1]}
			for _, w := range reuseWires {
				first := w.encode(t, arr, firstValue)
				var wantKept []any
				w.mustDecode(t, arr, first, &wantKept)
				for _, n := range []int{1, 3} {
					second := w.encode(t, arr, slices.Repeat([]any{fr.values[1]}, n))
					if w.name == "binary" {
						// One block per item, so that every block after the
						// first starts inside the used slice.
						second = frameVariants(slices.Repeat([][]byte{item}, n))["block-per-item"]
					}
					var want []any
					w.mustDecode(t, arr, second, &want)
					var top []any
					var field struct {
						F []any `avro:"f"`
					}
					for name, target := range map[string]struct {
						schema *avro.Schema
						ptr    any
						elems  *[]any
						wire   func([]byte) []byte
					}{
						"slice":        {arr, &top, &top, func(b []byte) []byte { return b }},
						"struct field": {holder, &field, &field.F, func(b []byte) []byte { return w.wrapField(holder, b) }},
					} {
						name := w.name + "/" + name
						w.mustDecode(t, target.schema, target.wire(first), target.ptr)
						kept := slices.Clone(*target.elems)
						w.mustDecode(t, target.schema, target.wire(second), target.ptr)
						checkTakenOut(t, fmt.Sprintf("%s, second decode of %d", name, n), kept, *target.elems, wantKept)
						if !matEqual(*target.elems, want) {
							t.Errorf("%s: second decode of %d into the used slice:\n got=%#v\nwant=%#v", name, n, *target.elems, want)
						}
					}
				}

				// The same for a Go array of any, which takes two items, and
				// for an interface type with no methods, an any by another
				// name.
				second := w.encode(t, arr, secondValue)
				var goArr, wantArr [2]any
				w.mustDecode(t, arr, second, &wantArr)
				w.mustDecode(t, arr, first, &goArr)
				kept := goArr
				w.mustDecode(t, arr, second, &goArr)
				checkTakenOut(t, w.name+"/Go array", kept[:], goArr[:], wantKept)
				if !matEqual(goArr[:], wantArr[:]) {
					t.Errorf("%s/Go array: second decode into the used array:\n got=%#v\nwant=%#v", w.name, goArr, wantArr)
				}
				var named []reuseEmptyInterface
				w.mustDecode(t, arr, first, &named)
				keptNamed := slices.Clone(named)
				w.mustDecode(t, arr, second, &named)
				asAny := func(s []reuseEmptyInterface) []any {
					out := make([]any, len(s))
					for i, v := range s {
						out[i] = v
					}
					return out
				}
				checkTakenOut(t, w.name+"/defined empty interface", asAny(keptNamed), asAny(named), wantKept)
				if !matEqual(asAny(named), wantArr[:]) {
					t.Errorf("%s/defined empty interface: second decode into the used slice:\n got=%#v\nwant=%#v", w.name, named, wantArr)
				}
			}
		})
	}
}

// TestMatrix_UsedTargetParity decodes each fragment, and each union the reuse
// rules act on, with Decode and with DecodeJSON into every target shape that
// can already have a value, starting from each of many old values, with and
// without TaggedUnions. DecodeJSON reads what EncodeJSON writes, the bare form
// of it, and a respelling of it that other producers may write. The decoders
// must agree: both fail or neither does, and they leave the same value and
// reuse the same containers, after one decode and after two in a row. A decode
// that fails, at its first byte or in a CustomType Decode that returns an error
// or panics, must leave the target as the decode before it left it. A decode
// that fails partway leaves an any target with the value it had, or with the
// same container, which the decode may have written into.
// TestMatrix_TargetReusePerKind checks one target shape against a fresh decode;
// this test crosses the target shapes and the old values.
func TestMatrix_UsedTargetParity(t *testing.T) {
	t.Parallel()
	ct := parityCustom()
	schemas := parityCases()

	positions := parityPositions()

	type input struct {
		bin, js   []byte
		bare      []byte // the bare JSON, or nil when it has more than one reading
		respelled []byte // js as parityRespell spells it
		panics    bool
	}
	rng := rand.New(rand.NewPCG(1, 2))
	var failures []string
	fail := func(format string, args ...any) {
		failures = append(failures, fmt.Sprintf(format, args...))
	}
	bareRuns := 0
	for _, option := range []struct {
		name string
		opts []avro.Opt
	}{
		{"plain", nil},
		{"tagged", []avro.Opt{avro.TaggedUnions()}},
		{"tagged+logical", []avro.Opt{avro.TaggedUnions(), avro.TagLogicalTypes()}},
	} {
		opts := option.opts
		for _, pos := range positions {
			for _, sc := range schemas {
				s := avro.MustParse(pos.schema(sc.text), ct)
				top := avro.MustParse(sc.text, ct)
				union := strings.HasPrefix(sc.text, "[")
				enc := func(v any) input {
					in := input{
						bin: avrotest.MustAppendEncode(t, s, nil, pos.wrap(v), avro.TaggedUnions()),
						js:  avrotest.MustAppendEncodeJSON(t, s, nil, pos.wrap(v), avro.TaggedUnions()),
					}
					if bare := avrotest.MustAppendEncodeJSON(t, s, nil, pos.wrap(v)); !parityBareAmbiguous(s, bare) {
						in.bare = bare
					}
					in.respelled = parityRespell(rng, in.js)
					return in
				}
				var oks []input
				var bads [][]input  // the inputs that fail, after each value of oks
				var partway []input // arrays whose last item fails
				// moneys reports whether v is an array of money values.
				moneys := func(v any) bool {
					items, ok := v.([]any)
					for _, x := range items {
						_, ok = x.(*parityMoney)
						if !ok {
							break
						}
					}
					return ok && len(items) > 0
				}
				for _, v := range sc.vals {
					oks = append(oks, enc(v))
					if moneys(v) {
						items := v.([]any)
						in := enc(append(slices.Clone(items), &parityMoney{parityMoneyFails}))
						in.bare = nil
						partway = append(partway, in)
					}
					var bad []input
					topBin := avrotest.MustAppendEncode(t, top, nil, v, avro.TaggedUnions())
					topJS := string(avrotest.MustAppendEncodeJSON(t, top, nil, v, avro.TaggedUnions()))
					switch {
					case !union:
						bad = append(bad, input{bin: pos.binPre, js: []byte(pos.jsWrap(`!`))})
					case v != nil && strings.HasPrefix(topJS, `{"`):
						tag := topJS[2:strings.Index(topJS, `":`)]
						bad = append(bad, input{bin: append(slices.Clone(pos.binPre), topBin[0]), js: []byte(pos.jsWrap(`{"` + tag + `":!}`))})
					}
					if sc.custom {
						fails, panics := any(&parityMoney{parityMoneyFails}), any(&parityMoney{parityMoneyPanics})
						if moneys(v) {
							fails, panics = []any{fails}, []any{panics}
						}
						f, pn := enc(fails), enc(panics)
						pn.panics = true
						bad = append(bad, f, pn)
					}
					bads = append(bads, bad)
				}
				// decode decodes in with decoder w (0 for Decode, 1 for
				// DecodeJSON, 2 for DecodeJSON of the bare form, 3 for
				// DecodeJSON of the respelling) into ptr, and returns the
				// error and what a panic recovered.
				decode := func(w int, in input, ptr any) (err error, panicked any) {
					defer func() {
						panicked = recover()
						if bad := parityBadError(err); bad != "" {
							fail("%s | %s: %s", option.name, sc.name, bad)
						}
					}()
					switch w {
					case 0:
						_, err = s.Decode(in.bin, ptr, opts...)
						return err, nil
					case 1:
						return s.DecodeJSON(in.js, ptr, opts...), nil
					case 2:
						return s.DecodeJSON(in.bare, ptr, opts...), nil
					}
					return s.DecodeJSON(in.respelled, ptr, opts...), nil
				}
				decoders := [4]string{"Decode", "DecodeJSON", "DecodeJSON of the bare form", "DecodeJSON of the respelling"}
				for _, old := range parityOlds() {
					cell := fmt.Sprintf("%s | %s | %s | old %s", option.name, pos.name, sc.name, old.name)
					// compare decodes first, if it is not nil, and then in,
					// on each decoder from a new old value, and compares each
					// JSON decode with Decode.
					compare := func(label string, first *input, in input) {
						var res, errs [4]string
						var reused, firstFailed, ran, sem [4]bool
						for w := range 4 {
							// A bare form with two readings does not name
							// the branch Decode reads, as DecodeJSON's doc
							// says.
							if w == 2 && (in.bare == nil || first != nil && first.bare == nil) {
								continue
							}
							// The spelling of a value has no bearing on what a
							// second decode reuses, so one decode is enough.
							if w == 3 && first != nil {
								continue
							}
							ran[w] = true
							if w == 2 {
								bareRuns++
							}
							o := old.mk()
							ptr, get := pos.target(o)
							if ptr == nil {
								return
							}
							before := get()
							if first != nil {
								if err, pn := decode(w, *first, ptr); err != nil || pn != nil {
									firstFailed[w] = true
									continue
								}
								before = get()
							}
							err, pn := decode(w, in, ptr)
							if pn != nil {
								fail("%s | %s: decoder %d panicked: %v", cell, label, w, pn)
								return
							}
							if err != nil {
								errs[w] = err.Error()
								var se *avro.SemanticError
								sem[w] = errors.As(err, &se)
							}
							got := get()
							res[w] = paritySnap(reflect.ValueOf(got))
							id := parityID(parityInside(before))
							reused[w] = id != 0 && id == parityID(parityInside(got))
						}
						for w := 1; w < 4; w++ {
							switch d := decoders[w]; {
							case !ran[w]:
							case firstFailed[0] != firstFailed[w]:
								fail("%s | %s: the first decode failed on Decode: %v, on %s: %v", cell, label, firstFailed[0], d, firstFailed[w])
							case firstFailed[0]:
							case (errs[0] == "") != (errs[w] == ""):
								fail("%s | %s: Decode error %q, %s error %q", cell, label, errs[0], d, errs[w])
							case w == 3 && errs[0] != "":
								// The order of the keys decides which field a
								// failing decode reaches first.
							case sem[0] != sem[w]:
								fail("%s | %s: Decode error %q is a SemanticError: %v, %s error %q: %v", cell, label, errs[0], sem[0], d, errs[w], sem[w])
							case errs[0] != errs[w]:
								fail("%s | %s: Decode error %q, %s error %q", cell, label, errs[0], d, errs[w])
							case res[0] != res[w]:
								fail("%s | %s: Decode left %s, %s left %s (errors %q, %q)", cell, label, res[0], d, res[w], errs[0], errs[w])
							case errs[0] == "" && reused[0] != reused[w]:
								fail("%s | %s: Decode reused the old value: %v, %s: %v", cell, label, reused[0], d, reused[w])
							}
						}
					}
					for i, in := range oks {
						compare(fmt.Sprintf("value %d", i), nil, in)
						for j := range oks {
							compare(fmt.Sprintf("value %d then %d", i, j), &oks[i], oks[j])
						}
						// An array whose last item fails leaves the same
						// items written into the old backing array on both
						// decoders.
						for j := range partway {
							compare(fmt.Sprintf("value %d then array %d failing at its last item", i, j), &oks[i], partway[j])
						}
						for _, bad := range bads[i] {
							for w := range 2 {
								o := old.mk()
								ptr, get := pos.target(o)
								if ptr == nil {
									break
								}
								// compare checks that this decode fails on
								// both decoders or on neither.
								if err, pn := decode(w, in, ptr); err != nil || pn != nil {
									continue
								}
								mid := get()
								before := paritySnap(reflect.ValueOf(mid))
								err, pn := decode(w, bad, ptr)
								switch {
								case pn != nil && (!bad.panics || pn != errParityMoney):
									fail("%s | value %d then a failure: decoder %d panicked: %v", cell, i, w, pn)
									continue
								case pn == nil && err == nil && w == 0:
									continue // a value of zero bytes decodes from the prefix alone
								case pn == nil && err == nil:
									fail("%s | value %d then a failure: %s did not fail on %s, where Decode fails", cell, i, decoders[w], bad.js)
									continue
								}
								got := get()
								if after := paritySnap(reflect.ValueOf(got)); after != before || parityID(got) != parityID(mid) || parityID(parityInside(got)) != parityID(parityInside(mid)) {
									fail("%s | value %d then a failure: decoder %d changed the target from %s to %s (error %v)", cell, i, w, before, after, err)
								}
							}
						}
						// The same value cut by its last byte fails partway.
						// Only the target itself keeps its value: a slot in
						// a container the decode fills is written as it goes.
						cut := input{bin: in.bin[:max(len(in.bin)-1, 0)], js: in.js[:max(len(in.js)-1, 0)]}
						for w := range 2 {
							o := old.mk()
							ptr, get := pos.target(o)
							if ptr == nil || pos.name != "top" && pos.name != "*any target" {
								break
							}
							if err, pn := decode(w, in, ptr); err != nil || pn != nil {
								continue
							}
							mid := get()
							err, pn := decode(w, cut, ptr)
							switch {
							case pn != nil:
								fail("%s | value %d then the value cut short: decoder %d panicked: %v", cell, i, w, pn)
								continue
							case err == nil:
								// The cut is a value of its own on one wire
								// and not the other: a null has no byte to
								// cut, and the JSON 12 cut short is 1.
								continue
							}
							got := get()
							if parityID(got) != parityID(mid) || parityID(mid) == 0 && paritySnap(reflect.ValueOf(got)) != paritySnap(reflect.ValueOf(mid)) {
								fail("%s | value %d then the value cut short: decoder %d replaced %s with %s (error %v)", cell, i, w, paritySnap(reflect.ValueOf(mid)), paritySnap(reflect.ValueOf(got)), err)
							}
						}
					}
				}
			}
		}
	}
	// The bare form runs about 870,000 times; an ambiguity check that
	// grew too wide would skip it.
	if bareRuns < 500000 {
		t.Errorf("the bare JSON form decoded %d times, want it on most cells", bareRuns)
	}
	parityReport(t, failures)
}

// parityPosition is a Go value that has a slot for a decoded value: the
// schema around the value, the value that goes in the slot when encoding, and
// the target with its old value when decoding.
type parityPosition struct {
	name   string
	schema func(string) string
	wrap   func(any) any
	target func(old any) (ptr any, get func() any)
	binPre []byte // the wire before the value
	jsWrap func(string) string
	// typed says the value goes in a slot of the old value's own type,
	// not an any, which a decode that fails partway can write into.
	typed bool
}

// parityPositions returns the slots the parity matrices decode into: an any,
// a *any, a slice element, a map value, a record field, an ArrayRecord slot,
// and a struct field, each as an any, and as a slot of the old value's own
// type.
func parityPositions() []parityPosition {
	id := func(s string) string { return s }
	arr := func(s string) string { return `{"type":"array","items":` + s + `}` }
	mp := func(s string) string { return `{"type":"map","values":` + s + `}` }
	rec := func(s string) string { return `{"type":"record","name":"H","fields":[{"name":"f","type":` + s + `}]}` }
	same := func(v any) any { return v }
	inArr := func(v any) any { return []any{v} }
	inMap := func(v any) any { return map[string]any{"k": v} }
	inRec := func(v any) any { return map[string]any{"f": v} }
	jArr := func(s string) string { return `[` + s + `]` }
	jMap := func(s string) string { return `{"k":` + s + `}` }
	jRec := func(s string) string { return `{"f":` + s + `}` }
	// from returns the value at key in the container x has, or a marker
	// that names what x has instead.
	from := func(x any, key any) any {
		switch c := x.(type) {
		case []any:
			if len(c) > 0 {
				return c[0]
			}
		case map[string]any:
			if k, ok := key.(string); ok {
				return c[k]
			}
		case avro.ArrayRecord:
			if len(c) > 0 {
				return c[0]
			}
		}
		return fmt.Sprintf("<%T>", x)
	}
	positions := []parityPosition{
		{"top", id, same, func(o any) (any, func() any) { x := o; return &x, func() any { return x } }, nil, id, false},
		{"*any target", id, same, func(o any) (any, func() any) { x := o; p := &x; return &p, func() any { return x } }, nil, id, false},
		{"[]any elem", arr, inArr, func(o any) (any, func() any) { x := []any{o}; return &x, func() any { return from(x, 0) } }, []byte{2}, jArr, false},
		{"any([]any) elem", arr, inArr, func(o any) (any, func() any) { var x any = []any{o}; return &x, func() any { return from(x, 0) } }, []byte{2}, jArr, false},
		{"[1]any elem", arr, inArr, func(o any) (any, func() any) { x := [1]any{o}; return &x, func() any { return x[0] } }, []byte{2}, jArr, false},
		{"[]named-interface elem", arr, inArr, func(o any) (any, func() any) {
			x := []reuseEmptyInterface{o}
			return &x, func() any {
				if len(x) == 0 {
					return "<empty>"
				}
				return x[0]
			}
		}, []byte{2}, jArr, false},
		{"map[string]any value", mp, inMap, func(o any) (any, func() any) { x := map[string]any{"k": o}; return &x, func() any { return x["k"] } }, []byte{2, 2, 'k'}, jMap, false},
		{"any(map) value", mp, inMap, func(o any) (any, func() any) {
			var x any = map[string]any{"k": o}
			return &x, func() any { return from(x, "k") }
		}, []byte{2, 2, 'k'}, jMap, false},
		{"any(map) record field", rec, inRec, func(o any) (any, func() any) {
			var x any = map[string]any{"f": o}
			return &x, func() any { return from(x, "f") }
		}, nil, jRec, false},
		{"map[string]any record field", rec, inRec, func(o any) (any, func() any) { x := map[string]any{"f": o}; return &x, func() any { return x["f"] } }, nil, jRec, false},
		{"ArrayRecord slot", rec, inRec, func(o any) (any, func() any) { x := avro.ArrayRecord{o}; return &x, func() any { return from(x, 0) } }, nil, jRec, false},
		{"any(ArrayRecord) slot", rec, inRec, func(o any) (any, func() any) {
			var x any = avro.ArrayRecord{o}
			return &x, func() any { return from(x, 0) }
		}, nil, jRec, false},
		{"struct any field", rec, inRec, func(o any) (any, func() any) { x := parityHolder{F: o}; return &x, func() any { return x.F } }, nil, jRec, false},
		{"struct *any field", rec, inRec, func(o any) (any, func() any) {
			a := o
			x := parityHolderP{F: &a}
			return &x, func() any {
				if x.F == nil {
					return nil
				}
				return *x.F
			}
		}, nil, jRec, false},
	}
	// Each old value is also a slot of its own type: a struct field, a
	// pointer field, a slice element, and a map value. A nil has no type.
	typedIn := func(name string, schema func(string) string, wrap func(any) any, binPre []byte, jsWrap func(string) string, mk func(t reflect.Type, o reflect.Value) (ptr reflect.Value, get func() reflect.Value)) parityPosition {
		return parityPosition{name, schema, wrap, func(o any) (any, func() any) {
			if o == nil {
				return nil, nil
			}
			ptr, get := mk(reflect.TypeOf(o), reflect.ValueOf(o))
			return ptr.Interface(), func() any { return get().Interface() }
		}, binPre, jsWrap, true}
	}
	field := func(t reflect.Type) reflect.Type {
		return reflect.StructOf([]reflect.StructField{{Name: "F", Type: t, Tag: `avro:"f"`}})
	}
	positions = append(positions,
		typedIn("struct field of the old type", rec, inRec, nil, jRec, func(t reflect.Type, o reflect.Value) (reflect.Value, func() reflect.Value) {
			p := reflect.New(field(t))
			p.Elem().Field(0).Set(o)
			return p, func() reflect.Value { return p.Elem().Field(0) }
		}),
		typedIn("struct field of a pointer to the old type", rec, inRec, nil, jRec, func(t reflect.Type, o reflect.Value) (reflect.Value, func() reflect.Value) {
			p := reflect.New(field(reflect.PointerTo(t)))
			p.Elem().Field(0).Set(reflect.New(t))
			p.Elem().Field(0).Elem().Set(o)
			return p, func() reflect.Value { return p.Elem().Field(0) }
		}),
		typedIn("slice element of the old type", arr, inArr, []byte{2}, jArr, func(t reflect.Type, o reflect.Value) (reflect.Value, func() reflect.Value) {
			p := reflect.New(reflect.SliceOf(t))
			p.Elem().Set(reflect.Append(p.Elem(), o))
			return p, func() reflect.Value {
				if p.Elem().Len() == 0 {
					return reflect.ValueOf("<empty>")
				}
				return p.Elem().Index(0)
			}
		}),
		typedIn("map value of the old type", mp, inMap, []byte{2, 2, 'k'}, jMap, func(t reflect.Type, o reflect.Value) (reflect.Value, func() reflect.Value) {
			p := reflect.New(reflect.MapOf(reflect.TypeFor[string](), t))
			p.Elem().Set(reflect.MakeMap(p.Elem().Type()))
			p.Elem().SetMapIndex(reflect.ValueOf("k"), o)
			return p, func() reflect.Value {
				if v := p.Elem().MapIndex(reflect.ValueOf("k")); v.IsValid() {
					return v
				}
				return reflect.ValueOf("<missing>")
			}
		}),
	)
	return positions
}

// parityCase is one schema the parity matrices decode, with values for it.
// custom says the values of parityCustom that fail and panic apply.
type parityCase struct {
	name, text string
	vals       []any
	custom     bool
}

// parityCases returns each fragment, each union the reuse rules act on, and a
// few containers and custom types, with up to two values each.
func parityCases() []parityCase {
	const (
		recP = `{"type":"record","name":"P","fields":[{"name":"a","type":"long"}]}`
		recQ = `{"type":"record","name":"Q","fields":[{"name":"q","type":"long"}]}`
		arrL = `{"type":"array","items":"long"}`
		mapL = `{"type":"map","values":"long"}`
		dec  = `{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}`
		mon  = `{"type":"long","logicalType":"money"}`
	)
	p := func(n int64) any { return map[string]any{"a": n} }
	var cases []parityCase
	for _, fr := range matFrags() {
		cases = append(cases, parityCase{fr.label, fr.schema(&uniq{}), fr.values[:min(2, len(fr.values))], false})
	}
	return append(cases, []parityCase{
		{"u[null,record]", `["null",` + recP + `]`, []any{nil, p(1)}, false},
		{"u[null,record M{M}]", `["null",{"type":"record","name":"M","fields":[{"name":"M","type":` + mapL + `},{"name":"x","type":"long"}]}]`, []any{nil, map[string]any{"M": map[string]any{"k": int64(1)}, "x": int64(2)}}, false},
		{"u[array,record]", `[` + arrL + `,` + recP + `]`, []any{[]any{int64(1)}, p(7)}, false},
		{"u[recP,recQ]", `[` + recP + `,` + recQ + `]`, []any{map[string]any{"P": p(1)}, map[string]any{"Q": map[string]any{"q": int64(2)}}}, false},
		{"u[recP,map]", `[` + recP + `,` + mapL + `]`, []any{map[string]any{"P": p(1)}, map[string]any{"map": map[string]any{"k": int64(5)}}}, false},
		{"u[long,decimal]", `["long",` + dec + `]`, []any{int64(7), big.NewRat(5, 4)}, false},
		{"u[long,map]", `["long",` + mapL + `]`, []any{int64(7), map[string]any{"k": int64(5)}}, false},
		{"u[map,int]", `[` + mapL + `,"int"]`, []any{int32(7), map[string]any{"int": int64(1) << 40}}, false},
		{"u[map<double>,long]", `[{"type":"map","values":"double"},"long"]`, []any{int64(7), map[string]any{"long": 1.5}}, false},
		{"u[money,map]", `[` + mon + `,` + mapL + `]`, []any{&parityMoney{5}, map[string]any{"k": int64(5)}}, true},
		{"u[null,array,map,string]", `["null",` + arrL + `,` + mapL + `,"string"]`, []any{nil, []any{int64(1)}, map[string]any{"k": int64(5)}, "x"}, false},
		{"u[bytes,string]", `["bytes","string"]`, []any{map[string]any{"bytes": []byte("b")}, map[string]any{"string": "x"}}, false},
		{"array<record>", `{"type":"array","items":` + recP + `}`, []any{[]any{p(1)}, []any{p(2), p(3)}}, false},
		{"array<u[null,long]>", `{"type":"array","items":["null","long"]}`, []any{[]any{nil, int64(1)}, []any{int64(2)}}, false},
		{"map<record>", `{"type":"map","values":` + recP + `}`, []any{map[string]any{"k": p(1)}}, false},
		{"money", mon, []any{&parityMoney{5}}, true},
		{"array<money>", `{"type":"array","items":` + mon + `}`, []any{[]any{&parityMoney{5}}, []any{&parityMoney{6}, &parityMoney{7}}}, true},
		{"u[string,money]", `["string",` + mon + `]`, []any{"x", &parityMoney{5}}, true},
		{"u[null,money]", `["null",` + mon + `]`, []any{nil, &parityMoney{5}}, true},
		{"u[money,array,recP]", `[` + mon + `,` + arrL + `,` + recP + `]`, []any{&parityMoney{5}, []any{int64(1)}, p(3)}, true},
	}...)
}

// parityCustom returns the custom type for the money logical type: its Decode
// returns an error for parityMoneyFails and panics for parityMoneyPanics.
func parityCustom() avro.CustomType {
	return avro.NewCustomType[*parityMoney, int64]("money",
		func(v *parityMoney, _ *avro.SchemaNode) (int64, error) { return v.cents, nil },
		func(c int64, _ *avro.SchemaNode) (*parityMoney, error) {
			switch c {
			case parityMoneyFails:
				return nil, errParityMoney
			case parityMoneyPanics:
				panic(errParityMoney)
			}
			return &parityMoney{c}, nil
		})
}

type parityMoney struct{ cents int64 }

// The money values whose Decode returns an error, and whose Decode panics.
const parityMoneyFails, parityMoneyPanics = 13, 14

var errParityMoney = errors.New("money decode fails")

type (
	parityP struct {
		A int64 `avro:"a"`
	}
	parityMap    map[string]any
	paritySlice  []any
	parityBytes  []byte
	parityHolder struct {
		F any `avro:"f"`
	}
	parityHolderP struct {
		F *any `avro:"f"`
	}
)

// parityOlds returns the values a target starts from.
func parityOlds() []struct {
	name string
	mk   func() any
} {
	return []struct {
		name string
		mk   func() any
	}{
		{"nil", func() any { return nil }},
		{"int32", func() any { return int32(1) }},
		{"int64", func() any { return int64(1) }},
		{"string", func() any { return "old" }},
		{"[]byte", func() any { return []byte("old") }},
		{"bool", func() any { return true }},
		{"float64", func() any { return 1.5 }},
		{"time", func() any { return time.Unix(5, 0).UTC() }},
		{"duration", func() any { return time.Second }},
		{"[16]byte", func() any { return [16]byte{9} }},
		{"struct", func() any { return parityP{A: 9} }},
		{"map[string]any{}", func() any { return map[string]any{} }},
		{"map[string]any{own}", func() any { return map[string]any{"own": "mine", "too": "mine"} }},
		{"map[string]any{a:map}", func() any {
			return map[string]any{"a": map[string]any{"z": int64(1)}, "k": map[string]any{"z": int64(1)}}
		}},
		{"map[string]any{long:1}", func() any { return map[string]any{"long": int64(1)} }},
		{"map[string]any{P:map}", func() any { return map[string]any{"P": map[string]any{"own": "mine"}} }},
		{"[]any{}", func() any { return []any{} }},
		{"[]any{9,8}", func() any { return []any{int64(9), int64(8)} }},
		{"[]any{map}", func() any { return []any{map[string]any{"own": "mine"}, "tail"} }},
		{"[]any{*P}", func() any { return []any{&parityP{A: 9}} }},
		{"map[string]int64", func() any { return map[string]int64{"own": 1} }},
		{"map[string]string", func() any { return map[string]string{"own": "x"} }},
		{"map[string]*P", func() any { return map[string]*parityP{"k": {A: 9}} }},
		{"map[int]string", func() any { return map[int]string{1: "x"} }},
		{"[]int64", func() any { return []int64{9} }},
		{"[]string", func() any { return []string{"x"} }},
		{"[]*P", func() any { return []*parityP{{A: 9}} }},
		{"[]P", func() any { return []parityP{{A: 9}} }},
		{"[]*money", func() any { return []*parityMoney{{1}} }},
		{"*int64", func() any { return new(int64) }},
		{"*int32", func() any { return new(int32) }},
		{"*string", func() any { return new(string) }},
		{"*bool", func() any { return new(bool) }},
		{"*[]byte", func() any { return new([]byte) }},
		{"*P", func() any { return &parityP{A: 9} }},
		{"*big.Rat", func() any { return big.NewRat(1, 2) }},
		{"*any(nil)", func() any { return new(any) }},
		{"*any(map)", func() any { var x any = map[string]any{"own": "mine"}; return &x }},
		{"*any([]any)", func() any { var x any = []any{int64(9)}; return &x }},
		{"*any(*any(map))", func() any { var y any = map[string]any{"own": "mine"}; var x any = &y; return &x }},
		{"*map[string]any", func() any { m := map[string]any{"own": "mine"}; return &m }},
		{"*map[string]int64", func() any { m := map[string]int64{"own": 1}; return &m }},
		{"*[]any", func() any { s := []any{int64(9)}; return &s }},
		{"**int64", func() any { p := new(int64); return &p }},
		{"ArrayRecord{x}", func() any { return avro.ArrayRecord{"x"} }},
		{"ArrayRecord{}", func() any { return avro.ArrayRecord{} }},
		{"nil map[string]int64", func() any { return map[string]int64(nil) }},
		{"nil []int64", func() any { return []int64(nil) }},
		{"nil *int64", func() any { return (*int64)(nil) }},
		{"nil *P", func() any { return (*parityP)(nil) }},
		{"nil map[string]any", func() any { return map[string]any(nil) }},
		{"nil []any", func() any { return []any(nil) }},
		{"named map", func() any { return parityMap{"own": "mine"} }},
		{"named slice", func() any { return paritySlice{int64(9)} }},
		{"named bytes", func() any { return parityBytes("old") }},
		{"*time.Time", func() any { return new(time.Time) }},
		{"*time.Duration", func() any { return new(time.Duration) }},
		{"*avro.Duration", func() any { return new(avro.Duration) }},
		{"*[16]byte", func() any { return new([16]byte) }},
		{"*[4]byte", func() any { return new([4]byte) }},
		{"*float64", func() any { return new(float64) }},
		{"*money", func() any { return &parityMoney{1} }},
		{"envelope{long:*any}", func() any { var x any = int64(3); return map[string]any{"long": &x} }},
		{"envelope{P:*map}", func() any { m := map[string]any{"own": "mine"}; return map[string]any{"P": &m} }},
	}
}

// paritySnap prints v with every pointer followed and map keys sorted, so that
// two targets compare by value. It prints every NaN as NaN: JSON writes every
// NaN as "NaN", so it cannot carry a NaN's payload.
func paritySnap(v reflect.Value) string {
	if !v.IsValid() {
		return "nil"
	}
	if v.CanInterface() {
		switch x := v.Interface().(type) {
		case *big.Rat:
			if x != nil {
				return "&rat(" + x.String() + ")"
			}
		case time.Time:
			return "time(" + x.Format(time.RFC3339Nano) + " " + x.Location().String() + ")"
		}
	}
	t := strings.ReplaceAll(v.Type().String(), "interface {}", "any")
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return "nil"
		}
		return paritySnap(v.Elem())
	case reflect.Pointer:
		if v.IsNil() {
			return t + "(nil)"
		}
		return "&" + paritySnap(v.Elem())
	case reflect.Map:
		if v.IsNil() {
			return t + "(nil)"
		}
		var kv []string
		for it := v.MapRange(); it.Next(); {
			kv = append(kv, fmt.Sprint(it.Key())+":"+paritySnap(it.Value()))
		}
		slices.Sort(kv)
		return t + "{" + strings.Join(kv, ", ") + "}"
	case reflect.Slice, reflect.Array:
		if v.Kind() == reflect.Slice && v.IsNil() {
			return t + "(nil)"
		}
		parts := make([]string, v.Len())
		for i := range parts {
			parts[i] = paritySnap(v.Index(i))
		}
		return t + "[" + strings.Join(parts, ", ") + "]"
	case reflect.Struct:
		parts := make([]string, v.NumField())
		for i := range parts {
			parts[i] = paritySnap(v.Field(i))
		}
		return t + "{" + strings.Join(parts, ", ") + "}"
	}
	return fmt.Sprintf("%s(%v)", t, v)
}

// parityID returns the address of the map, slice, or pointer x has, and 0 for
// any other value.
func parityID(x any) uintptr {
	switch v := reflect.ValueOf(x); v.Kind() {
	case reflect.Map, reflect.Slice, reflect.Pointer:
		return v.Pointer()
	}
	return 0
}

// parityTry runs f and returns its error, or the panic it recovered as one.
// It passes fail an error whose text parityBadError refuses.
func parityTry(fail func(string, ...any), f func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
		if bad := parityBadError(err); bad != "" {
			fail("%s", bad)
		}
	}()
	return f()
}

// parityReport reports the first 25 failures and how many more there are.
func parityReport(t *testing.T, failures []string) {
	t.Helper()
	for i, f := range failures {
		if i == 25 {
			t.Errorf("... and %d more", len(failures)-i)
			return
		}
		t.Error(f)
	}
}

// parityBadError returns what is wrong with the text of err, or "". The text
// must not name the package twice, as a chain of our errors does when each
// repeats "avro: ", and must stay short however long the value is. The
// generated tests check every error they see with it.
func parityBadError(err error) string {
	if err == nil {
		return ""
	}
	s := err.Error()
	switch {
	case strings.Count(s, "avro: ")+strings.Count(s, "avro json: ") > 1:
		return "an error names the package twice: " + s[:min(len(s), 500)]
	case len(s) > 500:
		return fmt.Sprintf("an error of %d bytes: %s...", len(s), s[:200])
	}
	return ""
}

// parityInside returns the value in a TaggedUnions envelope, and x otherwise.
func parityInside(x any) any {
	if w, ok := x.(map[string]any); ok && len(w) == 1 {
		for _, in := range w {
			return in
		}
	}
	return x
}

// TestMatrix_RoundTripParity encodes many Go values into each parity schema, at
// several positions and as several Go types, with Encode and EncodeJSON, and
// decodes them back, under each set of options. A set gives each option to the
// encoders or decoders that it changes. The encoders must agree: both fail with
// the same error or neither does, neither panics, and the two outputs decode to
// the same value. An input encodes to the same bytes in every position of one
// schema, whether it is in an any or in a slot of its own type. A value that
// decodes must make the trip again unchanged on both wires, and its bytes do
// not change on the trip after that: raw bytes you encode need not be the form
// a decoded value encodes to, and that form must hold. Decoding into a new
// value of the encoded Go type works or fails the same on both decoders, gives
// the same value as decoding into an any, and makes the trip too. The bare JSON
// form decodes to the same value as the tagged form wherever it has one
// reading. TestParity_RoundTripMatrix checks hand-picked cells against expected
// values; this test crosses the schemas, Go inputs, and positions and checks
// the paths against each other.
func TestMatrix_RoundTripParity(t *testing.T) {
	t.Parallel()
	ct := parityCustom()
	ts := time.Date(2024, 6, 15, 12, 34, 56, 123_456_789, time.UTC)
	i64, s1 := int64(7), "x"
	var nilAny any
	inputs := []struct {
		name string
		v    any
	}{
		{"int", 7}, {"int8", int8(7)}, {"int32", int32(7)}, {"int64 big", int64(1) << 40}, {"uint", uint(7)},
		{"uint8", uint8(7)}, {"uint64 max", uint64(math.MaxUint64)}, {"int64 float32 midpoint", int64(1<<53 + 1<<29 + 1)}, {"uint64 float32 midpoint", uint64(1<<53 + 1<<29 + 1)}, {"float32", float32(1.5)}, {"float64", 1.5},
		{"float64 whole", 7.0}, {"float64 NaN", math.NaN()}, {"float64 -Inf", math.Inf(-1)}, {"float64 -0", math.Copysign(0, -1)},
		{"json.Number int", json.Number("7")}, {"json.Number frac", json.Number("1.25")}, {"json.Number bad", json.Number("x")},
		{"string A", "A"}, {"string num", "7"}, {"string dec", "1.25"}, {"string uuid", "550e8400-e29b-41d4-a716-446655440000"},
		{"string 4", "abcd"}, {"[]byte", []byte("abcd")}, {"[]byte empty", []byte{}}, {"[4]byte", [4]byte{1, 2, 3, 4}},
		{"[16]byte", [16]byte{1}}, {"[12]byte", [12]byte{1}}, {"[8]byte", [8]byte{0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}}, {"time", ts}, {"*time", &ts}, {"duration", 5 * time.Second},
		{"avro.Duration", avro.Duration{Months: 1, Days: 2, Milliseconds: 3}}, {"*big.Rat", big.NewRat(5, 4)},
		{"big.Rat", *big.NewRat(5, 4)}, {"*big.Int", big.NewInt(7)}, {"bool", true},
		{"map{a:1}", map[string]any{"a": int64(1)}}, {"map{a:str}", map[string]any{"a": "x"}}, {"map{}", map[string]any{}},
		{"map{k:1,j:2}", map[string]any{"k": int64(1), "j": int64(2)}}, {"map[string]int64", map[string]int64{"a": 1}},
		{"map[string]string", map[string]string{"a": "x"}}, {"envelope{long:7}", map[string]any{"long": int64(7)}},
		{"envelope{P:{a:1}}", map[string]any{"P": map[string]any{"a": int64(1)}}}, {"envelope{string:x}", map[string]any{"string": "x"}},
		{"struct P", parityP{A: 1}}, {"*P", &parityP{A: 1}}, {"*P nil", (*parityP)(nil)},
		{"[]any{1}", []any{int64(1)}}, {"[]any{}", []any{}}, {"[]int64", []int64{1, 2}}, {"[]int32", []int32{1}},
		{"[]string", []string{"x"}}, {"[1]int64", [1]int64{1}}, {"[]P", []parityP{{A: 1}}}, {"[]*P", []*parityP{{A: 1}}},
		{"ArrayRecord{1}", avro.ArrayRecord{int64(1)}}, {"ArrayRecord{str}", avro.ArrayRecord{"x"}},
		{"*int64", &i64}, {"*int64 nil", (*int64)(nil)}, {"*string", &s1}, {"*any nil", &nilAny},
		{"named map", parityMap{"a": int64(1)}}, {"named slice", paritySlice{int64(1)}}, {"named bytes", parityBytes("abcd")},
		{"*money", &parityMoney{5}}, {"money", parityMoney{5}}, {"nil", nil}, {"func", func() {}},
	}
	// Long values, which an error must not repeat.
	long := slices.Clone(inputs[:0])
	for _, v := range []any{
		json.Number(strings.Repeat("9", 1000) + "e30"), json.Number(strings.Repeat("9", 1000) + "e-2000"), strings.Repeat("s", 2000),
		bytes.Repeat([]byte("b"), 2000), new(big.Int).Lsh(big.NewInt(1), 9000), map[string]any{strings.Repeat("k", 2000): int64(1)},
	} {
		long = append(long, struct {
			name string
			v    any
		}{fmt.Sprintf("long %T", v), v})
	}
	positions := parityPositions()
	var failures []string
	fail := func(format string, args ...any) { failures = append(failures, fmt.Sprintf(format, args...)) }
	try := func(f func() error) error { return parityTry(fail, f) }
	isPanic := func(err error) bool { return err != nil && strings.HasPrefix(err.Error(), "panic: ") }
	snap := func(x any) string { return paritySnap(reflect.ValueOf(x)) }
	cases := parityCases()
	for i, option := range []struct {
		name string
		opts []avro.Opt // the decoders' options
		enc  []avro.Opt // EncodeJSON's options
	}{
		{"plain", nil, nil},
		{"tagged", []avro.Opt{avro.TaggedUnions()}, nil},
		{"tagged+logical", []avro.Opt{avro.TaggedUnions(), avro.TagLogicalTypes()}, []avro.Opt{avro.TagLogicalTypes()}},
		{"skip+alias+linkedin", []avro.Opt{avro.SkipUnknown(), avro.AliasInput()}, []avro.Opt{avro.LinkedinFloats()}},
		{"tagged+logical+skip+alias+linkedin", []avro.Opt{avro.TaggedUnions(), avro.TagLogicalTypes(), avro.SkipUnknown(), avro.AliasInput()},
			[]avro.Opt{avro.TagLogicalTypes(), avro.LinkedinFloats()}},
	} {
		opts := option.opts
		tagged := append([]avro.Opt{avro.TaggedUnions()}, option.enc...)
		// The first position to encode each input under each schema. We read a
		// value in an any through reflect, and one in a slot of its own type at
		// its address, and both must write the same bytes.
		type encoded struct {
			pos string
			bin []byte
			err error
		}
		firsts := make(map[string]encoded)
		for j, pos := range positions {
			inputs := inputs
			if i == 0 && j%4 == 0 {
				inputs = append(slices.Clone(inputs), long...)
			}
			for _, sc := range cases {
				s := avro.MustParse(pos.schema(sc.text), ct)
				var vals []struct {
					name string
					v    any
				}
				for i, v := range sc.vals {
					vals = append(vals, struct {
						name string
						v    any
					}{fmt.Sprintf("value %d", i), v})
				}
				for n, in := range append(vals, inputs...) {
					// The encoded value is the target a position builds around the
					// input. A slot of the input's own type needs the input's type.
					ptr, _ := pos.target(in.v)
					if ptr == nil {
						continue
					}
					w := reflect.ValueOf(ptr).Elem().Interface()
					cell := fmt.Sprintf("%s | %s | %s | %s", option.name, pos.name, sc.name, in.name)
					// Raw bytes for a decimal are written as given, as the
					// spec's bytes defaults are, and a []byte target reads
					// them back as given. Read as a number, they can exceed
					// the precision or fail to parse, so only the checks
					// that the paths agree apply to them.
					rv := reflect.ValueOf(in.v)
					opaque := strings.Contains(sc.text, `decimal"`) && rv.IsValid() &&
						(rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array) && rv.Type().Elem().Kind() == reflect.Uint8
					var bin, js, bare []byte
					be := try(func() (err error) { bin, err = s.AppendEncode(nil, w); return err })
					je := try(func() (err error) { js, err = s.AppendEncodeJSON(nil, w, tagged...); return err })
					re := try(func() (err error) { bare, err = s.AppendEncodeJSON(nil, w, option.enc...); return err })
					key := fmt.Sprintf("%s | %s | %d", pos.schema(""), sc.name, n)
					if first, ok := firsts[key]; !ok {
						firsts[key] = encoded{pos.name, bin, be}
					} else if _, ok := in.v.(parityMoney); ok && strings.Contains(pos.name, "pointer") {
						// The CustomType takes a *parityMoney, which this field
						// makes of it.
					} else if (first.err == nil) != (be == nil) || !bytes.Equal(first.bin, bin) && !parityMultiKey(in.v) {
						fail("%s: Encode wrote %x, err %v; in position %s it wrote %x, err %v", cell, bin, be, first.pos, first.bin, first.err)
					}
					switch {
					case isPanic(be) || isPanic(je) || isPanic(re):
						fail("%s: Encode %v, EncodeJSON %v, bare EncodeJSON %v", cell, be, je, re)
						continue
					case fmt.Sprint(be) != fmt.Sprint(je) || fmt.Sprint(be) != fmt.Sprint(re):
						fail("%s: Encode error %v, EncodeJSON error %v, bare EncodeJSON error %v", cell, be, je, re)
						continue
					case be != nil:
						continue
					}
					var db, dj any
					de := try(func() error { _, err := s.Decode(bin, &db, opts...); return err })
					dje := try(func() error { return s.DecodeJSON(js, &dj, opts...) })
					// The other forms EncodeJSON writes decode as the tagged
					// form does.
					for _, form := range []struct {
						name string
						opts []avro.Opt
					}{
						{"TagLogicalTypes", []avro.Opt{avro.TaggedUnions(), avro.TagLogicalTypes()}},
						{"LinkedinFloats", []avro.Opt{avro.TaggedUnions(), avro.LinkedinFloats()}},
					} {
						var out []byte
						var d any
						err := try(func() (err error) { out, err = s.AppendEncodeJSON(nil, w, form.opts...); return err })
						if err == nil {
							err = try(func() error { return s.DecodeJSON(out, &d, opts...) })
						}
						if (err == nil) != (dje == nil) || err == nil && snap(d) != snap(dj) {
							fail("%s: EncodeJSON with %s wrote %s, which decodes to %s, err %v; the tagged form decodes to %s, err %v", cell, form.name, out, snap(d), err, snap(dj), dje)
						}
					}
					switch {
					case fmt.Sprint(de) != fmt.Sprint(dje) || isPanic(de) || isPanic(dje):
						fail("%s: Decode of the encoded value %v, DecodeJSON %v", cell, de, dje)
					case de == nil && snap(db) != snap(dj):
						fail("%s: the encoders wrote different values: binary %s, JSON %s", cell, snap(db), snap(dj))
					case de == nil && !opaque:
						// The decoded value makes the trip again on both
						// wires, and its bytes hold on the trip after. A map
						// of two or more keys can encode its entries in
						// another order.
						var bin2, js2, bin3 []byte
						var db2, dj2 any
						be2 := try(func() (err error) { bin2, err = s.AppendEncode(nil, db); return err })
						je2 := try(func() (err error) { js2, err = s.AppendEncodeJSON(nil, db, tagged...); return err })
						if be2 == nil {
							be2 = try(func() error { _, err := s.Decode(bin2, &db2, opts...); return err })
						}
						if be2 == nil {
							be2 = try(func() (err error) { bin3, err = s.AppendEncode(nil, db2); return err })
						}
						if je2 == nil {
							je2 = try(func() error { return s.DecodeJSON(js2, &dj2, opts...) })
						}
						switch {
						case be2 != nil || je2 != nil:
							fail("%s: the decoded value %s does not make the trip again: binary %v, JSON %v", cell, snap(db), be2, je2)
						case snap(db2) != snap(db) || snap(dj2) != snap(db):
							fail("%s: the decoded value %s came back as %s on binary and %s on JSON", cell, snap(db), snap(db2), snap(dj2))
						case !bytes.Equal(bin3, bin2) && !parityMultiKey(db):
							fail("%s: the decoded value %s encodes to %x, and to %x on the trip after", cell, snap(db), bin2, bin3)
						}
						var dr any
						if err := try(func() error { return s.DecodeJSON(bare, &dr, opts...) }); (err != nil || snap(dr) != snap(db)) && !parityBareAmbiguous(s, bare) {
							fail("%s: the bare JSON %s decodes to %s, err %v; want %s", cell, bare, snap(dr), err, snap(db))
						}
					}
					if w == nil {
						continue
					}
					// Decoding into a new value of the encoded Go type.
					pb, pj := reflect.New(reflect.TypeOf(w)), reflect.New(reflect.TypeOf(w))
					tbe := try(func() error { _, err := s.Decode(bin, pb.Interface(), opts...); return err })
					tje := try(func() error { return s.DecodeJSON(js, pj.Interface(), opts...) })
					switch {
					case fmt.Sprint(tbe) != fmt.Sprint(tje) || isPanic(tbe) || isPanic(tje):
						fail("%s: Decode into a %T: %v, DecodeJSON: %v", cell, w, tbe, tje)
					case tbe != nil && de != nil && !opaque:
						fail("%s: the encoded value decodes into neither an any (%v) nor a %T (%v)", cell, de, w, tbe)
					case tbe == nil && snap(pb.Elem().Interface()) != snap(pj.Elem().Interface()):
						fail("%s: into a %T, Decode gives %s and DecodeJSON %s", cell, w, snap(pb.Elem().Interface()), snap(pj.Elem().Interface()))
					case tbe == nil && !opaque:
						// The typed value encodes to a datum that decodes as
						// the any did, and its bytes hold on the trip after.
						var bin3, bin4 []byte
						var dt any
						again := reflect.New(reflect.TypeOf(w))
						err := try(func() (err error) { bin3, err = s.AppendEncode(nil, pb.Elem().Interface()); return err })
						if err == nil {
							err = try(func() error { _, err := s.Decode(bin3, again.Interface(), opts...); return err })
						}
						if err == nil {
							err = try(func() (err error) { bin4, err = s.AppendEncode(nil, again.Elem().Interface()); return err })
						}
						if err == nil && de == nil {
							err = try(func() error { _, err := s.Decode(bin3, &dt, opts...); return err })
						}
						switch {
						case err != nil:
							fail("%s: the %T it decoded into does not make the trip again: %v", cell, w, err)
						case de == nil && snap(dt) != snap(db):
							fail("%s: the %T it decoded into encodes %s, the any it decoded into %s", cell, w, snap(dt), snap(db))
						case !bytes.Equal(bin4, bin3) && !parityMultiKey(pb.Elem().Interface()):
							fail("%s: the %T it decoded into encodes to %x, and to %x on the trip after", cell, w, bin3, bin4)
						}
					}
				}
			}
		}
	}
	parityReport(t, failures)
}

// TestMatrix_ResolvedTargetParity decodes writer data through a resolved
// schema, and the same value encoded with the reader schema through the plain
// reader, into every position of the parity matrices, from each old value, on
// both wires, with and without TaggedUnions. The two decodes must fail the
// same, leave the same value, and reuse the same containers, after one decode
// and after two in a row, and a resolved decode that fails at its first byte
// leaves the target as it was. The pairs are a reader record with a field the
// writer lacks, a reader record that drops a writer field and renames another
// through an alias, and a reader union around the writer's type, which run the
// record, map, and union decoders of resolve.go. Two more pairs pass the
// result of an earlier Resolve as the reader or as the writer.
// TestMatrix_UsedTargetParity covers the plain decoders, and
// TestParity_ResolveMatrix checks resolution into new targets.
func TestMatrix_ResolvedTargetParity(t *testing.T) {
	t.Parallel() // the slowest two tests run beside each other
	ct := parityCustom()
	positions := parityPositions()
	// One old value of each kind. TestMatrix_UsedTargetParity crosses all of
	// them with the decoders both pairs end in.
	var olds []struct {
		name string
		mk   func() any
	}
	for _, old := range parityOlds() {
		switch old.name {
		case "nil", "int64", "string", "[]byte", "struct", "map[string]any{}", "map[string]any{own}",
			"map[string]any{P:map}", "[]any{9,8}", "[]any{map}", "map[string]int64", "[]int64", "*int64",
			"*P", "*big.Rat", "*any(map)", "*map[string]any", "ArrayRecord{x}", "nil []int64", "envelope{P:*map}",
			"nil map[string]int64", "nil map[string]any":
			olds = append(olds, old)
		}
	}
	if len(olds) != 22 {
		t.Fatalf("%d old values picked, want 22: a name in the list no longer matches parityOlds", len(olds))
	}
	rec := func(s string, extra string) string {
		return `{"type":"record","name":"RW","fields":[{"name":"f","type":` + s + `}` + extra + `]}`
	}
	const added = `,{"name":"g","type":["null","long"],"default":null}`
	inF := func(v any) any { return map[string]any{"f": v} }
	type wire struct {
		bin, js []byte
	}
	var failures []string
	fail := func(format string, args ...any) { failures = append(failures, fmt.Sprintf(format, args...)) }
	try := func(f func() error) error { return parityTry(fail, f) }
	for _, sc := range parityCases() {
		// wrap makes a value of sc the writer's value, and nil leaves it.
		// resolved names the argument we pass to Resolve as the result of an
		// earlier Resolve, from a writer with one more field than it.
		type pair struct {
			name, writer, reader string
			wrap                 func(any) any
			resolved             string
		}
		pairs := []pair{
			{"added field", rec(sc.text, ""), rec(sc.text, added), inF, ""},
			{"dropped and renamed field",
				`{"type":"record","name":"RW","fields":[{"name":"d","type":"string"},{"name":"e","type":` + sc.text + `}]}`,
				`{"type":"record","name":"RW","fields":[{"name":"f","aliases":["e"],"type":` + sc.text + `}]}`,
				func(v any) any { return map[string]any{"d": "dropped", "e": v} }, ""},
			{"resolved reader", rec(sc.text, ""), rec(sc.text, ""), inF, "reader"},
			{"resolved writer", rec(sc.text, ""), rec(sc.text, added), inF, "writer"},
		}
		if !strings.HasPrefix(sc.text, "[") && sc.text != `"null"` {
			pairs = append(pairs, pair{"reader union", sc.text, `["null",` + sc.text + `]`, nil, ""})
		}
		for _, pr := range pairs {
			for _, pos := range positions {
				w := avro.MustParse(pos.schema(pr.writer), ct)
				r := avro.MustParse(pos.schema(pr.reader), ct)
				wArg, rArg := w, r
				earlier := func(s *avro.Schema) *avro.Schema {
					return avrotest.MustResolve(t, avro.MustParse(pos.schema(rec(sc.text, `,{"name":"h","type":"long"}`)), ct), s)
				}
				switch pr.resolved {
				case "writer":
					wArg = earlier(w)
				case "reader":
					rArg = earlier(r)
				}
				res, err := avro.Resolve(wArg, rArg)
				if err != nil {
					fail("%s | %s | %s: Resolve: %v", pr.name, pos.name, sc.name, err)
					continue
				}
				// Each value as writer data, and as reader data for the
				// value a fresh resolved decode gives.
				var fromWriter, fromReader []wire
				var zeroByte []bool
				top := avro.MustParse(pr.writer, ct)
				for _, v := range sc.vals {
					var in wire
					if pr.wrap == nil {
						zeroByte = append(zeroByte, len(avrotest.MustAppendEncode(t, top, nil, v, avro.TaggedUnions())) == 0)
					} else {
						zeroByte = append(zeroByte, false)
						v = pr.wrap(v)
					}
					in.bin = avrotest.MustAppendEncode(t, w, nil, pos.wrap(v), avro.TaggedUnions())
					in.js = avrotest.MustAppendEncodeJSON(t, w, nil, pos.wrap(v), avro.TaggedUnions())
					var fresh any
					if _, err := res.Decode(in.bin, &fresh); err != nil {
						fail("%s | %s | %s: a fresh resolved decode: %v", pr.name, pos.name, sc.name, err)
						continue
					}
					var out wire
					out.bin = avrotest.MustAppendEncode(t, r, nil, fresh, avro.TaggedUnions())
					out.js = avrotest.MustAppendEncodeJSON(t, r, nil, fresh, avro.TaggedUnions())
					fromWriter, fromReader = append(fromWriter, in), append(fromReader, out)
				}
				for _, option := range []struct {
					name string
					opts []avro.Opt
				}{{"plain", nil}, {"tagged", []avro.Opt{avro.TaggedUnions()}}} {
					opts := option.opts
					decode := func(s *avro.Schema, json bool, in wire, ptr any) error {
						return try(func() error {
							if json {
								return s.DecodeJSON(in.js, ptr, opts...)
							}
							_, err := s.Decode(in.bin, ptr, opts...)
							return err
						})
					}
					for _, old := range olds {
						// Once Resolve replaces the resolved argument, the
						// pair decodes through the decoders of a pair above,
						// so a new target is enough to tell which schema
						// Resolve used.
						if pr.resolved != "" && old.name != "nil" {
							continue
						}
						// binary has what each resolved binary decode gave,
						// which the same JSON decode must give too.
						binary := map[string][2]string{}
						for _, json := range []bool{false, true} {
							cell := fmt.Sprintf("%s | %s | %s | %s | old %s | json=%v", option.name, pr.name, pos.name, sc.name, old.name, json)
							// run decodes ins[first] if first >= 0, and then
							// ins[i], into a target from the old value.
							run := func(s *avro.Schema, ins []wire, first, i int) (string, string, bool, bool) {
								ptr, get := pos.target(old.mk())
								if ptr == nil {
									return "", "", false, false
								}
								before := get()
								if first >= 0 {
									if err := decode(s, json, ins[first], ptr); err != nil {
										return "first: " + err.Error(), "", false, true
									}
									before = get()
								}
								errText := ""
								if err := decode(s, json, ins[i], ptr); err != nil {
									errText = err.Error()
								}
								got := get()
								id := parityID(parityInside(before))
								return errText, paritySnap(reflect.ValueOf(got)), id != 0 && id == parityID(parityInside(got)), true
							}
							for i := range fromWriter {
								for first := -1; first < len(fromWriter); first++ {
									re, rs, rr, ok := run(res, fromWriter, first, i)
									if !ok {
										continue
									}
									pe, ps, pp, _ := run(r, fromReader, first, i)
									label := fmt.Sprintf("value %d", i)
									if first >= 0 {
										label = fmt.Sprintf("value %d then %d", first, i)
									}
									if !json {
										binary[label] = [2]string{re, rs}
									} else if b := binary[label]; b != [2]string{re, rs} {
										fail("%s | %s: the resolved binary decode gave %q and left %s, the resolved JSON decode %q and %s", cell, label, b[0], b[1], re, rs)
									}
									switch {
									case strings.HasPrefix(re, "panic: ") || strings.HasPrefix(pe, "panic: "):
										fail("%s | %s: resolved %s, reader %s", cell, label, re, pe)
									case (re == "") != (pe == ""):
										fail("%s | %s: the resolved decode failed: %q, the reader decode: %q", cell, label, re, pe)
									case rs != ps:
										fail("%s | %s: the resolved decode left %s, the reader decode %s (errors %q, %q)", cell, label, rs, ps, re, pe)
									case re == "" && rr != pp:
										fail("%s | %s: the resolved decode reused the old value: %v, the reader decode: %v", cell, label, rr, pp)
									}
								}
								// A resolved decode that fails at its first
								// byte leaves the target as the decode
								// before it left it. A value of zero bytes
								// decodes from the prefix alone, and its
								// decode fails only after it.
								if len(zeroByte) > i && zeroByte[i] {
									continue
								}
								ptr, get := pos.target(old.mk())
								if ptr == nil || decode(res, json, fromWriter[i], ptr) != nil {
									continue
								}
								mid := get()
								before := paritySnap(reflect.ValueOf(mid))
								bad := wire{bin: pos.binPre, js: []byte(pos.jsWrap(`!`))}
								if err := decode(res, json, bad, ptr); err != nil {
									got := get()
									if after := paritySnap(reflect.ValueOf(got)); strings.HasPrefix(err.Error(), "panic: ") || after != before || parityID(got) != parityID(mid) {
										fail("%s | value %d then a failure: the resolved decode changed %s to %s (error %v)", cell, i, before, after, err)
									}
								}
							}
						}
					}
				}
			}
		}
	}
	parityReport(t, failures)
}

// parityMultiKey reports whether x has a map with two or more entries, whose
// entries can encode in another order.
func parityMultiKey(x any) bool {
	var walk func(v reflect.Value, depth int) bool
	walk = func(v reflect.Value, depth int) bool {
		if !v.IsValid() || depth > 16 {
			return false
		}
		switch v.Kind() {
		case reflect.Interface, reflect.Pointer:
			return !v.IsNil() && walk(v.Elem(), depth+1)
		case reflect.Map:
			if v.Len() > 1 {
				return true
			}
			for it := v.MapRange(); it.Next(); {
				if walk(it.Value(), depth+1) {
					return true
				}
			}
		case reflect.Slice, reflect.Array:
			for i := range v.Len() {
				if walk(v.Index(i), depth+1) {
					return true
				}
			}
		case reflect.Struct:
			for i := range v.NumField() {
				if walk(v.Field(i), depth+1) {
					return true
				}
			}
		}
		return false
	}
	return walk(reflect.ValueOf(x), 0)
}

// parityBareAmbiguous reports whether the bare JSON js of a value of s can
// have more than one reading: a union in s has two branches whose JSON starts
// alike, or a union with a map or record branch has an object in js whose key
// names one of its branches, which DecodeJSON may read as that branch.
func parityBareAmbiguous(s *avro.Schema, js []byte) bool {
	ambiguous, quotedFloat := false, false
	var tagKeys [][]byte
	var walk func(n *avro.SchemaNode, depth int)
	walk = func(n *avro.SchemaNode, depth int) {
		if n == nil || depth > 16 {
			return
		}
		if n.Type == "union" {
			seen := map[string]bool{}
			objects := slices.ContainsFunc(n.Branches, func(b avro.SchemaNode) bool { return b.Type == "map" || b.Type == "record" })
			for i := range n.Branches {
				if objects {
					tagKeys = append(tagKeys, []byte(`{"`+n.Branches[i].Type+`":`))
				}
				b := &n.Branches[i]
				c := tokenClass(b.Type)
				ambiguous = ambiguous || seen[c]
				seen[c] = true
				// DecodeJSON also reads a bare number as a decimal, and a
				// quoted NaN or Infinity as a float or a double.
				if b.LogicalType == "decimal" || b.LogicalType == "big-decimal" {
					ambiguous = ambiguous || seen["digit"]
					seen["digit"] = true
				}
				if b.Type == "float" || b.Type == "double" {
					quotedFloat = quotedFloat || seen["string"]
					seen["quoted float"] = true
				} else if c == "string" {
					quotedFloat = quotedFloat || seen["quoted float"]
				}
				walk(b, depth+1)
			}
		}
		for i := range n.Fields {
			walk(&n.Fields[i].Type, depth+1)
		}
		walk(n.Items, depth+1)
		walk(n.Values, depth+1)
	}
	walk(s.Root(), 0)
	for _, k := range tagKeys {
		ambiguous = ambiguous || bytes.Contains(js, k)
	}
	return ambiguous || quotedFloat && (bytes.Contains(js, []byte(`"NaN"`)) || bytes.Contains(js, []byte(`Infinity"`)))
}

// parityRespell returns the JSON js spelled as other producers may write it
// and EncodeJSON does not: whitespace between tokens, \u escapes and \/ in
// strings, an integer as n.0, ne0, nE+0, or n0e-1, or with 20 more zeros and
// e-20, a decimal point moved into the exponent, and object keys in another
// order.
func parityRespell(r *rand.Rand, js []byte) []byte {
	dec := json.NewDecoder(bytes.NewReader(js))
	dec.UseNumber()
	return parityRespellValue(r, nil, dec)
}

func parityRespellValue(r *rand.Rand, dst []byte, dec *json.Decoder) []byte {
	ws := func(dst []byte) []byte {
		for range r.IntN(2) {
			dst = append(dst, " \t\n\r"[r.IntN(4)])
		}
		return dst
	}
	dst = ws(dst)
	tok, _ := dec.Token()
	switch t := tok.(type) {
	case json.Delim:
		var members [][]byte
		for dec.More() {
			var m []byte
			if t == '{' {
				k, _ := dec.Token()
				m = append(parityRespellString(r, ws(nil), k.(string)), ':')
			}
			members = append(members, parityRespellValue(r, m, dec))
		}
		dec.Token()
		end := byte(']')
		if t == '{' {
			r.Shuffle(len(members), func(i, j int) { members[i], members[j] = members[j], members[i] })
			end = '}'
		}
		dst = append(dst, byte(t))
		dst = append(dst, bytes.Join(members, []byte(","))...)
		dst = append(ws(dst), end)
	case string:
		dst = parityRespellString(r, dst, t)
	case json.Number:
		dst = append(dst, parityRespellNumber(r, string(t))...)
	case bool:
		dst = strconv.AppendBool(dst, t)
	default:
		dst = append(dst, "null"...)
	}
	return ws(dst)
}

func parityRespellString(r *rand.Rand, dst []byte, s string) []byte {
	dst = append(dst, '"')
	for _, c := range s {
		switch {
		case c == '"' || c == '\\':
			dst = append(dst, '\\', byte(c))
		case c == '/' && r.IntN(2) == 0:
			dst = append(dst, `\/`...)
		case c < 0x20 || r.IntN(3) == 0:
			for _, u := range utf16.Encode([]rune{c}) {
				dst = fmt.Appendf(dst, `\u%04x`, u)
			}
		default:
			dst = utf8.AppendRune(dst, c)
		}
	}
	return append(dst, '"')
}

func parityRespellNumber(r *rand.Rand, n string) string {
	abs := strings.TrimPrefix(n, "-")
	if !strings.ContainsAny(n, ".eE") {
		forms := []string{n, n + ".0", n + "e0", n + "E+0"}
		if abs != "0" {
			// A mantissa past int64 that the exponent brings back.
			forms = append(forms, n+"0e-1", n+strings.Repeat("0", 20)+"e-20")
		}
		return forms[r.IntN(len(forms))]
	}
	// The digits around the point become one mantissa, and the exponent
	// takes the point.
	mant, exp := n, 0
	if i := strings.IndexAny(n, "eE"); i >= 0 {
		mant = n[:i]
		exp, _ = strconv.Atoi(n[i+1:])
	}
	i := strings.IndexByte(mant, '.')
	if i < 0 || r.IntN(2) == 0 {
		return n
	}
	digits := strings.TrimLeft(strings.Replace(strings.TrimPrefix(mant, "-"), ".", "", 1), "0")
	if digits == "" {
		digits = "0"
	}
	if strings.HasPrefix(mant, "-") {
		digits = "-" + digits
	}
	return digits + "e" + strconv.Itoa(exp-(len(mant)-i-1))
}

// checkTakenOut checks the values you took out of a used []any before the next
// decode into it: a map or a *big.Rat at an element the next decode writes is
// the one the element now has, and any other value still equals want, its
// fresh decode.
func checkTakenOut(t *testing.T, what string, kept, got, want []any) {
	t.Helper()
	for i, k := range kept {
		switch k.(type) {
		case map[string]any, *big.Rat:
			if i >= len(got) {
				break
			}
			if g := reflect.ValueOf(got[i]); g.Kind() != reflect.ValueOf(k).Kind() || g.UnsafePointer() != reflect.ValueOf(k).UnsafePointer() {
				t.Errorf("%s: element %d is %#v, want the %T from the first decode, decoded into", what, i, got[i], k)
			}
			continue
		}
		if !matEqual(k, want[i]) {
			t.Errorf("%s: the second decode wrote element %d, a value taken from the first:\n got=%#v\nwant=%#v", what, i, k, want[i])
		}
	}
}

// reuseWire decodes a wire's own encoding of a value. wrapField turns an
// encoded value into the encoding of the record rec, whose one field "f" has
// it. The single-object wire asserts the DecodeSingleObject doc: it decodes by
// the rules of Decode.
type reuseWire struct {
	name      string
	encode    func(t testing.TB, s *avro.Schema, v any, opts ...avro.Opt) []byte
	decode    func(s *avro.Schema, src []byte, v any, opts ...avro.Opt) error
	wrapField func(rec *avro.Schema, b []byte) []byte
}

func (w reuseWire) mustDecode(t *testing.T, s *avro.Schema, src []byte, v any, opts ...avro.Opt) {
	t.Helper()
	if err := w.decode(s, src, v, opts...); err != nil {
		t.Fatalf("%s decode: %v", w.name, err)
	}
}

var reuseWires = []reuseWire{
	{"binary",
		func(t testing.TB, s *avro.Schema, v any, opts ...avro.Opt) []byte {
			return avrotest.MustEncode(t, s, v, opts...)
		},
		func(s *avro.Schema, src []byte, v any, opts ...avro.Opt) error {
			_, err := s.Decode(src, v, opts...)
			return err
		},
		func(_ *avro.Schema, b []byte) []byte { return b }},
	{"json",
		func(t testing.TB, s *avro.Schema, v any, opts ...avro.Opt) []byte {
			return avrotest.MustEncodeJSON(t, s, v, opts...)
		},
		func(s *avro.Schema, src []byte, v any, opts ...avro.Opt) error {
			return s.DecodeJSON(src, v, opts...)
		},
		func(_ *avro.Schema, b []byte) []byte { return append(append([]byte(`{"f":`), b...), '}') }},
	{"single object",
		func(t testing.TB, s *avro.Schema, v any, opts ...avro.Opt) []byte {
			t.Helper()
			b, err := s.AppendSingleObject(nil, v, opts...)
			if err != nil {
				t.Fatalf("AppendSingleObject: %v", err)
			}
			return b
		},
		func(s *avro.Schema, src []byte, v any, opts ...avro.Opt) error {
			_, err := s.DecodeSingleObject(src, v, opts...)
			return err
		},
		// The record's header, which no value changes, then the value's
		// body, which is the record's body.
		func(rec *avro.Schema, b []byte) []byte {
			hdr, err := rec.AppendSingleObject(nil, map[string]any{"f": []any{}})
			if err != nil {
				panic(err)
			}
			return append(hdr[:10:10], b[10:]...)
		}},
}

// NilEmbed and NilEmbedOuter are embedded by pointer, which needs an exported
// type.
type (
	NilEmbed struct {
		F int64 `avro:"f"`
	}
	NilEmbedOuter struct{ *NilEmbed }
)

// Typed-container reuse: slices shrink and grow to exactly the decoded
// length. Map targets accumulate per the documented retain semantics, and
// pointer chains are reused rather than reallocated where pinned.
func TestMatrix_TypedContainerReuse(t *testing.T) {
	t.Run("slice-shrinks-and-grows", func(t *testing.T) {
		s := avro.MustParse(`{"type":"array","items":"int"}`)
		for _, w := range reuseWires {
			big := w.encode(t, s, []int32{1, 2, 3, 4, 5})
			small := w.encode(t, s, []int32{9})
			var target []int32
			w.mustDecode(t, s, big, &target)
			first := &target[0]
			w.mustDecode(t, s, small, &target)
			if len(target) != 1 || target[0] != 9 {
				t.Fatalf("%s: slice reuse left stale elements: %v", w.name, target)
			}
			if &target[0] != first {
				t.Errorf("%s: a slice that fits got a new backing array", w.name)
			}
			w.mustDecode(t, s, big, &target)
			if len(target) != 5 || target[4] != 5 {
				t.Fatalf("%s: slice regrow failed: %v", w.name, target)
			}
		}
	})
	t.Run("slice-field-fails-partway", func(t *testing.T) {
		// A struct field's slice fills the room it has before it grows, as
		// DecodeJSON does, so an array whose second item fails, or that does
		// not end, has written its first item into your backing array on
		// both decoders, and the field keeps its length.
		s := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"f","type":{"type":"array","items":"string"}}]}`)
		for name, decode := range map[string]func(v any) error{
			// Two items: "x", and then a string longer than the input.
			"binary": func(v any) error { _, err := s.Decode([]byte{4, 2, 'x', 0xc8, 0x01}, v); return err },
			"json":   func(v any) error { return s.DecodeJSON([]byte(`{"f":["x",1]}`), v) },
			// Two items, and then no end of the array.
			"binary, no end": func(v any) error { _, err := s.Decode([]byte{4, 2, 'x', 2, 'y'}, v); return err },
			"json, no end":   func(v any) error { return s.DecodeJSON([]byte(`{"f":["x","y"}`), v) },
		} {
			target := struct {
				F []string `avro:"f"`
			}{F: []string{"old"}}
			kept := target.F
			if err := decode(&target); err == nil {
				t.Fatalf("%s: the decode worked, want an error at the second item or the end", name)
			}
			if len(target.F) != 1 || kept[0] != "x" {
				t.Errorf("%s: the field is %q and your backing array has %q, want length 1 and the first item written", name, target.F, kept)
			}
		}
		// A nil pointer element whose item fails stays nil.
		ps := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"f","type":{"type":"array","items":["null","long"]}}]}`)
		for name, decode := range map[string]func(v any) error{
			"binary": func(v any) error { _, err := ps.Decode([]byte{2, 2, 0x80}, v); return err },
			"json":   func(v any) error { return ps.DecodeJSON([]byte(`{"f":[{"long":"x"}]}`), v) },
		} {
			target := struct {
				F []*int64 `avro:"f"`
			}{F: make([]*int64, 1)}
			if err := decode(&target); err == nil || target.F[0] != nil {
				t.Errorf("%s: a nil element whose item fails: err %v, element %v; want an error and nil", name, err, target.F[0])
			}
		}
	})
	t.Run("nil-pointer-stays-nil-after-a-failure", func(t *testing.T) {
		// A nil pointer whose value fails stays nil, on both decoders.
		const long, nl = `"long"`, `["null","long"]`
		rec := func(s string) string { return `{"type":"record","name":"R","fields":[{"name":"f","type":` + s + `}]}` }
		arr := func(s string) string { return `{"type":"array","items":` + s + `}` }
		for _, c := range []struct {
			name, schema string
			bin, js      []byte
			target       func() (ptr any, isNil func() bool)
		}{
			{"top, long", long, []byte{0x80}, []byte(`"x"`), func() (any, func() bool) {
				var p *int64
				return &p, func() bool { return p == nil }
			}},
			{"top, null union", nl, []byte{2, 0x80}, []byte(`{"long":"x"}`), func() (any, func() bool) {
				var p *int64
				return &p, func() bool { return p == nil }
			}},
			{"field, long", rec(long), []byte{0x80}, []byte(`{"f":"x"}`), func() (any, func() bool) {
				var x struct {
					F *int64 `avro:"f"`
				}
				return &x, func() bool { return x.F == nil }
			}},
			{"field, null union", rec(nl), []byte{2, 0x80}, []byte(`{"f":{"long":"x"}}`), func() (any, func() bool) {
				var x struct {
					F *int64 `avro:"f"`
				}
				return &x, func() bool { return x.F == nil }
			}},
			{"Go array", arr(long), []byte{2, 0x80}, []byte(`["x"]`), func() (any, func() bool) {
				var x [1]*int64
				return &x, func() bool { return x[0] == nil }
			}},
			{"Go array field", rec(arr(long)), []byte{2, 0x80}, []byte(`{"f":["x"]}`), func() (any, func() bool) {
				var x struct {
					F [1]*int64 `avro:"f"`
				}
				return &x, func() bool { return x.F[0] == nil }
			}},
			{"top record", rec(long), []byte{0x80}, []byte(`{"f":"x"}`), func() (any, func() bool) {
				var p *struct {
					F int64 `avro:"f"`
				}
				return &p, func() bool { return p == nil }
			}},
			{"any with a pointer to a nil pointer", long, []byte{0x80}, []byte(`"x"`), func() (any, func() bool) {
				pp := new(*int64)
				var x any = pp
				return &x, func() bool { return *pp == nil }
			}},
			{"any with a pointer to a nil pointer, wrong type", `"boolean"`, []byte{1}, []byte(`true`), func() (any, func() bool) {
				pp := new(*int64)
				var x any = pp
				return &x, func() bool { return *pp == nil }
			}},
			{"embedded struct", rec(long), []byte{0x80}, []byte(`{"f":"x"}`), func() (any, func() bool) {
				var x struct{ *NilEmbed }
				return &x, func() bool { return x.NilEmbed == nil }
			}},
			{"embedded struct, last pointer", rec(long), []byte{0x80}, []byte(`{"f":"x"}`), func() (any, func() bool) {
				var x struct{ *NilEmbedOuter }
				x.NilEmbedOuter = new(NilEmbedOuter)
				return &x, func() bool { return x.NilEmbedOuter != nil && x.NilEmbed == nil }
			}},
			// We allocate the outer pointer, and cannot set the inner one.
			{"embedded struct with an unexported one", rec(long), []byte{2}, []byte(`{"f":1}`), func() (any, func() bool) {
				type inner struct {
					F int64 `avro:"f"`
				}
				type Outer struct{ *inner }
				var x struct{ *Outer }
				return &x, func() bool { return x.Outer == nil }
			}},
			// 1000 does not fit the int8 behind each pointer that has a nil
			// pointer.
			{"slice of pointers to a pointer", arr(long), []byte{2, 0xd0, 0x0f, 0}, []byte(`[1000]`), func() (any, func() bool) {
				pp := new(*int8)
				x := []**int8{pp}
				return &x, func() bool { return *pp == nil }
			}},
			{"any in a slice", arr(long), []byte{2, 0xd0, 0x0f, 0}, []byte(`[1000]`), func() (any, func() bool) {
				pp := new(*int8)
				var x any = []any{pp}
				return &x, func() bool { return *pp == nil }
			}},
			{"any in a map", `{"type":"map","values":"long"}`, []byte{2, 2, 'k', 0xd0, 0x0f, 0}, []byte(`{"k":1000}`), func() (any, func() bool) {
				pp := new(*int8)
				x := map[string]any{"k": pp}
				return &x, func() bool { return *pp == nil }
			}},
			{"pointer in a map", `{"type":"map","values":"long"}`, []byte{2, 2, 'k', 0xd0, 0x0f, 0}, []byte(`{"k":1000}`), func() (any, func() bool) {
				pp := new(*int8)
				x := map[string]**int8{"k": pp}
				return &x, func() bool { return *pp == nil }
			}},
			{"record in a map", rec(long), []byte{0xd0, 0x0f}, []byte(`{"f":1000}`), func() (any, func() bool) {
				pp := new(*int8)
				x := map[string]any{"f": pp}
				return &x, func() bool { return *pp == nil }
			}},
			{"record in a typed map", rec(long), []byte{0xd0, 0x0f}, []byte(`{"f":1000}`), func() (any, func() bool) {
				pp := new(*int8)
				x := map[string]**int8{"f": pp}
				return &x, func() bool { return *pp == nil }
			}},
			{"ArrayRecord", rec(long), []byte{0xd0, 0x0f}, []byte(`{"f":1000}`), func() (any, func() bool) {
				pp := new(*int8)
				x := avro.ArrayRecord{pp}
				return &x, func() bool { return *pp == nil }
			}},
			{"pointer to an any with a pointer", long, []byte{0xd0, 0x0f}, []byte(`1000`), func() (any, func() bool) {
				pp := new(*int8)
				var x any = pp
				px := &x
				return &px, func() bool { return *pp == nil }
			}},
			{"TaggedUnions envelope", nl, []byte{2, 0xd0, 0x0f}, []byte(`{"long":1000}`), func() (any, func() bool) {
				pp := new(*int8)
				var x any = map[string]any{"long": pp}
				return &x, func() bool { return *pp == nil }
			}},
			// A value of the wrong type fails after the pointer would be
			// allocated.
			{"top, wrong type", `"boolean"`, []byte{1}, []byte(`true`), func() (any, func() bool) {
				var p *int64
				return &p, func() bool { return p == nil }
			}},
			{"field, wrong type", rec(`"boolean"`), []byte{1}, []byte(`{"f":true}`), func() (any, func() bool) {
				var x struct {
					F *int64 `avro:"f"`
				}
				return &x, func() bool { return x.F == nil }
			}},
			{"Go array, wrong type", arr(`"boolean"`), []byte{2, 1, 0}, []byte(`[true]`), func() (any, func() bool) {
				var x [1]*int64
				return &x, func() bool { return x[0] == nil }
			}},
			{"field, null union of a record", rec(`["null",{"type":"record","name":"P","fields":[{"name":"a","type":"long"}]}]`),
				[]byte{2, 0x80}, []byte(`{"f":{"P":{"a":"x"}}}`), func() (any, func() bool) {
					var x struct {
						F *struct {
							A int64 `avro:"a"`
						} `avro:"f"`
					}
					return &x, func() bool { return x.F == nil }
				}},
		} {
			s := avro.MustParse(c.schema)
			for name, decode := range map[string]func(v any) error{
				"binary":        func(v any) error { _, err := s.Decode(c.bin, v); return err },
				"json":          func(v any) error { return s.DecodeJSON(c.js, v) },
				"binary tagged": func(v any) error { _, err := s.Decode(c.bin, v, avro.TaggedUnions()); return err },
				"json tagged":   func(v any) error { return s.DecodeJSON(c.js, v, avro.TaggedUnions()) },
			} {
				ptr, isNil := c.target()
				if err := decode(ptr); err == nil || !isNil() {
					t.Errorf("%s/%s: err %v, pointer nil %v; want an error and nil", c.name, name, err, isNil())
				}
			}
		}
		// A value that a CustomType or Resolve converts first.
		custom := avro.MustParse(long, avro.CustomType{AvroType: "long", Decode: func(any, *avro.SchemaNode) (any, error) { return int64(300), nil }})
		promoted := avrotest.MustResolve(t, avro.MustParse(`"int"`), avro.MustParse(long))
		for name, s := range map[string]*avro.Schema{"CustomType": custom, "Resolve": promoted} {
			var p *int8
			if err := s.DecodeJSON([]byte(`300`), &p); err == nil || p != nil {
				t.Errorf("%s, JSON: err %v, pointer nil %v; want an error and nil", name, err, p == nil)
			}
			if _, err := s.Decode([]byte{0xd8, 4}, &p); err == nil || p != nil {
				t.Errorf("%s, binary: err %v, pointer nil %v; want an error and nil", name, err, p == nil)
			}
		}
		// A default that DecodeJSON fills, and that the field cannot take,
		// leaves the field's nil pointer nil.
		dj := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"d","type":"int","default":42}]}`)
		var dflt struct {
			D *string `avro:"d"`
		}
		if err := dj.DecodeJSON([]byte(`{}`), &dflt); err == nil || dflt.D != nil {
			t.Errorf("JSON default: err %v, pointer %v; want an error and nil", err, dflt.D)
		}
		slot := new(*string)
		if err := dj.DecodeJSON([]byte(`{}`), &map[string]any{"d": slot}); err == nil || *slot != nil {
			t.Errorf("JSON default in a map: err %v, pointer %v; want an error and nil", err, *slot)
		}
		// Through Resolve, a record field that fails, or a reader field's
		// default that the Go field cannot take, leaves the nil pointer nil.
		w := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"a","type":"int"}]}`)
		r := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"a","type":"long"},{"name":"d","type":"int","default":42}]}`)
		res := avrotest.MustResolve(t, w, r)
		pw := avro.MustParse(`{"type":"record","name":"O","fields":[{"name":"p","type":{"type":"record","name":"P","fields":[{"name":"x","type":"int"}]}}]}`)
		pr := avro.MustParse(`{"type":"record","name":"O","fields":[{"name":"p","type":{"type":"record","name":"P","fields":[{"name":"x","type":"long"}]}}]}`)
		var outer struct {
			P *struct {
				X int64 `avro:"x"`
			} `avro:"p"`
		}
		if _, err := avrotest.MustResolve(t, pw, pr).Decode(nil, &outer); err == nil || outer.P != nil {
			t.Errorf("resolved record field: err %v, pointer %v; want an error and nil", err, outer.P)
		}
		var def struct {
			A int64   `avro:"a"`
			D *string `avro:"d"`
		}
		if _, err := res.Decode([]byte{2}, &def); err == nil || def.D != nil {
			t.Errorf("resolved default: err %v, pointer %v; want an error and nil", err, def.D)
		}
	})
	t.Run("slice-of-pointers", func(t *testing.T) {
		s := avro.MustParse(`{"type":"array","items":["null","int"]}`)
		for _, w := range reuseWires {
			t.Run(w.name, func(t *testing.T) {
				var target []*int32
				w.mustDecode(t, s, w.encode(t, s, []any{int32(1), nil, int32(3)}), &target)
				kept := target[2]
				w.mustDecode(t, s, w.encode(t, s, []any{nil, int32(7), int32(4)}), &target)
				if target[0] != nil || target[1] == nil || *target[1] != 7 || target[2] != kept || *kept != 4 {
					t.Fatalf("pointer-slice reuse wrong: %v, kept pointer reused=%v", target, target[2] == kept)
				}
				// A slice that grows keeps the pointers it had, as a slice
				// that fits does.
				kept = target[1]
				w.mustDecode(t, s, w.encode(t, s, []any{nil, int32(8), nil, nil, int32(9)}), &target)
				if target[1] != kept || *kept != 8 || *target[4] != 9 {
					t.Fatalf("pointer-slice regrow: kept pointer reused=%v, reads %d; target[4]=%d", target[1] == kept, *kept, *target[4])
				}
			})
		}
	})
	t.Run("pointer-in-any-is-decoded-into", func(t *testing.T) {
		// Every slot of an any: a number takes a path that writes the value
		// without reading the any first, unless the any has your pointer.
		for _, w := range reuseWires {
			for _, pos := range parityPositions() {
				if pos.typed {
					continue
				}
				for _, c := range []struct {
					schema string
					v      any
					mine   func() (any, func() bool)
				}{
					{`{"type":"record","name":"P","fields":[{"name":"a","type":"long"}]}`, map[string]any{"a": int64(1)}, func() (any, func() bool) {
						p := &reuseArrayElemP{}
						return p, func() bool { return p.A == 1 }
					}},
					{`"long"`, int64(1), func() (any, func() bool) {
						p := new(int64)
						return p, func() bool { return *p == 1 }
					}},
				} {
					t.Run(w.name+"/"+pos.name+"/"+c.schema[:5], func(t *testing.T) {
						s := avro.MustParse(pos.schema(c.schema))
						mine, set := c.mine()
						ptr, get := pos.target(mine)
						w.mustDecode(t, s, w.encode(t, s, pos.wrap(c.v)), ptr)
						if got := get(); got != mine || !set() {
							t.Fatalf("an any with your %T decoded to %#v, want your pointer, set to 1", mine, got)
						}
					})
				}
			}
			// A pointer whose type cannot hold the record is an error, not a
			// fallback to a map.
			t.Run(w.name+"/type-lacks-a-field", func(t *testing.T) {
				s := avro.MustParse(`{"type":"array","items":{"type":"record","name":"P2","fields":[{"name":"a","type":"long"},{"name":"b","type":"long"}]}}`)
				target := []any{&reuseArrayElemP{}}
				err := w.decode(s, w.encode(t, s, []any{map[string]any{"a": int64(1), "b": int64(2)}}), &target)
				var se *avro.SemanticError
				if !errors.As(err, &se) || se.GoType != reflect.TypeFor[reuseArrayElemP]() || se.Err == nil || se.Err.Error() != "missing field b" {
					t.Fatalf("decode into []any{&P} where P lacks field b: err=%v, element %#v; want a SemanticError for the missing field", err, target[0])
				}
			})
		}
	})
	t.Run("typed-map-accumulates", func(t *testing.T) {
		s := avro.MustParse(`{"type":"map","values":"int"}`)
		for _, w := range reuseWires {
			var target map[string]int32
			w.mustDecode(t, s, w.encode(t, s, map[string]int32{"a": 1}), &target)
			w.mustDecode(t, s, w.encode(t, s, map[string]int32{"b": 2}), &target)
			// Documented retain semantics: existing keys persist, new keys add.
			if target["a"] != 1 || target["b"] != 2 {
				t.Fatalf("%s: typed map reuse: %v", w.name, target)
			}
		}
	})
	t.Run("map-values-are-decoded-into", func(t *testing.T) {
		// The value for a key the map has is decoded into when the value is
		// a pointer, a map, or an any: a pointer is written through, and a
		// map keeps its keys. A struct stored by value is overwritten, so a
		// field the schema does not map resets.
		rec := `{"type":"record","name":"P","fields":[{"name":"a","type":"long"}]}`
		s := avro.MustParse(`{"type":"map","values":` + rec + `}`)
		in := map[string]any{"k": map[string]any{"a": int64(5)}, "new": map[string]any{"a": int64(6)}}
		for _, w := range reuseWires {
			wire := w.encode(t, s, in)
			mine := &reuseArrayElemP{}
			ptrs := map[string]*reuseArrayElemP{"k": mine}
			w.mustDecode(t, s, wire, &ptrs)
			if ptrs["k"] != mine || mine.A != 5 || ptrs["new"].A != 6 {
				t.Errorf("%s: map[string]*P: the pointer for k reused=%v and reads %d, new reads %d; want your pointer and 5, and 6", w.name, ptrs["k"] == mine, mine.A, ptrs["new"].A)
			}
			structs := map[string]reuseMapValueP{"k": {Extra: 9}}
			w.mustDecode(t, s, wire, &structs)
			if structs["k"] != (reuseMapValueP{A: 5}) || structs["new"] != (reuseMapValueP{A: 6}) {
				t.Errorf("%s: map[string]P: got %+v, want k overwritten, with Extra 0", w.name, structs)
			}
			arrs := avro.MustParse(`{"type":"map","values":{"type":"array","items":"long"}}`)
			backing := make([]int64, 1, 4)
			lists := map[string][]int64{"k": backing}
			w.mustDecode(t, arrs, w.encode(t, arrs, map[string]any{"k": []any{int64(3), int64(4)}}), &lists)
			if got := lists["k"]; len(got) != 2 || &got[0] != &backing[0] || got[1] != 4 {
				t.Errorf("%s: map[string][]int64: got %v, want the slice the map had, decoded into", w.name, got)
			}
			anys := map[string]any{"k": map[string]any{"stale": true}}
			w.mustDecode(t, s, wire, &anys)
			if !matEqual(anys["k"], map[string]any{"a": int64(5), "stale": true}) || !matEqual(anys["new"], map[string]any{"a": int64(6)}) {
				t.Errorf("%s: map[string]any: got %#v, want k merged into the map it had", w.name, anys)
			}
			// A record decoded into a map[string]any target decodes a field
			// into the value the map has for it.
			h := avro.MustParse(`{"type":"record","name":"H","fields":[{"name":"f","type":` + rec + `}]}`)
			fields := map[string]any{"f": map[string]any{"stale": true}}
			w.mustDecode(t, h, w.encode(t, h, map[string]any{"f": map[string]any{"a": int64(5)}}), &fields)
			if !matEqual(fields["f"], map[string]any{"a": int64(5), "stale": true}) {
				t.Errorf("%s: record into a map[string]any: got %#v, want f merged into the map it had", w.name, fields)
			}
		}
	})
	t.Run("resolved-record-in-used-map", func(t *testing.T) {
		// Through Resolve, a field decodes into the value the map has for
		// it, a field the writer lacks included: a nested map keeps its
		// keys, and a default is written through your pointer. DecodeJSON
		// does the same for a field its document lacks.
		rec := `{"type":"record","name":"P","fields":[{"name":"a","type":"long"}]}`
		writer := avro.MustParse(`{"type":"record","name":"O","fields":[{"name":"inner","type":` + rec + `},{"name":"drop","type":"int"}]}`)
		reader := avro.MustParse(`{"type":"record","name":"O","fields":[{"name":"inner","type":` + rec + `},{"name":"d","type":"long","default":5}]}`)
		resolved := avrotest.MustResolve(t, writer, reader)
		in := map[string]any{"inner": map[string]any{"a": int64(1)}, "drop": int32(0)}
		used := func(mine *int64) map[string]any {
			return map[string]any{"inner": map[string]any{"stale": true}, "d": mine}
		}
		decodes := map[string]func(ptr any) error{
			"DecodeJSON of a document without the field": func(ptr any) error { return reader.DecodeJSON([]byte(`{"inner":{"a":1}}`), ptr) },
		}
		for _, w := range reuseWires {
			wire := w.encode(t, writer, in)
			decodes[w.name] = func(ptr any) error { return w.decode(resolved, wire, ptr) }
		}
		for name, decode := range decodes {
			mineX, mineM := new(int64), new(int64)
			var x any = used(mineX)
			m := used(mineM)
			if err := decode(&x); err != nil {
				t.Fatalf("%s into an any: %v", name, err)
			}
			if err := decode(&m); err != nil {
				t.Fatalf("%s into a map[string]any: %v", name, err)
			}
			for _, c := range []struct {
				target string
				got    map[string]any
				mine   *int64
			}{{"any", x.(map[string]any), mineX}, {"map[string]any", m, mineM}} {
				if !matEqual(c.got["inner"], map[string]any{"a": int64(1), "stale": true}) || c.got["d"] != any(c.mine) || *c.mine != 5 {
					t.Errorf("%s/%s: got %#v, d=%d; want inner merged and the default 5 written through your pointer", name, c.target, c.got, *c.mine)
				}
			}
		}
	})
	t.Run("decimal-in-used-any", func(t *testing.T) {
		// A *big.Rat in an any is what a decimal decodes to there, so only a
		// decimal decodes into it, and any other value replaces it.
		u := `["long",{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}]`
		for _, c := range parityPositions() {
			if c.typed {
				continue
			}
			s := avro.MustParse(c.schema(u))
			for _, w := range reuseWires {
				for _, seq := range []struct {
					name          string
					first, second any
				}{
					{"decimal then long", big.NewRat(5, 4), int64(7)},
					{"long then decimal", int64(7), big.NewRat(5, 4)},
					{"decimal then decimal", big.NewRat(5, 4), big.NewRat(5, 2)},
				} {
					t.Run(w.name+"/"+c.name+"/"+seq.name, func(t *testing.T) {
						ptr, elem := c.target(nil)
						w.mustDecode(t, s, w.encode(t, s, c.wrap(seq.first)), ptr)
						first := elem()
						if err := w.decode(s, w.encode(t, s, c.wrap(seq.second)), ptr); err != nil {
							t.Fatalf("second decode: %v", err)
						}
						got := elem()
						if want, ok := seq.second.(*big.Rat); ok {
							r, isRat := got.(*big.Rat)
							if !isRat || r.Cmp(want) != 0 {
								t.Fatalf("got %T %v, want *big.Rat %v", got, got, want)
							}
							if old, ok := first.(*big.Rat); ok && old != r {
								t.Errorf("a decimal got a new *big.Rat, want the one from the first decode, decoded into")
							}
						} else if got != seq.second {
							t.Fatalf("got %T %v, want %T %v", got, got, seq.second, seq.second)
						}
					})
				}
			}
		}
		// A big.Rat field is not decoded into in place: a copy of the struct
		// shares the field's storage, and must keep its value.
		type priced struct {
			Price big.Rat `avro:"price"`
		}
		ps := avro.MustParse(`{"type":"record","name":"P","fields":[{"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":30,"scale":2}}]}`)
		for _, w := range reuseWires {
			var row priced
			var rows []priced
			vals := []*big.Rat{big.NewRat(61728394506172839, 50), big.NewRat(-5, 4), big.NewRat(5, 4)}
			for _, r := range vals {
				w.mustDecode(t, ps, w.encode(t, ps, map[string]any{"price": r}), &row)
				rows = append(rows, row)
			}
			for i, r := range vals {
				if rows[i].Price.Cmp(r) != 0 {
					t.Errorf("%s: the copy kept after decode %d reads %s, want %s", w.name, i, rows[i].Price.String(), r.String())
				}
			}
		}
		// DecodeJSON takes a decimal as a bare number too.
		old := big.NewRat(1, 2)
		var x any = old
		avrotest.MustDecodeJSON(t, avro.MustParse(u), []byte(`{"bytes":1.25}`), &x)
		if x != any(old) || old.Cmp(big.NewRat(5, 4)) != 0 {
			t.Errorf("a bare-number decimal decoded to %v, want the *big.Rat the any had, set to 5/4", x)
		}
	})
	t.Run("value-in-an-any", func(t *testing.T) {
		// The rules for the value an any already has. A pointer, map, or
		// slice is a typed target: we decode into it, and a wrong type is an
		// error. An Avro primitive is replaced, []byte included. In a union,
		// a value that has another branch's type is replaced, and a union
		// with two or more records or maps always decodes one of them into
		// a new map. With TaggedUnions the rules apply to the value inside
		// the envelope.
		const (
			recA = `{"type":"record","name":"A","fields":[{"name":"a","type":"long"}]}`
			recB = `{"type":"record","name":"B","fields":[{"name":"b","type":"long"}]}`
			// Records whose one field is a map, which a reused slot would
			// merge into.
			recMA = `{"type":"record","name":"MA","fields":[{"name":"a","type":{"type":"map","values":"long"}}]}`
			recMB = `{"type":"record","name":"MB","fields":[{"name":"b","type":{"type":"map","values":"long"}}]}`
			arrL  = `{"type":"array","items":"long"}`
			mapL  = `{"type":"map","values":"long"}`
		)
		a := func(n int64) map[string]any { return map[string]any{"a": n} }
		b := func(n int64) map[string]any { return map[string]any{"b": n} }
		own := func() any { return map[string]any{"own": "mine", "too": "mine"} }
		const same, fresh = 1, -1
		ptrTo := func(x any) *any { return &x }
		for _, c := range []struct {
			name   string
			schema string
			start  func() any // what the any has before the first decode
			vals   []any      // decoded in order into the same any
			opts   []avro.Opt
			want   any
			err    string // the last decode fails with this text
			// reuse says whether the any still has the map, slice, or
			// pointer it had before the last decode.
			reuse int
		}{
			{"a map of your type is decoded into", mapL, func() any { return map[string]int64{"old": 1} },
				[]any{map[string]any{"k": int64(2)}}, nil, map[string]int64{"old": 1, "k": 2}, "", same},
			{"a slice of your type is decoded into", arrL, func() any { return make([]int64, 0, 8) },
				[]any{[]any{int64(7)}}, nil, []int64{7}, "", same},
			{"a map of the wrong type", mapL, func() any { return map[string]string{} },
				[]any{map[string]any{"k": int64(2)}}, nil, nil, "cannot use string with Avro type long", 0},
			{"a number at a map", `"long"`, func() any { return map[string]int{"old": 1} },
				[]any{int64(7)}, nil, nil, "cannot use map[string]int with Avro type long", 0},
			{"a record at a []any", recA, func() any { return []any{int64(1)} },
				[]any{a(1)}, nil, nil, "cannot use []any with Avro type record", 0},
			{"an array at a map[string]any", arrL, func() any { return map[string]any{"x": int64(1)} },
				[]any{[]any{int64(7)}}, nil, nil, "cannot use map[string]any with Avro type array", 0},
			{"a number replaces a number of another type", `"long"`, func() any { return int32(5) },
				[]any{int64(7)}, nil, int64(7), "", 0},
			{"a string replaces a []byte", `"string"`, func() any { return []byte("old") },
				[]any{"x"}, nil, "x", "", 0},
			{"a record replaces a struct by value", recA, func() any { return reuseArrayElemP{} },
				[]any{a(1)}, nil, a(1), "", 0},
			{"union: a record replaces the array branch's []any", `[` + arrL + `,` + recA + `]`, nil,
				[]any{[]any{int64(1)}, a(7)}, nil, a(7), "", 0},
			{"union: an array replaces the record branch's map", `[` + arrL + `,` + recA + `]`, nil,
				[]any{a(7), []any{int64(1)}}, nil, []any{int64(1)}, "", 0},
			{"union: a string replaces the bytes branch's []byte", `["bytes","string"]`, nil,
				[]any{[]byte("b"), "x"}, nil, "x", "", 0},
			{"union: a number at a map of no branch", `["string","long"]`, func() any { return map[string]int{"old": 1} },
				[]any{int64(7)}, nil, nil, "cannot use map[string]int with Avro type long", 0},
			{"union: a number at a slice of no branch", `["string","long"]`, func() any { return []int64{1} },
				[]any{int64(7)}, nil, nil, "cannot use []int64 with Avro type long", 0},
			{"union: a number replaces a map of your type", `["long",` + mapL + `]`, func() any { return map[string]int64{"old": 1} },
				[]any{int64(7)}, nil, int64(7), "", 0},
			{"union: a number replaces a slice of your type", `["long",` + arrL + `]`, func() any { return []int64{1} },
				[]any{int64(7)}, nil, int64(7), "", 0},
			{"union: a number replaces an ArrayRecord", `["long",` + recA + `]`, func() any { return avro.ArrayRecord{int64(1)} },
				[]any{int64(7)}, nil, int64(7), "", 0},
			{"union: an array replaces an ArrayRecord", `[` + arrL + `,` + recA + `]`, func() any { return avro.ArrayRecord{int64(1)} },
				[]any{[]any{int64(7)}}, nil, []any{int64(7)}, "", 0},
			{"union of one record decodes into its map", `["null",` + recA + `]`, own,
				[]any{a(1), a(2)}, nil, map[string]any{"own": "mine", "too": "mine", "a": int64(2)}, "", same},
			{"union of two records: the other record", `[` + recA + `,` + recB + `]`, own,
				[]any{a(1), b(2)}, nil, b(2), "", fresh},
			{"union of two records: the same record", `[` + recA + `,` + recB + `]`, own,
				[]any{a(1), a(2)}, nil, a(2), "", fresh},
			{"union of a record and a map", `[` + recA + `,` + mapL + `]`, nil,
				[]any{map[string]any{"k": int64(5)}, a(1)}, nil, a(1), "", fresh},
			{"TaggedUnions: one record decodes into the map inside the envelope", `["null",` + recA + `]`, nil,
				[]any{a(1), a(2)}, []avro.Opt{avro.TaggedUnions()}, map[string]any{"A": a(2)}, "", same},
			{"TaggedUnions: two records", `[` + recA + `,` + recB + `]`, nil,
				[]any{a(1), b(2)}, []avro.Opt{avro.TaggedUnions()}, map[string]any{"B": b(2)}, "", fresh},
			{"TaggedUnions: the envelope has the one branch that arrived", `["long","string"]`, nil,
				[]any{int64(5), "x"}, []avro.Opt{avro.TaggedUnions()}, map[string]any{"string": "x"}, "", 0},
			{"a null replaces a pointer", `"null"`, func() any { x := int64(5); return &x },
				[]any{nil}, nil, nil, "", 0},
			{"a pointer to a map, two records: the pointer is followed and the map is new", `[` + recA + `,` + recB + `]`,
				func() any { m := map[string]any{"own": "mine"}; return &m },
				[]any{b(2)}, nil, func() any { m := b(2); return &m }(), "", same},
			{"TaggedUnions: a pointer to an any is decoded through, and the outer any is wrapped", `["long","string"]`,
				func() any { var inner any; return &inner },
				[]any{int64(5)}, []avro.Opt{avro.TaggedUnions()}, map[string]any{"long": ptrTo(any(int64(5)))}, "", same},
			{"TaggedUnions: a pointer to an any, and then another branch", `["long",` + arrL + `,` + recA + `]`,
				func() any { var inner any; return &inner },
				[]any{[]any{int64(1)}, a(7)}, []avro.Opt{avro.TaggedUnions()}, map[string]any{"A": ptrTo(any(a(7)))}, "", same},
			{"TaggedUnions: your pointer is decoded into inside the envelope", `[` + recA + `,"string"]`,
				func() any { return &reuseArrayElemP{} },
				[]any{a(2)}, []avro.Opt{avro.TaggedUnions()}, map[string]any{"A": &reuseArrayElemP{A: 2}}, "", same},
			{"TaggedUnions: your pointer is decoded into inside an element's envelope", `{"type":"array","items":["null","long"]}`,
				func() any { x := int64(1); return []any{map[string]any{"long": &x}, map[string]any{"long": int64(2)}} },
				[]any{[]any{int64(5), int64(6)}}, []avro.Opt{avro.TaggedUnions()},
				[]any{map[string]any{"long": func() *int64 { x := int64(5); return &x }()}, map[string]any{"long": int64(6)}}, "", same},
			{"a map decodes into the map[string]any the any has", mapL, own,
				[]any{map[string]any{"k": int64(2)}}, nil, map[string]any{"own": "mine", "too": "mine", "k": int64(2)}, "", same},
			{"a record decodes into the map[string]any the any has", recA, own,
				[]any{a(1)}, nil, map[string]any{"own": "mine", "too": "mine", "a": int64(1)}, "", same},
			{"an array decodes into the []any the any has", arrL, func() any { return make([]any, 1, 4) },
				[]any{[]any{int64(7)}}, nil, []any{int64(7)}, "", same},
			{"union of two records: a map of your own type is replaced", `[` + recA + `,` + recB + `]`, func() any { return map[string]int64{"own": 1} },
				[]any{a(1)}, nil, a(1), "", fresh},
			{"union of two records: an ArrayRecord gets new slots", `[` + recMA + `,` + recMB + `]`, func() any { return avro.ArrayRecord{} },
				[]any{map[string]any{"a": map[string]any{"ka": int64(1)}}, map[string]any{"b": map[string]any{"kb": int64(2)}}}, nil,
				avro.ArrayRecord{map[string]any{"kb": int64(2)}}, "", fresh},
			// The kept key shows the map was decoded into.
			{"TaggedUnions: a one-key map whose key names no branch is not an envelope", `["null",` + mapL + `]`,
				func() any { return map[string]any{"k": int64(1)} },
				[]any{map[string]any{"x": int64(2)}}, []avro.Opt{avro.TaggedUnions()}, map[string]any{"map": map[string]any{"k": int64(1), "x": int64(2)}}, "", 0},
			{"TaggedUnions: a one-key map whose key has the shape of a branch's fullname is not an envelope", `["null",{"type":"record","name":"A","namespace":"q","fields":[{"name":"a","type":"long"}]}]`,
				func() any { return map[string]any{"q.B": int64(1)} },
				[]any{a(2)}, []avro.Opt{avro.TaggedUnions()}, map[string]any{"q.A": map[string]any{"q.B": int64(1), "a": int64(2)}}, "", 0},
		} {
			s := avro.MustParse(c.schema)
			// inside returns the map, slice, or pointer the any has, from
			// inside a TaggedUnions envelope when there is one.
			inside := func(x any) uintptr {
				if w, ok := x.(map[string]any); ok && len(c.opts) > 0 && len(w) == 1 {
					for _, in := range w {
						x = in
					}
				}
				switch v := reflect.ValueOf(x); v.Kind() {
				case reflect.Map, reflect.Slice, reflect.Pointer:
					return v.Pointer()
				}
				return 0
			}
			for _, w := range reuseWires {
				t.Run(w.name+"/"+c.name, func(t *testing.T) {
					var out any
					if c.start != nil {
						out = c.start()
					}
					var before uintptr
					var err error
					for _, v := range c.vals {
						before = inside(out)
						// DecodeJSON picks a record's branch from the
						// tagged form, which it takes with or without
						// the option.
						if err = w.decode(s, w.encode(t, s, v, avro.TaggedUnions()), &out, c.opts...); err != nil {
							break
						}
					}
					if c.err != "" {
						if err == nil || !strings.Contains(err.Error(), c.err) {
							t.Fatalf("got %#v, err %v; want an error with %q", out, err, c.err)
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					if !reflect.DeepEqual(out, c.want) {
						t.Errorf("got %#v, want %#v", out, c.want)
					}
					switch after := inside(out); {
					case c.reuse == same && after != before:
						t.Error("the any has a new value, want the one it had, decoded into")
					case c.reuse == fresh && after == before:
						t.Error("the any has the value it had, want a new one")
					}
				})
			}
		}
		// A custom type on a branch decodes to the Go type it declares, so a
		// pointer of that type in the any is replaced when another branch
		// arrives. A pointer of your own type in the same union is decoded
		// into.
		type money struct{ cents int64 }
		ct := avro.NewCustomType[*money, int64]("money",
			func(v *money, _ *avro.SchemaNode) (int64, error) { return v.cents, nil },
			func(c int64, _ *avro.SchemaNode) (*money, error) { return &money{c}, nil })
		cu := avro.MustParse(`{"type":"array","items":["string",{"type":"long","logicalType":"money"}]}`, ct)
		for _, w := range reuseWires {
			var rows []any
			w.mustDecode(t, cu, w.encode(t, cu, []any{&money{500}}, avro.TaggedUnions()), &rows)
			if err := w.decode(cu, w.encode(t, cu, []any{"x"}, avro.TaggedUnions()), &rows); err != nil || rows[0] != "x" {
				t.Errorf("%s: a string after a custom type's pointer: %#v, err %v; want the string", w.name, rows, err)
			}
			mine := new(string)
			rows = []any{mine}
			if err := w.decode(cu, w.encode(t, cu, []any{"y"}, avro.TaggedUnions()), &rows); err != nil || rows[0] != any(mine) || *mine != "y" {
				t.Errorf("%s: your own pointer in a union with a custom type: %#v, err %v; want it decoded into", w.name, rows, err)
			}
		}
		// A typed ArrayRecord target gets new slots the same way.
		twoMaps := avro.MustParse(`[` + recMA + `,` + recMB + `]`)
		for _, w := range reuseWires {
			var row avro.ArrayRecord
			w.mustDecode(t, twoMaps, w.encode(t, twoMaps, map[string]any{"a": map[string]any{"ka": int64(1)}}, avro.TaggedUnions()), &row)
			w.mustDecode(t, twoMaps, w.encode(t, twoMaps, map[string]any{"b": map[string]any{"kb": int64(2)}}, avro.TaggedUnions()), &row)
			if !matEqual(row, avro.ArrayRecord{map[string]any{"kb": int64(2)}}) {
				t.Errorf("%s: an ArrayRecord after the other record: %#v, want new slots", w.name, row)
			}
		}
		// The same holds for a branch that names a type defined after the
		// union.
		type tag struct{ b []byte }
		tct := avro.CustomType{LogicalType: "tag", AvroType: "fixed", GoType: reflect.TypeFor[*tag](),
			Encode: func(v any, _ *avro.SchemaNode) (any, error) { return v.(*tag).b, nil },
			Decode: func(v any, _ *avro.SchemaNode) (any, error) { return &tag{slices.Clone(v.([]byte))}, nil }}
		fwd := avro.MustParse(`{"type":"record","name":"O","fields":[{"name":"u","type":["string","T"]},{"name":"t","type":{"type":"fixed","name":"T","size":2,"logicalType":"tag"}}]}`, tct)
		for _, w := range reuseWires {
			var row map[string]any
			w.mustDecode(t, fwd, w.encode(t, fwd, map[string]any{"u": &tag{[]byte("ab")}, "t": &tag{[]byte("cd")}}, avro.TaggedUnions()), &row)
			if err := w.decode(fwd, w.encode(t, fwd, map[string]any{"u": "x", "t": &tag{[]byte("cd")}}, avro.TaggedUnions()), &row); err != nil || row["u"] != "x" {
				t.Errorf("%s: a string after a custom type's pointer, at a branch defined later: %#v, err %v; want the string", w.name, row, err)
			}
		}
		// The custom types of one parse on a SchemaCache do not change the
		// unions of another parse: a union that resolves to the cached fixed,
		// and a later union of it, decode into your *[]byte, which only the
		// other parse's custom type declares.
		var cache avro.SchemaCache
		skip := func(any, *avro.SchemaNode) (any, error) { return nil, avro.ErrSkipCustomType }
		mine := avro.CustomType{AvroType: "fixed", GoType: reflect.TypeFor[*int](), Decode: skip}
		reader, err := cache.Parse(`["null",{"type":"fixed","name":"N","size":2}]`, mine)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cache.Parse(`{"type":"record","name":"W","fields":[{"name":"n","type":"N"}]}`,
			avro.CustomType{AvroType: "fixed", GoType: reflect.TypeFor[*[]byte](), Decode: skip}); err != nil {
			t.Fatal(err)
		}
		later, err := cache.Parse(`["null","N"]`, mine)
		if err != nil {
			t.Fatal(err)
		}
		writer := avro.MustParse(`{"type":"fixed","name":"N","size":2}`)
		resolved, err := avro.Resolve(writer, reader)
		if err != nil {
			t.Fatal(err)
		}
		for _, w := range reuseWires {
			for name, c := range map[string]struct{ from, s *avro.Schema }{"resolved": {writer, resolved}, "later": {later, later}} {
				var buf []byte
				var x any = &buf
				w.mustDecode(t, c.s, w.encode(t, c.from, []byte("ab")), &x)
				if x != any(&buf) || string(buf) != "ab" {
					t.Errorf("%s: %s: the any has %#v and your []byte %q, want your pointer and ab", w.name, name, x, buf)
				}
			}
		}
		// A union decode that fails leaves your value in the target.
		two := avro.MustParse(`[` + recA + `,` + recB + `]`)
		for _, target := range []func() any{
			func() any { x := own(); return &x },
			func() any { x := own().(map[string]any); return &x },
		} {
			ptr := target()
			// Branch 1, and then no record.
			if _, err := two.Decode([]byte{2}, ptr); err == nil {
				t.Fatal("a truncated union decoded")
			}
			if got := reflect.ValueOf(ptr).Elem().Interface(); !reflect.DeepEqual(got, own()) {
				t.Errorf("a failed union decode left %#v in a %T, want your value", got, ptr)
			}
		}
		// A field or an item that fails to decode leaves the value its slot
		// had, on both decoders.
		pair := avro.MustParse(`{"type":"record","name":"P","fields":[{"name":"a","type":"long"},{"name":"b","type":"long"}]}`)
		items := avro.MustParse(`{"type":"array","items":["null","long"]}`)
		for _, w := range reuseWires {
			badPair := map[string][]byte{"binary": {2}, "json": []byte(`{"a":1,"b":!}`)}[w.name]
			badItems := map[string][]byte{"binary": {4, 2, 2, 2}, "json": []byte(`[1,!]`)}[w.name]
			row := avro.ArrayRecord{"keep-a", "keep-b"}
			var list any = []any{"keep0", "keep1"}
			if w.decode(pair, badPair, &row) == nil || w.decode(items, badItems, &list) == nil {
				t.Fatalf("%s: a truncated record or array decoded", w.name)
			}
			if row[1] != "keep-b" || list.([]any)[1] != "keep1" {
				t.Errorf("%s: a failed field left %#v, and a failed item left %#v; want keep-b and keep1 in the slots that failed", w.name, row, list)
			}
		}
		// With TaggedUnions, the envelope in the any and the map behind the
		// pointer in the envelope both come back.
		for _, w := range reuseWires {
			bad := map[string][]byte{"binary": {2}, "json": []byte(`{"B":{"b":"x"}}`)}[w.name]
			m := map[string]any{"own": "mine"}
			var x any = &m
			w.mustDecode(t, two, w.encode(t, two, a(1), avro.TaggedUnions()), &x, avro.TaggedUnions())
			if err := w.decode(two, bad, &x, avro.TaggedUnions()); err == nil {
				t.Fatalf("%s: a bad union value decoded", w.name)
			}
			if want := (map[string]any{"A": &m}); !reflect.DeepEqual(x, any(want)) || x.(map[string]any)["A"] != any(&m) || !reflect.DeepEqual(m, a(1)) {
				t.Errorf("%s: a failed union decode left %#v and %#v behind the pointer, want %#v and %#v", w.name, x, m, want, a(1))
			}
		}
		// The same after a ["null", T] union and after a resolved union,
		// which decode a branch from code of their own.
		nl := avro.MustParse(`["null","long"]`)
		res, err := avro.Resolve(avro.MustParse(`"long"`), nl)
		if err != nil {
			t.Fatal(err)
		}
		for name, c := range map[string]struct {
			s        *avro.Schema
			ok, fail []byte
		}{
			"null union":     {nl, []byte{2, 10}, []byte{2}},
			"resolved union": {res, []byte{10}, nil},
		} {
			var out any
			avrotest.MustDecode(t, c.s, c.ok, &out, avro.TaggedUnions())
			if _, err := c.s.Decode(c.fail, &out, avro.TaggedUnions()); err == nil {
				t.Fatalf("%s: a truncated value decoded", name)
			}
			if want := (map[string]any{"long": int64(5)}); !reflect.DeepEqual(out, want) {
				t.Errorf("%s: a failed decode left %#v, want %#v", name, out, want)
			}
		}
		// A record field that fails names the field and then the cause, on
		// both decoders, into an any, a struct, and an ArrayRecord.
		fieldErr := avro.MustParse(recB)
		type bOnly struct {
			B int64 `avro:"b"`
		}
		for name, target := range map[string]func() any{
			"an any":         func() any { return new(any) },
			"a struct":       func() any { return new(bOnly) },
			"an ArrayRecord": func() any { return new(avro.ArrayRecord) },
		} {
			_, err := fieldErr.Decode(nil, target())
			errj := fieldErr.DecodeJSON([]byte(`{"b":}`), target())
			for _, err := range []error{err, errj} {
				if err == nil || !strings.HasPrefix(err.Error(), "avro: field b: ") || strings.Contains(err.Error(), "cannot use") {
					t.Errorf("a record with a bad field into %s: %v, want \"avro: field b: \" and the cause", name, err)
				}
			}
		}
		// A null sets a pointer target and a pointer in an any to nil, on
		// both decoders and in a union, and leaves the value behind the
		// pointer.
		for _, schema := range []string{`"null"`, `["null",` + arrL + `,"string"]`} {
			null := avro.MustParse(schema)
			for _, w := range reuseWires {
				var x any = []any{int64(9)}
				p, inAny := &x, any(&x)
				w.mustDecode(t, null, w.encode(t, null, nil), &p)
				w.mustDecode(t, null, w.encode(t, null, nil), &inAny)
				if p != nil || inAny != nil || !reflect.DeepEqual(x, any([]any{int64(9)})) {
					t.Errorf("%s: %s: a null left the pointer target %v, the any %v, and %#v behind the pointer; want nil, nil, and []any{9}", w.name, schema, p, inAny, x)
				}
			}
		}
		// With TaggedUnions, the any that a *any target points at gets the
		// envelope on both decoders, on every decode, and so does the any of
		// a *any field and of each element of a []*any field.
		for _, c := range []struct {
			name, schema string
			val          any
			want         map[string]any
		}{
			{"a long", `["long","string"]`, int64(5), map[string]any{"long": int64(5)}},
			{"a decimal", `["long",{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}]`, big.NewRat(5, 4), map[string]any{"bytes": big.NewRat(5, 4)}},
			{"a custom type", `["string",{"type":"long","logicalType":"money"}]`, &money{500}, map[string]any{"long": &money{500}}},
		} {
			s := avro.MustParse(c.schema, ct)
			for _, w := range reuseWires {
				var x any
				p := &x
				for i := range 2 {
					w.mustDecode(t, s, w.encode(t, s, c.val, avro.TaggedUnions()), &p, avro.TaggedUnions())
					if !reflect.DeepEqual(x, any(c.want)) {
						t.Errorf("%s: %s: decode %d into a *any target: %#v, want %#v", w.name, c.name, i, x, c.want)
					}
				}
			}
		}
		type anyFields struct {
			F *any   `avro:"f"`
			L []*any `avro:"l"`
		}
		fields := avro.MustParse(`{"type":"record","name":"H","fields":[{"name":"f","type":["null",` + recA + `]},{"name":"l","type":{"type":"array","items":["null","A"]}}]}`)
		for _, w := range reuseWires {
			var h anyFields
			w.mustDecode(t, fields, w.encode(t, fields, map[string]any{"f": a(1), "l": []any{a(1)}}), &h, avro.TaggedUnions())
			want := any(map[string]any{"A": a(1)})
			if h.F == nil || !reflect.DeepEqual(*h.F, want) || len(h.L) != 1 || h.L[0] == nil || !reflect.DeepEqual(*h.L[0], want) {
				t.Errorf("%s: a *any field and a []*any field: %#v, want %#v in each any", w.name, h, want)
			}
		}
		// A slice of your own type in an any counts once against the depth
		// limit, as a []any does: both decoders take the same depth.
		type kids []any
		deep := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"kids","type":{"type":"array","items":"R"}}]}`)
		val, target := map[string]any{"kids": []any{}}, any(map[string]any{"kids": kids{}})
		for range 400 {
			val = map[string]any{"kids": []any{val}}
			target = map[string]any{"kids": kids{target}}
		}
		for _, w := range reuseWires {
			out := target
			if err := w.decode(deep, w.encode(t, deep, val), &out); err != nil {
				t.Errorf("%s: 400 levels into slices of your own type: %v", w.name, err)
			}
		}
		// The same union gives a map target what it gives an any: a new map.
		u := avro.MustParse(`[` + recA + `,` + recB + `]`)
		for _, w := range reuseWires {
			m := map[string]any{"own": "mine"}
			kept := m
			w.mustDecode(t, u, w.encode(t, u, a(1), avro.TaggedUnions()), &m)
			w.mustDecode(t, u, w.encode(t, u, b(2), avro.TaggedUnions()), &m)
			if !reflect.DeepEqual(m, b(2)) || len(kept) != 1 {
				t.Errorf("%s: a union of two records into a map target: %v, and the map it had is now %v; want map[b:2] and an untouched map[own:mine]", w.name, m, kept)
			}
		}
	})
	t.Run("struct-field-reuse", func(t *testing.T) {
		type R struct {
			N *int32 `avro:"n"`
			S string `avro:"s"`
		}
		s := avro.MustParse(`{"type":"record","name":"R","fields":[
			{"name":"n","type":["null","int"]},{"name":"s","type":"string"}]}`)
		w1, _ := s.AppendEncode(nil, map[string]any{"n": int32(5), "s": "one"})
		w2, _ := s.AppendEncode(nil, map[string]any{"n": nil, "s": "two"})
		var r R
		if _, err := s.Decode(w1, &r); err != nil {
			t.Fatalf("decode #1: %v", err)
		}
		if r.N == nil || *r.N != 5 {
			t.Fatalf("first decode: %+v", r)
		}
		if _, err := s.Decode(w2, &r); err != nil {
			t.Fatalf("decode #2: %v", err)
		}
		if r.N != nil || r.S != "two" {
			t.Fatalf("struct reuse stale: %+v ptr=%v", r, r.N)
		}
		if _, err := s.Decode(w1, &r); err != nil {
			t.Fatalf("decode #3: %v", err)
		}
		if r.N == nil || *r.N != 5 || r.S != "one" {
			t.Fatalf("struct re-reuse: %+v", r)
		}
		// A field of type any decodes into the map it has.
		h := avro.MustParse(`{"type":"record","name":"H","fields":[{"name":"f","type":{"type":"record","name":"P","fields":[{"name":"a","type":"long"}]}}]}`)
		for _, w := range reuseWires {
			stale := map[string]any{"stale": true}
			x := struct {
				F any `avro:"f"`
			}{stale}
			w.mustDecode(t, h, w.encode(t, h, map[string]any{"f": map[string]any{"a": int64(1)}}), &x)
			if !matEqual(x.F, map[string]any{"a": int64(1), "stale": true}) || reflect.ValueOf(x.F).UnsafePointer() != reflect.ValueOf(stale).UnsafePointer() {
				t.Errorf("%s: a field of type any with a map decoded to %#v, want the map it had, merged", w.name, x.F)
			}
		}
	})
}

type reuseEmptyInterface interface{}

type reuseArrayElemP struct {
	A int64 `avro:"a"`
}

type reuseMapValueP struct {
	A     int64 `avro:"a"`
	Extra int   `avro:"-"`
}

type reuseArrayElemFast struct {
	F []*reuseArrayElemP `avro:"f"`
}

// The embedded-pointer twin routes every field through the reflect slow path,
// since computeFieldOffset declines fields reached through an embedded
// pointer. So a value of this type decodes via the reflect array path, while a
// plain reuseArrayElemFast decodes via the unsafe struct fast path.
type reuseArrayElemReflect struct {
	*reuseArrayElemFast
}

// TestRegression_ArrayPointerElementReuseAcrossDecodePaths pins the documented
// pointer-reuse contract (matrix header: "pointers are reused"). Decoding a
// []*P struct field into a reused target must reuse the retained non-nil
// element pointers identically. That holds on the unsafe struct fast path and
// on the reflect path. The unsafe path batch-allocated backing only for nil
// slots and wrote through retained pointers. The reflect path unconditionally
// installed fresh backing. An aliased element from a prior decode was
// therefore updated in place on one arm and orphaned on the other.
func TestRegression_ArrayPointerElementReuseAcrossDecodePaths(t *testing.T) {
	const schema = `{"type":"record","name":"R","fields":[{"name":"f","type":{"type":"array","items":{"type":"record","name":"P","fields":[{"name":"a","type":"long"}]}}}]}`
	s := avro.MustParse(schema)
	w1, err := s.Encode(map[string]any{"f": []any{map[string]any{"a": int64(1)}}})
	if err != nil {
		t.Fatalf("encode w1: %v", err)
	}
	w2, err := s.Encode(map[string]any{"f": []any{map[string]any{"a": int64(2)}}})
	if err != nil {
		t.Fatalf("encode w2: %v", err)
	}

	// Unsafe struct fast path: a directly addressable struct target.
	var fast reuseArrayElemFast
	if _, err := s.Decode(w1, &fast); err != nil {
		t.Fatalf("fast decode w1: %v", err)
	}
	fastKeep := fast.F[0]
	if _, err := s.Decode(w2, &fast); err != nil {
		t.Fatalf("fast decode w2: %v", err)
	}

	// Reflect path: same logical target through the embedded-pointer twin.
	refl := reuseArrayElemReflect{reuseArrayElemFast: &reuseArrayElemFast{}}
	if _, err := s.Decode(w1, &refl); err != nil {
		t.Fatalf("reflect decode w1: %v", err)
	}
	reflKeep := refl.F[0]
	if _, err := s.Decode(w2, &refl); err != nil {
		t.Fatalf("reflect decode w2: %v", err)
	}

	if fastKeep.A != reflKeep.A {
		t.Fatalf("arm divergence: retained pointer reads %d (unsafe fast path) vs %d (reflect path)", fastKeep.A, reflKeep.A)
	}
	// Both paths reuse the slot, so the retained alias observes the second
	// decode's value.
	if fastKeep.A != 2 {
		t.Fatalf("retained pointer should observe the reused decode (want 2); got %d", fastKeep.A)
	}
}

type reuseNullUnionFast struct {
	F []*int64 `avro:"f"`
}

type reuseNullUnionReflect struct {
	*reuseNullUnionFast
}

// Sibling of the record-element case: null-union array elements ([]*int64 over
// array<["null","long"]>) flow through the same pointer-element branch. So the
// unsafe path (pointerCodec) and the reflect path must reuse retained element
// pointers identically.
func TestRegression_ArrayNullUnionPointerElementReuseAcrossDecodePaths(t *testing.T) {
	const schema = `{"type":"record","name":"R","fields":[{"name":"f","type":{"type":"array","items":["null","long"]}}]}`
	s := avro.MustParse(schema)
	one, two := int64(1), int64(2)
	w1, err := s.Encode(map[string]any{"f": []any{&one}})
	if err != nil {
		t.Fatalf("encode w1: %v", err)
	}
	w2, err := s.Encode(map[string]any{"f": []any{&two}})
	if err != nil {
		t.Fatalf("encode w2: %v", err)
	}

	var fast reuseNullUnionFast
	if _, err := s.Decode(w1, &fast); err != nil {
		t.Fatalf("fast decode w1: %v", err)
	}
	fastKeep := fast.F[0]
	if _, err := s.Decode(w2, &fast); err != nil {
		t.Fatalf("fast decode w2: %v", err)
	}

	refl := reuseNullUnionReflect{reuseNullUnionFast: &reuseNullUnionFast{}}
	if _, err := s.Decode(w1, &refl); err != nil {
		t.Fatalf("reflect decode w1: %v", err)
	}
	reflKeep := refl.F[0]
	if _, err := s.Decode(w2, &refl); err != nil {
		t.Fatalf("reflect decode w2: %v", err)
	}

	if fastKeep == nil || reflKeep == nil {
		t.Fatalf("retained element pointers must be non-nil (value branch): fast=%v reflect=%v", fastKeep, reflKeep)
	}
	if *fastKeep != *reflKeep {
		t.Fatalf("arm divergence: retained pointer reads %d (unsafe) vs %d (reflect)", *fastKeep, *reflKeep)
	}
	if *fastKeep != 2 {
		t.Fatalf("retained pointer should observe the reused decode (want 2); got %d", *fastKeep)
	}
}

// ---------- matrix_selfreadable_test.go ----------

// ---------------------------------------------------------------------------
// Generative self-readability net (the scale axis).
//
// The combinatorial matrix sweeps shape at small scale. Every DoS cap lives at
// large scale (maxZeroByteItems=1<<20, decimalScaleLimit=16384,
// errTooDeep=1000), so a small-value generator structurally never reaches one.
// That blind spot is where reader-side caps with no producer-side compliance
// hide: an encoder that emits wire its own decoder rejects.
//
// The invariant is calibration-free and the exact inverse of that bug. For
// every value, if Encode succeeds then Decode of that wire must also succeed,
// on both wires. A clean encode-time rejection is fine when both encoders
// return it. The forbidden outcomes are a wire the producer emits and the
// consumer refuses, and encoders that disagree. We drive each generator's
// degenerate shape across its cap boundary.
// ---------------------------------------------------------------------------

func TestMatrix_SelfReadableAtScale(t *testing.T) {
	t.Parallel()
	zeroByteItem := func(label string) (string, any) {
		switch label {
		case "null":
			return `"null"`, nil
		case "emptyrecord":
			return `{"type":"record","name":"E","fields":[]}`, map[string]any{}
		case "size0fixed":
			return `{"type":"fixed","name":"Z","size":0}`, []byte{}
		}
		panic(label)
	}

	type gen struct {
		label  string
		schema string
		value  func() any
	}
	var gens []gen

	// Zero-byte-item arrays across the maxZeroByteItems boundary, and past
	// the 4096 items in one array that once had a cap of its own.
	for _, item := range []string{"null", "emptyrecord", "size0fixed"} {
		itemSchema, itemVal := zeroByteItem(item)
		for _, n := range []int{4097, 1 << 20, 1<<20 + 1} {
			gens = append(gens, gen{
				label:  fmt.Sprintf("array<%s>×%d", item, n),
				schema: fmt.Sprintf(`{"type":"array","items":%s}`, itemSchema),
				value: func() any {
					a := make([]any, n)
					for i := range a {
						a[i] = itemVal
					}
					return a
				},
			})
		}
	}

	// Maps of zero-byte values across the same boundary. finding-1 claims
	// maps are immune because a key is ≥1 byte, and we prove that by sweep.
	for _, n := range []int{4096, 4097, 10000} {
		gens = append(gens, gen{
			label:  fmt.Sprintf("map<null>×%d", n),
			schema: `{"type":"map","values":"null"}`,
			value: func() any {
				m := make(map[string]any, n)
				for i := range n {
					m[fmt.Sprintf("k%d", i)] = nil
				}
				return m
			},
		})
	}

	// Large strings / bytes / fixed (single-value scale, not collection).
	for _, sz := range []int{1 << 20, 4 << 20} {
		gens = append(gens,
			gen{fmt.Sprintf("string@%d", sz), `"string"`, func() any { return strings.Repeat("x", sz) }},
			gen{fmt.Sprintf("bytes@%d", sz), `"bytes"`, func() any { return make([]byte, sz) }},
		)
	}

	// Decimal scale across decimalScaleLimit (16384): a *big.Rat whose
	// denominator forces a large scale.
	for _, scale := range []int{16383, 16384, 16385} {
		gens = append(gens, gen{
			label:  fmt.Sprintf("decimal@scale%d", scale),
			schema: fmt.Sprintf(`{"type":"bytes","logicalType":"decimal","precision":%d,"scale":%d}`, scale+2, scale),
			value: func() any {
				// 1 / 10^scale -> needs `scale` fractional digits.
				den := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)
				return new(big.Rat).SetFrac(big.NewInt(1), den)
			},
		})
	}

	// Deeply nested arrays around errTooDeep (1000).
	for _, depth := range []int{998, 1000, 1002} {
		schema := "\"long\""
		for range depth {
			schema = fmt.Sprintf(`{"type":"array","items":%s}`, schema)
		}
		d := depth
		gens = append(gens, gen{
			label:  fmt.Sprintf("nested-array@%d", depth),
			schema: schema,
			value: func() any {
				var v any = int64(1)
				for range d {
					v = []any{v}
				}
				return v
			},
		})
	}

	// check returns the encode error, which the callers that run both wires
	// compare.
	check := func(t *testing.T, label string, v any,
		enc func([]byte, any) ([]byte, error), dec func([]byte, any) error, wire string) error {
		data, encErr := enc(nil, v)
		if encErr != nil {
			return encErr
		}
		var sink any
		if decErr := dec(data, &sink); decErr != nil {
			t.Errorf("SELF-INCOMPATIBLE [%s wire]: %s — Encode produced %d bytes the decoder REJECTS: %v",
				wire, label, len(data), decErr)
		}
		return nil
	}
	// bothWires checks v on the binary and JSON wires, which must reject it
	// alike.
	bothWires := func(t *testing.T, label string, s *avro.Schema, v any) {
		binErr := check(t, label, v,
			func(b []byte, v any) ([]byte, error) { return s.AppendEncode(b, v) },
			func(b []byte, tgt any) error { _, e := s.Decode(b, tgt); return e }, "binary")
		jsonErr := check(t, label, v,
			func(b []byte, v any) ([]byte, error) { return s.AppendEncodeJSON(b, v) },
			func(b []byte, tgt any) error { return s.DecodeJSON(b, tgt) }, "json")
		if fmt.Sprint(binErr) != fmt.Sprint(jsonErr) {
			t.Errorf("%s: Encode error %v, EncodeJSON error %v", label, binErr, jsonErr)
		}
	}

	for _, g := range gens {
		t.Run(g.label, func(t *testing.T) {
			s, err := avro.Parse(g.schema)
			if err != nil {
				return // schema itself rejected at parse, fine
			}
			bothWires(t, g.label, s, g.value())
		})
	}

	// Decimal unscaled-length axis (maxDecimalUnscaledBytes = 32 KiB), the bound
	// orthogonal to the scale generator above.
	//
	// This axis has to sweep the carrier. The carrier decides whether any
	// upstream gate is reached at all, and the gates differ. A numeric carrier
	// on "decimal" is bounded by the declared precision, itself parse-capped,
	// so it cannot reach the length bound. One on "big-decimal" is bounded by
	// nothing, that logical having no precision attribute, and the opaque
	// []byte escape is bounded by neither. The fixed container is a third
	// route, padding to the schema's size whatever the value. A net driving
	// only *big.Rat on a bytes/decimal would conclude the bound was
	// unreachable.
	//
	// The single-object and OCF wires are here because they re-frame the same
	// encoder output. An escape that reaches them ships a file whose reader
	// cannot open it, strictly worse than a rejected call.
	const unscaledCap = 32 << 10
	rawOf := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = 0x01
		}
		return b
	}
	// The opaque carrier's payload must be the shape whose unscaled part is n
	// bytes. That shape differs per logical: on "decimal" the payload is the
	// unscaled value, while on "big-decimal" it is a framing that wraps it.
	// Handing big-decimal n raw bytes would test the framing grammar instead.
	// 0x01 reads as a zigzag -1 and dies on the length before the bound is ever
	// consulted. The cell would then red for a reason that has nothing to do
	// with this axis, and would never exercise it.
	bigDecFramingOf := func(n int) []byte {
		out := zigzagEncode64(int64(n))
		out = append(out, rawOf(n)...)
		return append(out, zigzagEncode64(0)...)
	}
	// ratOfLen returns a rational whose minimal two's-complement unscaled form
	// is exactly n bytes. 2^(8n-9) has bit length 8n-8, so its magnitude fills
	// n-1 bytes with the top bit set, and the sign byte makes it n.
	ratOfLen := func(n int) *big.Rat {
		return new(big.Rat).SetInt(new(big.Int).Lsh(big.NewInt(1), uint(8*n-9)))
	}

	type decCell struct {
		label  string
		schema string
		value  any
	}
	var decCells []decCell
	for _, n := range []int{unscaledCap - 1, unscaledCap, unscaledCap + 1} {
		bytesDec := `{"type":"bytes","logicalType":"decimal","precision":16384,"scale":0}`
		bigDec := `{"type":"bytes","logicalType":"big-decimal"}`
		fixedDec := fmt.Sprintf(`{"type":"fixed","name":"F","size":%d,"logicalType":"decimal","precision":16384,"scale":0}`, n)
		for _, c := range []struct {
			carrier string
			schema  string
			value   any
		}{
			{"rat", bytesDec, ratOfLen(n)},
			{"opaque", bytesDec, rawOf(n)},
			{"text", bytesDec, ratOfLen(n).RatString()},
			{"rat", bigDec, ratOfLen(n)},
			{"opaque", bigDec, bigDecFramingOf(n)},
			{"text", bigDec, ratOfLen(n).RatString()},
			{"rat", fixedDec, big.NewRat(5, 1)},
			{"opaque", fixedDec, rawOf(n)},
			{"text", fixedDec, "5"},
		} {
			logical := "decimal"
			if c.schema == bigDec {
				logical = "big-decimal"
			}
			container := "bytes"
			if c.schema == fixedDec {
				container = fmt.Sprintf("fixed%+d", n-unscaledCap)
			}
			base := fmt.Sprintf("%s/%s/%s@%+d", logical, container, c.carrier, n-unscaledCap)
			decCells = append(decCells, decCell{base, c.schema, c.value})
			// The same value delivered through an `any`-typed record field,
			// so we cross the record dispatch too and not just the top level.
			decCells = append(decCells, decCell{
				label:  base + "/in-record",
				schema: fmt.Sprintf(`{"type":"record","name":"R","fields":[{"name":"d","type":%s}]}`, c.schema),
				value:  map[string]any{"d": c.value},
			})
		}
	}
	for _, g := range decCells {
		t.Run("decimal-unscaled-length/"+g.label, func(t *testing.T) {
			s, err := avro.Parse(g.schema)
			if err != nil {
				return // schema itself rejected at parse, fine
			}
			bothWires(t, g.label, s, g.value)
			check(t, g.label, g.value,
				func(b []byte, v any) ([]byte, error) { return s.AppendSingleObject(b, v) },
				func(b []byte, tgt any) error { _, e := s.DecodeSingleObject(b, tgt); return e }, "single-object")
			checkOCF(t, g.label, s, g.value)
		})
	}

	// The default fill is a distinct emit route to the same bytes. It is also
	// the one route where the caller never chose a carrier: a bytes/fixed
	// default is []byte by construction. It is pre-encoded at parse, so its
	// verdict travels to encode rather than being raised where it is computed.
	// A schema whose default cannot be written must still parse, because a
	// reader that drops the field never writes it. Four fill routes reach it,
	// and they are not one path. There is an absent key in a map[string]any,
	// and an absent key in a typed map. Then an omitzero struct field through
	// reflect, and the same field through the compiled unsafe record path,
	// which copies the bytes at compile time.
	for _, n := range []int{unscaledCap - 1, unscaledCap, unscaledCap + 1} {
		for _, c := range []struct {
			label string
			inner string
		}{
			{"bytes/decimal", `{"type":"bytes","logicalType":"decimal","precision":16384,"scale":0}`},
			{"bytes/big-decimal", `{"type":"bytes","logicalType":"big-decimal"}`},
			{"fixed/decimal", fmt.Sprintf(`{"type":"fixed","name":"DF","size":%d,"logicalType":"decimal","precision":16384,"scale":0}`, n)},
		} {
			payload := rawOf(n)
			if c.label == "bytes/big-decimal" {
				payload = bigDecFramingOf(n)
			}
			schema := fmt.Sprintf(
				`{"type":"record","name":"R","fields":[{"name":"d","type":%s,"default":%s},{"name":"keep","type":"int"}]}`,
				c.inner, codepointLit(payload))
			label := fmt.Sprintf("default/%s@%+d", c.label, n-unscaledCap)
			t.Run("decimal-unscaled-length/"+label, func(t *testing.T) {
				s, err := avro.Parse(schema)
				if err != nil {
					t.Fatalf("a schema whose default cannot be WRITTEN must still PARSE: %v", err)
				}
				absent := map[string]any{"keep": int32(7)}
				bothWires(t, label, s, absent)
				check(t, label, absent,
					func(b []byte, v any) ([]byte, error) { return s.AppendSingleObject(b, v) },
					func(b []byte, tgt any) error { _, e := s.DecodeSingleObject(b, tgt); return e }, "single-object")
				checkOCF(t, label, s, absent)
				// omitzero, reflect and compiled-unsafe both: an addressable
				// struct pointer is what routes into the compiled path.
				if c.label != "fixed/decimal" {
					check(t, label+"/omitzero", &srOmitBytes{Keep: 7},
						func(b []byte, v any) ([]byte, error) { return s.AppendEncode(b, v) },
						func(b []byte, tgt any) error { _, e := s.Decode(b, tgt); return e }, "binary-omitzero")
				}
			})
		}
	}

	// Unsafe struct-field path. The generators above pass top-level []any /
	// map[string]any values, which route through the reflect encoders. A
	// zero-byte array that is an addressable struct field instead routes
	// through the encoders that compileSer returns. Each wrapper holds the same
	// zero-byte array element type as a typed slice field, swept across the
	// cap.
	for _, uc := range unsafeArrayCases() {
		for _, n := range []int{4097, 1 << 20, 1<<20 + 1} {
			t.Run(fmt.Sprintf("unsafe-field/%s×%d", uc.label, n), func(t *testing.T) {
				s := avro.MustParse(uc.schema)
				ptr := uc.value(n) // &struct{ A []ElemT }{...}, addressable -> unsafe path
				check(t, fmt.Sprintf("unsafe-field/%s×%d", uc.label, n), ptr,
					func(b []byte, v any) ([]byte, error) { return s.AppendEncode(b, v) },
					func(b []byte, tgt any) error { _, e := s.Decode(b, tgt); return e }, "binary")
			})
		}
	}
}

// checkOCF is the container-wire arm of the self-readability invariant. A
// value the OCF writer accepts must be one the OCF reader can read back. It is
// a separate closure because the container re-frames encoder output rather
// than being another (encode, decode) pair. A wire an encoder emits and a
// reader refuses becomes a file on disk here.
func checkOCF(t *testing.T, label string, s *avro.Schema, v any) {
	t.Helper()
	var buf bytes.Buffer
	w, err := ocf.NewWriter(&buf, s)
	if err != nil {
		return // writer construction rejected, acceptable
	}
	if err := w.Encode(v); err != nil {
		return // encode-time rejection is always acceptable
	}
	if err := w.Close(); err != nil {
		return
	}
	size := buf.Len()
	r, err := ocf.NewReader(&buf)
	if err != nil {
		t.Errorf("SELF-INCOMPATIBLE [ocf wire]: %s — the writer produced a %d-byte file NewReader REJECTS: %v",
			label, size, err)
		return
	}
	defer r.Close()
	var sink any
	if err := r.Decode(&sink); err != nil {
		t.Errorf("SELF-INCOMPATIBLE [ocf wire]: %s — the writer produced a %d-byte file the reader REJECTS: %v",
			label, size, err)
	}
}

// srOmitBytes routes a zero-valued defaulted field through the omitzero arm.
// It passes an addressable struct pointer, so the compiled unsafe record path
// is the one that fills the default.
type srOmitBytes struct {
	D    []byte `avro:"d,omitzero"`
	Keep int32  `avro:"keep"`
}

// codepointLit renders bytes as an Avro-JSON codepoint default literal using
// \u escapes, so the source carries no raw control bytes.
func codepointLit(b []byte) string {
	var sb strings.Builder
	sb.Grow(len(b)*6 + 2)
	sb.WriteByte('"')
	for _, c := range b {
		fmt.Fprintf(&sb, "\\u%04x", c)
	}
	sb.WriteByte('"')
	return sb.String()
}

// srEmptyRec maps to an empty record. The typed slices below force the unsafe
// array encoders; a []any would stay on the reflect path.
type srEmptyRec struct{}

func unsafeArrayCases() []struct {
	label  string
	schema string
	value  func(n int) any
} {
	const recField = `{"type":"record","name":"H","fields":[{"name":"a","type":{"type":"array","items":{"type":"record","name":"E","fields":[]}}}]}`
	const fixedField = `{"type":"record","name":"H","fields":[{"name":"a","type":{"type":"array","items":{"type":"fixed","name":"Z","size":0}}}]}`
	return []struct {
		label  string
		schema string
		value  func(n int) any
	}{
		{"slice-empty-record", recField, func(n int) any {
			return &struct {
				A []srEmptyRec `avro:"a"`
			}{A: make([]srEmptyRec, n)}
		}},
		{"slice-ptr-empty-record", recField, func(n int) any {
			a := make([]*srEmptyRec, n)
			for i := range a {
				a[i] = &srEmptyRec{}
			}
			return &struct {
				A []*srEmptyRec `avro:"a"`
			}{A: a}
		}},
		{"slice-size0-fixed", fixedField, func(n int) any {
			return &struct {
				A [][0]byte `avro:"a"`
			}{A: make([][0]byte, n)}
		}},
	}
}

// ---------- matrix_textinterface_test.go ----------

// ---------------------------------------------------------------------------
// Generative text-interface precedence net.
//
// Documented policy: a string-kind Go type implementing a text method
// encodes/decodes through that method, NOT its raw string value. That holds
// uniformly across binary and JSON, scalar and container, addressable and not.
// The combinatorial matrix carries a text type with an identity MarshalText.
// So "text method used" produces the same bytes as "raw string", and the
// matrix cannot distinguish them. Neutering the precedence was caught only by
// hand-written pins using a transforming method.
//
// This net uses transforming text methods (a "T:" / "A:" marker prefix), so
// the wire is observably different. We sweep the precedence across value and
// pointer receivers, the positions in textPositions, and both wires. The
// discriminators: decoding the wire as a plain string must show the marshaled
// form, and decoding into the text type must round-trip through UnmarshalText.
// ---------------------------------------------------------------------------

// markerMarshal is a string-kind type whose MarshalText transforms (prefixes
// "T:"), so its Avro-string wire differs from its raw string value.
type markerMarshal string

func (m markerMarshal) MarshalText() ([]byte, error) { return []byte("T:" + string(m)), nil }
func (m *markerMarshal) UnmarshalText(b []byte) error {
	*m = markerMarshal(strings.TrimPrefix(string(b), "T:"))
	return nil
}

// markerAppend exercises the TextAppender path (textOutFor prefers AppendText
// over MarshalText for the alloc-free inline write; ser.go:986).
type markerAppend string

func (m markerAppend) AppendText(b []byte) ([]byte, error) {
	return append(append(b, "A:"...), m...), nil
}
func (m *markerAppend) UnmarshalText(b []byte) error {
	*m = markerAppend(bytes.TrimPrefix(b, []byte("A:")))
	return nil
}

// markerMarshalPtr and markerAppendPtr have their text-out method on the
// pointer receiver. A value in an interface, a map, or a struct passed by
// value is not addressable, so these catch an encoder that calls the method
// only where it can take the value's address.
type markerMarshalPtr string

func (m *markerMarshalPtr) MarshalText() ([]byte, error) { return []byte("T:" + string(*m)), nil }
func (m *markerMarshalPtr) UnmarshalText(b []byte) error {
	*m = markerMarshalPtr(strings.TrimPrefix(string(b), "T:"))
	return nil
}

type markerAppendPtr string

func (m *markerAppendPtr) AppendText(b []byte) ([]byte, error) {
	return append(append(b, "A:"...), *m...), nil
}
func (m *markerAppendPtr) UnmarshalText(b []byte) error {
	*m = markerAppendPtr(bytes.TrimPrefix(b, []byte("A:")))
	return nil
}

// textOneField returns the struct type with one field F of type t, tagged f.
func textOneField(t reflect.Type) reflect.Type {
	return reflect.StructOf([]reflect.StructField{{Name: "F", Type: t, Tag: `avro:"f"`}})
}

// textPositions wrap a leaf value into a composed value at a position, with a
// matching "string"-schema composition. Each also gives a way to (a) build a
// plain-string decode target tree and (b) read the leaf string out of it.
var textPositions = []struct {
	label   string
	schema  string
	wrap    func(leaf any) any
	plainT  func() any // ptr to a tree with string leaves
	leafOf  func(decoded any) string
	typedT  func(t reflect.Type) reflect.Value
	leafTyp func(decoded reflect.Value) reflect.Value
}{
	{"top", `"string"`,
		func(leaf any) any { return leaf },
		func() any { return new(string) },
		func(d any) string { return *(d.(*string)) },
		func(t reflect.Type) reflect.Value { return reflect.New(t) },
		func(d reflect.Value) reflect.Value { return d.Elem() }},
	{"field", `{"type":"record","name":"TIR","fields":[{"name":"f","type":"string"}]}`,
		func(leaf any) any { return map[string]any{"f": leaf} },
		func() any { return &map[string]string{} },
		func(d any) string { return (*(d.(*map[string]string)))["f"] },
		func(t reflect.Type) reflect.Value {
			st := reflect.StructOf([]reflect.StructField{{Name: "F", Type: t, Tag: `avro:"f"`}})
			return reflect.New(st)
		},
		func(d reflect.Value) reflect.Value { return d.Elem().Field(0) }},
	{"array-item", `{"type":"array","items":"string"}`,
		func(leaf any) any { return []any{leaf} },
		func() any { return &[]string{} },
		func(d any) string { return (*(d.(*[]string)))[0] },
		func(t reflect.Type) reflect.Value { return reflect.New(reflect.SliceOf(t)) },
		func(d reflect.Value) reflect.Value { return d.Elem().Index(0) }},
	{"map-value", `{"type":"map","values":"string"}`,
		func(leaf any) any { return map[string]any{"k": leaf} },
		func() any { return &map[string]string{} },
		func(d any) string { return (*(d.(*map[string]string)))["k"] },
		func(t reflect.Type) reflect.Value {
			return reflect.New(reflect.MapOf(reflect.TypeFor[string](), t))
		},
		func(d reflect.Value) reflect.Value {
			return d.Elem().MapIndex(reflect.ValueOf("k"))
		}},
	// The positions below put the leaf in a typed container, or behind a
	// pointer, so each one reaches the leaf as an addressable value or not
	// through a different encoder path.
	{"top-pointer", `"string"`,
		func(leaf any) any {
			p := reflect.New(reflect.TypeOf(leaf))
			p.Elem().Set(reflect.ValueOf(leaf))
			return p.Interface()
		},
		func() any { return new(string) },
		func(d any) string { return *(d.(*string)) },
		func(t reflect.Type) reflect.Value { return reflect.New(t) },
		func(d reflect.Value) reflect.Value { return d.Elem() }},
	{"field-by-value", `{"type":"record","name":"TIR","fields":[{"name":"f","type":"string"}]}`,
		func(leaf any) any {
			v := reflect.New(textOneField(reflect.TypeOf(leaf))).Elem()
			v.Field(0).Set(reflect.ValueOf(leaf))
			return v.Interface()
		},
		func() any { return &map[string]string{} },
		func(d any) string { return (*(d.(*map[string]string)))["f"] },
		func(t reflect.Type) reflect.Value { return reflect.New(textOneField(t)) },
		func(d reflect.Value) reflect.Value { return d.Elem().Field(0) }},
	{"record-from-map", `{"type":"record","name":"TIR","fields":[{"name":"f","type":"string"}]}`,
		func(leaf any) any { return map[string]any{"f": leaf} },
		func() any { return &map[string]string{} },
		func(d any) string { return (*(d.(*map[string]string)))["f"] },
		func(t reflect.Type) reflect.Value { return reflect.New(textOneField(t)) },
		func(d reflect.Value) reflect.Value { return d.Elem().Field(0) }},
	{"record-from-typed-map", `{"type":"record","name":"TIR","fields":[{"name":"f","type":"string"}]}`,
		func(leaf any) any {
			m := reflect.MakeMap(reflect.MapOf(reflect.TypeFor[string](), reflect.TypeOf(leaf)))
			m.SetMapIndex(reflect.ValueOf("f"), reflect.ValueOf(leaf))
			return m.Interface()
		},
		func() any { return &map[string]string{} },
		func(d any) string { return (*(d.(*map[string]string)))["f"] },
		func(t reflect.Type) reflect.Value { return reflect.New(textOneField(t)) },
		func(d reflect.Value) reflect.Value { return d.Elem().Field(0) }},
	{"typed-map-value", `{"type":"map","values":"string"}`,
		func(leaf any) any {
			m := reflect.MakeMap(reflect.MapOf(reflect.TypeFor[string](), reflect.TypeOf(leaf)))
			m.SetMapIndex(reflect.ValueOf("k"), reflect.ValueOf(leaf))
			return m.Interface()
		},
		func() any { return &map[string]string{} },
		func(d any) string { return (*(d.(*map[string]string)))["k"] },
		func(t reflect.Type) reflect.Value {
			return reflect.New(reflect.MapOf(reflect.TypeFor[string](), t))
		},
		func(d reflect.Value) reflect.Value {
			return d.Elem().MapIndex(reflect.ValueOf("k"))
		}},
	{"typed-slice-item", `{"type":"array","items":"string"}`,
		func(leaf any) any {
			s := reflect.MakeSlice(reflect.SliceOf(reflect.TypeOf(leaf)), 1, 1)
			s.Index(0).Set(reflect.ValueOf(leaf))
			return s.Interface()
		},
		func() any { return &[]string{} },
		func(d any) string { return (*(d.(*[]string)))[0] },
		func(t reflect.Type) reflect.Value { return reflect.New(reflect.SliceOf(t)) },
		func(d reflect.Value) reflect.Value { return d.Elem().Index(0) }},
	{"array-by-value-item", `{"type":"array","items":"string"}`,
		func(leaf any) any {
			a := reflect.New(reflect.ArrayOf(1, reflect.TypeOf(leaf))).Elem()
			a.Index(0).Set(reflect.ValueOf(leaf))
			return a.Interface()
		},
		func() any { return &[]string{} },
		func(d any) string { return (*(d.(*[]string)))[0] },
		func(t reflect.Type) reflect.Value { return reflect.New(reflect.SliceOf(t)) },
		func(d reflect.Value) reflect.Value { return d.Elem().Index(0) }},
	{"enum", `{"type":"enum","name":"TIE","symbols":["hello","T:hello","A:hello"]}`,
		func(leaf any) any { return leaf },
		func() any { return new(string) },
		func(d any) string { return *(d.(*string)) },
		func(t reflect.Type) reflect.Value { return reflect.New(t) },
		func(d reflect.Value) reflect.Value { return d.Elem() }},
}

func TestMatrix_TextInterfacePrecedence(t *testing.T) {
	cases := []struct {
		label  string
		typ    reflect.Type
		value  func() any // a value of typ holding "hello"
		marked string     // the marshaled wire form of "hello"
		raw    string     // the raw string value
	}{
		{"MarshalText", reflect.TypeFor[markerMarshal](),
			func() any { return markerMarshal("hello") }, "T:hello", "hello"},
		{"AppendText", reflect.TypeFor[markerAppend](),
			func() any { return markerAppend("hello") }, "A:hello", "hello"},
		{"pointer-MarshalText", reflect.TypeFor[markerMarshalPtr](),
			func() any { return markerMarshalPtr("hello") }, "T:hello", "hello"},
		{"pointer-AppendText", reflect.TypeFor[markerAppendPtr](),
			func() any { return markerAppendPtr("hello") }, "A:hello", "hello"},
	}

	for _, c := range cases {
		for _, pos := range textPositions {
			t.Run(c.label+"/"+pos.label, func(t *testing.T) {
				// Lax names admit the enum's marked symbols, such as "T:hello".
				s := avro.MustParse(pos.schema, avro.WithLaxNames(nil))

				// Build the source value at this position. For struct-field,
				// pass a pointer so the addressable unsafe encode path is hit.
				var src any
				if pos.label == "field" {
					st := reflect.StructOf([]reflect.StructField{{Name: "F", Type: c.typ, Tag: `avro:"f"`}})
					p := reflect.New(st)
					p.Elem().Field(0).Set(reflect.ValueOf(c.value()))
					src = p.Interface()
				} else {
					src = pos.wrap(c.value())
				}

				for _, enc := range []struct {
					name   string
					encode func(any) ([]byte, error)
					decode func([]byte, any) error
				}{
					{"binary",
						func(v any) ([]byte, error) { return s.AppendEncode(nil, v) },
						func(b []byte, tgt any) error { _, err := s.Decode(b, tgt); return err }},
					{"json",
						func(v any) ([]byte, error) { return s.AppendEncodeJSON(nil, v) },
						func(b []byte, tgt any) error { return s.DecodeJSON(b, tgt) }},
				} {
					wire, err := enc.encode(src)
					if err != nil {
						t.Fatalf("%s encode: %v", enc.name, err)
					}
					// Discriminator 1: decode the wire as plain strings. The
					// leaf must be the marshaled form, proving the text
					// method ran on encode, not the raw string fast path.
					pt := pos.plainT()
					if err := enc.decode(wire, pt); err != nil {
						t.Fatalf("%s plain decode: %v", enc.name, err)
					}
					if got := pos.leafOf(pt); got != c.marked {
						t.Fatalf("%s: text method BYPASSED on encode — wire leaf %q, want marshaled %q (raw would be %q)",
							enc.name, got, c.marked, c.raw)
					}
					// Discriminator 2: decode into the text type, which must
					// round-trip through UnmarshalText back to the raw value.
					tt := pos.typedT(c.typ)
					if err := enc.decode(wire, tt.Interface()); err != nil {
						t.Fatalf("%s typed decode: %v", enc.name, err)
					}
					if got := pos.leafTyp(tt).String(); got != c.raw {
						t.Fatalf("%s: UnmarshalText not applied on decode — got %q, want %q", enc.name, got, c.raw)
					}
				}
			})
		}
	}
}

// The [16]byte uuid "trusts raw bytes" exception: a [16]byte-shaped Go type
// carrying a uuid logical type uses its raw bytes, NOT a text method. That
// holds on both wires. The 16 bytes are the UUID, and consulting MarshalText
// would let a non-canonical text method diverge binary from JSON. A
// transforming text method on the array type must therefore be ignored.
type markerUUID [16]byte

func (m markerUUID) MarshalText() ([]byte, error) { return []byte("IGNORED"), nil }

// TestMatrix_UUIDByteArrayTrustsRawBytes crosses the uuid logical's carrier
// with the Go spelling of the value. The carrier axis previously had one
// value, a size-16 fixed. The two carriers do not share an encoder. A fixed
// uuid rides as opaque bytes on both wires while a string uuid is text, and
// the JSON string encoder holds its own [16]byte-to-canonical-text conversion
// the fixed carrier never reaches.
//
// The invariant is source-independence. Within one carrier and one wire, a
// [16]byte and the canonical hex-dash string naming the same UUID must encode
// to the same bytes. That agreement is the oracle, not a spelled-out
// expectation. markerUUID carries a MarshalText returning "IGNORED". So we
// catch a carrier that reached for the text interface instead of the raw
// bytes, rather than merely producing something plausible.
func TestMatrix_UUIDByteArrayTrustsRawBytes(t *testing.T) {
	const canonical = "550e8400-e29b-41d4-a716-446655440000"
	raw := [16]byte{0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00}
	marker := markerUUID(raw)

	carriers := []struct {
		name   string
		schema string
		// jsonIsText records whether this carrier's JSON form is the
		// canonical hex-dash text. A fixed uuid is opaque bytes on the
		// JSON wire too, so only the string carrier is text there.
		jsonIsText bool
	}{
		{"fixed16", `{"type":"fixed","name":"TUU","size":16,"logicalType":"uuid"}`, false},
		{"string", `{"type":"string","logicalType":"uuid"}`, true},
	}
	sources := []struct {
		name string
		v    any
	}{
		{"array", raw},
		{"named-array-with-marshaltext", marker},
		{"canonical-string", canonical},
	}

	// Liveness floor: every carrier must have been compared on every wire,
	// or a carrier that started erroring would leave its encoder unasserted.
	compared := 0

	for _, c := range carriers {
		s := avro.MustParse(c.schema)
		for _, wire := range []struct {
			name   string
			encode func(any) ([]byte, error)
		}{
			{"binary", func(x any) ([]byte, error) { return s.AppendEncode(nil, x) }},
			{"json", func(x any) ([]byte, error) { return s.AppendEncodeJSON(nil, x) }},
		} {
			t.Run(c.name+"/"+wire.name, func(t *testing.T) {
				var want []byte
				for i, src := range sources {
					got, err := wire.encode(src.v)
					if err != nil {
						t.Fatalf("%s encode: %v", src.name, err)
					}
					if bytes.Contains(got, []byte("IGNORED")) {
						t.Fatalf("%s used MarshalText instead of trusting the raw bytes: %x", src.name, got)
					}
					if i == 0 {
						want = got
						continue
					}
					if !bytes.Equal(got, want) {
						t.Fatalf("%s encodes differently from the plain [16]byte:\n got  %s\n want %s", src.name, got, want)
					}
				}
				if c.jsonIsText && wire.name == "json" {
					if string(want) != `"`+canonical+`"` {
						t.Fatalf("string-carrier JSON is not the canonical text: %s", want)
					}
				}
				// The raw bytes survive a round trip on this carrier.
				bin, err := s.AppendEncode(nil, raw)
				if err != nil {
					t.Fatalf("binary encode for round trip: %v", err)
				}
				var out markerUUID
				avrotest.MustDecode(t, s, bin, &out)
				if [16]byte(out) != raw {
					t.Fatalf("uuid bytes not preserved: %x vs %x", out, raw)
				}
				compared++
			})
		}
	}
	if want := len(carriers) * 2; compared != want {
		t.Errorf("%d of %d carrier/wire pairs were compared; a carrier stopped encoding", compared, want)
	}
}

// ---------- matrix_typed_test.go ----------

// ---------------------------------------------------------------------------
// Typed-struct matrix: every fragment kind as a struct field (the unsafe
// fast path on addressable targets), in single-field, surrounded, pointered,
// and container positions. The struct types are assembled at runtime with
// reflect.StructOf. The invariant is that the typed paths agree byte-for-byte
// with the generic path on both wire formats, addressable or not.
// ---------------------------------------------------------------------------

type typedFrag struct {
	label   string
	schema  string // field schema
	goType  reflect.Type
	value   any // assignable to goType
	generic any // the map[string]any-form equivalent for the generic path
}

func typedFrags() []typedFrag {
	rat := big.NewRat(123, 4)
	ts := time.Date(2024, 6, 1, 12, 34, 56, 789000000, time.UTC)
	// 2024-01-01 where it is, and 2024-01-02 in UTC.
	west := time.Date(2024, 1, 1, 23, 30, 0, 0, time.FixedZone("UTC-7", -7*3600))
	return []typedFrag{
		{"boolean", `"boolean"`, reflect.TypeOf(true), true, true},
		{"int", `"int"`, reflect.TypeOf(int32(0)), int32(-5), int32(-5)},
		{"int-as-int16", `"int"`, reflect.TypeOf(int16(0)), int16(300), int32(300)},
		{"long", `"long"`, reflect.TypeOf(int64(0)), int64(1 << 40), int64(1 << 40)},
		{"long-as-uint32", `"long"`, reflect.TypeOf(uint32(0)), uint32(4000000000), int64(4000000000)},
		{"float", `"float"`, reflect.TypeOf(float32(0)), float32(2.5), float32(2.5)},
		{"double", `"double"`, reflect.TypeOf(float64(0)), 6.25, 6.25},
		{"string", `"string"`, reflect.TypeOf(""), "typ", "typ"},
		{"bytes", `"bytes"`, reflect.TypeOf([]byte(nil)), []byte{9, 8}, []byte{9, 8}},
		{"bytes-empty", `"bytes"`, reflect.TypeOf([]byte(nil)), []byte{}, []byte{}},
		{"enum", `{"type":"enum","name":"TYE","symbols":["A","B"]}`, reflect.TypeOf(""), "B", "B"},
		{"fixed2", `{"type":"fixed","name":"TYF","size":2}`, reflect.TypeOf([2]byte{}), [2]byte{1, 2}, []byte{1, 2}},
		{"fixed0", `{"type":"fixed","name":"TYF0","size":0}`, reflect.TypeOf([0]byte{}), [0]byte{}, []byte{}},
		{"uuid-fixed16", `{"type":"fixed","name":"TYU","size":16,"logicalType":"uuid"}`,
			reflect.TypeOf([16]byte{}), [16]byte{0x6b, 0xa7, 0xb8, 0x10, 0x9d, 0xad, 0x11, 0xd1, 0x80, 0xb4, 0x00, 0xc0, 0x4f, 0xd4, 0x30, 0xc8},
			"6ba7b810-9dad-11d1-80b4-00c04fd430c8"},
		{"date", `{"type":"int","logicalType":"date"}`, reflect.TypeOf(time.Time{}),
			time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"time-millis", `{"type":"int","logicalType":"time-millis"}`, reflect.TypeOf(time.Duration(0)),
			3 * time.Hour, 3 * time.Hour},
		{"timestamp-millis", `{"type":"long","logicalType":"timestamp-millis"}`, reflect.TypeOf(time.Time{}), ts, ts},
		{"date-west-of-utc", `{"type":"int","logicalType":"date"}`, reflect.TypeOf(time.Time{}), west, west},
		{"timestamp-millis-west-of-utc", `{"type":"long","logicalType":"timestamp-millis"}`, reflect.TypeOf(time.Time{}), west, west},
		{"decimal", `{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}`,
			reflect.TypeOf(&big.Rat{}), rat, rat},
		{"duration", `{"type":"fixed","name":"TYD","size":12,"logicalType":"duration"}`,
			reflect.TypeOf(avro.Duration{}), avro.Duration{Months: 3, Days: 1, Milliseconds: 9}, avro.Duration{Months: 3, Days: 1, Milliseconds: 9}},
		{"array-int", `{"type":"array","items":"int"}`, reflect.TypeOf([]int32(nil)), []int32{4, 5}, []any{int32(4), int32(5)}},
		{"map-long", `{"type":"map","values":"long"}`, reflect.TypeOf(map[string]int64(nil)),
			map[string]int64{"k": 11}, map[string]any{"k": int64(11)}},
		{"nullunion-ptr", `["null","int"]`, reflect.TypeOf((*int32)(nil)),
			func() *int32 { v := int32(8); return &v }(), int32(8)},
		{"nullunion-ptr-nil", `["null","int"]`, reflect.TypeOf((*int32)(nil)), (*int32)(nil), nil},
		{"nullsecond-ptr", `["int","null"]`, reflect.TypeOf((*int32)(nil)),
			func() *int32 { v := int32(9); return &v }(), int32(9)},
		{"nested-record", `{"type":"record","name":"TYN","fields":[{"name":"i","type":"int"}]}`,
			reflect.TypeOf(struct {
				I int32 `avro:"i"`
			}{}),
			struct {
				I int32 `avro:"i"`
			}{I: 3},
			map[string]any{"i": int32(3)}},
	}
}

// typedPositions wrap a (fieldSchema, goType) into a struct schema + type.
type typedPosition struct {
	label  string
	schema func(fieldSchema string) string
	build  func(ft reflect.Type) reflect.Type
	set    func(target reflect.Value, fv reflect.Value) // place value into struct
	wrapG  func(g any) any                              // generic-form wrapper
}

func typedPositions() []typedPosition {
	return []typedPosition{
		{"solo",
			func(fs string) string {
				return fmt.Sprintf(`{"type":"record","name":"S","fields":[{"name":"f","type":%s}]}`, fs)
			},
			func(ft reflect.Type) reflect.Type {
				return reflect.StructOf([]reflect.StructField{
					{Name: "F", Type: ft, Tag: `avro:"f"`},
				})
			},
			func(target, fv reflect.Value) { target.Field(0).Set(fv) },
			func(g any) any { return map[string]any{"f": g} }},
		{"surrounded",
			func(fs string) string {
				return fmt.Sprintf(`{"type":"record","name":"S","fields":[{"name":"a","type":"long"},{"name":"f","type":%s},{"name":"z","type":"string"}]}`, fs)
			},
			func(ft reflect.Type) reflect.Type {
				return reflect.StructOf([]reflect.StructField{
					{Name: "A", Type: reflect.TypeOf(int64(0)), Tag: `avro:"a"`},
					{Name: "F", Type: ft, Tag: `avro:"f"`},
					{Name: "Z", Type: reflect.TypeOf(""), Tag: `avro:"z"`},
				})
			},
			func(target, fv reflect.Value) {
				target.Field(0).SetInt(42)
				target.Field(1).Set(fv)
				target.Field(2).SetString("zz")
			},
			func(g any) any { return map[string]any{"a": int64(42), "f": g, "z": "zz"} }},
		{"pointered-field",
			func(fs string) string {
				return fmt.Sprintf(`{"type":"record","name":"S","fields":[{"name":"f","type":%s}]}`, fs)
			},
			func(ft reflect.Type) reflect.Type {
				return reflect.StructOf([]reflect.StructField{
					{Name: "F", Type: reflect.PointerTo(ft), Tag: `avro:"f"`},
				})
			},
			func(target, fv reflect.Value) {
				p := reflect.New(fv.Type())
				p.Elem().Set(fv)
				target.Field(0).Set(p)
			},
			func(g any) any { return map[string]any{"f": g} }},
		{"slice-of-struct",
			func(fs string) string {
				return fmt.Sprintf(`{"type":"array","items":{"type":"record","name":"S","fields":[{"name":"f","type":%s}]}}`, fs)
			},
			func(ft reflect.Type) reflect.Type {
				return reflect.SliceOf(reflect.StructOf([]reflect.StructField{
					{Name: "F", Type: ft, Tag: `avro:"f"`},
				}))
			},
			func(target, fv reflect.Value) {
				elem := reflect.New(target.Type().Elem()).Elem()
				elem.Field(0).Set(fv)
				target.Set(reflect.Append(target.Slice(0, 0), elem, elem))
			},
			func(g any) any {
				return []any{map[string]any{"f": g}, map[string]any{"f": g}}
			}},
	}
}

func TestMatrix_TypedStructFields(t *testing.T) {
	for _, fr := range typedFrags() {
		for _, pos := range typedPositions() {
			// Pointer-to-pointer fields for union-pointer fragments
			// are a **T shape. That is valid, since the pointered
			// position re-wraps unions: ["null","int"] as **int32 is
			// fine, so keep it.
			t.Run(fr.label+"/"+pos.label, func(t *testing.T) {
				schema := pos.schema(fr.schema)
				s, err := avro.Parse(schema)
				if err != nil {
					t.Fatalf("Parse: %v\nschema: %s", err, schema)
				}
				st := pos.build(fr.goType)
				targetP := reflect.New(st) // addressable
				if pos.label == "slice-of-struct" {
					targetP.Elem().Set(reflect.MakeSlice(st, 0, 2))
				}
				pos.set(targetP.Elem(), reflect.ValueOf(fr.value))

				// Encode both addressable (pointer) and
				// non-addressable (value).
				wPtr, err := s.AppendEncode(nil, targetP.Interface())
				if err != nil {
					t.Fatalf("typed encode (ptr): %v", err)
				}
				wVal, err := s.AppendEncode(nil, targetP.Elem().Interface())
				if err != nil {
					t.Fatalf("typed encode (val): %v", err)
				}
				if !bytes.Equal(wPtr, wVal) {
					t.Fatalf("addressable vs non-addressable differ:\n p=%x\n v=%x", wPtr, wVal)
				}
				// Generic path must produce the same wire.
				wGen, err := s.AppendEncode(nil, pos.wrapG(fr.generic))
				if err != nil {
					t.Fatalf("generic encode: %v", err)
				}
				if !bytes.Equal(wGen, wPtr) {
					t.Fatalf("typed vs generic wire differ:\n t=%x\n g=%x\nschema: %s", wPtr, wGen, schema)
				}
				// Typed decode lands the same value; re-encode is stable.
				back := reflect.New(st)
				if pos.label == "slice-of-struct" {
					back.Elem().Set(reflect.MakeSlice(st, 0, 2))
				}
				if _, err := s.Decode(wPtr, back.Interface()); err != nil {
					t.Fatalf("typed decode: %v", err)
				}
				wBack, err := s.AppendEncode(nil, back.Interface())
				if err != nil || !bytes.Equal(wBack, wPtr) {
					t.Fatalf("typed decode→re-encode differs: err=%v\n w=%x\n b=%x", err, wPtr, wBack)
				}
				// JSON twins.
				jTyped, err := s.AppendEncodeJSON(nil, targetP.Interface())
				if err != nil {
					t.Fatalf("typed encodeJSON: %v", err)
				}
				jGen, err := s.AppendEncodeJSON(nil, pos.wrapG(fr.generic))
				if err != nil || !bytes.Equal(jTyped, jGen) {
					t.Fatalf("typed vs generic JSON differ: err=%v\n t=%s\n g=%s", err, jTyped, jGen)
				}
				jBack := reflect.New(st)
				if pos.label == "slice-of-struct" {
					jBack.Elem().Set(reflect.MakeSlice(st, 0, 2))
				}
				if err := s.DecodeJSON(jTyped, jBack.Interface()); err != nil {
					t.Fatalf("typed decodeJSON: %v", err)
				}
				if j, b := paritySnap(jBack), paritySnap(back); j != b {
					t.Fatalf("typed DecodeJSON differs from Decode:\n json=%s\n  bin=%s", j, b)
				}
			})
		}
	}
}

// Here we sweep promotion across every level-1 composition context, with the
// writer's inner type int and the reader's long, decoded through the resolving
// schema. The promoted tree must re-encode cleanly against the reader.
func TestMatrix_PromotionInEveryContext(t *testing.T) {
	for _, cx := range matCtxs() {
		if cx.skip != nil && cx.skip("int") {
			continue
		}
		t.Run(cx.label, func(t *testing.T) {
			uw, ur := &uniq{}, &uniq{}
			wSchema := cx.schema(`"int"`, "int", uw)
			rSchema := cx.schema(`"long"`, "long", ur)
			w := avro.MustParse(wSchema)
			r := avro.MustParse(rSchema)
			res, err := avro.Resolve(w, r)
			if err != nil {
				t.Fatalf("Resolve: %v\nw: %s\nr: %s", err, wSchema, rSchema)
			}
			vin := cx.wrap(int32(-77))
			wire, err := w.AppendEncode(nil, vin)
			if err != nil {
				t.Fatalf("writer encode: %v", err)
			}
			var got any
			if _, err := res.Decode(wire, &got); err != nil {
				t.Fatalf("resolved decode: %v\nw: %s\nr: %s", err, wSchema, rSchema)
			}
			// The promoted value re-encodes against the reader, and
			// equals the reader's own encoding of the promoted input.
			wantWire, err := r.AppendEncode(nil, cx.wrap(int64(-77)))
			if err != nil {
				t.Fatalf("reader encode: %v", err)
			}
			gotWire, err := r.AppendEncode(nil, got)
			if err != nil {
				t.Fatalf("re-encode promoted: %v\ngot: %#v", err, got)
			}
			if !bytes.Equal(gotWire, wantWire) {
				t.Fatalf("promoted value wire differs:\n got=%x\nwant=%x\ngot value: %#v", gotWire, wantWire, got)
			}
		})
	}
}

// textWrap is a string-kind type with text methods, and the documented
// precedence says these win over the raw-string fast path uniformly.
type textWrap string

func (w textWrap) MarshalText() ([]byte, error)  { return []byte(w), nil }
func (w *textWrap) UnmarshalText(b []byte) error { *w = textWrap(b); return nil }

// typedExtraFrags are target types with their own documented contracts:
// json.Number numeric carriers (raw wire content, logical formatting bypassed)
// and TextMarshaler string-kind types.
func typedExtraFrags() []typedFrag {
	return []typedFrag{
		{"int-jsonNumber", `"int"`, reflect.TypeOf(json.Number("")),
			json.Number("42"), int32(42)},
		{"long-jsonNumber", `"long"`, reflect.TypeOf(json.Number("")),
			json.Number("9007199254740993"), int64(9007199254740993)},
		{"double-jsonNumber", `"double"`, reflect.TypeOf(json.Number("")),
			json.Number("1.5"), 1.5},
		{"timestamp-jsonNumber", `{"type":"long","logicalType":"timestamp-millis"}`,
			reflect.TypeOf(json.Number("")),
			json.Number("1717243496789"), time.UnixMilli(1717243496789).UTC()},
		{"string-textWrap", `"string"`, reflect.TypeOf(textWrap("")),
			textWrap("tw"), "tw"},
		{"enum-textWrap-name-match", `{"type":"enum","name":"TWE","symbols":["A","B"]}`,
			reflect.TypeOf(textWrap("")), textWrap("B"), "B"},
	}
}

func TestMatrix_TypedExtraFragments(t *testing.T) {
	for _, fr := range typedExtraFrags() {
		for _, pos := range typedPositions() {
			t.Run(fr.label+"/"+pos.label, func(t *testing.T) {
				runTypedCell(t, fr, pos)
			})
		}
	}
}

// runTypedCell factors the cell body of TestMatrix_TypedStructFields so the
// extra fragments run the identical battery.
func runTypedCell(t *testing.T, fr typedFrag, pos typedPosition) {
	t.Helper()
	schema := pos.schema(fr.schema)
	s, err := avro.Parse(schema)
	if err != nil {
		t.Fatalf("Parse: %v\nschema: %s", err, schema)
	}
	st := pos.build(fr.goType)
	targetP := reflect.New(st)
	if pos.label == "slice-of-struct" {
		targetP.Elem().Set(reflect.MakeSlice(st, 0, 2))
	}
	pos.set(targetP.Elem(), reflect.ValueOf(fr.value))

	wPtr, err := s.AppendEncode(nil, targetP.Interface())
	if err != nil {
		t.Fatalf("typed encode (ptr): %v", err)
	}
	wVal, err := s.AppendEncode(nil, targetP.Elem().Interface())
	if err != nil || !bytes.Equal(wPtr, wVal) {
		t.Fatalf("addressable vs non-addressable: err=%v\n p=%x\n v=%x", err, wPtr, wVal)
	}
	wGen, err := s.AppendEncode(nil, pos.wrapG(fr.generic))
	if err != nil || !bytes.Equal(wGen, wPtr) {
		t.Fatalf("typed vs generic wire: err=%v\n t=%x\n g=%x", err, wPtr, wGen)
	}
	back := reflect.New(st)
	if pos.label == "slice-of-struct" {
		back.Elem().Set(reflect.MakeSlice(st, 0, 2))
	}
	if _, err := s.Decode(wPtr, back.Interface()); err != nil {
		t.Fatalf("typed decode: %v", err)
	}
	wBack, err := s.AppendEncode(nil, back.Interface())
	if err != nil || !bytes.Equal(wBack, wPtr) {
		t.Fatalf("typed decode→re-encode: err=%v\n w=%x\n b=%x", err, wPtr, wBack)
	}
	jTyped, err := s.AppendEncodeJSON(nil, targetP.Interface())
	if err != nil {
		t.Fatalf("typed encodeJSON: %v", err)
	}
	jGen, err := s.AppendEncodeJSON(nil, pos.wrapG(fr.generic))
	if err != nil || !bytes.Equal(jTyped, jGen) {
		t.Fatalf("typed vs generic JSON: err=%v\n t=%s\n g=%s", err, jTyped, jGen)
	}
	jBack := reflect.New(st)
	if pos.label == "slice-of-struct" {
		jBack.Elem().Set(reflect.MakeSlice(st, 0, 2))
	}
	if err := s.DecodeJSON(jTyped, jBack.Interface()); err != nil {
		t.Fatalf("typed decodeJSON: %v", err)
	}
	if j, b := paritySnap(jBack), paritySnap(back); j != b {
		t.Fatalf("typed DecodeJSON differs from Decode:\n json=%s\n  bin=%s", j, b)
	}
}

// Typed containers per fragment: []T and map[string]T for every typed fragment.
// nativeFor and codecFor choose a path per element type, so each type must
// match its scalar.
func TestMatrix_TypedContainersPerFragment(t *testing.T) {
	all := append(typedFrags(), typedExtraFrags()...)
	for _, fr := range all {
		t.Run(fr.label, func(t *testing.T) {
			// ---- []T ----
			arrSchema := avro.MustParse(fmt.Sprintf(`{"type":"array","items":%s}`, fr.schema))
			slice := reflect.MakeSlice(reflect.SliceOf(fr.goType), 0, 2)
			slice = reflect.Append(slice, reflect.ValueOf(fr.value), reflect.ValueOf(fr.value))
			wTyped, err := arrSchema.AppendEncode(nil, slice.Interface())
			if err != nil {
				t.Fatalf("typed slice encode: %v", err)
			}
			wGen, err := arrSchema.AppendEncode(nil, []any{fr.generic, fr.generic})
			if err != nil || !bytes.Equal(wTyped, wGen) {
				t.Fatalf("typed slice vs generic wire: err=%v\n t=%x\n g=%x", err, wTyped, wGen)
			}
			backP := reflect.New(reflect.SliceOf(fr.goType))
			if _, err := arrSchema.Decode(wTyped, backP.Interface()); err != nil {
				t.Fatalf("typed slice decode: %v", err)
			}
			wBack, err := arrSchema.AppendEncode(nil, backP.Interface())
			if err != nil || !bytes.Equal(wBack, wTyped) {
				t.Fatalf("typed slice re-encode: err=%v\n w=%x\n b=%x", err, wTyped, wBack)
			}
			jTyped, err := arrSchema.AppendEncodeJSON(nil, slice.Interface())
			if err != nil {
				t.Fatalf("typed slice encodeJSON: %v", err)
			}
			jBackP := reflect.New(reflect.SliceOf(fr.goType))
			if err := arrSchema.DecodeJSON(jTyped, jBackP.Interface()); err != nil {
				t.Fatalf("typed slice decodeJSON: %v", err)
			}
			if j, b := paritySnap(jBackP), paritySnap(backP); j != b {
				t.Fatalf("typed slice DecodeJSON differs from Decode:\n json=%s\n  bin=%s", j, b)
			}

			// ---- map[string]T ----
			mapSchema := avro.MustParse(fmt.Sprintf(`{"type":"map","values":%s}`, fr.schema))
			mt := reflect.MapOf(reflect.TypeOf(""), fr.goType)
			m := reflect.MakeMap(mt)
			m.SetMapIndex(reflect.ValueOf("k"), reflect.ValueOf(fr.value))
			wmTyped, err := mapSchema.AppendEncode(nil, m.Interface())
			if err != nil {
				t.Fatalf("typed map encode: %v", err)
			}
			wmGen, err := mapSchema.AppendEncode(nil, map[string]any{"k": fr.generic})
			if err != nil || !bytes.Equal(wmTyped, wmGen) {
				t.Fatalf("typed map vs generic wire: err=%v\n t=%x\n g=%x", err, wmTyped, wmGen)
			}
			mBackP := reflect.New(mt)
			if _, err := mapSchema.Decode(wmTyped, mBackP.Interface()); err != nil {
				t.Fatalf("typed map decode: %v", err)
			}
			wmBack, err := mapSchema.AppendEncode(nil, mBackP.Interface())
			if err != nil || !bytes.Equal(wmBack, wmTyped) {
				t.Fatalf("typed map re-encode: err=%v", err)
			}
		})
	}
}

// sgInner is a record that a generated struct has as a field, as a slice
// item, or behind a pointer.
type sgInner struct {
	A int32  `avro:"a"`
	B string `avro:"b"`
}

// SgEmbV and SgEmbP are structs that a generated struct embeds, by value or
// by pointer. reflect.StructOf embeds only a type with an exported name.
type SgEmbV struct {
	EA int32  `avro:"ea"`
	EB string `avro:"eb"`
}

type SgEmbP struct {
	PA int64   `avro:"pa"`
	PB []int32 `avro:"pb"`
}

// The named types of the generated structs. # stands for the name.
const (
	sgFixed  = `{"type":"fixed","name":"#","size":4}`
	sgEnum   = `{"type":"enum","name":"#","symbols":["X","Y","Z"]}`
	sgRecord = `{"type":"record","name":"#","fields":[{"name":"a","type":"int"},{"name":"b","type":"string"}]}`
)

// sgKind is one field type of a generated struct. Its schema can have one of
// the named types above. def is the default an omitzero field may have, and
// noZero marks a kind whose zero value does not encode. twin returns the
// field's value in the map twin.
type sgKind struct {
	typ    reflect.Type
	schema string
	def    string
	noZero bool
	gen    func(r *rand.Rand) any
	twin   func(v reflect.Value) any
}

func sgKinds() []sgKind {
	same := func(v reflect.Value) any { return v.Interface() }
	str := func(r *rand.Rand) string { return strings.Repeat(string(rune('a'+r.IntN(26))), r.IntN(4)) }
	inner := func(r *rand.Rand) sgInner { return sgInner{A: r.Int32N(1000) - 500, B: str(r)} }
	innerTwin := func(v reflect.Value) any {
		return map[string]any{"a": int32(v.Field(0).Int()), "b": v.Field(1).String()}
	}
	elemOrNil := func(twin func(reflect.Value) any) func(reflect.Value) any {
		return func(v reflect.Value) any {
			if v.IsNil() {
				return nil
			}
			return twin(v.Elem())
		}
	}
	return []sgKind{
		{reflect.TypeFor[int32](), `"int"`, "5", false, func(r *rand.Rand) any { return r.Int32()>>r.IntN(32) - r.Int32N(2)<<30 }, same},
		{reflect.TypeFor[int64](), `"long"`, "5", false, func(r *rand.Rand) any { return r.Int64()>>r.IntN(64) - r.Int64N(2)<<62 }, same},
		{reflect.TypeFor[int16](), `"int"`, "5", false, func(r *rand.Rand) any { return int16(r.IntN(1 << 16)) },
			func(v reflect.Value) any { return int32(v.Int()) }},
		{reflect.TypeFor[float32](), `"float"`, "1.5", false, func(r *rand.Rand) any { return float32(r.NormFloat64()) }, same},
		{reflect.TypeFor[float64](), `"double"`, "1.5", false, func(r *rand.Rand) any { return r.NormFloat64() }, same},
		{reflect.TypeFor[bool](), `"boolean"`, "true", false, func(r *rand.Rand) any { return r.IntN(2) == 1 }, same},
		{reflect.TypeFor[string](), `"string"`, `"d"`, false, func(r *rand.Rand) any { return str(r) }, same},
		{reflect.TypeFor[[]byte](), `"bytes"`, `"ÿ"`, false, func(r *rand.Rand) any { return []byte(str(r)) }, same},
		{reflect.TypeFor[[4]byte](), sgFixed, `"abcd"`, false,
			func(r *rand.Rand) any { return [4]byte{byte(r.IntN(256)), 1, 2, 3} },
			func(v reflect.Value) any { b := v.Interface().([4]byte); return b[:] }},
		{reflect.TypeFor[string](), sgEnum, `"Y"`, true,
			func(r *rand.Rand) any { return []string{"X", "Y", "Z"}[r.IntN(3)] }, same},
		// A default is not in MarshalText's form, so this kind has none.
		{reflect.TypeFor[markerMarshalPtr](), `"string"`, "", false, func(r *rand.Rand) any { return markerMarshalPtr(str(r)) }, same},
		{reflect.TypeFor[*int32](), `["null","int"]`, "null", false, func(r *rand.Rand) any {
			if r.IntN(3) == 0 {
				return (*int32)(nil)
			}
			v := r.Int32N(100)
			return &v
		}, elemOrNil(same)},
		{reflect.TypeFor[[]int32](), `{"type":"array","items":"int"}`, "[1]", false, func(r *rand.Rand) any {
			return []int32{r.Int32N(9), r.Int32N(9)}[:r.IntN(3)]
		}, same},
		// At most one key, so that map order does not change the wire.
		{reflect.TypeFor[map[string]int64](), `{"type":"map","values":"long"}`, `{"q":3}`, false, func(r *rand.Rand) any {
			if r.IntN(2) == 0 {
				return map[string]int64{}
			}
			return map[string]int64{str(r): r.Int64N(1000)}
		}, same},
		{reflect.TypeFor[sgInner](), sgRecord, `{"a":1,"b":"z"}`, false, func(r *rand.Rand) any { return inner(r) }, innerTwin},
		{reflect.TypeFor[[]sgInner](), `{"type":"array","items":` + sgRecord + `}`, "[]", false, func(r *rand.Rand) any {
			return []sgInner{inner(r), inner(r)}[:r.IntN(3)]
		}, func(v reflect.Value) any {
			out := []any{}
			for i := range v.Len() {
				out = append(out, innerTwin(v.Index(i)))
			}
			return out
		}},
		{reflect.TypeFor[*sgInner](), `["null",` + sgRecord + `]`, "null", false, func(r *rand.Rand) any {
			if r.IntN(3) == 0 {
				return (*sgInner)(nil)
			}
			v := inner(r)
			return &v
		}, elemOrNil(innerTwin)},
		{reflect.TypeFor[time.Time](), `{"type":"long","logicalType":"timestamp-micros"}`, "7", false,
			func(r *rand.Rand) any { return time.UnixMicro(r.Int64N(1 << 50)).UTC() }, same},
		{reflect.TypeFor[*big.Rat](), `{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}`, `"\u0001"`, true,
			func(r *rand.Rand) any { return big.NewRat(r.Int64N(200000)-100000, 100) }, same},
		{reflect.TypeFor[any](), `["null","long","string"]`, "null", false, func(r *rand.Rand) any {
			return []any{nil, r.Int64N(1000), str(r)}[r.IntN(3)]
		}, same},
	}
}

type sgField struct {
	name     string
	k        *sgKind
	omitzero bool
	def      string
}

// sgShape is one generated struct type: its direct fields, its embeds (0
// none, 1 by value, 2 by pointer), and its schema. Go field and schema field
// orders are each random.
type sgShape struct {
	typ        reflect.Type
	names      []string // the schema's fields in order
	parts      []string // the JSON of each
	plainParts []string // the same with a new, ordinary name for each named type
	defs       []string // each named type's definition
	refParts   []string // parts with a reference for each definition
	fields     []sgField
	embV, embP int
	goIdx      map[string]int // Go field index by Go field name
	hasMap     bool
}

func sgSchema(parts []string) string {
	return `{"type":"record","name":"SG","fields":[` + strings.Join(parts, ",") + `]}`
}

// field returns the Go field for the schema's field name in v, a pointer to a
// value of sh.typ. If it is behind a nil embedded pointer, we return the zero
// Value, or with alloc set, allocate the pointer.
func (sh *sgShape) field(v reflect.Value, name string, alloc bool) reflect.Value {
	if i, ok := sh.goIdx[strings.ToUpper(name)]; ok {
		return v.Elem().Field(i)
	}
	emb := v.Elem().Field(sh.goIdx[map[byte]string{'e': "SgEmbV", 'p': "SgEmbP"}[name[0]]])
	if emb.Kind() == reflect.Pointer {
		if emb.IsNil() && !alloc {
			return reflect.Value{}
		} else if emb.IsNil() {
			emb.Set(reflect.New(emb.Type().Elem()))
		}
		emb = emb.Elem()
	}
	return emb.Field(int(name[1] - 'a'))
}

func sgBuild(r *rand.Rand, kinds []sgKind) sgShape {
	sh := sgShape{goIdx: map[string]int{}}
	var gfs []reflect.StructField
	type part struct{ name, schema, def string }
	var parts []part
	defOf := func(schema string) string {
		for _, def := range []string{sgFixed, sgEnum, sgRecord} {
			if strings.Contains(schema, def) {
				return def
			}
		}
		return ""
	}
	// Half of the shapes have two fields of one named type, so that one can
	// refer to the other's definition.
	n, first := 1+r.IntN(6), ""
	if r.IntN(2) == 0 {
		n, first = max(n, 2), []string{sgFixed, sgEnum, sgRecord}[r.IntN(3)]
	}
	for i := range n {
		k := &kinds[r.IntN(len(kinds))]
		for i < 2 && first != "" && defOf(k.schema) != first {
			k = &kinds[r.IntN(len(kinds))]
		}
		f := sgField{name: fmt.Sprintf("f%d", i), k: k, omitzero: r.IntN(2) == 0}
		tag := f.name
		if f.omitzero {
			tag += ",omitzero"
			if r.IntN(2) == 0 {
				f.def = k.def
			}
		}
		sh.fields = append(sh.fields, f)
		sh.hasMap = sh.hasMap || k.typ.Kind() == reflect.Map
		gfs = append(gfs, reflect.StructField{Name: strings.ToUpper(f.name), Type: k.typ, Tag: reflect.StructTag(`avro:"` + tag + `"`)})
		parts = append(parts, part{f.name, k.schema, f.def})
	}
	embed := func(mode int, t reflect.Type, fields ...part) {
		if mode == 0 {
			return
		}
		name := t.Name()
		if mode == 2 {
			t = reflect.PointerTo(t)
		}
		gfs = append(gfs, reflect.StructField{Name: name, Type: t, Anonymous: true})
		parts = append(parts, fields...)
	}
	sh.embV, sh.embP = r.IntN(3), r.IntN(3)
	embed(sh.embV, reflect.TypeFor[SgEmbV](), part{"ea", `"int"`, ""}, part{"eb", `"string"`, ""})
	embed(sh.embP, reflect.TypeFor[SgEmbP](), part{"pa", `"long"`, ""}, part{"pb", `{"type":"array","items":"int"}`, ""})
	r.Shuffle(len(gfs), func(i, j int) { gfs[i], gfs[j] = gfs[j], gfs[i] })
	for i, gf := range gfs {
		sh.goIdx[gf.Name] = i
	}
	sh.typ = reflect.StructOf(gfs)
	r.Shuffle(len(parts), func(i, j int) { parts[i], parts[j] = parts[j], parts[i] })

	// A named type is a definition, or a reference to an earlier one. Its name
	// is an odd one most of the time.
	odd, defined := r.Perm(len(oddNames)), map[string][]string{}
	for i, p := range parts {
		typ, plain := p.schema, strings.ReplaceAll(p.schema, "#", fmt.Sprintf("N%d", i))
		refTyp := typ
		if def := defOf(p.schema); def != "" {
			names, name := defined[def], fmt.Sprintf("N%d", i)
			refer := len(names) > 0 && r.IntN(4) > 0
			if refer {
				name = names[r.IntN(len(names))]
			} else if r.IntN(4) > 0 {
				name = oddNames[odd[i]]
			}
			ref := []string{`"` + name + `"`, `"` + name + `"`, `".` + name + `"`, `{"type":".` + name + `"}`}[r.IntN(4)]
			refTyp = strings.Replace(typ, def, ref, 1)
			typ = refTyp
			if !refer {
				defined[def] = append(names, name)
				typ = strings.ReplaceAll(p.schema, "#", name)
				sh.defs = append(sh.defs, strings.ReplaceAll(def, "#", name))
			}
		}
		def := ""
		if p.def != "" {
			def = `,"default":` + p.def
		}
		sh.names = append(sh.names, p.name)
		sh.parts = append(sh.parts, fmt.Sprintf(`{"name":%q,"type":%s%s}`, p.name, typ, def))
		sh.plainParts = append(sh.plainParts, fmt.Sprintf(`{"name":%q,"type":%s%s}`, p.name, plain, def))
		sh.refParts = append(sh.refParts, fmt.Sprintf(`{"name":%q,"type":%s%s}`, p.name, refTyp, def))
	}
	return sh
}

// sgSchemas has the schema of a shape, the same schema from other routes,
// whose wire must be the same, and a schema from Resolve with it as the reader.
type sgSchemas struct {
	s, writer, resolved *avro.Schema
	same                map[string]*avro.Schema
}

func sgParse(t *testing.T, sh sgShape) sgSchemas {
	t.Helper()
	s := avrotest.MustParse(t, sgSchema(sh.parts))
	var cache avro.SchemaCache
	for _, def := range sh.defs {
		avrotest.MustCacheParse(t, &cache, def)
	}
	writer := avrotest.MustParse(t, sgSchema(append([]string{`{"name":"zz","type":"int"}`}, sh.parts...)))
	return sgSchemas{s, writer, avrotest.MustResolve(t, writer, s), map[string]*avro.Schema{
		"ordinary names": avrotest.MustParse(t, sgSchema(sh.plainParts)),
		"a SchemaCache":  avrotest.MustCacheParse(t, &cache, sgSchema(sh.refParts)),
	}}
}

// sgValue returns a new value of sh.typ behind a pointer, and its map twin,
// which the encoder must write the same.
func sgValue(r *rand.Rand, sh sgShape) (reflect.Value, map[string]any) {
	p := reflect.New(sh.typ)
	m := map[string]any{}
	for _, f := range sh.fields {
		fv := p.Elem().Field(sh.goIdx[strings.ToUpper(f.name)])
		if x := f.k.gen(r); x != nil {
			fv.Set(reflect.ValueOf(x))
		}
		if f.omitzero && (f.def != "" || !f.k.noZero) && r.IntN(2) == 0 {
			fv.SetZero()
		}
		zero := fv.IsZero()
		if z, ok := fv.Interface().(interface{ IsZero() bool }); ok && !zero {
			zero = z.IsZero()
		}
		switch {
		case f.omitzero && zero && f.def != "":
			// A missing key fills the default, as omitzero does.
		case f.omitzero && zero && strings.HasPrefix(f.k.schema, `["null"`):
			m[f.name] = nil
		default:
			m[f.name] = f.k.twin(fv)
		}
	}
	// A nil embedded pointer encodes the zero value of each of its fields.
	if sh.embV != 0 {
		v := SgEmbV{EA: r.Int32N(100), EB: "e"}
		fv := p.Elem().Field(sh.goIdx["SgEmbV"])
		switch {
		case sh.embV == 1:
			fv.Set(reflect.ValueOf(v))
		case r.IntN(3) != 0:
			fv.Set(reflect.ValueOf(&v))
		default:
			v = SgEmbV{}
		}
		m["ea"], m["eb"] = v.EA, v.EB
	}
	if sh.embP != 0 {
		v := SgEmbP{PA: r.Int64N(1000), PB: []int32{r.Int32N(9)}}
		fv := p.Elem().Field(sh.goIdx["SgEmbP"])
		switch {
		case sh.embP == 1:
			fv.Set(reflect.ValueOf(v))
		case r.IntN(3) != 0:
			fv.Set(reflect.ValueOf(&v))
		default:
			v = SgEmbP{PB: []int32{}}
		}
		m["pa"], m["pb"] = v.PA, v.PB
	}
	return p, m
}

// TestGenerative_StructShapes builds random multi-field struct types with
// reflect.StructOf: the typed nets each use a one-field struct, so none mixes
// fast and slow fields, embeds a struct, orders Go fields apart from the
// schema, or fills omitzero defaults. A named type can have an odd name, and
// a later field can refer to it. The wire has no names, so it is the same as
// with a new, ordinary name for each type.
//
// Each shape also decodes through Resolve, and each decode is also made to fail
// at one field, which shows what it leaves in the struct.
func TestGenerative_StructShapes(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(1, 2))
	kinds := sgKinds()
	for range 2000 {
		sh := sgBuild(r, kinds)
		ss := sgParse(t, sh)
		for range 2 {
			p, m := sgValue(r, sh)
			sgCheck(t, r, ss, sh, p, m)
		}
	}
}

func sgCheck(t *testing.T, r *rand.Rand, ss sgSchemas, sh sgShape, p reflect.Value, m map[string]any) {
	t.Helper()
	s := ss.s
	fail := func(format string, args ...any) {
		t.Helper()
		t.Fatalf("%s\ntype %s\nschema %s\nvalue %s", fmt.Sprintf(format, args...), sh.typ, sgSchema(sh.parts), paritySnap(p))
	}
	// Encode(&v), Encode(v), and the map twin agree on both wires, and none
	// changes v.
	before := paritySnap(p)
	var wire, js []byte
	for _, w := range []struct {
		name string
		enc  func(*avro.Schema, any) ([]byte, error)
		out  *[]byte
	}{
		{"Encode", func(s *avro.Schema, v any) ([]byte, error) { return s.AppendEncode(nil, v) }, &wire},
		{"EncodeJSON", func(s *avro.Schema, v any) ([]byte, error) { return s.AppendEncodeJSON(nil, v) }, &js},
	} {
		addr, err := w.enc(s, p.Interface())
		if err != nil {
			fail("%s(&v): %v", w.name, err)
		}
		if val, err := w.enc(s, p.Elem().Interface()); err != nil || !bytes.Equal(val, addr) {
			fail("%s(v) = %q, %v; %s(&v) = %q", w.name, val, err, w.name, addr)
		}
		if twin, err := w.enc(s, m); err != nil || !bytes.Equal(twin, addr) {
			fail("%s(map twin) = %q, %v; %s(&v) = %q\ntwin %#v", w.name, twin, err, w.name, addr, m)
		}
		for from, other := range ss.same {
			if got, err := w.enc(other, p.Interface()); err != nil || !bytes.Equal(got, addr) {
				fail("%s(&v) = %q; with the schema from %s, %q, %v", w.name, addr, from, got, err)
			}
		}
		*w.out = addr
	}
	if after := paritySnap(p); after != before {
		fail("encoding changed the input to %s", after)
	}

	// Decode and DecodeJSON agree, into a new target and into one that has
	// another value, the input stays as it was, and the value encodes back.
	src := bytes.Clone(wire)
	fresh := reflect.New(sh.typ)
	if rest, err := s.Decode(src, fresh.Interface()); err != nil || len(rest) != 0 {
		fail("Decode: %v, %d bytes left", err, len(rest))
	}
	if !bytes.Equal(src, wire) {
		fail("Decode wrote into its input")
	}
	want := paritySnap(fresh)
	if back, err := s.AppendEncode(nil, fresh.Interface()); err != nil || !bytes.Equal(back, wire) {
		fail("the decoded %s encodes to %x, %v; want %x", want, back, err, wire)
	}
	m["zz"] = 7
	writerWire, writerJS := avrotest.MustEncode(t, ss.writer, m), avrotest.MustEncodeJSON(t, ss.writer, m)
	delete(m, "zz")
	targets := []func() reflect.Value{func() reflect.Value { return reflect.New(sh.typ) }}
	if !sh.hasMap { // A map keeps the keys it has.
		targets = append(targets, func() reflect.Value { used, _ := sgValue(r, sh); return used })
	}
	for _, target := range targets {
		for _, dec := range []struct {
			name string
			fn   func(v any) error
		}{
			{"Decode", func(v any) error { _, err := s.Decode(wire, v); return err }},
			{"DecodeJSON", func(v any) error { return s.DecodeJSON(js, v) }},
			{"a resolved Decode", func(v any) error { _, err := ss.resolved.Decode(writerWire, v); return err }},
			{"a resolved DecodeJSON", func(v any) error { return ss.resolved.DecodeJSON(writerJS, v) }},
			{"Decode with a schema from a SchemaCache", func(v any) error { _, err := ss.same["a SchemaCache"].Decode(wire, v); return err }},
		} {
			got := target()
			if err := dec.fn(got.Interface()); err != nil {
				fail("%s: %v", dec.name, err)
			}
			if snap := paritySnap(got); snap != want {
				fail("%s gives %s\nfrom a new target, Decode gives %s", dec.name, snap, want)
			}
		}
	}

	// A struct with some of the fields, decoded with SkipUnknown, gets each
	// of them as the full struct does.
	var sfs []reflect.StructField
	var from []int
	for i := range sh.typ.NumField() {
		if r.IntN(2) == 0 {
			f := sh.typ.Field(i)
			f.Index, f.Offset = nil, 0
			sfs = append(sfs, f)
			from = append(from, i)
		}
	}
	part := reflect.StructOf(sfs)
	for _, dec := range []struct {
		name string
		fn   func(v any) error
	}{
		{"Decode", func(v any) error { _, err := s.Decode(wire, v, avro.SkipUnknown()); return err }},
		{"DecodeJSON", func(v any) error { return s.DecodeJSON(js, v, avro.SkipUnknown()) }},
	} {
		got := reflect.New(part)
		if err := dec.fn(got.Interface()); err != nil {
			fail("%s with SkipUnknown into %s: %v", dec.name, part, err)
		}
		for j, i := range from {
			if g, w := paritySnap(got.Elem().Field(j)), paritySnap(fresh.Elem().Field(i)); g != w {
				fail("%s with SkipUnknown into %s gives field %s = %s, want %s", dec.name, part, sfs[j].Name, g, w)
			}
		}
	}

	// A decode that fails at one field leaves the fields before it decoded and
	// the fields after it zero. It leaves nil a pointer or an any that is the
	// failing field, and an embedded pointer that has no decoded field.
	at := r.IntN(len(sh.names))
	bad := sh.names[at]
	upTo := avrotest.MustParse(t, sgSchema(sh.parts[:at]))
	start := len(avrotest.MustEncode(t, upTo, m))
	end := len(avrotest.MustEncode(t, avrotest.MustParse(t, sgSchema(sh.parts[:at+1])), m))
	doc := append(bytes.TrimSuffix(avrotest.MustEncodeJSON(t, upTo, m), []byte("}")), ',')
	doc = append(bytes.Replace(doc, []byte("{,"), []byte("{"), 1), `"`+bad+`":{"zz":[true]}}`...)
	writerDoc := append([]byte(`{"zz":7,`), doc[1:]...)
	left := reflect.New(sh.typ)
	for _, name := range sh.names[:at] {
		sh.field(left, name, true).Set(sh.field(fresh, name, false))
	}
	for _, dec := range []struct {
		name string
		fn   func(v any) error
	}{
		{"Decode", func(v any) error {
			if start == end {
				return s.DecodeJSON(doc, v) // the field has no bytes to cut
			}
			_, err := s.Decode(wire[:start+r.IntN(end-start)], v)
			return err
		}},
		{"DecodeJSON", func(v any) error { return s.DecodeJSON(doc, v) }},
		{"a resolved Decode", func(v any) error {
			if start == end {
				return ss.resolved.DecodeJSON(writerDoc, v)
			}
			_, err := ss.resolved.Decode(writerWire[:len(writerWire)-len(wire)+start+r.IntN(end-start)], v)
			return err
		}},
		{"a resolved DecodeJSON", func(v any) error { return ss.resolved.DecodeJSON(writerDoc, v) }},
	} {
		got := reflect.New(sh.typ)
		if err := dec.fn(got.Interface()); err == nil {
			fail("%s did not fail at field %s", dec.name, bad)
		}
		// Another kind of field can have a part of its value.
		if f := sh.field(got, bad, false); f.IsValid() && f.Kind() != reflect.Pointer && f.Kind() != reflect.Interface {
			f.SetZero()
		}
		if g, w := paritySnap(got), paritySnap(left); g != w {
			fail("%s failed at field %s and left %s, want %s", dec.name, bad, g, w)
		}
	}
}

// ---------- magnitude_arithmetic_matrix_test.go ----------

// ---------------------------------------------------------------------------
// Integer arithmetic over a schema-declared magnitude.
//
// A `fixed` size is an integer the schema text names outright. The parser
// deliberately leaves its upper bound open, matching the lenient majority.
// That makes it the one parse-time magnitude whose value is not bounded by the
// length of the text declaring it: nineteen characters name 2^63. Every other
// schema-text quantity is bounded by a parse cap or by the input length.
//
// So any arithmetic carrying such a magnitude has to say what happens at the
// top of the range. What we pin is not the magnitude but a sum over it: a
// per-item wire minimum accumulated field by field. An overflow guard testing
// only `s >= MaxInt32` lets a wrapped-negative sum through, since a negative
// number is not greater than a positive one, and the sum then reaches a
// divisor. The pins are behavioral, and the producer invariant plus the
// source-derived site registry at the bottom keep the class closed.
// ---------------------------------------------------------------------------

// maxIntSchema rewrites the largest int64 in a schema's text to the largest
// int of this build. The shapes below write a fixed size at the top of the
// integer range, and that size has to parse where int is 32 bits and still be
// the top of the range there. On a 64-bit build the text is unchanged.
func maxIntSchema(schema string) string {
	return strings.ReplaceAll(schema, "9223372036854775807", strconv.Itoa(math.MaxInt))
}

// The three shapes a derived per-item minimum can take when the arithmetic
// carrying it has no ceiling. Named for what the arithmetic does, not for the
// schema, because the schema is only the vehicle.
var (
	// sumWrapsToZero: 1 (the long) + MaxInt64 wraps to MinInt64, and
	// MinInt64 + MaxInt64 lands on exactly -1. A map's per-entry minimum is
	// 1 + that, i.e. zero, and the block bound divides by it.
	sumWrapsToZero = maxIntSchema(`{"type":"record","name":"WZ","fields":[
		{"name":"lead","type":"long"},
		{"name":"a","type":` + `{"type":"fixed","name":"WZA","size":9223372036854775807}` + `},
		{"name":"b","type":` + `{"type":"fixed","name":"WZB","size":9223372036854775807}` + `}]}`)

	// sumWrapsNegative: the union contributes 1, then one MaxInt64 field
	// carries the sum to MinInt64, and it stays there.
	sumWrapsNegative = maxIntSchema(`{"type":"record","name":"WN","fields":[
		{"name":"u","type":[` + `{"type":"fixed","name":"WNU","size":9223372036854775807}` + `]},
		{"name":"a","type":` + `{"type":"fixed","name":"WNA","size":9223372036854775807}` + `}]}`)

	// magnitudeAlone: no sum at all. The caller's own `1 + minimum` is what
	// wraps, which is why a ceiling inside the producer is the fix and a
	// guard at one consumer is not.
	magnitudeAlone = maxIntSchema(`{"type":"fixed","name":"MA","size":9223372036854775807}`)
)

// wrapShapes are the value schemas whose derived minimum the arithmetic must
// survive. Every one describes a datum that cannot physically exist: a single
// value needing 2^63 bytes. So the only correct outcome for a non-empty block
// is an error, on every container and every entry point.
var wrapShapes = []struct{ name, schema string }{
	{"sum-wraps-to-zero", sumWrapsToZero},
	{"sum-wraps-negative", sumWrapsNegative},
	{"magnitude-alone", magnitudeAlone},
}

// containers are the two block-framed walkers; each derives a per-element
// minimum from the element schema and bounds the block count against it.
var containers = []struct {
	name string
	wrap func(values string) string
}{
	{"map", func(v string) string { return `{"type":"map","values":` + v + `}` }},
	{"array", func(v string) string { return `{"type":"array","items":` + v + `}` }},
}

// nonEmptyBlock is a single block header claiming one element, with nothing
// after it. One element of any wrapShape needs at least 2^63 bytes and there
// are zero, so a correct decoder rejects it. emptyContainer is the terminator
// alone, which every one of these schemas can legitimately represent.
var (
	nonEmptyBlock  = []byte{0x02}
	emptyContainer = []byte{0x00}
)

// magDecode runs a decode and converts a panic into an error. One bad cell
// then reports as a failure, where a panic would tear down the whole matrix
// run and hide every cell after it.
func magDecode(fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("PANIC: %v", r)
		}
	}()
	return fn()
}

func magIsPanic(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), "PANIC:")
}

// ocfFileWith frames a minimal container file around schema, carrying one
// block whose payload is body. The header schema of an OCF is supplied by the
// file, so this is the reachability that matters. A reader that never saw the
// schema before still has to derive its bounds from it.
func ocfFileWith(schema string, body []byte) []byte {
	var f []byte
	f = append(f, 'O', 'b', 'j', 1)
	f = binary.AppendVarint(f, 1)
	f = binary.AppendVarint(f, int64(len("avro.schema")))
	f = append(f, "avro.schema"...)
	f = binary.AppendVarint(f, int64(len(schema)))
	f = append(f, schema...)
	f = append(f, 0)
	var sync [16]byte
	f = append(f, sync[:]...)
	f = binary.AppendVarint(f, 1)
	f = binary.AppendVarint(f, int64(len(body)))
	f = append(f, body...)
	f = append(f, sync[:]...)
	return f
}

// magnitudeEntryPoints are the ways a caller reaches a derived per-element
// bound. They differ in which copy of the derivation runs. One is the
// parse-time copy, one is the resolver's rebuilt one, one is the skip built
// for a dropped writer field. The last is what a container reader derives from
// a schema it read out of a file. A ceiling applied at one of them leaves the
// other three open.
var magnitudeEntryPoints = []struct {
	name string
	// decode returns the error for a container schema carrying `body`.
	decode func(t *testing.T, containerSchema string, body []byte) error
}{
	{
		name: "Parse+Decode",
		decode: func(t *testing.T, cs string, body []byte) error {
			s := avrotest.MustParse(t, cs)
			return magDecode(func() error {
				var v any
				_, err := s.Decode(body, &v)
				return err
			})
		},
	},
	{
		name: "Resolve+Decode",
		decode: func(t *testing.T, cs string, body []byte) error {
			// Reader and writer are the same schema here, and
			// resolution takes its own rebuild path rather than the
			// canonical-equal shortcut only when something differs. So
			// we wrap both in a record with an added reader field to
			// force the rebuild.
			w, err := avro.Parse(`{"type":"record","name":"RW","fields":[{"name":"c","type":` + cs + `}]}`)
			if err != nil {
				t.Fatalf("parse writer: %v", err)
			}
			r, err := avro.Parse(`{"type":"record","name":"RW","fields":[{"name":"c","type":` + cs + `},{"name":"added","type":"int","default":7}]}`)
			if err != nil {
				t.Fatalf("parse reader: %v", err)
			}
			res, err := avro.Resolve(w, r)
			if err != nil {
				t.Fatalf("resolve: %v", err)
			}
			return magDecode(func() error {
				var v any
				_, err := res.Decode(body, &v)
				return err
			})
		},
	},
	{
		name: "Resolve-drop+skip",
		decode: func(t *testing.T, cs string, body []byte) error {
			// The reader omits the container field, so resolution
			// compiles a skip for it. That is a second derivation of
			// the same bound, in the walk that advances past a value
			// instead of decoding it.
			w, err := avro.Parse(`{"type":"record","name":"RD","fields":[{"name":"c","type":` + cs + `},{"name":"keep","type":"int"}]}`)
			if err != nil {
				t.Fatalf("parse writer: %v", err)
			}
			r, err := avro.Parse(`{"type":"record","name":"RD","fields":[{"name":"keep","type":"int"}]}`)
			if err != nil {
				t.Fatalf("parse reader: %v", err)
			}
			res, err := avro.Resolve(w, r)
			if err != nil {
				t.Fatalf("resolve: %v", err)
			}
			return magDecode(func() error {
				var v any
				_, err := res.Decode(body, &v)
				return err
			})
		},
	},
	{
		name: "ocf.NewReader",
		decode: func(t *testing.T, cs string, body []byte) error {
			return magDecode(func() error {
				rd, err := ocf.NewReader(bytes.NewReader(ocfFileWith(cs, body)))
				if err != nil {
					return err
				}
				var v any
				return rd.Decode(&v)
			})
		},
	},
}

// TestMatrix_SchemaMagnitudeArithmetic crosses wrap shape x container x entry
// point. The expectation comes from the datum, not from the code. An element
// of any wrapShape needs more bytes than the wire can hold, so a block
// claiming one must error. The same schema with an empty container is
// perfectly representable and must decode. Neither expectation is read off
// current behavior, and a panic fails both.
func TestMatrix_SchemaMagnitudeArithmetic(t *testing.T) {
	for _, ws := range wrapShapes {
		for _, c := range containers {
			cs := c.wrap(ws.schema)
			for _, ep := range magnitudeEntryPoints {
				name := ws.name + "/" + c.name + "/" + ep.name
				t.Run(name, func(t *testing.T) {
					// A block claiming an element that cannot fit.
					err := ep.decode(t, cs, magFramed(ep.name, nonEmptyBlock))
					switch {
					case magIsPanic(err):
						t.Errorf("a block claiming one impossible element panicked instead of erroring: %v", err)
					case err == nil:
						t.Errorf("a block claiming an element needing 2^63 bytes was accepted with an empty remainder")
					}
					// The same schema, empty container: representable, must work.
					err = ep.decode(t, cs, magFramed(ep.name, emptyContainer))
					if magIsPanic(err) {
						t.Errorf("an EMPTY container panicked: %v", err)
					}
				})
			}
		}
	}

	// A decimal is padded to the size of its fixed, so an encoder must refuse
	// a size over 2^31-1 before it writes any of it.
	t.Run("encode", func(t *testing.T) {
		for _, size := range []int64{math.MaxInt32 + 1, math.MaxInt64 / 2, math.MaxInt64} {
			if size > math.MaxInt {
				continue // an int of this build has 32 bits
			}
			fixed := fmt.Sprintf(`{"type":"fixed","name":"F","size":%d,"logicalType":"decimal","precision":9,"scale":2}`, size)
			// A []byte takes the bytes of a decimal that is a JSON number.
			var b []byte
			if err := avrotest.MustParse(t, fixed).DecodeJSON([]byte("1.25"), &b); err == nil || parityBadError(err) != "" {
				t.Errorf("DecodeJSON of 1.25 in %s: %d bytes, error %v", fixed, len(b), err)
			}
			for _, c := range []struct {
				schema string
				wrap   func(v any) any
			}{
				{fixed, func(v any) any { return v }},
				{`["null",` + fixed + `]`, func(v any) any { return v }},
				{`["null",` + fixed + `]`, func(v any) any { return map[string]any{"F": v} }},
				{`{"type":"array","items":` + fixed + `}`, func(v any) any { return []any{v} }},
				{`{"type":"record","name":"R","fields":[{"name":"f","type":` + fixed + `}]}`, func(v any) any { return map[string]any{"f": v} }},
			} {
				s := avrotest.MustParse(t, c.schema)
				for _, v := range []any{big.NewRat(5, 4), *big.NewRat(-5, 4), json.Number("1.25"), "1.25", 1.25, float32(1.25)} {
					for name, encode := range map[string]func() ([]byte, error){
						"Encode":             func() ([]byte, error) { return s.Encode(c.wrap(v)) },
						"EncodeJSON":         func() ([]byte, error) { return s.EncodeJSON(c.wrap(v)) },
						"AppendSingleObject": func() ([]byte, error) { return s.AppendSingleObject(nil, c.wrap(v)) },
					} {
						if b, err := encode(); err == nil || parityBadError(err) != "" {
							t.Errorf("%s of the %T %v in %s: %d bytes, error %v", name, v, v, c.schema, len(b), err)
						}
					}
				}
			}
		}
	})
}

// magFramed prepends whatever the entry point's outer record needs before the
// container's own bytes. The record-wrapping entry points put the container
// first, so nothing is needed ahead of it. The dropped-field case still has to
// leave the trailing int readable, which a rejected block never reaches.
func magFramed(entryPoint string, body []byte) []byte {
	if entryPoint == "Resolve-drop+skip" {
		return append(append([]byte{}, body...), 0x02)
	}
	return body
}

// TestRegression_MapBlockBoundSurvivesWrappedMinimum is the instance pin: the
// smallest input that reached the divisor. We keep it alongside the matrix
// because it names the exact arithmetic, and a matrix cell that stopped
// driving this shape would otherwise take the pin with it.
func TestRegression_MapBlockBoundSurvivesWrappedMinimum(t *testing.T) {
	s := avrotest.MustParse(t, `{"type":"map","values":`+sumWrapsToZero+`}`)
	err := magDecode(func() error {
		var v any
		_, err := s.Decode(nonEmptyBlock, &v)
		return err
	})
	if magIsPanic(err) {
		t.Fatalf("decoding a one-byte map block: %v", err)
	}
	if err == nil {
		t.Fatal("a map block claiming an entry that needs 2^63 bytes was accepted with an empty remainder")
	}
}

// TestInvariant_LegitimateBlockBoundsStillAccept is the control the ceiling
// must not break. A bound made safe by rejecting more is not safe: it is
// broken in the other direction. Every assertion above is satisfied by an
// implementation that refuses everything.
func TestInvariant_LegitimateBlockBoundsStillAccept(t *testing.T) {
	cases := []struct {
		name   string
		schema string
		value  any
	}{
		{"map-of-int", `{"type":"map","values":"int"}`, map[string]any{"k": int32(1), "j": int32(2)}},
		{"array-of-int", `{"type":"array","items":"int"}`, []any{int32(1), int32(2), int32(3)}},
		{"array-of-null", `{"type":"array","items":"null"}`, []any{nil, nil, nil}},
		{"map-of-fixed", `{"type":"map","values":{"type":"fixed","name":"SF","size":4}}`,
			map[string]any{"k": []byte{1, 2, 3, 4}}},
		{"array-of-record", `{"type":"array","items":{"type":"record","name":"AR","fields":[{"name":"x","type":"int"},{"name":"y","type":"string"}]}}`,
			[]any{map[string]any{"x": int32(1), "y": "a"}}},
		{"map-of-large-fixed", `{"type":"map","values":{"type":"fixed","name":"LF","size":70000}}`,
			map[string]any{"k": bytes.Repeat([]byte{7}, 70000)}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := avrotest.MustParse(t, c.schema)
			b := avrotest.MustEncode(t, s, c.value)
			var got any
			if _, err := s.Decode(b, &got); err != nil {
				t.Fatalf("the bound refused a block this schema's own encoder produced: %v", err)
			}
		})
	}
}
