package avro_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc64"
	"maps"
	"math"
	"math/big"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/avro"
	"github.com/twmb/avro/internal/avrotest"
	"github.com/twmb/avro/internal/ocftest"
	"github.com/twmb/avro/ocf"
)

// ---------- attribute_placement_census_test.go ----------

// ---------------------------------------------------------------------------
// The attribute-by-placement acceptance census.
//
// We take every attribute the Avro spec defines somewhere and place it on
// every *other* kind. That list is precision, scale, items, values, symbols,
// size, fields, order, default, aliases, name, namespace, logicalType, and
// the enum-level default. Each placement happens at both levels, a type
// object and a record-field object, and only the placements where the
// attribute is defined are skipped. Per cell we assert the routing, plus the
// String() reparse and Root().Schema() rebuild round trips. Wire,
// Canonical(), and Rabin identity with the stray-free twin hold too: a stray
// attribute must be inert.
// The fastavro differential arm executes every cell; the cisuite arm drives a
// representative subset through the Java oracle.
//
// One routing rule covers both parse surfaces, since aobjectFromMap extras and
// the Root() metadata walker share schemaReservedKeyForObject:
//
//   - Reserved keys the node's kind consumes are consumed: items on array,
//     symbols on enum, size on fixed, fields on record/error, and values on
//     map. The rule also covers namespace/aliases on named kinds, default on
//     enum per #54, and precision/scale on recognized decimal carriers per
//     #55.
//   - precision/scale anywhere else are custom properties at both levels,
//     including malformed bodies at the field level when no decimal lift
//     consumes them. The body-shape axis lives in the strayPS placement matrix.
//   - Every other reserved key on a kind that does not consume it is captured,
//     and surfaces as written on the matching SchemaNode field where one
//     exists. Where none exists it rides to Props verbatim (order on every
//     kind, default on every kind but enum). Exactly one surface per key,
//     never both and never neither. None reach the wire, and the canonical
//     form strips them. The rebuild emits the defined-placement attributes
//     plus the Props-routed ones, so the rebuild is canonical-identical, not
//     text-identical.
//   - That covers a kind that binds a different structural key: another
//     kind's defining key on a record, enum, array, map, or fixed is captured
//     like any other, as fastavro and Java accept it. A stray "name" or
//     "namespace" there is inert.
//   - At the field level every non-field-reserved key is a field custom
//     property as written, and the field's type node stays clean. (The flat
//     goavro-style lift consumes defining keys only when the field's "type" is
//     a bare string naming the matching kind. The census spells field types
//     nested or bare-primitive, so no cell is lift-eligible.)
//
// Field-level order/default/aliases are defined field attributes (skipped).
// Field-level logicalType is the #33 lift, netted by the harness's
// field-logical rows.
// ---------------------------------------------------------------------------

// censusKinds are the type-level kinds; censusFieldKinds adds union. A union
// has no type-object form: it is a JSON array and cannot carry attributes at
// all, so we skip its type-level placement structurally.
var censusKinds = []string{
	"null", "boolean", "int", "long", "float", "double", "string", "bytes",
	"fixed", "enum", "record", "error", "array", "map",
}

var censusNamedKinds = map[string]bool{
	"fixed": true, "enum": true, "record": true, "error": true,
}

// censusVerdict classifies a cell's expected twmb behavior.
type censusVerdict int

const (
	censusSkip     censusVerdict = iota // defined placement, not a stray
	censusProps                         // accepted; key surfaces in Props
	censusCaptured                      // accepted; key surfaces on the matching SchemaNode field (or nowhere), never Props
)

type censusAttr struct {
	key string
	// val returns the attribute's raw JSON value for a cell, kind-plausible
	// where it matters. The value axis is held fixed-valid: value-shape
	// acceptance is a different, already-netted axis (#41, #54, #55).
	val func(kind string) string
	// verdict returns the type-level expectation for the kind.
	verdict func(kind string) censusVerdict
	// fieldLevel reports whether the attribute is stray at the field level;
	// false means defined there, or covered by a dedicated net.
	fieldLevel bool
	// surfaced asserts kind-specific as-written surfacing on the metadata
	// node for censusCaptured cells, where nil means the key appears
	// nowhere, and any further metadata check for censusProps cells.
	surfaced func(t *testing.T, n *avro.SchemaNode, when string)
	// propsVal is the normalized Props value expected for censusProps and
	// field-level cells.
	propsVal any
	// propsValFor overrides propsVal per kind, for the attributes whose
	// value axis is kind-plausible: a "default" body has to be a value the
	// kind can take. A nil propsValFor falls back to propsVal.
	propsValFor func(kind string) any
}

// propsValue is the expected Props entry for a cell, preferring the per-kind
// override where the attribute has one.
func (a censusAttr) propsValue(kind string) any {
	if a.propsValFor != nil {
		return a.propsValFor(kind)
	}
	return a.propsVal
}

// structuralKeyVerdict returns the verdict table for one structural key:
// defined on definedKinds, and captured-dropped on every other kind, a
// primitive or a kind that binds a different key.
func structuralKeyVerdict(definedKinds ...string) func(string) censusVerdict {
	defined := map[string]bool{}
	for _, k := range definedKinds {
		defined[k] = true
	}
	return func(kind string) censusVerdict {
		if defined[kind] {
			return censusSkip
		}
		return censusCaptured
	}
}

func censusAttrs() []censusAttr {
	constVal := func(v string) func(string) string { return func(string) string { return v } }
	always := func(v censusVerdict) func(string) censusVerdict { return func(string) censusVerdict { return v } }
	return []censusAttr{
		{
			key: "precision", val: constVal(`3`),
			// Bare precision (no decimal logical alongside) is stray on
			// every kind: consumption requires the recognized decimal
			// carrier, decimalConsumesPrecisionScale. Its placement
			// matrix is TestMatrix_StrayPrecisionScalePlacement.
			verdict: always(censusProps), fieldLevel: true, propsVal: int64(3),
		},
		{
			key: "scale", val: constVal(`1`),
			verdict: always(censusProps), fieldLevel: true, propsVal: int64(1),
		},
		{
			key: "items", val: constVal(`"long"`),
			verdict: structuralKeyVerdict("array"), fieldLevel: true, propsVal: "long",
			surfaced: func(t *testing.T, n *avro.SchemaNode, when string) {
				t.Helper()
				if n.Items == nil || n.Items.Type != "long" {
					t.Errorf("%s: captured items not surfaced as-written on Items (got %+v)", when, n.Items)
				}
			},
		},
		{
			key: "values", val: constVal(`"long"`),
			verdict: structuralKeyVerdict("map"), fieldLevel: true, propsVal: "long",
			surfaced: func(t *testing.T, n *avro.SchemaNode, when string) {
				t.Helper()
				if n.Values == nil || n.Values.Type != "long" {
					t.Errorf("%s: captured values not surfaced as-written on Values (got %+v)", when, n.Values)
				}
			},
		},
		{
			key: "symbols", val: constVal(`["CENSUS"]`),
			verdict: structuralKeyVerdict("enum"), fieldLevel: true, propsVal: []any{"CENSUS"},
			surfaced: func(t *testing.T, n *avro.SchemaNode, when string) {
				t.Helper()
				if !reflect.DeepEqual(n.Symbols, []string{"CENSUS"}) {
					t.Errorf("%s: captured symbols not surfaced as-written (got %v)", when, n.Symbols)
				}
			},
		},
		{
			key: "size", val: constVal(`4`),
			verdict: structuralKeyVerdict("fixed"), fieldLevel: true, propsVal: int64(4),
			surfaced: func(t *testing.T, n *avro.SchemaNode, when string) {
				t.Helper()
				if n.Size != 4 {
					t.Errorf("%s: captured size not surfaced as-written (got %d)", when, n.Size)
				}
			},
		},
		{
			key: "fields", val: constVal(`[{"name":"cf","type":"int"}]`),
			verdict: structuralKeyVerdict("record", "error"), fieldLevel: true,
			propsVal: []any{map[string]any{"name": "cf", "type": "int"}},
			surfaced: func(t *testing.T, n *avro.SchemaNode, when string) {
				t.Helper()
				if len(n.Fields) != 1 || n.Fields[0].Name != "cf" {
					t.Errorf("%s: captured fields not surfaced as-written (got %v)", when, n.Fields)
				}
			},
		},
		{
			// order is a field attribute, and no type-level kind consumes it.
			// No SchemaNode field exists for it to land on, so Props is its
			// only surface. Java keeps it as a schema property on every kind:
			// SCHEMA_RESERVED omits it (Schema.java:175-176), and ENUM_RESERVED
			// adds only "default" (:178-180). fastavro 1.12.2 keeps it on
			// every kind too (executed).
			key: "order", val: constVal(`"ascending"`),
			verdict: always(censusProps), fieldLevel: false, propsVal: "ascending",
		},
		{
			// default is a field attribute plus the enum-level evolution
			// default, defined there and membership-validated per #54;
			// that is the census's "enum-default" attribute. Every other
			// type-level placement binds nothing and has no SchemaNode
			// field, so it rides to Props. Java's ENUM_RESERVED is the
			// same split.
			key: "default",
			val: func(kind string) string {
				switch kind {
				case "null":
					return `null`
				case "boolean":
					return `true`
				case "int", "long":
					return `3`
				case "float", "double":
					return `1.5`
				case "string", "bytes":
					return `"s"`
				case "fixed":
					return `"AAAA"`
				case "record", "error", "map":
					return `{}`
				case "array":
					return `[]`
				}
				return `null`
			},
			verdict: func(kind string) censusVerdict {
				if kind == "enum" {
					return censusSkip // enum-default: defined, #54-validated
				}
				return censusProps
			},
			fieldLevel: false,
			propsValFor: func(kind string) any {
				switch kind {
				case "null":
					return nil
				case "boolean":
					return true
				case "int", "long":
					return int64(3)
				case "float", "double":
					return 1.5
				case "string", "bytes":
					return "s"
				case "fixed":
					return "AAAA"
				case "record", "error", "map":
					return map[string]any{}
				case "array":
					return []any{}
				}
				return nil
			},
		},
		{
			// aliases are defined on named kinds (any string accepted, #27)
			// and on fields. On unnamed kinds we capture them, and they
			// surface as-written on SchemaNode.Aliases.
			key: "aliases", val: constVal(`["CensusAlias"]`),
			verdict: func(kind string) censusVerdict {
				if censusNamedKinds[kind] {
					return censusSkip
				}
				return censusCaptured
			},
			fieldLevel: false,
			surfaced: func(t *testing.T, n *avro.SchemaNode, when string) {
				t.Helper()
				if !reflect.DeepEqual(n.Aliases, []string{"CensusAlias"}) {
					t.Errorf("%s: captured aliases not surfaced as-written (got %v)", when, n.Aliases)
				}
			},
		},
		{
			// namespace is defined on named kinds. On primitives and on the
			// unnamed containers (array, map) it is inert metadata. It is
			// accepted and surfaced as-written on SchemaNode.Namespace, never
			// consulted for name scoping, and children keep the enclosing
			// scope. The parser's rule and fastavro's
			// executed behavior agree, and
			// TestMatrix_AttributePlacementNamespaceInert pins the scoping.
			// Java treats it as reserved-and-ignored on every schema object
			// (SCHEMA_RESERVED, Schema.java).
			key: "namespace", val: constVal(`"census.ns"`),
			verdict: func(kind string) censusVerdict {
				if censusNamedKinds[kind] {
					return censusSkip
				}
				return censusCaptured
			},
			fieldLevel: true, propsVal: "census.ns",
			surfaced: func(t *testing.T, n *avro.SchemaNode, when string) {
				t.Helper()
				if n.Namespace != "census.ns" {
					t.Errorf("%s: captured namespace not surfaced as-written (got %q)", when, n.Namespace)
				}
			},
		},
		{
			// name is defined on named kinds. Everywhere else it is inert
			// metadata, as namespace above: accepted, carried as written on
			// SchemaNode.Name, and it defines and scopes nothing. The parser,
			// Java (SCHEMA_RESERVED), and fastavro agree, and
			// TestMatrix_AttributePlacementNamespaceInert pins the scoping. A
			// field's name is defined, so there is no field-level cell.
			key: "name", val: constVal(`"census.Stray"`),
			verdict: func(kind string) censusVerdict {
				if censusNamedKinds[kind] {
					return censusSkip
				}
				return censusCaptured
			},
			fieldLevel: false,
			surfaced: func(t *testing.T, n *avro.SchemaNode, when string) {
				t.Helper()
				if n.Name != "census.Stray" {
					t.Errorf("%s: captured name not surfaced as-written (got %q)", when, n.Name)
				}
			},
		},
		{
			// A recognized logical on a kind it is not valid for soft-drops
			// off the wire codec (raw encoding). The metadata keeps the
			// as-written spelling in Props and in LogicalType. date is
			// defined on int only.
			key: "logicalType", val: constVal(`"date"`),
			verdict: func(kind string) censusVerdict {
				if kind == "int" {
					return censusSkip
				}
				return censusProps
			},
			propsVal: "date",
			// Field-level logicalType is the #33 lift family, netted by the
			// feature-by-walker harness's field-logical rows.
			fieldLevel: false,
			surfaced: func(t *testing.T, n *avro.SchemaNode, when string) {
				t.Helper()
				if n.LogicalType != "date" {
					t.Errorf("%s: soft-dropped logicalType not surfaced as-written (got %q)", when, n.LogicalType)
				}
			},
		},
	}
}

// censusTypeSchema builds a type-level cell schema; withAttr=false builds
// the stray-free twin.
func censusTypeSchema(kind, key, val string, withAttr bool) string {
	attr := ""
	if withAttr {
		attr = fmt.Sprintf(`,%q:%s`, key, val)
	}
	switch kind {
	case "fixed":
		return fmt.Sprintf(`{"type":"fixed","name":"CF","size":8%s}`, attr)
	case "enum":
		return fmt.Sprintf(`{"type":"enum","name":"CE","symbols":["A","B"]%s}`, attr)
	case "record":
		return fmt.Sprintf(`{"type":"record","name":"CR","fields":[{"name":"x","type":"int"}]%s}`, attr)
	case "error":
		return fmt.Sprintf(`{"type":"error","name":"CErr","fields":[{"name":"x","type":"int"}]%s}`, attr)
	case "array":
		return fmt.Sprintf(`{"type":"array","items":"int"%s}`, attr)
	case "map":
		return fmt.Sprintf(`{"type":"map","values":"int"%s}`, attr)
	default:
		return fmt.Sprintf(`{"type":%q%s}`, kind, attr)
	}
}

// censusFieldType spells the field's type for a field-level cell: bare
// strings for primitives, nested objects for complex kinds, and a JSON array
// for union. It never uses a lift-eligible flat spelling.
func censusFieldType(kind string) string {
	switch kind {
	case "fixed":
		return `{"type":"fixed","name":"CF","size":8}`
	case "enum":
		return `{"type":"enum","name":"CE","symbols":["A","B"]}`
	case "record":
		return `{"type":"record","name":"Inner","fields":[{"name":"x","type":"int"}]}`
	case "error":
		return `{"type":"error","name":"IErr","fields":[{"name":"x","type":"int"}]}`
	case "array":
		return `{"type":"array","items":"int"}`
	case "map":
		return `{"type":"map","values":"int"}`
	case "union":
		return `["null","int"]`
	default:
		return fmt.Sprintf("%q", kind)
	}
}

func censusFieldSchema(kind, key, val string, withAttr bool) string {
	attr := ""
	if withAttr {
		attr = fmt.Sprintf(`,%q:%s`, key, val)
	}
	return fmt.Sprintf(`{"type":"record","name":"Host","fields":[{"name":"a","type":%s%s}]}`, censusFieldType(kind), attr)
}

// censusValue returns a wire-encodable value for the kind.
func censusValue(kind string) any {
	switch kind {
	case "null":
		return nil
	case "boolean":
		return true
	case "int":
		return int32(7)
	case "long":
		return int64(7)
	case "float":
		return float32(1.5)
	case "double":
		return float64(1.5)
	case "string":
		return "s"
	case "bytes":
		return []byte{1, 2}
	case "fixed":
		return []byte{1, 2, 3, 4, 5, 6, 7, 8}
	case "enum":
		return "A"
	case "record", "error":
		return map[string]any{"x": int32(7)}
	case "array":
		return []int32{1, 2}
	case "map":
		return map[string]any{"k": int32(1)}
	case "union":
		return int32(7)
	}
	panic("unknown kind " + kind)
}

// assertCensusInert asserts the wire, canonical form, and Rabin fingerprint
// are identical to the stray-free twin, and that String() reparse and
// Root().Schema() rebuild stay canonical-stable.
func assertCensusInert(t *testing.T, s *avro.Schema, twinSrc string, value any) {
	t.Helper()
	twin, err := avro.Parse(twinSrc)
	if err != nil {
		t.Fatalf("twin Parse(%s): %v", twinSrc, err)
	}
	enc, err := s.AppendEncode(nil, value)
	if err != nil {
		t.Fatalf("AppendEncode: %v", err)
	}
	twinEnc, err := twin.AppendEncode(nil, value)
	if err != nil {
		t.Fatalf("twin AppendEncode: %v", err)
	}
	if !bytes.Equal(enc, twinEnc) {
		t.Errorf("wire diverges from stray-free twin:\n got %x\nwant %x", enc, twinEnc)
	}
	if !bytes.Equal(s.Canonical(), twin.Canonical()) {
		t.Errorf("Canonical diverges from stray-free twin:\n got %s\nwant %s", s.Canonical(), twin.Canonical())
	}
	if got, want := s.Fingerprint(avro.NewRabin()), twin.Fingerprint(avro.NewRabin()); !bytes.Equal(got, want) {
		t.Errorf("Rabin diverges from stray-free twin: got %x want %x", got, want)
	}
	s2, err := avro.Parse(s.String())
	if err != nil {
		t.Fatalf("String() reparse: %v", err)
	}
	if !bytes.Equal(s2.Canonical(), s.Canonical()) {
		t.Errorf("String() reparse changed Canonical: %s -> %s", s.Canonical(), s2.Canonical())
	}
	root := s.Root()
	rb, err := root.Schema()
	if err != nil {
		t.Fatalf("Root().Schema() rebuild: %v", err)
	}
	if !bytes.Equal(rb.Canonical(), s.Canonical()) {
		t.Errorf("rebuild changed Canonical: %s -> %s", s.Canonical(), rb.Canonical())
	}
}

func TestMatrix_AttributePlacementCensus(t *testing.T) {
	for _, attr := range censusAttrs() {
		for _, kind := range censusKinds {
			verdict := attr.verdict(kind)
			if verdict == censusSkip {
				continue
			}
			t.Run("type/"+attr.key+"/"+kind, func(t *testing.T) {
				val := attr.val(kind)
				src := censusTypeSchema(kind, attr.key, val, true)
				s, err := avro.Parse(src)
				if err != nil {
					t.Fatalf("Parse(%s): %v", src, err)
				}

				root := s.Root()
				if verdict == censusProps {
					want := map[string]any{attr.key: attr.propsValue(kind)}
					if !reflect.DeepEqual(root.Props, want) {
						t.Errorf("Props = %#v; want %#v", root.Props, want)
					}
					if attr.surfaced != nil {
						attr.surfaced(t, root, "parsed")
					}
				} else {
					if _, ok := root.Props[attr.key]; ok {
						t.Errorf("captured reserved key %q leaked into Props: %#v", attr.key, root.Props)
					}
					if attr.surfaced != nil {
						attr.surfaced(t, root, "parsed")
					}
				}
				if attr.key != "precision" && attr.key != "scale" {
					if root.Precision != 0 || root.Scale != 0 {
						t.Errorf("Precision/Scale = %d/%d; want 0/0", root.Precision, root.Scale)
					}
				}
				assertCensusInert(t, s, censusTypeSchema(kind, attr.key, val, false), censusValue(kind))
			})
		}

		if !attr.fieldLevel {
			continue
		}
		for _, kind := range append(append([]string{}, censusKinds...), "union") {
			t.Run("field/"+attr.key+"/"+kind, func(t *testing.T) {
				val := attr.val(kind)
				src := censusFieldSchema(kind, attr.key, val, true)
				s, err := avro.Parse(src)
				if err != nil {
					t.Fatalf("Parse(%s): %v", src, err)
				}
				f := s.Root().Fields[0]
				want := map[string]any{attr.key: attr.propsValue(kind)}
				if !reflect.DeepEqual(f.Props, want) {
					t.Errorf("field Props = %#v; want %#v", f.Props, want)
				}
				if f.Type.Precision != 0 || f.Type.Scale != 0 || len(f.Type.Props) != 0 {
					t.Errorf("field's type node polluted: Precision=%d Scale=%d Props=%#v",
						f.Type.Precision, f.Type.Scale, f.Type.Props)
				}
				assertCensusInert(t, s, censusFieldSchema(kind, attr.key, val, false),
					map[string]any{"a": censusValue(kind)})
			})
		}
	}
}

// strayScopeAttrs are the attributes a walker could mistake for a namespace
// scope on an unnamed kind. Either one, taken as a scope, puts a child in x.
var strayScopeAttrs = []struct{ key, val string }{
	{"namespace", "x"},
	{"name", "x.Box"},
}

// A stray "namespace" or dotted "name" attribute on an array/map does NOT open
// a namespace scope. Named types defined under it register in the enclosing
// scope, and references resolve there. That holds in the parser, in the Root()
// and SchemaCache splice walkers, and in fastavro (executed: the same schema
// resolves top.Inner and rejects x.Inner). The kind-keyed scope rule
// (scopeKey) is one for all three; these cells prove that it leaves out the
// inert attributes.
func TestMatrix_AttributePlacementNamespaceInert(t *testing.T) {
	const innerCanon = `{"name":"top.Inner","type":"record","fields":[{"name":"i","type":"int"}]}`
	for _, stray := range strayScopeAttrs {
		defInner := `{"name":"f","type":{"type":"array","` + stray.key + `":"` + stray.val + `","items":
			{"type":"record","name":"Inner","fields":[{"name":"i","type":"int"}]}}}`

		t.Run(stray.key+"/same-parse-enclosing-scope-resolves", func(t *testing.T) {
			src := `{"type":"record","name":"top.R","fields":[` + defInner + `,{"name":"g","type":"top.Inner"}]}`
			s, err := avro.Parse(src)
			if err != nil {
				t.Fatalf("enclosing-scope reference must resolve (the stray attribute is inert): %v", err)
			}
			items := s.Root().Fields[0].Type.Items
			if items.Namespace != "top" {
				t.Errorf("Root() scoped the nested record under %q, want top", items.Namespace)
			}
			sub, err := items.Schema()
			if err != nil {
				t.Fatalf("extracting the nested record: %v", err)
			}
			if got := string(sub.Canonical()); got != innerCanon {
				t.Errorf("extracted subtree %s, want %s", got, innerCanon)
			}
		})
		t.Run(stray.key+"/same-parse-attr-scope-dangles", func(t *testing.T) {
			src := `{"type":"record","name":"top.R","fields":[` + defInner + `,{"name":"g","type":"x.Inner"}]}`
			if _, err := avro.Parse(src); err == nil {
				t.Fatalf("x.Inner resolved: the stray attribute scoped a child")
			}
		})
		t.Run(stray.key+"/cross-parse-cache-splice-enclosing-scope", func(t *testing.T) {
			var c avro.SchemaCache
			if _, err := c.Parse(`{"type":"record","name":"top.R","fields":[` + defInner + `]}`); err != nil {
				t.Fatalf("parse-1: %v", err)
			}
			s, err := c.Parse(`{"type":"record","name":"top.R2","fields":[{"name":"g","type":"top.Inner"}]}`)
			if err != nil {
				t.Fatalf("cross-parse reference to the enclosing-scoped fullname must splice: %v", err)
			}
			if _, err := avro.Parse(s.String()); err != nil {
				t.Fatalf("spliced String() must be self-contained: %v", err)
			}
			if _, err := c.Parse(`{"type":"record","name":"top.R3","fields":[{"name":"g","type":"x.Inner"}]}`); err == nil {
				t.Fatalf("x.Inner spliced: a cache walker scoped a child by the stray attribute")
			}
		})
	}
	t.Run("stray-name-cannot-define", func(t *testing.T) {
		// A stray "name" on a container parses as inert metadata and cannot
		// become a definition, in the same parse or across the cache.
		const arr = `{"name":"f","type":{"type":"array","items":"int","name":"strayName"}}`
		if _, err := avro.Parse(`{"type":"record","name":"R","fields":[` + arr + `,{"name":"g","type":"strayName"}]}`); err == nil {
			t.Fatalf("strayName resolved: a stray name on an array defined a type")
		}
		var c avro.SchemaCache
		if _, err := c.Parse(`{"type":"record","name":"R","fields":[` + arr + `]}`); err != nil {
			t.Fatalf("stray name on an array: %v", err)
		}
		if _, err := c.Parse(`{"type":"record","name":"R2","fields":[{"name":"g","type":"strayName"}]}`); err == nil {
			t.Fatalf("strayName spliced: a cache walker registered a stray name")
		}
	})
	t.Run("name-does-not-shadow-a-definition", func(t *testing.T) {
		for _, stray := range []string{
			`{"type":"array","name":"top.Inner","items":"int"}`,
			`{"type":"map","name":"top.Inner","values":"int"}`,
			`{"type":"int","name":"top.Inner"}`,
		} {
			s, err := avro.Parse(`{"type":"record","name":"top.R","fields":[
				{"name":"a","type":{"type":"record","name":"Inner","fields":[{"name":"i","type":"int"}]}},
				{"name":"b","type":` + stray + `},
				{"name":"c","type":"top.Inner"}]}`)
			if err != nil {
				t.Fatalf("%s: %v", stray, err)
			}
			ref, err := s.Root().Fields[2].Type.Schema()
			if err != nil {
				t.Fatalf("%s: extracting the reference: %v", stray, err)
			}
			if got := string(ref.Canonical()); got != innerCanon {
				t.Errorf("%s: Root() resolved top.Inner to %s, want the record", stray, got)
			}
		}
	})
	t.Run("undotted-name-keeps-namespace-as-written", func(t *testing.T) {
		for _, stray := range []string{
			`{"type":"array","name":"Box","items":"int"}`,
			`{"type":"map","name":"Box","values":"int"}`,
			`{"type":"int","name":"Box"}`,
		} {
			s := avro.MustParse(`{"type":"record","name":"top.R","fields":[{"name":"f","type":` + stray + `}]}`)
			if got := s.Root().Fields[0].Type.Namespace; got != "" {
				t.Errorf("%s: Root() Namespace %q, want the empty namespace as written", stray, got)
			}
		}
	})
}

// The capture-drop family (#63). A named type spelled inside a structural key
// that its carrier's kind does not bind ({"type":"int","items":{...record
// D...}}, or the same "items" on a map) is invisible to the parser, so a
// same-parse reference does not resolve. The walkers agree: the metadata tree
// surfaces the subtree as-written, the SchemaCache walkers never collect D
// for cross-parse splicing, and walker-parity (the tombstoned B7 rule) holds
// for the dropped shape.
//
// The carrier axis is every census kind crossed with every structural key it
// does not bind and whose body is a schema. A carrier that bound the stray
// key would define D, and the reference below would resolve.
func TestMatrix_AttributePlacementDroppedSubtreeAgreement(t *testing.T) {
	binds := map[string]string{"array": "items", "map": "values", "record": "fields", "error": "fields"}
	const defD = `{"type":"record","name":"D","fields":[{"name":"d","type":"int"}]}`
	cells := 0
	for _, kind := range censusKinds {
		for _, key := range []string{"items", "values", "fields"} {
			if binds[kind] == key {
				continue
			}
			body := defD
			if key == "fields" {
				body = `[{"name":"x","type":` + defD + `}]`
			}
			dropped := `{"name":"f","type":` + censusTypeSchema(kind, key, body, true) + `}`
			clean := `{"name":"f","type":` + censusTypeSchema(kind, key, body, false) + `}`
			cells++
			t.Run(kind+"/"+key, func(t *testing.T) {
				// The carrier parses, and the stray definition is on no
				// surface that binds a name.
				alone := `{"type":"record","name":"Outer","fields":[` + dropped + `]}`
				s, err := avro.Parse(alone)
				if err != nil {
					t.Fatalf("the carrier must parse with the stray key inert: %v", err)
				}
				twin := avro.MustParse(`{"type":"record","name":"Outer","fields":[` + clean + `]}`)
				if !bytes.Equal(s.Canonical(), twin.Canonical()) {
					t.Errorf("the stray definition reached the canonical form:\n got %s\nwant %s", s.Canonical(), twin.Canonical())
				}
				if strings.Contains(string(s.Canonical()), `"D"`) {
					t.Errorf("the canonical form names the stray definition: %s", s.Canonical())
				}
				// The metadata tree is the one surface that carries the
				// subtree, as written.
				carrier := s.Root().Fields[0].Type
				var surfaced *avro.SchemaNode
				switch key {
				case "items":
					surfaced = carrier.Items
				case "values":
					surfaced = carrier.Values
				case "fields":
					if len(carrier.Fields) == 1 {
						surfaced = &carrier.Fields[0].Type
					}
				}
				if surfaced == nil || surfaced.Name != "D" {
					t.Errorf("Root() does not carry the stray %q subtree as written: %+v", key, carrier)
				}

				// A same-parse reference to D does not resolve.
				src := `{"type":"record","name":"Outer","fields":[` + dropped + `,{"name":"g","type":"D"}]}`
				if _, err := avro.Parse(src); err == nil {
					t.Errorf("a definition inside a dropped subtree resolved in the parser")
				}
				// A real D defined after the carrier is the one a
				// reference binds.
				real := `{"type":"record","name":"D","fields":[{"name":"real","type":"string"}]}`
				both, err := avro.Parse(`{"type":"record","name":"Outer","fields":[` + dropped + `,{"name":"g","type":` + real + `},{"name":"h","type":"D"}]}`)
				if err != nil {
					t.Fatalf("a real definition after the stray one must parse: %v", err)
				}
				bothTwin := avro.MustParse(`{"type":"record","name":"Outer","fields":[` + clean + `,{"name":"g","type":` + real + `},{"name":"h","type":"D"}]}`)
				if !bytes.Equal(both.Canonical(), bothTwin.Canonical()) {
					t.Errorf("the stray definition shadowed the real one:\n got %s\nwant %s", both.Canonical(), bothTwin.Canonical())
				}

				// A cross-parse reference through a SchemaCache does not
				// resolve either.
				var cache avro.SchemaCache
				if _, err := cache.Parse(alone); err != nil {
					t.Fatalf("cache parse-1: %v", err)
				}
				if _, err := cache.Parse(`{"type":"record","name":"O2","fields":[{"name":"g","type":"D"}]}`); err == nil {
					t.Errorf("a cache walker collected a definition from a dropped subtree")
				}
			})
		}
	}
	// 14 kinds x 3 schema-bodied keys, less the 4 a kind binds.
	if cells != 38 {
		t.Fatalf("drove %d cells, want 38: the carrier axis lost a member", cells)
	}
}

// TestDifferentialFastavroAttributePlacement executes every census cell
// against fastavro's parser, which accepts every placement, as we do,
// including another kind's structural key on a container and the
// name/namespace-on-unnamed cells. Runs with AVRO_FASTAVRO_PYTHON, like every
// differential.
func TestDifferentialFastavroAttributePlacement(t *testing.T) {
	o := startOracle(t)
	check := func(t *testing.T, src string) {
		t.Helper()
		resp := o.call(oracleJob{Op: "parse", Schema: json.RawMessage(src)})
		if !resp.OK {
			t.Errorf("fastavro rejected a schema twmb accepts: %s\n%s", resp.Err, src)
		}
	}
	for _, attr := range censusAttrs() {
		for _, kind := range censusKinds {
			verdict := attr.verdict(kind)
			if verdict == censusSkip {
				continue
			}
			t.Run("type/"+attr.key+"/"+kind, func(t *testing.T) {
				src := censusTypeSchema(kind, attr.key, attr.val(kind), true)
				check(t, src)
				// A structural key on a kind that does not bind it must
				// be absent from the canonical form, ours and the one
				// fastavro computes.
				switch attr.key {
				case "fields", "items", "values", "symbols", "size":
					s, err := avro.Parse(src)
					if err != nil {
						t.Fatalf("Parse(%s): %v", src, err)
					}
					resp := o.call(oracleJob{Op: "canonical", Schema: json.RawMessage(src)})
					if !resp.OK {
						t.Fatalf("fastavro canonical failed for %s: %s", src, resp.Err)
					}
					if got := string(s.Canonical()); got != resp.Canonical {
						t.Errorf("canonical form differs from fastavro for %s:\n twmb     %s\n fastavro %s", src, got, resp.Canonical)
					}
				}
			})
		}
		if !attr.fieldLevel {
			continue
		}
		for _, kind := range append(append([]string{}, censusKinds...), "union") {
			t.Run("field/"+attr.key+"/"+kind, func(t *testing.T) {
				check(t, censusFieldSchema(kind, attr.key, attr.val(kind), true))
			})
		}
	}

	// Scoping calibration (executed): a stray namespace or dotted name on an
	// array does not scope in fastavro either. The enclosing-scope fullname
	// resolves, the attribute-scope one does not.
	for _, stray := range strayScopeAttrs {
		t.Run("namespace-scoping/"+stray.key, func(t *testing.T) {
			def := `{"name":"f","type":{"type":"array","` + stray.key + `":"` + stray.val + `","items":{"type":"record","name":"Inner","fields":[{"name":"i","type":"int"}]}}}`
			ok := o.call(oracleJob{Op: "parse", Schema: json.RawMessage(`{"type":"record","name":"top.R","fields":[` + def + `,{"name":"g","type":"top.Inner"}]}`)})
			if !ok.OK {
				t.Errorf("fastavro: enclosing-scope reference should resolve: %s", ok.Err)
			}
			bad := o.call(oracleJob{Op: "parse", Schema: json.RawMessage(`{"type":"record","name":"top.R","fields":[` + def + `,{"name":"g","type":"x.Inner"}]}`)})
			if bad.OK {
				t.Errorf("fastavro: attribute-scope reference resolved: a stray %s on an array scopes there now; recalibrate", stray.key)
			}
		})
	}
}

// ---------- reserved_attribute_matrix_test.go ----------

// ---------------------------------------------------------------------------
// The reserved-attribute enumeration.
//
// The question is a class, not a list of remembered cases. Take a reserved
// attribute A with body shape B at level L on kind K: what is the outcome on
// every surface? Our corpus is that cross product, and every expected value in
// it came from the reference implementations, not from this package. An
// expectation copied from the code under test asserts only that nothing
// changed, which is what let each of these families drift.
//
// How each expectation was obtained, and how to redo it:
//
//   - Apache Avro (Java) is a source-derived model of Schema.java on
//     apache/avro:main, because the check runs without a JVM. Every rule
//     carries the line it came from, and we validate the model against the
//     already-adjudicated cells before using any of its new answers. The rules
//     that matter most are the emission conditions, which differ per
//     attribute: doc emits when non-null (:1039/:1154/:1367/:1062), and
//     aliases when non-empty (:886/:1070). order is decided on the JSON node
//     (:1895-1897), and anything absent from SCHEMA_RESERVED (:175-176)
//     survives through parseProperties (:1983).
//   - fastavro 1.12.2 was executed per cell.
//   - Where the two disagree, the expectation is one of *their* answers and
//     the provenance table records which. We never invent a third.
//   - Where neither can adjudicate, the standing rulings govern and the
//     provenance says so. The case in point is a stray structural key, which
//     has no analogue in either.
//   - Where neither reference has the placement at all, placement authority
//     decides: whichever reference actually has it governs, for the empty and
//     the non-empty body alike. Where neither has it, our own adjudicated
//     posture governs, and the provenance says so.
//
// Every cell the enumeration produces is now settled. The unruled code stays
// in the vocabulary because a later round widening an axis will produce cells
// nothing rules yet. What may not happen is a cell quietly acquiring today's
// behavior as its expectation.
//
// We read the surfaces through the rebuild (Root().Schema()), because that is
// the one that loses things. String() is the schema's own source text, and it
// carries every written key whatever the parse did. Asking it would report
// every accepted cell as preserved and prove nothing.
// ---------------------------------------------------------------------------

// Outcome codes, one character per body class in reservedBodyClasses order.
const (
	outReject  = 'R' // the parse rejects
	outKeep    = 'K' // the attribute survives to the rebuild
	outDropped = 'D' // accepted, and the attribute reaches no surface
	outAbsent  = 'A' // nothing was written
	outUnruled = '?' // recorded, not asserted: see the header
	outNA      = '-' // the body class does not apply to this attribute
)

var reservedBodyClasses = []string{"absent", "valid", "zero", "null", "wrong", "quoted"}

var reservedAttrs = []string{"type", "name", "namespace", "doc", "aliases", "fields",
	"items", "values", "symbols", "size", "default", "order", "logicalType",
	"precision", "scale"}

var reservedKinds = []string{"null", "boolean", "int", "long", "float", "double",
	"bytes", "string", "record", "error", "enum", "array", "map", "fixed"}

// reservedCellRow is one (attribute, level, kind) row; Outcomes holds one code
// per body class, in reservedBodyClasses order.
type reservedCellRow struct {
	Attr     string
	Level    string
	Kind     string
	Outcomes string
}

var reservedCellTable = []reservedCellRow{
	{"type", "type", "null", "RKRRR-"},
	{"type", "type", "boolean", "RKRRR-"},
	{"type", "type", "int", "RKRRR-"},
	{"type", "type", "long", "RKRRR-"},
	{"type", "type", "float", "RKRRR-"},
	{"type", "type", "double", "RKRRR-"},
	{"type", "type", "bytes", "RKRRR-"},
	{"type", "type", "string", "RKRRR-"},
	{"type", "type", "record", "RKRRR-"},
	{"type", "type", "error", "RKRRR-"},
	{"type", "type", "enum", "RKRRR-"},
	{"type", "type", "array", "RKRRR-"},
	{"type", "type", "map", "RKRRR-"},
	{"type", "type", "fixed", "RKRRR-"},
	{"type", "field", "null", "RKRRR-"},
	{"type", "field", "boolean", "RKRRR-"},
	{"type", "field", "int", "RKRRR-"},
	{"type", "field", "long", "RKRRR-"},
	{"type", "field", "float", "RKRRR-"},
	{"type", "field", "double", "RKRRR-"},
	{"type", "field", "bytes", "RKRRR-"},
	{"type", "field", "string", "RKRRR-"},
	{"type", "field", "record", "RRRRR-"},
	{"type", "field", "error", "RRRRR-"},
	{"type", "field", "enum", "RRRRR-"},
	{"type", "field", "array", "RRRRR-"},
	{"type", "field", "map", "RRRRR-"},
	{"type", "field", "fixed", "RRRRR-"},
	{"name", "type", "null", "AKKKK-"},
	{"name", "type", "boolean", "AKKKK-"},
	{"name", "type", "int", "AKKKK-"},
	{"name", "type", "long", "AKKKK-"},
	{"name", "type", "float", "AKKKK-"},
	{"name", "type", "double", "AKKKK-"},
	{"name", "type", "bytes", "AKKKK-"},
	{"name", "type", "string", "AKKKK-"},
	{"name", "type", "record", "RKRRR-"},
	{"name", "type", "error", "RKRRR-"},
	{"name", "type", "enum", "RKRRR-"},
	{"name", "type", "array", "AKKKK-"},
	{"name", "type", "map", "AKKKK-"},
	{"name", "type", "fixed", "RKRRR-"},
	{"name", "field", "null", "RKRRR-"},
	{"name", "field", "boolean", "RKRRR-"},
	{"name", "field", "int", "RKRRR-"},
	{"name", "field", "long", "RKRRR-"},
	{"name", "field", "float", "RKRRR-"},
	{"name", "field", "double", "RKRRR-"},
	{"name", "field", "bytes", "RKRRR-"},
	{"name", "field", "string", "RKRRR-"},
	{"name", "field", "record", "RKRRR-"},
	{"name", "field", "error", "RKRRR-"},
	{"name", "field", "enum", "RKRRR-"},
	{"name", "field", "array", "RKRRR-"},
	{"name", "field", "map", "RKRRR-"},
	{"name", "field", "fixed", "RKRRR-"},
	{"namespace", "type", "null", "AKKKK-"},
	{"namespace", "type", "boolean", "AKKKK-"},
	{"namespace", "type", "int", "AKKKK-"},
	{"namespace", "type", "long", "AKKKK-"},
	{"namespace", "type", "float", "AKKKK-"},
	{"namespace", "type", "double", "AKKKK-"},
	{"namespace", "type", "bytes", "AKKKK-"},
	{"namespace", "type", "string", "AKKKK-"},
	{"namespace", "type", "record", "AKDRR-"},
	{"namespace", "type", "error", "AKDRR-"},
	{"namespace", "type", "enum", "AKDRR-"},
	{"namespace", "type", "array", "AKKKK-"},
	{"namespace", "type", "map", "AKKKK-"},
	{"namespace", "type", "fixed", "AKDRR-"},
	{"namespace", "field", "null", "AKKKK-"},
	{"namespace", "field", "boolean", "AKKKK-"},
	{"namespace", "field", "int", "AKKKK-"},
	{"namespace", "field", "long", "AKKKK-"},
	{"namespace", "field", "float", "AKKKK-"},
	{"namespace", "field", "double", "AKKKK-"},
	{"namespace", "field", "bytes", "AKKKK-"},
	{"namespace", "field", "string", "AKKKK-"},
	{"namespace", "field", "record", "AKKKK-"},
	{"namespace", "field", "error", "AKKKK-"},
	{"namespace", "field", "enum", "AKKKK-"},
	{"namespace", "field", "array", "AKKKK-"},
	{"namespace", "field", "map", "AKKKK-"},
	{"namespace", "field", "fixed", "AKKKK-"},
	{"doc", "type", "null", "AKKDD-"},
	{"doc", "type", "boolean", "AKKDD-"},
	{"doc", "type", "int", "AKKDD-"},
	{"doc", "type", "long", "AKKDD-"},
	{"doc", "type", "float", "AKKDD-"},
	{"doc", "type", "double", "AKKDD-"},
	{"doc", "type", "bytes", "AKKDD-"},
	{"doc", "type", "string", "AKKDD-"},
	{"doc", "type", "record", "AKKDD-"},
	{"doc", "type", "error", "AKKDD-"},
	{"doc", "type", "enum", "AKKDD-"},
	{"doc", "type", "array", "AKKDD-"},
	{"doc", "type", "map", "AKKDD-"},
	{"doc", "type", "fixed", "AKKDD-"},
	{"doc", "field", "null", "AKKDD-"},
	{"doc", "field", "boolean", "AKKDD-"},
	{"doc", "field", "int", "AKKDD-"},
	{"doc", "field", "long", "AKKDD-"},
	{"doc", "field", "float", "AKKDD-"},
	{"doc", "field", "double", "AKKDD-"},
	{"doc", "field", "bytes", "AKKDD-"},
	{"doc", "field", "string", "AKKDD-"},
	{"doc", "field", "record", "AKKDD-"},
	{"doc", "field", "error", "AKKDD-"},
	{"doc", "field", "enum", "AKKDD-"},
	{"doc", "field", "array", "AKKDD-"},
	{"doc", "field", "map", "AKKDD-"},
	{"doc", "field", "fixed", "AKKDD-"},
	{"aliases", "type", "null", "AKKKK-"},
	{"aliases", "type", "boolean", "AKKKK-"},
	{"aliases", "type", "int", "AKKKK-"},
	{"aliases", "type", "long", "AKKKK-"},
	{"aliases", "type", "float", "AKKKK-"},
	{"aliases", "type", "double", "AKKKK-"},
	{"aliases", "type", "bytes", "AKKKK-"},
	{"aliases", "type", "string", "AKKKK-"},
	{"aliases", "type", "record", "AKDRR-"},
	{"aliases", "type", "error", "AKDRR-"},
	{"aliases", "type", "enum", "AKDRR-"},
	{"aliases", "type", "array", "AKKKK-"},
	{"aliases", "type", "map", "AKKKK-"},
	{"aliases", "type", "fixed", "AKDRR-"},
	{"aliases", "field", "null", "AKDRR-"},
	{"aliases", "field", "boolean", "AKDRR-"},
	{"aliases", "field", "int", "AKDRR-"},
	{"aliases", "field", "long", "AKDRR-"},
	{"aliases", "field", "float", "AKDRR-"},
	{"aliases", "field", "double", "AKDRR-"},
	{"aliases", "field", "bytes", "AKDRR-"},
	{"aliases", "field", "string", "AKDRR-"},
	{"aliases", "field", "record", "AKDRR-"},
	{"aliases", "field", "error", "AKDRR-"},
	{"aliases", "field", "enum", "AKDRR-"},
	{"aliases", "field", "array", "AKDRR-"},
	{"aliases", "field", "map", "AKDRR-"},
	{"aliases", "field", "fixed", "AKDRR-"},
	{"fields", "type", "null", "AKKKK-"},
	{"fields", "type", "boolean", "AKKKK-"},
	{"fields", "type", "int", "AKKKK-"},
	{"fields", "type", "long", "AKKKK-"},
	{"fields", "type", "float", "AKKKK-"},
	{"fields", "type", "double", "AKKKK-"},
	{"fields", "type", "bytes", "AKKKK-"},
	{"fields", "type", "string", "AKKKK-"},
	{"fields", "type", "record", "RKKRR-"},
	{"fields", "type", "error", "RKKRR-"},
	{"fields", "type", "enum", "AKKKK-"},
	{"fields", "type", "array", "AKKKK-"},
	{"fields", "type", "map", "AKKKK-"},
	{"fields", "type", "fixed", "AKKKK-"},
	{"fields", "field", "null", "AKKKK-"},
	{"fields", "field", "boolean", "AKKKK-"},
	{"fields", "field", "int", "AKKKK-"},
	{"fields", "field", "long", "AKKKK-"},
	{"fields", "field", "float", "AKKKK-"},
	{"fields", "field", "double", "AKKKK-"},
	{"fields", "field", "bytes", "AKKKK-"},
	{"fields", "field", "string", "AKKKK-"},
	{"fields", "field", "record", "AKKKK-"},
	{"fields", "field", "error", "AKKKK-"},
	{"fields", "field", "enum", "AKKKK-"},
	{"fields", "field", "array", "AKKKK-"},
	{"fields", "field", "map", "AKKKK-"},
	{"fields", "field", "fixed", "AKKKK-"},
	{"items", "type", "null", "AKKKK-"},
	{"items", "type", "boolean", "AKKKK-"},
	{"items", "type", "int", "AKKKK-"},
	{"items", "type", "long", "AKKKK-"},
	{"items", "type", "float", "AKKKK-"},
	{"items", "type", "double", "AKKKK-"},
	{"items", "type", "bytes", "AKKKK-"},
	{"items", "type", "string", "AKKKK-"},
	{"items", "type", "record", "AKKKK-"},
	{"items", "type", "error", "AKKKK-"},
	{"items", "type", "enum", "AKKKK-"},
	{"items", "type", "array", "RKRRR-"},
	{"items", "type", "map", "AKKKK-"},
	{"items", "type", "fixed", "AKKKK-"},
	{"items", "field", "null", "AKKKK-"},
	{"items", "field", "boolean", "AKKKK-"},
	{"items", "field", "int", "AKKKK-"},
	{"items", "field", "long", "AKKKK-"},
	{"items", "field", "float", "AKKKK-"},
	{"items", "field", "double", "AKKKK-"},
	{"items", "field", "bytes", "AKKKK-"},
	{"items", "field", "string", "AKKKK-"},
	{"items", "field", "record", "AKKKK-"},
	{"items", "field", "error", "AKKKK-"},
	{"items", "field", "enum", "AKKKK-"},
	{"items", "field", "array", "AKKKK-"},
	{"items", "field", "map", "AKKKK-"},
	{"items", "field", "fixed", "AKKKK-"},
	{"values", "type", "null", "AKKKK-"},
	{"values", "type", "boolean", "AKKKK-"},
	{"values", "type", "int", "AKKKK-"},
	{"values", "type", "long", "AKKKK-"},
	{"values", "type", "float", "AKKKK-"},
	{"values", "type", "double", "AKKKK-"},
	{"values", "type", "bytes", "AKKKK-"},
	{"values", "type", "string", "AKKKK-"},
	{"values", "type", "record", "AKKKK-"},
	{"values", "type", "error", "AKKKK-"},
	{"values", "type", "enum", "AKKKK-"},
	{"values", "type", "array", "AKKKK-"},
	{"values", "type", "map", "RKRRR-"},
	{"values", "type", "fixed", "AKKKK-"},
	{"values", "field", "null", "AKKKK-"},
	{"values", "field", "boolean", "AKKKK-"},
	{"values", "field", "int", "AKKKK-"},
	{"values", "field", "long", "AKKKK-"},
	{"values", "field", "float", "AKKKK-"},
	{"values", "field", "double", "AKKKK-"},
	{"values", "field", "bytes", "AKKKK-"},
	{"values", "field", "string", "AKKKK-"},
	{"values", "field", "record", "AKKKK-"},
	{"values", "field", "error", "AKKKK-"},
	{"values", "field", "enum", "AKKKK-"},
	{"values", "field", "array", "AKKKK-"},
	{"values", "field", "map", "AKKKK-"},
	{"values", "field", "fixed", "AKKKK-"},
	{"symbols", "type", "null", "AKKKK-"},
	{"symbols", "type", "boolean", "AKKKK-"},
	{"symbols", "type", "int", "AKKKK-"},
	{"symbols", "type", "long", "AKKKK-"},
	{"symbols", "type", "float", "AKKKK-"},
	{"symbols", "type", "double", "AKKKK-"},
	{"symbols", "type", "bytes", "AKKKK-"},
	{"symbols", "type", "string", "AKKKK-"},
	{"symbols", "type", "record", "AKKKK-"},
	{"symbols", "type", "error", "AKKKK-"},
	{"symbols", "type", "enum", "RKKRR-"},
	{"symbols", "type", "array", "AKKKK-"},
	{"symbols", "type", "map", "AKKKK-"},
	{"symbols", "type", "fixed", "AKKKK-"},
	{"symbols", "field", "null", "AKKKK-"},
	{"symbols", "field", "boolean", "AKKKK-"},
	{"symbols", "field", "int", "AKKKK-"},
	{"symbols", "field", "long", "AKKKK-"},
	{"symbols", "field", "float", "AKKKK-"},
	{"symbols", "field", "double", "AKKKK-"},
	{"symbols", "field", "bytes", "AKKKK-"},
	{"symbols", "field", "string", "AKKKK-"},
	{"symbols", "field", "record", "AKKKK-"},
	{"symbols", "field", "error", "AKKKK-"},
	{"symbols", "field", "enum", "AKKKK-"},
	{"symbols", "field", "array", "AKKKK-"},
	{"symbols", "field", "map", "AKKKK-"},
	{"symbols", "field", "fixed", "AKKKK-"},
	{"size", "type", "null", "AKKKKK"},
	{"size", "type", "boolean", "AKKKKK"},
	{"size", "type", "int", "AKKKKK"},
	{"size", "type", "long", "AKKKKK"},
	{"size", "type", "float", "AKKKKK"},
	{"size", "type", "double", "AKKKKK"},
	{"size", "type", "bytes", "AKKKKK"},
	{"size", "type", "string", "AKKKKK"},
	{"size", "type", "record", "AKKKKK"},
	{"size", "type", "error", "AKKKKK"},
	{"size", "type", "enum", "AKKKKK"},
	{"size", "type", "array", "AKKKKK"},
	{"size", "type", "map", "AKKKKK"},
	{"size", "type", "fixed", "RKKRRK"},
	{"size", "field", "null", "AKKKKK"},
	{"size", "field", "boolean", "AKKKKK"},
	{"size", "field", "int", "AKKKKK"},
	{"size", "field", "long", "AKKKKK"},
	{"size", "field", "float", "AKKKKK"},
	{"size", "field", "double", "AKKKKK"},
	{"size", "field", "bytes", "AKKKKK"},
	{"size", "field", "string", "AKKKKK"},
	{"size", "field", "record", "AKKKKK"},
	{"size", "field", "error", "AKKKKK"},
	{"size", "field", "enum", "AKKKKK"},
	{"size", "field", "array", "AKKKKK"},
	{"size", "field", "map", "AKKKKK"},
	{"size", "field", "fixed", "AKKKKK"},
	{"default", "type", "null", "AKKKK-"},
	{"default", "type", "boolean", "AKKKK-"},
	{"default", "type", "int", "AKKKK-"},
	{"default", "type", "long", "AKKKK-"},
	{"default", "type", "float", "AKKKK-"},
	{"default", "type", "double", "AKKKK-"},
	{"default", "type", "bytes", "AKKKK-"},
	{"default", "type", "string", "AKKKK-"},
	{"default", "type", "record", "AKKKK-"},
	{"default", "type", "error", "AKKKK-"},
	{"default", "type", "enum", "AKRRR-"},
	{"default", "type", "array", "AKKKK-"},
	{"default", "type", "map", "AKKKK-"},
	{"default", "type", "fixed", "AKKKK-"},
	{"default", "field", "null", "AKKKR-"},
	{"default", "field", "boolean", "AKKRR-"},
	{"default", "field", "int", "AKKRR-"},
	{"default", "field", "long", "AKKRR-"},
	{"default", "field", "float", "AKKRR-"},
	{"default", "field", "double", "AKKRR-"},
	{"default", "field", "bytes", "AKKRR-"},
	{"default", "field", "string", "AKKRR-"},
	{"default", "field", "record", "AKRRR-"},
	{"default", "field", "error", "AKRRR-"},
	{"default", "field", "enum", "AKRRR-"},
	{"default", "field", "array", "AKKRR-"},
	{"default", "field", "map", "AKKRR-"},
	{"default", "field", "fixed", "AKRRR-"},
	{"order", "type", "null", "AKKKK-"},
	{"order", "type", "boolean", "AKKKK-"},
	{"order", "type", "int", "AKKKK-"},
	{"order", "type", "long", "AKKKK-"},
	{"order", "type", "float", "AKKKK-"},
	{"order", "type", "double", "AKKKK-"},
	{"order", "type", "bytes", "AKKKK-"},
	{"order", "type", "string", "AKKKK-"},
	{"order", "type", "record", "AKKKK-"},
	{"order", "type", "error", "AKKKK-"},
	{"order", "type", "enum", "AKKKK-"},
	{"order", "type", "array", "AKKKK-"},
	{"order", "type", "map", "AKKKK-"},
	{"order", "type", "fixed", "AKKKK-"},
	{"order", "field", "null", "AKRRR-"},
	{"order", "field", "boolean", "AKRRR-"},
	{"order", "field", "int", "AKRRR-"},
	{"order", "field", "long", "AKRRR-"},
	{"order", "field", "float", "AKRRR-"},
	{"order", "field", "double", "AKRRR-"},
	{"order", "field", "bytes", "AKRRR-"},
	{"order", "field", "string", "AKRRR-"},
	{"order", "field", "record", "AKRRR-"},
	{"order", "field", "error", "AKRRR-"},
	{"order", "field", "enum", "AKRRR-"},
	{"order", "field", "array", "AKRRR-"},
	{"order", "field", "map", "AKRRR-"},
	{"order", "field", "fixed", "AKRRR-"},
	{"logicalType", "type", "null", "AKKKK-"},
	{"logicalType", "type", "boolean", "AKKKK-"},
	{"logicalType", "type", "int", "AKKKK-"},
	{"logicalType", "type", "long", "AKKKK-"},
	{"logicalType", "type", "float", "AKKKK-"},
	{"logicalType", "type", "double", "AKKKK-"},
	{"logicalType", "type", "bytes", "ARKKK-"},
	{"logicalType", "type", "string", "AKKKK-"},
	{"logicalType", "type", "record", "AKKKK-"},
	{"logicalType", "type", "error", "AKKKK-"},
	{"logicalType", "type", "enum", "AKKKK-"},
	{"logicalType", "type", "array", "AKKKK-"},
	{"logicalType", "type", "map", "AKKKK-"},
	{"logicalType", "type", "fixed", "AKKKK-"},
	{"logicalType", "field", "null", "AKKKK-"},
	{"logicalType", "field", "boolean", "AKKKK-"},
	{"logicalType", "field", "int", "AKKKK-"},
	{"logicalType", "field", "long", "AKKKK-"},
	{"logicalType", "field", "float", "AKKKK-"},
	{"logicalType", "field", "double", "AKKKK-"},
	{"logicalType", "field", "bytes", "ARKKK-"},
	{"logicalType", "field", "string", "AKKKK-"},
	{"logicalType", "field", "record", "AKKKK-"},
	{"logicalType", "field", "error", "AKKKK-"},
	{"logicalType", "field", "enum", "AKKKK-"},
	{"logicalType", "field", "array", "AKKKK-"},
	{"logicalType", "field", "map", "AKKKK-"},
	{"logicalType", "field", "fixed", "AKKKK-"},
	{"precision", "type", "null", "AKKKKK"},
	{"precision", "type", "boolean", "AKKKKK"},
	{"precision", "type", "int", "AKKKKK"},
	{"precision", "type", "long", "AKKKKK"},
	{"precision", "type", "float", "AKKKKK"},
	{"precision", "type", "double", "AKKKKK"},
	{"precision", "type", "bytes", "AKKKKK"},
	{"precision", "type", "string", "AKKKKK"},
	{"precision", "type", "record", "AKKKKK"},
	{"precision", "type", "error", "AKKKKK"},
	{"precision", "type", "enum", "AKKKKK"},
	{"precision", "type", "array", "AKKKKK"},
	{"precision", "type", "map", "AKKKKK"},
	{"precision", "type", "fixed", "AKKKKK"},
	{"precision", "field", "null", "AKKKKK"},
	{"precision", "field", "boolean", "AKKKKK"},
	{"precision", "field", "int", "AKKKKK"},
	{"precision", "field", "long", "AKKKKK"},
	{"precision", "field", "float", "AKKKKK"},
	{"precision", "field", "double", "AKKKKK"},
	{"precision", "field", "bytes", "AKKKKK"},
	{"precision", "field", "string", "AKKKKK"},
	{"precision", "field", "record", "AKKKKK"},
	{"precision", "field", "error", "AKKKKK"},
	{"precision", "field", "enum", "AKKKKK"},
	{"precision", "field", "array", "AKKKKK"},
	{"precision", "field", "map", "AKKKKK"},
	{"precision", "field", "fixed", "AKKKKK"},
	{"scale", "type", "null", "AKKKKK"},
	{"scale", "type", "boolean", "AKKKKK"},
	{"scale", "type", "int", "AKKKKK"},
	{"scale", "type", "long", "AKKKKK"},
	{"scale", "type", "float", "AKKKKK"},
	{"scale", "type", "double", "AKKKKK"},
	{"scale", "type", "bytes", "AKKKKK"},
	{"scale", "type", "string", "AKKKKK"},
	{"scale", "type", "record", "AKKKKK"},
	{"scale", "type", "error", "AKKKKK"},
	{"scale", "type", "enum", "AKKKKK"},
	{"scale", "type", "array", "AKKKKK"},
	{"scale", "type", "map", "AKKKKK"},
	{"scale", "type", "fixed", "AKKKKK"},
	{"scale", "field", "null", "AKKKKK"},
	{"scale", "field", "boolean", "AKKKKK"},
	{"scale", "field", "int", "AKKKKK"},
	{"scale", "field", "long", "AKKKKK"},
	{"scale", "field", "float", "AKKKKK"},
	{"scale", "field", "double", "AKKKKK"},
	{"scale", "field", "bytes", "AKKKKK"},
	{"scale", "field", "string", "AKKKKK"},
	{"scale", "field", "record", "AKKKKK"},
	{"scale", "field", "error", "AKKKKK"},
	{"scale", "field", "enum", "AKKKKK"},
	{"scale", "field", "array", "AKKKKK"},
	{"scale", "field", "map", "AKKKKK"},
	{"scale", "field", "fixed", "AKKKKK"},
}

// reservedProvenance records, per (attribute, body class, level), what settled
// the expectation. It is data, not decoration: a cell whose provenance says
// "unruled" must not be treated as pinned behavior. A cell that says
// "follows-fastavro" is one where we chose the permissive side of a reference
// disagreement, and new evidence can revisit it.
type reservedProvRow struct {
	Attr, Body, Level, By string
}

var reservedProvenance = []reservedProvRow{
	{"aliases", "absent", "field", "java-model"},
	{"aliases", "absent", "type", "java-model"},
	{"aliases", "null", "field", "both-references"},
	{"aliases", "null", "type", "follows-java|standing-ruling"},
	{"aliases", "valid", "field", "both-references"},
	{"aliases", "valid", "type", "both-references|standing-ruling"},
	{"aliases", "wrong", "field", "both-references"},
	{"aliases", "wrong", "type", "follows-java|standing-ruling"},
	{"aliases", "zero", "field", "follows-java"},
	{"aliases", "zero", "type", "placement-authority(stray-routing)"},
	{"default", "absent", "field", "java-model"},
	{"default", "absent", "type", "java-model"},
	{"default", "null", "field", "both-references|follows-fastavro"},
	{"default", "null", "type", "follows-fastavro|standing-ruling"},
	{"default", "valid", "field", "both-references"},
	{"default", "valid", "type", "both-references|standing-ruling"},
	{"default", "wrong", "field", "follows-fastavro"},
	{"default", "wrong", "type", "follows-fastavro|standing-ruling"},
	{"default", "zero", "field", "both-references|documented-divergence|follows-java"},
	{"default", "zero", "type", "both-references|standing-ruling"},
	{"doc", "absent", "field", "java-model"},
	{"doc", "absent", "type", "java-model"},
	{"doc", "null", "field", "follows-java"},
	{"doc", "null", "type", "follows-java|placement-authority(fastavro-has-the-placement)"},
	{"doc", "valid", "field", "both-references"},
	{"doc", "valid", "type", "both-references|placement-authority(fastavro-has-the-placement)"},
	{"doc", "wrong", "field", "follows-java"},
	{"doc", "wrong", "type", "follows-java|placement-authority(fastavro-has-the-placement)"},
	{"doc", "zero", "field", "both-references"},
	{"doc", "zero", "type", "both-references|placement-authority(fastavro-has-the-placement)"},
	{"fields", "absent", "field", "java-model"},
	{"fields", "absent", "type", "java-model"},
	{"fields", "null", "field", "standing-ruling"},
	{"fields", "null", "type", "both-references|standing-ruling"},
	{"fields", "valid", "field", "standing-ruling"},
	{"fields", "valid", "type", "both-references|standing-ruling"},
	{"fields", "wrong", "field", "standing-ruling"},
	{"fields", "wrong", "type", "both-references|standing-ruling"},
	{"fields", "zero", "field", "standing-ruling"},
	{"fields", "zero", "type", "placement-authority(stray-routing)"},
	{"items", "absent", "field", "java-model"},
	{"items", "absent", "type", "java-model"},
	{"items", "null", "field", "standing-ruling"},
	{"items", "null", "type", "both-references|standing-ruling"},
	{"items", "valid", "field", "standing-ruling"},
	{"items", "valid", "type", "both-references|standing-ruling"},
	{"items", "wrong", "field", "standing-ruling"},
	{"items", "wrong", "type", "both-references|standing-ruling"},
	{"items", "zero", "field", "standing-ruling"},
	{"items", "zero", "type", "both-references|standing-ruling"},
	{"logicalType", "absent", "field", "java-model"},
	{"logicalType", "absent", "type", "java-model"},
	{"logicalType", "null", "field", "standing-ruling"},
	{"logicalType", "null", "type", "both-references"},
	{"logicalType", "valid", "field", "standing-ruling"},
	{"logicalType", "valid", "type", "both-references|documented-divergence"},
	{"logicalType", "wrong", "field", "standing-ruling"},
	{"logicalType", "wrong", "type", "both-references"},
	{"logicalType", "zero", "field", "standing-ruling"},
	{"logicalType", "zero", "type", "both-references"},
	{"name", "absent", "field", "java-model"},
	{"name", "absent", "type", "java-model"},
	{"name", "null", "field", "follows-java"},
	{"name", "null", "type", "both-references|standing-ruling"},
	{"name", "valid", "field", "both-references"},
	{"name", "valid", "type", "both-references"},
	{"name", "wrong", "field", "follows-java"},
	{"name", "wrong", "type", "both-references|standing-ruling"},
	{"name", "zero", "field", "follows-java"},
	{"name", "zero", "type", "placement-authority(stray-routing)"},
	{"namespace", "absent", "field", "java-model"},
	{"namespace", "absent", "type", "java-model"},
	{"namespace", "null", "field", "standing-ruling"},
	{"namespace", "null", "type", "ruled(uniform-name-strictness)"},
	{"namespace", "valid", "field", "standing-ruling"},
	{"namespace", "valid", "type", "both-references|standing-ruling"},
	{"namespace", "wrong", "field", "standing-ruling"},
	{"namespace", "wrong", "type", "ruled(uniform-name-strictness)"},
	{"namespace", "zero", "field", "standing-ruling"},
	{"namespace", "zero", "type", "placement-authority(stray-routing)"},
	{"order", "absent", "field", "java-model"},
	{"order", "absent", "type", "java-model"},
	{"order", "null", "field", "follows-java"},
	{"order", "null", "type", "standing-ruling"},
	{"order", "valid", "field", "both-references"},
	{"order", "valid", "type", "standing-ruling"},
	{"order", "wrong", "field", "follows-java"},
	{"order", "wrong", "type", "standing-ruling"},
	{"order", "zero", "field", "follows-java"},
	{"order", "zero", "type", "standing-ruling"},
	{"precision", "absent", "field", "java-model"},
	{"precision", "absent", "type", "java-model"},
	{"precision", "null", "field", "standing-ruling"},
	{"precision", "null", "type", "both-references"},
	{"precision", "quoted", "field", "standing-ruling"},
	{"precision", "quoted", "type", "both-references"},
	{"precision", "valid", "field", "standing-ruling"},
	{"precision", "valid", "type", "both-references"},
	{"precision", "wrong", "field", "standing-ruling"},
	{"precision", "wrong", "type", "both-references"},
	{"precision", "zero", "field", "standing-ruling"},
	{"precision", "zero", "type", "both-references"},
	{"scale", "absent", "field", "java-model"},
	{"scale", "absent", "type", "java-model"},
	{"scale", "null", "field", "standing-ruling"},
	{"scale", "null", "type", "both-references"},
	{"scale", "quoted", "field", "standing-ruling"},
	{"scale", "quoted", "type", "both-references"},
	{"scale", "valid", "field", "standing-ruling"},
	{"scale", "valid", "type", "both-references"},
	{"scale", "wrong", "field", "standing-ruling"},
	{"scale", "wrong", "type", "both-references"},
	{"scale", "zero", "field", "standing-ruling"},
	{"scale", "zero", "type", "both-references"},
	{"size", "absent", "field", "java-model"},
	{"size", "absent", "type", "java-model"},
	{"size", "null", "field", "standing-ruling"},
	{"size", "null", "type", "follows-java|standing-ruling"},
	{"size", "quoted", "field", "standing-ruling"},
	{"size", "quoted", "type", "follows-fastavro|standing-ruling"},
	{"size", "valid", "field", "standing-ruling"},
	{"size", "valid", "type", "both-references|standing-ruling"},
	{"size", "wrong", "field", "standing-ruling"},
	{"size", "wrong", "type", "follows-java|standing-ruling"},
	{"size", "zero", "field", "standing-ruling"},
	{"size", "zero", "type", "placement-authority(stray-routing)"},
	{"symbols", "absent", "field", "java-model"},
	{"symbols", "absent", "type", "java-model"},
	{"symbols", "null", "field", "standing-ruling"},
	{"symbols", "null", "type", "both-references|standing-ruling"},
	{"symbols", "valid", "field", "standing-ruling"},
	{"symbols", "valid", "type", "both-references|standing-ruling"},
	{"symbols", "wrong", "field", "standing-ruling"},
	{"symbols", "wrong", "type", "both-references|standing-ruling"},
	{"symbols", "zero", "field", "standing-ruling"},
	{"symbols", "zero", "type", "placement-authority(stray-routing)"},
	{"type", "absent", "field", "java-model"},
	{"type", "absent", "type", "java-model"},
	{"type", "null", "field", "both-references"},
	{"type", "null", "type", "both-references"},
	{"type", "valid", "field", "both-references"},
	{"type", "valid", "type", "both-references"},
	{"type", "wrong", "field", "both-references"},
	{"type", "wrong", "type", "both-references"},
	{"type", "zero", "field", "both-references"},
	{"type", "zero", "type", "both-references"},
	{"values", "absent", "field", "java-model"},
	{"values", "absent", "type", "java-model"},
	{"values", "null", "field", "standing-ruling"},
	{"values", "null", "type", "both-references|standing-ruling"},
	{"values", "valid", "field", "standing-ruling"},
	{"values", "valid", "type", "both-references|standing-ruling"},
	{"values", "wrong", "field", "standing-ruling"},
	{"values", "wrong", "type", "both-references|standing-ruling"},
	{"values", "zero", "field", "standing-ruling"},
	{"values", "zero", "type", "both-references|standing-ruling"},
}

// reservedBody renders the attribute's body for one class, and reports
// whether the class applies to this attribute at all. The zero body is the
// JSON zero of the attribute's destination. That is "" for a string, [] for
// an array, {} for an object, 0 for an int. That zero is the whole point of
// the axis. An attribute written as its destination's zero is still written,
// and a reader that tests the value alone cannot see it.
func reservedBody(attr, kind, class string) (string, bool) {
	valid, zero, wrong, quoted := "", "", "", ""
	switch attr {
	case "type":
		valid, zero, wrong = `"`+kind+`"`, `""`, "5"
	case "name":
		valid, zero, wrong = `"Nm"`, `""`, "5"
	case "namespace":
		valid, zero, wrong = `"ns"`, `""`, "5"
	case "doc":
		valid, zero, wrong = `"d"`, `""`, "5"
	case "aliases", "symbols":
		valid, zero, wrong = `["A"]`, "[]", "5"
	case "fields":
		valid, zero, wrong = `[{"name":"z","type":"int"}]`, "[]", "5"
	case "items", "values":
		valid, zero, wrong = `"int"`, "{}", "5"
	case "size", "scale":
		valid, zero, wrong, quoted = "2", "0", "[]", `"2"`
	case "precision":
		valid, zero, wrong, quoted = "4", "0", "[]", `"4"`
	case "order":
		valid, zero, wrong = `"ignore"`, `""`, "5"
	case "logicalType":
		valid, zero, wrong = reservedLogicalFor(kind), `""`, "5"
	case "default":
		valid, zero, wrong = reservedDefaultFor(kind)
	}
	switch class {
	case "absent":
		return "", true
	case "valid":
		return valid, true
	case "zero":
		return zero, true
	case "null":
		return "null", true
	case "wrong":
		return wrong, true
	case "quoted":
		return quoted, quoted != ""
	}
	return "", false
}

func reservedLogicalFor(kind string) string {
	switch kind {
	case "long":
		return `"timestamp-millis"`
	case "bytes":
		return `"decimal"`
	case "fixed":
		return `"duration"`
	case "string":
		return `"uuid"`
	}
	return `"date"`
}

// reservedDefaultFor gives a value the kind can take, the kind's zero value,
// and a token of a JSON class the kind can never take.
func reservedDefaultFor(kind string) (valid, zero, wrong string) {
	wrong = "[]"
	switch kind {
	case "null":
		return "null", "null", wrong
	case "boolean":
		return "true", "false", wrong
	case "int", "long":
		return "3", "0", wrong
	case "float", "double":
		return "1.5", "0", wrong
	case "bytes", "string":
		return `"s"`, `""`, wrong
	case "record", "error":
		return `{"z":0}`, "{}", wrong
	case "enum":
		return `"A"`, `""`, wrong
	case "array":
		return "[]", "[]", `"s"`
	case "map":
		return "{}", "{}", wrong
	case "fixed":
		return `"AAAA"`, `""`, wrong
	}
	return "null", "null", wrong
}

// reservedBaseKeys is the kind's own object, as an ordered key list so the
// generated text is deterministic. The absent body deletes the attribute from
// it, since several of these keys are required by their kind. Leaving the
// base's own copy in place would silently test the valid body twice.
func reservedBaseKeys(kind string) [][2]string {
	switch kind {
	case "record", "error":
		return [][2]string{{"type", `"` + kind + `"`}, {"name", `"K"`},
			{"fields", `[{"name":"z","type":"int"}]`}}
	case "enum":
		return [][2]string{{"type", `"enum"`}, {"name", `"K"`}, {"symbols", `["A","B"]`}}
	case "fixed":
		return [][2]string{{"type", `"fixed"`}, {"name", `"K"`}, {"size", "4"}}
	case "array":
		return [][2]string{{"type", `"array"`}, {"items", `"int"`}}
	case "map":
		return [][2]string{{"type", `"map"`}, {"values", `"int"`}}
	}
	return [][2]string{{"type", `"` + kind + `"`}}
}

// reservedCellSchema builds the whole schema for one cell, and every cell is
// a host record with one field whose type is the kind under test. The
// type-level and field-level spellings differ only in which object carries
// the attribute.
func reservedCellSchema(attr, kind, level, class string) (string, bool) {
	body, applies := reservedBody(attr, kind, class)
	if !applies {
		return "", false
	}
	typeKeys := reservedBaseKeys(kind)
	fieldKeys := [][2]string{{"name", `"a"`}}
	set := func(keys [][2]string) [][2]string {
		out := keys[:0:0]
		for _, kv := range keys {
			if kv[0] != attr {
				out = append(out, kv)
			}
		}
		if class != "absent" {
			out = append(out, [2]string{attr, body})
		}
		return out
	}
	if level == "type" {
		typeKeys = set(typeKeys)
	} else {
		fieldKeys = set(fieldKeys)
	}
	obj := func(keys [][2]string) string {
		var b strings.Builder
		b.WriteByte('{')
		for i, kv := range keys {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "%q:%s", kv[0], kv[1])
		}
		b.WriteByte('}')
		return b.String()
	}
	// The field's "type" key is the field's schema, so a field-level cell
	// writing "type" replaces it rather than adding a second attribute.
	// That replacement is the real question at that level.
	inner := obj(typeKeys)
	hasOwnType := false
	for _, kv := range fieldKeys {
		if kv[0] == "type" {
			hasOwnType = true
		}
	}
	if !hasOwnType && !(level == "field" && attr == "type" && class == "absent") {
		fieldKeys = append(fieldKeys, [2]string{"type", inner})
	}
	return `{"type":"record","name":"Host","fields":[` + obj(fieldKeys) + `]}`, true
}

// reservedCellOutcome reads the cell's outcome off the surface that can lose
// an attribute.
func reservedCellOutcome(t *testing.T, attr, level, src, class string) byte {
	t.Helper()
	s, err := avro.Parse(src)
	if err != nil {
		return outReject
	}
	if class == "absent" {
		return outAbsent
	}
	root := s.Root()
	rb, err := root.Schema()
	if err != nil {
		return outDropped
	}
	if reservedCarrierHasKey(rb.String(), attr, level) {
		return outKeep
	}
	return outDropped
}

// reservedCarrierHasKey walks a rendered schema down to the object the cell
// wrote its attribute on. It reports whether that object still carries it.
func reservedCarrierHasKey(text, attr, level string) bool {
	var host map[string]any
	if json.Unmarshal([]byte(text), &host) != nil {
		return false
	}
	fs, _ := host["fields"].([]any)
	if len(fs) == 0 {
		return false
	}
	f, _ := fs[0].(map[string]any)
	if f == nil {
		return false
	}
	obj := f
	if level == "type" {
		if _, bare := f["type"].(string); bare {
			// The type object collapsed to its bare name: that is the
			// type attribute surviving, and nothing else did.
			return attr == "type"
		}
		obj, _ = f["type"].(map[string]any)
		if obj == nil {
			return false
		}
	}
	_, ok := obj[attr]
	return ok
}

// TestMatrix_ReservedAttributeEnumeration drives every cell of the cross
// product against the reference-derived expectation.
func TestMatrix_ReservedAttributeEnumeration(t *testing.T) {
	var checked, unruled int
	for _, row := range reservedCellTable {
		if len(row.Outcomes) != len(reservedBodyClasses) {
			t.Fatalf("row %s/%s/%s has %d outcomes, want one per body class",
				row.Attr, row.Level, row.Kind, len(row.Outcomes))
		}
		for i, class := range reservedBodyClasses {
			want := row.Outcomes[i]
			src, applies := reservedCellSchema(row.Attr, row.Kind, row.Level, class)
			if want == outNA {
				if applies {
					t.Errorf("%s/%s/%s/%s is marked not-applicable but the corpus produces a schema for it",
						row.Attr, row.Level, row.Kind, class)
				}
				continue
			}
			if !applies {
				t.Errorf("%s/%s/%s/%s expects %q but the corpus produces no schema for it",
					row.Attr, row.Level, row.Kind, class, string(want))
				continue
			}
			got := reservedCellOutcome(t, row.Attr, row.Level, src, class)
			if want == outUnruled {
				unruled++
				// Recorded, not asserted: the cell is real and its answer
				// is open. Pinning today's behavior would convert a
				// question nothing settles into a decision nobody made.
				continue
			}
			checked++
			if got != want {
				t.Errorf("%s/%s/%s/%s = %q, want %q\n  schema: %s",
					row.Attr, row.Level, row.Kind, class, string(got), string(want), src)
			}
		}
	}
	t.Logf("reserved-attribute enumeration: %d cells asserted, %d recorded unruled", checked, unruled)
	if checked < 2000 {
		t.Fatalf("only %d cells were asserted; the corpus is not spanning the cross product", checked)
	}
	if unruled != 0 {
		t.Errorf("%d cells are unruled; every cell this corpus produces is settled, so a new one is a ruling to make rather than a gap to leave", unruled)
	}
}

// TestMatrix_ReservedAttributeEnumerationIsNotVacuous fails when the corpus
// stops spanning the axes, or when its outcomes collapse toward one answer.
// Either would let an implementation pass by never being asked.
func TestMatrix_ReservedAttributeEnumerationIsNotVacuous(t *testing.T) {
	attrs, kinds, levels := map[string]int{}, map[string]int{}, map[string]int{}
	codes := map[byte]int{}
	for _, row := range reservedCellTable {
		attrs[row.Attr]++
		kinds[row.Kind]++
		levels[row.Level]++
		for i := range reservedBodyClasses {
			codes[row.Outcomes[i]]++
		}
	}
	if len(attrs) != len(reservedAttrs) {
		t.Errorf("corpus covers %d attributes, the axis names %d", len(attrs), len(reservedAttrs))
	}
	if len(kinds) != len(reservedKinds) {
		t.Errorf("corpus covers %d kinds, the axis names %d", len(kinds), len(reservedKinds))
	}
	if len(levels) != 2 {
		t.Errorf("corpus covers %d levels, want both", len(levels))
	}
	// Every outcome must be reached: a table that only ever expects "keep"
	// would pass against an implementation that accepted and preserved
	// everything. That is exactly the failure this enumeration exists to
	// catch on the other side.
	for _, c := range []byte{outReject, outKeep, outDropped, outAbsent} {
		if codes[c] < 50 {
			t.Errorf("outcome %q appears %d times; the table has collapsed toward one answer", string(c), codes[c])
		}
	}
	// Every cell is settled, and a table that grew an unruled one has produced
	// a question. That is fine, but it must be answered rather than left, so
	// the driver above reports it.
	if codes[outUnruled] != 0 {
		t.Errorf("%d cells carry the unruled code", codes[outUnruled])
	}
	// Provenance must exist for every (attribute, body, level) family the
	// corpus produces, or a cell's authority is unrecorded.
	have := map[string]bool{}
	for _, p := range reservedProvenance {
		have[p.Attr+"/"+p.Body+"/"+p.Level] = true
	}
	for _, row := range reservedCellTable {
		for i, class := range reservedBodyClasses {
			if row.Outcomes[i] == outNA {
				continue
			}
			if !have[row.Attr+"/"+class+"/"+row.Level] {
				t.Errorf("no provenance recorded for %s/%s/%s", row.Attr, class, row.Level)
			}
		}
	}
}

// ---------- reserved_dup_matrix_test.go ----------

// Reserved keys match only their exact lowercase spelling. A case-variant
// ("ITEMS" beside "items") is therefore an ordinary custom property: two
// distinct JSON keys with no contention over the reserved slot. The routing
// invariant has two halves: the exact spelling alone is consulted for
// structural binding, and it is consumed. Every other raw map key rides
// to Props verbatim with no branching on its body. So Props == all raw keys
// minus the consumed exact-lowercase ones. Both reading surfaces apply the
// same rule and must agree: the parse-side props handed to CustomType
// callbacks, and the Root() metadata walk. Java's reserved sets are
// exact-lowercase HashSets, and fastavro and goavro read known keys by
// exact name.

// propsCaptureCustom returns a match-all CustomType, plus the capture
// destination. Its Encode records the Props of the node matching typ
// (+ name, when non-empty), then falls through to the built-in encoder.
func propsCaptureCustom(typ, name string, dst *map[string]any) avro.CustomType {
	return avro.CustomType{
		Encode: func(v any, schema *avro.SchemaNode) (any, error) {
			if schema.Type == typ && (name == "" || schema.Name == name) {
				*dst = schema.Props
			}
			return nil, avro.ErrSkipCustomType
		},
	}
}

// propsValue parses a JSON body the way schema props are surfaced:
// integral numbers as int64, other numbers as float64, containers
// recursively.
func propsValue(t *testing.T, body string) any {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(body))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		t.Fatalf("bad body %q: %v", body, err)
	}
	var norm func(any) any
	norm = func(v any) any {
		switch x := v.(type) {
		case json.Number:
			if n, err := x.Int64(); err == nil {
				return n
			}
			f, _ := x.Float64()
			return f
		case []any:
			for i := range x {
				x[i] = norm(x[i])
			}
			return x
		case map[string]any:
			for k := range x {
				x[k] = norm(x[k])
			}
			return x
		}
		return v
	}
	return norm(v)
}

type reservedDupCarrier struct {
	label   string                    // "stray" (non-binding) or "binding"
	build   func(extra string) string // cell JSON; extra is "" or `,"<VARIANT>":<body>`
	value   any                       // an encodable value for the carrier
	typ     string                    // carrier node's Type, for the props capture
	typName string                    // carrier node's Name for named kinds
}

type reservedDupRow struct {
	key      string // canonical spelling; variant spelling is ToUpper(key)
	carriers []reservedDupCarrier
	// variant bodies: one valid for the key's shape, one malformed
	// container/content, one wrong-JSON-kind scalar. The variant
	// spelling's routing must be identical for all three.
	bodies []string
}

func reservedDupRows() []reservedDupRow {
	c := func(label, pre, post string, value any, typ, name string) reservedDupCarrier {
		return reservedDupCarrier{label, func(extra string) string { return pre + extra + post }, value, typ, name}
	}
	return []reservedDupRow{
		{"items", []reservedDupCarrier{
			c("stray", `{"type":"int","items":"int"`, `}`, int32(1), "int", ""),
			c("binding", `{"type":"array","items":"int"`, `}`, []any{}, "array", ""),
		}, []string{`"long"`, `{"type":"nosuch"}`, `12`}},
		{"values", []reservedDupCarrier{
			c("stray", `{"type":"int","values":"int"`, `}`, int32(1), "int", ""),
			c("binding", `{"type":"map","values":"int"`, `}`, map[string]any{}, "map", ""),
		}, []string{`"long"`, `{"type":"nosuch"}`, `12`}},
		{"fields", []reservedDupCarrier{
			c("stray", `{"type":"int","fields":[{"name":"f","type":"int"}]`, `}`, int32(1), "int", ""),
			c("binding", `{"type":"record","name":"RecB","fields":[{"name":"f","type":"int"}]`, `}`, map[string]any{"f": int32(1)}, "record", "RecB"),
		}, []string{`[{"name":"g","type":"long"}]`, `[12]`, `12`}},
		{"symbols", []reservedDupCarrier{
			c("stray", `{"type":"int","symbols":["A"]`, `}`, int32(1), "int", ""),
			c("binding", `{"type":"enum","name":"EnumB","symbols":["A"]`, `}`, "A", "enum", "EnumB"),
		}, []string{`["B"]`, `[1]`, `12`}},
		{"size", []reservedDupCarrier{
			c("stray", `{"type":"int","size":4`, `}`, int32(1), "int", ""),
			c("binding", `{"type":"fixed","name":"FixB","size":4`, `}`, []byte{0, 0, 0, 0}, "fixed", "FixB"),
		}, []string{`8`, `"x"`, `[1]`}},
		{"name", []reservedDupCarrier{
			c("stray", `{"type":"int","name":"x"`, `}`, int32(1), "int", ""),
			c("binding", `{"type":"record","name":"RecN","fields":[]`, `}`, map[string]any{}, "record", "RecN"),
		}, []string{`"y"`, `12`, `[1]`}},
		{"namespace", []reservedDupCarrier{
			c("stray", `{"type":"int","namespace":"x"`, `}`, int32(1), "int", ""),
			c("binding", `{"type":"record","name":"RecNS","namespace":"nsb","fields":[]`, `}`, map[string]any{}, "record", "RecNS"),
		}, []string{`"z"`, `12`, `[1]`}},
		{"aliases", []reservedDupCarrier{
			c("stray", `{"type":"int","aliases":["a"]`, `}`, int32(1), "int", ""),
			c("binding", `{"type":"record","name":"RecA","aliases":["AA"],"fields":[]`, `}`, map[string]any{}, "record", "RecA"),
		}, []string{`["b"]`, `[1]`, `12`}},
		// type and logicalType are read on every kind, so the carrier axis
		// has a single (universal) value.
		{"type", []reservedDupCarrier{
			c("binding", `{"type":"int"`, `}`, int32(1), "int", ""),
		}, []string{`"long"`, `12`, `[1]`}},
		{"logicalType", []reservedDupCarrier{
			c("binding", `{"type":"int","logicalType":"date"`, `}`, int32(1), "int", ""),
		}, []string{`"time-millis"`, `12`, `[1]`}},
	}
}

// checkReservedDupCell parses cell and asserts the three reading surfaces
// agree on Props. When wantKey is non-empty, we also assert Props carries
// wantKey with wantVal. That must hold on all three: Root().Props, the
// CustomType-callback node's Props, and the Root().Schema() rebuild's
// Props. When wantKey is "", we instead assert that no surface carries any
// spelling of dropKey (the consumed-exact-key control).
func checkReservedDupCell(t *testing.T, cell string, carrier reservedDupCarrier, wantKey string, wantVal any, dropKey string) {
	t.Helper()
	var captured map[string]any
	s, err := avro.Parse(cell, avro.WithCustomType(propsCaptureCustom(carrier.typ, carrier.typName, &captured)))
	if err != nil {
		t.Fatalf("Parse(%s): %v", cell, err)
	}
	if _, err := s.AppendEncode(nil, carrier.value); err != nil {
		t.Fatalf("encode probe value: %v", err)
	}
	root := s.Root()
	node := findNodeByType(root, carrier.typ, carrier.typName)
	if node == nil {
		t.Fatalf("carrier node %s/%s not found in Root()", carrier.typ, carrier.typName)
	}
	if !reflect.DeepEqual(captured, node.Props) {
		t.Errorf("parse-side Props and Root().Props disagree:\n callback: %#v\n Root():   %#v\ncell: %s", captured, node.Props, cell)
	}
	check := func(surface string, props map[string]any) {
		if wantKey != "" {
			got, ok := props[wantKey]
			if !ok {
				t.Errorf("%s missing %q (case-variant reserved-key spellings are ordinary properties, preserved verbatim): %#v\ncell: %s", surface, wantKey, props, cell)
			} else if !reflect.DeepEqual(got, wantVal) {
				t.Errorf("%s[%q] = %#v (%T); want %#v (%T)\ncell: %s", surface, wantKey, got, got, wantVal, wantVal, cell)
			}
		} else {
			for k := range props {
				if strings.EqualFold(k, dropKey) {
					t.Errorf("%s carries a spelling of consumed key %q: %#v\ncell: %s", surface, k, props, cell)
				}
			}
		}
	}
	check("Root().Props", node.Props)
	check("callback Props", captured)
	rb, err := root.Schema()
	if err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	rbRoot := rb.Root()
	rbNode := findNodeByType(rbRoot, carrier.typ, carrier.typName)
	if rbNode == nil {
		t.Fatalf("carrier node %s/%s not found in rebuild", carrier.typ, carrier.typName)
	}
	check("rebuild Props", rbNode.Props)
}

// findNodeByType walks a SchemaNode tree for the first node with the given
// Type (and Name, when non-empty). The cells in this file are at most one
// level deep, so a shallow walk suffices.
func findNodeByType(n *avro.SchemaNode, typ, name string) *avro.SchemaNode {
	if n.Type == typ && (name == "" || n.Name == name) {
		return n
	}
	if n.Items != nil {
		if f := findNodeByType(n.Items, typ, name); f != nil {
			return f
		}
	}
	if n.Values != nil {
		if f := findNodeByType(n.Values, typ, name); f != nil {
			return f
		}
	}
	for i := range n.Branches {
		if f := findNodeByType(&n.Branches[i], typ, name); f != nil {
			return f
		}
	}
	for i := range n.Fields {
		if f := findNodeByType(&n.Fields[i].Type, typ, name); f != nil {
			return f
		}
	}
	return nil
}

// TestMatrix_ReservedKeyDuplicateSpellings crosses every reserved key that
// has a structural consumption arm. The first two axes are
// spellings-present {exact-only, exact+case-variant} × the variant's body
// {valid for the key's shape, malformed, non-schema scalar}. Those cross
// with carrier {binding kind, non-binding stray placement} × reading
// surface {parse-side callback Props, Root() Props, Root().Schema()
// rebuild}. The variant spelling must ride to Props verbatim in every cell,
// since its body's shape must not change the routing. The exact-only
// controls prove the consumed exact key never leaks into Props.
func TestMatrix_ReservedKeyDuplicateSpellings(t *testing.T) {
	t.Parallel()
	for _, row := range reservedDupRows() {
		variant := strings.ToUpper(row.key)
		for _, carrier := range row.carriers {
			t.Run(row.key+"/"+carrier.label+"/exact-only", func(t *testing.T) {
				if row.key == "logicalType" {
					// Props holds logicalType as written, beside the
					// LogicalType we parse from it.
					checkReservedDupCell(t, carrier.build(""), carrier, "logicalType", "date", "")
					return
				}
				checkReservedDupCell(t, carrier.build(""), carrier, "", nil, row.key)
			})
			for _, body := range row.bodies {
				t.Run(row.key+"/"+carrier.label+"/variant="+body, func(t *testing.T) {
					cell := carrier.build(`,"` + variant + `":` + body)
					checkReservedDupCell(t, cell, carrier, variant, propsValue(t, body), "")
				})
			}
		}
	}
}

// The variant-spelling rule is body-independent in the other direction
// too. Here the exact key's body is malformed on a non-binding kind, so
// the exact key itself rides to Props. The variant's valid body rides to
// Props all the same: nothing is silently dropped, and nothing is promoted
// to the structural field.
func TestMatrix_ReservedKeyDuplicateExactMalformed(t *testing.T) {
	t.Parallel()
	s := avrotest.MustParse(t, `{"type":"int","items":12,"ITEMS":"int"}`)
	root := s.Root()
	if root.Items != nil {
		t.Errorf("malformed exact-key body must not surface structurally: %+v", root.Items)
	}
	props := root.Props
	if got := props["items"]; !reflect.DeepEqual(got, int64(12)) {
		t.Errorf(`Props["items"] = %#v; want 12 (malformed exact-key body rides to Props)`, got)
	}
	if got := props["ITEMS"]; !reflect.DeepEqual(got, "int") {
		t.Errorf(`Props["ITEMS"] = %#v; want "int" (variant spelling rides to Props verbatim)`, got)
	}
}

// Field-level reserved keys follow the same rule: the exact spelling is
// consumed into the SchemaField attribute. Every other spelling is an
// ordinary field property, preserved in SchemaField.Props and by the
// rebuild.
func TestRegression_FieldReservedDupVariantPreserved(t *testing.T) {
	t.Parallel()
	s := avrotest.MustParse(t, `{"type":"record","name":"FR","fields":[
		{"name":"f","type":"int","doc":"d","DOC":12}]}`)
	f := s.Root().Fields[0]
	if f.Doc != "d" {
		t.Errorf("Doc = %q; want the exact spelling's body", f.Doc)
	}
	if got := f.Props["DOC"]; !reflect.DeepEqual(got, int64(12)) {
		t.Errorf(`Props["DOC"] = %#v; want 12 (case-variant field reserved-key spelling preserved)`, got)
	}
	root := s.Root()
	rb := avrotest.MustNodeSchema(t, root)
	if got := rb.Root().Fields[0].Props["DOC"]; !reflect.DeepEqual(got, int64(12)) {
		t.Errorf(`rebuild Props["DOC"] = %#v; want 12`, got)
	}
}

// TestMatrix_FieldReservedKeyDuplicateSpellings is the field-level arm of
// the duplicate-spelling matrix. Here we cross every field reserved key ×
// {exact-only, exact+case-variant} × {valid-shaped, non-schema} variant
// bodies, on SchemaField.Props and its rebuild.
func TestMatrix_FieldReservedKeyDuplicateSpellings(t *testing.T) {
	t.Parallel()
	base := `"name":"f","type":"int","doc":"d","default":1,"aliases":["fa"],"order":"ascending"`
	host := func(extra string) string {
		return `{"type":"record","name":"FRM","fields":[{` + base + extra + `}]}`
	}
	fieldBodies := map[string][]string{
		"name":    {`"g"`, `12`},
		"type":    {`"long"`, `12`},
		"default": {`2`, `[1]`},
		"doc":     {`"e"`, `12`},
		"aliases": {`["fb"]`, `12`},
		"order":   {`"descending"`, `12`},
	}
	fieldProps := func(t *testing.T, schema string) (map[string]any, map[string]any) {
		t.Helper()
		s, err := avro.Parse(schema)
		if err != nil {
			t.Fatalf("Parse(%s): %v", schema, err)
		}
		root := s.Root()
		props := root.Fields[0].Props
		rb, err := root.Schema()
		if err != nil {
			t.Fatalf("rebuild: %v", err)
		}
		return props, rb.Root().Fields[0].Props
	}
	t.Run("exact-only", func(t *testing.T) {
		props, rbProps := fieldProps(t, host(""))
		for _, p := range []map[string]any{props, rbProps} {
			for k := range p {
				if _, reserved := fieldBodies[strings.ToLower(k)]; reserved {
					t.Errorf("consumed field key spelling %q leaked into Props: %#v", k, p)
				}
			}
		}
	})
	for key, bodies := range fieldBodies {
		variant := strings.ToUpper(key)
		for _, body := range bodies {
			t.Run(key+"/variant="+body, func(t *testing.T) {
				props, rbProps := fieldProps(t, host(`,"`+variant+`":`+body))
				want := propsValue(t, body)
				if got, ok := props[variant]; !ok || !reflect.DeepEqual(got, want) {
					t.Errorf("SchemaField.Props[%q] = %#v (present=%v); want %#v", variant, got, ok, want)
				}
				if got, ok := rbProps[variant]; !ok || !reflect.DeepEqual(got, want) {
					t.Errorf("rebuild SchemaField.Props[%q] = %#v (present=%v); want %#v", variant, got, ok, want)
				}
			})
		}
	}
}

// TestDifferentialFastavroReservedDupSpellings drives every matrix cell
// through fastavro's parser. fastavro reads reserved keys by exact
// (lowercase) name and preserves unknown keys, so each duplicate-spelling
// cell must parse there too.
func TestDifferentialFastavroReservedDupSpellings(t *testing.T) {
	o := startOracle(t)
	host := func(carrier string) string {
		return `{"type":"record","name":"TopDup","fields":[{"name":"a","type":` + carrier + `}]}`
	}
	for _, row := range reservedDupRows() {
		variant := strings.ToUpper(row.key)
		for _, carrier := range row.carriers {
			for _, body := range append([]string{""}, row.bodies...) {
				extra := ""
				if body != "" {
					extra = `,"` + variant + `":` + body
				}
				cell := host(carrier.build(extra))
				if _, err := avro.Parse(cell); err != nil {
					t.Errorf("twmb rejected a duplicate-spelling cell: %v\n%s", err, cell)
					continue
				}
				resp := o.call(oracleJob{Op: "parse", Schema: json.RawMessage(cell)})
				if !resp.OK {
					t.Errorf("fastavro rejected an accepted duplicate-spelling cell: %s\n%s", resp.Err, cell)
				}
			}
		}
	}
}

// ---------- reserved_exactcase_test.go ----------

// Reserved Avro attribute names match only their exact lowercase spelling, on
// every reading surface. A key differing only by letter case is an ordinary
// custom property: never bound, never consumed, preserved verbatim in Props.
// This matches the spec, where attribute names are literal JSON keys, and the
// three executed references. Java's reserved-key sets are exact-lowercase
// HashSets, and its structural reads use exact Jackson lookups. fastavro
// 1.12.2 reads known keys by exact name and preserves the rest, and goavro
// reads exact keys. hamba/avro is the one case-folding implementation, so a
// schema that parsed there but fails here has a miscased reserved key. A
// miscased structural key fails loudly at parse; a miscased non-structural
// key is a harmless custom property.

// TestMatrix_CaseVariantStructuralKeyRejects pins the consequence of
// exact-case matching for structural keys. A case-variant spelling does
// NOT bind, so the real structural attribute is absent. The parse then
// fails with the kind's ordinary missing-attribute error, loudly and at
// parse time, never as a silently different schema.
func TestMatrix_CaseVariantStructuralKeyRejects(t *testing.T) {
	t.Parallel()
	cases := []struct {
		schema  string
		wantErr string
	}{
		{`{"type":"array","ITEMS":"int"}`, "array is missing items schema"},
		{`{"type":"array","Items":"int"}`, "array is missing items schema"},
		{`{"type":"map","VALUES":"int"}`, "map is missing values schema"},
		{`{"type":"record","name":"R","FIELDS":[{"name":"f","type":"int"}]}`, "record is missing fields"},
		{`{"type":"record","name":"R","Fields":[{"name":"f","type":"int"}]}`, "record is missing fields"},
		{`{"type":"enum","name":"E","SYMBOLS":["A","B"]}`, "enum is missing symbols"},
		{`{"type":"fixed","name":"F","SIZE":4}`, "fixed is missing size"},
	}
	for _, c := range cases {
		_, err := avro.Parse(c.schema)
		if err == nil {
			t.Errorf("Parse(%s) accepted; want error containing %q (a case-variant key is a custom property, so the structural attribute is missing)", c.schema, c.wantErr)
			continue
		}
		if !strings.Contains(err.Error(), c.wantErr) {
			t.Errorf("Parse(%s) error = %q; want it to contain %q", c.schema, err.Error(), c.wantErr)
		}
	}
}

// TestRegression_CaseVariantStrayBodyStaysProp pins the boundary against
// the stray-key routing. Under that routing, an exact-lowercase reserved
// key on a kind that does not bind it keeps its shape-conditional
// structural surfacing. A case-variant spelling gets no shape routing at
// all. Even a body that parses perfectly as the key's schema shape rides
// to Props verbatim, because the key is simply not a reserved key.
func TestRegression_CaseVariantStrayBodyStaysProp(t *testing.T) {
	t.Parallel()
	s := avrotest.MustParse(t, `{"type":"int","ITEMS":"long"}`)
	root := s.Root()
	if root.Items != nil {
		t.Errorf("Items = %+v; a case-variant key must not surface structurally", root.Items)
	}
	if got := root.Props["ITEMS"]; !reflect.DeepEqual(got, "long") {
		t.Errorf(`Props["ITEMS"] = %#v; want "long" verbatim`, got)
	}

	// The exact-lowercase stray keeps its structural surfacing (the
	// boundary-1 control: the stray routing is about placement, not case).
	s2 := avrotest.MustParse(t, `{"type":"int","items":"long"}`)
	root2 := s2.Root()
	if root2.Items == nil || root2.Items.Type != "long" {
		t.Errorf("exact-case stray items lost its structural surfacing: %+v", root2.Items)
	}
	if _, inProps := root2.Props["items"]; inProps {
		t.Errorf("exact-case shape-OK stray leaked into Props: %#v", root2.Props)
	}
}

// TestRegression_FieldCaseVariantKeyInert pins the field level. A case-variant
// of a field reserved key (default here) is an ordinary field property, so the
// field gets no default. We keep the variant on SchemaField.Props and in the
// rebuild.
func TestRegression_FieldCaseVariantKeyInert(t *testing.T) {
	t.Parallel()
	s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[{"name":"f","type":"int","DEFAULT":7}]}`)
	f := s.Root().Fields[0]
	if f.HasDefault {
		t.Errorf("HasDefault = true; a DEFAULT case-variant must not set a default")
	}
	if got := f.Props["DEFAULT"]; !reflect.DeepEqual(got, int64(7)) {
		t.Errorf(`Props["DEFAULT"] = %#v; want 7 verbatim`, got)
	}
	// A field whose name exists only as a case-variant has no name: reject.
	if _, err := avro.Parse(`{"type":"record","name":"R2","fields":[{"NAME":"f","type":"int"}]}`); err == nil {
		t.Errorf("field with only a NAME case-variant accepted; the field has no name and must reject")
	}
	// A field whose type exists only as a case-variant has no type: reject.
	if _, err := avro.Parse(`{"type":"record","name":"R3","fields":[{"name":"f","TYPE":"int"}]}`); err == nil {
		t.Errorf("field with only a TYPE case-variant accepted; the field has no type and must reject")
	}
}

// TestRegression_CaseVariantTypeKeyRejects pins the dispatch key itself. An
// object whose "type" exists only as a case-variant has no type attribute at
// all, so it must reject. Executed parity: fastavro KeyError 'type'; goavro
// "missing type"; hamba rejects this shape too.
func TestRegression_CaseVariantTypeKeyRejects(t *testing.T) {
	t.Parallel()
	if _, err := avro.Parse(`{"tYpe":"record","name":"R","fields":[{"name":"f","type":"int"}]}`); err == nil {
		t.Errorf("object with only a tYpe case-variant accepted; want reject (no type attribute)")
	}
	if _, err := avro.Parse(`{"TYPE":"int"}`); err == nil {
		t.Errorf("object with only a TYPE case-variant accepted; want reject (no type attribute)")
	}
}

// exactCaseVariantOnlyRows enumerate the discriminating spelling axis of the
// exact-case contract: a reserved key present only as a case-variant. The
// variant is an ordinary custom property, so the reserved attribute is absent.
// A required attribute's absence rejects with the kind's ordinary
// missing-attribute error, and an optional attribute's absence leaves it unset
// with the variant riding to Props. The exact+variant-both-present axis lives
// in TestMatrix_ReservedKeyDuplicateSpellings, alongside the exact-only
// controls.
//
// Each row records the executed fastavro verdict. Two cells diverge for
// reasons that predate and outlive the case rule: fastavro accepts a
// fields-less record as zero fields, and a precision-less decimal by dropping
// the logical. We require both.
type exactCaseVariantOnlyRow struct {
	label   string
	schema  string
	wantErr string // non-empty: twmb rejects with this substring
	favroOK bool   // executed fastavro parse verdict for the same text

	// Accept-cell assertions: the variant key expected in Props, and an
	// optional extra attribute check.
	variantKey string
	wantVal    any
	check      func(t *testing.T, root avro.SchemaNode)
}

func exactCaseVariantOnlyRows() []exactCaseVariantOnlyRow {
	return []exactCaseVariantOnlyRow{
		// Required structural keys: absent means the kind's loud reject.
		{label: "items/binding", schema: `{"type":"array","ITEMS":"int"}`, wantErr: "array is missing items schema"},
		{label: "items/binding-mixed", schema: `{"type":"array","Items":"int"}`, wantErr: "array is missing items schema"},
		{label: "values/binding", schema: `{"type":"map","VALUES":"int"}`, wantErr: "map is missing values schema"},
		{label: "fields/binding", schema: `{"type":"record","name":"R","FIELDS":[{"name":"f","type":"int"}]}`, wantErr: "record is missing fields", favroOK: true},
		{label: "symbols/binding", schema: `{"type":"enum","name":"E","SYMBOLS":["A","B"]}`, wantErr: "enum is missing symbols"},
		{label: "size/binding", schema: `{"type":"fixed","name":"F","SIZE":4}`, wantErr: "fixed is missing size"},
		{label: "name/binding", schema: `{"type":"record","NAME":"R","fields":[{"name":"f","type":"int"}]}`, wantErr: `invalid record name ""`},
		{label: "type/binding", schema: `{"TYPE":"int"}`, wantErr: `unknown primitive ""`},
		{label: "precision/decimal", schema: `{"type":"fixed","name":"D","size":16,"logicalType":"decimal","PRECISION":6,"scale":2}`, wantErr: "decimal logical type requires precision", favroOK: true},

		// Optional attributes: absent leaves them unset, variant rides
		// to Props.
		{label: "namespace/named", schema: `{"type":"record","name":"NR","NAMESPACE":"zed","fields":[{"name":"f","type":"int"}]}`, favroOK: true,
			variantKey: "NAMESPACE", wantVal: "zed", check: func(t *testing.T, root avro.SchemaNode) {
				if root.Namespace != "" || root.Name != "NR" {
					t.Errorf("Name=%q Namespace=%q; the variant must not scope the type", root.Name, root.Namespace)
				}
			}},
		{label: "aliases/named", schema: `{"type":"record","name":"AR","ALIASES":["Old"],"fields":[{"name":"f","type":"int"}]}`, favroOK: true,
			variantKey: "ALIASES", wantVal: []any{"Old"}, check: func(t *testing.T, root avro.SchemaNode) {
				if root.Aliases != nil {
					t.Errorf("Aliases = %#v; the variant must not alias", root.Aliases)
				}
			}},
		{label: "doc/named", schema: `{"type":"record","name":"DR","DOC":"note","fields":[{"name":"f","type":"int"}]}`, favroOK: true,
			variantKey: "DOC", wantVal: "note", check: func(t *testing.T, root avro.SchemaNode) {
				if root.Doc != "" {
					t.Errorf("Doc = %q; the variant must not document", root.Doc)
				}
			}},
		{label: "logicalType/long", schema: `{"type":"long","LOGICALTYPE":"timestamp-millis"}`, favroOK: true,
			variantKey: "LOGICALTYPE", wantVal: "timestamp-millis", check: func(t *testing.T, root avro.SchemaNode) {
				if root.LogicalType != "" {
					t.Errorf("LogicalType = %q; the variant must not annotate", root.LogicalType)
				}
			}},
		{label: "default/enum", schema: `{"type":"enum","name":"ED","symbols":["A","B"],"DEFAULT":"B"}`, favroOK: true,
			variantKey: "DEFAULT", wantVal: "B", check: func(t *testing.T, root avro.SchemaNode) {
				if root.HasEnumDefault || root.EnumDefault != "" {
					t.Errorf("EnumDefault = %q (%v); the variant must not set the enum default", root.EnumDefault, root.HasEnumDefault)
				}
			}},
		{label: "scale/decimal", schema: `{"type":"fixed","name":"SD","size":16,"logicalType":"decimal","precision":6,"SCALE":2}`, favroOK: true,
			variantKey: "SCALE", wantVal: int64(2), check: func(t *testing.T, root avro.SchemaNode) {
				if root.Scale != 0 {
					t.Errorf("Scale = %d; the variant must not set the scale (spec default 0)", root.Scale)
				}
			}},

		// Non-binding carriers: the same variant keys on an int host are
		// plain props with no structural surfacing. These cells draw the
		// boundary against the exact-lowercase stray routing, which surfaces
		// shape-OK bodies structurally on these hosts.
		{label: "items/nonbinding", schema: `{"type":"int","ITEMS":"long"}`, favroOK: true,
			variantKey: "ITEMS", wantVal: "long", check: func(t *testing.T, root avro.SchemaNode) {
				if root.Items != nil {
					t.Errorf("Items = %+v; a variant key must not surface structurally", root.Items)
				}
			}},
		{label: "values/nonbinding", schema: `{"type":"int","VALUES":"long"}`, favroOK: true,
			variantKey: "VALUES", wantVal: "long", check: func(t *testing.T, root avro.SchemaNode) {
				if root.Values != nil {
					t.Errorf("Values = %+v; a variant key must not surface structurally", root.Values)
				}
			}},
		{label: "fields/nonbinding", schema: `{"type":"int","FIELDS":[{"name":"f","type":"int"}]}`, favroOK: true,
			variantKey: "FIELDS", wantVal: []any{map[string]any{"name": "f", "type": "int"}}, check: func(t *testing.T, root avro.SchemaNode) {
				if root.Fields != nil {
					t.Errorf("Fields = %+v; a variant key must not surface structurally", root.Fields)
				}
			}},
		{label: "symbols/nonbinding", schema: `{"type":"int","SYMBOLS":["A"]}`, favroOK: true,
			variantKey: "SYMBOLS", wantVal: []any{"A"}, check: func(t *testing.T, root avro.SchemaNode) {
				if root.Symbols != nil {
					t.Errorf("Symbols = %+v; a variant key must not surface structurally", root.Symbols)
				}
			}},
		{label: "size/nonbinding", schema: `{"type":"int","SIZE":4}`, favroOK: true,
			variantKey: "SIZE", wantVal: int64(4), check: func(t *testing.T, root avro.SchemaNode) {
				if root.Size != 0 {
					t.Errorf("Size = %d; a variant key must not surface structurally", root.Size)
				}
			}},
		{label: "name/nonbinding", schema: `{"type":"int","NAME":"x"}`, favroOK: true,
			variantKey: "NAME", wantVal: "x", check: func(t *testing.T, root avro.SchemaNode) {
				if root.Name != "" {
					t.Errorf("Name = %q; a variant key must not surface structurally", root.Name)
				}
			}},
		{label: "namespace/nonbinding", schema: `{"type":"int","NAMESPACE":"x"}`, favroOK: true,
			variantKey: "NAMESPACE", wantVal: "x", check: func(t *testing.T, root avro.SchemaNode) {
				if root.Namespace != "" {
					t.Errorf("Namespace = %q; a variant key must not surface structurally", root.Namespace)
				}
			}},
		{label: "aliases/nonbinding", schema: `{"type":"int","ALIASES":["a"]}`, favroOK: true,
			variantKey: "ALIASES", wantVal: []any{"a"}, check: func(t *testing.T, root avro.SchemaNode) {
				if root.Aliases != nil {
					t.Errorf("Aliases = %+v; a variant key must not surface structurally", root.Aliases)
				}
			}},
	}
}

// TestMatrix_ReservedKeyVariantOnly drives the variant-only spelling axis,
// crossing reserved key × carrier {binding/required, optional-attribute,
// non-binding host} × surface {Parse verdict, Root() attributes + Props, the
// Root().Schema() rebuild, self-resolution}. Reject cells pin the loud
// missing-attribute error; accept cells pin the attribute NOT binding, and the
// variant preserved verbatim on Root().Props and the rebuild. They also pin
// Resolve succeeding with the variant riding along; props never obstruct
// resolution. TestMatrix_ReservedKeyDuplicateSpellings and
// TestRegression_CaseVariantNamingKeyInert pin the parse-side callback Props
// parity for variant keys.
func TestMatrix_ReservedKeyVariantOnly(t *testing.T) {
	t.Parallel()
	for _, row := range exactCaseVariantOnlyRows() {
		t.Run(row.label, func(t *testing.T) {
			s, err := avro.Parse(row.schema)
			if row.wantErr != "" {
				if err == nil {
					t.Fatalf("Parse(%s) accepted; want error containing %q", row.schema, row.wantErr)
				}
				if !strings.Contains(err.Error(), row.wantErr) {
					t.Fatalf("Parse(%s) error = %q; want it to contain %q", row.schema, err.Error(), row.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Parse(%s): %v", row.schema, err)
			}
			root := s.Root()
			if row.check != nil {
				row.check(t, *root)
			}
			if got, ok := root.Props[row.variantKey]; !ok || !reflect.DeepEqual(got, row.wantVal) {
				t.Errorf("Root().Props[%q] = %#v (present=%v); want %#v verbatim", row.variantKey, got, ok, row.wantVal)
			}
			rb, err := root.Schema()
			if err != nil {
				t.Fatalf("rebuild: %v", err)
			}
			if got, ok := rb.Root().Props[row.variantKey]; !ok || !reflect.DeepEqual(got, row.wantVal) {
				t.Errorf("rebuild Props[%q] = %#v (present=%v); want %#v verbatim", row.variantKey, got, ok, row.wantVal)
			}
			if _, err := avro.Resolve(s, s); err != nil {
				t.Errorf("self-resolution failed: %v (a variant prop must never obstruct resolution)", err)
			}
		})
	}
}

// TestMatrix_FieldReservedKeyVariantOnly is the field-level arm: a field
// reserved key present only as a case-variant. name and type are required, so
// their absence is a loud reject. default/doc/aliases/order are optional: the
// attribute stays unset, and the variant rides to SchemaField.Props and the
// rebuild.
func TestMatrix_FieldReservedKeyVariantOnly(t *testing.T) {
	t.Parallel()
	rejects := []struct{ label, schema, wantErr string }{
		{"name", `{"type":"record","name":"R","fields":[{"NAME":"f","type":"int"}]}`, `invalid field name ""`},
		{"type", `{"type":"record","name":"R","fields":[{"name":"f","TYPE":"int"}]}`, "invalid record field: schema is not a primitive, complex, nor union"},
	}
	for _, c := range rejects {
		t.Run(c.label, func(t *testing.T) {
			_, err := avro.Parse(c.schema)
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Errorf("Parse(%s): got %v; want error containing %q", c.schema, err, c.wantErr)
			}
		})
	}
	accepts := []struct {
		label   string
		variant string
		body    string
		wantVal any
		check   func(t *testing.T, f avro.SchemaField)
	}{
		{"default", "DEFAULT", `7`, int64(7), func(t *testing.T, f avro.SchemaField) {
			if f.HasDefault {
				t.Errorf("HasDefault = true; the variant must not set a default")
			}
		}},
		{"doc", "DOC", `"note"`, "note", func(t *testing.T, f avro.SchemaField) {
			if f.Doc != "" {
				t.Errorf("Doc = %q; the variant must not document", f.Doc)
			}
		}},
		{"aliases", "ALIASES", `["g"]`, []any{"g"}, func(t *testing.T, f avro.SchemaField) {
			if f.Aliases != nil {
				t.Errorf("Aliases = %#v; the variant must not alias", f.Aliases)
			}
		}},
		{"order", "ORDER", `"descending"`, "descending", func(t *testing.T, f avro.SchemaField) {
			if f.Order != "" {
				t.Errorf("Order = %q; the variant must not order", f.Order)
			}
		}},
	}
	for _, c := range accepts {
		t.Run(c.label, func(t *testing.T) {
			schema := `{"type":"record","name":"FR","fields":[{"name":"f","type":"int","` + c.variant + `":` + c.body + `}]}`
			s, err := avro.Parse(schema)
			if err != nil {
				t.Fatalf("Parse(%s): %v", schema, err)
			}
			root := s.Root()
			f := root.Fields[0]
			c.check(t, f)
			if got, ok := f.Props[c.variant]; !ok || !reflect.DeepEqual(got, c.wantVal) {
				t.Errorf("SchemaField.Props[%q] = %#v (present=%v); want %#v verbatim", c.variant, got, ok, c.wantVal)
			}
			rb, err := root.Schema()
			if err != nil {
				t.Fatalf("rebuild: %v", err)
			}
			if got, ok := rb.Root().Fields[0].Props[c.variant]; !ok || !reflect.DeepEqual(got, c.wantVal) {
				t.Errorf("rebuild Props[%q] = %#v (present=%v); want %#v verbatim", c.variant, got, ok, c.wantVal)
			}
		})
	}
}

// TestDifferentialFastavroReservedExactCase executes every variant-only cell
// through fastavro's parser, and we assert the recorded verdict. fastavro
// reads reserved keys by exact lowercase name, rejecting when a required one
// is thereby absent and preserving the variant otherwise. So our verdicts
// match, except for the two per-cell-documented laxities (fields-less record;
// precision-less decimal).
func TestDifferentialFastavroReservedExactCase(t *testing.T) {
	o := startOracle(t)
	for _, row := range exactCaseVariantOnlyRows() {
		resp := o.call(oracleJob{Op: "parse", Schema: json.RawMessage(row.schema)})
		wantOK := row.wantErr == "" || row.favroOK
		if resp.OK != wantOK {
			t.Errorf("%s: fastavro ok=%v err=%q; want ok=%v\nschema: %s", row.label, resp.OK, resp.Err, wantOK, row.schema)
		}
	}
	fieldCells := []struct {
		schema string
		wantOK bool
	}{
		{`{"type":"record","name":"R","fields":[{"NAME":"f","type":"int"}]}`, false},
		{`{"type":"record","name":"R","fields":[{"name":"f","TYPE":"int"}]}`, false},
		{`{"type":"record","name":"R","fields":[{"name":"f","type":"int","DEFAULT":7}]}`, true},
		{`{"type":"record","name":"R","fields":[{"name":"f","type":"int","DOC":"note"}]}`, true},
		{`{"type":"record","name":"R","fields":[{"name":"f","type":"int","ALIASES":["g"]}]}`, true},
		{`{"type":"record","name":"R","fields":[{"name":"f","type":"int","ORDER":"descending"}]}`, true},
	}
	for _, c := range fieldCells {
		resp := o.call(oracleJob{Op: "parse", Schema: json.RawMessage(c.schema)})
		if resp.OK != c.wantOK {
			t.Errorf("field cell: fastavro ok=%v err=%q; want ok=%v\nschema: %s", resp.OK, resp.Err, c.wantOK, c.schema)
		}
	}
}

// ---------- stray_precision_scale_test.go ----------

// Stray "precision"/"scale" schema attributes are inert metadata, not parse
// errors. The spec says "Attributes not defined in this document are permitted
// as metadata" (Specification/_index.md:43), so an attribute the parser does
// not consume is a plain custom property. We consume precision/scale as
// decimal parameters exactly when the node is a recognized decimal carrier,
// meaning logicalType "decimal" on bytes or fixed, where the parser
// validates them. Every placement carries them in Props as written, matching
// the field level and both references (fastavro 1.12.2 executed 9/9 accepts).
// Java's LogicalTypes.fromSchemaImpl returns null when logicalType is absent,
// so precision is never consulted (LogicalTypes.java:127-130).
//
// The field level follows the same consumed-conditional rule, with the decimal
// lift as the consumer. The pair is consumed exactly when the field declares
// logicalType "decimal" and the lift target is a bytes/fixed carrier
// as-written. There a malformed body rejects loudly, naming the key; treating
// it as absent would silently parse as decimal(p,0), scale being optional.
// Everywhere else any body shape is an ordinary SchemaField.Props property
// (Java's FIELD_RESERVED never includes the pair,
// so it never consumes them). The matrix below crosses a body-shape axis over every
// placement for exactly this reason.
//
// Pre-fix, validateLogical's tail rejected any leftover precision/scale exactly
// when no logical, or a valid non-decimal logical, accompanied them. The same
// stray keys parsed when the logical placement was invalid, and the field level
// already treated them as inert props. So we disagreed with ourselves across
// levels and across placements.
func TestMatrix_StrayPrecisionScaleParses(t *testing.T) {
	cases := []struct {
		name  string
		src   string
		props map[string]any
	}{
		{"int-precision", `{"type":"int","precision":3}`, map[string]any{"precision": int64(3)}},
		{"uuid-string-precision", `{"type":"string","logicalType":"uuid","precision":3}`, map[string]any{"logicalType": "uuid", "precision": int64(3)}},
		{"timestamp-long-precision", `{"type":"long","logicalType":"timestamp-millis","precision":3}`, map[string]any{"logicalType": "timestamp-millis", "precision": int64(3)}},
		{"record-precision", `{"type":"record","name":"R","precision":3,"fields":[{"name":"a","type":"int"}]}`, map[string]any{"precision": int64(3)}},
		{"fixed-precision", `{"type":"fixed","name":"F","size":4,"precision":3}`, map[string]any{"precision": int64(3)}},
		{"array-scale", `{"type":"array","items":"int","scale":1}`, map[string]any{"scale": int64(1)}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, err := avro.Parse(c.src)
			if err != nil {
				t.Fatalf("Parse(%s) rejected stray precision/scale: %v", c.src, err)
			}
			root := s.Root()
			if root.Precision != 0 || root.Scale != 0 {
				t.Errorf("stray keys consumed into Precision=%d/Scale=%d; want both 0 (Props-only)", root.Precision, root.Scale)
			}
			if !reflect.DeepEqual(root.Props, c.props) {
				t.Errorf("Root().Props = %#v; want %#v", root.Props, c.props)
			}
		})
	}
}

// The today-accepted invalid-logical placements (unknown logical,
// decimal-on-a-wrong-carrier, including via a named reference) used to consume
// stray precision/scale into SchemaNode.Precision/Scale. Those fields are
// documented as validated decimal parameters, yet nothing validated these:
// precision -5 surfaced there, and Props was left empty. Under the uniform
// routing rule they are plain Props like every other non-consumed placement,
// on the Root() metadata surface and the CustomType callback surface.
// Precision/Scale hold only #55-validated decimal parameters.
func TestMatrix_BogusLogicalStrayKeysSurfaceAsProps(t *testing.T) {
	type want struct {
		precision, scale int
		props            map[string]any
	}
	cases := []struct {
		name string
		src  string
		want want
	}{
		{
			"decimal-on-int",
			`{"type":"int","logicalType":"decimal","precision":3}`,
			want{0, 0, map[string]any{"logicalType": "decimal", "precision": int64(3)}},
		},
		{
			"decimal-on-int-unvalidated-value",
			`{"type":"int","logicalType":"decimal","precision":-5}`,
			want{0, 0, map[string]any{"logicalType": "decimal", "precision": int64(-5)}},
		},
		{
			"unknown-logical-on-int",
			`{"type":"int","logicalType":"myLogical","precision":3}`,
			want{0, 0, map[string]any{"logicalType": "myLogical", "precision": int64(3)}},
		},
		{
			// Control: the recognized decimal carrier keeps consuming into
			// Precision/Scale, and Props holds the keys as written.
			"decimal-on-bytes-consumed",
			`{"type":"bytes","logicalType":"decimal","precision":2,"scale":1}`,
			want{2, 1, map[string]any{"logicalType": "decimal", "precision": int64(2), "scale": int64(1)}},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, err := avro.Parse(c.src)
			if err != nil {
				t.Fatalf("Parse(%s): %v", c.src, err)
			}
			root := s.Root()
			if root.Precision != c.want.precision || root.Scale != c.want.scale {
				t.Errorf("Precision/Scale = %d/%d; want %d/%d", root.Precision, root.Scale, c.want.precision, c.want.scale)
			}
			if !reflect.DeepEqual(root.Props, c.want.props) {
				t.Errorf("Root().Props = %#v; want %#v", root.Props, c.want.props)
			}

			// Root().Schema() must rebuild the same schema: the stray keys
			// re-emit (from Props post-fix), and the rebuilt schema routes
			// identically.
			s2, err := root.Schema()
			if err != nil {
				t.Fatalf("Root().Schema() rebuild: %v", err)
			}
			root2 := s2.Root()
			if root2.Precision != c.want.precision || root2.Scale != c.want.scale || !reflect.DeepEqual(root2.Props, c.want.props) {
				t.Errorf("rebuilt Precision/Scale/Props = %d/%d/%#v; want %d/%d/%#v",
					root2.Precision, root2.Scale, root2.Props, c.want.precision, c.want.scale, c.want.props)
			}
		})
	}

	t.Run("reference-decimal-precision", func(t *testing.T) {
		s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[
			{"name":"F","type":{"type":"fixed","name":"Fx","size":4}},
			{"name":"b","type":{"type":"Fx","logicalType":"decimal","precision":3}}]}`)
		ref := s.Root().Fields[1].Type
		if ref.Precision != 0 {
			t.Errorf("reference node consumed stray precision into Precision=%d; want 0", ref.Precision)
		}
		wantProps := map[string]any{"logicalType": "decimal", "precision": int64(3)}
		if !reflect.DeepEqual(ref.Props, wantProps) {
			t.Errorf("reference node Props = %#v; want %#v", ref.Props, wantProps)
		}
	})

	// Policy pin (green by construction): the Resolve surface follows the
	// inert rule too. A CustomType-resurrected decimal on a wrong carrier no
	// longer carries stray precision into the internal node. So the match's
	// decimal precision/scale comparison sees 0/0 on both sides, and differing
	// stray values cannot fail a resolve; consumed decimals with differing
	// parameters keep rejecting.
	t.Run("resolve-inert-vs-consumed", func(t *testing.T) {
		ct := avro.CustomType{
			LogicalType: "decimal",
			Decode:      func(v any, _ *avro.SchemaNode) (any, error) { return v, nil },
		}
		w, err := avro.Parse(`{"type":"int","logicalType":"decimal","precision":3}`, avro.WithCustomType(ct))
		if err != nil {
			t.Fatalf("writer Parse: %v", err)
		}
		r, err := avro.Parse(`{"type":"int","logicalType":"decimal","precision":4}`, avro.WithCustomType(ct))
		if err != nil {
			t.Fatalf("reader Parse: %v", err)
		}
		if _, err := avro.Resolve(w, r); err != nil {
			t.Errorf("Resolve with differing STRAY precision must succeed (inert metadata): %v", err)
		}

		// Control: consumed decimal parameters still gate resolution.
		wc := avro.MustParse(`{"type":"bytes","logicalType":"decimal","precision":3}`)
		rc := avro.MustParse(`{"type":"bytes","logicalType":"decimal","precision":4}`)
		if _, err := avro.Resolve(wc, rc); err == nil {
			t.Errorf("Resolve with differing CONSUMED precision must keep rejecting")
		}
	})

	t.Run("customtype-callback-surface", func(t *testing.T) {
		var sawPrecision, sawScale int
		var sawProps map[string]any
		ct := avro.CustomType{
			LogicalType: "decimal",
			Decode: func(v any, n *avro.SchemaNode) (any, error) {
				sawPrecision, sawScale, sawProps = n.Precision, n.Scale, n.Props
				return v, nil
			},
		}
		s := avrotest.MustParse(t, `{"type":"int","logicalType":"decimal","precision":3}`, avro.WithCustomType(ct))
		enc := avrotest.MustAppendEncode(t, s, nil, int32(7))
		var out any
		avrotest.MustDecode(t, s, enc, &out)
		if sawPrecision != 0 || sawScale != 0 {
			t.Errorf("callback saw Precision=%d/Scale=%d; want 0/0 (Props-only)", sawPrecision, sawScale)
		}
		wantProps := map[string]any{"logicalType": "decimal", "precision": int64(3)}
		if !reflect.DeepEqual(sawProps, wantProps) {
			t.Errorf("callback saw Props = %#v; want %#v", sawProps, wantProps)
		}
	})
}

// ---------------------------------------------------------------------------
// Field-level pins: malformed precision/scale bodies.

// A field-level "precision"/"scale" whose body fails the int shape is an inert
// custom property wherever the pair is unconsumed. That means no field
// logicalType, a non-decimal one, or a decimal whose lift target is not a
// bytes/fixed carrier. It rides to SchemaField.Props verbatim, exactly like a
// valid-int unconsumed pair. Java never validates field-level precision/scale
// (FIELD_RESERVED omits them, Schema.java:503-504, so parseProperties
// preserves them), and fastavro 1.12.2 accepts and preserves them verbatim.
// Only a consumed placement keeps the loud shape reject.
func TestMatrix_FieldPrecisionScaleMalformedUnconsumedInert(t *testing.T) {
	cases := []struct {
		name  string
		src   string
		props map[string]any
	}{
		{
			"no-logical-string-precision",
			`{"type":"record","name":"R","fields":[{"name":"f","type":"int","precision":"x"}]}`,
			map[string]any{"precision": "x"},
		},
		{
			"no-logical-float-scale",
			`{"type":"record","name":"R","fields":[{"name":"f","type":"int","scale":3.5}]}`,
			map[string]any{"scale": 3.5},
		},
		{
			"non-decimal-logical-string-precision",
			`{"type":"record","name":"R","fields":[{"name":"f","type":"int","logicalType":"myLogical","precision":"x"}]}`,
			map[string]any{"logicalType": "myLogical", "precision": "x"},
		},
		{
			"decimal-non-carrier-string-precision",
			`{"type":"record","name":"R","fields":[{"name":"f","type":"int","logicalType":"decimal","precision":"x"}]}`,
			map[string]any{"logicalType": "decimal", "precision": "x"},
		},
		{
			"decimal-union-non-carrier-float-scale",
			`{"type":"record","name":"R","fields":[{"name":"f","type":["null","int"],"logicalType":"decimal","scale":1.5}]}`,
			map[string]any{"logicalType": "decimal", "scale": 1.5},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, err := avro.Parse(c.src)
			if err != nil {
				t.Fatalf("Parse(%s) rejected an unconsumed malformed field precision/scale: %v", c.src, err)
			}
			f := s.Root().Fields[0]
			if !reflect.DeepEqual(f.Props, c.props) {
				t.Errorf("SchemaField.Props = %#v; want verbatim %#v", f.Props, c.props)
			}
			if f.Type.Precision != 0 || f.Type.Scale != 0 {
				t.Errorf("field's type node consumed the pair: Precision/Scale = %d/%d; want 0/0", f.Type.Precision, f.Type.Scale)
			}
			// String() re-emits the as-written form; the reparse agrees.
			s2, err := avro.Parse(s.String())
			if err != nil {
				t.Fatalf("String() reparse: %v", err)
			}
			if !reflect.DeepEqual(s2.Root().Fields[0].Props, c.props) {
				t.Errorf("String() reparse Props = %#v; want %#v", s2.Root().Fields[0].Props, c.props)
			}
			// The rebuild keeps the pair field-level on the rebuilt surface.
			root := s.Root()
			rb, err := root.Schema()
			if err != nil {
				t.Fatalf("Root().Schema() rebuild: %v", err)
			}
			if !reflect.DeepEqual(rb.Root().Fields[0].Props, c.props) {
				t.Errorf("rebuild Props = %#v; want %#v", rb.Root().Fields[0].Props, c.props)
			}
		})
	}
}

// Flat (goavro-style) complex fields mean their lifted nested form (#56), so
// the malformed-pair verdict must equal the nested twin's on every cell. The
// pair flows into the lifted type object, routed by flatLiftTypeMap, and the
// type-level consumed gate rules there: inert on a non-decimal lifted kind,
// reject on a lifted decimal carrier. The field arms must not pre-empt the
// lift. fastavro rejects the flat spelling outright (UnknownType), so we
// anchor the cross-impl comparison on the nested twin.
func TestRegression_FlatFieldMalformedPrecisionMatchesNestedTwin(t *testing.T) {
	cases := []struct {
		name         string
		flat, nested string
	}{
		{
			"enum-inert",
			`{"type":"record","name":"R","fields":[{"name":"E","type":"enum","symbols":["A"],"precision":"x"}]}`,
			`{"type":"record","name":"R","fields":[{"name":"E","type":{"type":"enum","name":"E","symbols":["A"],"precision":"x"}}]}`,
		},
		{
			"fixed-decimal-reject",
			`{"type":"record","name":"R","fields":[{"name":"D","type":"fixed","size":8,"logicalType":"decimal","precision":"x"}]}`,
			`{"type":"record","name":"R","fields":[{"name":"D","type":{"type":"fixed","name":"D","size":8,"logicalType":"decimal","precision":"x"}}]}`,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fs, ferr := avro.Parse(c.flat)
			ns, nerr := avro.Parse(c.nested)
			if (ferr == nil) != (nerr == nil) {
				t.Fatalf("flat/nested twin verdicts diverge:\n flat   %v\n nested %v", ferr, nerr)
			}
			if ferr != nil {
				return
			}
			// Accepted: the pair surfaces on the lifted type node's Props on
			// both spellings. Per #56 flat surfaces post-lift, and neither the
			// defining keys nor the routed pair sit in SchemaField.Props.
			for who, s := range map[string]*avro.Schema{"flat": fs, "nested": ns} {
				tp := s.Root().Fields[0].Type
				if got := tp.Props["precision"]; got != "x" {
					t.Errorf("%s: lifted type Props[precision] = %#v; want verbatim \"x\"", who, got)
				}
				if tp.Precision != 0 {
					t.Errorf("%s: lifted type consumed malformed precision: %d", who, tp.Precision)
				}
			}
		})
	}
}

// Consumed placements keep the loud shape reject, fired from the recorded
// per-key shape error and naming the key. The scale cell is the guard against
// "treat malformed as absent". Because scale is optional, dropping a malformed
// one beside a valid precision would silently parse as decimal(p,0), a silent
// wire-semantics change (#55 anti-silent-drop). Consumption follows what
// the lift lands on, not where it points. The pair is consumed exactly where
// the target's effective logical is "decimal" on a bytes/fixed carrier; that
// logical is the target's own when it has one, else the field's. The
// own-logical-is-decimal cells keep that rule from being loosened into
// "any annotation of its own is inert".
func TestMatrix_FieldDecimalConsumedMalformedParamReject(t *testing.T) {
	cases := []struct{ name, src, key string }{
		{
			"bytes-primitive-precision",
			`{"type":"record","name":"R","fields":[{"name":"f","type":"bytes","logicalType":"decimal","precision":"x","scale":0}]}`,
			"precision",
		},
		{
			"scale-optional-guard",
			`{"type":"record","name":"R","fields":[{"name":"f","type":"bytes","logicalType":"decimal","precision":4,"scale":"x"}]}`,
			"scale",
		},
		{
			"union-carrier-precision",
			`{"type":"record","name":"R","fields":[{"name":"f","type":["null","bytes"],"logicalType":"decimal","precision":"x"}]}`,
			"precision",
		},
		{
			"type-object-carrier-precision",
			`{"type":"record","name":"R","fields":[{"name":"f","type":{"type":"bytes"},"logicalType":"decimal","precision":"x"}]}`,
			"precision",
		},
		{
			// The discriminating cell: the target's own logical is
			// decimal, so the field's parameters land on a real decimal
			// carrier and are genuinely consumed. We prove that by wire
			// below rather than assume it.
			"target-own-logical-decimal-precision",
			`{"type":"record","name":"R","fields":[{"name":"f","type":{"type":"bytes","logicalType":"decimal"},"logicalType":"decimal","precision":"x","scale":2}]}`,
			"precision",
		},
		{
			"fixed-target-own-logical-decimal-precision",
			`{"type":"record","name":"R","fields":[{"name":"f","type":{"type":"fixed","name":"F","size":4,"logicalType":"decimal"},"logicalType":"decimal","precision":"x","scale":2}]}`,
			"precision",
		},
		{
			"nested-type-level-control",
			`{"type":"bytes","logicalType":"decimal","precision":"x","scale":0}`,
			"",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := avro.Parse(c.src)
			if err == nil {
				t.Fatalf("Parse(%s) accepted; want consumed-placement shape reject", c.src)
			}
			if c.key != "" && !strings.Contains(err.Error(), c.key) {
				t.Errorf("reject does not name the malformed key %q: %v", c.key, err)
			}
		})
	}
}

// Valid-int unconsumed pair: it is observable on SchemaField.Props, the
// String() render, and the rebuild, the surfaces the malformed forms must
// match.
func TestRegression_FieldPrecisionValidUnconsumedSurfacesInProps(t *testing.T) {
	s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[{"name":"f","type":"int","precision":3}]}`)
	f := s.Root().Fields[0]
	if got := f.Props["precision"]; got != int64(3) {
		t.Errorf("SchemaField.Props[precision] = %#v; want int64(3)", got)
	}
	if !strings.Contains(s.String(), `"precision":3`) {
		t.Errorf("String() dropped the unconsumed field precision: %s", s.String())
	}
	root := s.Root()
	rb := avrotest.MustNodeSchema(t, root)
	if got := rb.Root().Fields[0].Props["precision"]; got != int64(3) {
		t.Errorf("rebuild Props[precision] = %#v; want int64(3)", got)
	}
}

// ---------------------------------------------------------------------------
// Class matrix: stray-precision/scale placement x level x kind.
//
// Here we lock the whole class the stray-precision fix belongs to, not just
// the filed instance: every placement, at both levels, across every kind class
// the parser routes differently. Per accepted cell it asserts the verdict, the
// Props-vs-Precision/Scale routing, and the B15 axes-3&4 round trips. For cells
// whose precision/scale are inert it also asserts that the wire bytes and the
// Canonical()/Rabin fingerprint are identical to the stray-free twin. That is
// asserted rather than assumed, and calibrated against fastavro's PCF by
// execution in TestMatrix_StrayPrecisionScaleFastavroPCF. Reject cells are the
// #55 controls: recognized-decimal carriers with invalid parameters keep
// hard-rejecting.

type strayPSCell struct {
	placement string // no-logical | unknown-logical | valid-logical | decimal-valid | decimal-invalid
	kind      string // int | bytes | string | long | fixed | record | array
	level     string // type | field | union-field
	body      string // the params' JSON shape: valid | quoted | float | nonnum | overflow | array
}

// strayPSBodies are the JSON shapes injected for each param value: the valid
// int form plus every malformed class a lax reader could coerce. Those classes
// are quoted digits (a string), a non-integral float (truncation bait), a
// non-numeric string, an int64-overflow literal, and an array. Where the pair
// is unconsumed, every shape is an inert custom property surfacing verbatim;
// where it is consumed, every malformed shape hard-rejects (#41's quoted form
// included).
var strayPSBodies = []string{"valid", "quoted", "float", "nonnum", "overflow", "array"}

const strayPSOverflowLit = "99999999999999999999"

// strayPSBodyJSON renders the raw JSON body for a param whose valid-int
// value is n.
func strayPSBodyJSON(body string, n int) string {
	switch body {
	case "valid":
		return strconv.Itoa(n)
	case "quoted":
		return fmt.Sprintf("%q", strconv.Itoa(n))
	case "float":
		return "3.7"
	case "nonnum":
		return `"x"`
	case "overflow":
		return strayPSOverflowLit
	case "array":
		return "[3]"
	}
	panic("unknown body " + body)
}

// strayPSBodyProps is the Props image of the injected body under the
// documented numeric normalization. That normalization is value-based: int64
// for whole numbers in range, json.Number for pure-digit integers beyond
// int64, float64 for non-integers; everything else is the natural Go type,
// verbatim.
func strayPSBodyProps(body string, n int) any {
	switch body {
	case "valid":
		return int64(n)
	case "quoted":
		return strconv.Itoa(n)
	case "float":
		return 3.7
	case "nonnum":
		return "x"
	case "overflow":
		return json.Number(strayPSOverflowLit)
	case "array":
		return []any{int64(3)}
	}
	panic("unknown body " + body)
}

// strayPSAttrs returns the logicalType value ("" if none) and the
// precision/scale params injected for a cell.
func strayPSAttrs(placement, kind string) (logical string, params [][2]any) {
	switch placement {
	case "no-logical":
		return "", [][2]any{{"precision", 3}, {"scale", 1}}
	case "unknown-logical":
		return "myLogical", [][2]any{{"precision", 3}}
	case "valid-logical":
		return map[string]string{
			"int":    "date",
			"long":   "timestamp-millis",
			"string": "uuid",
			"bytes":  "big-decimal",
			"fixed":  "duration",
			// No logical is valid on record/array: the known name
			// soft-drops off the wrong carrier, keys stay stray.
			"record": "timestamp-millis",
			"array":  "timestamp-millis",
		}[kind], [][2]any{{"precision", 3}}
	case "decimal-valid":
		return "decimal", [][2]any{{"precision", 2}, {"scale", 1}}
	case "decimal-invalid":
		if kind == "fixed" {
			// Over fixed(1) capacity: the #55 capacity arm.
			return "decimal", [][2]any{{"precision", 99}}
		}
		// precision must be positive: the #55 positivity arm.
		return "decimal", [][2]any{{"precision", 0}}
	}
	panic("unknown placement " + placement)
}

func (c strayPSCell) fixedSize() int {
	switch c.placement {
	case "valid-logical":
		return 12 // duration requires fixed(12)
	case "decimal-invalid":
		return 1 // capacity 2 digits < precision 99
	}
	return 4
}

// carrier reports whether the cell's kind can consume decimal params.
func (c strayPSCell) carrier() bool { return c.kind == "bytes" || c.kind == "fixed" }

// malformed reports whether the injected bodies fail the int shape.
func (c strayPSCell) malformed() bool { return c.body != "valid" }

// consumedPlacement reports whether this cell's placement/kind make
// precision/scale decimal-consumed: logicalType "decimal" on a bytes/fixed
// carrier. At the type level the carrier is the node's own kind; at the field
// levels it is the lift target's kind, the same rule
// (decimalConsumesPrecisionScale). That is what makes the field verdict equal
// the type verdict on every cell.
func (c strayPSCell) consumedPlacement() bool {
	return (c.placement == "decimal-valid" || c.placement == "decimal-invalid") && c.carrier()
}

// consumed reports whether the params land in Precision/Scale, the validated
// decimal parameters, which happens on a consumed placement holding
// well-shaped values.
func (c strayPSCell) consumed() bool {
	return c.placement == "decimal-valid" && c.carrier() && !c.malformed()
}

// rejects reports whether the cell must hard-reject at parse. That covers the
// #55 semantic rejects (well-shaped but invalid parameters) and the
// consumed-placement shape rejects (malformed bodies where consumed).
func (c strayPSCell) rejects() bool {
	return c.consumedPlacement() && (c.malformed() || c.placement == "decimal-invalid")
}

// attrsJSON renders `,"logicalType":"x","precision":3,...` (or "" when
// stripParams is set and there is no logical). stripParams builds the
// stray-free twin: the logical stays, only precision/scale go. body picks
// the params' JSON shape.
func strayPSAttrsJSON(logical string, params [][2]any, stripParams bool, body string) string {
	var sb strings.Builder
	if logical != "" {
		fmt.Fprintf(&sb, `,"logicalType":%q`, logical)
	}
	if !stripParams {
		for _, p := range params {
			fmt.Fprintf(&sb, `,%q:%s`, p[0], strayPSBodyJSON(body, p[1].(int)))
		}
	}
	return sb.String()
}

// schemaJSON builds the cell's schema; twin strips precision/scale.
func (c strayPSCell) schemaJSON(twin bool) string {
	logical, params := strayPSAttrs(c.placement, c.kind)
	attrs := strayPSAttrsJSON(logical, params, twin, c.body)
	if c.level == "type" {
		switch c.kind {
		case "int", "long", "string", "bytes":
			return fmt.Sprintf(`{"type":%q%s}`, c.kind, attrs)
		case "fixed":
			return fmt.Sprintf(`{"type":"fixed","name":"F","size":%d%s}`, c.fixedSize(), attrs)
		case "record":
			return fmt.Sprintf(`{"type":"record","name":"R","fields":[{"name":"x","type":"int"}]%s}`, attrs)
		case "array":
			return fmt.Sprintf(`{"type":"array","items":"int"%s}`, attrs)
		}
	}
	var typ string
	switch c.kind {
	case "int", "long", "string", "bytes":
		typ = fmt.Sprintf("%q", c.kind)
	case "fixed":
		typ = fmt.Sprintf(`{"type":"fixed","name":"F","size":%d}`, c.fixedSize())
	case "record":
		typ = `{"type":"record","name":"Inner","fields":[{"name":"x","type":"int"}]}`
	case "array":
		typ = `{"type":"array","items":"int"}`
	}
	if c.level == "union-field" {
		// The attrs sit on the field beside a ["null", T] union type. The
		// lift's union arm targets the first non-null branch, so the
		// consumed rule follows that branch's kind.
		return fmt.Sprintf(`{"type":"record","name":"Host","fields":[{"name":"a","type":["null",%s]%s}]}`, typ, attrs)
	}
	return fmt.Sprintf(`{"type":"record","name":"Host","fields":[{"name":"a","type":%s%s}]}`, typ, attrs)
}

// value returns a wire-encodable value for the cell, compatible with whichever
// logical actually applies: uuid wants UUID-format text, big-decimal and
// consumed decimal want *big.Rat, duration wants Duration.
func (c strayPSCell) value() any {
	if c.consumed() {
		v := any(big.NewRat(3, 2)) // 1.5: precision 2, scale 1
		if c.level == "field" || c.level == "union-field" {
			return map[string]any{"a": v}
		}
		return v
	}
	var v any
	switch c.kind {
	case "int":
		v = int32(7)
	case "long":
		v = int64(7)
	case "string":
		v = "12345678-1234-5678-1234-567812345678"
	case "bytes":
		if c.placement == "valid-logical" { // big-decimal applies
			v = big.NewRat(1, 2)
		} else {
			v = []byte{1, 2}
		}
	case "fixed":
		if c.placement == "valid-logical" { // duration applies
			v = avro.Duration{Months: 1, Days: 2, Milliseconds: 3}
		} else {
			v = []byte{1, 2, 3, 4}
		}
	case "record":
		v = map[string]any{"x": int32(7)}
	case "array":
		v = []int32{1, 2}
	}
	if c.level == "field" || c.level == "union-field" {
		return map[string]any{"a": v}
	}
	return v
}

// paramsPropsMap converts the injected params to the exact Props content
// expected on the surfaced node, per the injected body shape. Whole numbers
// are int64 per the Props contract; other shapes surface as their natural Go
// type, verbatim.
func strayPSParamsProps(params [][2]any, body string) map[string]any {
	m := make(map[string]any, len(params))
	for _, p := range params {
		m[p[0].(string)] = strayPSBodyProps(body, p[1].(int))
	}
	return m
}

// reportedLogical is the LogicalType the metadata reports for the cell: the
// logicalType as written.
func (c strayPSCell) reportedLogical() string {
	logical, _ := strayPSAttrs(c.placement, c.kind)
	return logical
}

// assertRouting checks the Props-vs-Precision/Scale routing on the surfaced
// metadata of s for the cell. Props holds every attribute as written,
// LogicalType holds the logicalType as written, and Precision and Scale hold
// a decimal's parameters on bytes or fixed.
func (c strayPSCell) assertRouting(t *testing.T, s *avro.Schema, when string) {
	t.Helper()
	logical, params := strayPSAttrs(c.placement, c.kind)
	root := s.Root()
	want := strayPSParamsProps(params, c.body)
	if logical != "" {
		want["logicalType"] = logical
	}
	wantP, wantS := 0, 0
	if c.consumed() {
		wantP, wantS = 2, 1
	}
	if c.level == "type" {
		if root.Precision != wantP || root.Scale != wantS {
			t.Errorf("%s: Precision/Scale = %d/%d; want %d/%d", when, root.Precision, root.Scale, wantP, wantS)
		}
		if !reflect.DeepEqual(root.Props, want) {
			t.Errorf("%s: Props = %#v; want %#v", when, root.Props, want)
		}
		if root.LogicalType != c.reportedLogical() {
			t.Errorf("%s: LogicalType = %q; want %q", when, root.LogicalType, c.reportedLogical())
		}
		return
	}
	// Field levels (plain and union-typed): every attribute stays in the
	// field's Props as written. The lift's target, the concrete type or the
	// union's first non-null branch, reports the logical type the lift puts
	// there, and no type node's Props gains the field's keys.
	f := root.Fields[0]
	if !reflect.DeepEqual(f.Props, want) {
		t.Errorf("%s: field Props = %#v; want %#v", when, f.Props, want)
	}
	target := &f.Type
	if c.level == "union-field" {
		target = &f.Type.Branches[1]
		if f.Type.LogicalType != "" || f.Type.Precision != 0 || f.Type.Scale != 0 || len(f.Type.Props) != 0 {
			t.Errorf("%s: union node LogicalType/Precision/Scale/Props = %q/%d/%d/%#v; want empty", when,
				f.Type.LogicalType, f.Type.Precision, f.Type.Scale, f.Type.Props)
		}
	}
	if target.LogicalType != c.reportedLogical() || target.Precision != wantP || target.Scale != wantS {
		t.Errorf("%s: lift target LogicalType/Precision/Scale = %q/%d/%d; want %q/%d/%d", when,
			target.LogicalType, target.Precision, target.Scale, c.reportedLogical(), wantP, wantS)
	}
	if len(target.Props) != 0 {
		t.Errorf("%s: lift target Props = %#v; want empty", when, target.Props)
	}
}

func TestMatrix_StrayPrecisionScalePlacement(t *testing.T) {
	placements := []string{"no-logical", "unknown-logical", "valid-logical", "decimal-valid", "decimal-invalid"}
	kinds := []string{"int", "bytes", "string", "long", "fixed", "record", "array"}
	levels := []string{"type", "field", "union-field"}

	for _, level := range levels {
		for _, placement := range placements {
			for _, kind := range kinds {
				for _, body := range strayPSBodies {
					c := strayPSCell{placement: placement, kind: kind, level: level, body: body}
					t.Run(level+"/"+placement+"/"+kind+"/"+body, func(t *testing.T) {
						src := c.schemaJSON(false)
						s, err := avro.Parse(src)

						if c.rejects() {
							if err == nil {
								t.Fatalf("Parse(%s) accepted; want consumed-placement reject (#55 params / malformed shape)", src)
							}
							return
						}
						if err != nil {
							t.Fatalf("Parse(%s): %v", src, err)
						}

						// Routing on the as-parsed schema.
						c.assertRouting(t, s, "parsed")

						// Wire: the cell must encode, and for inert-key cells the
						// bytes must equal the stray-free twin's.
						enc, err := s.AppendEncode(nil, c.value())
						if err != nil {
							t.Fatalf("AppendEncode: %v", err)
						}
						if !c.consumed() {
							twin, err := avro.Parse(c.schemaJSON(true))
							if err != nil {
								t.Fatalf("twin Parse(%s): %v", c.schemaJSON(true), err)
							}
							twinEnc, err := twin.AppendEncode(nil, c.value())
							if err != nil {
								t.Fatalf("twin AppendEncode: %v", err)
							}
							if !bytes.Equal(enc, twinEnc) {
								t.Errorf("wire bytes diverge from stray-free twin:\n got %x\nwant %x", enc, twinEnc)
							}
							if !bytes.Equal(s.Canonical(), twin.Canonical()) {
								t.Errorf("Canonical diverges from stray-free twin:\n got %s\nwant %s", s.Canonical(), twin.Canonical())
							}
							gotFP := s.Fingerprint(avro.NewRabin())
							wantFP := twin.Fingerprint(avro.NewRabin())
							if !bytes.Equal(gotFP, wantFP) {
								t.Errorf("Rabin fingerprint diverges from stray-free twin: got %x want %x", gotFP, wantFP)
							}
						}

						// B15 axis 3: String() must reparse (schema-parse-time
						// validation accepts the as-written form it printed).
						s2, err := avro.Parse(s.String())
						if err != nil {
							t.Fatalf("reparse of String(): %v", err)
						}
						if !bytes.Equal(s2.Canonical(), s.Canonical()) {
							t.Errorf("String() reparse changed Canonical: %s -> %s", s.Canonical(), s2.Canonical())
						}
						c.assertRouting(t, s2, "String() reparse")

						// B15 axis 4: the metadata rebuild must produce a schema
						// that parses; the newly accepted shapes must rebuild.
						root := s.Root()
						rb, err := root.Schema()
						if err != nil {
							t.Fatalf("Root().Schema() rebuild: %v", err)
						}
						if !bytes.Equal(rb.Canonical(), s.Canonical()) {
							t.Errorf("rebuild changed Canonical: %s -> %s", s.Canonical(), rb.Canonical())
						}
						c.assertRouting(t, rb, "Root().Schema() rebuild")
					})
				}
			}
		}
	}
}

// TestMatrix_StrayPrecisionScaleFastavroPCF drives every cell we accept of the
// placement x kind x level x body grid through fastavro by execution. fastavro
// must parse the same spelling: it validates decimal parameters only where they
// are consumed. Its to_parsing_canonical_form must equal our Canonical(), since
// PCF strips attributes it does not define, which is also why the Rabin
// fingerprints agree cross-impl. Reject cells are not driven: they are the
// documented keep-strict side. The flat field spelling is likewise absent, since
// fastavro rejects it outright, so its cross-impl anchor is the nested twin.
func TestMatrix_StrayPrecisionScaleFastavroPCF(t *testing.T) {
	o := startOracle(t)
	check := func(t *testing.T, src string) {
		t.Helper()
		parse := o.call(oracleJob{Op: "parse", Schema: json.RawMessage(src)})
		if !parse.OK {
			t.Fatalf("fastavro rejected a twmb-accepted spelling: %s\n%s", parse.Err, src)
		}
		resp := o.call(oracleJob{Op: "canonical", Schema: json.RawMessage(src)})
		if !resp.OK {
			t.Fatalf("fastavro canonical failed for %s: %s", src, resp.Err)
		}
		got := string(avro.MustParse(src).Canonical())
		if got != resp.Canonical {
			t.Errorf("PCF diverges from fastavro for %s:\n twmb: %s\n fast: %s", src, got, resp.Canonical)
		}
	}
	for _, src := range []string{
		`{"type":"int","precision":3}`,
		`{"type":"record","name":"R","fields":[{"name":"a","type":{"type":"long","logicalType":"timestamp-millis","precision":3,"scale":1}}]}`,
	} {
		check(t, src)
	}
	// fastavro validates decimal parameters on any type-level object carrying
	// logicalType "decimal", carrier kind or not. Its validation demands numeric
	// values, and a truthiness gate skips falsy ones, which is why 0 and huge
	// positive ints pass. Java instead drops the whole logical on a non-carrier
	// via fromSchemaIgnoreInvalid, never reading the params, so it accepts these
	// spellings. We follow Java and the general unconsumed-is-inert rule. The
	// divergence is pinned by direction: these cells must keep rejecting in
	// fastavro, so a release that relaxes flips this loudly.
	fastavroRejects := func(c strayPSCell) bool {
		if c.level != "type" || c.carrier() {
			return false
		}
		if c.placement != "decimal-valid" && c.placement != "decimal-invalid" {
			return false
		}
		switch c.body {
		case "quoted", "float", "nonnum", "array":
			return true
		}
		return false
	}
	for _, level := range []string{"type", "field", "union-field"} {
		for _, placement := range []string{"no-logical", "unknown-logical", "valid-logical", "decimal-valid", "decimal-invalid"} {
			for _, kind := range []string{"int", "bytes", "string", "long", "fixed", "record", "array"} {
				for _, body := range strayPSBodies {
					c := strayPSCell{placement: placement, kind: kind, level: level, body: body}
					if c.rejects() {
						continue
					}
					t.Run(level+"/"+placement+"/"+kind+"/"+body, func(t *testing.T) {
						if fastavroRejects(c) {
							resp := o.call(oracleJob{Op: "parse", Schema: json.RawMessage(c.schemaJSON(false))})
							if resp.OK {
								t.Errorf("fastavro now ACCEPTS a spelling it used to reject (%s); re-check the recorded divergence rationale", c.schemaJSON(false))
							}
							return
						}
						check(t, c.schemaJSON(false))
					})
				}
			}
		}
	}
}

// A field-level logicalType annotation reaches its target through one
// navigation. The target is written in one of four spellings: bare primitive,
// type object, bare primitive as the first non-null union branch, or object as
// that branch. All four describe the same post-lift schema, so all four must
// reach the same verdict and the same wire.
//
// The arms disagreed before: the object arm completed missing precision/scale
// onto a target that already declared its own logicalType, while the union arm
// declined. So a bytes+decimal with field-level parameters built while its
// ["null", ...] twin rejected. Annotation and parameters are separate questions:
// closer to the type wins the annotation, and the field still completes
// parameters where the effective logical is decimal.
func TestRegression_FieldLogicalLiftSpellingParity(t *testing.T) {
	const fieldAttrs = `,"logicalType":"decimal","precision":4,"scale":2`
	val := map[string]any{"f": big.NewRat(123, 100)}

	build := func(t *testing.T, fieldType string) (string, error) {
		t.Helper()
		s, err := avro.Parse(`{"type":"record","name":"R","fields":[{"name":"f","type":` + fieldType + fieldAttrs + `}]}`)
		if err != nil {
			return "", err
		}
		b, err := s.Encode(val)
		if err != nil {
			return "", err
		}
		return hex.EncodeToString(b), nil
	}

	// Group 1: the target declares its own "decimal" and the field supplies
	// the parameters. Every spelling must build, and the two union spellings
	// must agree with each other. They carry a branch index the nested forms
	// do not.
	t.Run("target declares decimal, field supplies params", func(t *testing.T) {
		nested, err := build(t, `{"type":"bytes","logicalType":"decimal"}`)
		if err != nil {
			t.Fatalf("nested object spelling: %v", err)
		}
		union, err := build(t, `["null",{"type":"bytes","logicalType":"decimal"}]`)
		if err != nil {
			t.Fatalf("union spelling rejected while its nested twin built — the arms disagree: %v", err)
		}
		if union != "02"+nested {
			t.Errorf("union wire %s is not the null-union framing of the nested wire %s", union, nested)
		}
	})

	// Group 2: the field carries the annotation and the target declares
	// none. The bare-primitive and object spellings are the same schema.
	t.Run("field supplies annotation and params", func(t *testing.T) {
		bare, err := build(t, `"bytes"`)
		if err != nil {
			t.Fatalf("bare primitive: %v", err)
		}
		object, err := build(t, `{"type":"bytes"}`)
		if err != nil {
			t.Fatalf("type object: %v", err)
		}
		if bare != object {
			t.Errorf("bare primitive %s and type object %s describe the same schema but encode differently", bare, object)
		}
		unionBare, err := build(t, `["null","bytes"]`)
		if err != nil {
			t.Fatalf("union of bare primitive: %v", err)
		}
		unionObject, err := build(t, `["null",{"type":"bytes"}]`)
		if err != nil {
			t.Fatalf("union of type object: %v", err)
		}
		if unionBare != unionObject {
			t.Errorf("union spellings diverge: bare branch %s, object branch %s", unionBare, unionObject)
		}
		if unionBare != "02"+bare {
			t.Errorf("union wire %s is not the null-union framing of %s", unionBare, bare)
		}
	})
}

// Completing precision/scale only where the effective logical is "decimal" also
// stops them being written into a type whose logical is something else. That is
// unobservable, so this pins the claim rather than reasoning about it. The
// parameters are absent from the canonical form either way, and the wire is
// byte-identical, because nothing but the decimal codec reads them. Neutering
// the gate cannot fail this pin: both behaviors produce the same bytes, which
// is precisely what it asserts. It *would* fail if some future consumer started
// reading precision/scale off a non-decimal type.
func TestMatrix_FieldParamsOnNonDecimalTargetAreUnobservable(t *testing.T) {
	for _, c := range []struct{ name, fieldType, logical string }{
		{"bare-primitive-uuid", `"string"`, "uuid"},
		{"bare-primitive-unknown", `"long"`, "nonsense"},
		{"object-big-decimal", `{"type":"bytes","logicalType":"big-decimal"}`, "decimal"},
		{"object-uuid", `{"type":"bytes","logicalType":"uuid"}`, "decimal"},
	} {
		t.Run(c.name, func(t *testing.T) {
			mk := func(params string) *avro.Schema {
				t.Helper()
				s, err := avro.Parse(`{"type":"record","name":"R","fields":[{"name":"f","type":` +
					c.fieldType + `,"logicalType":"` + c.logical + `"` + params + `}]}`)
				if err != nil {
					t.Fatalf("Parse(params=%q): %v", params, err)
				}
				return s
			}
			with, without := mk(`,"precision":4,"scale":2`), mk(``)
			if !bytes.Equal(with.Canonical(), without.Canonical()) {
				t.Errorf("canonical form differs with/without the parameters:\n with: %s\n  w/o: %s", with.Canonical(), without.Canonical())
			}
			// Same for the scale, the parameter that would change a
			// decimal encoding if it were ever read here.
			other := mk(`,"precision":4,"scale":0`)
			if !bytes.Equal(with.Canonical(), other.Canonical()) {
				t.Errorf("canonical form depends on the scale on a non-decimal target: %s vs %s", with.Canonical(), other.Canonical())
			}
		})
	}
}

// ---------- straykey_routing_matrix_test.go ----------

// strayRouteCase enumerates one reserved key's shape battery: a body that
// parses as the key's schema shape (structural surfacing) and malformed
// bodies (Props verbatim). It also names the key's binding kind, whose shape
// errors must keep rejecting.
type strayRouteCase struct {
	key       string
	okBody    string   // shape-OK body (structural route on a non-binding kind)
	malformed []string // non-schema-shaped bodies (Props route)
	binding   string   // a carrier that binds the key (malformed must reject)
}

// The malformed bodies deliberately include shapes that pass a lax capture
// but fail the key's schema shape. A lax []any assert accepts a mixed-type
// array, which is not a []string. A lax numeric read truncates the JSON
// number 3.7, which is not an integer. These wedge bodies pin that the
// capture predicate and the shape verdict are one predicate.
var strayRouteCases = []strayRouteCase{
	{"items", `"int"`, []string{`3`, `{"type":3}`}, `{"type":"array","items":%s}`},
	{"values", `"int"`, []string{`true`, `[3]`}, `{"type":"map","values":%s}`},
	{"fields", `[{"name":"f","type":"int"}]`, []string{`3`, `[3]`, `[{"name":"f","type":"int","aliases":[1]}]`}, `{"type":"record","name":"BN","fields":%s}`},
	{"symbols", `["A"]`, []string{`3`, `[3]`, `["a",1]`}, `{"type":"enum","name":"BN","symbols":%s}`},
	{"size", `4`, []string{`"x"`, `true`, `3.7`, `99999999999999999999`}, `{"type":"fixed","name":"BN","size":%s}`},
	{"name", `"nm"`, []string{`3`, `[3]`}, `{"type":"record","name":%s,"fields":[]}`},
	{"namespace", `"ns"`, []string{`3`, `{}`}, `{"type":"record","namespace":%s,"name":"BN","fields":[]}`},
	{"aliases", `["al"]`, []string{`3`, `[3]`, `["a",1]`}, `{"type":"record","name":"BN","aliases":%s,"fields":[]}`},
	{"precision", `3`, []string{`"abc"`, `3.5`}, `{"type":"bytes","logicalType":"decimal","scale":0,"precision":%s}`},
	{"scale", `0`, []string{`"abc"`, `1.5`}, `{"type":"bytes","logicalType":"decimal","precision":3,"scale":%s}`},
}

// assertStrayStructuralZero asserts the structural surface for key is the
// zero value on n: a malformed stray body's only surface is Props verbatim.
// The metadata walker's capture and the Props routing share one shape
// verdict. So a body that rides to Props can never also surface a coerced
// image on the structural field. The structural field is set exactly when
// the key was consumed out of Props.
func assertStrayStructuralZero(t *testing.T, key string, n avro.SchemaNode, when string) {
	t.Helper()
	zero := true
	var got any
	switch key {
	case "items":
		zero, got = n.Items == nil, n.Items
	case "values":
		zero, got = n.Values == nil, n.Values
	case "fields":
		zero, got = n.Fields == nil, n.Fields
	case "symbols":
		zero, got = n.Symbols == nil, n.Symbols
	case "aliases":
		zero, got = n.Aliases == nil, n.Aliases
	case "size":
		zero, got = n.Size == 0, n.Size
	case "name":
		zero, got = n.Name == "", n.Name
	case "namespace":
		zero, got = n.Namespace == "", n.Namespace
	case "precision":
		zero, got = n.Precision == 0, n.Precision
	case "scale":
		zero, got = n.Scale == 0, n.Scale
	}
	if !zero {
		t.Errorf("%s: malformed stray %q fabricated a structural surface: %#v (want zero; Props verbatim is the only route)", when, key, got)
	}
}

// TestMatrix_StrayBodyShapeRouting crosses reserved key × body shape ×
// carrier against the surfacing route. On a kind that does not bind the
// key, a schema-shaped body surfaces structurally (as-written). A
// non-schema-shaped body rides in Props exactly like a custom property,
// verbatim, asserted against a twin schema carrying the same value under a
// non-reserved key. On the binding kind the shape error keeps
// rejecting. Wire codecs ignore both stray routes; the metadata rebuild
// round-trips them. fastavro accepts every accept cell (executed when
// AVRO_FASTAVRO_PYTHON is set). Java skips reserved keys wholesale on
// non-binding kinds (SCHEMA_RESERVED, Schema.java:175-176).
func TestMatrix_StrayBodyShapeRouting(t *testing.T) {
	t.Parallel()
	host := func(carrier string) string {
		return `{"type":"record","name":"Top","fields":[{"name":"a","type":` + carrier + `}]}`
	}
	for _, c := range strayRouteCases {
		for i, mal := range c.malformed {
			t.Run(fmt.Sprintf("%s_malformed%d_props", c.key, i), func(t *testing.T) {
				s, err := avro.Parse(host(`{"type":"int","` + c.key + `":` + mal + `}`))
				if err != nil {
					t.Fatalf("malformed stray on a non-binding kind rejected: %v", err)
				}
				n := s.Root().Fields[0].Type
				got, ok := n.Props[c.key]
				if !ok {
					t.Fatalf("stray %q not in Props: %v", c.key, n.Props)
				}
				twin := avro.MustParse(host(`{"type":"int","myprop":` + mal + `}`))
				want := twin.Root().Fields[0].Type.Props["myprop"]
				if !reflect.DeepEqual(got, want) {
					t.Errorf("Props[%q] = %#v, want the custom-prop image %#v", c.key, got, want)
				}
				assertStrayStructuralZero(t, c.key, n, "carrier")
				enc, err := s.Encode(map[string]any{"a": int32(7)})
				if err != nil {
					t.Fatalf("encode: %v", err)
				}
				var out map[string]any
				avrotest.MustDecode(t, s, enc, &out)
				root := s.Root()
				rb, err := root.Schema()
				if err != nil {
					t.Fatalf("rebuild: %v", err)
				}
				if got := rb.Root().Fields[0].Type.Props[c.key]; !reflect.DeepEqual(got, want) {
					t.Errorf("rebuild lost the Props route: %#v, want %#v", got, want)
				}
			})
			t.Run(fmt.Sprintf("%s_malformed%d_binding_rejects", c.key, i), func(t *testing.T) {
				if _, err := avro.Parse(host(fmt.Sprintf(c.binding, mal))); err == nil {
					t.Errorf("malformed %q on its binding kind accepted, want reject", c.key)
				}
			})
			t.Run(fmt.Sprintf("%s_malformed%d_ref_props", c.key, i), func(t *testing.T) {
				s, err := avro.Parse(`{"type":"record","name":"Top","fields":[
					{"name":"b","type":{"type":"record","name":"R","fields":[{"name":"x","type":"int"}]}},
					{"name":"a","type":{"type":"R","` + c.key + `":` + mal + `}}]}`)
				if err != nil {
					t.Fatalf("malformed stray on a wrapped reference rejected: %v", err)
				}
				n := s.Root().Fields[1].Type
				if n.Type != "R" {
					t.Fatalf("reference not preserved: %+v", n)
				}
				if _, ok := n.Props[c.key]; !ok {
					t.Errorf("stray %q not in the reference's Props: %v", c.key, n.Props)
				}
				assertStrayStructuralZero(t, c.key, n, "wrapped reference")
			})
			t.Run(fmt.Sprintf("%s_malformed%d_nested_props", c.key, i), func(t *testing.T) {
				// The malformed stray one level down, inside a schema-shaped
				// stray "items", so Root decides its shape a second time.
				nested := func(key string) string {
					return host(`{"type":"int","items":{"type":"int","` + key + `":` + mal + `}}`)
				}
				s, err := avro.Parse(nested(c.key))
				if err != nil {
					t.Fatalf("nested malformed stray rejected: %v", err)
				}
				n := s.Root().Fields[0].Type.Items
				if n == nil {
					t.Fatal("schema-shaped stray items did not surface")
				}
				want := avro.MustParse(nested("myprop")).Root().Fields[0].Type.Items.Props["myprop"]
				if got, ok := n.Props[c.key]; !ok || !reflect.DeepEqual(got, want) {
					t.Errorf("Props[%q] = %#v, want the custom-prop image %#v", c.key, got, want)
				}
				assertStrayStructuralZero(t, c.key, *n, "nested carrier")
			})
		}
		t.Run(c.key+"_shapeok_structural", func(t *testing.T) {
			s, err := avro.Parse(host(`{"type":"int","` + c.key + `":` + c.okBody + `}`))
			if err != nil {
				t.Fatalf("shape-OK stray rejected: %v", err)
			}
			n := s.Root().Fields[0].Type
			structural := true
			switch c.key {
			case "items":
				structural = n.Items != nil && n.Items.Type == "int"
			case "values":
				structural = n.Values != nil && n.Values.Type == "int"
			case "fields":
				structural = len(n.Fields) == 1 && n.Fields[0].Name == "f"
			case "symbols":
				structural = len(n.Symbols) == 1 && n.Symbols[0] == "A"
			case "name":
				structural = n.Name == "nm"
			case "namespace":
				structural = n.Namespace == "ns"
			case "aliases":
				structural = len(n.Aliases) == 1 && n.Aliases[0] == "al"
			case "precision", "scale":
				// Unconsumed off a decimal carrier: the props route is
				// the documented placement for valid values too.
				if _, ok := n.Props[c.key]; !ok {
					t.Errorf("valid %s off a decimal carrier not in Props: %v", c.key, n.Props)
				}
				return
			case "size":
				// Consumed nowhere on a primitive: reserved (not a
				// custom property), no structural field carries it.
			}
			if !structural {
				t.Errorf("shape-OK stray %q not surfaced structurally: %+v", c.key, n)
			}
			if _, ok := n.Props[c.key]; ok {
				t.Errorf("shape-OK stray %q leaked into Props", c.key)
			}
		})
	}
}

// TestDifferentialFastavroStrayBodyShapes drives every accept cell of the
// shape-routing matrix through fastavro's parser. fastavro ignores
// reserved keys on kinds that do not consume them, so each cell must
// parse there too.
func TestDifferentialFastavroStrayBodyShapes(t *testing.T) {
	o := startOracle(t)
	host := func(carrier string) string {
		return `{"type":"record","name":"Top","fields":[{"name":"a","type":` + carrier + `}]}`
	}
	for _, c := range strayRouteCases {
		bodies := append([]string{c.okBody}, c.malformed...)
		for _, body := range bodies {
			cell := host(`{"type":"int","` + c.key + `":` + body + `}`)
			if _, err := avro.Parse(cell); err != nil {
				// The routing matrix covers the cells we reject; this
				// differential asserts agreement on accepts only.
				continue
			}
			resp := o.call(oracleJob{Op: "parse", Schema: json.RawMessage(cell)})
			if !resp.OK {
				t.Errorf("fastavro rejected an accepted stray-shape cell: %s\n%s", resp.Err, cell)
			}
		}
	}
}

// The three pins below lock the malformed-stray single-surface invariant at
// the top level, with no host record. A body that does not parse as the
// reserved key's schema shape rides in Props verbatim and sets NO structural
// field. The wedge bodies are exactly the shapes a lax capture would coerce.
// A mixed-type array type-asserts as []any, where an element-wise assert
// fabricates "" for non-strings, and a non-integral number truncates under a
// plain numeric conversion. So a fabricated value here means the capture
// predicate has drifted from the shape verdict.

// ---------- written_zero_test.go ----------

// ---------------------------------------------------------------------------
// An attribute written as its destination's zero is written.
//
// A schema attribute read into a plain string or int has no companion saying
// whether the key appeared. So `x != ""` means two things at once: "the caller
// chose a value" and "the caller chose the value that happens to be my zero".
// Every reader guarded that way is silently wrong for exactly one input. Which
// way it is wrong depends on what the reader does with the answer: a validator
// skips the zero, an emitter drops it.
//
// Apache Avro has no such gap: it decides on the JSON node rather than on the
// parsed value. Its emission condition differs per attribute:
//
//   - doc emits when non-null (:1039 record, :1154 enum, :1367 fixed, :1062
//     field), so a doc written as "" survives.
//   - aliases emits when non-empty (:886 named, :1070 field), so an alias list
//     written as [] is dropped.
//   - order is decided on the node, `if (orderNode != null)
//     Order.valueOf(node.textValue().toUpperCase())` (:1895-1897), so an order
//     written as "" reaches valueOf and throws.
//   - logicalType is not reserved at all (:175-176), so parseProperties keeps it
//     as an ordinary schema property whatever its content, "" included.
//
// One blanket "was it written" rule for every attribute would therefore ship a
// divergence rather than fix one. These pin the four answers separately, each
// against the reference behavior that decides it.
//
// fastavro 1.12.2 preserves every one of these bodies verbatim (executed), so
// where Java and fastavro disagree the entry naming the deciding rule is the
// authority. The cases we deliberately keep dropping are pinned as such, rather
// than left to look like oversights.
// ---------------------------------------------------------------------------

// TestMatrix_EmptyOrderRejected pins the validator half. Presence and
// validity are one question. An order written as the empty string is a
// written order, and not one of the three the spec defines.
func TestMatrix_EmptyOrderRejected(t *testing.T) {
	const host = `{"type":"record","name":"R","fields":[{"name":"f","type":"int"%s}]}`
	if _, err := avro.Parse(strings.Replace(host, "%s", `,"order":""`, 1)); err == nil {
		t.Error(`"order":"" parsed; it is a written order and not one of ascending/descending/ignore`)
	} else if !strings.Contains(err.Error(), "order") {
		t.Errorf("the reject does not name the offending attribute: %v", err)
	}

	// The three legal orders keep parsing, and an absent order stays legal.
	// The check must key on written-ness, not on non-emptiness, or it would
	// reject every field that does not spell one.
	for _, ok := range []string{`,"order":"ascending"`, `,"order":"descending"`, `,"order":"ignore"`, ``} {
		if _, err := avro.Parse(strings.Replace(host, "%s", ok, 1)); err != nil {
			t.Errorf("%q must stay legal: %v", ok, err)
		}
	}

	// Case variants stay rejected. Apache Avro upper-cases before its own
	// lookup, but we match reserved attribute *values* by exact spelling.
	// A variant is a different string, not a different case of the same
	// one.
	for _, bad := range []string{`,"order":"ASCENDING"`, `,"order":"Ignore"`, `,"order":"asc"`} {
		if _, err := avro.Parse(strings.Replace(host, "%s", bad, 1)); err == nil {
			t.Errorf("%q parsed; the order comparison is exact-case", bad)
		}
	}
}

// TestMatrix_EmptyDocSurvivesWhereJavaEmitsOne pins the five placements
// Apache Avro carries a doc on: the four named kinds and the record field.
// There an empty doc is a doc and is emitted.
func TestMatrix_EmptyDocSurvivesWhereJavaEmitsOne(t *testing.T) {
	cases := []struct{ name, src string }{
		{"record", `{"type":"record","name":"R","doc":"","fields":[]}`},
		{"error", `{"type":"error","name":"E","doc":"","fields":[]}`},
		{"enum", `{"type":"enum","name":"En","doc":"","symbols":["A"]}`},
		{"fixed", `{"type":"fixed","name":"F","doc":"","size":1}`},
		{"field", `{"type":"record","name":"R","fields":[{"name":"f","type":"int","doc":""}]}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, err := avro.Parse(c.src)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			n := s.Root()
			rb, err := n.Schema()
			if err != nil {
				t.Fatalf("rebuild: %v", err)
			}
			if !strings.Contains(rb.String(), `"doc":""`) {
				t.Errorf("the rebuild dropped a written empty doc: %s", rb)
			}
			// A second pass must keep it, or the attribute survives
			// one rebuild and dies on the next.
			rbRoot := rb.Root()
			rb2, err := rbRoot.Schema()
			if err != nil {
				t.Fatalf("second rebuild: %v", err)
			}
			if rb2.String() != rb.String() {
				t.Errorf("emission is not a fixpoint:\n first %s\nsecond %s", rb, rb2)
			}
			// Nothing on the wire side may move. Neither the canonical form
			// nor the fingerprint carries doc at all.
			twin := avro.MustParse(strings.Replace(c.src, `"doc":"",`, "", 1))
			if !bytes.Equal(s.Canonical(), twin.Canonical()) {
				t.Errorf("canonical form differs from the doc-free twin: %s vs %s", s.Canonical(), twin.Canonical())
			}
			if !bytes.Equal(s.Fingerprint(avro.NewRabin()), twin.Fingerprint(avro.NewRabin())) {
				t.Error("fingerprint differs from the doc-free twin")
			}
		})
	}
}

// TestMatrix_EmptyLogicalTypeSurvives pins the other preserved attribute.
// logicalType is absent from Apache Avro's reserved set, so it is an ordinary
// schema property there. It survives on every kind whatever its content, a
// primitive included. The primitive is the node the bare-emission shortcut
// collapses, so it is the one that has to consult presence.
func TestMatrix_EmptyLogicalTypeSurvives(t *testing.T) {
	for _, src := range []string{
		`{"type":"int","logicalType":""}`,
		`{"type":"string","logicalType":""}`,
		`{"type":"record","name":"R","logicalType":"","fields":[]}`,
		`{"type":"array","items":"int","logicalType":""}`,
	} {
		s, err := avro.Parse(src)
		if err != nil {
			t.Fatalf("Parse(%s): %v", src, err)
		}
		n := s.Root()
		if n.LogicalType != "" {
			t.Errorf("LogicalType = %q, want the written empty string (%s)", n.LogicalType, src)
		}
		rb, err := n.Schema()
		if err != nil {
			t.Fatalf("rebuild(%s): %v", src, err)
		}
		if !strings.Contains(rb.String(), `"logicalType":""`) {
			t.Errorf("the rebuild dropped a written empty logicalType: %s (from %s)", rb, src)
		}
		rbRoot := rb.Root()
		rb2, err := rbRoot.Schema()
		if err != nil {
			t.Fatalf("second rebuild: %v", err)
		}
		if rb2.String() != rb.String() {
			t.Errorf("emission is not a fixpoint:\n first %s\nsecond %s", rb, rb2)
		}
	}
}

// TestMatrix_EmptyAliasesStayDropped is the other side of the per-attribute
// rule, and the reason a blanket presence mechanism would be wrong. An alias
// list written as [] is empty. Apache Avro's emission condition for aliases is
// non-empty rather than non-null (Schema.java:886 for a named type, :1070 for
// a field). So where a kind binds the key, we and Apache Avro agree on dropping
// it. fastavro 1.12.2 preserves it, and two of three drop. The scope is the
// binding placement. On a kind that does not bind aliases there is no Apache
// Avro condition to follow, so the stray-routing posture governs.
func TestMatrix_EmptyAliasesStayDropped(t *testing.T) {
	drops := []struct{ name, src string }{
		{"type-level", `{"type":"record","name":"R","aliases":[],"fields":[]}`},
		{"field-level", `{"type":"record","name":"R","fields":[{"name":"f","type":"int","aliases":[]}]}`},
	}
	for _, c := range drops {
		t.Run(c.name, func(t *testing.T) {
			s := avro.MustParse(c.src)
			root := s.Root()
			rb := avrotest.MustNodeSchema(t, root)
			if strings.Contains(rb.String(), `"aliases"`) {
				t.Errorf("an empty alias list survived where the kind BINDS the key; Apache Avro's condition there is non-empty: %s", rb)
			}
		})
	}
	// The control: a non-empty list survives, so the drop is about the body
	// and not about the attribute being unsupported.
	keeps := []struct{ name, src string }{
		{"type-level", `{"type":"record","name":"R","aliases":["X"],"fields":[]}`},
		{"field-level", `{"type":"record","name":"R","fields":[{"name":"f","type":"int","aliases":["x"]}]}`},
	}
	for _, c := range keeps {
		t.Run("control/"+c.name, func(t *testing.T) {
			s := avro.MustParse(c.src)
			root := s.Root()
			rb := avrotest.MustNodeSchema(t, root)
			if !strings.Contains(rb.String(), `"aliases"`) {
				t.Errorf("the non-empty control lost the aliases too, so the drop above is not about the body: %s", rb)
			}
		})
	}
}

// TestMatrix_PrimitiveDocSurvivesEitherWay pins the placement-authority rule,
// which is what decides a cell no single reference can. Apache Avro has no doc
// slot on a primitive or a container at all. parseDoc is called from
// parseRecord/parseEnum/parseFixed and parseField and nowhere else, so Java
// neither keeps nor drops one. fastavro does have the placement and preserves
// the attribute. We already followed fastavro there for a non-empty doc, so
// the empty twin follows the same authority. Deriving it from Apache Avro's
// absence would split one placement between two references. It would make the
// two bodies of one attribute disagree for no reason a caller could name.
func TestMatrix_PrimitiveDocSurvivesEitherWay(t *testing.T) {
	for _, kind := range []string{`{"type":"int"%s}`, `{"type":"string"%s}`,
		`{"type":"array","items":"int"%s}`, `{"type":"map","values":"int"%s}`} {
		for _, doc := range []string{`,"doc":""`, `,"doc":"d"`} {
			src := strings.Replace(kind, "%s", doc, 1)
			s, err := avro.Parse(src)
			if err != nil {
				t.Fatalf("Parse(%s): %v", src, err)
			}
			root := s.Root()
			rb, err := root.Schema()
			if err != nil {
				t.Fatalf("rebuild(%s): %v", src, err)
			}
			if !strings.Contains(rb.String(), `"doc"`) {
				t.Errorf("the rebuild dropped the doc: %s (from %s)", rb, src)
			}
			// Fixpoint, and the wire side untouched.
			rbRoot := rb.Root()
			rb2, err := rbRoot.Schema()
			if err != nil {
				t.Fatalf("second rebuild: %v", err)
			}
			if rb2.String() != rb.String() {
				t.Errorf("emission is not a fixpoint:\n first %s\nsecond %s", rb, rb2)
			}
			twin := avro.MustParse(strings.Replace(kind, "%s", "", 1))
			if !bytes.Equal(s.Canonical(), twin.Canonical()) {
				t.Errorf("canonical form differs from the doc-free twin: %s vs %s", s.Canonical(), twin.Canonical())
			}
		}
	}
}

// TestMatrix_StrayBodySurvivesTheRebuild covers the placements no reference
// can adjudicate: a structural key written as its destination's zero on a kind
// that does not bind it. Apache Avro skips every stray key as reserved and keeps
// none, and fastavro drops a stray structural key from its parsed schema too.
// Neither is answering the question our metadata tree poses, so our own
// stray-routing posture governs. That is the same basis the field-lift and
// consumed-parameter rulings rest on, and the posture says as-written is the
// key's only surface.
//
// Each cell asserts the emitted form's round trip rather than only the field's
// survival: preserving the body emits a schema whose own re-parse has to be
// checked. The readable cells are the same placements with a body that reads
// as a real definition, on a kind that binds a different key.
func TestMatrix_StrayBodySurvivesTheRebuild(t *testing.T) {
	// Each cell: a kind that does not bind the key, and the key written as
	// its destination's zero or as a readable body.
	cells := []struct{ name, src, key string }{
		{"name/int", `{"type":"int","name":""}`, "name"},
		{"name/array", `{"type":"array","items":"int","name":""}`, "name"},
		{"namespace/int", `{"type":"int","namespace":""}`, "namespace"},
		{"namespace/map", `{"type":"map","values":"int","namespace":""}`, "namespace"},
		{"aliases/int", `{"type":"int","aliases":[]}`, "aliases"},
		{"aliases/array", `{"type":"array","items":"int","aliases":[]}`, "aliases"},
		{"symbols/int", `{"type":"int","symbols":[]}`, "symbols"},
		{"symbols/array", `{"type":"array","items":"int","symbols":[]}`, "symbols"},
		{"symbols/record", `{"type":"record","name":"R","fields":[],"symbols":[]}`, "symbols"},
		{"size/int", `{"type":"int","size":0}`, "size"},
		{"size/string", `{"type":"string","size":0}`, "size"},
		{"fields/int", `{"type":"int","fields":[]}`, "fields"},
		{"fields/enum", `{"type":"enum","name":"E","symbols":["A"],"fields":[]}`, "fields"},
		{"fields/map", `{"type":"map","values":"int","fields":[]}`, "fields"},
		{"symbols/array/readable", `{"type":"array","items":"int","symbols":["A"]}`, "symbols"},
		{"symbols/record/readable", `{"type":"record","name":"R","fields":[],"symbols":["A"]}`, "symbols"},
		{"fields/enum/readable", `{"type":"enum","name":"E","symbols":["A"],"fields":[{"name":"f","type":"int"}]}`, "fields"},
		{"fields/map/readable", `{"type":"map","values":"int","fields":[{"name":"f","type":"int"}]}`, "fields"},
		{"size/record/readable", `{"type":"record","name":"R","fields":[],"size":2}`, "size"},
		{"size/array/readable", `{"type":"array","items":"double","size":3}`, "size"},
		{"items/fixed/readable", `{"type":"fixed","name":"F","size":4,"items":"long"}`, "items"},
		{"values/array/readable", `{"type":"array","items":"int","values":"long"}`, "values"},
	}
	// The zero and quoted bodies on every kind that binds a different key.
	strayBinds := map[string]string{"array": "items", "map": "values", "fixed": "size"}
	for _, kind := range []string{"record", "error", "enum", "array", "map", "fixed"} {
		for _, stray := range []struct{ key, class, body string }{
			{"items", "zero", `{}`},
			{"values", "zero", `{}`},
			{"size", "zero", `0`},
			{"size", "quoted", `"2"`},
		} {
			if strayBinds[kind] == stray.key {
				continue
			}
			cells = append(cells, struct{ name, src, key string }{
				stray.key + "/" + kind + "/" + stray.class,
				censusTypeSchema(kind, stray.key, stray.body, true),
				stray.key,
			})
		}
	}
	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			s, err := avro.Parse(c.src)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			root := s.Root()
			rb, err := root.Schema()
			if err != nil {
				t.Fatalf("rebuild: %v", err)
			}
			if !strings.Contains(rb.String(), `"`+c.key+`"`) {
				t.Errorf("the as-written %q reached NEITHER surface — it is not in Props (the kind consumed it) and the rebuild dropped it: %s",
					c.key, rb)
			}
			// The trap, in three legs. SchemaNode.Schema() parses the tree
			// it marshals, so an emitted body the parser rejects already
			// fails above, at the rebuild. That is why the error check
			// there is a Fatalf and not a skip. What the re-parse adds is
			// the rendered text. String() is written independently of the
			// tree Schema() handed the parser, so a divergence between them
			// shows up only here.
			back, err := avro.Parse(rb.String())
			if err != nil {
				t.Fatalf("the rendered text fails its own re-parse: %v\n  emitted: %s", err, rb)
			}
			backRoot := back.Root()
			rb2, err := backRoot.Schema()
			if err != nil {
				t.Fatalf("second rebuild: %v", err)
			}
			if rb2.String() != rb.String() {
				t.Errorf("emission is not a fixpoint:\n first %s\nsecond %s", rb, rb2)
			}
			// The wire side must not move: none of these keys reaches the
			// canonical form on a kind that does not bind it.
			twin := avro.MustParse(stripKey(c.src, c.key))
			if !bytes.Equal(s.Canonical(), twin.Canonical()) {
				t.Errorf("canonical form differs from the attribute-free twin: %s vs %s",
					s.Canonical(), twin.Canonical())
			}
		})
	}
}

// stripKey removes `,"key":<body>` from a compact schema literal, giving the
// attribute-free twin the wire comparisons above need.
func stripKey(src, key string) string {
	i := strings.Index(src, `,"`+key+`":`)
	if i < 0 {
		return src
	}
	j := i + 1
	depth := 0
	for ; j < len(src); j++ {
		switch src[j] {
		case '[', '{':
			depth++
		case ']', '}':
			if depth == 0 {
				return src[:i] + src[j:]
			}
			depth--
		case ',':
			if depth == 0 {
				return src[:i] + src[j:]
			}
		}
	}
	return src[:i]
}

// TestMatrix_NamespaceStrictnessIsUniform records why a non-string namespace
// rejecting here, where Apache Avro silently ignores it and fastavro keeps it,
// is coherence rather than an accidental third answer.
//
// The tempting analogy is the non-string logicalType, which we route to Props
// instead of rejecting. That analogy fails, and one probe shows why: we also
// reject garbage *string* namespaces. A rule that accepted every string and
// rejected every non-string would judge the JSON token type while ignoring the
// content. That is the shape that made the logicalType case incoherent to
// reject; here the content is judged too.
//
// Names and namespaces are the one part of the grammar that stays strictly
// validated. Only aliases relax, because a reader has to be able to alias a
// writer's illegal legacy name.
func TestMatrix_NamespaceStrictnessIsUniform(t *testing.T) {
	const host = `{"type":"record","name":"R","namespace":%s,"fields":[]}`

	// The coherence proof: garbage strings reject too. The strictness is
	// about what a namespace can be, not about the JSON token class.
	for _, ns := range []string{`"123bad"`, `"has space"`, `"a..b"`, `"weird!"`} {
		if _, err := avro.Parse(fmt.Sprintf(host, ns)); err == nil {
			t.Errorf("namespace %s parsed; if garbage strings were accepted, rejecting non-strings would be judging the token class alone", ns)
		}
	}

	// The cells this pins: a non-string namespace rejects, on the same rule.
	for _, ns := range []string{`null`, `5`, `[]`, `{}`, `true`} {
		if _, err := avro.Parse(fmt.Sprintf(host, ns)); err == nil {
			t.Errorf("namespace %s parsed", ns)
		}
	}

	// The controls: legal namespaces parse, including the explicit-empty
	// null-namespace escape and the dotted form.
	for _, ns := range []string{`"a"`, `"a.b"`, `"a.b.c"`, `""`} {
		if _, err := avro.Parse(fmt.Sprintf(host, ns)); err != nil {
			t.Errorf("namespace %s must stay legal: %v", ns, err)
		}
	}

	// And the contrast that makes the rule a rule: an alias accepts any
	// string. The strictness is scoped to names and namespaces, not
	// applied to every string attribute.
	if _, err := avro.Parse(`{"type":"record","name":"R","aliases":["123bad","has space"],"fields":[]}`); err != nil {
		t.Errorf("aliases must stay unvalidated — a reader has to be able to alias a writer's illegal name: %v", err)
	}
}

// ---------- type_level_binding_routing_test.go ----------

// ---------------------------------------------------------------------------
// "default" and "order" at the type level.
//
// Both keys are field attributes: a record field binds each of them, and the
// spec's only type-level binding of either is the enum evolution default. A
// type object of any other kind binds neither, so neither has a structural
// field to land on. The routing rule the reserved-key rulings share is a
// biconditional: the structural field is set if and only if the key was
// consumed, and Props holds exactly the raw keys that were not.
//
// Both references agree on preserving them where the kind does not bind:
//
//   - Java's SCHEMA_RESERVED (Schema.java:175-176) omits both keys, so
//     parsePropertiesAndLogicalType keeps each as a schema property on
//     primitives (:1857), records (:1880), arrays (:1940), maps (:1950) and
//     fixed (:1963). ENUM_RESERVED (:178-180) is SCHEMA_RESERVED plus "default"
//     alone, applied at :1928, so an enum consumes "default" and keeps "order".
//   - fastavro 1.12.2 keeps both keys on the parsed schema of every kind
//     (executed; TestDifferentialFastavroTypeLevelBindingRouting drives the
//     matrix through it per accepted cell).
//
// The field level is the boundary this must not cross: Java's FIELD_RESERVED
// (:503-504) binds both, and so do we. A field's "default" and "order" are
// consumed into SchemaField.Default / SchemaField.Order, and must never appear
// in SchemaField.Props. The matrix crosses the binding axis precisely so that
// boundary is asserted rather than assumed.
//
// Neither key reaches the wire, the Parsing Canonical Form, or the fingerprint
// on either side of the change. PCF keeps only
// type/name/fields/symbols/items/values/size, and no codec reads an unconsumed
// attribute. Every cell asserts that identity against a twin spelled without the
// key.
// ---------------------------------------------------------------------------

// bindingLevel is where a cell writes the attribute.
type bindingLevel int

const (
	levelType  bindingLevel = iota // on the type object
	levelField                     // on the enclosing record field object
)

func (l bindingLevel) String() string {
	if l == levelType {
		return "type"
	}
	return "field"
}

// bindingCell is one {key} x {kind} x {level} cell of the matrix.
type bindingCell struct {
	key   string
	kind  string
	level bindingLevel
}

// binds states, from the rulings rather than from the code, whether the
// placement consumes the attribute into a structural field. A cell that binds
// must keep the key out of Props; a cell that does not must put it there.
func (c bindingCell) binds() bool {
	if c.level == levelField {
		return true // FIELD_RESERVED binds both, on every field
	}
	return c.key == "default" && c.kind == "enum" // the enum evolution default
}

// body is the attribute's JSON value: a legal sort order for "order", and for
// "default" a value the kind can actually take. That way a binding cell reaches
// the consumer's validation instead of failing for an unrelated reason.
func (c bindingCell) body() string {
	if c.key == "order" {
		return `"ignore"`
	}
	switch c.kind {
	case "null":
		return `null`
	case "boolean":
		return `true`
	case "int", "long":
		return `3`
	case "float", "double":
		return `1.5`
	case "string":
		return `"s"`
	case "bytes":
		return `"AB"`
	case "fixed":
		return `"AAAA"` // len == the size spelled by bindingTypeSchema
	case "enum":
		return `"A"`
	case "record", "error":
		return `{"x":0}`
	case "map":
		return `{}`
	case "array":
		return `[]`
	case "union":
		return `null`
	}
	return `null`
}

// bindingTypeSchema spells the kind as a type object, optionally carrying the
// attribute. Fixed is size 4 so the "fixed" default body above is a legal
// 4-codepoint string.
func bindingTypeSchema(kind, attr string) string {
	switch kind {
	case "fixed":
		return fmt.Sprintf(`{"type":"fixed","name":"BF","size":4%s}`, attr)
	case "enum":
		return fmt.Sprintf(`{"type":"enum","name":"BE","symbols":["A","B"]%s}`, attr)
	case "record":
		return fmt.Sprintf(`{"type":"record","name":"BR","fields":[{"name":"x","type":"int"}]%s}`, attr)
	case "error":
		return fmt.Sprintf(`{"type":"error","name":"BErr","fields":[{"name":"x","type":"int"}]%s}`, attr)
	case "array":
		return fmt.Sprintf(`{"type":"array","items":"int"%s}`, attr)
	case "map":
		return fmt.Sprintf(`{"type":"map","values":"int"%s}`, attr)
	default:
		return fmt.Sprintf(`{"type":%q%s}`, kind, attr)
	}
}

// bindingValue is a wire-encodable value for the kind, matched to
// bindingTypeSchema's spelling (fixed is 4 bytes here, not the census's 8).
func bindingValue(kind string) any {
	if kind == "fixed" {
		return []byte{1, 2, 3, 4}
	}
	return censusValue(kind)
}

// schema returns the cell's schema source, with the attribute present or
// absent. Every cell is wrapped in a host record so the type-level and
// field-level spellings differ only in which object carries the key.
func (c bindingCell) schema(withAttr bool) string {
	typeAttr, fieldAttr := "", ""
	if withAttr {
		if c.level == levelType {
			typeAttr = fmt.Sprintf(`,%q:%s`, c.key, c.body())
		} else {
			fieldAttr = fmt.Sprintf(`,%q:%s`, c.key, c.body())
		}
	}
	return fmt.Sprintf(`{"type":"record","name":"BindHost","fields":[{"name":"a","type":%s%s}]}`,
		bindingTypeSchema(c.kind, typeAttr), fieldAttr)
}

func (c bindingCell) name() string {
	return c.level.String() + "/" + c.key + "/" + c.kind
}

func bindingCells() []bindingCell {
	var cells []bindingCell
	for _, key := range []string{"default", "order"} {
		for _, kind := range censusKinds {
			for _, level := range []bindingLevel{levelType, levelField} {
				cells = append(cells, bindingCell{key: key, kind: kind, level: level})
			}
		}
	}
	return cells
}

// bindingStructuralSurface reads the structural field the attribute lands on
// when it is consumed. That measures "consumed" off the metadata API, not off
// the routing predicate the test is checking.
func bindingStructuralSurface(f avro.SchemaField, c bindingCell) bool {
	switch {
	case c.level == levelField && c.key == "default":
		return f.HasDefault
	case c.level == levelField && c.key == "order":
		return f.Order != ""
	case c.key == "default":
		return f.Type.HasEnumDefault
	default:
		// No type-level kind binds "order": there is no structural field
		// for it to reach. That is exactly why it must ride to Props.
		return false
	}
}

// bindingProps reads the Props map of the object that carried the attribute.
func bindingProps(f avro.SchemaField, c bindingCell) map[string]any {
	if c.level == levelField {
		return f.Props
	}
	return f.Type.Props
}

// TestMatrix_TypeLevelBindingRouting crosses {default, order} x every kind x
// {type object, record field}. We assert the biconditional on both surfaces,
// and the attribute must also be inert on every representation that is not
// the metadata tree.
func TestMatrix_TypeLevelBindingRouting(t *testing.T) {
	for _, c := range bindingCells() {
		t.Run(c.name(), func(t *testing.T) {
			src := c.schema(true)
			s, err := avro.Parse(src)
			if err != nil {
				t.Fatalf("Parse(%s): %v", src, err)
			}
			f := s.Root().Fields[0]

			structural := bindingStructuralSurface(f, c)
			props := bindingProps(f, c)
			_, inProps := props[c.key]

			// The biconditional: consumed if and only if structural, and
			// Props is exactly the raw keys that were not consumed.
			if structural != c.binds() {
				t.Errorf("structural field set = %v, want %v (schema %s)", structural, c.binds(), src)
			}
			if inProps == c.binds() {
				t.Errorf("key in Props = %v, want %v (schema %s, props %#v)", inProps, !c.binds(), src, props)
			}
			if structural && inProps {
				t.Errorf("%q surfaced BOTH structurally and in Props; the routing picks exactly one", c.key)
			}
			if !structural && !inProps {
				t.Errorf("%q surfaced on NEITHER surface — the as-written attribute was dropped (schema %s)", c.key, src)
			}
			// The unconsumed value rides verbatim, not coerced.
			if !c.binds() {
				var want any
				if err := json.Unmarshal([]byte(c.body()), &want); err != nil {
					t.Fatalf("cell body: %v", err)
				}
				if got := props[c.key]; !bindingValueEqual(got, want) {
					t.Errorf("Props[%q] = %#v, want the as-written %#v", c.key, got, want)
				}
			}
			// The other object must stay clean. A type-level key must not
			// leak onto the field, and a field-level key must not leak onto
			// the type.
			other := f.Props
			if c.level == levelField {
				other = f.Type.Props
			}
			if _, leaked := other[c.key]; leaked {
				t.Errorf("%q leaked onto the other object's Props: %#v", c.key, other)
			}

			assertBindingInert(t, s, c)
		})
	}
}

// bindingValueEqual compares a Props value against the JSON literal it was
// written as. Integer literals come back as int64 from the precision-
// preserving decode, at every depth, where a plain json.Unmarshal produces
// float64. So both sides are normalized numerically before comparison, not
// pinned to one Go type per nesting level.
func bindingValueEqual(got, want any) bool {
	return reflect.DeepEqual(bindingNumNorm(got), bindingNumNorm(want))
}

func bindingNumNorm(v any) any {
	switch t := v.(type) {
	case int64:
		return float64(t)
	case int:
		return float64(t)
	case json.Number:
		f, err := t.Float64()
		if err != nil {
			return t.String()
		}
		return f
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			out[k] = bindingNumNorm(e)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = bindingNumNorm(e)
		}
		return out
	}
	return v
}

// assertBindingInert holds the attribute to the metadata tree. The wire bytes,
// the Avro-JSON encoding, the canonical form and the fingerprint must equal
// the twin spelled without it. String() / Root().Schema() must stay
// canonical-stable, and the comparisons stay non-vacuous: both sides must be
// non-empty for the surfaces that can be.
func assertBindingInert(t *testing.T, s *avro.Schema, c bindingCell) {
	t.Helper()
	twinSrc := c.schema(false)
	twin, err := avro.Parse(twinSrc)
	if err != nil {
		t.Fatalf("twin Parse(%s): %v", twinSrc, err)
	}
	val := map[string]any{"a": bindingValue(c.kind)}

	enc, err := s.AppendEncode(nil, val)
	if err != nil {
		t.Fatalf("AppendEncode: %v", err)
	}
	twinEnc, err := twin.AppendEncode(nil, val)
	if err != nil {
		t.Fatalf("twin AppendEncode: %v", err)
	}
	if !bytes.Equal(enc, twinEnc) {
		t.Errorf("wire diverges from the attribute-free twin:\n got %x\nwant %x", enc, twinEnc)
	}

	jenc, err := s.AppendEncodeJSON(nil, val)
	if err != nil {
		t.Fatalf("AppendEncodeJSON: %v", err)
	}
	twinJSON, err := twin.AppendEncodeJSON(nil, val)
	if err != nil {
		t.Fatalf("twin AppendEncodeJSON: %v", err)
	}
	if !bytes.Equal(jenc, twinJSON) {
		t.Errorf("Avro-JSON diverges from the attribute-free twin:\n got %s\nwant %s", jenc, twinJSON)
	}
	if len(jenc) == 0 {
		t.Error("Avro-JSON came back empty, so the comparison proved nothing")
	}

	canon, twinCanon := s.Canonical(), twin.Canonical()
	if len(canon) == 0 || len(twinCanon) == 0 {
		t.Fatalf("canonical form came back empty (%q / %q), so the comparison proved nothing", canon, twinCanon)
	}
	if !bytes.Equal(canon, twinCanon) {
		t.Errorf("Canonical diverges from the attribute-free twin:\n got %s\nwant %s", canon, twinCanon)
	}
	fp, twinFP := s.Fingerprint(avro.NewRabin()), twin.Fingerprint(avro.NewRabin())
	if len(fp) == 0 || len(twinFP) == 0 {
		t.Fatalf("fingerprint came back empty, so the comparison proved nothing")
	}
	if !bytes.Equal(fp, twinFP) {
		t.Errorf("Rabin diverges from the attribute-free twin: got %x want %x", fp, twinFP)
	}

	// String() is the source text; its reparse must describe the same schema.
	if !strings.Contains(s.String(), c.key) {
		t.Errorf("String() lost the as-written attribute %q: %s", c.key, s.String())
	}
	s2, err := avro.Parse(s.String())
	if err != nil {
		t.Fatalf("String() reparse: %v", err)
	}
	if !bytes.Equal(s2.Canonical(), canon) {
		t.Errorf("String() reparse changed Canonical: %s -> %s", canon, s2.Canonical())
	}

	// Root().Schema() rebuilds from the metadata tree, so it is the surface
	// that loses an attribute the tree never captured. It must round-trip
	// the attribute to the same place the original parse put it.
	root := s.Root()
	rb, err := root.Schema()
	if err != nil {
		t.Fatalf("Root().Schema(): %v", err)
	}
	if !bytes.Equal(rb.Canonical(), canon) {
		t.Errorf("rebuild changed Canonical: %s -> %s", canon, rb.Canonical())
	}
	rf := rb.Root().Fields[0]
	if got := bindingStructuralSurface(rf, c); got != c.binds() {
		t.Errorf("rebuild changed the structural verdict for %q: %v -> %v (%s)", c.key, c.binds(), got, rb)
	}
	if _, got := bindingProps(rf, c)[c.key]; got == c.binds() {
		t.Errorf("rebuild changed the Props verdict for %q: %s", c.key, rb)
	}
}

// TestMatrix_TypeLevelBindingRoutingIsNotVacuous fails when the corpus stops
// spanning the axes the rule distinguishes. A routing that ignored one of
// them then cannot pass by never being asked.
func TestMatrix_TypeLevelBindingRoutingIsNotVacuous(t *testing.T) {
	var binding, nonBinding, typeLevel, fieldLevel int
	keys := map[string]int{}
	kinds := map[string]int{}
	for _, c := range bindingCells() {
		if c.binds() {
			binding++
		} else {
			nonBinding++
		}
		if c.level == levelType {
			typeLevel++
		} else {
			fieldLevel++
		}
		keys[c.key]++
		kinds[c.kind]++
	}
	if binding < 15 || nonBinding < 15 {
		t.Errorf("corpus misses a binding verdict: binding=%d nonBinding=%d", binding, nonBinding)
	}
	if typeLevel < 14 || fieldLevel < 14 {
		t.Errorf("corpus misses a level: type=%d field=%d", typeLevel, fieldLevel)
	}
	if len(keys) != 2 || len(kinds) != len(censusKinds) {
		t.Errorf("corpus misses a key or a kind: keys=%v kinds=%d", keys, len(kinds))
	}
	// The one type-level binding cell is the enum default; without it the
	// matrix would never exercise a type-level consumer at all.
	var enumDefault bool
	for _, c := range bindingCells() {
		if c.level == levelType && c.binds() {
			enumDefault = c.key == "default" && c.kind == "enum"
		}
	}
	if !enumDefault {
		t.Error("corpus has no type-level BINDING cell; the enum evolution default is the only one and must be present")
	}
}

// TestMatrix_TypeLevelDefaultOrderSurviveTheRebuild pins the specific
// as-written loss the routing rule closes. A type-level attribute the kind
// does not bind has Props as its only metadata surface. A tree that drops
// it makes Root().Schema() describe a different schema than the input.
//
// We include recursive and diamond type graphs because a named type's
// second occurrence is a reference rather than a definition. A reference
// carrying the attribute reaches the metadata splice rather than the plain
// object emitter.
func TestMatrix_TypeLevelDefaultOrderSurviveTheRebuild(t *testing.T) {
	cases := []struct {
		name string
		src  string
		// node picks the node whose Props must carry the attribute.
		node func(avro.SchemaNode) avro.SchemaNode
		key  string
		val  any
	}{
		{
			name: "order-on-primitive",
			src:  `{"type":"record","name":"R","fields":[{"name":"a","type":{"type":"int","order":"ignore"}}]}`,
			node: func(r avro.SchemaNode) avro.SchemaNode { return r.Fields[0].Type },
			key:  "order", val: "ignore",
		},
		{
			name: "default-on-primitive",
			src:  `{"type":"record","name":"R","fields":[{"name":"a","type":{"type":"int","default":3}}]}`,
			node: func(r avro.SchemaNode) avro.SchemaNode { return r.Fields[0].Type },
			key:  "default", val: int64(3),
		},
		{
			name: "order-on-enum-which-binds-only-default",
			src:  `{"type":"enum","name":"E","symbols":["A","B"],"default":"A","order":"ignore"}`,
			node: func(r avro.SchemaNode) avro.SchemaNode { return r },
			key:  "order", val: "ignore",
		},
		{
			name: "order-on-array",
			src:  `{"type":"array","items":"int","order":"ignore"}`,
			node: func(r avro.SchemaNode) avro.SchemaNode { return r },
			key:  "order", val: "ignore",
		},
		{
			// A recursive definition: the attribute sits on the definition,
			// which the rebuild emits once and references thereafter.
			name: "order-on-recursive-definition",
			src: `{"type":"record","name":"Node","order":"ignore","fields":[
				{"name":"next","type":["null","Node"]}]}`,
			node: func(r avro.SchemaNode) avro.SchemaNode { return r },
			key:  "order", val: "ignore",
		},
		{
			// A diamond: two fields reach the same named type, the second
			// through a wrapped reference carrying the attribute. The
			// wrapper's props merge onto the spliced definition, so the
			// attribute must survive on the rebuilt tree.
			name: "order-on-diamond-reference",
			src: `{"type":"record","name":"Top","fields":[
				{"name":"l","type":{"type":"record","name":"D","fields":[{"name":"v","type":"int"}]}},
				{"name":"r","type":{"type":"D","order":"ignore"}}]}`,
			node: func(r avro.SchemaNode) avro.SchemaNode { return r.Fields[1].Type },
			key:  "order", val: "ignore",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := avrotest.MustParse(t, c.src)
			n := c.node(*s.Root())
			got, ok := n.Props[c.key]
			if !ok {
				t.Fatalf("%q is absent from the node's only metadata surface: Props=%#v", c.key, n.Props)
			}
			if !reflect.DeepEqual(got, c.val) {
				t.Errorf("Props[%q] = %#v (%T), want %#v", c.key, got, got, c.val)
			}
			root := s.Root()
			rb := avrotest.MustNodeSchema(t, root)
			if !strings.Contains(rb.String(), `"`+c.key+`"`) {
				t.Errorf("the rebuild dropped the as-written %q: %s", c.key, rb)
			}
			if !bytes.Equal(rb.Canonical(), s.Canonical()) {
				t.Errorf("rebuild changed Canonical: %s -> %s", s.Canonical(), rb.Canonical())
			}
		})
	}
}

// ---------------------------------------------------------------------------
// "doc" is the one reserved key that binds on every kind, while its capture
// silently declines a non-string body. So a non-string doc reaches neither
// structural field nor Props: the single documented exception to the "never
// neither" half of the reserved-key routing rule.
//
// This is exact Apache Avro behavior, and the two tests pin both directions,
// so neither can drift alone. Java reads doc only through parseDoc
// (Schema.java:1996-1998, called at :1864/:1912/:1956 and, for a field, :1888).
// parseDoc is getOptionalText (:2039-2042) = jsonNode.textValue(), null for any
// non-text node including an explicit JSON null. And doc is a member of
// SCHEMA_RESERVED (:176) and FIELD_RESERVED (:504), so parseProperties skips it
// at every call site.
//
// The same membership fact makes a non-string logicalType behave the opposite
// way. logicalType is absent from SCHEMA_RESERVED, so parseProperties keeps it
// as an ordinary property. One reserved-set membership test predicts both
// routings, which is why the two must not be "made consistent" with each other.
//
// fastavro 1.12.2 preserves a non-string doc verbatim at both levels; the
// references disagree and we follow Java. Nothing observable on the wire
// depends on it, and each case asserts that against a doc-free twin.
// ---------------------------------------------------------------------------

// docBodiesNonString spans the non-string JSON token classes a doc can be
// written as. An explicit null is in the list because it is the one shape
// where a lenient reader could plausibly read the key as absent rather than
// as present-and-unusable. Java's textValue() maps both to the same null.
var docBodiesNonString = []string{`5`, `[]`, `null`, `{"a":1}`, `true`}

func TestMatrix_NonStringDocDroppedAtBothLevels(t *testing.T) {
	for _, body := range docBodiesNonString {
		t.Run("type-level/"+body, func(t *testing.T) {
			s := avrotest.MustParse(t, `{"type":"int","doc":`+body+`}`)
			n := s.Root()
			if n.Doc != "" {
				t.Errorf("Doc = %q, want empty: a non-text body cannot become documentation", n.Doc)
			}
			if _, ok := n.Props["doc"]; ok {
				t.Errorf(`"doc" reached Props: %#v — the key is bound on every kind, so Props is not its surface`, n.Props)
			}
			rb := avrotest.MustNodeSchema(t, n)
			if strings.Contains(rb.String(), `"doc"`) {
				t.Errorf("the rebuild emitted a doc that never landed: %s", rb)
			}
			twin := avro.MustParse(`{"type":"int"}`)
			if !bytes.Equal(s.Canonical(), twin.Canonical()) {
				t.Errorf("canonical form differs from the doc-free twin: %s vs %s", s.Canonical(), twin.Canonical())
			}
			if !bytes.Equal(s.Fingerprint(avro.NewRabin()), twin.Fingerprint(avro.NewRabin())) {
				t.Errorf("fingerprint differs from the doc-free twin: %x vs %x",
					s.Fingerprint(avro.NewRabin()), twin.Fingerprint(avro.NewRabin()))
			}
		})

		t.Run("field-level/"+body, func(t *testing.T) {
			s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[
				{"name":"f","type":"int","doc":`+body+`}]}`)
			f := s.Root().Fields[0]
			if f.Doc != "" {
				t.Errorf("SchemaField.Doc = %q, want empty", f.Doc)
			}
			if _, ok := f.Props["doc"]; ok {
				t.Errorf(`"doc" reached SchemaField.Props: %#v — FIELD_RESERVED binds it, so Props is not its surface`, f.Props)
			}
			hostRoot := s.Root()
			rb := avrotest.MustNodeSchema(t, hostRoot)
			if strings.Contains(rb.String(), `"doc"`) {
				t.Errorf("the rebuild emitted a field doc that never landed: %s", rb)
			}
			twin := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"f","type":"int"}]}`)
			if !bytes.Equal(s.Canonical(), twin.Canonical()) {
				t.Errorf("canonical form differs from the doc-free twin: %s vs %s", s.Canonical(), twin.Canonical())
			}
		})
	}
}

// TestMatrix_StringDocConsumedAndSurfaced is the other direction, the control
// that keeps the drop above from being "fixed" by never reading doc at all.
// With a string body the key is consumed into the structural field, on every
// level and kind that has one. It stays out of Props and survives the
// metadata rebuild.
//
// The body is deliberately non-empty. SchemaNode.Doc has no present/absent
// companion, so an empty doc string is indistinguishable from an absent one
// on the structural field. That is a separate question about the zero value
// of a string field, not about the token type this pair of tests fixes.
func TestMatrix_StringDocConsumedAndSurfaced(t *testing.T) {
	cases := []struct {
		name string
		src  string
		// doc reads the documentation off the surface that should hold it.
		doc func(avro.SchemaNode) string
	}{
		{
			name: "primitive-type-object",
			src:  `{"type":"int","doc":"d"}`,
			doc:  func(n avro.SchemaNode) string { return n.Doc },
		},
		{
			name: "record",
			src:  `{"type":"record","name":"R","doc":"d","fields":[]}`,
			doc:  func(n avro.SchemaNode) string { return n.Doc },
		},
		{
			name: "enum",
			src:  `{"type":"enum","name":"E","doc":"d","symbols":["A"]}`,
			doc:  func(n avro.SchemaNode) string { return n.Doc },
		},
		{
			name: "fixed",
			src:  `{"type":"fixed","name":"F","doc":"d","size":2}`,
			doc:  func(n avro.SchemaNode) string { return n.Doc },
		},
		{
			name: "array",
			src:  `{"type":"array","items":"int","doc":"d"}`,
			doc:  func(n avro.SchemaNode) string { return n.Doc },
		},
		{
			name: "map",
			src:  `{"type":"map","values":"int","doc":"d"}`,
			doc:  func(n avro.SchemaNode) string { return n.Doc },
		},
		{
			name: "record-field",
			src:  `{"type":"record","name":"R","fields":[{"name":"f","type":"int","doc":"d"}]}`,
			doc:  func(n avro.SchemaNode) string { return n.Fields[0].Doc },
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, err := avro.Parse(c.src)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			root := s.Root()
			if got := c.doc(*root); got != "d" {
				t.Errorf("doc = %q, want %q — a string body must be consumed into the structural field", got, "d")
			}
			if _, ok := root.Props["doc"]; ok {
				t.Errorf(`a consumed "doc" also reached Props: %#v`, root.Props)
			}
			if !strings.Contains(s.String(), `"doc"`) {
				t.Errorf("String() dropped the doc: %s", s)
			}
			rb, err := root.Schema()
			if err != nil {
				t.Fatalf("rebuild: %v", err)
			}
			if !strings.Contains(rb.String(), `"doc":"d"`) {
				t.Errorf("the rebuild dropped the consumed doc: %s", rb)
			}
			// Re-parsing the rebuild must reach the same surface, or the
			// emitter and the reader disagree about where doc lives.
			back, err := avro.Parse(rb.String())
			if err != nil {
				t.Fatalf("re-parse of the rebuild: %v", err)
			}
			if got := c.doc(*back.Root()); got != "d" {
				t.Errorf("doc did not round-trip through the rebuild: %q", got)
			}
		})
	}
}

// TestDifferentialFastavroTypeLevelBindingRouting executes every accepted cell
// against fastavro, asserting the preservation claim rather than mere
// acceptance. fastavro 1.12.2 keeps both keys on the parsed schema of every
// kind. That is what makes routing them to Props the cross-implementation
// answer rather than an invention of ours. A release that starts dropping them
// flips these cells loudly.
func TestDifferentialFastavroTypeLevelBindingRouting(t *testing.T) {
	o := startOracle(t)
	for _, c := range bindingCells() {
		if c.level != levelType {
			continue // fastavro's parsed field objects are not top-level dicts
		}
		t.Run(c.name(), func(t *testing.T) {
			src := bindingTypeSchema(c.kind, fmt.Sprintf(`,%q:%s`, c.key, c.body()))
			resp := o.call(oracleJob{Op: "parsedump", Schema: json.RawMessage(src)})
			if !resp.OK {
				t.Fatalf("fastavro rejected a schema twmb accepts: %s\n%s", resp.Err, src)
			}
			var parsed map[string]any
			if err := json.Unmarshal([]byte(resp.Parsed), &parsed); err != nil {
				t.Fatalf("oracle parsedump did not return an object: %v (%s)", err, resp.Parsed)
			}
			if len(parsed) == 0 {
				t.Fatalf("fastavro returned an empty parsed schema, so the comparison proved nothing: %s", resp.Parsed)
			}
			if _, ok := parsed[c.key]; !ok {
				t.Errorf("fastavro no longer preserves %q on %s — the calibration this routing rests on changed: %s",
					c.key, c.kind, resp.Parsed)
			}
		})
	}
}

// ---------- logicaltype_value_test.go ----------

// A logicalType attribute whose JSON value is not a string is inert metadata.
// It rides verbatim in Props, the same treatment an unknown *string* logical
// already gets. No reference rejects the spelling: Java reads only textual
// logicalType props, so a non-text value yields no logical and the prop is
// preserved. fastavro parses and preserves the key verbatim (executed below);
// goavro switches on the value and falls through to the plain type. Only a
// string activates the logical dispatch, so anything else can never name a
// logical and its only coherent reading is a custom property.
func TestMatrix_NonStringLogicalTypeInert(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		schema string
	}{
		{"schema_numeric", `{"type":"int","logicalType":123}`},
		{"schema_null", `{"type":"int","logicalType":null}`},
		{"field_numeric", `{"type":"record","name":"R","fields":[{"name":"f","type":"int","logicalType":123}]}`},
		{"field_null", `{"type":"record","name":"R","fields":[{"name":"f","type":"int","logicalType":null}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := avro.Parse(tc.schema); err != nil {
				t.Errorf("Parse(%s) = %v, want inert accept", tc.schema, err)
			}
		})
	}
}

// TestMatrix_LogicalTypeValueTypes crosses the logicalType attribute's
// value type (valid string / unknown string / numeric / null) with its
// placement (type object, record field object). The routing it asserts:
// every value is in Props (type level) or SchemaField.Props (field level)
// as written. A valid string also activates the logical (LogicalType field,
// wire codec engaged), and an unknown string is inert but appears as written
// on LogicalType. A non-string is inert, like a custom property. It never
// activates a codec, so the wire bytes match the logical-free twin. At the
// field level, the field's type reports what the lift puts there.
// Root().Schema() rebuilds preserve every form.
func TestMatrix_LogicalTypeValueTypes(t *testing.T) {
	t.Parallel()

	type cell struct {
		name      string
		val       string // raw JSON for the logicalType value
		wantField string // expected SchemaNode.LogicalType
		wantProps any    // expected Props["logicalType"]
		wireInert bool   // int encode must match the logical-free twin
	}
	cells := []cell{
		{"valid_string", `"date"`, "date", "date", false},
		{"unknown_string", `"not-a-logical"`, "not-a-logical", "not-a-logical", true},
		{"numeric", `123`, "", int64(123), true},
		{"null", `null`, "", nil, true}, // Props stores JSON null as Go nil
	}

	for _, c := range cells {
		t.Run("type_level_"+c.name, func(t *testing.T) {
			s := avrotest.MustParse(t, `{"type":"int","logicalType":`+c.val+`}`)
			n := s.Root()
			if n.LogicalType != c.wantField {
				t.Errorf("LogicalType = %q, want %q", n.LogicalType, c.wantField)
			}
			got, ok := n.Props["logicalType"]
			if !ok {
				t.Fatalf("logicalType not in Props: %#v", n.Props)
			}
			if !reflect.DeepEqual(got, c.wantProps) {
				t.Errorf("Props[logicalType] = %#v, want %#v", got, c.wantProps)
			}
			if c.wireInert {
				// The logical must not engage any codec: the wire image of a
				// plain int value is byte-identical to the logical-free twin.
				twin := avro.MustParse(`"int"`)
				got, err := s.Encode(int32(7))
				if err != nil {
					t.Fatalf("encode with inert logicalType: %v", err)
				}
				want, err := twin.Encode(int32(7))
				if err != nil {
					t.Fatalf("twin encode: %v", err)
				}
				if !reflect.DeepEqual(got, want) {
					t.Errorf("inert logicalType changed wire bytes: %x vs %x", got, want)
				}
			}
			// The rebuild preserves the attribute on LogicalType and Props.
			rb := avrotest.MustNodeSchema(t, n)
			rn := rb.Root()
			if rn.LogicalType != c.wantField {
				t.Errorf("rebuild LogicalType = %q, want %q", rn.LogicalType, c.wantField)
			}
			if got, ok := rn.Props["logicalType"]; !ok {
				t.Errorf("rebuild dropped logicalType from Props: %#v", rn.Props)
			} else if !reflect.DeepEqual(got, c.wantProps) {
				t.Errorf("rebuild Props[logicalType] = %#v, want %#v", got, c.wantProps)
			}
		})
		t.Run("field_level_"+c.name, func(t *testing.T) {
			s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[{"name":"f","type":"int","logicalType":`+c.val+`}]}`)
			f := s.Root().Fields[0]
			// A field-level logicalType is always in SchemaField.Props as
			// written. The lift onto the field's type is string-only, so a
			// non-string spelling lifts nothing and the type stays a plain
			// int, and a string reports on the type's LogicalType.
			if got, ok := f.Props["logicalType"]; !ok || !reflect.DeepEqual(got, c.wantProps) {
				t.Errorf("field Props[logicalType] = %#v (present %v), want %#v", got, ok, c.wantProps)
			}
			if f.Type.LogicalType != c.wantField {
				t.Errorf("field type LogicalType = %q, want %q", f.Type.LogicalType, c.wantField)
			}
			if len(f.Type.Props) != 0 {
				t.Errorf("field type Props = %#v, want empty", f.Type.Props)
			}
		})
	}
}

// TestMatrix_RootLogicalTypeReporting crosses every spec logical type, an
// unknown name, and a non-string value with the underlying type (fits and does
// not fit), the placement (nested on the type, field-level, nested on a union
// branch, field-level beside a union, and the flat field form), and the depth
// (flat, recursive, diamond). The independent oracle is the spec's table of
// which logical fits which type. Root must report LogicalType as written,
// Precision and Scale only for a decimal on bytes or fixed, OkLogicalType by
// the spec's table, and every attribute in Props where it was written.
// Root().Schema() must rebuild the same metadata and the same codec, and the
// field's type node, converted alone, must decode like the field.
func TestMatrix_RootLogicalTypeReporting(t *testing.T) {
	t.Parallel()
	type under struct {
		label string
		bare  string                    // the type as a bare JSON value
		obj   func(attrs string) string // the type as an object carrying attrs
		wire  []byte                    // one value of the type
		flat  string                    // the flat field form's type keys, "" if none
	}
	prim := func(kind string, wire ...byte) under {
		return under{kind, strconv.Quote(kind), func(a string) string { return `{"type":` + strconv.Quote(kind) + a + `}` }, wire, ""}
	}
	fixed := func(n int) under {
		return under{
			fmt.Sprintf("fixed%d", n),
			fmt.Sprintf(`{"type":"fixed","name":"F","size":%d}`, n),
			func(a string) string { return fmt.Sprintf(`{"type":"fixed","name":"F","size":%d%s}`, n, a) },
			make([]byte, n), // zero, which every logical on a fixed accepts
			fmt.Sprintf(`"type":"fixed","size":%d`, n),
		}
	}
	uuidText := "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
	unders := []under{
		prim("int", 0x02),
		prim("long", 0x02),
		prim("double", 0, 0, 0, 0, 0, 0, 0, 0),
		prim("string", append([]byte{byte(2 * len(uuidText))}, uuidText...)...),
		// Two zero bytes: zero as a decimal, and as a big-decimal an empty
		// unscaled value with scale zero.
		prim("bytes", 0x04, 0x00, 0x00),
		fixed(4),
		fixed(12),
		fixed(16),
		{"array", `{"type":"array","items":"int"}`,
			func(a string) string { return `{"type":"array","items":"int"` + a + `}` },
			[]byte{0x02, 0x02, 0x00}, `"type":"array","items":"int"`},
	}

	// fits is the spec's table: the underlying types each logical annotates.
	fits := map[string][]string{
		"decimal":                {"bytes", "fixed4", "fixed12", "fixed16"},
		"big-decimal":            {"bytes"},
		"uuid":                   {"string", "fixed16"},
		"date":                   {"int"},
		"time-millis":            {"int"},
		"time-micros":            {"long"},
		"timestamp-millis":       {"long"},
		"timestamp-micros":       {"long"},
		"timestamp-nanos":        {"long"},
		"local-timestamp-millis": {"long"},
		"local-timestamp-micros": {"long"},
		"local-timestamp-nanos":  {"long"},
		"duration":               {"fixed12"},
	}
	type logical struct {
		label   string
		attrs   string         // JSON attributes, each with a leading comma
		written map[string]any // attrs as Props holds them
		name    string         // the string name, "" for a non-string value
	}
	var logicals []logical
	for name := range fits {
		lg := logical{name, `,"logicalType":` + strconv.Quote(name), map[string]any{"logicalType": name}, name}
		if name == "decimal" {
			lg.attrs += `,"precision":4,"scale":2`
			lg.written["precision"], lg.written["scale"] = int64(4), int64(2)
		}
		logicals = append(logicals, lg)
	}
	logicals = append(logicals,
		logical{"unknown", `,"logicalType":"map"`, map[string]any{"logicalType": "map"}, "map"},
		logical{"non-string", `,"logicalType":7`, map[string]any{"logicalType": int64(7)}, ""},
	)
	slices.SortFunc(logicals, func(a, b logical) int { return strings.Compare(a.label, b.label) })

	// want is the oracle's verdict for the logical on the underlying type:
	// LogicalType as written, and ok when the spec's table has the logical
	// fit the type. A decimal fits bytes and fixed, the only types that
	// carry its precision and scale.
	want := func(lg logical, u under) (lt string, precision, scale int, ok bool) {
		known, isKnown := fits[lg.name]
		ok = isKnown && slices.Contains(known, u.label)
		if ok && lg.name == "decimal" {
			return lg.name, 4, 2, true
		}
		return lg.name, 0, 0, ok
	}

	type placement struct {
		label   string
		field   func(lg logical, u under) string // the field "f" as JSON
		union   bool                             // the type is ["null", T], the value in branch 1
		onField bool                             // the attrs are written on the field
	}
	placements := []placement{
		{"nested", func(lg logical, u under) string {
			return `{"name":"f","type":` + u.obj(lg.attrs) + `}`
		}, false, false},
		{"field-level", func(lg logical, u under) string {
			return `{"name":"f","type":` + u.bare + lg.attrs + `}`
		}, false, true},
		{"union-branch", func(lg logical, u under) string {
			return `{"name":"f","type":["null",` + u.obj(lg.attrs) + `]}`
		}, true, false},
		{"field-level-union", func(lg logical, u under) string {
			return `{"name":"f","type":["null",` + u.bare + `]` + lg.attrs + `}`
		}, true, true},
		{"flat-form", func(lg logical, u under) string {
			return `{"name":"f",` + u.flat + lg.attrs + `}`
		}, false, false},
	}

	type depth struct {
		label  string
		schema func(field string) string
		wire   func(fw []byte) []byte
		at     func(root *avro.SchemaNode) *avro.SchemaField
	}
	depths := []depth{
		{"flat",
			func(f string) string { return `{"type":"record","name":"Host","fields":[` + f + `]}` },
			func(fw []byte) []byte { return fw },
			func(r *avro.SchemaNode) *avro.SchemaField { return &r.Fields[0] }},
		{"recursive",
			func(f string) string {
				return `{"type":"record","name":"Node","fields":[` + f + `,{"name":"next","type":["null","Node"]}]}`
			},
			// Through the cycle: a node, then its next node, then null.
			func(fw []byte) []byte { return slices.Concat(fw, []byte{0x02}, fw, []byte{0x00}) },
			func(r *avro.SchemaNode) *avro.SchemaField { return &r.Fields[0] }},
		{"diamond",
			func(f string) string {
				return `{"type":"record","name":"Top","fields":[{"name":"a","type":{"type":"record","name":"Shared","fields":[` +
					f + `]}},{"name":"b","type":"Shared"}]}`
			},
			func(fw []byte) []byte { return slices.Concat(fw, fw) },
			func(r *avro.SchemaNode) *avro.SchemaField { return &r.Fields[0].Type.Fields[0] }},
	}

	cells, namedViews := 0, 0
	for _, lg := range logicals {
		for _, u := range unders {
			for _, pl := range placements {
				if pl.label == "flat-form" && u.flat == "" {
					continue // the flat form needs a complex kind's defining key
				}
				for _, dp := range depths {
					cells++
					t.Run(lg.label+"/"+u.label+"/"+pl.label+"/"+dp.label, func(t *testing.T) {
						src := dp.schema(pl.field(lg, u))
						fw := u.wire
						if pl.union {
							fw = append([]byte{0x02}, fw...)
						}
						wire := dp.wire(fw)
						s, err := avro.Parse(src)
						if err != nil {
							t.Fatalf("Parse: %v\n%s", err, src)
						}
						wantLT, wantP, wantS, wantOK := want(lg, u)

						check := func(when string, root *avro.SchemaNode) {
							t.Helper()
							f := dp.at(root)
							target := &f.Type
							if pl.union {
								target = &f.Type.Branches[1]
								if un := f.Type; un.LogicalType != "" || un.Precision != 0 || un.Scale != 0 || len(un.Props) != 0 {
									t.Errorf("%s: the union node carries %q/%d/%d/%v; want nothing", when, un.LogicalType, un.Precision, un.Scale, un.Props)
								}
							}
							if target.LogicalType != wantLT || target.Precision != wantP || target.Scale != wantS {
								t.Errorf("%s: target LogicalType/Precision/Scale = %q/%d/%d; want %q/%d/%d",
									when, target.LogicalType, target.Precision, target.Scale, wantLT, wantP, wantS)
							}
							// OkLogicalType, on the node, on a hand-built copy
							// of what it reports, and on a hand-built node
							// with the attributes only in Props, which Schema
							// writes the same way.
							hand := avro.SchemaNode{Type: target.Type, Size: target.Size, LogicalType: target.LogicalType, Precision: target.Precision, Scale: target.Scale}
							handProps := avro.SchemaNode{Type: target.Type, Size: target.Size, Props: lg.written}
							if target.OkLogicalType() != wantOK || hand.OkLogicalType() != wantOK || handProps.OkLogicalType() != wantOK {
								t.Errorf("%s: OkLogicalType = %v, hand-built %v, from Props %v; want %v",
									when, target.OkLogicalType(), hand.OkLogicalType(), handProps.OkLogicalType(), wantOK)
							}
							wantTypeProps, wantFieldProps := lg.written, map[string]any(nil)
							if pl.onField {
								wantTypeProps, wantFieldProps = nil, lg.written
							}
							if !reflect.DeepEqual(target.Props, wantTypeProps) && (len(target.Props) != 0 || len(wantTypeProps) != 0) {
								t.Errorf("%s: target Props = %#v; want %#v", when, target.Props, wantTypeProps)
							}
							if !reflect.DeepEqual(f.Props, wantFieldProps) && (len(f.Props) != 0 || len(wantFieldProps) != 0) {
								t.Errorf("%s: field Props = %#v; want %#v", when, f.Props, wantFieldProps)
							}
						}

						root := s.Root()
						check("Root", root)
						check("ExpandReferences", root.ExpandReferences())
						rb, err := root.Schema()
						if err != nil {
							t.Fatalf("Root().Schema(): %v", err)
						}
						check("rebuild", rb.Root())
						if !bytes.Equal(rb.Canonical(), s.Canonical()) {
							t.Errorf("rebuild changed Canonical:\n got %s\nwant %s", rb.Canonical(), s.Canonical())
						}

						// The same codec: both decode the sample alike,
						// and both encode the decoded value to the same
						// bytes.
						var v, rv any
						if _, err := s.Decode(wire, &v); err != nil {
							t.Fatalf("Decode: %v", err)
						}
						if _, err := rb.Decode(wire, &rv); err != nil {
							t.Fatalf("rebuild Decode: %v", err)
						}
						if !reflect.DeepEqual(v, rv) {
							t.Errorf("rebuild decodes %#v; original %#v", rv, v)
						}
						enc, err := s.Encode(v)
						if err != nil {
							t.Fatalf("Encode: %v", err)
						}
						if renc, err := rb.Encode(v); err != nil || !bytes.Equal(renc, enc) {
							t.Errorf("rebuild encodes %x, %v; original %x", renc, err, enc)
						}

						// The field's type alone decodes like the field.
						ft, err := dp.at(root).Type.Schema()
						if err != nil {
							t.Fatalf("field type Schema(): %v", err)
						}
						var fv, ev any
						rec := v.(map[string]any)
						if dp.label == "diamond" {
							rec = rec["a"].(map[string]any)
						}
						fv = rec["f"]
						if _, err := ft.Decode(fw, &ev); err != nil {
							t.Fatalf("field type Decode: %v", err)
						}
						if !reflect.DeepEqual(fv, ev) {
							t.Errorf("the field's type alone decodes %#v; the field decodes %#v", ev, fv)
						}

						// A CustomType callback sees the target as Root reports
						// it, with a wildcard CustomType and with one naming
						// the cell's logical type. Only the wildcard is sure
						// to run on the target.
						kind := strings.TrimRight(u.label, "0123456789")
						ctNames := []string{""}
						if lg.name != "" {
							ctNames = append(ctNames, lg.name)
						}
						for _, ctName := range ctNames {
							var seen, gotOK bool
							var gotLT string
							var gotP, gotS int
							ct := avro.CustomType{
								LogicalType: ctName,
								Decode: func(v any, n *avro.SchemaNode) (any, error) {
									if n.Type == kind {
										seen, gotLT, gotP, gotS, gotOK = true, n.LogicalType, n.Precision, n.Scale, n.OkLogicalType()
									}
									return v, nil
								},
							}
							cs, err := avro.Parse(src, ct)
							if err != nil {
								t.Fatalf("Parse with CustomType %q: %v", ctName, err)
							}
							var cv any
							if _, err := cs.Decode(wire, &cv); err != nil {
								t.Fatalf("Decode with CustomType %q: %v", ctName, err)
							}
							if !seen {
								if ctName == "" {
									t.Errorf("the wildcard callback never saw the %s node", kind)
								}
								continue
							}
							if ctName != "" {
								namedViews++
							}
							if gotLT != wantLT || gotP != wantP || gotS != wantS || gotOK != wantOK {
								t.Errorf("CustomType %q callback LogicalType/Precision/Scale/OkLogicalType = %q/%d/%d/%v; want %q/%d/%d/%v",
									ctName, gotLT, gotP, gotS, gotOK, wantLT, wantP, wantS, wantOK)
							}
						}
					})
				}
			}
		}
	}
	if cells < 1500 {
		t.Fatalf("only %d cells ran; an axis collapsed", cells)
	}
	if namedViews < cells/2 {
		t.Fatalf("a CustomType naming the logical type saw the target in only %d of %d cells; that axis collapsed", namedViews, cells)
	}

	// A node you edit: a set LogicalType, Precision, or Scale wins over the
	// same key in Props.
	for _, lg := range logicals {
		for _, u := range unders {
			wantLT, wantP, wantS, wantOK := want(lg, u)
			if !wantOK {
				continue
			}
			t.Run("edited/"+lg.label+"/"+u.label, func(t *testing.T) {
				rn := avro.MustParse(u.obj("")).Root()
				rn.LogicalType, rn.Precision, rn.Scale = lg.name, wantP, wantS
				rn.Props = map[string]any{"logicalType": "bogus", "precision": int64(99), "scale": int64(98)}
				s, err := rn.Schema()
				if err != nil {
					t.Fatalf("Schema(): %v", err)
				}
				back := s.Root()
				if back.LogicalType != wantLT || back.Precision != wantP || back.Scale != wantS {
					t.Errorf("edited LogicalType/Precision/Scale came back %q/%d/%d; want %q/%d/%d",
						back.LogicalType, back.Precision, back.Scale, wantLT, wantP, wantS)
				}
				wantProps := map[string]any{"logicalType": lg.name, "precision": int64(99), "scale": int64(98)}
				if wantP != 0 {
					wantProps["precision"], wantProps["scale"] = int64(wantP), int64(wantS)
				}
				if !reflect.DeepEqual(back.Props, wantProps) {
					t.Errorf("edited Props came back %#v; want %#v", back.Props, wantProps)
				}
			})
		}
	}

	// A node you build by hand, in a record field "f": the logical type on
	// the type, in its fields or only in its Props, or in the field's Props
	// beside the type or beside ["null", type], in a record in the null
	// namespace or in "n.s". In the "bound" rows, the type's fields set every
	// key its kind binds and the field sets its doc, aliases, and order,
	// while the Props of each hold a different value for every one of those
	// keys and its type and name. In the "supplied" rows, the fields leave
	// those keys unset and Props supply them, a fixed's namespace included.
	// In both, the type's Props hold a key no kind binds. A key the fields
	// set decides, and Props supply the rest: Schema must build what the same
	// schema parsed from text builds, OkLogicalType must give the spec's
	// verdict, and the unbound key must survive.
	handCells := 0
	for _, lg := range logicals {
		for _, u := range unders {
			kind := strings.TrimRight(u.label, "0123456789")
			wantLT, wantP, wantS, wantOK := want(lg, u)
			for _, pl := range []string{"type-fields", "type-props", "field-level", "field-level-union"} {
				if pl == "type-fields" && lg.name == "" {
					continue // LogicalType holds only a string
				}
				for _, mode := range []string{"none", "bound", "supplied"} {
					for _, recNS := range []string{"", "n.s"} {
						handCells++
						t.Run(fmt.Sprintf("hand-built/%s/%s/%s/%s/ns=%s", lg.label, u.label, pl, mode, recNS), func(t *testing.T) {
							typ := avro.SchemaNode{Type: kind}
							switch kind {
							case "fixed":
								typ.Name, typ.Size = "F", len(u.wire)
							case "array":
								typ.Items = &avro.SchemaNode{Type: "int"}
							}
							other := "string"
							if kind == "string" {
								other = "int"
							}
							field := avro.SchemaField{Name: "f"}
							typAttrs, fieldAttrs := "", ""
							switch mode {
							case "none":
								if kind == "fixed" && recNS != "" {
									typAttrs = `,"namespace":""` // Namespace "" is the null namespace
								}
							case "bound":
								typ.Doc, typAttrs = "D", `,"doc":"D"`
								typ.Props = map[string]any{"type": other, "doc": "d", "order": "descending"}
								switch kind {
								case "fixed":
									typ.Namespace, typ.Aliases = "n.s", []string{"A"}
									typAttrs += `,"namespace":"n.s","aliases":["A"]`
									maps.Copy(typ.Props, map[string]any{"name": "G", "namespace": "x.y", "aliases": []any{"Z"}, "size": int64(3)})
								case "array":
									typ.Props["items"] = "string"
								}
								field.Doc, field.Aliases, field.Order = "FD", []string{"fa"}, "ascending"
								fieldAttrs = `,"doc":"FD","aliases":["fa"],"order":"ascending"`
								field.Props = map[string]any{"type": other, "name": "g", "doc": "d", "aliases": []any{"z"}, "order": "descending"}
							case "supplied":
								typ.Props, typAttrs = map[string]any{"doc": "d", "order": "descending"}, `,"doc":"d"`
								if kind == "fixed" {
									typ.Props["namespace"], typ.Props["aliases"] = "x.y", []any{"Z"}
									typAttrs += `,"namespace":"x.y","aliases":["Z"]`
								}
								field.Props = map[string]any{"doc": "d", "aliases": []any{"z"}, "order": "descending"}
								fieldAttrs = `,"doc":"d","aliases":["z"],"order":"descending"`
							}
							bare := u.bare
							if typAttrs != "" {
								bare = u.obj(typAttrs)
							}
							field.Type = typ
							var typText string
							switch pl {
							case "type-fields":
								field.Type.LogicalType = lg.name
								if lg.name == "decimal" {
									field.Type.Precision, field.Type.Scale = 4, 2
								}
								if mode == "bound" {
									field.Type.Props["logicalType"], field.Type.Props["precision"], field.Type.Props["scale"] = "bogus", int64(99), int64(98)
								}
								typText = u.obj(typAttrs + lg.attrs)
							case "type-props":
								if field.Type.Props == nil {
									field.Type.Props = map[string]any{}
								}
								maps.Copy(field.Type.Props, lg.written)
								typText = u.obj(typAttrs + lg.attrs)
							case "field-level", "field-level-union":
								if field.Props == nil {
									field.Props = map[string]any{}
								}
								maps.Copy(field.Props, lg.written)
								typText = bare + lg.attrs
								if pl == "field-level-union" {
									field.Type = avro.SchemaNode{Type: "union", Branches: []avro.SchemaNode{{Type: "null"}, field.Type}}
									typText = `["null",` + bare + `]` + lg.attrs
								}
							}
							typText += fieldAttrs
							wire := u.wire
							pick := func(n avro.SchemaNode) avro.SchemaNode { return n }
							if pl == "field-level-union" {
								wire = append([]byte{0x02}, wire...)
								pick = func(n avro.SchemaNode) avro.SchemaNode {
									if len(n.Branches) != 2 {
										t.Fatalf("the field's type is %q with %d branches; want [null, %s]", n.Type, len(n.Branches), kind)
									}
									return n.Branches[1]
								}
							}
							if strings.HasPrefix(pl, "type-") && field.Type.OkLogicalType() != wantOK {
								t.Errorf("hand-built OkLogicalType = %v; want %v", field.Type.OkLogicalType(), wantOK)
							}
							rec := avro.SchemaNode{Type: "record", Name: "R", Namespace: recNS, Fields: []avro.SchemaField{field}}
							s, err := rec.Schema()
							if err != nil {
								t.Fatalf("Schema(): %v", err)
							}
							twin := avrotest.MustParse(t, `{"type":"record","name":"R","namespace":"`+recNS+`","fields":[{"name":"f","type":`+typText+`}]}`)
							if !bytes.Equal(s.Canonical(), twin.Canonical()) {
								t.Errorf("Schema() built\n%s\nthe text builds\n%s", s, twin)
							}
							var v, tv any
							if _, err := s.Decode(wire, &v); err != nil {
								t.Fatalf("Decode: %v\n%s", err, s)
							}
							if _, err := twin.Decode(wire, &tv); err != nil {
								t.Fatalf("twin Decode: %v", err)
							}
							if !reflect.DeepEqual(v, tv) {
								t.Errorf("decodes %#v; the text decodes %#v\n%s", v, tv, s)
							}
							gf, tf := s.Root().Fields[0], twin.Root().Fields[0]
							if gf.Name != tf.Name || gf.Doc != tf.Doc || !slices.Equal(gf.Aliases, tf.Aliases) || gf.Order != tf.Order || gf.HasDefault != tf.HasDefault {
								t.Errorf("field = %q/%q/%v/%q/%v; the text gives %q/%q/%v/%q/%v\n%s",
									gf.Name, gf.Doc, gf.Aliases, gf.Order, gf.HasDefault, tf.Name, tf.Doc, tf.Aliases, tf.Order, tf.HasDefault, s)
							}
							g, tt := pick(gf.Type), pick(tf.Type)
							if g.Type != tt.Type || g.Name != tt.Name || g.Namespace != tt.Namespace || g.Size != tt.Size ||
								g.Doc != tt.Doc || !slices.Equal(g.Aliases, tt.Aliases) {
								t.Errorf("type = %q/%q/%q/%d/%q/%v; the text gives %q/%q/%q/%d/%q/%v\n%s",
									g.Type, g.Name, g.Namespace, g.Size, g.Doc, g.Aliases, tt.Type, tt.Name, tt.Namespace, tt.Size, tt.Doc, tt.Aliases, s)
							}
							if g.LogicalType != wantLT || g.Precision != wantP || g.Scale != wantS || g.OkLogicalType() != wantOK {
								t.Errorf("type reports %q/%d/%d/%v; want %q/%d/%d/%v\n%s",
									g.LogicalType, g.Precision, g.Scale, g.OkLogicalType(), wantLT, wantP, wantS, wantOK, s)
							}
							if mode != "none" && g.Props["order"] != "descending" {
								t.Errorf("type Props = %#v; want the unbound order kept\n%s", g.Props, s)
							}
						})
					}
				}
			}
		}
	}
	if handCells < 500 {
		t.Fatalf("only %d hand-built cells ran; an axis collapsed", handCells)
	}

	// A hand-built named record R whose namespace comes from its Namespace
	// field, only from its Props, as a string or as a 2,000-byte []byte, or
	// from its Namespace "a.b" over Props "x.y". R has a named type G at fields
	// g and h: g defines G, and Schema writes h as a reference. G is in the
	// null namespace, in its own Namespace "c.d" over Props "z.w", or in "c.d"
	// or a 2,000-byte namespace only from its Props. A namespace that Props
	// supply acts as the node's namespace: it scopes the node's children and is
	// part of every fullname Schema writes, as does one of another Go type that
	// marshals as a string, however long. The same schema written as text is
	// the oracle. A Props namespace that marshals as anything else supplies
	// nothing: Schema writes it rather than the null namespace's "" escape, and
	// the parse rejects it.
	type ownString string
	long := strings.Repeat("c", 1998) + ".d"
	for _, parent := range []struct {
		label, ns string // ns is the namespace R ends up in
		node      avro.SchemaNode
	}{
		{"field", "x.y", avro.SchemaNode{Type: "record", Name: "R", Namespace: "x.y"}},
		{"props", "x.y", avro.SchemaNode{Type: "record", Name: "R", Props: map[string]any{"namespace": "x.y"}}},
		{"props-bytes-2000", long, avro.SchemaNode{Type: "record", Name: "R", Props: map[string]any{"namespace": []byte(long)}}},
		{"field-over-props", "a.b", avro.SchemaNode{Type: "record", Name: "R", Namespace: "a.b", Props: map[string]any{"namespace": "x.y"}}},
	} {
		for _, child := range []struct {
			label, body string // G's text after its name and namespace
			node        avro.SchemaNode
			wire        []byte
		}{
			{"fixed", `"type":"fixed","size":4`, avro.SchemaNode{Type: "fixed", Name: "G", Size: 4}, make([]byte, 4)},
			{"enum", `"type":"enum","symbols":["A"]`, avro.SchemaNode{Type: "enum", Name: "G", Symbols: []string{"A"}}, []byte{0x00}},
			{"record", `"type":"record","fields":[{"name":"x","type":"int"}]`,
				avro.SchemaNode{Type: "record", Name: "G", Fields: []avro.SchemaField{{Name: "x", Type: avro.SchemaNode{Type: "int"}}}}, []byte{0x00}},
		} {
			for _, cns := range []string{"null", "field", "props", "props-bytes", "props-own-string", "props-nan", "props-nonstring",
				"props-2000", "props-bytes-2000", "props-own-string-2000"} {
				t.Run(fmt.Sprintf("hand-built-scope/%s/%s/%s", parent.label, child.label, cns), func(t *testing.T) {
					g, ns, full := child.node, "", "G"
					switch cns {
					case "field":
						g.Namespace, ns, full = "c.d", "c.d", "c.d.G"
						g.Props = map[string]any{"namespace": "z.w"} // the field wins
					case "props":
						g.Props, ns, full = map[string]any{"namespace": "c.d"}, "c.d", "c.d.G"
					case "props-bytes":
						g.Props, ns, full = map[string]any{"namespace": []byte("c.d")}, "c.d", "c.d.G"
					case "props-own-string":
						g.Props, ns, full = map[string]any{"namespace": ownString("c.d")}, "c.d", "c.d.G"
					case "props-nan":
						g.Props, ns, full = map[string]any{"namespace": math.NaN()}, "NaN", "NaN.G"
					case "props-nonstring":
						g.Props = map[string]any{"namespace": int64(5)}
					case "props-2000":
						g.Props, ns, full = map[string]any{"namespace": long}, long, long+".G"
					case "props-bytes-2000":
						g.Props, ns, full = map[string]any{"namespace": []byte(long)}, long, long+".G"
					case "props-own-string-2000":
						g.Props, ns, full = map[string]any{"namespace": ownString(long)}, long, long+".G"
					}
					rec := parent.node
					rec.Fields = []avro.SchemaField{{Name: "g", Type: g}, {Name: "h", Type: g}}
					s, err := rec.Schema()
					if cns == "props-nonstring" {
						if want := `"namespace" must be a JSON string`; err == nil || !strings.Contains(err.Error(), want) {
							t.Fatalf("Schema(): %v; want an error containing %s", err, want)
						}
						return
					}
					if err != nil {
						t.Fatalf("Schema(): %v", err)
					}
					twin := avrotest.MustParse(t, `{"type":"record","name":"R","namespace":"`+parent.ns+`","fields":[{"name":"g","type":{"name":"G","namespace":"`+
						ns+`",`+child.body+`}},{"name":"h","type":"`+full+`"}]}`)
					if !bytes.Equal(s.Canonical(), twin.Canonical()) {
						t.Errorf("Schema() built\n%s\nthe text builds\n%s", s.Canonical(), twin.Canonical())
					}
					wire := slices.Concat(child.wire, child.wire)
					var v, tv any
					if _, err := s.Decode(wire, &v); err != nil {
						t.Fatalf("Decode: %v\n%s", err, s)
					}
					if _, err := twin.Decode(wire, &tv); err != nil {
						t.Fatalf("twin Decode: %v", err)
					}
					if !reflect.DeepEqual(v, tv) {
						t.Errorf("decodes %#v; the text decodes %#v\n%s", v, tv, s)
					}
				})
			}
		}
	}
	// Two hand-built copies of the fixed type F, one in each of the fields
	// "a" and "b" of a record, or one in each of two CustomType Schema
	// records under SchemaFor. Each copy has its own logical type or none, a
	// field-level logicalType beside it or none, and is the field's type or
	// its first non-null union branch. Beside every logical, own and lifted
	// alike, a copy's own decimal can meet a field-level decimal that adds an
	// explicit scale 0, or no scale. The oracle is each field parsed alone
	// from text: two copies are one definition when they are written alike
	// and their parses report the same logical type on F. Both producers must
	// reject two copies that are not one definition, and otherwise build a
	// schema where each field decodes as its text alone does.
	type dupLogical struct {
		label               string
		ownAttrs, liftAttrs string
		own, lift           map[string]any
	}
	var dupLogicals []dupLogical
	for _, lg := range logicals {
		dupLogicals = append(dupLogicals, dupLogical{lg.label, lg.attrs, lg.attrs, lg.written, lg.written})
	}
	d4 := `,"logicalType":"decimal","precision":4`
	d4m := map[string]any{"logicalType": "decimal", "precision": int64(4)}
	dupLogicals = append(dupLogicals,
		dupLogical{"decimal-scale0", d4, d4 + `,"scale":0`, d4m, map[string]any{"logicalType": "decimal", "precision": int64(4), "scale": int64(0)}},
		dupLogical{"decimal-noscale", d4, d4, d4m, d4m},
	)
	type dupA struct{ X int }
	type dupB struct{ Y int }
	type dupOuter struct {
		A dupA
		B dupB
	}
	type dupCopy struct {
		own, lift, union bool
	}
	var dupCopies []dupCopy
	for _, own := range []bool{false, true} {
		for _, lift := range []bool{false, true} {
			for _, union := range []bool{false, true} {
				dupCopies = append(dupCopies, dupCopy{own, lift, union})
			}
		}
	}
	dupSame, dupConflict := 0, 0
	for _, lg := range dupLogicals {
		for _, u := range unders {
			if !strings.HasPrefix(u.label, "fixed") {
				continue
			}
			type built struct {
				field avro.SchemaField
				wire  []byte
				want  any    // what the field alone decodes
				lt    string // LogicalType/Precision/Scale its parse reports on F
			}
			build := func(c dupCopy) built {
				def := u.bare
				typ := avro.SchemaNode{Type: "fixed", Name: "F", Size: len(u.wire)}
				if c.own {
					def, typ.Props = u.obj(lg.ownAttrs), maps.Clone(lg.own)
				}
				f := avro.SchemaField{Name: "x", Type: typ}
				wire, text := u.wire, def
				if c.union {
					f.Type = avro.SchemaNode{Type: "union", Branches: []avro.SchemaNode{{Type: "null"}, typ}}
					wire, text = append([]byte{0x02}, wire...), `["null",`+def+`]`
				}
				if c.lift {
					f.Props, text = maps.Clone(lg.lift), text+lg.liftAttrs
				}
				s := avrotest.MustParse(t, `{"type":"record","name":"T","fields":[{"name":"x","type":`+text+`}]}`)
				var v any
				if _, err := s.Decode(wire, &v); err != nil {
					t.Fatalf("Decode %s: %v", s, err)
				}
				at := s.Root().Fields[0].Type
				if c.union {
					at = at.Branches[1]
				}
				return built{f, wire, v.(map[string]any)["x"], fmt.Sprintf("%q/%d/%d", at.LogicalType, at.Precision, at.Scale)}
			}
			for _, ca := range dupCopies {
				for _, cb := range dupCopies {
					a, b := build(ca), build(cb)
					same := ca.own == cb.own && a.lt == b.lt
					if same {
						dupSame++
					} else {
						dupConflict++
					}
					t.Run(fmt.Sprintf("defined-twice/%s/%s/%+v/%+v", lg.label, u.label, ca, cb), func(t *testing.T) {
						check := func(producer string, s *avro.Schema, err error, wantErr string, va, vb func(any) any) {
							t.Helper()
							if !same {
								if err == nil || !strings.Contains(err.Error(), wantErr) {
									t.Errorf("%s: want an error containing %q for two different definitions, got %v", producer, wantErr, err)
								}
								return
							}
							if err != nil {
								t.Errorf("%s: %v", producer, err)
								return
							}
							var v any
							if _, err := s.Decode(slices.Concat(a.wire, b.wire), &v); err != nil {
								t.Fatalf("%s: Decode: %v\n%s", producer, err, s)
							}
							if got := va(v); !reflect.DeepEqual(got, a.want) {
								t.Errorf("%s: a decodes %#v; alone it decodes %#v\n%s", producer, got, a.want, s)
							}
							if got := vb(v); !reflect.DeepEqual(got, b.want) {
								t.Errorf("%s: b decodes %#v; alone it decodes %#v\n%s", producer, got, b.want, s)
							}
						}
						fa, fb := a.field, b.field
						fa.Name, fb.Name = "a", "b"
						rec := avro.SchemaNode{Type: "record", Name: "R", Fields: []avro.SchemaField{fa, fb}}
						s, err := rec.Schema()
						check("Schema", s, err, "conflicting definitions", func(v any) any { return v.(map[string]any)["a"] }, func(v any) any { return v.(map[string]any)["b"] })

						fa.Name, fb.Name = "u", "u"
						ctA := avro.CustomType{GoType: reflect.TypeFor[dupA](), Schema: &avro.SchemaNode{Type: "record", Name: "CA", Fields: []avro.SchemaField{fa}}}
						ctB := avro.CustomType{GoType: reflect.TypeFor[dupB](), Schema: &avro.SchemaNode{Type: "record", Name: "CB", Fields: []avro.SchemaField{fb}}}
						sf, err := avro.SchemaFor[dupOuter](ctA, ctB)
						if err == nil {
							// The CustomTypes have no codec; the text decodes.
							sf, err = avro.Parse(sf.String())
						}
						in := func(k string) func(any) any {
							return func(v any) any { return v.(map[string]any)[k].(map[string]any)["u"] }
						}
						check("SchemaFor", sf, err, "two different definitions", in("A"), in("B"))
					})
				}
			}
		}
	}
	if dupSame < 500 || dupConflict < 500 {
		t.Fatalf("defined-twice ran %d same and %d conflicting pairs; an axis collapsed", dupSame, dupConflict)
	}

	// A named type defined at field a, with a field-level logicalType beside
	// it or beside ["null", type], and referenced at field b. Root().Schema()
	// and Root().ExpandReferences().Schema() must build and decode as the
	// original. ExpandReferences writes the definition at b too, with what
	// Root reports at a, so the two copies are one definition. A tree built by
	// hand holds the logicalType on the field alone, and its copy carries
	// what the lift gives the definition.
	for _, def := range []struct {
		label, typ string
		wire       []byte
	}{
		{"fixed", `{"type":"fixed","name":"Q","size":8}`, make([]byte, 8)},
		{"record", `{"type":"record","name":"Q","fields":[{"name":"x","type":"int"}]}`, []byte{0x00}},
		{"enum", `{"type":"enum","name":"Q","symbols":["A"]}`, []byte{0x00}},
	} {
		for _, attrs := range []string{
			`,"logicalType":"decimal","precision":4,"scale":0`,
			`,"logicalType":"decimal","precision":4`,
			`,"logicalType":"decimal","precision":4,"scale":2`,
			`,"logicalType":"uuid"`,
			`,"logicalType":"x-tag"`,
		} {
			for _, union := range []bool{false, true} {
				typ, aw := def.typ, def.wire
				if union {
					typ, aw = `["null",`+typ+`]`, append([]byte{0x02}, aw...)
				}
				src := `{"type":"record","name":"R","fields":[{"name":"a","type":` + typ + attrs + `},{"name":"b","type":"Q"}]}`
				t.Run(fmt.Sprintf("lifted-referenced/%s/%s/union=%v", def.label, attrs, union), func(t *testing.T) {
					s := avrotest.MustParse(t, src)
					wire := slices.Concat(aw, def.wire)
					var want any
					if _, err := s.Decode(wire, &want); err != nil {
						t.Fatalf("Decode: %v", err)
					}
					root := s.Root()
					hand := s.Root()
					at := &hand.Fields[0].Type
					if union {
						at = &at.Branches[1]
					}
					at.LogicalType, at.Precision, at.Scale = "", 0, 0
					for _, p := range []struct {
						label string
						n     *avro.SchemaNode
					}{{"Root", root}, {"ExpandReferences", root.ExpandReferences()}, {"hand-built", hand}, {"hand-built ExpandReferences", hand.ExpandReferences()}} {
						ps, err := p.n.Schema()
						if err != nil {
							t.Errorf("%s().Schema(): %v", p.label, err)
							continue
						}
						var got any
						if _, err := ps.Decode(wire, &got); err != nil {
							t.Fatalf("%s: Decode: %v\n%s", p.label, err, ps)
						}
						if !reflect.DeepEqual(got, want) {
							t.Errorf("%s: decodes %#v; the original decodes %#v\n%s", p.label, got, want, ps)
						}
					}
				})
			}
		}
	}

	// A field-level logicalType beside a named-type reference, bare or
	// wrapped, as the field's type or the first non-null union branch, lifts
	// nothing: we ignore a logical type on a reference. Root reports a bare
	// reference, ExpandReferences expands it, the rebuild writes it bare, and
	// a reference to a record named after a complex kind still parses and
	// decodes as that record.
	refDefs := []struct {
		def, kind string
		wire      []byte
	}{
		{`{"type":"fixed","name":"F","size":16}`, "fixed", make([]byte, 16)},
		{`{"type":"fixed","name":"F","size":16,"logicalType":"uuid"}`, "fixed", make([]byte, 16)},
		{`{"type":"fixed","name":"F","size":8,"logicalType":"decimal","precision":4,"scale":2}`, "fixed", make([]byte, 8)},
		{`{"type":"record","name":"array","fields":[{"name":"x","type":"int"}]}`, "record", []byte{0x02}},
	}
	for _, lg := range logicals {
		for i, rd := range refDefs {
			for _, sp := range [][2]bool{{false, false}, {false, true}, {true, false}, {true, true}} {
				union, wrapped := sp[0], sp[1]
				if wrapped && rd.kind == "record" {
					continue // {"type":"array"} declares an array
				}
				t.Run(fmt.Sprintf("lift-onto-reference/%s/def%d/union=%v/wrapped=%v", lg.label, i, union, wrapped), func(t *testing.T) {
					var defNode struct {
						Name string `json:"name"`
					}
					if err := json.Unmarshal([]byte(rd.def), &defNode); err != nil {
						t.Fatal(err)
					}
					ref, fw := strconv.Quote(defNode.Name), rd.wire
					if wrapped {
						ref = `{"type":` + ref + `}`
					}
					if union {
						ref, fw = `["null",`+ref+`]`, append([]byte{0x02}, fw...)
					}
					src := `{"type":"record","name":"R","fields":[{"name":"d","type":` + rd.def +
						`},{"name":"f","type":` + ref + lg.attrs + `}]}`
					s, err := avro.Parse(src)
					if err != nil {
						t.Fatalf("Parse: %v\n%s", err, src)
					}
					pick := func(n avro.SchemaNode) avro.SchemaNode {
						if union {
							return n.Branches[1]
						}
						return n
					}
					root := s.Root()
					target := pick(root.Fields[1].Type)
					if target.Type != defNode.Name || target.LogicalType != "" || len(target.Props) != 0 {
						t.Errorf("Root reference = %q/%q/%v; want a bare %q", target.Type, target.LogicalType, target.Props, defNode.Name)
					}
					exp := pick(root.ExpandReferences().Fields[1].Type)
					if exp.Type != rd.kind {
						t.Errorf("ExpandReferences left the reference as %q; want the %s definition", exp.Type, rd.kind)
					}
					// The copied definition, placed under a new field with the
					// field-level attributes, builds what the definition from
					// Root builds there.
					place := func(n avro.SchemaNode) string {
						rec := avro.SchemaNode{Type: "record", Name: "N", Fields: []avro.SchemaField{{Name: "u", Type: n, Props: lg.written}}}
						ps, err := rec.Schema()
						if err != nil {
							t.Fatalf("placed Schema(): %v", err)
						}
						return ps.String()
					}
					if got, want := place(exp), place(root.Fields[0].Type); got != want {
						t.Errorf("the expanded definition under a new field builds\n%s\nthe definition from Root builds\n%s", got, want)
					}
					rb, err := root.Schema()
					if err != nil {
						t.Fatalf("Root().Schema(): %v", err)
					}
					var rebuilt struct {
						Fields []struct {
							Type any `json:"type"`
						} `json:"fields"`
					}
					if err := json.Unmarshal([]byte(rb.String()), &rebuilt); err != nil {
						t.Fatalf("rebuild String: %v", err)
					}
					var wantType any = defNode.Name
					if union {
						wantType = []any{"null", defNode.Name}
					}
					if len(rebuilt.Fields) != 2 || !reflect.DeepEqual(rebuilt.Fields[1].Type, wantType) {
						t.Errorf("rebuild writes the reference as %#v; want %#v\n%s", rebuilt.Fields, wantType, rb)
					}
					wire := slices.Concat(rd.wire, fw)
					var v, rv any
					if _, err := s.Decode(wire, &v); err != nil {
						t.Fatalf("Decode: %v", err)
					}
					if _, err := rb.Decode(wire, &rv); err != nil {
						t.Fatalf("rebuild Decode: %v", err)
					}
					if !reflect.DeepEqual(v, rv) {
						t.Errorf("rebuild decodes %#v; original %#v", rv, v)
					}
					if f := v.(map[string]any)["f"]; !reflect.DeepEqual(f, v.(map[string]any)["d"]) {
						t.Errorf("the reference decodes %#v; the definition decodes %#v", f, v.(map[string]any)["d"])
					}
				})
			}
		}
	}

	// A CustomType callback at a reference that carries the attributes
	// itself, {"type":"F","logicalType":...}, describes F: LogicalType,
	// Precision, and Scale from F's definition, and Props from the
	// reference, as Root gives them.
	for _, lg := range logicals {
		for i, rd := range refDefs {
			if rd.kind != "fixed" {
				continue
			}
			t.Run(fmt.Sprintf("wrapped-reference-callback/%s/def%d", lg.label, i), func(t *testing.T) {
				type view struct {
					lt    string
					p, s  int
					props map[string]any
				}
				var seen []view
				ct := avro.CustomType{AvroType: "fixed", Decode: func(v any, n *avro.SchemaNode) (any, error) {
					seen = append(seen, view{n.LogicalType, n.Precision, n.Scale, n.Props})
					return v, nil
				}}
				src := `{"type":"record","name":"R","fields":[{"name":"d","type":` + rd.def +
					`},{"name":"f","type":{"type":"F"` + lg.attrs + `}}]}`
				s, err := avro.Parse(src, ct)
				if err != nil {
					t.Fatalf("Parse: %v\n%s", err, src)
				}
				var v any
				if _, err := s.Decode(slices.Concat(rd.wire, rd.wire), &v); err != nil {
					t.Fatalf("Decode: %v", err)
				}
				root := s.Root()
				d, ref := root.Fields[0].Type, root.Fields[1].Type
				if !reflect.DeepEqual(ref.Props, lg.written) {
					t.Errorf("Root's reference Props = %#v; want %#v", ref.Props, lg.written)
				}
				want := []view{{d.LogicalType, d.Precision, d.Scale, d.Props}, {d.LogicalType, d.Precision, d.Scale, ref.Props}}
				if !reflect.DeepEqual(seen, want) {
					t.Errorf("the callbacks saw %+v; want %+v", seen, want)
				}
			})
		}
	}

	// A record S whose field w references F, defined outside S, with a
	// field-level logicalType beside the reference. Every producer of S's
	// text writes F's definition in place of the reference, with F's own
	// logical type and without the field-level keys, which the lift would
	// otherwise apply to the definition. The lift targets no reference, so in
	// the original those keys do nothing. Each producer's schema must decode
	// w as the original does, and its Root must report F's logical type at
	// w's type.
	producers := []struct {
		label string
		make  func(t *testing.T, top *avro.Schema, fDef, sDef string) *avro.Schema
	}{
		{"extract", func(t *testing.T, top *avro.Schema, _, _ string) *avro.Schema {
			s, err := top.Root().Fields[1].Type.Schema()
			if err != nil {
				t.Fatalf("extracted Schema(): %v", err)
			}
			return s
		}},
		// ExpandReferences copies F's definition into the reference's place.
		{"expand", func(t *testing.T, top *avro.Schema, _, _ string) *avro.Schema {
			s, err := top.Root().Fields[1].Type.ExpandReferences().Schema()
			if err != nil {
				t.Fatalf("ExpandReferences().Schema(): %v", err)
			}
			return s
		}},
		// SchemaCache writes F's definition, from an earlier Parse that
		// defines F at the field u, in place of the reference in S's text,
		// which String() and Root read. A field-level logicalType at u lifts
		// onto F, so the stored definition must carry it.
		{"cache", func(t *testing.T, _ *avro.Schema, fDef, sDef string) *avro.Schema {
			return mpRunCache(t, []string{fDef}, sDef)
		}},
		{"cache-string", func(t *testing.T, _ *avro.Schema, fDef, sDef string) *avro.Schema {
			s, err := avro.Parse(mpRunCache(t, []string{fDef}, sDef).String())
			if err != nil {
				t.Fatalf("Parse(String()): %v", err)
			}
			return s
		}},
		{"cache-rebuild", func(t *testing.T, _ *avro.Schema, fDef, sDef string) *avro.Schema {
			s, err := mpRunCache(t, []string{fDef}, sDef).Root().Schema()
			if err != nil {
				t.Fatalf("Root().Schema(): %v", err)
			}
			return s
		}},
	}
	for _, lt := range []struct{ label, attrs string }{
		{"uuid", `,"logicalType":"uuid"`},
		{"decimal", `,"logicalType":"decimal","precision":4,"scale":2`},
		{"date", `,"logicalType":"date"`},
		{"unknown", `,"logicalType":"x"`},
		{"decimal-bad-precision", `,"logicalType":"decimal","precision":"x"`},
		{"decimal-bad-scale", `,"logicalType":"decimal","scale":"y"`},
	} {
		for _, u := range []struct {
			label, field string
			name         string // the name w references
			size         int    // the wire size of one value, all zero
			union        bool   // u's type is ["null", F]
		}{
			{"plain16", `{"name":"u","type":{"type":"fixed","name":"F","size":16}}`, "F", 16, false},
			{"plain8", `{"name":"u","type":{"type":"fixed","name":"F","size":8}}`, "F", 8, false},
			{"uuid16", `{"name":"u","type":{"type":"fixed","name":"F","size":16,"logicalType":"uuid"}}`, "F", 16, false},
			{"uuid16-lifted", `{"name":"u","type":{"type":"fixed","name":"F","size":16},"logicalType":"uuid"}`, "F", 16, false},
			{"uuid16-lifted-union", `{"name":"u","type":["null",{"type":"fixed","name":"F","size":16}],"logicalType":"uuid"}`, "F", 16, true},
			{"decimal8", `{"name":"u","type":{"type":"fixed","name":"F","size":8,"logicalType":"decimal","precision":4,"scale":2}}`, "F", 8, false},
			{"decimal8-lifted", `{"name":"u","type":{"type":"fixed","name":"F","size":8},"logicalType":"decimal","precision":4,"scale":2}`, "F", 8, false},
			// A bare reference to a type named after a complex kind, its own
			// kind or another, reads as a reference, and a wrapped one as a
			// declaration of the kind.
			{"record-array", `{"name":"u","type":{"type":"record","name":"array","fields":[{"name":"x","type":"int"}]}}`, "array", 1, false},
			{"fixed-fixed", `{"name":"u","type":{"type":"fixed","name":"fixed","size":16}}`, "fixed", 16, false},
			{"record-record", `{"name":"u","type":{"type":"record","name":"record","fields":[{"name":"x","type":"int"}]}}`, "record", 1, false},
			{"enum-enum", `{"name":"u","type":{"type":"enum","name":"enum","symbols":["A"]}}`, "enum", 1, false},
		} {
			ref := strconv.Quote(u.name)
			for _, sp := range []struct {
				wType          string
				union, wrapped bool
			}{{ref, false, false}, {`{"type":` + ref + `}`, false, true}, {`["null",` + ref + `]`, true, false}, {`["null",{"type":` + ref + `}]`, true, true}} {
				if sp.wrapped && slices.Contains([]string{"array", "fixed", "record", "enum"}, u.name) {
					continue
				}
				wType, union, fw := sp.wType, sp.union, make([]byte, u.size)
				if union {
					fw = append([]byte{0x02}, fw...)
				}
				// The sibling t lifts onto a primitive, which no producer
				// replaces, so each must keep its field-level keys.
				sDef := `{"type":"record","name":"S","fields":[{"name":"w","type":` + wType + lt.attrs +
					`},{"name":"t","type":"long","logicalType":"timestamp-millis"}]}`
				src := `{"type":"record","name":"Top","fields":[` + u.field + `,{"name":"s","type":` + sDef + `}]}`
				top, err := avro.Parse(src)
				if err != nil {
					t.Fatalf("Parse: %v\n%s", err, src)
				}
				uw := make([]byte, u.size)
				if u.union {
					uw = append([]byte{0x02}, uw...)
				}
				var orig any
				if _, err := top.Decode(slices.Concat(uw, fw, []byte{0x00}), &orig); err != nil {
					t.Fatalf("Decode: %v", err)
				}
				want := orig.(map[string]any)["s"].(map[string]any)["w"]
				// F as the codec has it, the lift from u included.
				fNode := top.Root().Fields[0].Type
				if u.union {
					fNode = fNode.Branches[1]
				}
				defSite := `{"type":"record","name":"Def","fields":[` + u.field + `]}`
				for _, pr := range producers {
					t.Run(fmt.Sprintf("extract-spliced/%s/%s/%s/%s", lt.label, u.label, wType, pr.label), func(t *testing.T) {
						ps := pr.make(t, top, defSite, sDef)
						var got any
						if _, err := ps.Decode(slices.Concat(fw, []byte{0x00}), &got); err != nil {
							t.Fatalf("Decode: %v", err)
						}
						if w := got.(map[string]any)["w"]; !reflect.DeepEqual(w, want) {
							t.Errorf("decodes w as %#v; the original decodes %#v\n%s", w, want, ps)
						}
						if tv, ok := got.(map[string]any)["t"].(time.Time); !ok {
							t.Errorf("decodes t as %#v; want a time.Time\n%s", got.(map[string]any)["t"], ps)
						} else if tl := ps.Root().Fields[1].Props["logicalType"]; tl != "timestamp-millis" || !tv.Equal(time.UnixMilli(0)) {
							t.Errorf("t's Props logicalType = %#v, t = %v; want timestamp-millis and the epoch\n%s", tl, tv, ps)
						}
						tgt := ps.Root().Fields[0].Type
						if union {
							tgt = tgt.Branches[1]
						}
						if tgt.Type != fNode.Type {
							t.Errorf("w's type is %q; want F's definition, a %s\n%s", tgt.Type, fNode.Type, ps)
						} else if tgt.LogicalType != fNode.LogicalType || tgt.Precision != fNode.Precision || tgt.Scale != fNode.Scale {
							t.Errorf("Root reports w's type as %q/%d/%d; F is %q/%d/%d\n%s",
								tgt.LogicalType, tgt.Precision, tgt.Scale, fNode.LogicalType, fNode.Precision, fNode.Scale, ps)
						}
					})
				}
			}
		}
	}

	// A type that writes its own value for a key the field-level lift also
	// sets (a non-string logicalType, a malformed precision) keeps that value
	// through a rebuild: the field's keys lift the same result back. A
	// malformed precision or scale that the lifted decimal reads from the
	// type, where the field gives none, is a Parse error naming the key, as
	// on the nested form.
	for _, c := range []struct {
		label, typ, attrs string
		wire              []byte
		reject            string // the key the Parse error names, "" to accept
	}{
		{"nonstring-logicalType", `{"type":"long","logicalType":5}`, `,"logicalType":"timestamp-millis"`, []byte{0x02}, ""},
		{"malformed-precision", `{"type":"bytes","precision":"x"}`, `,"logicalType":"decimal","precision":4`, []byte{0x02, 0x01}, ""},
		{"malformed-scale-field-scale", `{"type":"bytes","scale":"x"}`, `,"logicalType":"decimal","precision":4,"scale":2`, []byte{0x02, 0x01}, ""},
		{"malformed-scale", `{"type":"bytes","scale":"x"}`, `,"logicalType":"decimal","precision":4`, nil, `"scale"`},
		{"malformed-scale-fixed", `{"type":"fixed","name":"F","size":8,"scale":"x"}`, `,"logicalType":"decimal","precision":4`, nil, `"scale"`},
		// A field scale of 0 is the scale an absent one gives, and Root
		// cannot tell the two apart, so it rejects too.
		{"field-scale0", `{"type":"bytes"}`, `,"logicalType":"decimal","precision":4,"scale":0`, []byte{0x02, 0x01}, ""},
		{"malformed-scale-field-scale0", `{"type":"bytes","scale":"x"}`, `,"logicalType":"decimal","precision":4,"scale":0`, nil, `"scale"`},
		{"malformed-scale-fixed-field-scale0", `{"type":"fixed","name":"F","size":8,"scale":"x"}`, `,"logicalType":"decimal","precision":4,"scale":0`, nil, `"scale"`},
		{"malformed-precision-alone", `{"type":"bytes","precision":"x","scale":2}`, `,"logicalType":"decimal"`, nil, `"precision"`},
	} {
		for _, union := range []bool{false, true} {
			t.Run(fmt.Sprintf("type-own-key/%s/union=%v", c.label, union), func(t *testing.T) {
				typ, wire := c.typ, c.wire
				if union {
					typ, wire = `["null",`+typ+`]`, append([]byte{0x02}, wire...)
				}
				s, err := avro.Parse(`{"type":"record","name":"R","fields":[{"name":"f","type":` + typ + c.attrs + `}]}`)
				if c.reject != "" {
					if err == nil || !strings.Contains(err.Error(), c.reject) {
						t.Fatalf("Parse: %v; want an error naming %s", err, c.reject)
					}
					return
				}
				if err != nil {
					t.Fatalf("Parse: %v", err)
				}
				rb, err := s.Root().Schema()
				if err != nil {
					t.Fatalf("Root().Schema(): %v", err)
				}
				pick := func(n avro.SchemaNode) avro.SchemaNode {
					if union {
						return n.Branches[1]
					}
					return n
				}
				orig, back := s.Root().Fields[0], rb.Root().Fields[0]
				ot, bt := pick(orig.Type), pick(back.Type)
				if !reflect.DeepEqual(bt.Props, ot.Props) || !reflect.DeepEqual(back.Props, orig.Props) {
					t.Errorf("rebuild Props: type %#v, field %#v; want type %#v, field %#v\n%s", bt.Props, back.Props, ot.Props, orig.Props, rb)
				}
				if bt.LogicalType != ot.LogicalType || bt.Precision != ot.Precision || bt.Scale != ot.Scale {
					t.Errorf("rebuild reports %q/%d/%d; original %q/%d/%d", bt.LogicalType, bt.Precision, bt.Scale, ot.LogicalType, ot.Precision, ot.Scale)
				}
				var v, rv any
				if _, err := s.Decode(wire, &v); err != nil {
					t.Fatalf("Decode: %v", err)
				}
				if _, err := rb.Decode(wire, &rv); err != nil {
					t.Fatalf("rebuild Decode: %v", err)
				}
				if !reflect.DeepEqual(v, rv) {
					t.Errorf("rebuild decodes %#v; original %#v", rv, v)
				}
			})
		}
	}
}

// TestDifferentialFastavroLogicalTypeValueTypes drives every accepted
// logicalType value-type cell through fastavro's parser: fastavro reads
// logical annotations lazily by string lookup, so every value type
// parses there.
func TestDifferentialFastavroLogicalTypeValueTypes(t *testing.T) {
	o := startOracle(t)
	for _, val := range []string{`"date"`, `"not-a-logical"`, `123`, `null`} {
		for _, cell := range []string{
			`{"type":"int","logicalType":` + val + `}`,
			`{"type":"record","name":"R","fields":[{"name":"f","type":"int","logicalType":` + val + `}]}`,
		} {
			if _, err := avro.Parse(cell); err != nil {
				t.Errorf("twmb rejected a logicalType value-type cell: %v\n%s", err, cell)
				continue
			}
			resp := o.call(oracleJob{Op: "parse", Schema: json.RawMessage(cell)})
			if !resp.OK {
				t.Errorf("fastavro rejected an accepted logicalType cell: %s\n%s", resp.Err, cell)
			}
		}
	}
}

// ---------- nil_quoted_logicalname_test.go ----------

// ─────────────────────────────────────────────────────────────────────────
// A nil *Schema is invalid and methods panic on it (programming error,
// idiomatic Go). Here we pin that the panic is consistent across the exported
// method set. Three methods validate an argument BEFORE touching the receiver,
// and each is exercised twice. Once with a valid argument, which must panic
// reaching the receiver deref. Once with the bad argument, which returns the
// arg-validation error, correctly about the argument rather than the receiver.
// ─────────────────────────────────────────────────────────────────────────

// outcome runs fn and reports whether it panicked or returned an error.
func outcome(fn func() error) (panicked bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
		}
	}()
	err = fn()
	return
}

func mustPanic(t *testing.T, name string, fn func() error) {
	t.Helper()
	panicked, err := outcome(fn)
	if !panicked {
		t.Errorf("%s: expected panic on nil *Schema, got err=%v (no panic)", name, err)
	}
}

func mustErrorNotPanic(t *testing.T, name, wantSubstr string, fn func() error) {
	t.Helper()
	panicked, err := outcome(fn)
	if panicked {
		t.Errorf("%s: expected arg-validation error, got panic", name)
		return
	}
	if err == nil || !strings.Contains(err.Error(), wantSubstr) {
		t.Errorf("%s: expected error containing %q, got %v", name, wantSubstr, err)
	}
}

func TestRegression_NilSchemaPanicsConsistently(t *testing.T) {
	var s *avro.Schema // nil receiver
	validPtr := new(int)
	good := avro.MustParse(`"int"`)

	// Receiver-dereferencing methods: every one panics on a nil receiver
	// when the arguments are otherwise valid.
	mustPanic(t, "AppendEncode", func() error { _, e := s.AppendEncode(nil, 1); return e })
	mustPanic(t, "Encode", func() error { _, e := s.Encode(1); return e })
	mustPanic(t, "EncodeJSON", func() error { _, e := s.EncodeJSON(1); return e })
	mustPanic(t, "AppendEncodeJSON", func() error { _, e := s.AppendEncodeJSON(nil, 1); return e })
	mustPanic(t, "Canonical", func() error { _ = s.Canonical(); return nil })
	mustPanic(t, "Fingerprint", func() error { _ = s.Fingerprint(sha256.New()); return nil })
	mustPanic(t, "String", func() error { _ = s.String(); return nil })
	mustPanic(t, "Root", func() error { _ = s.Root(); return nil })
	mustPanic(t, "AppendSingleObject", func() error { _, e := s.AppendSingleObject(nil, 1); return e })

	// Decode / DecodeJSON / DecodeSingleObject validate the argument first: with
	// a valid argument they reach the receiver deref and panic. With a bad
	// argument they surface the arg-validation error, which is correctly about
	// the argument rather than the receiver.
	mustPanic(t, "Decode(valid target)", func() error { _, e := s.Decode([]byte{0}, validPtr); return e })
	mustErrorNotPanic(t, "Decode(nil target)", "non-nil pointer", func() error { _, e := s.Decode([]byte{0}, nil); return e })

	mustPanic(t, "DecodeJSON(valid target)", func() error { return s.DecodeJSON([]byte("1"), validPtr) })
	mustErrorNotPanic(t, "DecodeJSON(nil target)", "non-nil pointer", func() error { return s.DecodeJSON([]byte("1"), nil) })

	validHeader := append([]byte{0xC3, 0x01}, make([]byte, 8)...)
	mustPanic(t, "DecodeSingleObject(valid header)", func() error { _, e := s.DecodeSingleObject(validHeader, validPtr); return e })
	mustErrorNotPanic(t, "DecodeSingleObject(short header)", "too short", func() error { _, e := s.DecodeSingleObject([]byte{0x01}, validPtr); return e })

	// Resolve / CheckCompatibility panic when either *Schema argument is nil
	// (each dereferences writer.node / reader.node before any guard runs).
	mustPanic(t, "Resolve(nil writer)", func() error { _, e := avro.Resolve(nil, good); return e })
	mustPanic(t, "Resolve(nil reader)", func() error { _, e := avro.Resolve(good, nil); return e })
	mustPanic(t, "CheckCompatibility(nil writer)", func() error { return avro.CheckCompatibility(nil, good) })
	mustPanic(t, "CheckCompatibility(nil reader)", func() error { return avro.CheckCompatibility(good, nil) })

	// *SchemaNode.Schema panics on a nil *SchemaNode receiver.
	var sn *avro.SchemaNode
	mustPanic(t, "SchemaNode.Schema", func() error { _, e := sn.Schema(); return e })

	// SchemaCache.Parse panics on a nil *SchemaCache receiver.
	var sc *avro.SchemaCache
	mustPanic(t, "SchemaCache.Parse", func() error { _, e := sc.Parse(`"int"`); return e })

	// The zero Schema has a canonical form, and so a fingerprint.
	if got := string(new(avro.Schema).Canonical()); got != `""` {
		t.Errorf("Canonical of the zero Schema = %s, want \"\"", got)
	}
}

// ─────────────────────────────────────────────────────────────────────────
// Quoted "size" / "precision" / "scale" at parse, mirroring Apache Avro. Java
// rejects all three when quoted: size via `!sizeNode.isInt()`. precision and
// scale go via Decimal.getInt's `obj instanceof Integer`, where a quoted value
// deserializes to a String. We mirror Java on precision/scale, and on size we
// are deliberately more lenient, accepting a quoted one via laxInt. That
// follows the spec's [INTEGERS] Parsing-Canonical-Form rule ("Eliminate quotes
// around ... JSON integer literals (which appear in the size attributes of
// fixed schemas)"). This pins the exact accept/reject at both parse and Root()
// metadata-read.
// ─────────────────────────────────────────────────────────────────────────

func TestRegression_QuotedSizePrecisionScaleMirrorsJava(t *testing.T) {
	accept := func(name, schema string) {
		t.Helper()
		if _, err := avro.Parse(schema); err != nil {
			t.Errorf("%s: expected ACCEPT, got reject: %v", name, err)
		}
	}
	reject := func(name, schema string) {
		t.Helper()
		if _, err := avro.Parse(schema); err == nil {
			t.Errorf("%s: expected REJECT, got accept", name)
		}
	}

	// size: numeric accepted; quoted accepted (we are more lenient than
	// Java here, per spec [INTEGERS]).
	accept("size numeric", `{"type":"fixed","name":"F","size":16}`)
	accept("size quoted", `{"type":"fixed","name":"F","size":"16"}`)
	accept("size quoted leading-zero", `{"type":"fixed","name":"F","size":"016"}`)

	// precision/scale: numeric accepted; quoted rejected (mirrors Java).
	accept("decimal numeric prec/scale", `{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}`)
	reject("decimal quoted precision", `{"type":"bytes","logicalType":"decimal","precision":"10","scale":2}`)
	reject("decimal quoted scale", `{"type":"bytes","logicalType":"decimal","precision":10,"scale":"2"}`)
	reject("decimal both quoted", `{"type":"bytes","logicalType":"decimal","precision":"10","scale":"2"}`)
	reject("fixed-decimal quoted precision", `{"type":"fixed","name":"D","size":8,"logicalType":"decimal","precision":"10","scale":2}`)

	// Root() metadata-read agrees with parse for the accepted shapes: a
	// quoted size reads back as the numeric Size, and a numeric decimal
	// surfaces Precision/Scale. (Quoted precision/scale never reach Root()
	// because parse rejects them first: there is no parsed schema to read.)
	sQuotedSize := avro.MustParse(`{"type":"fixed","name":"F","size":"16"}`)
	if got := sQuotedSize.Root().Size; got != 16 {
		t.Errorf("Root().Size for quoted size: got %d, want 16", got)
	}
	sDecimal := avro.MustParse(`{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}`)
	if r := sDecimal.Root(); r.Precision != 10 || r.Scale != 2 {
		t.Errorf("Root() decimal: got precision=%d scale=%d, want 10/2", r.Precision, r.Scale)
	}
}

// ─────────────────────────────────────────────────────────────────────────
// Under TagLogicalTypes, a named fixed carrying a logical type tags its
// tagged-union branch under the fixed's fully-qualified name. The tag is not
// "fixed.<logicalType>", which matches linkedin/goavro, where the envelope key
// is the branch codec's typeName.fullName. It matches Apache Avro's
// JsonEncoder too, which uses getFullName(). We keep the
// "<kind>.<logicalType>" qualifier only for primitive-backed logicals, which
// is goavro's convention and the reason TagLogicalTypes exists. The encoding
// stays binary/JSON uniform and round-trips, and the decoder still accepts the
// legacy form.
// ─────────────────────────────────────────────────────────────────────────

func TestMatrix_NamedFixedLogicalTaggedUnionName(t *testing.T) {
	// keyOf returns the single key of a tagged JSON union envelope
	// {"key":...} produced by EncodeJSON.
	keyOf := func(t *testing.T, b []byte) string {
		t.Helper()
		s := string(b)
		if len(s) < 4 || s[0] != '{' || s[1] != '"' {
			t.Fatalf("not a tagged envelope: %s", s)
		}
		end := strings.IndexByte(s[2:], '"')
		if end < 0 {
			t.Fatalf("malformed envelope: %s", s)
		}
		return s[2 : 2+end]
	}

	uuidVal := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	decVal := big.NewRat(123, 100)
	durVal := avro.Duration{Months: 1, Days: 2, Milliseconds: 3}
	tsVal := time.Unix(0, 0).UTC()

	cases := []struct {
		name       string
		schema     string
		input      any
		tagLogical bool
		wantKey    string // exact tagged key under the given options
	}{
		// Named fixed + logical: name wins regardless of TagLogicalTypes.
		{"fixed-uuid TaggedUnions", `["null",{"type":"fixed","name":"F","size":16,"logicalType":"uuid"}]`, uuidVal, false, "F"},
		{"fixed-uuid +TagLogical", `["null",{"type":"fixed","name":"F","size":16,"logicalType":"uuid"}]`, uuidVal, true, "F"},
		{"fixed-decimal TaggedUnions", `["null",{"type":"fixed","name":"D","size":8,"logicalType":"decimal","precision":10,"scale":2}]`, decVal, false, "D"},
		{"fixed-decimal +TagLogical", `["null",{"type":"fixed","name":"D","size":8,"logicalType":"decimal","precision":10,"scale":2}]`, decVal, true, "D"},
		{"fixed-duration TaggedUnions", `["null",{"type":"fixed","name":"Dur","size":12,"logicalType":"duration"}]`, durVal, false, "Dur"},
		{"fixed-duration +TagLogical", `["null",{"type":"fixed","name":"Dur","size":12,"logicalType":"duration"}]`, durVal, true, "Dur"},
		// Unnamed primitive-backed logical: keeps the <kind>.<logical> form
		// only under TagLogicalTypes, else the bare kind.
		{"long-timestamp TaggedUnions", `["null",{"type":"long","logicalType":"timestamp-millis"}]`, tsVal, false, "long"},
		{"long-timestamp +TagLogical", `["null",{"type":"long","logicalType":"timestamp-millis"}]`, tsVal, true, "long.timestamp-millis"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := avro.MustParse(c.schema)
			opts := []avro.Opt{avro.TaggedUnions()}
			if c.tagLogical {
				opts = append(opts, avro.TagLogicalTypes())
			}

			// JSON encode emits the expected key.
			jb := avrotest.MustEncodeJSON(t, s, c.input, opts...)
			if got := keyOf(t, jb); got != c.wantKey {
				t.Errorf("EncodeJSON tagged key: got %q, want %q (%s)", got, c.wantKey, jb)
			}

			// Binary decode into *any wraps under the same key: binary and
			// JSON are uniform for the tagged-union name.
			wire := avrotest.MustEncode(t, s, c.input)
			var decoded any
			avrotest.MustDecode(t, s, wire, &decoded, opts...)
			m, ok := decoded.(map[string]any)
			if !ok {
				t.Fatalf("decoded not a tagged map: %#v", decoded)
			}
			if _, ok := m[c.wantKey]; !ok {
				t.Errorf("binary decode wrap key: got %v, want %q", mapKeys(m), c.wantKey)
			}

			// JSON round-trip through the emitted form.
			var jround any
			if err := s.DecodeJSON(jb, &jround, opts...); err != nil {
				t.Errorf("DecodeJSON round-trip of emitted form failed: %v", err)
			}
		})
	}

	// Backward compatibility: the decoder still accepts the legacy
	// "fixed.<logicalType>" tagged key even though it is no longer emitted.
	t.Run("legacy fixed.uuid still decodes", func(t *testing.T) {
		s := avro.MustParse(`["null",{"type":"fixed","name":"F","size":16,"logicalType":"uuid"}]`)
		// Obtain a valid 16-byte codepoint-string body from the encoder.
		jb, _ := s.EncodeJSON([16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}, avro.TaggedUnions())
		body := string(jb[strings.IndexByte(string(jb), ':')+1 : len(jb)-1])
		legacy := `{"fixed.uuid":` + body + `}`
		var out any
		if err := s.DecodeJSON([]byte(legacy), &out, avro.TaggedUnions()); err != nil {
			t.Errorf("legacy fixed.uuid tagged JSON must still decode: %v", err)
		}
	})
}

func mapKeys(m map[string]any) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	return ks
}

// ---------- null_body_presence_test.go ----------

// ---------------------------------------------------------------------------
// An explicit JSON null is a present attribute whose body names no value, and
// it is the one body shape a typed decode accepts in silence.
//
// encoding/json documents it: unmarshaling null into a pointer sets the pointer
// to nil, and into any non-pointer destination "has no effect on the value and
// produces no error". So a reader that decides presence by asking "did the
// decode fail" reads a present-but-undecodable attribute as absent and hands
// back the destination's zero.
//
// That zero is not neutral for Avro schema attributes: a fixed's size 0 is a
// legal, distinct schema. A decimal's scale 0 is a legal, distinct scale that
// changes the wire meaning of every value written against it. Coercing a null
// body to either silently substitutes a different schema for the one written.
//
// The references never produce those schemas:
//
//   - Java rejects a null size outright: parseFixed requires sizeNode.isInt()
//     (Schema.java:1957-1960), and NullNode.isInt() is false.
//   - Java never builds decimal(p,0) from a null scale either: the Decimal
//     logical reads each parameter through getInt. getInt throws unless the
//     prop is an Integer (LogicalTypes.java:414-421), and parse calls
//     fromSchemaIgnoreInvalid (Schema.java:1979), which swallows the throw and
//     drops the logical, leaving plain bytes. Silently dropping a decimal
//     annotation is the hazard we declined to copy, so we reject loudly where
//     Java soft-drops, but neither produces decimal(p,0).
//   - fastavro 1.12.2 accepts these at parse and then fails every write
//     against the result (executed). Its accept is not a usable accept, so the
//     permissive lean has nothing to lean toward.
//     TestDifferentialFastavroNullBodyIsNotUsable executes that calibration.
//
// The rule: a null body is a malformed body, never an absent one. It reaches
// exactly the verdict its wrong-typed siblings reach at every key and
// placement. The boundary that must NOT move: a written 0 is a value, not a
// null, and every zero-valued attribute keeps parsing.
// ---------------------------------------------------------------------------

// TestMatrix_NullDecimalParamsRejectedWhereConsumed pins the decimal
// parameters at the placements that consume them. A null scale must not
// become scale 0: the two schemas encode different bytes for the same value.
// Accepting one as the other silently rewrites the wire contract.
func TestMatrix_NullDecimalParamsRejectedWhereConsumed(t *testing.T) {
	carriers := []struct {
		name string
		src  func(precision, scale string) string
	}{{
		name: "bytes-type-object",
		src: func(p, s string) string {
			return `{"type":"bytes","logicalType":"decimal","precision":` + p + `,"scale":` + s + `}`
		},
	}, {
		name: "fixed-type-object",
		src: func(p, s string) string {
			return `{"type":"fixed","name":"D","size":8,"logicalType":"decimal","precision":` + p + `,"scale":` + s + `}`
		},
	}, {
		name: "field-lift-onto-bytes",
		src: func(p, s string) string {
			return `{"type":"record","name":"R","fields":[{"name":"f","type":"bytes",` +
				`"logicalType":"decimal","precision":` + p + `,"scale":` + s + `}]}`
		},
	}, {
		name: "field-lift-onto-union-branch",
		src: func(p, s string) string {
			return `{"type":"record","name":"R","fields":[{"name":"f","type":["null","bytes"],` +
				`"logicalType":"decimal","precision":` + p + `,"scale":` + s + `}]}`
		},
	}}

	for _, c := range carriers {
		t.Run(c.name, func(t *testing.T) {
			_, err := avro.Parse(c.src("4", "null"))
			if err == nil {
				t.Error("a null scale parsed; scale 0 is a different schema than the one written")
			} else if !strings.Contains(err.Error(), "scale") {
				t.Errorf("the reject does not name the offending key: %v", err)
			}

			// precision is the sibling, and its reject must come from the
			// null itself. A zero precision is separately illegal (it can
			// hold no digits), so a guard that only checked positivity would
			// mask a missing null check here. The error must name the key as
			// a JSON-shape problem, not report a precision of 0.
			_, err = avro.Parse(c.src("null", "2"))
			if err == nil {
				t.Fatal("a null precision parsed")
			}
			if !strings.Contains(err.Error(), "precision") {
				t.Errorf("the reject does not name the offending key: %v", err)
			}
			if strings.Contains(err.Error(), "positive") {
				t.Errorf("the null precision was rejected by the positivity check on a coerced 0, "+
					"not by a check on the body that was written: %v", err)
			}

			// The valid twin must still parse, or the rejects above prove
			// nothing about the null in particular.
			if _, err := avro.Parse(c.src("4", "2")); err != nil {
				t.Fatalf("the valid twin stopped parsing: %v", err)
			}
			// Zero is a value on both parameters where it is legal: scale 0
			// is the spec's own default, and it must keep parsing.
			if _, err := avro.Parse(c.src("4", "0")); err != nil {
				t.Errorf(`"scale":0 must stay legal, it is the spec default: %v`, err)
			}
		})
	}
}

// TestMatrix_NullStrayBodyRidesToProps is the other half of the rule. At a
// placement the kind does not bind, a malformed body is inert metadata whose
// only surface is Props, as-written. So a null must land there like every
// other malformed body instead of vanishing from both surfaces.
//
// The container and named hosts take the same routes as the primitive ones:
// a kind that binds a different key surfaces a readable size as written, and
// routes an unreadable one to Props.
func TestMatrix_NullStrayBodyRidesToProps(t *testing.T) {
	hosts := []struct{ name, src string }{
		{"int", `{"type":"int","size":null}`},
		{"string", `{"type":"string","size":null}`},
		{"array", `{"type":"array","items":"int","size":null}`},
		{"map", `{"type":"map","values":"int","size":null}`},
		{"record", `{"type":"record","name":"R","fields":[],"size":null}`},
		{"enum", `{"type":"enum","name":"E","symbols":["A"],"size":null}`},
	}
	for _, h := range hosts {
		t.Run(h.name, func(t *testing.T) {
			s, err := avro.Parse(h.src)
			if err != nil {
				t.Fatalf("a stray null body must be inert metadata, not a reject: %v", err)
			}
			n := s.Root()
			v, ok := n.Props["size"]
			if !ok {
				t.Fatalf("the stray null reached NEITHER surface; Props is its only surface: %#v", n.Props)
			}
			if v != nil {
				t.Errorf("Props[%q] = %#v, want the as-written null", "size", v)
			}
			if n.Size != 0 {
				t.Errorf("a declined body still set the structural Size = %d", n.Size)
			}
			// The rebuild reads only the metadata tree, so it is where an
			// attribute the tree never captured disappears.
			rb, err := n.Schema()
			if err != nil {
				t.Fatalf("Root().Schema(): %v", err)
			}
			if !strings.Contains(rb.String(), `"size":null`) {
				t.Errorf("the rebuild lost the as-written null: %s", rb)
			}
			// The malformed sibling must reach the same place, or "null" is
			// a body class of its own.
			sib, err := avro.Parse(strings.Replace(h.src, `"size":null`, `"size":[]`, 1))
			if err != nil {
				t.Fatalf("the malformed sibling stopped parsing: %v", err)
			}
			if _, ok := sib.Root().Props["size"]; !ok {
				t.Errorf("the malformed sibling did not ride to Props: %#v", sib.Root().Props)
			}

			// The boundary on the other side: a readable size surfaces
			// as written on the structural field, on every host.
			readable := strings.Replace(h.src, `"size":null`, `"size":2`, 1)
			ps, err := avro.Parse(readable)
			if err != nil {
				t.Fatalf("a readable stray size must surface as-written: %v", err)
			}
			if ps.Root().Size != 2 {
				t.Errorf("a readable stray size did not reach the structural field: %d", ps.Root().Size)
			}
		})
	}

	// In the Props of a reference from Root, a value that marshals as null or
	// as a number is that null or number.
	src := `{"type":"record","name":"R","fields":[{"name":"a","type":{"type":"enum","name":"E","symbols":["A"]}},{"name":"b","type":"E"}]}`
	write := func(key string, v any) string {
		ref := avro.MustParse(src).Root().Fields[1].Type
		ref.Props = map[string]any{key: v}
		if key == "items" {
			ref.Props[key] = map[string]any{"type": "fixed", "name": "F", "size": v, "x": math.NaN()}
		}
		s, err := ref.Schema()
		if err != nil {
			t.Fatal(err)
		}
		return s.String()
	}
	for _, key := range []string{"size", "items"} {
		if null, num := write(key, nil), write(key, 4); null == num || !strings.Contains(null, `"size":null`) {
			t.Fatalf("%s: a null wrote %s, and a number wrote %s", key, null, num)
		}
		for _, c := range []struct{ v, same any }{
			{(*int)(nil), nil}, {json.RawMessage(nil), nil}, {json.RawMessage("null"), nil}, {ptr(4), 4}, {json.RawMessage("4"), 4},
		} {
			if got, want := write(key, c.v), write(key, c.same); got != want {
				t.Errorf("%s of %T %v: got %s, want %s", key, c.v, c.v, got, want)
			}
		}
	}

	// A key that the definition binds takes no value from the Props of a
	// reference, however the value spells its string.
	type named string
	src = `{"type":"record","name":"R","fields":[{"name":"a","type":{"type":"fixed","name":"E","size":4}},{"name":"b","type":"E"}]}`
	for _, v := range []any{named("decimal"), json.RawMessage(`"decimal"`), ptr("decimal")} {
		if got, want := write("logicalType", v), write("logicalType", "decimal"); got != want {
			t.Errorf("logicalType of %T: got %s, want %s", v, got, want)
		}
		// Two copies that spell the logicalType differently are equal, and a
		// reference on its own reads the one of its definition.
		copyOf := func(name string, l any) avro.SchemaField {
			return avro.SchemaField{Name: name, Type: avro.SchemaNode{Type: "fixed", Name: "F", Size: 4, Precision: 4, Props: map[string]any{"logicalType": l}}}
		}
		n := avro.SchemaNode{Type: "record", Name: "R", Fields: []avro.SchemaField{copyOf("a", "decimal"), copyOf("b", v)}}
		if _, err := n.Schema(); err != nil {
			t.Errorf("two copies, one with a logicalType of %T: %v", v, err)
		}
		alone := func(l any) string {
			root := avro.MustParse(src).Root()
			def, ref := &root.Fields[0].Type, &root.Fields[1].Type
			def.Precision, def.Props, ref.Props = 4, map[string]any{"logicalType": l}, map[string]any{"scale": 2}
			s, err := ref.Schema()
			return fmt.Sprint(s, err)
		}
		if got, want := alone(v), alone("decimal"); got != want {
			t.Errorf("a reference to a definition with a logicalType of %T: got %s, want %s", v, got, want)
		}
	}

	// A namespace that marshals as null is no namespace, so the two copies of
	// F differ however it is spelled.
	for _, v := range []any{nil, (*string)(nil), json.RawMessage("null"), 5} {
		field := func(name string, props map[string]any) avro.SchemaField {
			return avro.SchemaField{Name: name, Type: avro.SchemaNode{Type: "fixed", Name: "F", Size: 4, Props: props}}
		}
		n := avro.SchemaNode{Type: "record", Name: "R", Fields: []avro.SchemaField{field("a", nil), field("b", map[string]any{"namespace": v})}}
		if _, err := n.Schema(); err == nil || !strings.Contains(err.Error(), "conflicting definitions") {
			t.Errorf("two copies, one with the namespace %#v: got error %v, want a conflict", v, err)
		}
	}
}

// TestMatrix_NullUnconsumedDecimalParamsRideToProps is the same rule for the
// decimal parameters: where no decimal consumes them they are ordinary
// metadata. A null body rides through verbatim rather than rejecting.
func TestMatrix_NullUnconsumedDecimalParamsRideToProps(t *testing.T) {
	for _, src := range []string{
		`{"type":"int","scale":null,"precision":null}`,
		`{"type":"bytes","scale":null,"precision":null}`,
		`{"type":"bytes","logicalType":"date","scale":null,"precision":null}`,
		`{"type":"record","name":"R","fields":[{"name":"f","type":"int","scale":null,"precision":null}]}`,
	} {
		s, err := avro.Parse(src)
		if err != nil {
			t.Fatalf("an unconsumed null param must stay inert metadata: %v (%s)", err, src)
		}
		props := s.Root().Props
		if len(s.Root().Fields) > 0 {
			props = s.Root().Fields[0].Props
		}
		for _, k := range []string{"scale", "precision"} {
			v, ok := props[k]
			if !ok {
				t.Errorf("%q did not reach Props: %#v (%s)", k, props, src)
			} else if v != nil {
				t.Errorf("Props[%q] = %#v, want the as-written null (%s)", k, v, src)
			}
		}
	}
}

// TestRegression_NullDefaultIsAValue holds the boundary the matrix below
// excludes: a default's body is kept as raw JSON rather than decoded into a
// typed destination. So a null default is the null *value*, and it must stay
// accepted and distinguishable from an absent default.
func TestRegression_NullDefaultIsAValue(t *testing.T) {
	s, err := avro.Parse(`{"type":"record","name":"R","fields":[{"name":"f","type":["null","int"],"default":null}]}`)
	if err != nil {
		t.Fatalf("a null default is a legal value for a null-first union: %v", err)
	}
	f := s.Root().Fields[0]
	if !f.HasDefault {
		t.Error("HasDefault = false for a written null default; presence is not the value")
	}
	if f.Default != nil {
		t.Errorf("Default = %#v, want the null value", f.Default)
	}
	// The enum-level default is the one place a default's body is read into
	// a typed destination. It decides by token type before membership, so a
	// null rejects there. That check is the shape every other typed read has
	// to match.
	if _, err := avro.Parse(`{"type":"enum","name":"E","symbols":["A"],"default":null}`); err == nil {
		t.Error("a null enum-level default parsed; it names no symbol")
	}
	// Every other type refuses a null, and the error says so in JSON's words.
	for _, typ := range []string{
		`"boolean"`, `"int"`, `"long"`, `"float"`, `"double"`, `"string"`, `"bytes"`,
		`{"type":"enum","name":"E","symbols":["A"]}`, `{"type":"fixed","name":"F","size":1}`,
		`{"type":"array","items":"int"}`, `{"type":"map","values":"int"}`, `{"type":"record","name":"S","fields":[]}`,
	} {
		_, err := avro.Parse(`{"type":"record","name":"R","fields":[{"name":"f","type":` + typ + `,"default":null}]}`)
		if err == nil || !strings.HasSuffix(err.Error(), " default, got null") {
			t.Errorf("null default for %s: got %v, want an error that ends in \"got null\"", typ, err)
		}
	}
}

// ---------------------------------------------------------------------------
// The matrix.
//
// Here we cross every reserved key whose body is decoded into a typed
// destination with the body classes a caller can write. We do that at both
// levels, and read off every surface. The rule it drives: for a given key and
// placement, a null body reaches the same verdict as a body of the wrong JSON
// type. Equality with the wrong-typed twin stops null from being its own body
// class; the valid twin's differing verdict keeps that equality from holding
// vacuously.
//
// "default" is deliberately absent: its body is kept as raw JSON rather than
// decoded into a typed destination. So a null default is a value, not an
// undecodable body.
// ---------------------------------------------------------------------------

// malformedRoute is where a body the placement cannot read ends up. Each cell
// states its route from the rulings, not from the code.
type malformedRoute int

const (
	// routeReject: the kind binds the key and its read is strict, so an
	// unreadable body fails the parse.
	routeReject malformedRoute = iota
	// routeProps: the kind does not bind the key, or binds it only for a
	// body of the right JSON type. An unreadable body is then inert metadata,
	// riding to Props verbatim as its only surface.
	routeProps
	// routeDrop: the key is bound on every kind, but its capture is a
	// silently-declining read, so an unreadable body reaches neither surface.
	// Exactly one key behaves this way ("doc"), matching Apache Avro, and it
	// is spelled as an outcome here so it stays counted and cannot widen
	// unnoticed.
	routeDrop
)

func (r malformedRoute) String() string {
	switch r {
	case routeReject:
		return "reject"
	case routeProps:
		return "props"
	}
	return "drop"
}

// presenceCell is one reserved key at one placement.
type presenceCell struct {
	key   string
	level string // "type" or "field": which object carries the attribute
	// host spells the whole schema with the attribute clause substituted in.
	host func(attr string) string
	// route is where a body this placement cannot read must end up.
	route malformedRoute
	// validStructural states whether a readable body lands on a structural
	// field. It is false for the two keys a non-binding kind surfaces only
	// through Props (precision/scale, which have no stray structural route).
	validStructural bool
	valid           string
	wrong           string
	quoted          string // "" when the key's valid body is already a string
	// structural reads the destination a readable body lands on, so
	// "consumed" is measured off the metadata API rather than assumed.
	structural func(avro.SchemaNode) bool
	// props reads the Props map of the object that carried the attribute.
	props func(avro.SchemaNode) map[string]any
}

func (c presenceCell) name() string {
	return fmt.Sprintf("%s/%s/%s", c.level, c.key, c.route)
}

// The three Props surfaces a cell can carry its attribute on. Every host below
// wraps the subject in one record field, so the three are always present.
func pcFieldTypeProps(n avro.SchemaNode) map[string]any { return n.Fields[0].Type.Props }
func pcFieldProps(n avro.SchemaNode) map[string]any     { return n.Fields[0].Props }

// pcTypeHost puts the attribute clause on the field's type object.
func pcTypeHost(typeSrc string) func(string) string {
	return func(attr string) string {
		return fmt.Sprintf(`{"type":"record","name":"PHost","fields":[{"name":"a","type":%s}]}`,
			fmt.Sprintf(typeSrc, attr))
	}
}

// pcFieldHost puts the attribute clause on the record field object.
func pcFieldHost(typeSrc string) func(string) string {
	return func(attr string) string {
		return fmt.Sprintf(`{"type":"record","name":"PHost","fields":[{"name":"a","type":%s%s}]}`,
			typeSrc, attr)
	}
}

func pcType(n avro.SchemaNode) avro.SchemaNode { return n.Fields[0].Type }

func presenceCells() []presenceCell {
	return []presenceCell{
		// ---- the laxInt destination ----
		{
			key: "size", level: "type", host: pcTypeHost(`{"type":"fixed","name":"PF"%s}`),
			route: routeReject, validStructural: true,
			valid: "2", wrong: "[]", quoted: `"2"`,
			structural: func(n avro.SchemaNode) bool { return pcType(n).Size != 0 },
			props:      pcFieldTypeProps,
		},
		{
			key: "size", level: "type", host: pcTypeHost(`{"type":"int"%s}`),
			route: routeProps, validStructural: true,
			valid: "2", wrong: "[]", quoted: `"2"`,
			structural: func(n avro.SchemaNode) bool { return pcType(n).Size != 0 },
			props:      pcFieldTypeProps,
		},
		{
			key: "size", level: "type", host: pcTypeHost(`{"type":"map","values":"int"%s}`),
			route: routeProps, validStructural: true,
			valid: "2", wrong: "[]", quoted: `"2"`,
			structural: func(n avro.SchemaNode) bool { return pcType(n).Size != 0 },
			props:      pcFieldTypeProps,
		},
		// The flat ("linkedin/goavro") field form writes the defining key
		// beside the field's own keys. The lift carries the body into the type
		// object it builds: the field-level reach of the same decode.
		{
			key: "size", level: "field", host: pcFieldHost(`"fixed","name":"PFF"`),
			route: routeReject, validStructural: true,
			valid: "2", wrong: "[]", quoted: `"2"`,
			structural: func(n avro.SchemaNode) bool { return pcType(n).Size != 0 },
			props:      pcFieldProps,
		},
		// ---- the *int destinations ----
		{
			key: "scale", level: "type", host: pcTypeHost(`{"type":"bytes","logicalType":"decimal","precision":4%s}`),
			route: routeReject, validStructural: true,
			valid: "2", wrong: "[]", quoted: `"2"`,
			structural: func(n avro.SchemaNode) bool { return pcType(n).Scale != 0 },
			props:      pcFieldTypeProps,
		},
		{
			key: "precision", level: "type", host: pcTypeHost(`{"type":"bytes","logicalType":"decimal","scale":2%s}`),
			route: routeReject, validStructural: true,
			valid: "4", wrong: "[]", quoted: `"4"`,
			structural: func(n avro.SchemaNode) bool { return pcType(n).Precision != 0 },
			props:      pcFieldTypeProps,
		},
		{
			key: "scale", level: "type", host: pcTypeHost(`{"type":"bytes"%s}`),
			route: routeProps, validStructural: false,
			valid: "2", wrong: "[]", quoted: `"2"`,
			structural: func(n avro.SchemaNode) bool { return pcType(n).Scale != 0 },
			props:      pcFieldTypeProps,
		},
		{
			key: "precision", level: "type", host: pcTypeHost(`{"type":"int"%s}`),
			route: routeProps, validStructural: false,
			valid: "4", wrong: "[]", quoted: `"4"`,
			structural: func(n avro.SchemaNode) bool { return pcType(n).Precision != 0 },
			props:      pcFieldTypeProps,
		},
		{
			key: "scale", level: "field", host: pcFieldHost(`"int"`),
			route: routeProps, validStructural: false,
			valid: "2", wrong: "[]", quoted: `"2"`,
			structural: func(n avro.SchemaNode) bool { return pcType(n).Scale != 0 },
			props:      pcFieldProps,
		},
		// ---- the string destinations ----
		{
			key: "name", level: "type", host: pcTypeHost(`{"type":"fixed","size":1%s}`),
			route: routeReject, validStructural: true,
			valid: `"PN"`, wrong: "5",
			structural: func(n avro.SchemaNode) bool { return pcType(n).Name != "" },
			props:      pcFieldTypeProps,
		},
		{
			key: "namespace", level: "type", host: pcTypeHost(`{"type":"fixed","name":"PNS","size":1%s}`),
			route: routeReject, validStructural: true,
			valid: `"ns"`, wrong: "5",
			structural: func(n avro.SchemaNode) bool { return pcType(n).Namespace != "" },
			props:      pcFieldTypeProps,
		},
		{
			key: "namespace", level: "type", host: pcTypeHost(`{"type":"int"%s}`),
			route: routeProps, validStructural: true,
			valid: `"ns"`, wrong: "5",
			structural: func(n avro.SchemaNode) bool { return pcType(n).Namespace != "" },
			props:      pcFieldTypeProps,
		},
		{
			// logicalType binds only for a string body. A non-string can
			// name no logical type, so it is an ordinary property.
			key: "logicalType", level: "type", host: pcTypeHost(`{"type":"int"%s}`),
			route: routeProps, validStructural: true,
			valid: `"date"`, wrong: "5",
			structural: func(n avro.SchemaNode) bool { return pcType(n).LogicalType != "" },
			props:      pcFieldTypeProps,
		},
		{
			key: "order", level: "field", host: pcFieldHost(`"int"`),
			route: routeReject, validStructural: true,
			valid: `"ignore"`, wrong: "5",
			structural: func(n avro.SchemaNode) bool { return n.Fields[0].Order != "" },
			props:      pcFieldProps,
		},
		{
			key: "name", level: "field", host: pcFieldHostNoName(`"int"`),
			route: routeReject, validStructural: true,
			valid: `"a"`, wrong: "5",
			structural: func(n avro.SchemaNode) bool { return n.Fields[0].Name != "" },
			props:      pcFieldProps,
		},
		// ---- the []string destinations ----
		{
			key: "aliases", level: "type", host: pcTypeHost(`{"type":"fixed","name":"PA","size":1%s}`),
			route: routeReject, validStructural: true,
			valid: `["x"]`, wrong: "5",
			structural: func(n avro.SchemaNode) bool { return len(pcType(n).Aliases) > 0 },
			props:      pcFieldTypeProps,
		},
		{
			key: "aliases", level: "type", host: pcTypeHost(`{"type":"int"%s}`),
			route: routeProps, validStructural: true,
			valid: `["x"]`, wrong: "5",
			structural: func(n avro.SchemaNode) bool { return len(pcType(n).Aliases) > 0 },
			props:      pcFieldTypeProps,
		},
		{
			key: "aliases", level: "field", host: pcFieldHost(`"int"`),
			route: routeReject, validStructural: true,
			valid: `["x"]`, wrong: "5",
			structural: func(n avro.SchemaNode) bool { return len(n.Fields[0].Aliases) > 0 },
			props:      pcFieldProps,
		},
		{
			key: "symbols", level: "type", host: pcTypeHost(`{"type":"enum","name":"PE"%s}`),
			route: routeReject, validStructural: true,
			valid: `["A"]`, wrong: "5",
			structural: func(n avro.SchemaNode) bool { return len(pcType(n).Symbols) > 0 },
			props:      pcFieldTypeProps,
		},
		{
			key: "symbols", level: "type", host: pcTypeHost(`{"type":"int"%s}`),
			route: routeProps, validStructural: true,
			valid: `["A"]`, wrong: "5",
			structural: func(n avro.SchemaNode) bool { return len(pcType(n).Symbols) > 0 },
			props:      pcFieldTypeProps,
		},
		// ---- the schema-shaped destinations ----
		{
			key: "items", level: "type", host: pcTypeHost(`{"type":"array"%s}`),
			route: routeReject, validStructural: true,
			valid: `"int"`, wrong: "5",
			structural: func(n avro.SchemaNode) bool { return pcType(n).Items != nil },
			props:      pcFieldTypeProps,
		},
		{
			key: "values", level: "type", host: pcTypeHost(`{"type":"map"%s}`),
			route: routeReject, validStructural: true,
			valid: `"int"`, wrong: "5",
			structural: func(n avro.SchemaNode) bool { return pcType(n).Values != nil },
			props:      pcFieldTypeProps,
		},
		{
			key: "items", level: "type", host: pcTypeHost(`{"type":"int"%s}`),
			route: routeProps, validStructural: true,
			valid: `"int"`, wrong: "5",
			structural: func(n avro.SchemaNode) bool { return pcType(n).Items != nil },
			props:      pcFieldTypeProps,
		},
		{
			key: "fields", level: "type", host: pcTypeHost(`{"type":"record","name":"PR"%s}`),
			route: routeReject, validStructural: true,
			valid: `[{"name":"z","type":"int"}]`, wrong: "5",
			structural: func(n avro.SchemaNode) bool { return len(pcType(n).Fields) > 0 },
			props:      pcFieldTypeProps,
		},
		// ---- doc: bound on every kind, with the declining read that keeps
		// an unreadable body off both surfaces ----
		{
			key: "doc", level: "type", host: pcTypeHost(`{"type":"int"%s}`),
			route: routeDrop, validStructural: true,
			valid: `"d"`, wrong: "5",
			structural: func(n avro.SchemaNode) bool { return pcType(n).Doc != "" },
			props:      pcFieldTypeProps,
		},
		{
			key: "doc", level: "field", host: pcFieldHost(`"int"`),
			route: routeDrop, validStructural: true,
			valid: `"d"`, wrong: "5",
			structural: func(n avro.SchemaNode) bool { return n.Fields[0].Doc != "" },
			props:      pcFieldProps,
		},
	}
}

// pcFieldHostNoName spells the field without its own name key. A cell can
// then write the "name" attribute itself.
func pcFieldHostNoName(typeSrc string) func(string) string {
	return func(attr string) string {
		return fmt.Sprintf(`{"type":"record","name":"PHost","fields":[{"type":%s%s}]}`, typeSrc, attr)
	}
}

// bodyClass is how a matrix cell writes the attribute.
type bodyClass int

const (
	bodyAbsent bodyClass = iota
	bodyValid
	bodyNull
	bodyWrong  // a body of the wrong JSON type, never null
	bodyQuoted // the valid body written as a JSON string
)

func (b bodyClass) String() string {
	switch b {
	case bodyAbsent:
		return "absent"
	case bodyValid:
		return "valid"
	case bodyNull:
		return "null"
	case bodyWrong:
		return "wrong"
	}
	return "quoted"
}

// body renders the attribute clause for one body class. It also reports
// whether the class applies to this cell at all.
func (c presenceCell) body(b bodyClass) (string, bool) {
	switch b {
	case bodyAbsent:
		return "", true
	case bodyValid:
		return fmt.Sprintf(`,%q:%s`, c.key, c.valid), true
	case bodyNull:
		return fmt.Sprintf(`,%q:null`, c.key), true
	case bodyWrong:
		return fmt.Sprintf(`,%q:%s`, c.key, c.wrong), true
	case bodyQuoted:
		if c.quoted == "" {
			return "", false
		}
		return fmt.Sprintf(`,%q:%s`, c.key, c.quoted), true
	}
	return "", false
}

// presenceOutcome is what one cell produced, read off every surface. Every
// field is a comparable scalar, so two outcomes compare directly. The Props
// value is carried as its JSON rendering, so an array or object body cannot
// make the struct uncomparable.
type presenceOutcome struct {
	rejected   bool
	structural bool
	inProps    bool
	propJSON   string
	canonical  string
	wire       string
}

func (o presenceOutcome) String() string {
	if o.rejected {
		return "REJECT"
	}
	return fmt.Sprintf("structural=%v props=%v(%s) canonical=%s wire=%s",
		o.structural, o.inProps, o.propJSON, o.canonical, o.wire)
}

// presenceRouting is the outcome without the attribute's value: which surface
// the body reached, and what the schema compiled to. Two bodies of different
// JSON types must route identically while still riding through as-written. The
// value is what distinguishes them; the routing is what must match.
type presenceRouting struct {
	rejected   bool
	structural bool
	inProps    bool
	canonical  string
	wire       string
}

func (o presenceOutcome) routing() presenceRouting {
	return presenceRouting{
		rejected:   o.rejected,
		structural: o.structural,
		inProps:    o.inProps,
		canonical:  o.canonical,
		wire:       o.wire,
	}
}

// run parses one cell and reads every surface. The wire column encodes a value
// against the schema when it can. So a routing change that altered the
// compiled codec shows up as a different (or newly failing) encoding rather
// than only as different metadata.
func (c presenceCell) run(t *testing.T, b bodyClass) (presenceOutcome, string) {
	t.Helper()
	attr, ok := c.body(b)
	if !ok {
		return presenceOutcome{}, ""
	}
	src := c.host(attr)
	s, err := avro.Parse(src)
	if err != nil {
		return presenceOutcome{rejected: true}, src
	}
	n := s.Root()
	props := c.props(*n)
	v, in := props[c.key]
	raw, merr := json.Marshal(v)
	if merr != nil {
		raw = []byte(fmt.Sprintf("<unmarshalable %T>", v))
	}
	out := presenceOutcome{
		structural: c.structural(*n),
		inProps:    in,
		propJSON:   string(raw),
		canonical:  string(s.Canonical()),
	}
	if enc, err := s.AppendEncode(nil, map[string]any{n.Fields[0].Name: presenceWireValue(n.Fields[0].Type)}); err != nil {
		out.wire = "err"
	} else {
		out.wire = fmt.Sprintf("%x", enc)
	}
	return out, src
}

// presenceWireValue produces a value the compiled field type accepts, and we
// choose it off the metadata so it follows whatever the cell's routing
// produced. A decimal is deliberately not fed a value: its error text is the
// observable.
func presenceWireValue(n avro.SchemaNode) any {
	switch n.Type {
	case "fixed":
		return make([]byte, n.Size)
	case "enum":
		if len(n.Symbols) > 0 {
			return n.Symbols[0]
		}
		return ""
	case "array":
		return []any{}
	case "map":
		return map[string]any{}
	case "record", "error":
		m := make(map[string]any, len(n.Fields))
		for _, f := range n.Fields {
			m[f.Name] = presenceWireValue(f.Type)
		}
		return m
	case "bytes", "string":
		if n.LogicalType != "" {
			return nil
		}
		return []byte{}
	}
	return 0
}

// TestMatrix_ReservedKeyBodyPresence drives the rule over the whole
// cross-product. A null body reaches the same verdict as a wrong-typed body,
// on every surface, for every reserved key with a typed destination.
func TestMatrix_ReservedKeyBodyPresence(t *testing.T) {
	for _, c := range presenceCells() {
		t.Run(c.name(), func(t *testing.T) {
			nullOut, nullSrc := c.run(t, bodyNull)
			wrongOut, wrongSrc := c.run(t, bodyWrong)
			validOut, validSrc := c.run(t, bodyValid)
			absentOut, absentSrc := c.run(t, bodyAbsent)

			// The rule: same routing. The value each body rides through
			// with is necessarily different, since that is the as-written
			// contract, so we assert it separately below and exclude it here.
			if nullOut.routing() != wrongOut.routing() {
				t.Errorf("a null body reached a different verdict than a wrong-typed body:\n"+
					"  null  %s\n        %s\n  wrong %s\n        %s",
					nullOut, nullSrc, wrongOut, wrongSrc)
			}
			if !nullOut.rejected && nullOut.inProps && nullOut.propJSON == wrongOut.propJSON {
				t.Errorf("both malformed bodies surfaced the same value %s; each must ride "+
					"through as-written (%s vs %s)", nullOut.propJSON, nullSrc, wrongSrc)
			}

			// Non-vacuity: the readable body must reach a different verdict,
			// or the equality above would hold for an implementation that
			// treated every body alike.
			if validOut.rejected {
				t.Fatalf("the readable body was rejected; this cell tests nothing as written: %s", validSrc)
			}
			if nullOut == validOut {
				t.Errorf("a null body reached the SAME verdict as the valid body %s; "+
					"a body that names no value cannot mean the value: %s", c.valid, nullSrc)
			}
			if validOut.structural != c.validStructural {
				t.Errorf("a readable body landed structurally = %v, want %v (%s)",
					validOut.structural, c.validStructural, validSrc)
			}

			// The declared route.
			switch c.route {
			case routeReject:
				if !nullOut.rejected {
					t.Errorf("a bound placement accepted a body it cannot read: %s (%s)", nullOut, nullSrc)
				}
			case routeProps:
				if nullOut.rejected {
					t.Errorf("an unbound placement rejected a body it never reads; Props is its "+
						"only surface (%s)", nullSrc)
				}
				if !nullOut.inProps {
					t.Errorf("an unreadable body reached neither surface: %s (%s)", nullOut, nullSrc)
				}
				if nullOut.propJSON != "null" {
					t.Errorf("Props[%q] = %s, want the as-written null (%s)", c.key, nullOut.propJSON, nullSrc)
				}
				if nullOut.structural {
					t.Errorf("an unreadable body still set a structural field: %s (%s)", nullOut, nullSrc)
				}
			case routeDrop:
				if nullOut.rejected || nullOut.inProps || nullOut.structural {
					t.Errorf("the documented declining read must reach NEITHER surface: %s (%s)",
						nullOut, nullSrc)
				}
			}

			// Absence is its own verdict. Where the placement reads the key,
			// a written null must not be indistinguishable from having
			// written nothing. That confusion is the whole point of the rule.
			// The one exception is the declining read, whose ruling is that
			// the two coincide, so we state that rather than leave it silent.
			if c.route != routeDrop && !absentOut.rejected && absentOut == nullOut {
				t.Errorf("a written null is indistinguishable from an absent attribute: %s (%s vs %s)",
					nullOut, nullSrc, absentSrc)
			}
			if c.route == routeDrop && !absentOut.rejected && absentOut != nullOut {
				t.Errorf("the declining read is documented to leave no trace, so it must match the "+
					"absent verdict:\n  null   %s\n  absent %s", nullOut, absentOut)
			}

			// Quoting is a spelling of a value, so wherever it applies the
			// verdict must be the key's own policy, never the null one.
			if quotedOut, quotedSrc := c.run(t, bodyQuoted); quotedSrc != "" {
				if !quotedOut.rejected && quotedOut == nullOut {
					t.Errorf("a quoted body collapsed into the null verdict: %s (%s)", quotedOut, quotedSrc)
				}
			}
		})
	}
}

// TestMatrix_ReservedKeyBodyPresenceIsNotVacuous fails when the corpus stops
// spanning the axes the rule distinguishes, so an implementation that ignored
// one of them cannot pass by never being asked.
func TestMatrix_ReservedKeyBodyPresenceIsNotVacuous(t *testing.T) {
	routes := map[malformedRoute]int{}
	levels := map[string]int{}
	dests := map[string]int{}
	keys := map[string]int{}
	quoted := 0
	for _, c := range presenceCells() {
		routes[c.route]++
		levels[c.level]++
		keys[c.key]++
		if c.quoted != "" {
			quoted++
		}
		switch c.key {
		case "size", "precision", "scale":
			dests["int"]++
		case "name", "namespace", "doc", "logicalType", "order":
			dests["string"]++
		case "aliases", "symbols":
			dests["[]string"]++
		case "items", "values", "fields":
			dests["schema"]++
		}
	}
	if routes[routeReject] < 8 || routes[routeProps] < 6 {
		t.Fatalf("the routing split is not exercised: reject=%d props=%d", routes[routeReject], routes[routeProps])
	}
	// The declining read is documented as exactly one key. More cells than
	// that would mean the exception had quietly become a second rule.
	dropKeys := map[string]bool{}
	for _, c := range presenceCells() {
		if c.route == routeDrop {
			dropKeys[c.key] = true
		}
	}
	if len(dropKeys) != 1 || !dropKeys["doc"] {
		t.Fatalf("the declining read is meant to be exactly one key (%q); got %v", "doc", dropKeys)
	}
	if routes[routeDrop] < 2 {
		t.Fatalf("the declining read must be exercised at both levels, got %d cells", routes[routeDrop])
	}
	if levels["type"] < 15 || levels["field"] < 5 {
		t.Fatalf("the level axis is not exercised: type=%d field=%d", levels["type"], levels["field"])
	}
	if quoted < 6 {
		t.Fatalf("the quoted-body class is barely exercised: %d cells", quoted)
	}
	// Every typed destination the parser decodes into must appear: the
	// hazard belongs to the destination's decode, not to the key.
	for _, d := range []string{"int", "string", "[]string", "schema"} {
		if dests[d] == 0 {
			t.Fatalf("no cell decodes into a %s destination; the hazard is per-destination", d)
		}
	}
	if len(keys) < 10 {
		t.Fatalf("the corpus covers only %d reserved keys", len(keys))
	}
}

// TestDifferentialFastavroNullBodyIsNotUsable records the reference
// calibration this posture rests on: fastavro accepts a null-bodied size or
// decimal scale at parse, then fails every write against the result. Its
// acceptance is not an acceptance the permissive lean can follow.
func TestDifferentialFastavroNullBodyIsNotUsable(t *testing.T) {
	o := startOracle(t)
	cases := []struct {
		name string
		// nullSchema carries the null body; twinSchema is the same schema
		// with a written value in its place. The twin runs the identical
		// value plumbing, so a write that fails for both would be a broken
		// probe rather than evidence about the null.
		nullSchema string
		twinSchema string
		value      json.RawMessage
		kind       string
	}{
		{
			name:       "fixed-null-size",
			nullSchema: `{"type":"fixed","name":"FNull","size":null}`,
			twinSchema: `{"type":"fixed","name":"FNull","size":0}`,
			value:      json.RawMessage(`""`), // base64 of zero bytes
			kind:       "fixed",
		},
		{
			name:       "decimal-null-scale",
			nullSchema: `{"type":"bytes","logicalType":"decimal","precision":4,"scale":null}`,
			twinSchema: `{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}`,
			value:      json.RawMessage(`"1.23"`),
			kind:       "decimal",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			twin := o.call(oracleJob{Op: "encode", Schema: json.RawMessage(c.twinSchema),
				Value: c.value, Kind: c.kind})
			if !twin.OK {
				t.Fatalf("fastavro could not write the written-value twin either (%s); the probe "+
					"proves nothing about the null body", twin.Err)
			}

			parsed := o.call(oracleJob{Op: "parsedump", Schema: json.RawMessage(c.nullSchema)})
			if !parsed.OK {
				t.Logf("fastavro now rejects %s at parse (%s), which agrees with this package "+
					"more closely than the recorded calibration", c.name, parsed.Err)
			} else if enc := o.call(oracleJob{Op: "encode", Schema: json.RawMessage(c.nullSchema),
				Value: c.value, Kind: c.kind}); enc.OK {
				t.Errorf("fastavro now WRITES against a null-bodied attribute (hex %q); its accept "+
					"has become a usable accept, which is new evidence for the permissive lean "+
					"this package declined", enc.Hex)
			}

			// We reject at parse, which is the difference that matters: the
			// caller learns before it holds a schema, not at the first write.
			if _, err := avro.Parse(c.nullSchema); err == nil {
				t.Errorf("twmb accepted %s at parse", c.name)
			}
			if _, err := avro.Parse(c.twinSchema); err != nil {
				t.Errorf("twmb rejected the written-value twin: %v", err)
			}
		})
	}
}

// ---------- null_branch_spelling_test.go ----------

// Avro spells a union's null branch two ways: the bare `"null"` primitive and
// the wrapped object `{"type":"null"}`. The two are the same type, with
// identical wire bytes and identical decoded values. Every decision made by
// matching a branch's written spelling must reach the same verdict for both.
// Otherwise semantically identical schemas take different code paths in the
// places that spelling feeds. Those places: which ser/deser arm is selected,
// the field metadata driving the omitzero and missing-key fills, where a
// field-level logicalType lifts, whether a field-level precision/scale pair is
// consumed, and the encode-error identity each wire surfaces. Wire bytes are
// identical by construction, so we assert the derived artifacts.

// wrapNullBranches rewrites every bare `"null"` union branch in a schema into
// the wrapped `{"type":"null"}` object. The rewrite is structural (decode,
// rewrite, re-encode) rather than textual, so a `"null"` appearing anywhere
// that is not a union branch is left alone. extra, when non-nil, is merged
// into each wrapped null object, driving the props / logicalType carriers
// through the same helper.
func wrapNullBranches(t *testing.T, schema string, extra map[string]any) string {
	t.Helper()
	var tree any
	if err := json.Unmarshal([]byte(schema), &tree); err != nil {
		t.Fatalf("wrapNullBranches: unmarshal %s: %v", schema, err)
	}
	var walk func(v any) any
	walk = func(v any) any {
		switch tv := v.(type) {
		case []any: // a union: rewrite bare null branches
			out := make([]any, len(tv))
			for i, br := range tv {
				if s, ok := br.(string); ok && s == "null" {
					m := map[string]any{"type": "null"}
					for k, val := range extra {
						m[k] = val
					}
					out[i] = m
					continue
				}
				out[i] = walk(br)
			}
			return out
		case map[string]any:
			out := make(map[string]any, len(tv))
			for k, val := range tv {
				out[k] = walk(val)
			}
			return out
		}
		return v
	}
	b, err := json.Marshal(walk(tree))
	if err != nil {
		t.Fatalf("wrapNullBranches: marshal: %v", err)
	}
	return string(b)
}

// nullSpellings are the spellings of a union's null branch that must all be
// treated as a null branch. Props and a logicalType are inert metadata on a
// null. There is no null logical type in the spec, and neither key changes the
// branch's type or its wire form. So a carrier-bearing wrapped null is still a
// null branch.
func nullSpellings() []struct {
	label string
	extra map[string]any
} {
	return []struct {
		label string
		extra map[string]any
	}{
		{"bare", nil}, // extra==nil, and the caller leaves it as written
		{"wrapped", map[string]any{}},
		{"wrapped+props", map[string]any{"mine": "keepme"}},
		{"wrapped+logicalType", map[string]any{"logicalType": "nope"}},
		{"wrapped+nonstring-logicalType", map[string]any{"logicalType": float64(123)}},
	}
}

// spell returns schema with its null branches in the named spelling.
func spell(t *testing.T, schema, label string, extra map[string]any) string {
	t.Helper()
	if label == "bare" {
		return schema
	}
	return wrapNullBranches(t, schema, extra)
}

type omitRec struct {
	A string `avro:"a,omitzero"`
}

// TestMatrix_OmitzeroNullBranchSpellingAgnostic pins the wire bytes and the
// decoded nullness, not merely that the encode succeeded. Under the wrapped
// spelling the field previously encoded the value branch (an empty string),
// which is indistinguishable on the wire from an explicit "".
//
// doc.go, "Struct tags": "a zero value encodes the field's default, or null
// for a nullable field that has no default". The documented single
// difference from map fill is precisely this [T, "null"] shape, where
// "omitzero encodes null where map fill instead errors on the missing key".
func TestMatrix_OmitzeroNullBranchSpellingAgnostic(t *testing.T) {
	for _, branches := range []string{`["string","null"]`, `["null","string"]`} {
		base := fmt.Sprintf(`{"type":"record","name":"R","fields":[{"name":"a","type":%s}]}`, branches)
		var wantWire []byte
		for _, sp := range nullSpellings() {
			schema := spell(t, base, sp.label, sp.extra)
			s, err := avro.Parse(schema)
			if err != nil {
				t.Fatalf("%s/%s: parse %s: %v", branches, sp.label, schema, err)
			}
			wire, err := s.Encode(omitRec{})
			if err != nil {
				t.Fatalf("%s/%s: omitzero encode: %v (schema %s)", branches, sp.label, err, schema)
			}
			var back map[string]any
			if _, err := s.Decode(wire, &back); err != nil {
				t.Fatalf("%s/%s: decode: %v", branches, sp.label, err)
			}
			if back["a"] != nil {
				t.Errorf("%s/%s: omitzero on a zero-valued nullable field encoded %#v (wire %v); a zero value with no default must encode NULL",
					branches, sp.label, back["a"], wire)
			}
			// The null branch must stay distinguishable from an explicit
			// empty string, or nullness is unrecoverable by the reader.
			explicit, err := s.Encode(map[string]any{"a": ""})
			if err != nil {
				t.Fatalf("%s/%s: explicit empty-string encode: %v", branches, sp.label, err)
			}
			if string(wire) == string(explicit) {
				t.Errorf("%s/%s: omitzero wire %v equals the explicit empty-string wire; the null branch is unreachable via omitzero",
					branches, sp.label, wire)
			}
			if sp.label == "bare" {
				wantWire = wire
				continue
			}
			if string(wire) != string(wantWire) {
				t.Errorf("%s/%s: omitzero wire %v != bare spelling's %v; the two schemas are the same Avro type",
					branches, sp.label, wire, wantWire)
			}
		}
	}
}

// TestMatrix_FieldLogicalLiftNullBranchSpellingAgnostic: the field-level
// logicalType lifts onto the first non-null branch. A wrapped null branch is
// still a null branch, so it must be skipped exactly like the bare one.
// Otherwise the annotation lands on null and the intended branch never gets
// it, so a time.Time no longer encodes at all.
func TestMatrix_FieldLogicalLiftNullBranchSpellingAgnostic(t *testing.T) {
	ts := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, branches := range []string{`["null","long"]`, `["long","null"]`} {
		base := fmt.Sprintf(
			`{"type":"record","name":"R","fields":[{"name":"ts","type":%s,"logicalType":"timestamp-millis"}]}`, branches)
		var wantWire []byte
		for _, sp := range nullSpellings() {
			schema := spell(t, base, sp.label, sp.extra)
			s, err := avro.Parse(schema)
			if err != nil {
				t.Fatalf("%s/%s: parse: %v", branches, sp.label, err)
			}
			wire, err := s.Encode(map[string]any{"ts": ts})
			if err != nil {
				t.Fatalf("%s/%s: encoding time.Time into the lifted field failed: %v (schema %s)",
					branches, sp.label, err, schema)
			}
			var back map[string]any
			if _, err := s.Decode(wire, &back); err != nil {
				t.Fatalf("%s/%s: decode: %v", branches, sp.label, err)
			}
			got, ok := back["ts"].(time.Time)
			if !ok {
				t.Fatalf("%s/%s: decoded %T (%v), want time.Time — the lift did not reach the non-null branch",
					branches, sp.label, back["ts"], back["ts"])
			}
			if !got.Equal(ts) {
				t.Errorf("%s/%s: round-tripped %v, want %v", branches, sp.label, got, ts)
			}
			if sp.label == "bare" {
				wantWire = wire
				continue
			}
			if string(wire) != string(wantWire) {
				t.Errorf("%s/%s: wire %v != bare spelling's %v", branches, sp.label, wire, wantWire)
			}
		}
	}
}

// TestMatrix_FieldDecimalLiftNullBranchSpellingAgnostic is the
// precision/scale twin: the same first-non-null-branch scan decides whether
// the decimal lift consumes the field-level pair.
func TestMatrix_FieldDecimalLiftNullBranchSpellingAgnostic(t *testing.T) {
	rat := big.NewRat(12345, 100)
	for _, branches := range []string{`["null","bytes"]`, `["bytes","null"]`} {
		base := fmt.Sprintf(
			`{"type":"record","name":"R","fields":[{"name":"d","type":%s,"logicalType":"decimal","precision":10,"scale":2}]}`,
			branches)
		var wantWire []byte
		for _, sp := range nullSpellings() {
			schema := spell(t, base, sp.label, sp.extra)
			s, err := avro.Parse(schema)
			if err != nil {
				t.Fatalf("%s/%s: parse: %v", branches, sp.label, err)
			}
			wire, err := s.Encode(map[string]any{"d": rat})
			if err != nil {
				t.Fatalf("%s/%s: encoding *big.Rat into the lifted decimal field failed: %v (schema %s)",
					branches, sp.label, err, schema)
			}
			if sp.label == "bare" {
				wantWire = wire
				continue
			}
			if string(wire) != string(wantWire) {
				t.Errorf("%s/%s: wire %v != bare spelling's %v", branches, sp.label, wire, wantWire)
			}
		}
	}
}

type noBranchValue struct{ X int }

// encodeErrIdentity returns what a caller can see of err: its type, the
// SemanticError's AvroType, and its text.
func encodeErrIdentity(err error) string {
	if err == nil {
		return "nil"
	}
	var se *avro.SemanticError
	if errors.As(err, &se) {
		return fmt.Sprintf("SemanticError{AvroType:%q}: %v", se.AvroType, err)
	}
	return "plain: " + err.Error()
}

// TestMatrix_UnionNoMatchIdentityNullBranchSpellingAgnostic: the union
// no-match error identity is arity-split. A 2-branch null union surfaces the
// value branch's own error, every other shape wraps in the union's
// *SemanticError. The binary and JSON encoders must reach the same verdict.
// The split must not depend on how the null branch is spelled.
func TestMatrix_UnionNoMatchIdentityNullBranchSpellingAgnostic(t *testing.T) {
	bases := []string{
		`["null","string"]`,
		`["string","null"]`,
		`["null","string","int"]`, // 3-branch: wraps in the union's error
	}
	for _, base := range bases {
		var wantID string
		for _, sp := range nullSpellings() {
			schema := spell(t, base, sp.label, sp.extra)
			s, err := avro.Parse(schema)
			if err != nil {
				t.Fatalf("%s/%s: parse: %v", base, sp.label, err)
			}
			v := noBranchValue{X: 1} // matches no branch on either wire
			_, binErr := s.Encode(v)
			_, jsonErr := s.EncodeJSON(v)
			binID, jsonID := encodeErrIdentity(binErr), encodeErrIdentity(jsonErr)
			if binID == "nil" || jsonID == "nil" {
				t.Fatalf("%s/%s: expected a no-match error on both wires, got binary=%v json=%v",
					base, sp.label, binErr, jsonErr)
			}
			if binID != jsonID {
				t.Errorf("%s/%s: encode-error identity differs by WIRE:\n  binary: %s (%v)\n  json:   %s (%v)",
					base, sp.label, binID, binErr, jsonID, jsonErr)
			}
			if sp.label == "bare" {
				wantID = binID
				continue
			}
			if binID != wantID {
				t.Errorf("%s/%s: encode-error identity %s differs from the bare spelling's %s",
					base, sp.label, binID, wantID)
			}
		}
	}
}

// TestMatrix_MissingKeyFillNullBranchSpellingAgnostic: two behaviors must both
// be spelling-agnostic. One is the implicit null default for the canonical
// ["null", T] nullable pattern; the other is the loud missing-key error for
// [T, "null"].
func TestMatrix_MissingKeyFillNullBranchSpellingAgnostic(t *testing.T) {
	for _, branches := range []string{`["null","string"]`, `["string","null"]`} {
		base := fmt.Sprintf(`{"type":"record","name":"R","fields":[{"name":"a","type":%s}]}`, branches)
		var wantErr bool
		var wantWire []byte
		for _, sp := range nullSpellings() {
			s, err := avro.Parse(spell(t, base, sp.label, sp.extra))
			if err != nil {
				t.Fatalf("%s/%s: parse: %v", branches, sp.label, err)
			}
			wire, encErr := s.Encode(map[string]any{})
			if sp.label == "bare" {
				wantErr, wantWire = encErr != nil, wire
				continue
			}
			if (encErr != nil) != wantErr {
				t.Errorf("%s/%s: missing-key encode err=%v but the bare spelling's err-ness was %v",
					branches, sp.label, encErr, wantErr)
				continue
			}
			if encErr == nil && string(wire) != string(wantWire) {
				t.Errorf("%s/%s: missing-key fill wire %v != bare spelling's %v",
					branches, sp.label, wire, wantWire)
			}
		}
	}
}

// respellNulls is wrapNullBranches plus a "did anything change" verdict,
// derived by re-normalizing the input through the same marshal round trip.
// Key ordering then cannot masquerade as a change.
func respellNulls(t *testing.T, schema string, extra map[string]any) (string, bool) {
	t.Helper()
	normalized := wrapNullBranches(t, schema, nil /* rewrite nothing */)
	respelled := wrapNullBranches(t, schema, extra)
	return respelled, respelled != normalized
}

// TestMatrix_NullBranchSpellingParity is the class net for the bare-vs-wrapped
// null spelling axis. We cross that axis into the existing combinatorial
// tables rather than forking them. On every union-bearing cell the spellings
// must agree on every derived artifact: the selected ser/deser arm, the field
// metadata, the JSON form, the canonical form and fingerprint, and the
// encode-error identity. Wire bytes are identical by construction, which is
// exactly why the derived artifacts are what a spelling-sensitive predicate
// corrupts. Non-vacuity: reverting isNullBranch to `s.primitive == "null"`
// reddens this test.
func TestMatrix_NullBranchSpellingParity(t *testing.T) {
	u := &uniq{}
	var cells, checks int
	for _, fr := range matFrags() {
		for _, cx := range matCtxs() {
			if cx.skip != nil && cx.skip(fr.kind) {
				continue
			}
			bare := cx.schema(fr.schema(u), fr.kind, u)
			baseSchema, err := avro.Parse(bare)
			if err != nil {
				continue // contexts calibrate their own acceptance elsewhere
			}
			// Reference artifacts from the bare spelling.
			baseCanon := string(baseSchema.Canonical())
			baseFP := baseSchema.Fingerprint(avro.NewRabin())

			for _, sp := range nullSpellings() {
				if sp.label == "bare" {
					continue
				}
				respelled, changed := respellNulls(t, bare, sp.extra)
				if !changed {
					continue // no null branch in this cell
				}
				alt, err := avro.Parse(respelled)
				if err != nil {
					t.Errorf("%s/%s/%s: bare spelling parses but the wrapped one does not: %v\n  bare:    %s\n  wrapped: %s",
						fr.label, cx.label, sp.label, err, bare, respelled)
					continue
				}
				cells++

				// Canonical form and fingerprint collapse the wrapped form,
				// so both must be spelling-independent.
				if got := string(alt.Canonical()); got != baseCanon {
					t.Errorf("%s/%s/%s: canonical %s != bare's %s", fr.label, cx.label, sp.label, got, baseCanon)
				}
				if got := alt.Fingerprint(avro.NewRabin()); string(got) != string(baseFP) {
					t.Errorf("%s/%s/%s: fingerprint differs from the bare spelling", fr.label, cx.label, sp.label)
				}

				for _, val := range fr.values {
					wv := cx.wrap(val)
					baseWire, baseErr := baseSchema.Encode(wv)
					altWire, altErr := alt.Encode(wv)
					if (baseErr == nil) != (altErr == nil) {
						t.Errorf("%s/%s/%s: binary encode verdict differs: bare=%v wrapped=%v",
							fr.label, cx.label, sp.label, baseErr, altErr)
						continue
					}
					if baseErr != nil {
						if a, b := encodeErrIdentity(baseErr), encodeErrIdentity(altErr); a != b {
							t.Errorf("%s/%s/%s: binary encode-error identity %s != bare's %s",
								fr.label, cx.label, sp.label, b, a)
						}
						if a, j := encodeErrIdentity(baseErr), encodeErrIdentity(mustErr(alt.EncodeJSON(wv))); a != j {
							t.Errorf("%s/%s/%s: JSON encode-error identity %s != binary's %s",
								fr.label, cx.label, sp.label, j, a)
						}
						continue
					}
					if string(altWire) != string(baseWire) {
						t.Errorf("%s/%s/%s value %#v: wire %v != bare's %v",
							fr.label, cx.label, sp.label, wv, altWire, baseWire)
					}
					// Decoded value parity through the wrapped schema.
					var baseGot, altGot any
					if _, err := baseSchema.Decode(baseWire, &baseGot); err != nil {
						t.Fatalf("%s/%s: bare decode: %v", fr.label, cx.label, err)
					}
					if _, err := alt.Decode(altWire, &altGot); err != nil {
						t.Errorf("%s/%s/%s: wrapped decode: %v", fr.label, cx.label, sp.label, err)
						continue
					}
					if !matEqual(baseGot, altGot) {
						t.Errorf("%s/%s/%s value %#v: decoded %#v != bare's %#v",
							fr.label, cx.label, sp.label, wv, altGot, baseGot)
					}
					// JSON form parity.
					baseJSON, baseJErr := baseSchema.EncodeJSON(wv)
					altJSON, altJErr := alt.EncodeJSON(wv)
					if (baseJErr == nil) != (altJErr == nil) {
						t.Errorf("%s/%s/%s: JSON encode verdict differs: bare=%v wrapped=%v",
							fr.label, cx.label, sp.label, baseJErr, altJErr)
					} else if baseJErr == nil && string(altJSON) != string(baseJSON) {
						t.Errorf("%s/%s/%s value %#v: JSON %s != bare's %s",
							fr.label, cx.label, sp.label, wv, altJSON, baseJSON)
					}
					checks++
				}

				// A value no branch accepts: the encode-error identity must
				// agree across wires and across spellings.
				bBin := encodeErrIdentity(mustErr(baseSchema.Encode(cx.wrap(noBranchValue{X: 1}))))
				aBin := encodeErrIdentity(mustErr(alt.Encode(cx.wrap(noBranchValue{X: 1}))))
				bJSON := encodeErrIdentity(mustErr(baseSchema.EncodeJSON(cx.wrap(noBranchValue{X: 1}))))
				aJSON := encodeErrIdentity(mustErr(alt.EncodeJSON(cx.wrap(noBranchValue{X: 1}))))
				if aBin != bBin {
					t.Errorf("%s/%s/%s: binary no-match identity %s != bare's %s", fr.label, cx.label, sp.label, aBin, bBin)
				}
				if aJSON != bJSON {
					t.Errorf("%s/%s/%s: JSON no-match identity %s != bare's %s", fr.label, cx.label, sp.label, aJSON, bJSON)
				}
				if aBin != aJSON {
					t.Errorf("%s/%s/%s: no-match identity differs by WIRE: binary=%s json=%s", fr.label, cx.label, sp.label, aBin, aJSON)
				}
			}
		}
	}
	if cells == 0 || checks == 0 {
		t.Fatalf("vacuous net: %d respelled cells, %d value checks — the spelling axis must actually fire", cells, checks)
	}
	t.Logf("null-branch spelling parity: %d respelled cells, %d value checks", cells, checks)
}

// mustErr discards an encode's byte result, keeping only the error, so the
// identity comparisons above read cleanly.
func mustErr(_ []byte, err error) error { return err }

// ---------- namespace_validation_test.go ----------

// ---------- empty_name_component_test.go ----------

// ---------------------------------------------------------------------------
// The empty string is a legal name component.
//
// [avro.WithLaxNames] takes a caller-supplied validator called per name
// component. One that accepts "" makes the empty string a legal record name,
// field name, namespace component, enum symbol, or alias. We rely on that being
// carriable: our own internal re-parses of library-produced schema text use an
// accept-everything validator. That is precisely so a name the caller's
// validator accepted cannot be rejected later.
//
// So "" is a value like any other, and that forbids a common shortcut: using
// a name string's zero value as an absence sentinel. A guard written as
// `claimedName[i] != ""` cannot tell "no one claimed slot i" from "the field
// named "" claimed slot i", so it silently skips its own check. Presence and
// identity have to be separate variables.
//
// Our nets put "" in every name-shaped position and hold us to invariants
// needing no reference implementation:
//
//   - CheckCompatibility and Resolve must agree. They are two independent
//     implementations of the same rules, so they are each other's oracle.
//     Resolve calls CheckCompatibility first, so the only reachable
//     disagreement is "CheckCompatibility accepts, Resolve rejects". There a
//     caller using it as an admission gate is told a pair is fine and then
//     fails at Resolve.
//   - A schema's own String() must re-parse, and Root().Schema() must rebuild,
//     to the same canonical form and fingerprint.
//
// Every schema here needs the lax validator to parse at all, which is exactly
// the axis the ordinary compatibility corpora hold constant.
// ---------------------------------------------------------------------------

var laxAny = avro.WithLaxNames(func(string) error { return nil })

func fingerprintOf(t *testing.T, s *avro.Schema) []byte {
	t.Helper()
	return s.Fingerprint(crc64.New(crc64.MakeTable(crc64.ECMA)))
}

// emptyNamePositions places "" in one name-shaped position each.
func emptyNamePositions() []struct{ name, schema string } {
	return []struct{ name, schema string }{
		{"record name", `{"type":"record","name":"","fields":[{"name":"f","type":"int"}]}`},
		{"field name", `{"type":"record","name":"R","fields":[{"name":"","type":"int"}]}`},
		{"enum name", `{"type":"enum","name":"","symbols":["A"]}`},
		{"fixed name", `{"type":"fixed","name":"","size":4}`},
		{"namespace component", `{"type":"record","name":"R","namespace":"a..b","fields":[{"name":"f","type":"int"}]}`},
		{"trailing dot fullname", `{"type":"record","name":"a.","fields":[{"name":"f","type":"int"}]}`},
		{"nested empty-named record", `{"type":"record","name":"Outer","fields":[{"name":"f","type":{"type":"record","name":"","fields":[{"name":"g","type":"int"}]}}]}`},
		{"enum symbol", `{"type":"enum","name":"E","symbols":[""]}`},
		{"field alias", `{"type":"record","name":"R","fields":[{"name":"f","type":"int","aliases":[""]}]}`},
		{"type alias", `{"type":"record","name":"R","aliases":[""],"fields":[{"name":"f","type":"int"}]}`},
		{"empty name and empty namespace", `{"type":"record","name":"","namespace":"","fields":[{"name":"f","type":"int"}]}`},
		{"empty-named record inside a union", `["null",{"type":"record","name":"","fields":[{"name":"f","type":"int"}]}]`},
		{"empty-named field inside a union branch", `["null",{"type":"record","name":"R","fields":[{"name":"","type":"int"}]}]`},
	}
}

// TestMatrix_EmptyNameComponentSelfConsistency holds each position to the two
// self-consistency invariants. The emitted text and the rebuilt metadata tree
// are the schema's own claims about itself, so both must reproduce it.
func TestMatrix_EmptyNameComponentSelfConsistency(t *testing.T) {
	for _, p := range emptyNamePositions() {
		t.Run(p.name, func(t *testing.T) {
			s, err := avro.Parse(p.schema, laxAny)
			if err != nil {
				t.Fatalf("a permissive validator must accept this name: %v", err)
			}
			text, canon, finger := s.String(), s.Canonical(), fingerprintOf(t, s)

			re, err := avro.Parse(text, laxAny)
			if err != nil {
				t.Fatalf("String() emitted text that does not re-parse: %v\n  emitted %s", err, text)
			}
			if !bytes.Equal(re.Canonical(), canon) {
				t.Errorf("canonical form drifts across the String() round trip:\n  before %s\n  after  %s", canon, re.Canonical())
			}
			if !bytes.Equal(fingerprintOf(t, re), finger) {
				t.Errorf("fingerprint drifts across the String() round trip (emitted %s)", text)
			}

			// SchemaNode.Schema documents that the options the original parse
			// used must be supplied again, so the validator is passed here too.
			root := s.Root()
			rb, err := root.Schema(laxAny)
			if err != nil {
				t.Fatalf("Root().Schema() cannot rebuild the tree it produced: %v", err)
			}
			if !bytes.Equal(rb.Canonical(), canon) {
				t.Errorf("canonical form drifts across the metadata rebuild:\n  before %s\n  after  %s", canon, rb.Canonical())
			}
			if !bytes.Equal(fingerprintOf(t, rb), finger) {
				t.Errorf("fingerprint drifts across the metadata rebuild")
			}
		})
	}
}

// TestMatrix_EmptyNameComponentCompatResolveAgree crosses every position with
// the evolution shapes, asserting the cross-path agreement. The corpora that
// already assert this agreement all parse with the default validator, so no
// cell of theirs can carry an empty name component.
func TestMatrix_EmptyNameComponentCompatResolveAgree(t *testing.T) {
	var cells int
	for _, p := range emptyNamePositions() {
		s, err := avro.Parse(p.schema, laxAny)
		if err != nil {
			t.Fatalf("%s: %v", p.name, err)
		}
		for _, pair := range []struct {
			name           string
			writer, reader *avro.Schema
		}{
			{"identity", s, s},
		} {
			cells++
			compatErr := avro.CheckCompatibility(pair.writer, pair.reader)
			_, resolveErr := avro.Resolve(pair.writer, pair.reader)
			if (compatErr == nil) != (resolveErr == nil) {
				t.Errorf("%s/%s: CheckCompatibility and Resolve disagree\n  CheckCompatibility: %v\n  Resolve:            %v",
					p.name, pair.name, compatErr, resolveErr)
			}
			if compatErr != nil {
				t.Errorf("%s/%s: a schema is not compatible with itself: %v", p.name, pair.name, compatErr)
			}
		}
	}
	t.Logf("cells: %d", cells)
}

// TestMatrix_NamelessKindObjectIgnoresStrayKeys crosses a nameless object
// whose "type" is a complex kind over the keys its kind does not bind, with
// and without the kind's own key, under the default validator and one that
// accepts the empty name, with and without a type named after the kind in
// scope. The object declares its kind whatever else it carries, as the spec,
// Java, and fastavro read it, so a stray key is inert: the object and its
// stray-free twin must parse to the same verdict and the same canonical form.
// A type named after the kind must never turn the object into a reference to
// that type.
func TestMatrix_NamelessKindObjectIgnoresStrayKeys(t *testing.T) {
	own := map[string]string{
		"record": `"fields":[]`, "error": `"fields":[]`, "enum": `"symbols":[]`,
		"fixed": `"size":0`, "array": `"items":"int"`, "map": `"values":"int"`,
	}
	strays := []struct{ key, body string }{
		{"fields", `[{"name":"x","type":"int"}]`}, {"symbols", `["S"]`}, {"size", `4`},
		{"items", `"long"`}, {"values", `"long"`},
	}
	var cells, accepted, refused int
	for _, kind := range []string{"record", "error", "enum", "fixed", "array", "map"} {
		named := fmt.Sprintf(`{"name":"a","type":{"type":"fixed","name":%q,"size":2}},`, kind)
		if kind == "fixed" {
			named = `{"name":"a","type":{"type":"enum","name":"fixed","symbols":["A"]}},`
		}
		for _, scope := range []string{"", named} {
			for _, withOwn := range []bool{false, true} {
				twin := fmt.Sprintf(`{"type":%q`, kind)
				if withOwn {
					twin += "," + own[kind]
				}
				for _, st := range strays {
					if strings.HasPrefix(own[kind], `"`+st.key+`"`) {
						continue
					}
					obj := twin + fmt.Sprintf(`,%q:%s}`, st.key, st.body)
					wrap := func(b string) string {
						return `{"type":"record","name":"R","fields":[` + scope + `{"name":"b","type":` + b + `}]}`
					}
					for _, opt := range []struct {
						name string
						opts []avro.SchemaOpt
					}{{"strict", nil}, {"lax", []avro.SchemaOpt{laxAny}}} {
						cells++
						name := fmt.Sprintf("%s/scope=%v/own=%v/%s/%s", kind, scope != "", withOwn, st.key, opt.name)
						s, err := avro.Parse(wrap(obj), opt.opts...)
						tw, twErr := avro.Parse(wrap(twin+"}"), opt.opts...)
						if (err == nil) != (twErr == nil) {
							t.Errorf("%s: the stray key changed the verdict\n  with:    %v\n  without: %v", name, err, twErr)
							continue
						}
						if err != nil {
							refused++
							continue
						}
						accepted++
						if !bytes.Equal(s.Canonical(), tw.Canonical()) {
							t.Errorf("%s: the stray key changed the schema\n  with:    %s\n  without: %s", name, s.Canonical(), tw.Canonical())
						}
						if scope != "" && strings.Contains(string(tw.Canonical()), fmt.Sprintf(`{"name":"b","type":%q}`, kind)) {
							t.Errorf("%s: the nameless object became a reference to the type named %q: %s", name, kind, tw.Canonical())
						}
					}
				}
			}
		}
	}
	// The net must see both verdicts, or its axes collapsed: the default
	// validator refuses every nameless named kind, and the lax one accepts
	// them.
	if accepted < 40 || refused < 40 {
		t.Fatalf("the net collapsed: %d cells, %d accepted, %d refused", cells, accepted, refused)
	}
}

// TestMatrix_KindNamedTypeReferences takes every kindNamedCell, a type named
// after a complex kind or "union" and referenced by its bare name, and holds
// the reference to Root().Schema(), to a field type extracted from Root() and
// converted on its own, and to ExpandReferences. A recursive cell also
// extracts the type's reference to itself. The type named "union" is also
// referenced wrapped, alone or with a doc or a custom property, since no
// object declares a union. fastavro rejects a wrapped reference, so the
// acceptance cells leave these spellings out. The oracle is the same cell
// with the type renamed, so that no kind name is involved, and the rebuilt
// schema must also keep the parsed canonical form and fingerprint.
func TestMatrix_KindNamedTypeReferences(t *testing.T) {
	cells := kindNamedCells()
	for _, c := range kindNamedCells() {
		if c.kind != "union" {
			continue
		}
		for _, wrapped := range []string{`{"type":"%s"}`, `{"type":"%s","doc":"x"}`, `{"type":"%s","foo":"bar"}`} {
			w := c
			w.use = strings.Replace(c.use, `"%s"`, wrapped, 1)
			cells = append(cells, w)
		}
	}
	for _, c := range cells {
		twinName := "Z" + c.kind
		// back renames the twin's type in its text, so the two texts compare.
		back := func(s string) string { return strings.ReplaceAll(s, twinName, c.kind) }
		name := fmt.Sprintf("%s/ns=%q/recursive=%v/%s", c.kind, c.ns, c.recursive, fmt.Sprintf(c.use, "T"))
		s, tw := avro.MustParse(c.schema(c.kind)), avro.MustParse(c.schema(twinName))
		surfaces := map[string]func(root *avro.SchemaNode) (*avro.Schema, error){
			"rebuild": func(root *avro.SchemaNode) (*avro.Schema, error) { return root.Schema() },
			"extract": func(root *avro.SchemaNode) (*avro.Schema, error) { return (&root.Fields[1].Type).Schema() },
			"expand": func(root *avro.SchemaNode) (*avro.Schema, error) {
				return root.ExpandReferences().Fields[1].Type.Schema()
			},
		}
		// A hand-built reference beside a stamped one binds the type the stamp
		// brings, and SchemaFor declares a record named after the kind inside a
		// namespace, beside the null-namespace type of that name.
		surfaces["stamp beside a hand-built reference"] = func(root *avro.SchemaNode) (*avro.Schema, error) {
			def := root.Fields[0].Type
			name := def.Name
			if def.Namespace != "" {
				name = def.Namespace + "." + name
			}
			return (&avro.SchemaNode{Type: "record", Name: "H", Fields: []avro.SchemaField{{Name: "s", Type: root.Fields[1].Type}, {Name: "h", Type: avro.SchemaNode{Type: name}}}}).Schema()
		}
		surfaces["SchemaFor in a namespace"] = func(root *avro.SchemaNode) (*avro.Schema, error) {
			return avro.SchemaFor[cycleNetHolder](avro.WithNamespace("x"), avro.WithName(c.kind), avro.CustomType{GoType: reflect.TypeFor[cycleNetValue](), Schema: root})
		}
		if c.recursive {
			surfaces["extract self-reference"] = func(root *avro.SchemaNode) (*avro.Schema, error) {
				return (&root.Fields[0].Type.Fields[0].Type).Schema()
			}
		}
		for label, surface := range surfaces {
			got, err := surface(s.Root())
			if err != nil {
				t.Errorf("%s: %s: %v", name, label, err)
				continue
			}
			want, err := surface(tw.Root())
			if err != nil {
				t.Fatalf("%s: %s of the renamed twin: %v", name, label, err)
			}
			if g, w := got.String(), back(want.String()); g != w {
				t.Errorf("%s: %s gave a different schema than the renamed twin:\n  got  %s\n  want %s", name, label, g, w)
			}
			if label == "rebuild" && (!bytes.Equal(got.Canonical(), s.Canonical()) || !bytes.Equal(got.Fingerprint(avro.NewRabin()), s.Fingerprint(avro.NewRabin()))) {
				t.Errorf("%s: rebuild changed the canonical form:\n  got  %s\n  want %s", name, got.Canonical(), s.Canonical())
			}
		}
	}

	// A node extracted from Root() converts in the null namespace. A field
	// type that is not a named record can hold both a definition and a
	// reference to it by short name, which then binds nothing in a namespaced
	// parent, or binds a decoy: a type with the same short name in the null
	// namespace. The decoy sits in "other" for a parent in the null namespace,
	// where the short name binds the definition either way. The extracted node,
	// converted and expanded, must keep the schema it has inside its parent, as
	// Java and fastavro keep it. We cut that schema out of the parent's
	// canonical form, since a renamed twin is an ordinary name in the same
	// position. "Z" is that ordinary name. Where the definition is outside the
	// field, the oracle is the field with the definition written at the
	// reference. The reference sits in a map where the type is named "array",
	// since a union cannot hold both a type named "array" and an array.
	field := func(s *avro.Schema, name string) *avro.Schema {
		var parent struct {
			Fields []struct{ Type json.RawMessage }
		}
		if err := json.Unmarshal(s.Canonical(), &parent); err != nil || len(parent.Fields) == 0 {
			t.Fatalf("%s: cannot read the field out of the parent's canonical form: %v", name, err)
		}
		return avro.MustParse(string(parent.Fields[len(parent.Fields)-1].Type))
	}
	for _, kind := range []string{"record", "error", "enum", "fixed", "array", "map", "union", "Z"} {
		refTo := func(items string) string {
			if kind == "array" {
				return `{"type":"map","values":` + items + `}`
			}
			return `{"type":"array","items":` + items + `}`
		}
		ref := refTo(fmt.Sprintf("%q", kind))
		for _, ns := range []string{"", "ns"} {
			nsAttr, decoyNS := "", "other"
			if ns != "" {
				nsAttr, decoyNS = fmt.Sprintf(`"namespace":%q,`, ns), ""
			}
			decoy := fmt.Sprintf(`{"type":"fixed","name":%q,"namespace":%q,"size":3}`, kind, decoyNS)
			for _, recursive := range []bool{false, true} {
				def := kindNamedCell{kind: kind, ns: ns, recursive: recursive}.def(kind)
				for _, place := range []string{"alone", "decoy", "decoy, definition outside"} {
					for _, holder := range []string{`[%s]`, `{"type":"array","items":[%s]}`, `{"type":"map","values":[%s]}`} {
						record := func(fields string) *avro.Schema {
							return avro.MustParse(fmt.Sprintf(`{"type":"record","name":"R",%s"fields":[%s]}`, nsAttr, fields))
						}
						var s, want *avro.Schema
						name := fmt.Sprintf("contained %s/ns=%q/recursive=%v/%s/%s", kind, ns, recursive, place, fmt.Sprintf(holder, `"null",DEF,`+ref))
						switch place {
						case "alone":
							s = record(`{"name":"f","type":` + fmt.Sprintf(holder, `"null",`+def+`,`+ref) + `}`)
							want = field(s, name)
						case "decoy":
							s = record(`{"name":"f","type":` + fmt.Sprintf(holder, `"null",`+decoy+`,`+def+`,`+ref) + `}`)
							want = field(s, name)
						default:
							s = record(`{"name":"a","type":` + def + `},{"name":"f","type":` + fmt.Sprintf(holder, `"null",`+decoy+`,`+ref) + `}`)
							want = field(record(`{"name":"f","type":`+fmt.Sprintf(holder, `"null",`+decoy+`,`+refTo(def))+`}`), name)
						}
						last := len(s.Root().Fields) - 1
						surfaces := map[string]func() (*avro.Schema, error){
							"extract": func() (*avro.Schema, error) { return (&s.Root().Fields[last].Type).Schema() },
							"expand":  func() (*avro.Schema, error) { return (&s.Root().Fields[last].Type).ExpandReferences().Schema() },
						}
						for label, surface := range surfaces {
							got, err := surface()
							if err != nil {
								t.Errorf("%s: %s: %v", name, label, err)
								continue
							}
							if !bytes.Equal(got.Canonical(), want.Canonical()) || !bytes.Equal(got.Fingerprint(avro.NewRabin()), want.Fingerprint(avro.NewRabin())) {
								t.Errorf("%s: %s gave a different schema than the field inside its parent:\n  got  %s\n  want %s", name, label, got.Canonical(), want.Canonical())
							}
						}
					}
				}
			}
		}
	}
}

// TestMatrix_EmptyFieldNameAliasClaimAgreement is the shape that a name-valued
// absence sentinel hides. Two writer fields resolve to one reader slot, one
// by the reader field's name and one by its alias, which both the resolver and
// the compatibility check must refuse. We cross the reader field's name with
// the empty string, and the declaration order of the two writer fields. That
// is what separates a real presence flag from a sentinel. With the sentinel,
// the collision is detected only when the ""-named writer field comes second,
// because by then some other name has overwritten the slot.
func TestMatrix_EmptyFieldNameAliasClaimAgreement(t *testing.T) {
	var cells int
	for _, readerName := range []string{"", "a"} {
		for _, aliasName := range []string{"b", ""} {
			if readerName == aliasName {
				continue // a field name colliding with its own alias is rejected at parse
			}
			reader := fmt.Sprintf(`{"type":"record","name":"R","fields":[{"name":%q,"type":"int","aliases":[%q]}]}`,
				readerName, aliasName)
			r, err := avro.Parse(reader, laxAny)
			if err != nil {
				t.Fatalf("reader %s: %v", reader, err)
			}
			for _, order := range []struct {
				name  string
				first string
				last  string
			}{
				{"name-then-alias", readerName, aliasName},
				{"alias-then-name", aliasName, readerName},
			} {
				cells++
				writer := fmt.Sprintf(`{"type":"record","name":"R","fields":[{"name":%q,"type":"int"},{"name":%q,"type":"int"}]}`,
					order.first, order.last)
				w, err := avro.Parse(writer, laxAny)
				if err != nil {
					t.Fatalf("writer %s: %v", writer, err)
				}
				compatErr := avro.CheckCompatibility(w, r)
				_, resolveErr := avro.Resolve(w, r)
				where := fmt.Sprintf("reader field %q alias %q / writer %s", readerName, aliasName, order.name)
				if (compatErr == nil) != (resolveErr == nil) {
					t.Errorf("%s: CheckCompatibility and Resolve disagree\n  CheckCompatibility: %v\n  Resolve:            %v",
						where, compatErr, resolveErr)
				}
				if compatErr == nil {
					t.Errorf("%s: two writer fields resolve to one reader field and neither API refused it", where)
				}
			}
		}
	}
	t.Logf("cells: %d", cells)
}

// TestMatrix_EmptyFieldNameNonCollidingControl is the boundary: the same
// shapes with only one writer field claiming the reader slot must be accepted
// by both APIs. Without this, refusing every writer that mentions an empty
// name would satisfy the matrix above.
func TestMatrix_EmptyFieldNameNonCollidingControl(t *testing.T) {
	for _, readerName := range []string{"", "a"} {
		for _, writerName := range []string{"", "a", "b"} {
			reader := fmt.Sprintf(`{"type":"record","name":"R","fields":[{"name":%q,"type":"int","aliases":["b"]}]}`, readerName)
			writer := fmt.Sprintf(`{"type":"record","name":"R","fields":[{"name":%q,"type":"int"}]}`, writerName)
			r, err := avro.Parse(reader, laxAny)
			if err != nil {
				t.Fatalf("reader %s: %v", reader, err)
			}
			w, err := avro.Parse(writer, laxAny)
			if err != nil {
				t.Fatalf("writer %s: %v", writer, err)
			}
			where := fmt.Sprintf("reader field %q alias \"b\" / single writer field %q", readerName, writerName)
			compatErr := avro.CheckCompatibility(w, r)
			_, resolveErr := avro.Resolve(w, r)
			if (compatErr == nil) != (resolveErr == nil) {
				t.Errorf("%s: CheckCompatibility and Resolve disagree\n  CheckCompatibility: %v\n  Resolve:            %v",
					where, compatErr, resolveErr)
			}
			// One writer field can claim at most one reader slot, so the only
			// reason to refuse is a genuinely absent required reader field.
			matches := writerName == readerName || writerName == "b"
			if matches && compatErr != nil {
				t.Errorf("%s: a single claiming writer field must be accepted: %v", where, compatErr)
			}
		}
	}
}

// ---------- enum_default_token_test.go ----------

// The enum-level "default" attribute must be a JSON string token naming a
// member symbol. The token-type verdict is decided BEFORE the membership
// check, since a non-string body can never name a symbol. Deciding by
// membership alone would let the json.Unmarshal zero value "" flow into the
// membership test. Take a WithLaxNames validator accepting empty name
// components. A schema whose symbols legitimately include "" would then
// silently bind the garbage default to it, while the metadata surface
// reports no default at all.
//
// References: fastavro rejects every non-member (hence every non-string) enum
// default at parse. Java binds no default for a non-text token
// (Schema.java:1921-1925, where textValue() is null for non-text nodes,
// skipping the containment check). Neither binds a default from a non-string
// token.

func laxAllEnumNames(string) error { return nil }

// enumResolutionFill encodes a writer symbol absent from reader r and
// resolved-decodes it, returning the filled reader default. The writer
// shares the reader's fullname (enum resolution matches by name) and
// carries the unknown symbol "UNKNOWN__".
func enumResolutionFill(t *testing.T, r *avro.Schema) (string, error) {
	t.Helper()
	w := avro.MustParse(`{"type":"enum","name":"E","symbols":["A","B","UNKNOWN__"]}`)
	res, err := avro.Resolve(w, r)
	if err != nil {
		return "", err
	}
	wire, err := w.Encode("UNKNOWN__")
	if err != nil {
		t.Fatalf("writer encode: %v", err)
	}
	var got string
	if _, err := res.Decode(wire, &got); err != nil {
		return "", err
	}
	return got, nil
}

// enumDefaultToken is one default-token cell of the class-elimination
// matrix: the JSON spelling, whether it is a JSON string token, and (for
// strings) the symbol it names.
type enumDefaultToken struct {
	name     string
	raw      string // as written in the schema JSON
	isString bool
	strVal   string // meaningful only when isString
}

var enumDefaultTokens = []enumDefaultToken{
	{"member-string", `"A"`, true, "A"},
	{"non-member-string", `"Z"`, true, "Z"},
	{"empty-string", `""`, true, ""},
	{"number", `5`, false, ""},
	{"null", `null`, false, ""},
	{"bool", `true`, false, ""},
	{"array", `["A"]`, false, ""},
	{"object", `{"a":1}`, false, ""},
}

type enumDefaultMode struct {
	name string
	lax  bool
}

var enumDefaultModes = []enumDefaultMode{{"strict", false}, {"lax", true}}

type enumDefaultSymbols struct {
	name          string
	json          string
	members       []string
	containsEmpty bool
}

var enumDefaultSymbolSets = []enumDefaultSymbols{
	{"plain", `["A","B"]`, []string{"A", "B"}, false},
	{"with-empty", `["","A","B"]`, []string{"", "A", "B"}, true},
}

// enumDefaultCellSchema renders the cell's schema JSON.
func enumDefaultCellSchema(sym enumDefaultSymbols, tok enumDefaultToken) string {
	return fmt.Sprintf(`{"type":"enum","name":"E","symbols":%s,"default":%s}`, sym.json, tok.raw)
}

// enumDefaultCellExpect derives the cell's verdict from the rule, not the
// implementation. The schema parses exactly when the symbol set is legal in
// the mode and the default is a string token naming a member. Symbol-set
// failures reject on the symbol; string non-members reject on membership;
// every non-string token rejects on token type.
func enumDefaultCellExpect(mode enumDefaultMode, sym enumDefaultSymbols, tok enumDefaultToken) (accept bool, rejectContains string) {
	if sym.containsEmpty && !mode.lax {
		return false, "symbol"
	}
	if !tok.isString {
		return false, "is not a string"
	}
	if slices.Contains(sym.members, tok.strVal) {
		return true, ""
	}
	return false, "not a member"
}

// TestMatrix_EnumDefaultTokenClassElimination crosses default token type
// x name mode x symbol set. We check the parse verdict plus, for accepted
// cells, metadata parity (HasEnumDefault/EnumDefault), the render
// round-trip (Root().Schema() re-parse preserves the default), canonical
// stripping (PCF never carries "default"), and the resolution fill (an
// unknown writer symbol resolves to the default).
func TestMatrix_EnumDefaultTokenClassElimination(t *testing.T) {
	for _, mode := range enumDefaultModes {
		for _, sym := range enumDefaultSymbolSets {
			for _, tok := range enumDefaultTokens {
				t.Run(mode.name+"/"+sym.name+"/"+tok.name, func(t *testing.T) {
					var opts []avro.SchemaOpt
					if mode.lax {
						opts = append(opts, avro.WithLaxNames(laxAllEnumNames))
					}
					schema := enumDefaultCellSchema(sym, tok)
					s, err := avro.Parse(schema, opts...)
					accept, rejectContains := enumDefaultCellExpect(mode, sym, tok)
					if !accept {
						if err == nil {
							t.Fatalf("parse accepted, want reject containing %q", rejectContains)
						}
						if !strings.Contains(err.Error(), rejectContains) {
							t.Fatalf("reject %v, want it to contain %q", err, rejectContains)
						}
						return
					}
					if err != nil {
						t.Fatalf("parse rejected an accept cell: %v", err)
					}

					root := s.Root()
					if !root.HasEnumDefault || root.EnumDefault != tok.strVal {
						t.Fatalf("metadata HasEnumDefault=%v EnumDefault=%q, want true/%q",
							root.HasEnumDefault, root.EnumDefault, tok.strVal)
					}
					if strings.Contains(string(s.Canonical()), `"default"`) {
						t.Fatalf("canonical form carries the stripped default: %s", s.Canonical())
					}
					rebuilt, err := root.Schema(opts...)
					if err != nil {
						t.Fatalf("render re-parse: %v", err)
					}
					rr := rebuilt.Root()
					if !rr.HasEnumDefault || rr.EnumDefault != tok.strVal {
						t.Fatalf("render round-trip HasEnumDefault=%v EnumDefault=%q, want true/%q",
							rr.HasEnumDefault, rr.EnumDefault, tok.strVal)
					}
					filled, err := enumResolutionFill(t, s)
					if err != nil {
						t.Fatalf("resolution fill: %v", err)
					}
					if filled != tok.strVal {
						t.Fatalf("resolution filled %q, want %q", filled, tok.strVal)
					}
				})
			}
		}
	}
}

// Field-level enum defaults go through the record default pipeline, whose
// enum arm requires a string (resolveDefault) and validates membership at
// parse. That is deliberately stricter than the references, since a
// non-member default can never encode: fastavro parses non-member field
// defaults outright, and Java's isValidDefault enum arm is isTextual-only.
// The token classes eliminate the same way at this second consumption site.
func TestMatrix_EnumFieldDefaultTokenTypes(t *testing.T) {
	cells := []struct {
		name    string
		raw     string
		wantErr string // "" accepts
	}{
		{"member-string", `"A"`, ""},
		{"non-member-string", `"Z"`, "not a member"},
		{"number", `5`, "expected string"},
		{"null", `null`, "expected string"},
		{"bool", `true`, "expected string"},
	}
	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			schema := fmt.Sprintf(`{"type":"record","name":"R","fields":[
				{"name":"f","type":{"type":"enum","name":"E","symbols":["A","B"]},"default":%s}]}`, c.raw)
			s, err := avro.Parse(schema)
			if c.wantErr == "" {
				if err != nil {
					t.Fatalf("parse: %v", err)
				}
				root := s.Root()
				if d, ok := root.Fields[0].Default.(string); !ok || d != "A" {
					t.Fatalf("field default = %#v, want \"A\"", root.Fields[0].Default)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Fatalf("want reject containing %q, got: %v", c.wantErr, err)
			}
		})
	}
}

// TestDifferentialFastavroEnumDefaultToken drives every enum-level matrix cell
// through fastavro's parser, asserting verdict parity wherever fastavro can
// parse the cell's schema shape at all. It is self-calibrated: a cell whose
// no-default twin fastavro rejects is schema-blocked and skipped. fastavro
// rejects every non-member default, which subsumes every non-string token, so
// parity holds cell-for-cell on the parseable shapes.
//
// The field-level cells pin fastavro's laxer observed verdict instead. 1.12.2
// parses non-member and non-string enum field defaults outright, a calibrated
// divergence where we are deliberately stricter. A release that starts
// rejecting flips these cells and forces recalibration.
func TestDifferentialFastavroEnumDefaultToken(t *testing.T) {
	o := startOracle(t)

	for _, mode := range enumDefaultModes {
		for _, sym := range enumDefaultSymbolSets {
			for _, tok := range enumDefaultTokens {
				t.Run("level/"+mode.name+"/"+sym.name+"/"+tok.name, func(t *testing.T) {
					twin := fmt.Sprintf(`{"type":"enum","name":"E","symbols":%s}`, sym.json)
					if !o.call(oracleJob{Op: "parse", Schema: []byte(twin)}).OK {
						t.Skipf("schema shape blocked for fastavro (no-default twin rejects)")
					}
					schema := enumDefaultCellSchema(sym, tok)
					fast := o.call(oracleJob{Op: "parse", Schema: []byte(schema)})

					var opts []avro.SchemaOpt
					if mode.lax {
						opts = append(opts, avro.WithLaxNames(laxAllEnumNames))
					}
					_, err := avro.Parse(schema, opts...)
					if fast.OK != (err == nil) {
						t.Fatalf("verdict divergence: twmb err=%v, fastavro ok=%v err=%s", err, fast.OK, fast.Err)
					}
				})
			}
		}
	}

	// Field-level calibration, executed 1.12.2: fastavro type-checks a
	// field default against the enum (number/null reject: "Default value
	// <5> must match schema type: enum"). It does not check membership:
	// a non-member string parses outright. We reject all three, stricter
	// only on the membership half. A fastavro release changing either half
	// flips its cell and forces recalibration.
	for _, c := range []struct {
		name   string
		raw    string
		fastOK bool
	}{
		{"non-member-string", `"Z"`, true},
		{"number", `5`, false},
		{"null", `null`, false},
	} {
		t.Run("field/"+c.name, func(t *testing.T) {
			schema := fmt.Sprintf(`{"type":"record","name":"R","fields":[
				{"name":"f","type":{"type":"enum","name":"E","symbols":["A","B"]},"default":%s}]}`, c.raw)
			fast := o.call(oracleJob{Op: "parse", Schema: []byte(schema)})
			if fast.OK != c.fastOK {
				t.Fatalf("fastavro verdict flipped for enum FIELD default %s: ok=%v err=%s — recalibrate", c.name, fast.OK, fast.Err)
			}
			if _, err := avro.Parse(schema); err == nil {
				t.Fatal("twmb accepted a non-member/non-string enum field default; the stricter posture pin broke")
			}
		})
	}

	// Wrapper-reference calibration, executed 1.12.2: fastavro rejects
	// the wrapped named-reference form itself (UnknownType for
	// {"type":"E"} with or without extra keys). The inert-default posture
	// is untestable there, the shape being fastavro-blocked. We and Java
	// both accept the wrapped form (Java TestUnionSelfReference) and
	// neither consumes the riding "default".
	t.Run("wrapper-ref", func(t *testing.T) {
		clean := `{"type":"record","name":"R","fields":[
			{"name":"a","type":{"type":"enum","name":"E","symbols":["A","B"]}},
			{"name":"b","type":{"type":"E"}}]}`
		withDefault := `{"type":"record","name":"R","fields":[
			{"name":"a","type":{"type":"enum","name":"E","symbols":["A","B"]}},
			{"name":"b","type":{"type":"E","default":5}}]}`
		if o.call(oracleJob{Op: "parse", Schema: []byte(clean)}).OK {
			t.Fatal("fastavro now ACCEPTS the wrapped named-reference form — recalibrate (the default-inert posture becomes testable)")
		}
		if o.call(oracleJob{Op: "parse", Schema: []byte(withDefault)}).OK {
			t.Fatal("fastavro accepts the default-bearing wrapper while rejecting the clean one — recalibrate")
		}
		if _, err := avro.Parse(withDefault); err != nil {
			t.Fatalf("twmb rejects the inert wrapper default: %v", err)
		}
	})
}

// ---------- union_default_order_test.go ----------

// Per Avro 1.12 (AVRO-3649) a union-field default may match any branch, so
// whether a schema parses, and which branch its default selects, must not
// depend on the textual order the branches are written in. Java's isValidDefault
// is anyMatch over an immutable JsonNode (Schema.java:1786), strictly
// order-independent.
//
// resolveDefault turns a string in a container into the float its schema takes
// (the documented outer-float carveout). If a branch saw the value that a prior
// failed branch converted, a later string-typed branch would reject a float64
// it should never have seen, making acceptance order-dependent. Here we pin order-independence
// of both the parse result and the selected branch. Generative: cross every
// branch-order permutation with leak shapes whose earlier record branch coerces
// a field and then fails.
func TestGenerative_UnionDefaultBranchOrderIndependent(t *testing.T) {
	type shape struct {
		name      string
		fail      string // a record branch that coerces a field then fails the default
		match     string // the record branch the default actually matches (all-string)
		def       string // default value JSON; matches `match`, triggers `fail`'s coercion
		wantField string // a field of `match` whose decoded value is asserted
		wantVal   any    // the expected decoded value of wantField
	}
	shapes := []shape{
		{
			name:      "double-field-leak",
			fail:      `{"type":"record","name":"Fa","fields":[{"name":"f","type":"double"},{"name":"g","type":"double"}]}`,
			match:     `{"type":"record","name":"Mb","fields":[{"name":"f","type":"string"},{"name":"g","type":"string"}]}`,
			def:       `{"f":"5","g":"z"}`,
			wantField: "f", wantVal: "5",
		},
		{
			name:      "array-element-leak",
			fail:      `{"type":"record","name":"Fa","fields":[{"name":"a","type":{"type":"array","items":"double"}},{"name":"g","type":"double"}]}`,
			match:     `{"type":"record","name":"Mb","fields":[{"name":"a","type":{"type":"array","items":"string"}},{"name":"g","type":"string"}]}`,
			def:       `{"a":["5"],"g":"z"}`,
			wantField: "g", wantVal: "z",
		},
		{
			name:      "map-value-leak",
			fail:      `{"type":"record","name":"Fa","fields":[{"name":"m","type":{"type":"map","values":"double"}},{"name":"g","type":"double"}]}`,
			match:     `{"type":"record","name":"Mb","fields":[{"name":"m","type":{"type":"map","values":"string"}},{"name":"g","type":"string"}]}`,
			def:       `{"m":{"k":"5"},"g":"z"}`,
			wantField: "g", wantVal: "z",
		},
	}

	for _, sh := range shapes {
		t.Run(sh.name, func(t *testing.T) {
			// Two branch sets: {fail, match} and {null, fail, match}; the
			// object default never matches null, so null is just a present
			// non-matching branch that must not perturb selection.
			for _, base := range [][]string{
				{sh.fail, sh.match},
				{`"null"`, sh.fail, sh.match},
			} {
				var firstDecoded any
				var firstMeta any
				orders := permuteStrings(base)
				for oi, order := range orders {
					schema := fmt.Sprintf(
						`{"type":"record","name":"O","fields":[{"name":"u","type":[%s],"default":%s}]}`,
						strings.Join(order, ","), sh.def)
					s, err := avro.Parse(schema)
					if err != nil {
						t.Fatalf("order %d %v: parse FAILED (order-dependent acceptance): %v\nschema=%s", oi, order, err, schema)
					}
					// Selected branch: auto-fill the absent field, decode, and
					// compare the value across every ordering. Selection must
					// be identical regardless of branch order.
					wire, err := s.Encode(map[string]any{})
					if err != nil {
						t.Fatalf("order %d %v: auto-fill encode: %v", oi, order, err)
					}
					var got any
					if _, err := s.Decode(wire, &got); err != nil {
						t.Fatalf("order %d %v: decode: %v", oi, order, err)
					}
					u, ok := got.(map[string]any)["u"].(map[string]any)
					if !ok {
						t.Fatalf("order %d %v: decoded u is not a record map: %#v", oi, order, got)
					}
					if u[sh.wantField] != sh.wantVal {
						t.Fatalf("order %d %v: selected branch field %q = %#v, want %#v",
							oi, order, sh.wantField, u[sh.wantField], sh.wantVal)
					}
					if oi == 0 {
						firstDecoded = got
						firstMeta = s.Root().Fields[0].Default
					} else {
						if !reflect.DeepEqual(got, firstDecoded) {
							t.Fatalf("order %v: decoded default %#v differs from first ordering %#v", order, got, firstDecoded)
						}
						// Metadata-side sibling: metadataDefault follows the
						// branch the wire chose, so Root().Default must
						// likewise be order-independent.
						if !reflect.DeepEqual(s.Root().Fields[0].Default, firstMeta) {
							t.Fatalf("order %v: metadata Default %#v differs from first ordering %#v",
								order, s.Root().Fields[0].Default, firstMeta)
						}
					}
				}
			}
		})
	}
}

// The minimal hand-written repro that motivates the generative matrix above.
func TestRegression_UnionDefaultLeakDoesNotRejectValidSchema(t *testing.T) {
	recA := `{"type":"record","name":"A","fields":[{"name":"x","type":"double"},{"name":"y","type":"int"}]}`
	recB := `{"type":"record","name":"B","fields":[{"name":"x","type":"string"},{"name":"y","type":"string"}]}`
	def := `{"x":"5","y":"z"}` // matches B; A coerces x:"5"->float64 then fails on y
	for _, order := range [][]string{{recA, recB}, {recB, recA}} {
		schema := fmt.Sprintf(`{"type":"record","name":"O","fields":[{"name":"u","type":[%s],"default":%s}]}`,
			strings.Join(order, ","), def)
		if _, err := avro.Parse(schema); err != nil {
			t.Fatalf("valid union default rejected (order leak): %v", err)
		}
	}
}

func permuteStrings(in []string) [][]string {
	if len(in) <= 1 {
		return [][]string{append([]string(nil), in...)}
	}
	var out [][]string
	for i := range in {
		rest := make([]string, 0, len(in)-1)
		rest = append(rest, in[:i]...)
		rest = append(rest, in[i+1:]...)
		for _, p := range permuteStrings(rest) {
			out = append(out, append([]string{in[i]}, p...))
		}
	}
	return out
}

// ---------- union_fixed_size_select_test.go ----------

// ---------- union_tag_table_test.go ----------

// ---------------------------------------------------------------------------
// Union tag tables: one namespace, three consumers, one precedence rule.
//
// A union branch is addressed on the tagged wires by a name, and two different
// spellings can produce the same one. One is the "<kind>.<logicalType>"
// qualifier TagLogicalTypes emits for a primitive-backed logical branch, and
// the other is the "<namespace>.<name>" fullname of a named type.
// "bytes.decimal" is both the qualifier of a decimal-on-bytes branch and the
// fullname of a fixed named "decimal" in namespace "bytes". Every name
// involved is valid under the strict Avro name regex, and the union is legal
// Avro that the references parse.
//
// Three tables read that one namespace: the JSON emitter, the decoder's
// tagged-map wrap, and the encoder's tagged-map lookup. All three must agree
// on which branch owns a tag. The oracle is calibration-free: a value's JSON
// tagged round trip must land on the branch it left from. The binary branch
// index is the observable, and we read it straight off the wire. A tag
// resolving to a different branch shows up as a changed index, never inferred
// from a Go type.
//
// The second half is the over-correction guard. Dropping the qualifier
// everywhere would satisfy the round trip too, and silently undo
// TagLogicalTypes. So the unambiguous case is pinned to still emit the
// qualified form.
// ---------------------------------------------------------------------------

// unionBranchIndexOf reads the leading zig-zag varint of an Avro union wire.
// That varint is the selected branch index.
func unionBranchIndexOf(t *testing.T, wire []byte) int64 {
	t.Helper()
	if len(wire) == 0 {
		t.Fatal("empty wire has no branch index")
	}
	var u uint64
	var shift uint
	for _, b := range wire {
		u |= uint64(b&0x7f) << shift
		if b < 0x80 {
			break
		}
		shift += 7
		if shift > 63 {
			t.Fatalf("branch index varint does not terminate in %x", wire)
		}
	}
	return int64(u>>1) ^ -int64(u&1)
}

// A collision family is a logical branch whose qualifier is spelled exactly
// like a named branch's fullname. It is given in both declaration orders: the
// tables are built by iterating branches, and a last-write-wins map made the
// answer depend on that order.
type tagCollisionFamily struct {
	name      string
	logical   string // the logical-carrying branch, whose qualifier collides
	named     string // the named branch whose fullname is that same spelling
	namedFull string // that fullname, usable as an explicit tag
	values    []any  // values reaching one branch or the other
}

func tagCollisionFamilies() []tagCollisionFamily {
	return []tagCollisionFamily{
		{
			name:      "bytes.decimal",
			logical:   `{"type":"bytes","logicalType":"decimal","precision":20,"scale":2}`,
			named:     `{"type":"fixed","name":"decimal","namespace":"bytes","size":4}`,
			namedFull: "bytes.decimal",
			values:    []any{big.NewRat(1, 4), []byte{1, 2, 3, 4}},
		},
		{
			name:      "string.uuid",
			logical:   `{"type":"string","logicalType":"uuid"}`,
			named:     `{"type":"fixed","name":"uuid","namespace":"string","size":4}`,
			namedFull: "string.uuid",
			values:    []any{"6ba7b810-9dad-11d1-80b4-00c04fd430c8", []byte{1, 2, 3, 4}},
		},
		{
			name:      "int.date",
			logical:   `{"type":"int","logicalType":"date"}`,
			named:     `{"type":"fixed","name":"date","namespace":"int","size":4}`,
			namedFull: "int.date",
			values:    []any{int32(19000), []byte{1, 2, 3, 4}},
		},
	}
}

var tagOptionCombos = []struct {
	name string
	opts []avro.Opt
}{
	{"TaggedUnions", []avro.Opt{avro.TaggedUnions()}},
	{"TaggedUnions+TagLogicalTypes", []avro.Opt{avro.TaggedUnions(), avro.TagLogicalTypes()}},
}

// TestMatrix_UnionTagRoundTripPreservesBranch crosses the collision families
// with branch declaration order, the tag-affecting option combinations, and
// the values that reach each branch. The tagged-map form is in the value list
// too: it is the only way a caller addresses the named branch explicitly.
func TestMatrix_UnionTagRoundTripPreservesBranch(t *testing.T) {
	var cells int
	for _, fam := range tagCollisionFamilies() {
		for _, order := range []struct {
			name   string
			schema string
		}{
			{"logical-declared-first", fmt.Sprintf(`["null",%s,%s]`, fam.logical, fam.named)},
			{"named-declared-first", fmt.Sprintf(`["null",%s,%s]`, fam.named, fam.logical)},
		} {
			s, err := avro.Parse(order.schema)
			if err != nil {
				t.Fatalf("%s/%s: this union is legal Avro and must parse: %v", fam.name, order.name, err)
			}
			// The tagged-map form addressing the named branch by its exact
			// fullname is part of the value domain. It is the caller's only
			// handle on that branch, and it is the input the encoder's tag
			// lookup resolves.
			values := append([]any{}, fam.values...)
			values = append(values, map[string]any{fam.namedFull: []byte{1, 2, 3, 4}})

			for vi, v := range values {
				for _, combo := range tagOptionCombos {
					cells++
					wire, err := s.Encode(v)
					if err != nil {
						// A value no branch accepts is not a cell; the
						// round trip has nothing to preserve. EncodeJSON
						// must refuse it too.
						if _, jerr := s.EncodeJSON(v, combo.opts...); fmt.Sprint(jerr) != err.Error() {
							t.Errorf("%s/%s/value#%d/%s: Encode error %v, EncodeJSON error %v", fam.name, order.name, vi, combo.name, err, jerr)
						}
						continue
					}
					before := unionBranchIndexOf(t, wire)

					j, err := s.EncodeJSON(v, combo.opts...)
					if err != nil {
						t.Errorf("%s/%s/value#%d/%s: a value the binary wire accepts must encode as JSON: %v",
							fam.name, order.name, vi, combo.name, err)
						continue
					}
					var back any
					if err := s.DecodeJSON(j, &back, combo.opts...); err != nil {
						t.Errorf("%s/%s/value#%d/%s: the schema's OWN JSON output does not decode against it: %v\n  emitted %s",
							fam.name, order.name, vi, combo.name, err, j)
						continue
					}
					after, err := s.Encode(back)
					if err != nil {
						t.Errorf("%s/%s/value#%d/%s: the decoded value does not re-encode: %v\n  emitted %s",
							fam.name, order.name, vi, combo.name, err, j)
						continue
					}
					if got := unionBranchIndexOf(t, after); got != before {
						t.Errorf("%s/%s/value#%d/%s: the JSON tagged round trip MOVED the branch: %d -> %d\n"+
							"  emitted %s\n  the tag it emitted resolves to a different branch than the one that produced it",
							fam.name, order.name, vi, combo.name, before, got, j)
					}

					// The binary decode wrap is a separate consumer of the tag
					// namespace. It reads a table built at parse time rather
					// than computing the tag per value, so the JSON round trip
					// above cannot see it. Its envelope has to name the same
					// branch: the value it produces is a tagged map a caller
					// hands straight back to Encode.
					var wrapped any
					if _, err := s.Decode(wire, &wrapped, combo.opts...); err != nil {
						t.Errorf("%s/%s/value#%d/%s: binary decode of the schema's own wire: %v",
							fam.name, order.name, vi, combo.name, err)
						continue
					}
					rewire, err := s.Encode(wrapped)
					if err != nil {
						t.Errorf("%s/%s/value#%d/%s: the binary decoder's tagged envelope does not re-encode: %v\n"+
							"  envelope %#v — its tag names a branch that will not take the value inside it",
							fam.name, order.name, vi, combo.name, err, wrapped)
						continue
					}
					if got := unionBranchIndexOf(t, rewire); got != before {
						t.Errorf("%s/%s/value#%d/%s: the BINARY tagged wrap MOVED the branch: %d -> %d\n"+
							"  envelope %#v", fam.name, order.name, vi, combo.name, before, got, wrapped)
					}
					if !matEqual(back, wrapped) {
						t.Errorf("%s/%s/value#%d/%s: DecodeJSON gives %#v, Decode %#v", fam.name, order.name, vi, combo.name, back, wrapped)
					}
				}
			}
		}
	}
	t.Logf("cells: %d", cells)
}

// TestMatrix_UnionQualifiedTagStillEmittedWhenUnambiguous is the
// over-correction guard: dropping the "<kind>.<logicalType>" qualifier
// unconditionally would satisfy the round-trip matrix above while silently
// disabling TagLogicalTypes. So we pin the unambiguous case: with no branch
// owning the qualified spelling as its exact name, the qualified form is what
// gets emitted. Without the option the unqualified form is what gets emitted.
func TestMatrix_UnionQualifiedTagStillEmittedWhenUnambiguous(t *testing.T) {
	cells := []struct {
		name       string
		schema     string
		value      any
		wantLogTag string // under TaggedUnions+TagLogicalTypes
		wantStdTag string // under TaggedUnions alone
	}{
		{
			"long timestamp-millis, nothing owns the qualifier",
			`["null",{"type":"long","logicalType":"timestamp-millis"}]`,
			int64(1600000000000), "long.timestamp-millis", "long",
		},
		{
			"bytes decimal, nothing owns the qualifier",
			`["null",{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}]`,
			big.NewRat(1, 4), "bytes.decimal", "bytes",
		},
		{
			"int date, nothing owns the qualifier",
			`["null",{"type":"int","logicalType":"date"}]`,
			int32(19000), "int.date", "int",
		},
		{
			"string uuid, a fixed with an UNRELATED fullname is present",
			`["null",{"type":"string","logicalType":"uuid"},{"type":"fixed","name":"other","namespace":"elsewhere","size":4}]`,
			"6ba7b810-9dad-11d1-80b4-00c04fd430c8", "string.uuid", "string",
		},
	}
	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			s := avro.MustParse(c.schema)
			j, err := s.EncodeJSON(c.value, avro.TaggedUnions(), avro.TagLogicalTypes())
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			if want := `{"` + c.wantLogTag + `":`; !strings.HasPrefix(string(j), want) {
				t.Errorf("qualified tag was dropped where nothing collides with it:\n  got  %s\n  want prefix %s", j, want)
			}
			j2, err := s.EncodeJSON(c.value, avro.TaggedUnions())
			if err != nil {
				t.Fatalf("encode without TagLogicalTypes: %v", err)
			}
			if want := `{"` + c.wantStdTag + `":`; !strings.HasPrefix(string(j2), want) {
				t.Errorf("unqualified tag is wrong:\n  got  %s\n  want prefix %s", j2, want)
			}
		})
	}
}

// TestInvariant_UnionTagOwnerIsUniquePerSchema states the property the tables
// exist to hold: no two branches may emit the same tag under the same options.
// We check it over every union any other cell in this file builds, plus the
// ordinary shapes. This is the table-level statement of the round-trip
// property, and it fails on a schema for which no value happens to be in the
// value domain above.
func TestInvariant_UnionTagOwnerIsUniquePerSchema(t *testing.T) {
	var schemas []string
	for _, fam := range tagCollisionFamilies() {
		schemas = append(schemas,
			fmt.Sprintf(`["null",%s,%s]`, fam.logical, fam.named),
			fmt.Sprintf(`["null",%s,%s]`, fam.named, fam.logical),
		)
	}
	schemas = append(schemas,
		`["null","int","string"]`,
		`["null",{"type":"long","logicalType":"timestamp-millis"},{"type":"int","logicalType":"date"}]`,
		`["null",{"type":"fixed","name":"F","size":16,"logicalType":"uuid"},{"type":"string","logicalType":"uuid"}]`,
		`[{"type":"record","name":"R","fields":[{"name":"x","type":"int"}]},{"type":"enum","name":"E","symbols":["A"]}]`,
	)
	for _, sc := range schemas {
		t.Run(sc, func(t *testing.T) {
			s := avrotest.MustParse(t, sc)
			root := s.Root()
			if root.Type != "union" {
				t.Fatalf("expected a union, got %q", root.Type)
			}
			for _, tagLogical := range []bool{false, true} {
				seen := map[string]int{}
				for i := range root.Branches {
					tag := unionEmitTagForTest(t, s, i, tagLogical)
					if tag == "" {
						continue // null branch is never wrapped
					}
					if prev, dup := seen[tag]; dup {
						t.Errorf("tagLogical=%v: branches %d and %d both emit the tag %q; a tag must name exactly one branch",
							tagLogical, prev, i, tag)
					}
					seen[tag] = i
				}
			}
		})
	}
}

// unionEmitTagForTest recovers the tag a branch emits using only the public
// API. It encodes a value onto that branch and reads the key of the tagged
// envelope. Branches no probe value reaches report "".
func unionEmitTagForTest(t *testing.T, s *avro.Schema, branch int, tagLogical bool) string {
	t.Helper()
	opts := []avro.Opt{avro.TaggedUnions()}
	if tagLogical {
		opts = append(opts, avro.TagLogicalTypes())
	}
	probes := []any{
		big.NewRat(1, 4), []byte{1, 2, 3, 4}, int32(19000), int64(1600000000000),
		"6ba7b810-9dad-11d1-80b4-00c04fd430c8", "A",
		map[string]any{"x": int32(1)}, [16]byte{}, true, 1.5,
	}
	for _, p := range probes {
		wire, err := s.Encode(p)
		if err != nil || unionBranchIndexOf(t, wire) != int64(branch) {
			continue
		}
		j, err := s.EncodeJSON(p, opts...)
		if err != nil {
			continue
		}
		str := string(j)
		if !strings.HasPrefix(str, `{"`) {
			continue // bare null
		}
		if end := strings.Index(str[2:], `"`); end >= 0 {
			return str[2 : 2+end]
		}
	}
	return ""
}

// TestMatrix_UnionNamedTypeSpelledLikeAKindIsRejected pins the sibling ruling.
// The duplicate-branch check keys a named branch by its fullname and an unnamed
// one by its kind, in one namespace. So a null-namespace named type spelled
// like an unnamed complex kind collides with a branch of that kind. The
// rejection is deliberate and NOT the same question as the tag tables above.
// Apache Avro rejects the identical shape for the identical reason: UnionSchema
// keys indexByName by getFullName(), which for an unnamed schema returns the
// kind string. The Avro JSON encoding would then give both branches the same
// envelope name. A logical qualifier colliding with a named branch's fullname
// is the other case: legal Avro that stays accepted, with only the emitted tag
// degrading.
//
// We cross every two branches, in both orders: each named kind with each odd
// name, an ordinary one, two in a namespace, and the empty one that
// WithLaxNames can accept, and the unnamed kinds. A union parses exactly if
// the two branches have different names, and then each branch's value makes the
// trip under its name on both wires.
func TestMatrix_UnionNamedTypeSpelledLikeAKindIsRejected(t *testing.T) {
	type branch struct {
		key, text string
		named     bool
		v         any
	}
	branches := []branch{
		{"int", `"int"`, false, int32(7)},
		{"array", `{"type":"array","items":"int"}`, false, []any{int32(1)}},
		{"map", `{"type":"map","values":"int"}`, false, map[string]any{"k": int32(1)}},
	}
	for _, name := range append([]string{"", "N", "ns.map", "ns.record"}, oddNames...) {
		for _, k := range []struct {
			text string
			v    any
		}{
			{`{"type":"record","name":%q,"fields":[{"name":"x","type":"int"}]}`, map[string]any{"x": int32(1)}},
			{`{"type":"error","name":%q,"fields":[{"name":"x","type":"int"}]}`, map[string]any{"x": int32(1)}},
			{`{"type":"enum","name":%q,"symbols":["A"]}`, "A"},
			{`{"type":"fixed","name":%q,"size":2}`, []byte("ab")},
		} {
			branches = append(branches, branch{name, fmt.Sprintf(k.text, name), true, k.v})
		}
	}
	for i, a := range branches {
		for j, b := range branches {
			text := "[" + a.text + "," + b.text + "]"
			s, err := avro.Parse(text, avro.WithLaxNames(func(string) error { return nil }))
			if a.key == b.key {
				if err == nil {
					t.Errorf("two branches would share one JSON envelope name, so this must be refused:\n  %s", text)
				} else if i != j && a.named != b.named && !strings.Contains(err.Error(), "duplicate union type") {
					t.Errorf("refused for the wrong reason (%v):\n  %s", err, text)
				}
				continue
			}
			if err != nil {
				t.Errorf("no two branches share an envelope name here, so this must parse: %v\n  %s", err, text)
				continue
			}
			for n, br := range []branch{a, b} {
				want := map[string]any{br.key: br.v}
				bin, err1 := s.Encode(want)
				js, err2 := s.EncodeJSON(want, avro.TaggedUnions())
				if err1 != nil || err2 != nil || bin[0] != byte(2*n) {
					t.Errorf("%s: Encode of %v gives %x (%v), EncodeJSON %s (%v); want branch %d", text, want, bin, err1, js, err2, n)
					continue
				}
				var fromBin, fromJS any
				_, err1 = s.Decode(bin, &fromBin, avro.TaggedUnions())
				err2 = s.DecodeJSON(js, &fromJS, avro.TaggedUnions())
				if err1 != nil || err2 != nil || !reflect.DeepEqual(fromBin, want) || !reflect.DeepEqual(fromJS, want) {
					t.Errorf("%s: Decode gives %v (%v), DecodeJSON of %s %v (%v); want %v", text, fromBin, err1, js, fromJS, err2, want)
				}
			}
		}
	}
}

// TestRegression_ResolvedWriterUnionEmitsNoTag is the pinned control behind
// the one site that still builds its wrap tables from the raw branch names
// rather than the collision-aware tag. That site is a writer-only union
// resolved against a non-union reader. Its tables are never read, because the
// reader has no union to dispatch through and the wrap is suppressed outright.
// Leaving them raw is safe only for as long as that suppression holds, and
// that is what we assert here. If the wrap is ever enabled there, the decoded
// value gains an envelope and this fails. That failure is the signal to route
// that site through the same tag rule as the others.
func TestRegression_ResolvedWriterUnionEmitsNoTag(t *testing.T) {
	writer := avro.MustParse(`["int","long"]`)
	reader := avro.MustParse(`"long"`)
	res, err := avro.Resolve(writer, reader)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	wire, err := writer.Encode(int32(7))
	if err != nil {
		t.Fatalf("writer encode: %v", err)
	}
	for _, combo := range tagOptionCombos {
		var back any
		if _, err := res.Decode(wire, &back, combo.opts...); err != nil {
			t.Fatalf("%s: resolved decode: %v", combo.name, err)
		}
		if m, wrapped := back.(map[string]any); wrapped {
			t.Errorf("%s: a writer-only union resolved to a non-union reader must decode BARE, got the envelope %v",
				combo.name, m)
		}
	}
}

// TestMatrix_UnionTagTierAcrossConsumers crosses every tier of the tag
// namespace with every consumer that reads it. Three consumers resolve a
// caller-written tag: the binary tagged-map encoder, the JSON tagged-map
// encoder, and the JSON tagged decoder. A tier honored by some of them and not
// others is precisely the shape that let the legacy "<kind>.<logicalType>"
// spelling work on JSON and fail on binary.
//
// The oracle is agreement plus an explicit verdict per cell, so "all three
// reject everything" cannot pass.
func TestMatrix_UnionTagTierAcrossConsumers(t *testing.T) {
	const fixedUUID = `{"type":"fixed","name":"F","namespace":"n","size":16,"logicalType":"uuid"}`
	const recNS = `{"type":"record","name":"R","namespace":"ns","fields":[{"name":"x","type":"int"}]}`
	cells := []struct {
		tier   string
		schema string
		tag    string
		value  any
		want   bool // must every consumer accept it?
	}{
		{"exact name / kind", `["null","int"]`, "int", int32(7), true},
		{"exact name / fullname", `["null",` + recNS + `]`, "ns.R", map[string]any{"x": int32(1)}, true},
		{"exact name / named fixed", `["null",` + fixedUUID + `]`, "n.F", []byte("0123456789abcdef"), true},
		{"logical qualifier / primitive", `["null",{"type":"long","logicalType":"timestamp-millis"}]`,
			"long.timestamp-millis", int64(1600000000000), true},
		{"logical qualifier / named fixed", `["null",` + fixedUUID + `]`,
			"fixed.uuid", []byte("0123456789abcdef"), true},
		{"unqualified short name", `["null",` + recNS + `]`, "R", map[string]any{"x": int32(1)}, true},
		// Guarded tiers refuse a name two branches claim, on every consumer.
		{"logical qualifier / ambiguous",
			`["null",{"type":"fixed","name":"A","size":16,"logicalType":"uuid"},{"type":"fixed","name":"B","size":16,"logicalType":"uuid"}]`,
			"fixed.uuid", []byte("0123456789abcdef"), false},
		{"unqualified short name / ambiguous",
			`["null",{"type":"record","name":"R","namespace":"n1","fields":[{"name":"x","type":"int"}]},{"type":"record","name":"R","namespace":"n2","fields":[{"name":"y","type":"int"}]}]`,
			"R", map[string]any{"x": int32(1)}, false},
		// A tag no tier claims is refused everywhere.
		{"no tier claims it", `["null","int"]`, "nope", int32(7), false},
	}
	for _, c := range cells {
		t.Run(c.tier+"/"+c.tag, func(t *testing.T) {
			s := avrotest.MustParse(t, c.schema)
			tagged := map[string]any{c.tag: c.value}

			_, binErr := s.Encode(tagged)
			_, jsonEncErr := s.EncodeJSON(tagged)
			// The JSON decoder runs on the JSON encoder's own output when
			// there is one, so the body shape is always right for the
			// branch. When the encoder refused, the tag is what is under test,
			// and a minimal body is enough to see the routing verdict.
			jsonDecErr := error(nil)
			jsonBody, jerr := s.EncodeJSON(c.value)
			if jerr != nil {
				jsonBody = []byte("null")
			}
			var back any
			jsonDecErr = s.DecodeJSON([]byte(`{"`+c.tag+`":`+string(jsonBody)+`}`), &back, avro.TaggedUnions())

			if fmt.Sprint(binErr) != fmt.Sprint(jsonEncErr) {
				t.Errorf("Encode error %v, EncodeJSON error %v", binErr, jsonEncErr)
			}
			got := map[string]error{"binary encode": binErr, "json encode": jsonEncErr, "json decode": jsonDecErr}
			for name, err := range got {
				if c.want && err != nil {
					t.Errorf("%s REFUSED a tag every consumer must accept: %v", name, err)
				}
				if !c.want && err == nil {
					t.Errorf("%s ACCEPTED a tag every consumer must refuse", name)
				}
			}
		})
	}
}

// ---------- default_forwardref_test.go ----------

// A record/array/map field may carry a default whose type (or its
// element/value/nested-field type) is a forward reference to a named type
// declared later in the same schema. Such schemas parse fine without a
// default, so adding a default must not turn Parse into a nil-pointer panic.
// The default-encode pipeline must run only after every forward-referenced
// child node is wired. Here we drive both the build-time deferral (container
// items/values) and the finalize-time ordering (nested record fields), and the
// check covers the encoded default value, not just the absence of a panic.
func TestMatrix_ForwardRefFieldDefaultEncodes(t *testing.T) {
	t.Run("array_items_forward_ref", func(t *testing.T) {
		s, err := avro.Parse(`{"type":"record","name":"R","fields":[
			{"name":"arr","type":{"type":"array","items":"Inner"},"default":[{"v":9}]},
			{"name":"l","type":{"type":"record","name":"Inner","fields":[{"name":"v","type":"int"}]}}
		]}`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		buf, err := s.AppendEncode(nil, map[string]any{"l": map[string]any{"v": 1}})
		if err != nil {
			t.Fatalf("encode (arr default fills): %v", err)
		}
		out := map[string]any{}
		avrotest.MustDecode(t, s, buf, &out)
		arr, _ := out["arr"].([]any)
		if len(arr) != 1 {
			t.Fatalf("arr default: got %#v, want one element", out["arr"])
		}
		if inner, _ := arr[0].(map[string]any); inner == nil || inner["v"].(int32) != 9 {
			t.Errorf("arr[0].v = %#v, want int32(9)", arr[0])
		}
	})

	t.Run("map_values_forward_ref", func(t *testing.T) {
		s, err := avro.Parse(`{"type":"record","name":"R","fields":[
			{"name":"m","type":{"type":"map","values":"Inner"},"default":{"k":{"v":3}}},
			{"name":"l","type":{"type":"record","name":"Inner","fields":[{"name":"v","type":"int"}]}}
		]}`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		buf, err := s.AppendEncode(nil, map[string]any{"l": map[string]any{"v": 0}})
		if err != nil {
			t.Fatalf("encode (m default fills): %v", err)
		}
		out := map[string]any{}
		avrotest.MustDecode(t, s, buf, &out)
		m, _ := out["m"].(map[string]any)
		inner, _ := m["k"].(map[string]any)
		if inner == nil || inner["v"].(int32) != 3 {
			t.Errorf("m[k].v = %#v, want int32(3)", m["k"])
		}
	})

	// Chained forward references: a's default {} must fill x with its default
	// {}, which must fill y with its default 7. This only works if every
	// field's default *value* is resolved before any default's bytes are
	// encoded, since encodeDefaultDepth fills an absent nested field from its
	// resolved f.defaultVal. Resolving and encoding in a single pass would
	// read x's not-yet-set default and mis-encode.
	t.Run("nested_chained_forward_refs", func(t *testing.T) {
		s, err := avro.Parse(`{"type":"record","name":"Outer","fields":[
			{"name":"a","type":"Inner","default":{}},
			{"name":"b","type":{"type":"record","name":"Inner","fields":[
				{"name":"x","type":"Late","default":{}}
			]}},
			{"name":"c","type":{"type":"record","name":"Late","fields":[
				{"name":"y","type":"long","default":7}
			]}}
		]}`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		buf, err := s.AppendEncode(nil, map[string]any{
			"b": map[string]any{"x": map[string]any{"y": int64(1)}},
			"c": map[string]any{"y": int64(2)},
		})
		if err != nil {
			t.Fatalf("encode (a default fills): %v", err)
		}
		out := map[string]any{}
		avrotest.MustDecode(t, s, buf, &out)
		a, _ := out["a"].(map[string]any)
		x, _ := a["x"].(map[string]any)
		if x == nil || x["y"].(int64) != 7 {
			t.Errorf("a.x.y = %#v, want int64(7) (chained default)", a)
		}
	})

	// Boundary: the forward-referenced shape without a default must keep
	// parsing. That proves the forward reference itself is accepted, and that
	// the default is the only thing the fix changed.
	t.Run("forward_ref_without_default_still_parses", func(t *testing.T) {
		if _, err := avro.Parse(`{"type":"record","name":"R","fields":[
			{"name":"arr","type":{"type":"array","items":"Inner"}},
			{"name":"l","type":{"type":"record","name":"Inner","fields":[{"name":"v","type":"int"}]}}
		]}`); err != nil {
			t.Fatalf("no-default forward-ref array should parse: %v", err)
		}
	})

	// A forward-referenced default and the equivalent backward-referenced
	// default (named type declared first) must produce identical results.
	// The backward-ref path is the long-standing, already-correct one.
	t.Run("forward_matches_backward_ref", func(t *testing.T) {
		fwd := avro.MustParse(`{"type":"record","name":"R","fields":[
			{"name":"m","type":{"type":"map","values":"Inner"},"default":{"k":{"v":3}}},
			{"name":"l","type":{"type":"record","name":"Inner","fields":[{"name":"v","type":"int"}]}}
		]}`)
		bwd := avro.MustParse(`{"type":"record","name":"R","fields":[
			{"name":"l","type":{"type":"record","name":"Inner","fields":[{"name":"v","type":"int"}]}},
			{"name":"m","type":{"type":"map","values":"Inner"},"default":{"k":{"v":3}}}
		]}`)
		decodeM := func(s *avro.Schema) any {
			buf := avrotest.MustAppendEncode(t, s, nil, map[string]any{"l": map[string]any{"v": 0}})
			out := map[string]any{}
			avrotest.MustDecode(t, s, buf, &out)
			return out["m"]
		}
		if a, b := decodeM(fwd), decodeM(bwd); !reflect.DeepEqual(a, b) {
			t.Errorf("forward-ref default %#v != backward-ref default %#v", a, b)
		}
	})
}

// A field default whose type subtree references a record still under
// construction, a self- or mutual-recursive reference, must encode its binary
// defaultBytes against the complete record node. The partial node that exists
// while the enclosing record's field loop is still running will not do.
// Encoding inline at build time sees only the fields declared before the
// current one and silently drops the rest. That produces truncated wire the
// same schema cannot decode, so the default-encode defers to finalize, exactly
// as a not-yet-wired forward-ref child already does. EncodeJSON re-encodes the
// default at runtime against the complete node and was already correct, so we
// take it as the parity oracle.
func TestMatrix_SelfRefContainerDefaultEncodes(t *testing.T) {
	// roundTrip encodes a record that omits the defaulted field, which triggers
	// binary default-fill from the precomputed bytes. It asserts the bytes
	// decode back via the same schema and returns the decoded value.
	roundTrip := func(t *testing.T, s *avro.Schema, present map[string]any) map[string]any {
		t.Helper()
		buf, err := s.AppendEncode(nil, present)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		out := map[string]any{}
		rest, err := s.Decode(buf, &out)
		if err != nil {
			t.Fatalf("decode of Encode's own default-filled output failed: %v (wire=%x)", err, buf)
		}
		if len(rest) != 0 {
			t.Fatalf("decode left %d trailing bytes (wire=%x)", len(rest), buf)
		}
		return out
	}

	t.Run("self_array", func(t *testing.T) {
		s := avro.MustParse(`{"type":"record","name":"R","fields":[
			{"name":"tag","type":"int"},
			{"name":"kids","type":{"type":"array","items":"R"},"default":[{"tag":9,"kids":[]}]}]}`)
		// The exact wire of the default-filled record: tag=1 (0x02), then
		// kids = [ R{tag:9,kids:[]} ] = count 1 (0x02), item tag=9 (0x12),
		// item kids empty (0x00), array terminator (0x00). The pre-fix bug
		// dropped the inner kids and outer terminator, emitting 0x02021200.
		buf := avrotest.MustAppendEncode(t, s, nil, map[string]any{"tag": int32(1)})
		if got, want := buf, []byte{0x02, 0x02, 0x12, 0x00, 0x00}; !reflect.DeepEqual(got, want) {
			t.Errorf("default-filled wire = %x, want %x", got, want)
		}
		out := roundTrip(t, s, map[string]any{"tag": int32(1)})
		kids, _ := out["kids"].([]any)
		if len(kids) != 1 {
			t.Fatalf("default kids = %#v, want one element", out["kids"])
		}
		if k0, _ := kids[0].(map[string]any); k0 == nil || k0["tag"].(int32) != 9 {
			t.Errorf("default kid = %#v, want {tag:9,kids:[]}", kids[0])
		}
		// Binary Encode must match what EncodeJSON (runtime re-encode, already
		// correct) produces for the same default-fill.
		jb := avrotest.MustEncodeJSON(t, s, map[string]any{"tag": int32(1)})
		if want := `{"tag":1,"kids":[{"tag":9,"kids":[]}]}`; string(jb) != want {
			t.Errorf("EncodeJSON = %s, want %s", jb, want)
		}
	})

	t.Run("self_map", func(t *testing.T) {
		s := avro.MustParse(`{"type":"record","name":"R","fields":[
			{"name":"tag","type":"int"},
			{"name":"m","type":{"type":"map","values":"R"},"default":{"k":{"tag":9,"m":{}}}}]}`)
		out := roundTrip(t, s, map[string]any{"tag": int32(1)})
		m, _ := out["m"].(map[string]any)
		v, _ := m["k"].(map[string]any)
		if v == nil || v["tag"].(int32) != 9 {
			t.Errorf("default m[k] = %#v, want {tag:9,m:{}}", m["k"])
		}
	})

	// Two-level nesting: the inner kids [{tag:8,kids:[]}] must survive. The
	// pre-fix bug encoded the item against the partial record (tag only), so
	// the 1- and 2-level defaults produced identical truncated bytes. This
	// subtest fails on the buggy code for a reason the 1-level case can't show.
	t.Run("self_array_two_levels", func(t *testing.T) {
		s := avro.MustParse(`{"type":"record","name":"R","fields":[
			{"name":"tag","type":"int"},
			{"name":"kids","type":{"type":"array","items":"R"},"default":[{"tag":9,"kids":[{"tag":8,"kids":[]}]}]}]}`)
		out := roundTrip(t, s, map[string]any{"tag": int32(1)})
		kids, _ := out["kids"].([]any)
		if len(kids) != 1 {
			t.Fatalf("level-1 kids = %#v, want one element", out["kids"])
		}
		k0, _ := kids[0].(map[string]any)
		if k0 == nil || k0["tag"].(int32) != 9 {
			t.Fatalf("level-1 kid = %#v, want tag 9", kids[0])
		}
		inner, _ := k0["kids"].([]any)
		if len(inner) != 1 {
			t.Fatalf("level-2 kids = %#v, want one element (pre-fix bug dropped it)", k0["kids"])
		}
		if k1, _ := inner[0].(map[string]any); k1 == nil || k1["tag"].(int32) != 8 {
			t.Errorf("level-2 kid = %#v, want tag 8", inner[0])
		}
	})

	// The recursive field is first, so the record has no prior fields when the
	// default is processed: the partial node is entirely empty.
	t.Run("self_array_recursive_field_first", func(t *testing.T) {
		s := avro.MustParse(`{"type":"record","name":"R","fields":[
			{"name":"kids","type":{"type":"array","items":"R"},"default":[{"kids":[]}]}]}`)
		out := roundTrip(t, s, map[string]any{})
		if kids, _ := out["kids"].([]any); len(kids) != 1 {
			t.Errorf("default kids = %#v, want one element", out["kids"])
		}
	})

	// Mutual recursion: Inner is built while Outer is still under construction,
	// and Inner.outers' default references Outer. This reaches the shared
	// in-construction set across the nested builder: Inner is built by a
	// nested builder, and Outer lives in the parent's set.
	t.Run("mutual_recursion", func(t *testing.T) {
		s := avro.MustParse(`{"type":"record","name":"Outer","fields":[
			{"name":"tag","type":"int"},
			{"name":"inner","type":{"type":"record","name":"Inner","fields":[
				{"name":"outers","type":{"type":"array","items":"Outer"},"default":[{"tag":7,"inner":{"outers":[]}}]}]}}]}`)
		out := roundTrip(t, s, map[string]any{"tag": int32(1), "inner": map[string]any{}})
		inner, _ := out["inner"].(map[string]any)
		outers, _ := inner["outers"].([]any)
		if len(outers) != 1 {
			t.Fatalf("inner.outers default = %#v, want one element", inner["outers"])
		}
		if o0, _ := outers[0].(map[string]any); o0 == nil || o0["tag"].(int32) != 7 {
			t.Errorf("inner.outers[0] = %#v, want {tag:7,...}", outers[0])
		}
	})

	// Controls: shapes the deferral must NOT break.
	t.Run("self_array_empty_default", func(t *testing.T) {
		s := avro.MustParse(`{"type":"record","name":"R","fields":[
			{"name":"tag","type":"int"},
			{"name":"kids","type":{"type":"array","items":"R"},"default":[]}]}`)
		out := roundTrip(t, s, map[string]any{"tag": int32(1)})
		if kids, _ := out["kids"].([]any); len(kids) != 0 {
			t.Errorf("empty default kids = %#v, want empty", out["kids"])
		}
	})

	t.Run("self_nullunion_default_null", func(t *testing.T) {
		s := avro.MustParse(`{"type":"record","name":"R","fields":[
			{"name":"tag","type":"int"},
			{"name":"kids","type":["null",{"type":"array","items":"R"}],"default":null}]}`)
		out := roundTrip(t, s, map[string]any{"tag": int32(1)})
		if out["kids"] != nil {
			t.Errorf("null default kids = %#v, want nil", out["kids"])
		}
	})

	// Non-recursive array-of-record default (a backward reference to a complete
	// type) must still round-trip. It was correct before and after the fix.
	t.Run("non_recursive_still_works", func(t *testing.T) {
		s := avro.MustParse(`{"type":"record","name":"R","fields":[
			{"name":"tag","type":"int"},
			{"name":"kids","type":{"type":"array","items":{"type":"record","name":"Inner","fields":[{"name":"x","type":"int"}]}},"default":[{"x":5}]}]}`)
		out := roundTrip(t, s, map[string]any{"tag": int32(1)})
		kids, _ := out["kids"].([]any)
		if len(kids) != 1 {
			t.Fatalf("default kids = %#v, want one element", out["kids"])
		}
		if k0, _ := kids[0].(map[string]any); k0 == nil || k0["x"].(int32) != 5 {
			t.Errorf("default kid = %#v, want {x:5}", kids[0])
		}
	})
}

// A default with no finite encoding, a required field whose default recurses
// into its own type, must be rejected at Parse: encodeDefaultDepth fills absent
// nested fields from their own defaults, unlike resolveDefault, which skips
// them. Without a bound that recursion overflows the goroutine stack and the
// process dies, and where each level tries another branch of a union, it never
// returns. Where the recursion goes through a union, data can have a value that
// ends, so the schema parses, and whatever fills the default is an error.
// A default that nests through unions and ends must parse, in work that grows
// with its text: a walk that repeats the work below each union, or for each
// branch, does not finish at this depth.
func TestMatrix_InfiniteRecursiveDefaultRejected(t *testing.T) {
	nested := strings.Repeat(`{"n":`, 200) + `%s` + strings.Repeat(`}`, 200)
	tagged := strings.Repeat(`{"n":`, 200) + `{"n":null,"v":"x"}` + strings.Repeat(`,"v":"x"}`, 200)
	for _, c := range []struct {
		name, schema string
		want         string // of the default: "ends", "refused", or JSON data that sets the field
	}{
		{"self_record", `{"type":"record","name":"R","fields":[
			{"name":"self","type":"R","default":{}}]}`, "refused"},
		{"self_array", `{"type":"record","name":"R","fields":[
			{"name":"kids","type":{"type":"array","items":"R"},"default":[{}]}]}`, "refused"},
		{"self_map", `{"type":"record","name":"R","fields":[
			{"name":"m","type":{"type":"map","values":"R"},"default":{"k":{}}}]}`, "refused"},
		// Two keys, which the encode in key order meets after map order fails.
		{"self_map_two_keys", `{"type":"record","name":"R","fields":[
			{"name":"m","type":{"type":"map","values":"R"},"default":{"j":{},"k":{}}}]}`, "refused"},
		{"mutual", `{"type":"record","name":"A","fields":[
			{"name":"b","type":{"type":"record","name":"B","fields":[
				{"name":"a","type":"A","default":{}}]},"default":{}}]}`, "refused"},
		{"union, both branches", `{"type":"record","name":"R","fields":[
			{"name":"f","type":["R",{"type":"record","name":"S","fields":[
				{"name":"g","type":"R","default":{}}]}],"default":{}}]}`, "{}"},
		{"union, both branches through unions", `{"type":"record","name":"R","fields":[
			{"name":"a","type":["R",{"type":"record","name":"S","fields":[
				{"name":"a","type":["R","S"],"default":{}}]}],"default":{}}]}`, "{}"},
		{"union, a later branch ends", `{"type":"record","name":"R","fields":[
			{"name":"f","type":["R",{"type":"map","values":"int"}],"default":{}}]}`, `{"f":{"map":{"k":1}}}`},
		{"union, the first branch lacks a field", `{"type":"record","name":"R","fields":[
			{"name":"f","type":["R",{"type":"map","values":"int"}],"default":{}},{"name":"g","type":"int"}]}`, "ends"},
		{"union, null ends it", `{"type":"record","name":"R","fields":[
			{"name":"f","type":["null","R"],"default":{}}]}`, `{"f":null}`},
		{"union, a null default ends it", `{"type":"record","name":"R","fields":[
			{"name":"f","type":["null","R"],"default":null}]}`, "ends"},
		{"nested 200 deep", `{"type":"record","name":"T","fields":[{"name":"f","type":{"type":"record","name":"N","fields":[
			{"name":"n","type":["null","N"]}]},"default":` + fmt.Sprintf(nested, "null") + `}]}`, "ends"},
		{"nested 200 deep, and the first branch fails after its nested field", `{"type":"record","name":"T","fields":[{"name":"f","type":[
			{"type":"record","name":"A","fields":[{"name":"n","type":["null","A",{"type":"record","name":"B","fields":[{"name":"n","type":["null","A","B"]},{"name":"v","type":"string"}]}]},{"name":"v","type":"int"}]},"B"],
			"default":` + tagged + `}]}`, "ends"},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, err := avro.Parse(c.schema)
			if (err == nil) != (c.want != "refused") {
				t.Fatalf("Parse: %v, want %s", err, c.want)
			}
			if c.want == "refused" {
				return
			}
			if c.want != "ends" {
				none := map[string]any{}
				if b, err := s.Encode(none); err == nil {
					t.Errorf("Encode filled a default that has no end with %d bytes", len(b))
				}
				if b, err := s.EncodeJSON(none); err == nil {
					t.Errorf("EncodeJSON filled a default that has no end with %d bytes", len(b))
				}
				if err := s.DecodeJSON([]byte("{}"), new(any)); err == nil {
					t.Error("DecodeJSON filled a default that has no end")
				}
				if _, err := avro.Resolve(avro.MustParse(`{"type":"record","name":"R","fields":[]}`), s); err == nil {
					t.Error("Resolve filled a default that has no end")
				}
				if c.want == "{}" {
					return // no value of the field ends
				}
				var set, back any
				if err := s.DecodeJSON([]byte(c.want), &set, avro.TaggedUnions()); err != nil {
					t.Fatal(err)
				}
				if js := avrotest.MustAppendEncodeJSON(t, s, nil, set, avro.TaggedUnions()); string(js) != c.want {
					t.Errorf("data that sets the field: got %s, want %s", js, c.want)
				}
				if _, err := s.Decode(avrotest.MustAppendEncode(t, s, nil, set), &back, avro.TaggedUnions()); err != nil || !reflect.DeepEqual(set, back) {
					t.Errorf("data that sets the field: got %v, %v, want %v", back, err, set)
				}
				return
			}
			v := map[string]any{"g": 1}
			bin := avrotest.MustAppendEncode(t, s, nil, v)
			js := avrotest.MustAppendEncodeJSON(t, s, nil, v, avro.TaggedUnions())
			var fromBin, fromJSON any
			if _, err := s.Decode(bin, &fromBin); err != nil {
				t.Fatal(err)
			}
			if err := s.DecodeJSON(js, &fromJSON); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(fromBin, fromJSON) {
				t.Errorf("the default is %v in binary and %v in JSON", fromBin, fromJSON)
			}
		})
	}
}

// defaultGen writes random types and defaults for TestGenerative_Defaults.
// Records refer to each other and to themselves, and their fields have
// defaults, so a default can fill itself in without end.
type defaultGen struct {
	*rand.Rand

	used [3]bool // whether each named record is defined already
}

func (g *defaultGen) typ(depth int, inUnion bool) string {
	if n := g.IntN(10); depth > 0 && n < 4 {
		i := g.IntN(len(g.used))
		if g.used[i] {
			return fmt.Sprintf(`"R%d"`, i)
		}
		g.used[i] = true
		fields := make([]string, g.IntN(3))
		for k := range fields {
			fields[k] = g.field(string(rune('a'+k)), depth-1)
		}
		return fmt.Sprintf(`{"type":"record","name":"R%d","fields":[%s]}`, i, strings.Join(fields, ","))
	} else if depth > 0 && n == 4 {
		return `{"type":"array","items":` + g.typ(depth-1, false) + `}`
	} else if depth > 0 && n == 5 {
		return `{"type":"map","values":` + g.typ(depth-1, false) + `}`
	} else if depth > 0 && n < 9 && !inUnion {
		b := make([]string, 2+g.IntN(2))
		for k := range b {
			b[k] = g.typ(depth-1, true)
		}
		return "[" + strings.Join(b, ",") + "]"
	}
	return []string{`"null"`, `"int"`, `"long"`, `"float"`, `"double"`, `"string"`, `"bytes"`, `"boolean"`}[g.IntN(8)]
}

func (g *defaultGen) field(name string, depth int) string {
	f := fmt.Sprintf(`{"name":%q,"type":%s`, name, g.typ(depth, false))
	if g.IntN(4) > 0 {
		f += `,"default":` + g.value(3)
	}
	return f + "}"
}

func (g *defaultGen) value(depth int) string {
	switch n := g.IntN(12); {
	case depth > 0 && n < 5:
		kv := make([]string, g.IntN(3))
		for k := range kv {
			kv[k] = fmt.Sprintf(`"%c":%s`, 'a'+k, g.value(depth-1))
		}
		return "{" + strings.Join(kv, ",") + "}"
	case depth > 0 && n == 5:
		return "[" + g.value(depth-1) + "]"
	}
	return []string{"null", "null", "5", "5.5", "3000000000", `"x"`, `"5"`, "true"}[g.IntN(8)]
}

// Each random schema parses or is refused, and never runs on. Where it parses,
// the binary default, the JSON default, and the default that Root reports and
// Schema writes back are one value. Where the field is a union, that value is
// in the first branch that takes the default, so a field of an earlier branch
// alone refuses it. Where the default has no end, nothing fills it.
func TestGenerative_Defaults(t *testing.T) {
	parsed, unions, endless := 0, 0, 0
	for seed := range uint64(30000) {
		g := &defaultGen{Rand: rand.New(rand.NewPCG(seed, 0xdef))}
		def := g.value(3)
		branches := []string{g.typ(3, false)}
		if strings.HasPrefix(branches[0], "[") {
			continue // the branches below are the top union
		}
		for range g.IntN(3) {
			branches = append(branches, g.typ(3, true))
		}
		typ := branches[0]
		if len(branches) > 1 {
			typ = "[" + strings.Join(branches, ",") + "]"
		}
		schema := func(typ string) string {
			return `{"type":"record","name":"T","fields":[{"name":"f","type":` + typ + `,"default":` + def + `}]}`
		}
		s, err := avro.Parse(schema(typ))
		if err != nil {
			continue
		}
		parsed++
		empty := map[string]any{}
		if _, err := s.Encode(empty); err != nil {
			// Its record refers to itself, or we would have the bytes.
			_, jerr := s.EncodeJSON(empty)
			derr := s.DecodeJSON([]byte("{}"), new(any))
			_, rerr := avro.Resolve(avro.MustParse(`{"type":"record","name":"T","fields":[]}`), s)
			for name, err := range map[string]error{"Encode": err, "EncodeJSON": jerr, "DecodeJSON": derr, "Resolve": rerr} {
				if err == nil || !strings.Contains(err.Error(), "recursion limit") {
					t.Errorf("seed %d: %s: %s filled a default that has no end: %v", seed, s, name, err)
				}
			}
			endless++
			continue
		}
		bin := avrotest.MustAppendEncode(t, s, nil, empty)
		js := avrotest.MustAppendEncodeJSON(t, s, nil, empty, avro.TaggedUnions())
		var fromBin, fromJSON any
		if _, err := s.Decode(bin, &fromBin); err != nil {
			t.Fatalf("seed %d: %s: decoding the default: %v", seed, s, err)
		}
		if err := s.DecodeJSON(js, &fromJSON); err != nil {
			t.Fatalf("seed %d: %s: decoding the JSON default %s: %v", seed, s, js, err)
		}
		if !reflect.DeepEqual(fromBin, fromJSON) {
			t.Errorf("seed %d: %s: binary default %v, JSON default %s", seed, s, fromBin, js)
		}
		var fromRebuilt any
		if rebuilt, err := s.Root().Schema(); err != nil {
			t.Errorf("seed %d: %s: Root().Schema(): %v", seed, s, err)
		} else if _, err := s.Decode(avrotest.MustAppendEncode(t, rebuilt, nil, empty), &fromRebuilt); err != nil || !reflect.DeepEqual(fromBin, fromRebuilt) {
			t.Errorf("seed %d: %s: the default is %v, and after Root().Schema() %v: %v", seed, s, fromBin, fromRebuilt, err)
		}
		if len(branches) == 1 {
			continue
		}
		unions++
		for i, b := range branches[:bin[0]/2] {
			// A branch can name a record that another defines, and a string
			// is a float only outside a union.
			alone, err := avro.Parse(schema(b))
			if err == nil && !(strings.HasPrefix(def, `"`) && (b == `"float"` || b == `"double"`)) {
				t.Errorf("seed %d: %s: the default is in branch %d, and branch %d alone takes it: %s", seed, s, bin[0]/2, i, alone)
			}
		}
	}
	if parsed < 2000 || unions < 1000 || endless == 0 {
		t.Errorf("only %d schemas parsed, %d with a union, %d with a default that has no end", parsed, unions, endless)
	}
}

// SchemaField.Default's documented contract: union defaults pick the first
// branch that accepts the value, and the Go type names the branch that was
// chosen. Take a union whose first branch is a name-referenced enum followed
// by a bytes branch. A valid-member string default must surface as a Go
// string (the enum branch), not as []byte (the bytes branch). That matches
// the wire encoder/decoder, which fills the enum branch. An inline enum
// already behaves correctly, and the name-referenced enum must too.
func TestRegression_NameRefEnumUnionDefaultMetadata(t *testing.T) {
	// wireBranchByte encodes a record omitting the union field so its default
	// fills, then returns the union branch index byte the wire chose.
	wireBranchByte := func(t *testing.T, s *avro.Schema, omitField string, present map[string]any) byte {
		buf := avrotest.MustAppendEncode(t, s, nil, present)
		// The enum-typed "def" field encodes first as a single ordinal byte
		// (0x00 for symbol "A"). The union field's default follows.
		return buf[1]
	}

	t.Run("name_ref_enum_member_default_picks_enum", func(t *testing.T) {
		s := avro.MustParse(`{"type":"record","name":"R","fields":[
			{"name":"def","type":{"type":"enum","name":"E","symbols":["A","B"]}},
			{"name":"f","type":["E","bytes"],"default":"A"}
		]}`)
		if b := wireBranchByte(t, s, "f", map[string]any{"def": "A"}); b != 0x00 {
			t.Fatalf("wire f-default branch byte = 0x%02x, want 0x00 (enum)", b)
		}
		if d := s.Root().Fields[1].Default; !isStr(d) {
			t.Errorf("Root().Fields[1].Default = %T %#v, want string (enum branch, matching wire)", d, d)
		}
	})

	// Boundary: a non-member default ("Z") is rejected by the enum branch on
	// both surfaces, so both pick the later bytes branch: metadata []byte.
	t.Run("name_ref_enum_non_member_default_picks_bytes", func(t *testing.T) {
		s := avro.MustParse(`{"type":"record","name":"R","fields":[
			{"name":"def","type":{"type":"enum","name":"E","symbols":["A","B"]}},
			{"name":"f","type":["E","bytes"],"default":"Z"}
		]}`)
		if b := wireBranchByte(t, s, "f", map[string]any{"def": "A"}); b != 0x02 {
			t.Fatalf("wire f-default branch byte = 0x%02x, want 0x02 (bytes)", b)
		}
		if d := s.Root().Fields[1].Default; !isBytes(d) {
			t.Errorf("Root().Fields[1].Default = %T %#v, want []byte (bytes branch, matching wire)", d, d)
		}
	})

	// Boundary: the inline-enum form (no name reference) was already correct
	// and must stay correct.
	t.Run("inline_enum_member_default_picks_enum", func(t *testing.T) {
		s := avro.MustParse(`{"type":"record","name":"R","fields":[
			{"name":"f","type":[{"type":"enum","name":"E","symbols":["A","B"]},"bytes"],"default":"A"}
		]}`)
		if d := s.Root().Fields[0].Default; !isStr(d) {
			t.Errorf("inline enum: Default = %T %#v, want string", d, d)
		}
	})
}

func isStr(v any) bool   { _, ok := v.(string); return ok }
func isBytes(v any) bool { _, ok := v.([]byte); return ok }

// A union field whose first branch is a forward reference can carry a default
// that matches that branch. The default validator walks node.branches, and a
// nil forward-ref branch made it report "no branch matched". That rejected a
// schema byte-equivalent to a backward-ordered one that parses. Here we pin
// that field order does not change acceptance.
func TestRegression_ForwardRefUnionDefaultParses(t *testing.T) {
	const forward = `{"type":"record","name":"R","fields":[
	  {"name":"u","type":["E","string"],"default":"A"},
	  {"name":"e","type":{"type":"enum","name":"E","symbols":["A","B"]}}]}`
	const backward = `{"type":"record","name":"R","fields":[
	  {"name":"e","type":{"type":"enum","name":"E","symbols":["A","B"]}},
	  {"name":"u","type":["E","string"],"default":"A"}]}`
	if _, err := avro.Parse(backward); err != nil {
		t.Fatalf("backward-ordered control should parse: %v", err)
	}
	sf, err := avro.Parse(forward)
	if err != nil {
		t.Fatalf("forward-ref union default should parse (byte-equivalent to backward): %v", err)
	}
	// The default "A" resolves to the enum branch; it surfaces in metadata.
	if got := sf.Root().Fields[0].Default; !isStr(got) || got.(string) != "A" {
		t.Fatalf("union default = %#v, want \"A\"", got)
	}
}

// ---------- negative_zero_default_test.go ----------

// doubleDefaultWireSignbit encodes the auto-filled single-double-field default
// and reports whether the wire double has its IEEE sign bit set.
func doubleDefaultWireSignbit(t *testing.T, s *avro.Schema) bool {
	t.Helper()
	wire, err := s.Encode(map[string]any{})
	if err != nil {
		t.Fatalf("encode default-fill: %v", err)
	}
	if len(wire) != 8 {
		t.Fatalf("expected 8 wire bytes for one double field, got %d (%x)", len(wire), wire)
	}
	return wire[7]&0x80 != 0 // little-endian double: sign bit in the top byte
}

// A zero default keeps its sign on the wire, in Root, and through the rebuild,
// in either syntax. An integer-syntax "-0" is -0.0 in all three.
func TestNegativeZeroDefaultSignbit(t *testing.T) {
	for _, c := range []struct {
		lit string
		neg bool
	}{{"0.0", false}, {"0", false}, {"-0.0", true}, {"-0", true}} {
		s := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"d","type":"double","default":` + c.lit + `}]}`)
		if got := doubleDefaultWireSignbit(t, s); got != c.neg {
			t.Errorf("%s: wire sign bit = %v, want %v", c.lit, got, c.neg)
		}
		if got := math.Signbit(s.Root().Fields[0].Default.(float64)); got != c.neg {
			t.Errorf("%s: Root sign bit = %v, want %v", c.lit, got, c.neg)
		}
		rebuilt, err := s.Root().Schema()
		if err != nil {
			t.Fatalf("%s: rebuild: %v", c.lit, err)
		}
		if got := doubleDefaultWireSignbit(t, rebuilt); got != c.neg {
			t.Errorf("%s: rebuilt wire sign bit = %v, want %v", c.lit, got, c.neg)
		}
	}
}

// ---------- flat_field_lift_test.go ----------

// The flat (goavro-style) field format puts a complex kind's defining key on
// the field object alongside a bare string type. The defining key is one of
// symbols / items / values / fields / size. The wire parser lifts those keys
// into a nested type definition (afieldFromAny). The metadata walker
// applies the same lift through the same shared helpers, so Root() describes
// the post-lift schema. Here we drive that contract as a matrix:
//
//   - TestMatrix_FlatFieldLift: kind x namespace-mode. Per cell, the flat form
//     and its handwritten nested twin are wire-identical, Canonical + Rabin
//     alike. The lift lives entirely in the parser, so the metadata walk must
//     not affect the wire tree. Root()'s type node carries the name and the
//     defining content, and routed keys do NOT appear in SchemaField.Props.
//     Root().Schema() rebuilds canonical-identically, and the rebuild's wire
//     matches.
//   - TestMatrix_FlatFieldLiftLogicals: logicalType / precision / scale route
//     into the lifted type.
//   - TestMatrix_FlatFieldLiftNameRefDefaults: a lifted named type is registered
//     in the metadata name table. Name-referencing fields' defaults then coerce
//     per the SchemaField.Default contract, across sibling / cross-record
//     diamond / recursive / SchemaCache cross-parse shapes.
//   - TestMatrix_FlatFieldLiftNoLiftParity: the boundary cases where the lift
//     must NOT fire, on either side. Parser and metadata walker share one
//     predicate, so a field the wire treats as a name reference is never
//     half-lifted in the metadata tree.
//   - TestMatrix_FlatFieldLiftDegenerate: degenerate-cardinality content lifts
//     and round-trips like any other.
func TestMatrix_FlatFieldLift(t *testing.T) {
	type kindCell struct {
		kind      string // SchemaNode.Type expected on the lifted node
		fieldName string
		flatAttrs string // the defining attrs as written on the flat field
		dflt      string // the field's default as written
		named     bool
		datum     map[string]any
		check     func(t *testing.T, f avro.SchemaField)
	}
	cells := []kindCell{
		{
			kind: "enum", fieldName: "E",
			flatAttrs: `"symbols":["A","B"]`,
			dflt:      `"B"`,
			named:     true,
			datum:     map[string]any{"E": "A"},
			check: func(t *testing.T, f avro.SchemaField) {
				if len(f.Type.Symbols) != 2 || f.Type.Symbols[0] != "A" {
					t.Errorf("Symbols = %v, want [A B]", f.Type.Symbols)
				}
			},
		},
		{
			kind: "fixed", fieldName: "F",
			flatAttrs: `"size":4`,
			dflt:      `"abcd"`,
			named:     true,
			datum:     map[string]any{"F": []byte("abcd")},
			check: func(t *testing.T, f avro.SchemaField) {
				if f.Type.Size != 4 {
					t.Errorf("Size = %d, want 4", f.Type.Size)
				}
			},
		},
		{
			kind: "array", fieldName: "A",
			flatAttrs: `"items":"int"`,
			dflt:      `[1]`,
			datum:     map[string]any{"A": []int32{1, 2}},
			check: func(t *testing.T, f avro.SchemaField) {
				if f.Type.Items == nil || f.Type.Items.Type != "int" {
					t.Errorf("Items = %+v, want int", f.Type.Items)
				}
			},
		},
		{
			kind: "map", fieldName: "M",
			flatAttrs: `"values":"long"`,
			dflt:      `{"k":5}`,
			datum:     map[string]any{"M": map[string]int64{"k": 5}},
			check: func(t *testing.T, f avro.SchemaField) {
				if f.Type.Values == nil || f.Type.Values.Type != "long" {
					t.Errorf("Values = %+v, want long", f.Type.Values)
				}
			},
		},
		{
			kind: "record", fieldName: "Sub",
			flatAttrs: `"fields":[{"name":"x","type":"int"}]`,
			dflt:      `{"x":1}`,
			named:     true,
			datum:     map[string]any{"Sub": map[string]any{"x": int32(9)}},
			check: func(t *testing.T, f avro.SchemaField) {
				if len(f.Type.Fields) != 1 || f.Type.Fields[0].Name != "x" {
					t.Errorf("Fields = %+v, want [x]", f.Type.Fields)
				}
			},
		},
		{
			kind: "error", fieldName: "Sub",
			flatAttrs: `"fields":[{"name":"x","type":"int"}]`,
			dflt:      `{"x":1}`,
			named:     true,
			datum:     map[string]any{"Sub": map[string]any{"x": int32(9)}},
			check: func(t *testing.T, f avro.SchemaField) {
				if len(f.Type.Fields) != 1 || f.Type.Fields[0].Name != "x" {
					t.Errorf("Fields = %+v, want [x]", f.Type.Fields)
				}
			},
		},
	}

	type nsMode struct {
		name     string
		rootNS   string // "namespace" attr on the enclosing record, "" = none
		fieldNS  string // explicit "namespace" attr on the flat field, "" = none
		expectNS string // expected SchemaNode.Namespace on a lifted NAMED type
	}
	modes := []nsMode{
		{name: "ns-absent"},
		{name: "ns-inherited", rootNS: "q", expectNS: "q"},
		{name: "ns-explicit", rootNS: "q", fieldNS: "x.y", expectNS: "x.y"},
	}

	for _, c := range cells {
		for _, m := range modes {
			if m.fieldNS != "" && !c.named {
				// An explicit namespace on an unnamed flat kind is not
				// propagated by the lift (the wire parser drops it). We pin
				// the as-written-fidelity half separately in
				// TestMatrix_FlatFieldLiftNoLiftParity.
				continue
			}
			t.Run(c.kind+"/"+m.name, func(t *testing.T) {
				rootAttr, twinTypeNS := "", ""
				if m.rootNS != "" {
					rootAttr = fmt.Sprintf(`"namespace":%q,`, m.rootNS)
				}
				fieldAttr := ""
				if m.fieldNS != "" {
					fieldAttr = fmt.Sprintf(`"namespace":%q,`, m.fieldNS)
					twinTypeNS = fieldAttr
				}
				// Every flat cell carries a doc and a custom property, so the
				// cell also pins their routing. Both belong to the type, as
				// the wire lift routes them. The default and the order belong
				// to the field.
				flat := fmt.Sprintf(
					`{"type":"record","name":"R",%s"fields":[{"name":%q,"type":%q,%s%s,"doc":"d","x-tag":"v","default":%s,"order":"descending"}]}`,
					rootAttr, c.fieldName, c.kind, fieldAttr, c.flatAttrs, c.dflt)
				var twinType string
				if c.named {
					twinType = fmt.Sprintf(`{"type":%q,"name":%q,%s%s,"doc":"d","x-tag":"v"}`,
						c.kind, c.fieldName, twinTypeNS, c.flatAttrs)
				} else {
					twinType = fmt.Sprintf(`{"type":%q,%s,"doc":"d","x-tag":"v"}`, c.kind, c.flatAttrs)
				}
				nested := fmt.Sprintf(
					`{"type":"record","name":"R",%s"fields":[{"name":%q,"type":%s,"default":%s,"order":"descending"}]}`,
					rootAttr, c.fieldName, twinType, c.dflt)

				sFlat, err := avro.Parse(flat)
				if err != nil {
					t.Fatalf("Parse flat: %v", err)
				}
				sNested, err := avro.Parse(nested)
				if err != nil {
					t.Fatalf("Parse nested twin: %v", err)
				}

				// Wire-tree guard: the lift is a parse-time transform. The
				// flat form and the handwritten nested twin are one schema,
				// canonical form and Rabin fingerprint byte-identical.
				if !bytes.Equal(sFlat.Canonical(), sNested.Canonical()) {
					t.Fatalf("canonical(flat) != canonical(nested):\n %s\n %s",
						sFlat.Canonical(), sNested.Canonical())
				}
				if !bytes.Equal(sFlat.Fingerprint(avro.NewRabin()), sNested.Fingerprint(avro.NewRabin())) {
					t.Fatal("rabin(flat) != rabin(nested)")
				}

				root := sFlat.Root()
				f := root.Fields[0]
				if f.Type.Type != c.kind {
					t.Fatalf("Type.Type = %q, want %q", f.Type.Type, c.kind)
				}
				if c.named {
					if f.Type.Name != c.fieldName {
						t.Errorf("Type.Name = %q, want %q", f.Type.Name, c.fieldName)
					}
					if f.Type.Namespace != m.expectNS {
						t.Errorf("Type.Namespace = %q, want %q", f.Type.Namespace, m.expectNS)
					}
				}
				c.check(t, f)
				// Routed keys belong to the type, not the field. The doc and
				// the custom property surface on the type node, and the
				// field's own Props are empty.
				if f.Doc != "" {
					t.Errorf("field Doc = %q, want empty (routed to the type)", f.Doc)
				}
				if f.Type.Doc != "d" {
					t.Errorf("Type.Doc = %q, want %q", f.Type.Doc, "d")
				}
				if got := f.Type.Props["x-tag"]; got != "v" {
					t.Errorf("Type.Props[x-tag] = %v, want v", got)
				}
				if len(f.Props) != 0 {
					t.Errorf("field Props = %v, want empty (all keys routed)", f.Props)
				}
				if !f.HasDefault || f.Order != "descending" {
					t.Errorf("field HasDefault = %v, Order = %q; want true and descending", f.HasDefault, f.Order)
				}
				_, typeDefault := f.Type.Props["default"]
				_, typeOrder := f.Type.Props["order"]
				if typeDefault || typeOrder || f.Type.HasEnumDefault {
					t.Errorf("a field-only key reached the type: Props = %v, HasEnumDefault = %v", f.Type.Props, f.Type.HasEnumDefault)
				}

				rebuilt, err := root.Schema()
				if err != nil {
					t.Fatalf("Root().Schema(): %v", err)
				}
				if !bytes.Equal(rebuilt.Canonical(), sFlat.Canonical()) {
					t.Fatalf("canonical(rebuilt) != canonical(flat):\n %s\n %s",
						rebuilt.Canonical(), sFlat.Canonical())
				}

				wantWire, err := sFlat.Encode(c.datum)
				if err != nil {
					t.Fatalf("Encode flat: %v", err)
				}
				gotWire, err := rebuilt.Encode(c.datum)
				if err != nil {
					t.Fatalf("Encode rebuilt: %v", err)
				}
				if !bytes.Equal(wantWire, gotWire) {
					t.Fatalf("wire mismatch: flat %x, rebuilt %x", wantWire, gotWire)
				}
			})
		}
	}
}

// logicalType / precision / scale on a flat fixed field route into the
// lifted type definition. They are type attributes, exactly as the wire
// lift routes them, and the logical is live on both the original and the
// rebuilt schema.
func TestMatrix_FlatFieldLiftLogicals(t *testing.T) {
	t.Run("duration", func(t *testing.T) {
		s, err := avro.Parse(`{"type":"record","name":"R","fields":[
			{"name":"D","type":"fixed","size":12,"logicalType":"duration"}]}`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		root := s.Root()
		f := root.Fields[0]
		if f.Type.LogicalType != "duration" || f.Type.Size != 12 || f.Type.Name != "D" {
			t.Fatalf("lifted duration fixed: %+v", f.Type)
		}
		if len(f.Props) != 0 {
			t.Fatalf("field Props = %v, want empty", f.Props)
		}
		rebuilt, err := root.Schema()
		if err != nil {
			t.Fatalf("Root().Schema(): %v", err)
		}
		if !bytes.Equal(rebuilt.Canonical(), s.Canonical()) {
			t.Fatal("canonical mismatch")
		}
		datum := map[string]any{"D": avro.Duration{Months: 1, Days: 2, Milliseconds: 3}}
		want, err := s.Encode(datum)
		if err != nil {
			t.Fatalf("Encode flat: %v", err)
		}
		got, err := rebuilt.Encode(datum)
		if err != nil {
			t.Fatalf("Encode rebuilt: %v", err)
		}
		if !bytes.Equal(want, got) {
			t.Fatalf("wire mismatch: %x vs %x", want, got)
		}
	})
	t.Run("decimal", func(t *testing.T) {
		s, err := avro.Parse(`{"type":"record","name":"R","fields":[
			{"name":"C","type":"fixed","size":8,"logicalType":"decimal","precision":4,"scale":2}]}`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		root := s.Root()
		f := root.Fields[0]
		if f.Type.LogicalType != "decimal" || f.Type.Precision != 4 || f.Type.Scale != 2 || f.Type.Size != 8 {
			t.Fatalf("lifted decimal fixed: %+v", f.Type)
		}
		if len(f.Props) != 0 {
			t.Fatalf("field Props = %v, want empty", f.Props)
		}
		rebuilt, err := root.Schema()
		if err != nil {
			t.Fatalf("Root().Schema(): %v", err)
		}
		if !bytes.Equal(rebuilt.Canonical(), s.Canonical()) {
			t.Fatal("canonical mismatch")
		}
		datum := map[string]any{"C": big.NewRat(123, 100)}
		want, err := s.Encode(datum)
		if err != nil {
			t.Fatalf("Encode flat: %v", err)
		}
		got, err := rebuilt.Encode(datum)
		if err != nil {
			t.Fatalf("Encode rebuilt: %v", err)
		}
		if !bytes.Equal(want, got) {
			t.Fatalf("wire mismatch: %x vs %x", want, got)
		}
	})
}

// A lifted named type carries the field's name, so it registers in the
// metadata name table exactly like a nested-form definition. Fields that
// reference it by name coerce their defaults per the SchemaField.Default
// contract ("bytes and fixed schemas give []byte"; enum defaults stay the
// member string). Reference shapes: same-record sibling, cross-record
// diamond, recursive self-reference, and a SchemaCache cross-parse
// reference. That last one travels via the cache's self-containment splice
// in nested form.
func TestMatrix_FlatFieldLiftNameRefDefaults(t *testing.T) {
	t.Run("sibling-fixed", func(t *testing.T) {
		s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[
			{"name":"F","type":"fixed","size":4},
			{"name":"F2","type":"F","default":"abcd"}]}`)
		b, ok := s.Root().Fields[1].Default.([]byte)
		if !ok || string(b) != "abcd" {
			t.Fatalf("F2 default = %T(%v), want []byte(abcd)", s.Root().Fields[1].Default, s.Root().Fields[1].Default)
		}
	})
	t.Run("sibling-enum", func(t *testing.T) {
		// Contract row: an enum default is already the member string on
		// both surfaces, and the lift must leave it exactly as written.
		s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[
			{"name":"E","type":"enum","symbols":["A","B"]},
			{"name":"E2","type":"E","default":"A"}]}`)
		if got, ok := s.Root().Fields[1].Default.(string); !ok || got != "A" {
			t.Fatalf("E2 default = %T(%v), want string A", s.Root().Fields[1].Default, s.Root().Fields[1].Default)
		}
	})
	t.Run("diamond", func(t *testing.T) {
		// The flat definition lives inside one nested record; a second
		// nested record references it by name with a default.
		s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[
			{"name":"s1","type":{"type":"record","name":"Sub1","fields":[
				{"name":"F","type":"fixed","size":4}]}},
			{"name":"s2","type":{"type":"record","name":"Sub2","fields":[
				{"name":"f","type":"F","default":"wxyz"}]}}]}`)
		f := s.Root().Fields[1].Type.Fields[0]
		b, ok := f.Default.([]byte)
		if !ok || string(b) != "wxyz" {
			t.Fatalf("diamond ref default = %T(%v), want []byte(wxyz)", f.Default, f.Default)
		}
		root := s.Root()
		rebuilt := avrotest.MustNodeSchema(t, root)
		if !bytes.Equal(rebuilt.Canonical(), s.Canonical()) {
			t.Fatal("canonical mismatch")
		}
	})
	t.Run("recursive", func(t *testing.T) {
		// A flat-defined record that references itself through a union
		// branch. The lifted definition must be whole, so the self-reference
		// re-binds on the rebuilt schema.
		s, err := avro.Parse(`{"type":"record","name":"R","fields":[
			{"name":"Node","type":"record","fields":[
				{"name":"v","type":"int"},
				{"name":"next","type":["null","Node"],"default":null}]}]}`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		root := s.Root()
		node := root.Fields[0].Type
		if node.Name != "Node" || len(node.Fields) != 2 {
			t.Fatalf("lifted recursive record: %+v", node)
		}
		if br := node.Fields[1].Type.Branches; len(br) != 2 || br[1].Type != "Node" {
			t.Fatalf("self-reference branches: %+v", node.Fields[1].Type.Branches)
		}
		rebuilt, err := root.Schema()
		if err != nil {
			t.Fatalf("Root().Schema(): %v", err)
		}
		if !bytes.Equal(rebuilt.Canonical(), s.Canonical()) {
			t.Fatal("canonical mismatch")
		}
		datum := map[string]any{"Node": map[string]any{
			"v": int32(1), "next": map[string]any{"Node": map[string]any{"v": int32(2), "next": nil}},
		}}
		want, err := s.Encode(datum)
		if err != nil {
			t.Fatalf("Encode flat: %v", err)
		}
		got, err := rebuilt.Encode(datum)
		if err != nil {
			t.Fatalf("Encode rebuilt: %v", err)
		}
		if !bytes.Equal(want, got) {
			t.Fatalf("wire mismatch: %x vs %x", want, got)
		}
	})
	t.Run("schemacache-cross-parse", func(t *testing.T) {
		var c avro.SchemaCache
		w, err := c.Parse(`{"type":"record","name":"W","namespace":"x","fields":[
			{"name":"F","type":"fixed","size":4}]}`)
		if err != nil {
			t.Fatalf("cache Parse defining doc: %v", err)
		}
		v, err := c.Parse(`{"type":"record","name":"V","namespace":"x","fields":[
			{"name":"g","type":"F","default":"mnop"}]}`)
		if err != nil {
			t.Fatalf("cache Parse referencing doc: %v", err)
		}
		// The defining doc's lifted fixed inherits the record's namespace.
		fw := w.Root().Fields[0]
		if fw.Type.Name != "F" || fw.Type.Namespace != "x" || fw.Type.Size != 4 {
			t.Fatalf("flat-defined fixed across cache: %+v", fw.Type)
		}
		wr := w.Root()
		rw, err := wr.Schema()
		if err != nil {
			t.Fatalf("defining doc Root().Schema(): %v", err)
		}
		if !bytes.Equal(rw.Canonical(), w.Canonical()) {
			t.Fatal("defining doc canonical mismatch")
		}
		// The referencing doc received the definition via the cache's
		// self-containment splice (nested form), so its default coerces and
		// its own rebuild round-trips.
		fv := v.Root().Fields[0]
		b, ok := fv.Default.([]byte)
		if !ok || string(b) != "mnop" {
			t.Fatalf("cross-parse ref default = %T(%v), want []byte(mnop)", fv.Default, fv.Default)
		}
		vr := v.Root()
		rv, err := vr.Schema()
		if err != nil {
			t.Fatalf("referencing doc Root().Schema(): %v", err)
		}
		if !bytes.Equal(rv.Canonical(), v.Canonical()) {
			t.Fatal("referencing doc canonical mismatch")
		}
	})
}

// The boundary cases where the flat lift must NOT fire. The wire parser and
// the metadata walker share one predicate (flatFieldNeedsLift), so each cell
// asserts the two sides agree. One arm: the schema rejects at parse, so
// neither side ever lifts. The other: it parses with the field's stray keys
// preserved as-written in SchemaField.Props, and the rebuild is
// canonical-stable.
func TestMatrix_FlatFieldLiftNoLiftParity(t *testing.T) {
	t.Run("defining-key-absent", func(t *testing.T) {
		// A bare "enum" type with no defining key is not the flat format:
		// it is an (undefined) name reference, and rejects at parse.
		_, err := avro.Parse(`{"type":"record","name":"R","fields":[{"name":"e","type":"enum"}]}`)
		if err == nil {
			t.Fatal("Parse accepted a bare complex-kind type with no defining key")
		}
	})
	t.Run("wrong-kind-defining-key", func(t *testing.T) {
		// "items" defines arrays, not enums: the lift does not fire, so the
		// bare "enum" stays an undefined name reference.
		_, err := avro.Parse(`{"type":"record","name":"R","fields":[{"name":"e","type":"enum","items":"int"}]}`)
		if err == nil {
			t.Fatal("Parse accepted a mismatched defining key as a flat field")
		}
	})
	t.Run("object-type-never-lifts", func(t *testing.T) {
		// A nested type object is already a definition. A stray field-level
		// defining key alongside it is a custom field property on both
		// sides, never a lift input.
		s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[
			{"name":"e","type":{"type":"enum","name":"X","symbols":["A"]},"symbols":["B","C"]}]}`)
		f := s.Root().Fields[0]
		if f.Type.Name != "X" || len(f.Type.Symbols) != 1 {
			t.Fatalf("nested type mangled: %+v", f.Type)
		}
		if _, ok := f.Props["symbols"]; !ok {
			t.Fatalf("stray field-level symbols missing from Props: %v", f.Props)
		}
		root := s.Root()
		rebuilt := avrotest.MustNodeSchema(t, root)
		if !bytes.Equal(rebuilt.Canonical(), s.Canonical()) {
			t.Fatal("canonical mismatch")
		}
	})
	t.Run("name-ref-type-never-lifts", func(t *testing.T) {
		// A name reference with a stray defining key is a reference plus a
		// custom field property on both sides. "MyEnum" is not a liftable
		// kind name.
		s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[
			{"name":"d","type":{"type":"enum","name":"MyEnum","symbols":["B"]}},
			{"name":"e","type":"MyEnum","symbols":["Z"]}]}`)
		f := s.Root().Fields[1]
		if f.Type.Type != "MyEnum" {
			t.Fatalf("reference field type = %+v, want bare MyEnum ref", f.Type)
		}
		if _, ok := f.Props["symbols"]; !ok {
			t.Fatalf("stray symbols missing from Props: %v", f.Props)
		}
		root := s.Root()
		rebuilt := avrotest.MustNodeSchema(t, root)
		if !bytes.Equal(rebuilt.Canonical(), s.Canonical()) {
			t.Fatal("canonical mismatch")
		}
	})
	t.Run("primitive-type-never-lifts", func(t *testing.T) {
		s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[
			{"name":"p","type":"int","symbols":["A"]}]}`)
		f := s.Root().Fields[0]
		if f.Type.Type != "int" {
			t.Fatalf("field type = %+v, want int", f.Type)
		}
		if _, ok := f.Props["symbols"]; !ok {
			t.Fatalf("stray symbols missing from Props: %v", f.Props)
		}
		root := s.Root()
		rebuilt := avrotest.MustNodeSchema(t, root)
		if !bytes.Equal(rebuilt.Canonical(), s.Canonical()) {
			t.Fatal("canonical mismatch")
		}
	})
	t.Run("unnamed-explicit-namespace-stays-on-field", func(t *testing.T) {
		// The lift propagates "namespace" only for named kinds. On an
		// unnamed flat kind the wire parser drops it, and the metadata
		// walker preserves it as-written in the field's Props. The parser
		// ignores it on re-parse, so the rebuild is canonical-stable.
		s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[
			{"name":"a","type":"array","items":"int","namespace":"x.y"}]}`)
		f := s.Root().Fields[0]
		if f.Type.Type != "array" || f.Type.Items == nil {
			t.Fatalf("lifted array: %+v", f.Type)
		}
		if got := f.Props["namespace"]; got != "x.y" {
			t.Fatalf("field Props[namespace] = %v, want x.y", got)
		}
		root := s.Root()
		rebuilt := avrotest.MustNodeSchema(t, root)
		if !bytes.Equal(rebuilt.Canonical(), s.Canonical()) {
			t.Fatal("canonical mismatch")
		}
	})
}

// Degenerate-cardinality content lifts like any other. An empty symbols
// list is parseable: degenerate types parse, and no value of the enum can
// ever encode, but the schema itself round-trips. The lifted node plus its
// rebuild carry the empty list faithfully.
func TestMatrix_FlatFieldLiftDegenerate(t *testing.T) {
	s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[{"name":"E","type":"enum","symbols":[]}]}`)
	f := s.Root().Fields[0]
	if f.Type.Type != "enum" || f.Type.Name != "E" || f.Type.Symbols == nil || len(f.Type.Symbols) != 0 {
		t.Fatalf("lifted empty enum: %+v", f.Type)
	}
	root := s.Root()
	rebuilt := avrotest.MustNodeSchema(t, root)
	if !bytes.Equal(rebuilt.Canonical(), s.Canonical()) {
		t.Fatalf("canonical mismatch:\n %s\n %s", rebuilt.Canonical(), s.Canonical())
	}
}

// ---------- tag_contract_test.go ----------

// This file is the doc-contract net for doc.go's "# Struct tags" section: one
// oracle test per documented claim. That way the documented behavior and the
// implementation cannot drift, the class that produced the omitzero and embed
// bugs. Our oracle for the encode/decode claims is map[string]any, the
// separately-tested documented record encoding. We add a reflect/unsafe parity
// check, the unsafe path having its own field handling.
//
//   - avro:"name" / empty-name      -> TestTagContract_FieldNameMapping
//   - avro:"-" (exclude)            -> TestTagContract_ExcludeField
//   - avro:",inline"                -> TestTagContract_Inline
//   - avro:",omitzero"              -> TestMatrix_OmitzeroFillsSchemaDefault
//   - embedded inlining/precedence  -> embed_selection_test.go
//   - IsZero()                      -> ser_test.go / deser_test.go
//   - SchemaFor inference options   -> TestTagContract_SchemaForOptions

// encodeBoth returns the reflect-path wire (R value). It asserts the unsafe
// path (&R, addressable) produces the identical wire, catching a path that
// handles a tag differently (as the unsafe omitzero emit did).
func encodeBoth[T any](t *testing.T, s *avro.Schema, v T) []byte {
	t.Helper()
	valWire, err := s.AppendEncode(nil, v)
	if err != nil {
		t.Fatalf("encode value: %v", err)
	}
	ptrWire, err := s.AppendEncode(nil, &v)
	if err != nil {
		t.Fatalf("encode &value (unsafe path): %v", err)
	}
	if !bytes.Equal(valWire, ptrWire) {
		t.Fatalf("reflect vs unsafe path diverge: value=%x ptr=%x", valWire, ptrWire)
	}
	return valWire
}

// TestTagContract_FieldNameMapping: avro:"name" maps the Go field to that Avro
// field name, and an empty tag uses the Go field name. Oracle: a
// map[string]any keyed by the Avro names encodes to the same wire, and decode
// round-trips.
func TestTagContract_FieldNameMapping(t *testing.T) {
	type R struct {
		Renamed int32 `avro:"actualName"` // explicit name
		Plain   int32 // no tag -> Go field name "Plain"
	}
	s := avro.MustParse(`{"type":"record","name":"R","fields":[
		{"name":"actualName","type":"int"},{"name":"Plain","type":"int"}]}`)

	structWire := encodeBoth(t, s, R{Renamed: 7, Plain: 9})
	mapWire, err := s.AppendEncode(nil, map[string]any{"actualName": int32(7), "Plain": int32(9)})
	if err != nil {
		t.Fatalf("map encode: %v", err)
	}
	if !bytes.Equal(structWire, mapWire) {
		t.Errorf("name mapping != map oracle: struct=%x map=%x", structWire, mapWire)
	}

	var got R
	avrotest.MustDecode(t, s, structWire, &got)
	if got.Renamed != 7 || got.Plain != 9 {
		t.Errorf("decode round-trip: got %+v, want {7 9}", got)
	}
}

// TestTagContract_ExcludeField: avro:"-" excludes the field from the record on
// encode, decode, and SchemaFor. Oracle: a map with only the kept field.
func TestTagContract_ExcludeField(t *testing.T) {
	type R struct {
		Secret int32 `avro:"-"`    // excluded
		Kept   int32 `avro:"kept"` // present
	}
	s := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"kept","type":"int"}]}`)

	structWire := encodeBoth(t, s, R{Secret: 99, Kept: 7})
	mapWire, err := s.AppendEncode(nil, map[string]any{"kept": int32(7)})
	if err != nil {
		t.Fatalf("map encode: %v", err)
	}
	if !bytes.Equal(structWire, mapWire) {
		t.Errorf("excluded field leaked into the wire: struct=%x map=%x", structWire, mapWire)
	}

	var got R
	avrotest.MustDecode(t, s, structWire, &got)
	if got.Kept != 7 {
		t.Errorf("decode kept: got %d want 7", got.Kept)
	}

	// SchemaFor must omit the excluded field.
	inferred, err := avro.SchemaFor[R]()
	if err != nil {
		t.Fatalf("SchemaFor: %v", err)
	}
	if got := inferred.String(); bytes.Contains([]byte(got), []byte("Secret")) {
		t.Errorf("SchemaFor included the excluded field: %s", got)
	}
}

// TestTagContract_Inline: avro:",inline" on a named nested-struct field
// flattens its fields into the parent record (like anonymous embedding).
// Oracle: a map with the flattened keys, and SchemaFor produces a flat record.
func TestTagContract_Inline(t *testing.T) {
	type Inner struct {
		A int32 `avro:"a"`
		B int32 `avro:"b"`
	}
	type Outer struct {
		I Inner `avro:",inline"`
		C int32 `avro:"c"`
	}
	s := avro.MustParse(`{"type":"record","name":"Outer","fields":[
		{"name":"a","type":"int"},{"name":"b","type":"int"},{"name":"c","type":"int"}]}`)

	structWire := encodeBoth(t, s, Outer{I: Inner{A: 1, B: 2}, C: 3})
	mapWire, err := s.AppendEncode(nil, map[string]any{"a": int32(1), "b": int32(2), "c": int32(3)})
	if err != nil {
		t.Fatalf("map encode: %v", err)
	}
	if !bytes.Equal(structWire, mapWire) {
		t.Errorf("inline != flattened map oracle: struct=%x map=%x", structWire, mapWire)
	}

	var got Outer
	avrotest.MustDecode(t, s, structWire, &got)
	if got.I.A != 1 || got.I.B != 2 || got.C != 3 {
		t.Errorf("inline decode round-trip: got %+v, want {{1 2} 3}", got)
	}

	// SchemaFor must produce a flat record (a, b, c), not a nested one.
	inferred, err := avro.SchemaFor[Outer]()
	if err != nil {
		t.Fatalf("SchemaFor: %v", err)
	}
	if bytes.Contains([]byte(inferred.String()), []byte(`"type":"record","name":"Inner"`)) {
		t.Errorf("inline did not flatten in SchemaFor: %s", inferred.String())
	}
}

// TestTagContract_SchemaForOptions pins each documented SchemaFor inference
// option: the tag produces the expected attribute in the inferred schema.
func TestTagContract_SchemaForOptions(t *testing.T) {
	has := func(t *testing.T, s *avro.Schema, want string) {
		t.Helper()
		if got := s.String(); !strings.Contains(got, want) {
			t.Errorf("inferred schema missing %q:\n%s", want, got)
		}
	}
	t.Run("default", func(t *testing.T) {
		type R struct {
			X int32 `avro:"X,default=5"`
		}
		s, err := avro.SchemaFor[R]()
		if err != nil {
			t.Fatal(err)
		}
		has(t, s, `"default":5`)
	})
	t.Run("alias", func(t *testing.T) {
		type R struct {
			X int32 `avro:"X,alias=oldX"`
		}
		s, err := avro.SchemaFor[R]()
		if err != nil {
			t.Fatal(err)
		}
		has(t, s, `"aliases":["oldX"]`)
	})
	t.Run("type-alias", func(t *testing.T) {
		type Named struct {
			V int32 `avro:"v"`
		}
		type R struct {
			N Named `avro:"n,type-alias=oldName"`
		}
		s, err := avro.SchemaFor[R]()
		if err != nil {
			t.Fatal(err)
		}
		has(t, s, `"aliases":["oldName"]`)
	})
	t.Run("logical-override", func(t *testing.T) {
		type R struct {
			T time.Time `avro:"t,timestamp-micros"`
		}
		s, err := avro.SchemaFor[R]()
		if err != nil {
			t.Fatal(err)
		}
		has(t, s, `"logicalType":"timestamp-micros"`)
	})
	t.Run("decimal", func(t *testing.T) {
		type R struct {
			D *big.Rat `avro:"d,decimal(10,2)"`
		}
		s, err := avro.SchemaFor[R]()
		if err != nil {
			t.Fatal(err)
		}
		has(t, s, `"logicalType":"decimal"`)
		has(t, s, `"precision":10`)
		has(t, s, `"scale":2`)
	})
	t.Run("uuid", func(t *testing.T) {
		type R struct {
			U [16]byte `avro:"u,uuid"`
		}
		s, err := avro.SchemaFor[R]()
		if err != nil {
			t.Fatal(err)
		}
		has(t, s, `"logicalType":"uuid"`)
	})
}

// ---------- tag_grammar_runtime_test.go ----------

// The runtime field mapper must tokenize the avro struct tag with the same
// grammar SchemaFor uses. A default= value takes the rest of the tag verbatim,
// and a bracketed alias=[...] value is not split on its internal commas. A
// naive comma split mis-reads a comma inside such a value as a separate option.
// A chunk that happens to equal "omitzero"/"inline" then spuriously activates
// that option. That corrupts the zero value's wire form, or makes SchemaFor's
// own schema unencodable for the type that produced it.

// Controls: the documented options must still work when they *are* present.
// A plain default= value (no embedded keyword) must round-trip the zero
// value to the default it actually fills only under omitzero.
func TestRuntimeTagOptionsStillFire(t *testing.T) {
	t.Run("omitzero_active_fills_default", func(t *testing.T) {
		type R struct {
			F string `avro:"f,omitzero"`
		}
		s, err := avro.SchemaFor[R]()
		if err != nil {
			t.Fatalf("SchemaFor: %v", err)
		}
		// omitzero is a real option here. SchemaFor gives the field no
		// default, and omitzero on a non-nullable no-default field encodes
		// the zero value itself. We just assert it encodes without error on
		// both formats: the option is recognized, with no spurious behavior
		// change.
		if _, err := s.Encode(&R{}); err != nil {
			t.Fatalf("binary encode with omitzero: %v", err)
		}
	})
	t.Run("plain_default_no_keyword", func(t *testing.T) {
		type R struct {
			F string `avro:"f,default=plainvalue"`
		}
		s, err := avro.SchemaFor[R]()
		if err != nil {
			t.Fatalf("SchemaFor: %v", err)
		}
		wire, err := s.Encode(&R{F: "kept"})
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		var got R
		avrotest.MustDecode(t, s, wire, &got)
		if got.F != "kept" {
			t.Fatalf("plain default field corrupted: got %q want %q", got.F, "kept")
		}
	})
}

// ---------- schemafor_oneway_text_test.go ----------

// SchemaFor infers a "string" schema for a Go type that implements a text
// interface. A string-kind or []byte-slice type round-trips via its kind,
// regardless of which text methods it has. Any other type round-trips only if
// it implements both an encode-side method (TextMarshaler/AppendText) and
// TextUnmarshaler.

type sfTextBoth struct{ S string }

func (c sfTextBoth) MarshalText() ([]byte, error)  { return []byte(c.S), nil }
func (c *sfTextBoth) UnmarshalText(b []byte) error { c.S = string(b); return nil }

type sfStrEncodeOnly string // string kind: round-trips via the reflect.String fallback

func (s sfStrEncodeOnly) MarshalText() ([]byte, error) { return []byte("v:" + string(s)), nil }

type sfBytesDecodeOnly []byte // []byte kind: round-trips via the []byte fallback

func (b *sfBytesDecodeOnly) UnmarshalText(t []byte) error { *b = append((*b)[:0], t...); return nil }

func TestMatrix_SchemaForRoundTrippableTextStillBuilds(t *testing.T) {
	// Every type that round-trips through a string schema must build, encode,
	// and decode.
	t.Run("both-directions-struct", func(t *testing.T) {
		type R struct{ V sfTextBoth }
		s, err := avro.SchemaFor[R]()
		if err != nil {
			t.Fatalf("a type implementing BOTH text directions must build: %v", err)
		}
		assertStringField(t, s)
		w, err := s.Encode(&R{V: sfTextBoth{S: "hi"}})
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		var got R
		avrotest.MustDecode(t, s, w, &got)
		if got.V.S != "hi" {
			t.Fatalf("round-trip: got %q want %q", got.V.S, "hi")
		}
	})
	t.Run("string-kind-encode-only", func(t *testing.T) {
		type R struct{ V sfStrEncodeOnly }
		s, err := avro.SchemaFor[R]()
		if err != nil {
			t.Fatalf("a string-KIND type round-trips via the kind fallback and must build: %v", err)
		}
		assertStringField(t, s)
		avrotest.MustEncode(t, s, &R{V: "x"})
	})
	t.Run("byte-slice-decode-only", func(t *testing.T) {
		type R struct{ V sfBytesDecodeOnly }
		s, err := avro.SchemaFor[R]()
		if err != nil {
			t.Fatalf("a []byte-slice type round-trips via the []byte fallback and must build: %v", err)
		}
		assertStringField(t, s)
		w, err := s.Encode(&R{V: sfBytesDecodeOnly("abc")})
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		var got R
		avrotest.MustDecode(t, s, w, &got)
	})
	t.Run("net.IP-both-directions", func(t *testing.T) {
		type R struct{ IP net.IP }
		s, err := avro.SchemaFor[R]()
		if err != nil {
			t.Fatalf("net.IP (both text directions, []byte kind) must build: %v", err)
		}
		in := R{IP: net.ParseIP("192.168.1.7")}
		w, err := s.Encode(&in)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		var got R
		avrotest.MustDecode(t, s, w, &got)
		if !in.IP.Equal(got.IP) {
			t.Fatalf("net.IP round-trip: got %v want %v", got.IP, in.IP)
		}
	})
}

func assertStringField(t *testing.T, s *avro.Schema) {
	t.Helper()
	if got := s.String(); !strings.Contains(got, `"string"`) {
		t.Fatalf("expected a string field schema, got: %s", got)
	}
}

// ---------- json_escape_position_test.go ----------

// The Avro-JSON scanner is hand-rolled (json_scan.go), not encoding/json. Its
// string grammar is a second implementation of one thing, and can drift from
// the stdlib's in either direction. Nothing pinned the escape half: the
// conformance suite's rejection table carried a comment saying we accepted
// unknown escapes, and left the row out on that basis. The comment was false,
// since every unknown escape is rejected, so the table had no row for correct
// behavior, and a regression that started accepting them would have passed.
//
// This is the class rather than the instance. The axes are the escape and the
// position the string occupies, because the scanner is entered from many
// places, and a single top-level probe cannot tell whether they share one
// string reader. The expectation per cell comes from encoding/json on the same
// escape in the same JSON string, so no verdict is read off current behavior.
type jsonEscapeCase struct {
	name   string
	escape string // the two-character escape as it appears in the JSON text
}

var jsonEscapeCases = []jsonEscapeCase{
	// Unknown escapes: encoding/json rejects each.
	{"unknown-letter", `\q`},
	{"hex-style", `\x41`},
	{"c-style-bell", `\a`},
	{"c-style-vtab", `\v`},
	{"c-style-nul", `\0`},
	{"escaped-space", `\ `},
	// Legal escapes, so the matrix pins the boundary in both directions. A
	// scanner made strict enough to reject the six above must still accept
	// these, or the fix is a new rejection bug.
	{"newline", `\n`},
	{"quote", `\"`},
	{"backslash", `\\`},
	{"solidus", `\/`},
	{"unicode", `A`},
}

// jsonEscapePosition places a string carrying the escape somewhere a JSON
// document can hold one, and says which schema reads that document.
type jsonEscapePosition struct {
	name   string
	schema string
	// doc builds the JSON document with esc embedded in a string.
	doc func(esc string) string
}

var jsonEscapePositions = []jsonEscapePosition{
	{"top-level string", `"string"`,
		func(e string) string { return `"a` + e + `b"` }},
	{"record field value", `{"type":"record","name":"R","fields":[{"name":"x","type":"string"}]}`,
		func(e string) string { return `{"x":"a` + e + `b"}` }},
	{"record field NAME", `{"type":"record","name":"R","fields":[{"name":"x","type":"int"}]}`,
		func(e string) string { return `{"a` + e + `b":1}` }},
	{"map key", `{"type":"map","values":"int"}`,
		func(e string) string { return `{"a` + e + `b":1}` }},
	{"map value", `{"type":"map","values":"string"}`,
		func(e string) string { return `{"k":"a` + e + `b"}` }},
	{"array item", `{"type":"array","items":"string"}`,
		func(e string) string { return `["a` + e + `b"]` }},
	{"enum symbol", `{"type":"enum","name":"E","symbols":["A"]}`,
		func(e string) string { return `"a` + e + `b"` }},
	{"bytes", `"bytes"`,
		func(e string) string { return `"a` + e + `b"` }},
	{"union branch", `["null","string"]`,
		func(e string) string { return `{"string":"a` + e + `b"}` }},
	{"skipped unknown field", `{"type":"record","name":"R","fields":[{"name":"x","type":"int"}]}`,
		func(e string) string { return `{"x":1,"zz":"a` + e + `b"}` }},
	{"nested record field value", `{"type":"record","name":"R","fields":[{"name":"in","type":{"type":"record","name":"I","fields":[{"name":"y","type":"string"}]}}]}`,
		func(e string) string { return `{"in":{"y":"a` + e + `b"}}` }},
}

func TestMatrix_JSONEscapeRejectedAtEveryStringPosition(t *testing.T) {
	for _, pos := range jsonEscapePositions {
		s, err := avro.Parse(pos.schema)
		if err != nil {
			t.Fatalf("%s: schema does not parse: %v", pos.name, err)
		}
		for _, esc := range jsonEscapeCases {
			t.Run(pos.name+"/"+esc.name, func(t *testing.T) {
				doc := pos.doc(esc.escape)

				// The oracle: encoding/json's verdict on the same escape in a
				// string, decided outside this package. We use a bare string
				// literal rather than the whole document, so the oracle answers
				// only the grammar question, not a schema question.
				var probe string
				wantReject := json.Unmarshal([]byte(`"a`+esc.escape+`b"`), &probe) != nil

				var out any
				err := s.DecodeJSON([]byte(doc), &out)

				// We compare the escape grammar's verdict, not the document's.
				// Some positions reject a perfectly well-escaped string for a
				// schema reason. No enum symbol may contain an escape at all,
				// and a field named `a\nb` is not the field the record
				// declares. Comparing overall accept/reject would make those
				// cells measure the schema and score a correct grammar as a
				// divergence. What the oracle knows is whether the escape is
				// legal, so that is what we ask of both sides. An illegal
				// escape must produce an escape error, and a legal one must
				// not, whatever the schema then decides.
				gotEscapeErr := err != nil && strings.Contains(err.Error(), "escape")
				if gotEscapeErr != wantReject {
					verb := map[bool]string{true: "an escape error", false: "no escape error"}
					t.Errorf("%s at %s: this package gives %s, encoding/json calls the escape %s.\ndoc=%s err=%v",
						esc.escape, pos.name, verb[gotEscapeErr],
						map[bool]string{true: "invalid", false: "valid"}[wantReject], doc, err)
				}
			})
		}
	}
}

// The matrix above asks whether the verdicts agree. Agreement alone is blind
// to a change that moves both sides, and one side is a stdlib we do not
// control, so the count of rejecting escapes is pinned absolutely too. If the
// scanner started accepting the unknown six, agreement would break; if some
// future stdlib accepted them too, agreement would hold and this would not.
func TestInvariant_JSONEscapeRejectionCountIsAbsolute(t *testing.T) {
	const wantRejected = 6
	s := avro.MustParse(`"string"`)
	rejected := 0
	for _, esc := range jsonEscapeCases {
		if s.DecodeJSON([]byte(`"a`+esc.escape+`b"`), new(string)) != nil {
			rejected++
		}
	}
	if rejected != wantRejected {
		var got []string
		for _, esc := range jsonEscapeCases {
			if s.DecodeJSON([]byte(`"a`+esc.escape+`b"`), new(string)) != nil {
				got = append(got, esc.escape)
			}
		}
		t.Errorf("%d of %d escapes rejected, want %d (%s)", rejected, len(jsonEscapeCases), wantRejected, fmt.Sprint(got))
	}
}

// ---------- json_skip_strict_test.go ----------

// TestMatrix_JSONSkipUnknownFieldRejectsMalformed pins that DecodeJSON
// validates malformed JSON in unknown (skipped) record fields, matching its
// own value path, Java, fastavro, and encoding/json. The skip path
// (skipValue/skipCompound) was a second hand-rolled parser that delimited but
// did not validate. That is the framework's "a hand-rolled parser that
// replaced a stdlib parser silently dropped the stdlib's rejections" class.
// The number arm accepted 1.2.3/1e/5., the string arm skipped escapes blindly
// so \q passed, and skipCompound counted only bracket depth so
// [}]/{"a" 1}/[1,2,] balanced. The same bytes in a known field reject.
func TestMatrix_JSONSkipUnknownFieldRejectsMalformed(t *testing.T) {
	reader := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"known","type":"long"}]}`)

	malformed := []struct{ name, frag string }{
		{"invalid_escape", `"\q"`},
		{"hex_escape", `"\x41"`},
		{"double_dot_number", `1.2.3`},
		{"bare_exponent", `1e`},
		{"trailing_dot", `5.`},
		{"bracket_mismatch_array", `[}]`},
		{"bracket_mismatch_object", `{]}`},
		{"missing_commas_array", `[1 2 3]`},
		{"missing_colon_object", `{"a" 1}`},
		{"trailing_comma_array", `[1,2,]`},
		{"trailing_comma_object", `{"a":1,}`},
		{"leading_comma", `[,1]`},
		{"unquoted_key", `{a:1}`},
		{"double_colon", `{"a"::1}`},
	}

	for _, c := range malformed {
		t.Run(c.name, func(t *testing.T) {
			if json.Valid([]byte(c.frag)) {
				t.Fatalf("test bug: %s is valid JSON", c.frag)
			}
			doc := fmt.Sprintf(`{"known":42,"x":%s}`, c.frag)
			var out map[string]any
			if err := reader.DecodeJSON([]byte(doc), &out); err == nil {
				t.Errorf("skip SILENTLY ACCEPTED malformed JSON %s -> out=%v", c.frag, out)
			}
		})
	}
}

// TestMatrix_JSONSkipUnknownFieldAcceptsValid is the control: well-formed
// JSON in skipped fields must still skip cleanly, and the strict validator
// must not reject valid input. The cells cover nesting, escapes, and
// whitespace.
func TestMatrix_JSONSkipUnknownFieldAcceptsValid(t *testing.T) {
	reader := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"known","type":"long"}]}`)
	valid := []string{
		`"plain"`, `"with \"escapes\" and é"`, `42`, `-3.14e10`, `0`, `0.5`,
		`true`, `false`, `null`,
		`[]`, `{}`, `[1,2,3]`, `{"a":1,"b":[2,3]}`,
		`{ "a" : 1 , "b" : [ 2 , { "c" : "d" } ] }`,
		`[[[[]]]]`, `{"nested":{"deep":{"v":1}}}`,
	}
	for _, v := range valid {
		t.Run(v, func(t *testing.T) {
			doc := fmt.Sprintf(`{"x":%s,"known":42}`, v)
			var out map[string]any
			if err := reader.DecodeJSON([]byte(doc), &out); err != nil {
				t.Errorf("skip REJECTED valid JSON %s: %v", v, err)
			} else if out["known"] != int64(42) {
				t.Errorf("known field lost after skipping %s: %v", v, out)
			}
		})
	}
}

// TestMatrix_JSONRejectUnknownKeys crosses where a record sits in a schema with
// the decode target and with the keys of the record's JSON object, and decodes
// each document with and without [avro.RejectUnknownKeys]. Without the option,
// we skip a key that names no field, so the document decodes as its twin
// without that key. With it, that key errors, and every other document decodes
// as it does without the option: an alias still binds, and a map key is data.
func TestMatrix_JSONRejectUnknownKeys(t *testing.T) {
	const in = `{"type":"record","name":"In","fields":[` +
		`{"name":"a","type":"long","aliases":["old_a"]},` +
		`{"name":"m","type":{"type":"map","values":"long"},"default":{}}]}`
	const ok = `{"a":7}`
	const wantErr = `record "In" has no field "zzz"`
	type In struct {
		A int64            `avro:"a"`
		M map[string]int64 `avro:"m"`
	}
	type Out struct {
		F In `avro:"f"`
	}
	type Diamond struct {
		F In `avro:"f"`
		G In `avro:"g"`
	}
	// Partial lacks f, which SkipUnknown decodes into nothing.
	type Partial struct {
		K int64 `avro:"k"`
	}
	type target struct {
		name string
		new  func() any
	}
	anyT := target{"any", func() any { return new(any) }}
	mapT := target{"map", func() any { return new(map[string]any) }}

	// Each key case is an In document, and the document a skip leaves.
	keys := []struct {
		name, doc, twin string
		unknown         bool
	}{
		{"canonical name", `{"a":1}`, `{"a":1}`, false},
		{"alias", `{"old_a":1}`, `{"old_a":1}`, false},
		{"map key", `{"a":1,"m":{"zzz":2}}`, `{"a":1,"m":{"zzz":2}}`, false},
		{"unknown scalar", `{"a":1,"zzz":2}`, `{"a":1}`, true},
		{"unknown object first", `{"zzz":{"a":1},"a":1}`, `{"a":1}`, true},
	}
	// Each placement puts the In document x in a schema, beside an In without
	// unknown keys where the schema has more than one In. opts go to every
	// decode of the placement.
	placements := []struct {
		name, schema string
		doc          func(x string) string
		targets      []target
		opts         []avro.Opt
	}{
		{"flat", in, func(x string) string { return x },
			[]target{anyT, mapT, {"struct", func() any { return new(In) }}, {"ArrayRecord", func() any { return new(avro.ArrayRecord) }}}, nil},
		{"nested", `{"type":"record","name":"Out","fields":[{"name":"f","type":` + in + `}]}`,
			func(x string) string { return `{"f":` + x + `}` },
			[]target{anyT, mapT, {"struct", func() any { return new(Out) }}}, nil},
		{"diamond", `{"type":"record","name":"D","fields":[{"name":"f","type":` + in + `},{"name":"g","type":"In"}]}`,
			func(x string) string { return `{"f":` + ok + `,"g":` + x + `}` },
			[]target{anyT, mapT, {"struct", func() any { return new(Diamond) }}}, nil},
		{"recursive", `{"type":"record","name":"Node","fields":[{"name":"v","type":` + in + `},{"name":"next","type":["null","Node"]}]}`,
			func(x string) string { return `{"v":` + ok + `,"next":{"v":` + x + `,"next":null}}` },
			[]target{anyT, mapT}, nil},
		{"array", `{"type":"array","items":` + in + `}`,
			func(x string) string { return `[` + ok + `,` + x + `]` }, []target{anyT}, nil},
		{"map value", `{"type":"map","values":` + in + `}`,
			func(x string) string { return `{"k1":` + ok + `,"k2":` + x + `}` }, []target{anyT}, nil},
		{"bare union", `["null",` + in + `]`, func(x string) string { return x }, []target{anyT}, nil},
		{"tagged union", `["null",` + in + `]`, func(x string) string { return `{"In":` + x + `}` }, []target{anyT}, nil},
		// A struct without the field skips the field's value, so
		// RejectUnknownKeys does not reach the keys in it.
		{"field a struct lacks", `{"type":"record","name":"Out","fields":[{"name":"k","type":"long"},{"name":"f","type":` + in + `}]}`,
			func(x string) string { return `{"k":1,"f":` + x + `}` },
			[]target{anyT, {"partial struct", func() any { return new(Partial) }}}, []avro.Opt{avro.SkipUnknown()}},
	}

	realized := 0
	for _, p := range placements {
		s := avro.MustParse(p.schema)
		for _, tg := range p.targets {
			for _, k := range keys {
				t.Run(p.name+"/"+tg.name+"/"+k.name, func(t *testing.T) {
					doc := []byte(p.doc(k.doc))
					skipped, twin := tg.new(), tg.new()
					if err := s.DecodeJSON(doc, skipped, p.opts...); err != nil {
						t.Fatalf("without the option, %s: %v", doc, err)
					}
					if err := s.DecodeJSON([]byte(p.doc(k.twin)), twin, p.opts...); err != nil {
						t.Fatalf("twin of %s: %v", doc, err)
					}
					if !reflect.DeepEqual(skipped, twin) {
						t.Fatalf("without the option, %s decoded as %#v, want its twin's %#v", doc, skipped, twin)
					}
					strict := tg.new()
					err := s.DecodeJSON(doc, strict, append(p.opts, avro.RejectUnknownKeys())...)
					if k.unknown && tg.name != "partial struct" {
						if err == nil || !strings.Contains(err.Error(), wantErr) {
							t.Fatalf("with the option, %s returned %v, want an error containing %q", doc, err, wantErr)
						}
						return
					}
					if err != nil {
						t.Fatalf("with the option, %s: %v", doc, err)
					}
					if !reflect.DeepEqual(strict, skipped) {
						t.Fatalf("with the option, %s decoded as %#v, want %#v", doc, strict, skipped)
					}
				})
				realized++
			}
		}
	}

	// On a resolved schema, src is in the writer's shape, so a key that only
	// the writer has is a field.
	writer := avro.MustParse(`{"type":"record","name":"In","fields":[{"name":"a","type":"long"},{"name":"w","type":"long"}]}`)
	res, err := avro.Resolve(writer, avro.MustParse(in))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		doc     string
		unknown bool
	}{
		{`{"a":1,"w":2}`, false},
		{`{"a":1,"w":2,"zzz":3}`, true},
	} {
		var got any
		err := res.DecodeJSON([]byte(c.doc), &got, avro.RejectUnknownKeys())
		if c.unknown != (err != nil) || err != nil && !strings.Contains(err.Error(), wantErr) {
			t.Errorf("resolved, with the option, %s returned %v, want an error containing %q: %v", c.doc, err, wantErr, c.unknown)
		}
		realized++
	}

	if realized != 92 {
		t.Fatalf("realized %d cells, want 92", realized)
	}
}

// TestRegression_JSONSkipAnyDepth confirms that a skipped value of any depth
// costs no stack. The skip loops, keeping a byte for each open bracket, so it
// needs no depth limit of its own: a deep skipped value decodes, and one that
// is not valid JSON at its bottom, or does not close, still errors.
func TestRegression_JSONSkipAnyDepth(t *testing.T) {
	reader := avro.MustParse(`["null",{"type":"record","name":"Leaf","fields":[{"name":"known","type":"long"}]},{"type":"record","name":"R","fields":[{"name":"r","type":["null","Leaf","R"]}]}]`)
	// nested puts a Leaf with the skipped value x under `records` levels of R.
	nested := func(records int, x string) string {
		return strings.Repeat(`{"R":{"r":`, records) + `{"Leaf":{"known":42,"x":` + x + `}}` + strings.Repeat(`}}`, records)
	}
	const deep = 1 << 20
	arrays := func(inner string) string { return strings.Repeat("[", deep) + inner + strings.Repeat("]", deep) }
	objects := strings.Repeat(`{"k":`, deep) + "1" + strings.Repeat("}", deep)
	for _, c := range []struct {
		name    string
		doc     string
		wantErr string
	}{
		{"a deep skipped array", nested(0, arrays("")), ""},
		{"a deep skipped object", nested(0, objects), ""},
		{"a deep skipped value under records", nested(250, arrays("7")), ""},
		{"a deep skipped value with an invalid number at its bottom", nested(0, arrays("1.2.3")), "invalid JSON number"},
		{"a deep skipped value that does not close", nested(0, strings.Repeat("[", deep)+"7"), "expected ',' or ']'"},
	} {
		var out any
		err := reader.DecodeJSON([]byte(c.doc), &out)
		if c.wantErr == "" && err != nil || c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)) {
			t.Errorf("%s: got error %v, want %q", c.name, err, c.wantErr)
		}
	}
}

// ---------- reader_grammar_census_test.go ----------

// ---------------------------------------------------------------------------
// Reader-grammar boundary matrices: hand-framed wire for the index and
// block-header productions. Each matrix drives that wire through every
// consuming path: natural decode, resolved decode, and the resolution skip
// path. The framing matrix covers the spec's legal container framings; these
// cover the index value space and the hostile block-header values no writer of
// ours produces.
//
// The invariant per cell: a loud error or a value-faithful accept, never a
// silent truncation, silent wrong value, or panic. Accept cells re-encode
// canonically. The skip path may be more lenient than the value path only where
// the discarded content does not affect framing, and that leniency must match
// the references. Java's ResolvingDecoder skips an enum via readEnum() =
// readInt(), with no symbol check, and fastavro's skip_enum is a bare
// read_long(). Union indices DO affect framing, so the skip path validates them
// exactly like the value path.
// ---------------------------------------------------------------------------

// censusKeep is the trailing "keep" field value every skip cell asserts
// survived the skipped hostile field. zigzag(21) = 0x2A, one wire byte.
const censusKeep = int32(21)

// censusSkipWire frames a writer-record wire: the hostile payload for the
// dropped field, then the keep field.
func censusSkipWire(dropPayload []byte) []byte {
	wire := append([]byte{}, dropPayload...)
	return putZigzag(wire, int64(censusKeep))
}

// censusResolve builds Resolve(writer{drop,keep}, reader{keep}) for a given
// dropped-field schema.
func censusResolve(t *testing.T, dropSchema string) *avro.Schema {
	t.Helper()
	w := avro.MustParse(`{"type":"record","name":"R","fields":[
		{"name":"drop","type":` + dropSchema + `},
		{"name":"keep","type":"int"}]}`)
	r := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"keep","type":"int"}]}`)
	res := avrotest.MustResolve(t, w, r)
	return res
}

// censusAssertSkip decodes a resolved skip wire and asserts the consistent-
// skip contract: no error, keep intact, nothing left over.
func censusAssertSkip(t *testing.T, res *avro.Schema, wire []byte) {
	t.Helper()
	var got map[string]any
	rest, err := res.Decode(wire, &got)
	if err != nil {
		t.Fatalf("skip decode: %v", err)
	}
	if len(rest) != 0 {
		t.Fatalf("skip decode left %d bytes", len(rest))
	}
	if got["keep"] != censusKeep {
		t.Fatalf("keep after skip: %#v", got["keep"])
	}
}

// censusAssertSkipErr decodes a resolved skip wire and asserts a loud error
// containing wantErr.
func censusAssertSkipErr(t *testing.T, res *avro.Schema, wire []byte, wantErr string) {
	t.Helper()
	var got map[string]any
	_, err := res.Decode(wire, &got)
	if err == nil {
		t.Fatalf("skip decode accepted hostile wire (got %#v), want error containing %q", got, wantErr)
	}
	if !strings.Contains(err.Error(), wantErr) {
		t.Fatalf("skip decode error %q does not contain %q", err, wantErr)
	}
	if short := (*avro.ShortBufferError)(nil); errors.As(err, &short) && short.Need < 0 {
		t.Fatalf("skip decode error %q needs %d bytes", err, short.Need)
	}
}

// putVarintWidthOverflow returns a 5-byte varint whose final byte carries
// value bits beyond 32 (0x10 > 0x0f), the width-overflow form readInt
// rejects ("uvarint overflows 32 bits"). Both int-typed productions (enum
// index, union index) read through readVarint, so the same bytes probe both.
func putVarintWidthOverflow() []byte {
	return []byte{0x80, 0x80, 0x80, 0x80, 0x10}
}

// TestMatrix_EnumIndexWireGrammar drives the enum-index production's value space
// through natural decode, resolved-identity decode, and the skip path. The value
// paths validate the index against the symbol table. The skip path deliberately
// does not: a discarded enum's index is a self-contained varint that cannot
// affect framing, and neither reference validates it on skip. Width-overflow
// and truncated varints reject on every path: they are varint-grammar errors,
// not value errors.
//
// fastavro calibration (executed, 1.12.2): its value path rejects out-of-range,
// but silently accepts a negative index via Python list wraparound. That is an
// accidental leniency we do not copy, Java rejecting and wraparound being
// silent wrong output.
func TestMatrix_EnumIndexWireGrammar(t *testing.T) {
	const enumSchema = `{"type":"enum","name":"E","symbols":["A","B","C"]}`
	s := avro.MustParse(enumSchema)
	resIdentity, err := avro.Resolve(s, avro.MustParse(enumSchema))
	if err != nil {
		t.Fatalf("Resolve identity: %v", err)
	}
	// A reader with one more symbol maps each writer index to its own.
	resMapped, err := avro.Resolve(s, avro.MustParse(`{"type":"enum","name":"E","symbols":["A","B","C","D"]}`))
	if err != nil {
		t.Fatalf("Resolve mapped: %v", err)
	}
	canonicalLast, err := s.AppendEncode(nil, "C")
	if err != nil {
		t.Fatalf("encode C: %v", err)
	}

	cells := []struct {
		name string
		wire []byte
		// want: expected symbol for accept cells; "" means reject.
		want    string
		wantErr string
		// skipConsistent: the skip path discards the index without
		// validating it, so the cell's reject is value-path-only.
		skipConsistent bool
	}{
		{name: "canonical-last-symbol", wire: putZigzag(nil, 2), want: "C"},
		{name: "index-eq-symbol-count", wire: putZigzag(nil, 3),
			wantErr: "enum index 3 out of range [0, 3)", skipConsistent: true},
		{name: "negative-index", wire: putZigzag(nil, -1),
			wantErr: "out of range", skipConsistent: true},
		{name: "overlong-varint-of-valid", wire: putZigzagOverlong(nil, 2), want: "C"},
		{name: "width-overflow-varint", wire: putVarintWidthOverflow(),
			wantErr: "overflows 32 bits"},
		{name: "truncated-varint", wire: []byte{0x80}, wantErr: "ShortBuffer"},
	}

	resSkip := censusResolve(t, enumSchema)
	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			// Natural and resolved-identity value paths must agree.
			for _, path := range []struct {
				label string
				s     *avro.Schema
			}{{"natural", s}, {"resolved-identity", resIdentity}, {"resolved-mapped", resMapped}} {
				var got any
				_, err := path.s.Decode(c.wire, &got)
				if c.want != "" {
					if err != nil {
						t.Fatalf("%s decode: %v", path.label, err)
					}
					if got != c.want {
						t.Fatalf("%s decode: got %#v want %q", path.label, got, c.want)
					}
					re, err := path.s.AppendEncode(nil, got)
					if err != nil || !bytes.Equal(re, canonicalLast) {
						t.Fatalf("%s re-encode not canonical: err=%v re=%x want=%x", path.label, err, re, canonicalLast)
					}
					continue
				}
				if err == nil {
					t.Fatalf("%s decode accepted %x (got %#v), want error", path.label, c.wire, got)
				}
				if c.wantErr == "ShortBuffer" {
					var sbe *avro.ShortBufferError
					if !errors.As(err, &sbe) {
						t.Fatalf("%s decode error %q, want ShortBufferError", path.label, err)
					}
				} else if !strings.Contains(err.Error(), c.wantErr) {
					t.Fatalf("%s decode error %q does not contain %q", path.label, err, c.wantErr)
				}
			}

			// Skip path.
			skipWire := censusSkipWire(c.wire)
			switch {
			case c.want != "" || c.skipConsistent:
				// Valid indices and value-only rejects both skip consistently.
				censusAssertSkip(t, resSkip, skipWire)
			default:
				// Varint-grammar errors stay loud through skip. The
				// "ShortBuffer" sentinel asserts the typed error on the value
				// paths; on the skip path, match its rendered message.
				wantErr := c.wantErr
				if wantErr == "ShortBuffer" {
					wantErr = "short buffer"
				}
				censusAssertSkipErr(t, resSkip, skipWire, wantErr)
			}
		})
	}
}

// TestMatrix_UnionIndexWireGrammar drives the union-index production's value
// space through natural decode, resolved decode, and the skip path. The
// resolved leg pits the writer union against a wider reader union, so the
// resolved deserializer indexes the writer's branch table. Unlike enum
// indices, a union index selects the branch (de)serializer, so it affects
// framing and all three paths validate it identically. skipUnion carries the
// same [0, branches) guard as deserUnion, and fastavro's skip_union likewise
// indexes writer_schema[index] and rejects out-of-range.
func TestMatrix_UnionIndexWireGrammar(t *testing.T) {
	const unionSchema = `["int","string","boolean"]`
	s := avro.MustParse(unionSchema)
	// Wider reader: every writer branch resolves, and the resolved decoder's
	// branch table has the writer's arity (3), putting the boundary at 3.
	resWider, err := avro.Resolve(s, avro.MustParse(`["int","string","boolean","long"]`))
	if err != nil {
		t.Fatalf("Resolve wider: %v", err)
	}

	boolPayload := []byte{0x01}
	strPayload := func() []byte {
		p := putZigzag(nil, 2)
		return append(p, "hi"...)
	}()

	canonicalBool, err := s.AppendEncode(nil, true)
	if err != nil {
		t.Fatalf("encode bool: %v", err)
	}
	canonicalStr, err := s.AppendEncode(nil, "hi")
	if err != nil {
		t.Fatalf("encode string: %v", err)
	}

	cells := []struct {
		name      string
		wire      []byte
		want      any    // non-nil for accept cells
		canonical []byte // expected re-encode for accept cells
		wantErr   string
	}{
		{name: "canonical-last-branch", wire: append(putZigzag(nil, 2), boolPayload...),
			want: true, canonical: canonicalBool},
		{name: "index-eq-branch-count", wire: putZigzag(nil, 3),
			wantErr: "union index 3 out of range [0, 3)"},
		{name: "negative-index", wire: putZigzag(nil, -1),
			wantErr: "out of range"},
		{name: "overlong-varint-of-valid", wire: append(putZigzagOverlong(nil, 1), strPayload...),
			want: "hi", canonical: canonicalStr},
		{name: "width-overflow-varint", wire: putVarintWidthOverflow(),
			wantErr: "overflows 32 bits"},
		{name: "truncated-varint", wire: []byte{0x80}, wantErr: ""},
	}

	resSkip := censusResolve(t, unionSchema)
	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			for _, path := range []struct {
				label string
				s     *avro.Schema
			}{{"natural", s}, {"resolved-wider", resWider}} {
				var got any
				_, err := path.s.Decode(c.wire, &got)
				if c.want != nil {
					if err != nil {
						t.Fatalf("%s decode: %v", path.label, err)
					}
					if got != c.want {
						t.Fatalf("%s decode: got %#v want %#v", path.label, got, c.want)
					}
					if path.label == "natural" {
						re, err := path.s.AppendEncode(nil, got)
						if err != nil || !bytes.Equal(re, c.canonical) {
							t.Fatalf("re-encode not canonical: err=%v re=%x want=%x", err, re, c.canonical)
						}
					}
					continue
				}
				if err == nil {
					t.Fatalf("%s decode accepted %x (got %#v), want error", path.label, c.wire, got)
				}
				if c.wantErr != "" && !strings.Contains(err.Error(), c.wantErr) {
					t.Fatalf("%s decode error %q does not contain %q", path.label, err, c.wantErr)
				}
			}

			// Skip path: union indices are validated identically (they select
			// the branch skipper), so verdicts mirror the value path.
			skipWire := censusSkipWire(c.wire)
			if c.want != nil {
				censusAssertSkip(t, resSkip, skipWire)
			} else {
				censusAssertSkipErr(t, resSkip, skipWire, c.wantErr)
			}
		})
	}
}

// TestMatrix_NullUnionIndexWireGrammar is the union-shape arm of the index
// grammar above. That matrix drives one shape, a three-branch union of
// non-null types. A two-branch null union does not merely take a narrower
// version of the same code: it takes a different decoder. That decoder has its
// own single-byte fast path for the two canonical spellings, and its own
// varint fallback. The grammar was proved on the general path, and the
// specialization's copy of it was never read.
//
// We cross with the null position, because the specialized decoder does not
// store which index means null. It stores the value branch's index and derives
// the other by subtraction. So a cell that only ever put null first cannot tell
// a correct derivation from one that ignores the position. The cells mirror the
// general matrix's names one for one, and the guard below fails if the two drift
// apart.
func TestMatrix_NullUnionIndexWireGrammar(t *testing.T) {
	t.Parallel()
	shapes := []struct {
		name    string
		schema  string
		nullIdx int64
		valIdx  int64
	}{
		{"null-first", `["null","int"]`, 0, 1},
		{"null-second", `["int","null"]`, 1, 0},
	}
	intPayload := putZigzag(nil, 7)

	for _, sh := range shapes {
		s := avro.MustParse(sh.schema)
		canonicalNull, err := s.AppendEncode(nil, nil)
		if err != nil {
			t.Fatalf("%s: encode null: %v", sh.name, err)
		}
		canonicalVal, err := s.AppendEncode(nil, int32(7))
		if err != nil {
			t.Fatalf("%s: encode int: %v", sh.name, err)
		}

		cells := []struct {
			name      string
			wire      []byte
			want      any
			isNull    bool
			canonical []byte
			wantErr   string
		}{
			{name: "canonical-null", wire: putZigzag(nil, sh.nullIdx),
				isNull: true, canonical: canonicalNull},
			{name: "canonical-value", wire: append(putZigzag(nil, sh.valIdx), intPayload...),
				want: int32(7), canonical: canonicalVal},
			// The two spellings the fast path cannot serve: an overlong
			// varint has no single byte, so both branches fall through to
			// the varint arm. The null branch is the one the value index
			// does not name.
			{name: "overlong-null", wire: putZigzagOverlong(nil, sh.nullIdx),
				isNull: true, canonical: canonicalNull},
			{name: "overlong-value", wire: append(putZigzagOverlong(nil, sh.valIdx), intPayload...),
				want: int32(7), canonical: canonicalVal},
			// The fast path rejects a single-byte out-of-range index and
			// reports the offending byte. The overlong spelling of the
			// same index reaches the varint arm and reports the decoded
			// index. Two arms, two messages: the pair shows the fast path
			// is not simply falling through to the general one.
			{name: "index-eq-branch-count", wire: putZigzag(nil, 2), wantErr: "invalid null-union index byte"},
			{name: "negative-index", wire: putZigzag(nil, -1), wantErr: "invalid null-union index byte"},
			{name: "overlong-index-eq-branch-count", wire: putZigzagOverlong(nil, 2), wantErr: "union index 2 out of range"},
			{name: "overlong-negative-index", wire: putZigzagOverlong(nil, -1), wantErr: "union index -1 out of range"},
			{name: "width-overflow-varint", wire: putVarintWidthOverflow(), wantErr: ""},
			{name: "truncated-varint", wire: []byte{0x80}, wantErr: ""},
		}

		// Liveness floor: the overlong cells are the reason this matrix
		// exists, and an encoder change that made them canonical would
		// leave the varint arm unread while every assertion still passed.
		overlongFellThrough := 0

		for _, c := range cells {
			t.Run(sh.name+"/"+c.name, func(t *testing.T) {
				var got any
				_, err := s.Decode(c.wire, &got)
				if c.want == nil && !c.isNull {
					if err == nil {
						t.Fatalf("accepted %x (got %#v), want an error", c.wire, got)
					}
					if c.wantErr != "" && !strings.Contains(err.Error(), c.wantErr) {
						t.Fatalf("error %q does not contain %q", err, c.wantErr)
					}
					return
				}
				if err != nil {
					t.Fatalf("decode %x: %v", c.wire, err)
				}
				if c.isNull {
					if got != nil {
						t.Fatalf("decode %x = %#v, want nil (the null branch)", c.wire, got)
					}
				} else if got != c.want {
					t.Fatalf("decode %x = %#v, want %#v", c.wire, got, c.want)
				}
				// A non-canonical spelling must re-encode canonically:
				// the decoder recovered the branch, not merely a value.
				re, err := s.AppendEncode(nil, got)
				if err != nil || !bytes.Equal(re, c.canonical) {
					t.Fatalf("re-encode not canonical: err=%v re=%x want=%x", err, re, c.canonical)
				}
				if strings.HasPrefix(c.name, "overlong-") {
					if len(c.wire) < 2 {
						t.Fatalf("%s is not actually overlong: %x", c.name, c.wire)
					}
					overlongFellThrough++
				}
			})
		}
		if overlongFellThrough != 2 {
			t.Errorf("%s: %d of 2 overlong cells reached the varint arm; the fast path is swallowing them", sh.name, overlongFellThrough)
		}
	}
}

// TestMatrix_SkipHostileBlockFraming drives hostile array/map block-header
// values through the resolution skip path. Where the natural path has no cell
// of its own, the same payload goes through natural decode too. The skip path
// has its own block walker (skipBlocks), with two arms the framing matrix's
// legal variants never stress. First, the size of a size-prefixed block. The
// skip walker jumps by the wire's byte size, so a negative or over-buffer size
// must reject loudly BEFORE the jump. Second, the shared count-vs-buffer /
// zero-byte-item bounds (checkBlock, the same helper the value path uses).
func TestMatrix_SkipHostileBlockFraming(t *testing.T) {
	minInt64 := int64(-1) << 63

	t.Run("array-of-string", func(t *testing.T) {
		res := censusResolve(t, `{"type":"array","items":"string"}`)
		natural := avro.MustParse(`{"type":"array","items":"string"}`)

		cells := []struct {
			name    string
			payload []byte
			wantErr string
			// alsoNatural: drive the bare payload through natural decode
			// too and require the same reject.
			alsoNatural bool
		}{
			{
				// MinInt64's negation is itself: readBlockHeader's double-
				// negative guard must reject before the count is used. The
				// negative-count grammar says a byte size follows, but the
				// reject fires first, so the payload deliberately ends here.
				name:        "minint64-count",
				payload:     putZigzag(nil, minInt64),
				wantErr:     "invalid array block count",
				alsoNatural: true,
			},
			{
				// A positive count far beyond the remaining bytes must
				// reject via the buffer-relative bound (string items take
				// >=1 wire byte each), not iterate.
				name:    "count-over-buffer",
				payload: putZigzag(nil, 100000),
				wantErr: "exceeds remaining buffer",
			},
			{
				// Size-prefixed block with a negative byte size: the skip
				// walker would jump by it; skipBlocks rejects it first.
				name:    "negative-bytesize",
				payload: putZigzag(putZigzag(nil, -2), -5),
				wantErr: "short buffer for array",
			},
			{
				// Size-prefixed block whose byte size exceeds the buffer.
				name:    "bytesize-over-buffer",
				payload: putZigzag(putZigzag(nil, -1), 100000),
				wantErr: "short buffer for array",
			},
			{
				// Size-prefixed block whose byte size fits and whose count
				// is past the buffer-relative bound: the skip refuses the
				// count before it would jump the block. One item less is at
				// the bound, and the skip jumps that block.
				name:        "sized-count-over-buffer",
				payload:     append(putZigzag(putZigzag(nil, -4), 1), 0x00, 0x00),
				wantErr:     "exceeds remaining buffer",
				alsoNatural: true,
			},
			{
				name:    "sized-count-at-buffer",
				payload: append(putZigzag(putZigzag(nil, -3), 1), 0x00, 0x00),
			},
			{
				// A negative string length inside a skipped block: the
				// per-item skip shares readLength with the value path.
				name:    "negative-item-length-in-block",
				payload: putZigzag(putZigzag(nil, 1), -1),
				wantErr: "invalid negative",
			},
		}
		for _, c := range cells {
			t.Run(c.name, func(t *testing.T) {
				if c.wantErr == "" {
					censusAssertSkip(t, res, censusSkipWire(c.payload))
					return
				}
				censusAssertSkipErr(t, res, censusSkipWire(c.payload), c.wantErr)
				if c.alsoNatural {
					var got any
					if _, err := natural.Decode(c.payload, &got); err == nil ||
						!strings.Contains(err.Error(), c.wantErr) {
						t.Fatalf("natural decode: err=%v, want error containing %q", err, c.wantErr)
					}
				}
			})
		}
	})

	t.Run("map-of-string", func(t *testing.T) {
		res := censusResolve(t, `{"type":"map","values":"string"}`)
		cells := []struct {
			name    string
			payload []byte
			wantErr string
		}{
			{name: "minint64-count", payload: putZigzag(nil, minInt64),
				wantErr: "invalid map block count"},
			{name: "count-over-buffer", payload: putZigzag(nil, 100000),
				wantErr: "exceeds remaining buffer"},
			{name: "negative-bytesize", payload: putZigzag(putZigzag(nil, -2), -5),
				wantErr: "short buffer for map"},
			{name: "bytesize-over-buffer", payload: putZigzag(putZigzag(nil, -1), 100000),
				wantErr: "short buffer for map"},
			// An entry takes at least 2 bytes, so the 4 bytes after the header,
			// these 3 and the keep field's, bound the count at 2.
			{name: "sized-count-over-buffer", payload: append(putZigzag(putZigzag(nil, -3), 2), 0x00, 0x00, 0x00),
				wantErr: "exceeds remaining buffer"},
			{name: "sized-count-at-buffer", payload: append(putZigzag(putZigzag(nil, -2), 2), 0x00, 0x00, 0x00)},
			{name: "negative-key-length-in-block", payload: putZigzag(putZigzag(nil, 1), -1),
				wantErr: "invalid negative"},
		}
		for _, c := range cells {
			t.Run(c.name, func(t *testing.T) {
				if c.wantErr == "" {
					censusAssertSkip(t, res, censusSkipWire(c.payload))
					return
				}
				censusAssertSkipErr(t, res, censusSkipWire(c.payload), c.wantErr)
			})
		}
	})

	t.Run("array-of-null-zero-byte-cap", func(t *testing.T) {
		// Zero-byte items make the count the only cost driver. The cap
		// (maxZeroByteItems, 1<<20 items in one value) must hold on the skip
		// path exactly as on the value path. This is a foreign writer's wire,
		// since our own encoder refuses to produce an over-cap array.
		const zeroByteCap = 1 << 20
		const capErr = "more than 1048576 zero-byte items"
		res := censusResolve(t, `{"type":"array","items":"null"}`)
		natural := avro.MustParse(`{"type":"array","items":"null"}`)

		atCap := putZigzag(putZigzag(nil, zeroByteCap), 0)
		censusAssertSkip(t, res, censusSkipWire(atCap))
		var got []any
		if _, err := natural.Decode(atCap, &got); err != nil || len(got) != zeroByteCap {
			t.Fatalf("natural at-cap: err=%v len=%d", err, len(got))
		}

		overCap := putZigzag(putZigzag(nil, zeroByteCap+1), 0)
		censusAssertSkipErr(t, res, censusSkipWire(overCap), capErr)
		if _, err := natural.Decode(overCap, &got); err == nil ||
			!strings.Contains(err.Error(), capErr) {
			t.Fatalf("natural over-cap: err=%v", err)
		}

		// The cap is cumulative across blocks: the cap in one block plus 1 in
		// the next must reject (a per-block check would pass both).
		cumulative := putZigzag(putZigzag(putZigzag(nil, zeroByteCap), 1), 0)
		censusAssertSkipErr(t, res, censusSkipWire(cumulative), capErr)
	})
}

// TestMatrix_SkipByteSizeAuthority pins which authority each path trusts when a
// size-prefixed block's byte size disagrees with its items, an inconsistency
// only a corrupt or adversarial writer produces. There the spec's dual framing
// genuinely diverges. Our value path decodes |count| items and ignores the
// size, like Java's readArrayStart/arrayNext and fastavro's read path. Our skip
// path jumps the declared size and ignores the items, like Java's skip
// (BinaryDecoder.java:436-444) and compiled fastavro's. That reference's
// pure-Python fallback is instead item-driven, so a no-C-extension install
// lands where the items end.
//
// On a lying-size wire each authority lands at a different offset, so our two
// paths read different trailing fields. That is pinned, so a future "fix"
// aligning one onto the other trips this cell and forces the cross-impl
// discussion.
func TestMatrix_SkipByteSizeAuthority(t *testing.T) {
	item, err := avro.MustParse(`"string"`).AppendEncode(nil, "x")
	if err != nil {
		t.Fatal(err)
	}
	const keepA, keepB = int32(7), int32(9)

	// Block: count -1, size = len(item)+1+1, so the size annexes the item,
	// the array terminator, and keepA's byte.
	//
	//   [-1][size][item "x"][0x00 terminator][keepA][0x00 terminator][keepB]
	//   value path: 1 item ─┘  end of array ─┘ keep=A
	//   skip path:  ───────── jump size ──────────┘ end of array ─┘ keep=B
	var payload []byte
	payload = putZigzag(payload, -1)
	payload = putZigzag(payload, int64(len(item))+2)
	payload = append(payload, item...)
	payload = append(payload, 0x00)
	payload = putZigzag(payload, int64(keepA))
	payload = append(payload, 0x00)
	payload = putZigzag(payload, int64(keepB))

	w := avro.MustParse(`{"type":"record","name":"R","fields":[
		{"name":"drop","type":{"type":"array","items":"string"}},
		{"name":"keep","type":"int"}]}`)

	// Value path (writer schema): items are the authority, so keep = keepA.
	var full map[string]any
	rest, err := w.Decode(payload, &full)
	if err != nil {
		t.Fatalf("value-path decode: %v", err)
	}
	if full["keep"] != keepA {
		t.Fatalf("value path read keep=%#v, want %d (items are the authority)", full["keep"], keepA)
	}
	if want := []any{"x"}; len(full["drop"].([]any)) != 1 || full["drop"].([]any)[0] != want[0] {
		t.Fatalf("value path drop=%#v", full["drop"])
	}
	// The value path stops where the items end; keepB's trailing bytes are
	// honest leftover.
	if len(rest) == 0 {
		t.Fatal("value path consumed the skip-authority tail")
	}

	// Skip path (resolved, drop dropped): the size is the authority. The
	// jump lands past keepA, and the walker reads the second terminator and
	// keepB.
	r := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"keep","type":"int"}]}`)
	res, err := avro.Resolve(w, r)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	var skipped map[string]any
	if _, err := res.Decode(payload, &skipped); err != nil {
		t.Fatalf("skip-path decode: %v", err)
	}
	if skipped["keep"] != keepB {
		t.Fatalf("skip path read keep=%#v, want %d (the declared size is the authority, matching Java's doSkipItems)", skipped["keep"], keepB)
	}
}

// TestMatrix_SkipNestedContainerFraming extends the flat skip-framing net
// (TestMatrix_ForeignFramingThroughSkip) to nested containers. Every legal
// outer framing of an array<array<map<string>>> the reader drops must be
// consumed exactly, with the trailing field intact. The nested walkers
// (skipArray to skipArray to skipMap to skipString) each re-enter the shared
// block grammar. A framing mishandled at any depth mis-positions every byte
// after it.
func TestMatrix_SkipNestedContainerFraming(t *testing.T) {
	inner := avro.MustParse(`{"type":"array","items":{"type":"map","values":"string"}}`)
	items := make([][]byte, 3)
	for i, v := range []any{
		[]any{map[string]any{"a": "x"}},
		[]any{map[string]any{"b": "yy"}, map[string]any{}},
		[]any{},
	} {
		b, err := inner.AppendEncode(nil, v)
		if err != nil {
			t.Fatalf("inner encode %d: %v", i, err)
		}
		items[i] = b
	}

	res := censusResolve(t, `{"type":"array","items":{"type":"array","items":{"type":"map","values":"string"}}}`)
	for name, outer := range frameVariants(items) {
		t.Run(name, func(t *testing.T) {
			censusAssertSkip(t, res, censusSkipWire(outer))
		})
	}
}

// TestDifferentialFastavroReaderGrammar executes the fastavro side of the
// census matrices' calibrated claims. Each cell pins fastavro's observed
// verdict (1.12.2). An upgrade that changes it flips the cell and forces a
// deliberate recalibration, rather than a silently rotting comment.
func TestDifferentialFastavroReaderGrammar(t *testing.T) {
	o := startOracle(t)

	const enumSchema = `{"type":"enum","name":"E","symbols":["A","B","C"]}`
	writerRec := `{"type":"record","name":"R","fields":[
		{"name":"drop","type":` + enumSchema + `},
		{"name":"keep","type":"int"}]}`
	readerRec := `{"type":"record","name":"R","fields":[{"name":"keep","type":"int"}]}`

	hexOf := func(b []byte) string {
		const digits = "0123456789abcdef"
		out := make([]byte, 0, len(b)*2)
		for _, x := range b {
			out = append(out, digits[x>>4], digits[x&0xf])
		}
		return string(out)
	}

	t.Run("enum value path rejects out-of-range", func(t *testing.T) {
		resp := o.call(oracleJob{Op: "decode", Schema: json.RawMessage(enumSchema),
			Hex: hexOf(putZigzag(nil, 3))})
		if resp.OK {
			t.Errorf("fastavro accepted enum index 3 of 3 symbols: %v", resp.Values)
		}
	})

	t.Run("enum value path wraps negative index (calibration)", func(t *testing.T) {
		// fastavro's read_enum indexes the Python symbol list, so -1 wraps to
		// the last symbol. That is an accidental leniency we do not copy:
		// Java rejects, and silent wraparound is wrong output under cross-impl
		// rule 1. Pinned at the observed verdict: if a fastavro release starts
		// rejecting, this cell flips and the census comments recalibrate.
		resp := o.call(oracleJob{Op: "decode", Schema: json.RawMessage(enumSchema),
			Hex: hexOf(putZigzag(nil, -1))})
		if !resp.OK {
			t.Errorf("fastavro now REJECTS a negative enum index (%s) — recalibrate the census's wraparound note", resp.Err)
		} else if len(resp.Values) != 1 || resp.Values[0] != "C" {
			t.Errorf("fastavro negative-index enum decoded %v, want wraparound to \"C\"", resp.Values)
		}
	})

	t.Run("enum skip path discards out-of-range and negative", func(t *testing.T) {
		// fastavro's skip_enum is read_long with no symbol lookup: the
		// reference behavior our skipEnum mirrors.
		for _, idx := range []int64{3, -1} {
			wire := censusSkipWire(putZigzag(nil, idx))
			resp := o.call(oracleJob{Op: "readresolve", Schema: json.RawMessage(writerRec),
				Reader: json.RawMessage(readerRec), Hex: hexOf(wire)})
			if !resp.OK {
				t.Errorf("fastavro skip of enum index %d: %s", idx, resp.Err)
				continue
			}
			m, _ := resp.Values[0].(map[string]any)
			if got, _ := m["keep"].(float64); got != float64(censusKeep) {
				t.Errorf("fastavro keep after skipping enum index %d: %v", idx, resp.Values[0])
			}
		}
	})

	t.Run("union skip path rejects out-of-range", func(t *testing.T) {
		// fastavro's skip_union indexes writer_schema[index]: the same loud
		// reject as our skipUnion.
		writerU := `{"type":"record","name":"R","fields":[
			{"name":"drop","type":["int","string","boolean"]},
			{"name":"keep","type":"int"}]}`
		wire := censusSkipWire(putZigzag(nil, 3))
		resp := o.call(oracleJob{Op: "readresolve", Schema: json.RawMessage(writerU),
			Reader: json.RawMessage(readerRec), Hex: hexOf(wire)})
		if resp.OK {
			t.Errorf("fastavro skipped union index 3 of 3 branches: %v", resp.Values)
		}
	})

	t.Run("bytesize-lie: fastavro compiled skip is size-driven (calibration)", func(t *testing.T) {
		// The TestMatrix_SkipByteSizeAuthority wire: fastavro's compiled
		// skip (_read.pyx skip_array) jumps the declared size exactly like
		// our skip and Java's doSkipItems, landing on keep=9. Its
		// pure-Python fallback is item-driven and would read keep=7; this
		// cell pins the compiled implementation every normal install runs.
		item, _ := avro.MustParse(`"string"`).AppendEncode(nil, "x")
		var payload []byte
		payload = putZigzag(payload, -1)
		payload = putZigzag(payload, int64(len(item))+2)
		payload = append(payload, item...)
		payload = append(payload, 0x00)
		payload = putZigzag(payload, 7)
		payload = append(payload, 0x00)
		payload = putZigzag(payload, 9)
		writerA := `{"type":"record","name":"R","fields":[
			{"name":"drop","type":{"type":"array","items":"string"}},
			{"name":"keep","type":"int"}]}`
		resp := o.call(oracleJob{Op: "readresolve", Schema: json.RawMessage(writerA),
			Reader: json.RawMessage(readerRec), Hex: hexOf(payload)})
		if !resp.OK {
			t.Errorf("fastavro rejected the size-lie wire: %s (recalibrate the authority table)", resp.Err)
			return
		}
		m, _ := resp.Values[0].(map[string]any)
		if got, _ := m["keep"].(float64); got != 9 {
			t.Errorf("fastavro read keep=%v on the size-lie wire, want 9 (size-driven compiled skip, matching Java and twmb); recalibrate the authority table", resp.Values[0])
		}
	})

	t.Run("zero-byte over-cap: fastavro reads uncapped (calibration)", func(t *testing.T) {
		// fastavro has no zero-byte-item cap: it reads 4097 nulls happily.
		// Our reject is the documented DOS-resistance divergence
		// (maxZeroByteItems); this cell witnesses the reference's accept, so
		// the divergence stays an executed fact, not a stale claim.
		writerN := `{"type":"record","name":"R","fields":[
			{"name":"drop","type":{"type":"array","items":"null"}},
			{"name":"keep","type":"int"}]}`
		wire := censusSkipWire(putZigzag(putZigzag(nil, 4097), 0))
		resp := o.call(oracleJob{Op: "readresolve", Schema: json.RawMessage(writerN),
			Reader: json.RawMessage(readerRec), Hex: hexOf(wire)})
		if !resp.OK {
			t.Errorf("fastavro rejected 4097 zero-byte items (%s) — it may have grown a cap; recalibrate the divergence note", resp.Err)
			return
		}
		m, _ := resp.Values[0].(map[string]any)
		if got, _ := m["keep"].(float64); got != float64(censusKeep) {
			t.Errorf("fastavro keep after 4097-null skip: %v", resp.Values[0])
		}
	})
}

// TestDifferentialFastavroPromotion executes every spec promotion pair, plus the
// two value-level resolution features, against fastavro's resolved read. Per
// cell the writer wire is byte-parity-checked, then the same wire is
// resolved-read by both and the values compared. A third leg drives the
// writer-shaped JSON through the resolved schema's DecodeJSON. It must land
// exactly where the binary resolved read lands: the wire format cannot change
// resolution semantics.
//
// Mantissa-boundary values make the reader-width contract observable: we
// convert through the reader's width, matching Java's ResolvingDecoder
// readDouble(). fastavro (observed 1.12.2) returns the writer's value at full
// precision. The bytes-to-string cell is the other divergence: we preserve
// the raw bytes in the Go string as Java's Utf8 does, and fastavro's strict
// utf-8 decode rejects. Both are pinned at the observed verdicts, so a release
// that changes either forces a deliberate recalibration.
func TestDifferentialFastavroPromotion(t *testing.T) {
	o := startOracle(t)

	const f32b = 1 << 24 // 2^24: +1 is the smallest positive int not exactly float32-representable
	const f64b = 1 << 53 // 2^53: +1 is the smallest positive int not exactly float64-representable

	cells := []struct {
		name    string
		writer  string
		reader  string
		val     any    // writer value, twmb-typed
		valJSON string // the same value in the oracle's JSON transport form
		kind    string // oracle Kind tag ("bytes" for base64 transport)
		wJSON   string // the writer-SHAPED Avro-JSON text of val (bytes are codepoint strings)
		want    any    // twmb resolved-decode expectation (into an any target)
		// wantF64: non-nil for float-reader cells, meaning we also decode
		// into a float64 target and assert this value. An any target
		// materializes the reader's float32 and re-rounds at assignment,
		// which would mask a conversion arm that lost the float32 narrowing.
		// The float64 target observes the intermediate directly.
		wantF64 any

		// fastavro's resolved read, exactly one of:
		//   fastWant:  assert values[0] equals this (JSON-decoded form:
		//              numbers arrive as float64, records as map[string]any).
		//   fastBytes: the datum is Python bytes, so a resolution accept is
		//              classified via the oracle's "not JSON serializable"
		//              transport error. schemaless_reader returned; a
		//              resolution reject raises before the response dumps.
		//   fastErr:   assert NOT ok and the error contains this. A
		//              calibrated divergence: fastavro rejects wire we and
		//              Java accept.
		fastWant  any
		fastBytes bool
		fastErr   string
	}{
		{name: "int-to-long", writer: `"int"`, reader: `"long"`,
			val: int32(math.MinInt32), valJSON: `-2147483648`, wJSON: `-2147483648`,
			want: int64(math.MinInt32), fastWant: float64(math.MinInt32)},
		{name: "int-to-float-mantissa", writer: `"int"`, reader: `"float"`,
			val: int32(f32b + 1), valJSON: `16777217`, wJSON: `16777217`,
			want: float32(f32b), wantF64: float64(float32(f32b + 1)),
			fastWant: float64(f32b + 1)}, // twmb+Java float32-round; fastavro full precision
		{name: "int-to-double", writer: `"int"`, reader: `"double"`,
			val: int32(f32b + 1), valJSON: `16777217`, wJSON: `16777217`,
			want: float64(f32b + 1), fastWant: float64(f32b + 1)}, // every int32 is float64-exact
		{name: "long-to-float-mantissa", writer: `"long"`, reader: `"float"`,
			val: int64(f32b + 1), valJSON: `16777217`, wJSON: `16777217`,
			want: float32(f32b), wantF64: float64(float32(f32b + 1)),
			fastWant: float64(f32b + 1)}, // twmb+Java float32-round; fastavro full precision
		{name: "long-to-double-mantissa", writer: `"long"`, reader: `"double"`,
			val: int64(f64b + 1), valJSON: `9007199254740993`, wJSON: `9007199254740993`,
			// 2^53+1 rounds to 2^53 at the float64 mantissa on both sides.
			// We convert, and fastavro's raw int collapses identically in
			// the JSON transport. So the cell agrees, while still proving
			// the wire carried the unrounded long.
			want: float64(f64b), fastWant: float64(f64b)},
		{name: "float-to-double", writer: `"float"`, reader: `"double"`,
			// 0.1 is not float32-exact: the widened double must be the
			// float32 value 0.10000000149011612, not 0.1. Both impls widen
			// the wire's float32 bit pattern.
			val: float32(0.1), valJSON: `0.1`, wJSON: `0.1`,
			want: float64(float32(0.1)), fastWant: float64(float32(0.1))},
		{name: "string-to-bytes", writer: `"string"`, reader: `"bytes"`,
			val: "h✓i", valJSON: `"h✓i"`, wJSON: `"h✓i"`,
			want: []byte("h✓i"), fastBytes: true},
		{name: "bytes-to-string-valid-utf8", writer: `"bytes"`, reader: `"string"`,
			val: []byte("ok✓"), valJSON: `"b2vinJM="`, kind: "bytes",
			// bytes as Avro-JSON: each byte codepoint-mapped (utf-8 e2 9c 93).
			wJSON: `"ok\u00e2\u009c\u0093"`,
			want:  "ok✓", fastWant: "ok✓"},
		{name: "bytes-to-string-invalid-utf8", writer: `"bytes"`, reader: `"string"`,
			val: []byte{0x68, 0xff, 0x69}, valJSON: `"aP9p"`, kind: "bytes", wJSON: `"h\u00ffi"`,
			want:    "h\xffi", // raw bytes preserved, Java Utf8 semantics
			fastErr: "can't decode"},
		{name: "enum-reader-default", writer: `{"type":"enum","name":"E","symbols":["A","B","C"]}`,
			reader: `{"type":"enum","name":"E","symbols":["A","B"],"default":"A"}`,
			val:    "C", valJSON: `"C"`, wJSON: `"C"`,
			want: "A", fastWant: "A"},
		{name: "field-default-fill", writer: `{"type":"record","name":"R","fields":[{"name":"a","type":"int"}]}`,
			reader: `{"type":"record","name":"R","fields":[{"name":"a","type":"int"},{"name":"b","type":"string","default":"d"}]}`,
			val:    map[string]any{"a": int32(7)}, valJSON: `{"a":7}`, wJSON: `{"a":7}`,
			want: map[string]any{"a": int32(7), "b": "d"}, fastWant: map[string]any{"a": float64(7), "b": "d"}},
	}

	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			w := avro.MustParse(c.writer)
			r := avro.MustParse(c.reader)

			wire, err := w.Encode(c.val)
			if err != nil {
				t.Fatalf("twmb encode: %v", err)
			}

			// Writer-wire byte parity: both impls must produce the same
			// bytes for the writer value, so the resolved reads below
			// consume one agreed wire. None of these schemas contain maps,
			// whose entry order would legitimately differ.
			enc := o.call(oracleJob{Op: "encode", Schema: json.RawMessage(c.writer),
				Value: json.RawMessage(c.valJSON), Kind: c.kind})
			if !enc.OK {
				t.Fatalf("fastavro encode: %s", enc.Err)
			}
			if got := hex.EncodeToString(wire); got != enc.Hex {
				t.Fatalf("writer wire mismatch:\n twmb     %s\n fastavro %s", got, enc.Hex)
			}

			// twmb resolved read.
			res, err := avro.Resolve(w, r)
			if err != nil {
				t.Fatalf("twmb Resolve: %v", err)
			}
			var got any
			rest, err := res.Decode(wire, &got)
			if err != nil {
				t.Fatalf("twmb resolved decode: %v", err)
			}
			if len(rest) != 0 {
				t.Fatalf("twmb resolved decode left %d bytes", len(rest))
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Fatalf("twmb resolved decode: got %T %#v, want %T %#v", got, got, c.want, c.want)
			}
			if c.wantF64 != nil {
				var f64 float64
				if _, err := res.Decode(wire, &f64); err != nil {
					t.Fatalf("twmb resolved decode into float64: %v", err)
				}
				if f64 != c.wantF64.(float64) {
					t.Fatalf("twmb resolved decode into float64: got %v, want %v (reader-width rounding must happen at the conversion, not the target assignment)", f64, c.wantF64)
				}
			}

			// twmb resolved JSON read of the writer-shaped JSON: same
			// landing point as the binary resolved read, both targets.
			var jgot any
			if err := res.DecodeJSON([]byte(c.wJSON), &jgot); err != nil {
				t.Fatalf("twmb resolved DecodeJSON: %v", err)
			}
			if !reflect.DeepEqual(jgot, c.want) {
				t.Fatalf("twmb resolved DecodeJSON: got %T %#v, want %T %#v", jgot, jgot, c.want, c.want)
			}
			if c.wantF64 != nil {
				var f64 float64
				if err := res.DecodeJSON([]byte(c.wJSON), &f64); err != nil {
					t.Fatalf("twmb resolved DecodeJSON into float64: %v", err)
				}
				if f64 != c.wantF64.(float64) {
					t.Fatalf("twmb resolved DecodeJSON into float64: got %v, want %v (reader-width rounding must happen at the conversion, not the target assignment)", f64, c.wantF64)
				}
			}

			// fastavro resolved read of the same wire.
			resp := o.call(oracleJob{Op: "readresolve", Schema: json.RawMessage(c.writer),
				Reader: json.RawMessage(c.reader), Hex: hex.EncodeToString(wire)})
			switch {
			case c.fastErr != "":
				if resp.OK {
					t.Fatalf("fastavro accepted (%v), want reject containing %q — recalibrate the divergence note", resp.Values, c.fastErr)
				}
				if !strings.Contains(resp.Err, c.fastErr) {
					t.Fatalf("fastavro error %q does not contain %q", resp.Err, c.fastErr)
				}
			case c.fastBytes:
				if !resp.OK && !strings.Contains(resp.Err, "not JSON serializable") {
					t.Fatalf("fastavro resolved read failed: %s", resp.Err)
				}
			default:
				if !resp.OK {
					t.Fatalf("fastavro resolved read failed: %s", resp.Err)
				}
				if len(resp.Values) != 1 || !reflect.DeepEqual(resp.Values[0], c.fastWant) {
					t.Fatalf("fastavro resolved value %#v, want %#v", resp.Values, c.fastWant)
				}
			}
		})
	}
}

// ---------- encode_error_identity_census_test.go ----------

// Error-identity contract (doc.go "# Errors"): encode-side user-value failures
// are errors.As-able to *SemanticError on both wires. Decode-side wire-content
// failures are plain errors on both. Three encode-side families deliberately
// agree as plain on both wires instead. On a typed nil pointer both surface the
// shared indirection sentinel. On a CustomType.Encode callback error the user's
// own error value is returned verbatim, and on an invalid UUID string against
// fixed(16)+uuid parseUUID's error is bare.
//
// We assert identity at top level: at record positions recordFieldError wraps
// every field error in a *SemanticError. A record-position probe therefore
// cannot distinguish a wrapped arm from an unwrapped one, which the
// record-position subtest documents.

// encodeIdentityBothWires runs v through Encode and EncodeJSON, and we assert
// both reject it with the same *SemanticError verdict and the same text.
func encodeIdentityBothWires(t *testing.T, schema string, v any, wantSemantic bool) {
	t.Helper()
	s := avrotest.MustParse(t, schema)
	_, errB := s.Encode(v)
	_, errJ := s.EncodeJSON(v)
	if errB == nil || errJ == nil {
		t.Fatalf("want both wires to reject; binary=%v json=%v", errB, errJ)
	}
	if errB.Error() != errJ.Error() {
		t.Errorf("error text diverges across wires:\n  binary: %s\n  json:   %s", errB, errJ)
	}
	var seB, seJ *avro.SemanticError
	asB := errors.As(errB, &seB)
	asJ := errors.As(errJ, &seJ)
	if asB != asJ {
		t.Errorf("SemanticError identity diverges across wires: binary=%v json=%v (binary err %q, json err %q)",
			asB, asJ, errB, errJ)
	}
	if asB != wantSemantic {
		t.Errorf("binary SemanticError=%v, want %v (err %q)", asB, wantSemantic, errB)
	}
	if asJ != wantSemantic {
		t.Errorf("json SemanticError=%v, want %v (err %q)", asJ, wantSemantic, errJ)
	}
}

// TestMatrix_UntypedNilEncodeSemanticErrorBothWires pins one family: an untyped
// nil, a nil interface or no value at all, against a schema that cannot be
// null is an encode-side user-value failure. Every kind at every position
// gives the one *SemanticError for its kind with "cannot encode nil", on both
// wire formats. A typed nil pointer is a different family: both wires surface
// the plain indirection sentinel. Nil against a null schema or a union with a
// null branch succeeds on both wires.
func TestMatrix_UntypedNilEncodeSemanticErrorBothWires(t *testing.T) {
	kinds := []struct {
		schema   string
		avroType string
	}{
		{`"boolean"`, "boolean"},
		{`"int"`, "int"},
		{`"long"`, "long"},
		{`"float"`, "float"},
		{`"double"`, "double"},
		{`"string"`, "string"},
		{`"bytes"`, "bytes"},
		{`{"type":"enum","name":"E","symbols":["A"]}`, "enum"},
		{`{"type":"fixed","name":"F","size":2}`, "fixed"},
		{`{"type":"record","name":"R","fields":[{"name":"x","type":"int"}]}`, "record"},
		{`{"type":"array","items":"int"}`, "array"},
		{`{"type":"map","values":"int"}`, "map"},
		{`["int","string"]`, "union"},
		{`{"type":"bytes","logicalType":"decimal","precision":4,"scale":0}`, "bytes"},
		{`{"type":"fixed","name":"F","size":4,"logicalType":"decimal","precision":4,"scale":0}`, "fixed"},
		{`{"type":"bytes","logicalType":"big-decimal"}`, "bytes"},
		{`{"type":"string","logicalType":"uuid"}`, "string"},
		{`{"type":"fixed","name":"F","size":16,"logicalType":"uuid"}`, "fixed"},
		{`{"type":"int","logicalType":"date"}`, "int"},
		{`{"type":"int","logicalType":"time-millis"}`, "int"},
		{`{"type":"long","logicalType":"time-micros"}`, "long"},
		{`{"type":"long","logicalType":"timestamp-millis"}`, "long"},
		{`{"type":"fixed","name":"F","size":12,"logicalType":"duration"}`, "fixed"},
	}
	positions := []struct {
		name   string
		schema func(kind string) string
		v      any
		field  string
	}{
		{"top level", func(k string) string { return k }, nil, ""},
		{"top level, behind a pointer", func(k string) string { return k }, new(any), ""},
		{"array item", func(k string) string { return `{"type":"array","items":` + k + `}` }, []any{nil}, ""},
		{"map value", func(k string) string { return `{"type":"map","values":` + k + `}` }, map[string]any{"k": nil}, ""},
		{"record field of a map", func(k string) string {
			return `{"type":"record","name":"W","fields":[{"name":"f","type":` + k + `}]}`
		}, map[string]any{"f": nil}, "f"},
		{"record field of a struct", func(k string) string {
			return `{"type":"record","name":"W","fields":[{"name":"f","type":` + k + `}]}`
		}, struct {
			F any `avro:"f"`
		}{}, "f"},
	}
	for _, k := range kinds {
		for _, pos := range positions {
			t.Run(pos.name+"/"+k.schema, func(t *testing.T) {
				schema := pos.schema(k.schema)
				encodeIdentityBothWires(t, schema, pos.v, true)
				_, err := avrotest.MustParse(t, schema).Encode(pos.v)
				var se *avro.SemanticError
				if !errors.As(err, &se) || se.AvroType != k.avroType || se.Field != pos.field || se.Err == nil || se.Err.Error() != "cannot encode nil" {
					t.Errorf("want the nil error of %s at field %q, got %v", k.avroType, pos.field, err)
				}
			})
		}
	}
	t.Run("control: typed nil pointer is plain on both wires", func(t *testing.T) {
		encodeIdentityBothWires(t, `"string"`, (*string)(nil), false)
		// A union with no null branch has no branch for it.
		_, err := avrotest.MustParse(t, `["int","string"]`).Encode((*string)(nil))
		if err == nil || !strings.Contains(err.Error(), "no matching branch") {
			t.Errorf("a typed nil in a union with no null branch: %v, want no matching branch", err)
		}
	})
	t.Run("control: nil against null schema succeeds on both wires", func(t *testing.T) {
		s := avrotest.MustParse(t, `"null"`)
		if _, err := s.Encode(nil); err != nil {
			t.Errorf("binary: %v", err)
		}
		out, err := s.EncodeJSON(nil)
		if err != nil || string(out) != "null" {
			t.Errorf("json: out %q err %v, want null", out, err)
		}
	})
	t.Run("control: nil against nullable union succeeds on both wires", func(t *testing.T) {
		s := avrotest.MustParse(t, `["null","int"]`)
		if _, err := s.Encode(nil); err != nil {
			t.Errorf("binary: %v", err)
		}
		out, err := s.EncodeJSON(nil)
		if err != nil || string(out) != "null" {
			t.Errorf("json: out %q err %v, want null", out, err)
		}
	})
}

// TestMatrix_EncodeErrorIdentityCensus drives one triggering input per
// error-return family at top level through both encoders, and we assert
// the family's identity contract. The census exists to catch a new or
// edited error return in either encoder. One that drops (or spuriously
// adds) *SemanticError identity for a whole family fails here, rather
// than surfacing as a per-wire errors.As difference in user code.
func TestMatrix_EncodeErrorIdentityCensus(t *testing.T) {
	type symbol string
	semantic := []struct {
		name   string
		schema string
		v      any
	}{
		{"untyped nil, non-nullable", `"string"`, nil},
		{"untyped nil, no-null union", `["int","string"]`, nil},
		{"untyped nil, array element", `{"type":"array","items":"int"}`, []any{nil}},
		{"type mismatch, string", `"string"`, 42},
		{"type mismatch, int", `"int"`, "hello"},
		{"type mismatch, bytes", `"bytes"`, 42},
		{"type mismatch, boolean", `"boolean"`, "x"},
		{"json.Number content, fractional into int", `"int"`, json.Number("1.5")},
		{"json.Number content, exponent overflows int", `"int"`, json.Number("1e10")},
		{"enum unknown symbol", `{"type":"enum","name":"E","symbols":["A","B"]}`, "C"},
		{"enum unknown symbol, named string", `{"type":"enum","name":"E","symbols":["A","B"]}`, symbol("C")},
		{"enum unknown symbol, text marshaler", `{"type":"enum","name":"E","symbols":["A","B"]}`, sfTextBoth{S: "C"}},
		{"enum ordinal out of range", `{"type":"enum","name":"E","symbols":["A","B"]}`, 99},
		{"fixed size mismatch", `{"type":"fixed","name":"F","size":4}`, []byte{1, 2, 3}},
		{"fixed size mismatch, array", `{"type":"fixed","name":"F","size":4}`, [3]byte{1, 2, 3}},
		{"fixed size mismatch, string", `{"type":"fixed","name":"F","size":4}`, "abc"},
		{"missing defaultless field", `{"type":"record","name":"R","fields":[{"name":"f","type":"int"}]}`, map[string]any{}},
		{"missing defaultless field, typed map", `{"type":"record","name":"R","fields":[{"name":"f","type":"int"}]}`, map[string]int32{}},
		// Parse records that this default has no end, and both wires return
		// that verdict rather than walk the default.
		{"missing field whose default has no end", `{"type":"record","name":"R","fields":[{"name":"n","type":["R","null"],"default":{}}]}`, map[string]any{}},
		{"union no branch matched", `["int","string"]`, struct{ X int }{1}},
		// The no-match wrap must be unconditional, as serUnion's is,
		// not inherited from the last branch error's chain. A typed
		// nil's per-branch failure is the plain indirection sentinel,
		// so this row fails if the union dispatcher forwards it bare.
		{"union no branch matched, typed nil", `["int","string"]`, (*string)(nil)},
		{"decimal precision exceeded", `{"type":"bytes","logicalType":"decimal","precision":2,"scale":0}`, big.NewRat(12345, 1)},
		{"decimal non-numeric string", `{"type":"bytes","logicalType":"decimal","precision":4,"scale":0}`, "12x"},
		{"map key not a JSON number", `{"type":"map","values":"int"}`, map[json.Number]int32{json.Number("abc"): 1}},
		{"timestamp-millis out of range", `{"type":"long","logicalType":"timestamp-millis"}`, time.Date(300000000, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"date out of range", `{"type":"int","logicalType":"date"}`, time.Date(6000000, 1, 1, 0, 0, 0, 0, time.UTC)},
		// A field of a struct you pass by pointer takes the compiled encoder.
		{"date out of range, struct field", `{"type":"record","name":"R","fields":[{"name":"d","type":{"type":"int","logicalType":"date"}}]}`,
			&struct {
				D time.Time `avro:"d"`
			}{time.Date(6000000, 1, 1, 0, 0, 0, 0, time.UTC)}},
		{"time-millis duration out of range", `{"type":"int","logicalType":"time-millis"}`, 700 * time.Hour},
		{"one array of zero-byte items past the cap", `{"type":"array","items":"null"}`, make([]any, 1<<20+1)},
	}
	for _, row := range semantic {
		t.Run("semantic/"+row.name, func(t *testing.T) {
			encodeIdentityBothWires(t, row.schema, row.v, true)
		})
	}

	plain := []struct {
		name   string
		schema string
		v      any
	}{
		{"typed nil pointer", `"string"`, (*string)(nil)},
		{"typed nil pointer, array element", `{"type":"array","items":"int"}`, []*int32{nil}},
		{"typed nil pointer, map value", `{"type":"map","values":"int"}`, map[string]*int32{"k": nil}},
		{"pointer chain past the cap", `"string"`, ptrChain(reflect.ValueOf("x"), ptrIndirectCap+1).Interface()},
		{"pointer chain past the cap, array element", `{"type":"array","items":"int"}`, []any{ptrChain(reflect.ValueOf(int32(1)), ptrIndirectCap+1).Interface()}},
		{"invalid UUID string into fixed-uuid", `{"type":"fixed","name":"U","size":16,"logicalType":"uuid"}`, "zz"},
		// The encoders check the total of a value's zero-byte items once the
		// value is written, and name no field. A union picks the same branch
		// on both: here the first, whose arrays pass the cap together, though
		// the second, whose items are not zero-byte, would take the value.
		{"zero-byte items of two arrays past the cap together",
			`{"type":"record","name":"R","fields":[{"name":"a","type":{"type":"array","items":"null"}},{"name":"b","type":{"type":"array","items":"null"}}]}`,
			map[string]any{"a": make([]any, 1<<19), "b": make([]any, 1<<19+1)}},
		{"zero-byte items past the cap together, in a union's first branch",
			`[{"type":"record","name":"A","fields":[{"name":"a","type":{"type":"array","items":"null"}},{"name":"b","type":{"type":"array","items":"null"}}]},` +
				`{"type":"record","name":"B","fields":[{"name":"a","type":{"type":"array","items":["null","int"]}},{"name":"b","type":{"type":"array","items":["null","int"]}}]}]`,
			map[string]any{"a": make([]any, 600_000), "b": make([]any, 600_000)}},
	}
	for _, row := range plain {
		t.Run("plain/"+row.name, func(t *testing.T) {
			encodeIdentityBothWires(t, row.schema, row.v, false)
		})
	}
	t.Run("plain/zero-byte items past the cap together, in a type a SchemaCache shares", func(t *testing.T) {
		type e struct{}
		type z struct{ A, B []e }
		var c avro.SchemaCache
		if _, err := c.Parse(`{"type":"record","name":"Z","fields":[{"name":"A","type":{"type":"array","items":{"type":"record","name":"E","fields":[]}}},{"name":"B","type":{"type":"array","items":"E"}}]}`); err != nil {
			t.Fatal(err)
		}
		s, err := c.Parse(`{"type":"record","name":"H","fields":[{"name":"Z","type":"Z"}]}`)
		if err != nil {
			t.Fatal(err)
		}
		v := struct{ Z z }{z{make([]e, 1<<19+1), make([]e, 1<<19+1)}}
		if _, err := s.Encode(v); err == nil {
			t.Error("Encode wrote zero-byte items past the cap through a cached type")
		}
	})

	t.Run("plain/CustomType.Encode error returned verbatim", func(t *testing.T) {
		type myStr string
		boom := errors.New("boom")
		ct := avro.CustomType{
			AvroType: "string",
			GoType:   reflect.TypeOf(myStr("")),
			Encode:   func(v any, _ *avro.SchemaNode) (any, error) { return nil, boom },
		}
		s := avrotest.MustParse(t, `"string"`, avro.WithCustomType(ct))
		_, errB := s.Encode(myStr("x"))
		_, errJ := s.EncodeJSON(myStr("x"))
		if !errors.Is(errB, boom) || !errors.Is(errJ, boom) {
			t.Fatalf("want the callback's own error on both wires; binary=%v json=%v", errB, errJ)
		}
		var se *avro.SemanticError
		if errors.As(errB, &se) || errors.As(errJ, &se) {
			t.Errorf("callback errors are returned verbatim, not wrapped: binary As=%v json As=%v",
				errors.As(errB, &se), errors.As(errJ, &se))
		}
	})

	// Decode-side wire-content failures stay plain on both wire formats:
	// the wire named a symbol/index that the schema does not have.
	t.Run("decode/binary enum ordinal out of range is plain", func(t *testing.T) {
		s := avrotest.MustParse(t, `{"type":"enum","name":"E","symbols":["A","B"]}`)
		var out any
		_, err := s.Decode([]byte{0xC6, 0x01}, &out) // zigzag varint 99
		var se *avro.SemanticError
		if err == nil || errors.As(err, &se) {
			t.Errorf("want plain wire-content error, got %v (SemanticError=%v)", err, errors.As(err, &se))
		}
	})
	t.Run("decode/json enum unknown symbol is plain", func(t *testing.T) {
		s := avrotest.MustParse(t, `{"type":"enum","name":"E","symbols":["A","B"]}`)
		var out any
		err := s.DecodeJSON([]byte(`"C"`), &out)
		var se *avro.SemanticError
		if err == nil || errors.As(err, &se) {
			t.Errorf("want plain wire-content error, got %v (SemanticError=%v)", err, errors.As(err, &se))
		}
	})
	t.Run("decode/binary union index out of range is plain", func(t *testing.T) {
		s := avrotest.MustParse(t, `["int","string"]`)
		var out any
		_, err := s.Decode([]byte{0xC6, 0x01}, &out) // union index 99
		var se *avro.SemanticError
		if err == nil || errors.As(err, &se) {
			t.Errorf("want plain wire-content error, got %v (SemanticError=%v)", err, errors.As(err, &se))
		}
	})
	t.Run("decode/zero-byte items past the cap are plain on both wires", func(t *testing.T) {
		for _, row := range []struct {
			name     string
			items    string // null, or a union whose null takes a byte
			n        int
			target   func() any
			zeroByte bool // both wires refuse with the plain error of the cap
		}{
			{"any", `"null"`, 1<<20 + 1, func() any { return new(any) }, true},
			// Both wires find an item past the length before an item past the
			// cap.
			{"a Go array one item short", `"null"`, 1<<20 + 1, func() any { return new([1 << 20]struct{}) }, false},
			{"a Go array past the cap", `"null"`, 1<<20 + 2, func() any { return new([1<<20 + 1]struct{}) }, true},
			{"a Go array of one-byte items", `["null","int"]`, 1<<20 + 1, func() any { return new([1<<20 + 1]*int32) }, false},
		} {
			t.Run(row.name, func(t *testing.T) {
				s := avrotest.MustParse(t, `{"type":"array","items":`+row.items+`}`)
				wire := putZigzag(nil, int64(row.n))
				if row.items != `"null"` {
					wire = append(wire, make([]byte, row.n)...)
				}
				_, errB := s.Decode(append(wire, 0), row.target())
				errJ := s.DecodeJSON([]byte("[null"+strings.Repeat(",null", row.n-1)+"]"), row.target())
				if fmt.Sprint(errB) != fmt.Sprint(errJ) {
					t.Fatalf("binary: %v\njson: %v", errB, errJ)
				}
				var se *avro.SemanticError
				if row.zeroByte && (!errors.Is(errB, avro.ErrZeroByteItemsForTest) || errors.As(errB, &se)) {
					t.Errorf("want one plain wire-content error on both wires, got %v", errB)
				}
			})
		}
	})

	// Record positions mask family identity: recordFieldError wraps every
	// field error into a *SemanticError with the field path. Even the
	// families that are plain at top level carry SemanticError identity
	// here. That is why every row above asserts at top level.
	t.Run("record position wraps every family", func(t *testing.T) {
		s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[{"name":"f","type":"string"}]}`)
		in := map[string]any{"f": nil} // untyped nil field value
		_, errB := s.Encode(in)
		_, errJ := s.EncodeJSON(in)
		var seB, seJ *avro.SemanticError
		if !errors.As(errB, &seB) || seB.Field != "f" {
			t.Errorf("binary: want SemanticError with Field=f, got %v", errB)
		}
		if !errors.As(errJ, &seJ) || seJ.Field != "f" {
			t.Errorf("json: want SemanticError with Field=f, got %v", errJ)
		}
	})
}

// ---------- cap_compliance_table_test.go ----------

// ---------------------------------------------------------------------------
// The DoS-cap producer-compliance table.
//
// The rule: every reader-side cap needs a producer-side compliance check, with
// one documented exception. What the table adds is that we ask the rule of
// every cap and of every carrier, because a cap is not one question. The same
// bound is reachable through a wire value and through a schema default.
// Defaults are also pre-encoded by a separate walk sharing no code with the
// serializers. Four rounds in a row found the value-carrier face of a cap,
// fixed it, and left the default-carrier face for the next round.
//
// Three things make this a table rather than a pile of pins:
//
//   - Every cap carries an applicability verdict with its reason. Not every cap
//     bounds a wire value: one bounds a Go target type, another a pre-allocation
//     hint that refuses nothing. "Not applicable, because X" is a real cell.
//   - Expectations come from the rule, not from what the code does today. The
//     invariant is per-wire self-consistency: if Encode on a wire succeeds
//     then Decode on that same wire must, and no more. It is deliberately NOT
//     "the cap rejects on every wire": a cap may bound one wire alone, and
//     demanding uniform rejection would encode a false invariant and fail a
//     correct implementation.
//   - A cap added later lands with no row and fails until someone classifies it
//     (TestInvariant_EveryCapIsClassified). Without that the table is a snapshot
//     of today's caps and the next one repeats the last four rounds.
// ---------------------------------------------------------------------------

type capApplicability string

const (
	// capWireValue: the cap refuses wire content, so both carriers must comply.
	capWireValue capApplicability = "wire-value"
	// capReaderOnly: reader-only by design, the documented exception. The
	// table asserts the exception rather than closing it.
	capReaderOnly capApplicability = "reader-only-by-design"
	// capNotApplicable: the cap has no wire-value face at all.
	capNotApplicable capApplicability = "not-applicable"
	// capUnruled: nothing settles this cell yet. Reported, never guessed.
	capUnruled capApplicability = "UNRULED"
)

// capDriver builds an over-cap and an at-cap case for one cap at one nesting,
// for one carrier. A nil driver means the row is classified but not driven.
type capDriver struct {
	// inner is the leaf schema the cap lives on.
	inner string
	// overCapDefault / atCapDefault render the leaf's JSON default literal.
	overCapDefault func() string
	atCapDefault   func() string
	// overCapValue / atCapValue render the leaf's Go value.
	overCapValue func() any
	atCapValue   func() any
}

type capRow struct {
	// konst is the identifier in the package sources. The completeness guard
	// matches on this, so a renamed constant fails loudly rather than silently
	// leaving the cap unwatched.
	konst         string
	applicability capApplicability
	reason        string
	driver        *capDriver
	// limit is the row's stated bound and the shapes that reach it, and
	// noShapes is why a wire-value row has none.
	limit    *capLimit
	noShapes string
}

func codepointDefault(b []byte) string {
	var sb strings.Builder
	sb.Grow(len(b)*6 + 2)
	sb.WriteByte('"')
	for _, c := range b {
		fmt.Fprintf(&sb, "\\u%04x", c)
	}
	sb.WriteByte('"')
	return sb.String()
}

func capRows() []capRow {
	const zeroByteCap = 1 << 20
	const unscaledCap = 32 << 10
	raw := func(n int) []byte { return bytes.Repeat([]byte{0x01}, n) }
	nulls := func(n int) string {
		return "[" + strings.TrimSuffix(strings.Repeat("null,", n), ",") + "]"
	}
	anyNulls := func(n int) any {
		out := make([]any, n)
		return out
	}
	text := textLimits()

	return []capRow{
		{
			konst:         "maxDecimalUnscaledBytes",
			applicability: capWireValue,
			limit:         text["maxDecimalUnscaledBytes"],
			reason:        "bounds the unscaled byte length the decoder will base-convert; refuses wire content, so both carriers must comply",
			driver: &capDriver{
				inner:          `{"type":"bytes","logicalType":"decimal","precision":16384,"scale":0}`,
				overCapDefault: func() string { return codepointDefault(raw(unscaledCap + 1)) },
				atCapDefault:   func() string { return codepointDefault(raw(unscaledCap)) },
				overCapValue:   func() any { return raw(unscaledCap + 1) },
				atCapValue:     func() any { return raw(unscaledCap) },
			},
		},
		{
			konst:         "maxZeroByteItems",
			applicability: capWireValue,
			reason:        "bounds the zero-byte array items of one value, all its arrays together, on every encoder and decoder; refuses wire content, so both carriers must comply",
			limit: &capLimit{
				unit:    "zero-byte items",
				refused: func(err error) bool { return errors.Is(err, avro.ErrZeroByteItemsForTest) },
				shapes:  zeroByteShapes(),
				exempt: map[string]string{
					"schema": "the bound counts the items of a value, and a schema with a default past it must still parse",
					"type":   "a Go type has no items",
				},
				unbounded: map[string]string{
					"SkipUnknown DecodeJSON":       "the JSON skip reads no schema, so it cannot tell a zero-byte item, and the text has bytes for each item it skips",
					"DecodeJSON of an unknown key": "the JSON skip reads no schema, so it cannot tell a zero-byte item, and the text has bytes for each item it skips",
				},
			},
			driver: &capDriver{
				inner:          `{"type":"array","items":"null"}`,
				overCapDefault: func() string { return nulls(zeroByteCap + 1) },
				atCapDefault:   func() string { return nulls(zeroByteCap) },
				overCapValue:   func() any { return anyNulls(zeroByteCap + 1) },
				atCapValue:     func() any { return anyNulls(zeroByteCap) },
			},
		},
		{
			konst:         "maxDefaultWork",
			applicability: capWireValue,
			noShapes: "the bound is maxDefaultWork plus the size of the schema's defaults, so no number states it; " +
				"TestDoSBattery_C13_DefaultExpansion checks a default on each side of it",
			reason: "bounds what the defaults of one schema encode to, at parse. A schema past it does not parse, so no encoder " +
				"or decoder has one to comply with",
		},
		{
			konst:         "decimalScaleLimit",
			applicability: capWireValue,
			limit:         text["decimalScaleLimit"],
			reason: "bounds decimal scale/precision at BOTH parse and decode, and a default's scale is the schema's declared scale — " +
				"so the producer-side check is the parse-time one, and no default can carry a scale the parse did not already admit",
		},
		{
			konst:         "maxRatInputLen",
			applicability: capWireValue,
			limit:         text["maxRatInputLen"],
			reason: "bounds the string->big.Rat parse; the producer side is boundedRatFromString itself, which every encode-side " +
				"numeric-text carrier routes through. A stored decimal default is []byte, not text, so it does not reach this parse",
		},
		{
			konst:         "maxDepth",
			applicability: capWireValue,
			reason: "bounds recursion on every walk; the default pre-encode carries its own depth counter against this same constant " +
				"(encodeDefaultDepth), which is what makes a self-referential default an errTooDeep parse error rather than a stack overflow",
			limit: &capLimit{
				unit: "levels",
				refused: func(err error) bool {
					n := avro.CapLimitForTest["maxDepth"]
					return errors.Is(err, avro.ErrTooDeepForTest) || err != nil &&
						(strings.Contains(err.Error(), fmt.Sprintf("nests deeper than the supported limit (%d)", n)) ||
							strings.Contains(err.Error(), fmt.Sprintf("(exceeds depth %d)", n)))
				},
				shapes:   depthShapes(),
				skipCost: 1,
				unbounded: map[string]string{
					"SkipUnknown DecodeJSON":       "the JSON skip reads no schema; it loops, keeping a byte for each open bracket, so it needs no depth limit",
					"DecodeJSON of an unknown key": "the JSON skip reads no schema; it loops, keeping a byte for each open bracket, so it needs no depth limit",
				},
			},
		},
		{
			konst:         "maxMapPreAllocSize",
			applicability: capNotApplicable,
			reason: "NOT a reject: it caps the size hint passed to reflect.MakeMapWithSize, and larger maps still grow dynamically. " +
				"No wire is refused, so there is nothing for a producer to comply with",
		},
		{
			konst:         "maxIndirectDepth",
			applicability: capNotApplicable,
			reason: "bounds Go POINTER depth on a target type, not wire content. It has no default-carrier face at all — a schema " +
				"default is Avro-native data and names no Go type",
			limit: &capLimit{
				unit: "pointers",
				refused: func(err error) bool {
					return errors.Is(err, avro.ErrIndirectDeepForTest) || err != nil && strings.Contains(err.Error(),
						fmt.Sprintf("it unwraps at most %d consecutive pointer levels", avro.CapLimitForTest["maxIndirectDepth"]))
				},
				shapes: indirectShapes(),
				exempt: reasons("a decode makes the values of a new any, which have no pointer", anyDecodes, map[string]string{
					"schema": "a schema names no Go type",
					"skip":   "a skipped field is read into no Go value",
					"fill":   "a default is Avro data, which the fill entries read into an any",
				}),
			},
		},
		{
			konst:         "ocfSchemaSafetyLimit",
			applicability: capWireValue,
			noShapes:      "an input at the bound is a 64 MiB schema, which the cells would build and parse for each entry point",
			reason: "bounds the OCF header's avro.schema size, writer-checked. No default-carrier face: container metadata is " +
				"not schema-default data",
		},
		{
			konst:         "maxSchemaJSONNodes",
			applicability: capWireValue,
			noShapes:      "an input at the bound is a schema of a million nodes, which the cells would build and render for each entry point",
			reason: "the node-count half of the schema-tree walk budget, paired with maxSchemaJSONBytes — producer-side by " +
				"construction for the same reason: it bounds what the walk EMITS",
		},
		{
			konst:         "maxLaxIntDataLen",
			applicability: capWireValue,
			limit:         text["maxLaxIntDataLen"],
			reason: "bounds lax integer TEXT at parse; same shape as maxInt64LenientLen and maxParseFloatLen — the producer side " +
				"is bounded integer formatting",
		},
		{
			konst:         "maxParseErrorLen",
			applicability: capNotApplicable,
			reason: "bounds an ERROR MESSAGE's length (the error-echo amplification family), not accepted input. It refuses no " +
				"wire, so the producer-compliance rule has nothing to say about it",
		},
		{
			konst:         "maxConsecutiveEmptyReads",
			applicability: capNotApplicable,
			reason: "bounds a misbehaving io.Reader's empty-read livelock, a trust-boundary guard on the CALLER's reader rather " +
				"than on wire content; there is no producer of it to comply",
		},
		{
			konst:         "defaultMaxDecompressedBytes",
			applicability: capReaderOnly,
			reason: "the OCF block-size pair is READER-ONLY BY DESIGN — the documented exception to the producer-compliance rule. " +
				"Producer enforcement was implemented once and REVERTED: it traps data at flush and leaves an unclosable " +
				"compressed-size residual. The table asserts the exception; it must not be closed",
		},
		{
			konst:         "defaultMaxBlockBytes",
			applicability: capReaderOnly,
			reason: "the COMPRESSED half of the same reader-only pair. It was an inline literal until this table asked for it: a " +
				"bound with no name cannot be classified by a guard keyed on names, so the row recorded a hole rather than " +
				"covering one. Naming it also made ocfEagerBlockAllocLimit DERIVE from it instead of restating the same number " +
				"in a second spelling under a comment asserting the two were equal",
		},

		// Below: bounds the #11 entry does not enumerate. The completeness
		// guard surfaced them, which is the guard doing its job; the written
		// list was never the set of caps.
		{
			konst:         "maxSchemaJSONBytes",
			applicability: capWireValue,
			noShapes:      "an input at the bound renders to 64 MiB, which the cells would build and render for each entry point",
			reason: "bounds what the schema-tree walk EMITS. It is itself the producer-side check for the schema-TEXT channel, " +
				"paired with maxSchemaJSONDepth on the reading side; the rule is satisfied by construction here rather than by a separate charge",
		},
		{
			konst:         "maxSchemaJSONDepth",
			applicability: capWireValue,
			reason: "bounds schema-JSON nesting at parse; its producer counterpart is the walk depth budget that governs emission, " +
				"so a tree this package renders cannot exceed what it will re-read",
			limit: &capLimit{
				unit: "brackets",
				refused: func(err error) bool {
					return err != nil && strings.Contains(err.Error(),
						fmt.Sprintf("nests deeper than the supported limit (%d", avro.CapLimitForTest["maxSchemaJSONDepth"]))
				},
				shapes: bracketShapes(),
				exempt: map[string]string{
					"value": "the bound is on schema text, which a value does not have",
					"skip":  "the bound is on schema text, which a value does not have",
					"fill":  "a default nests a bracket for each level of its type, so it passes maxDepth before it reaches this bound",
					"SchemaFor": "SchemaFor writes a bracket or four for each level of a type, and a type of enough brackets passes " +
						"maxDepth, whose cells cover it",
				},
			},
		},
		{
			konst:         "maxPathDepth",
			applicability: capWireValue,
			noShapes: "a schema that Parse accepts nests at most maxDepth levels, and no pair of schemas is known that pairs up " +
				"100,000 steps deep",
			reason: "bounds how deep CheckCompatibility and Resolve pair up two schemas, not a value: no encoder writes " +
				"a pair of schemas, and a pair past it ends the process without it",
		},
		{
			konst:         "maxJSONValueNesting",
			applicability: capWireValue,
			noShapes: "the bracket pre-scan refuses schema text nested far less deep first; the one caller it does not cover, a " +
				"SchemaFor struct-tag default, needs a Go type for each n",
			reason: "bounds how deep the schema-text decoder descends, charged per CONTAINER so the boundary is the one a decode " +
				"into a generic tree has always drawn. On the two callers that decode a whole schema it is the looser of two " +
				"bounds and never the one that fires: Parse runs the far tighter bracket pre-scan first, and SchemaCache.Parse " +
				"normalizes before parse() but then hands the same text to it, so a schema too deep for the pre-scan is refused " +
				"either way. It is the first bound on the two callers the pre-scan never covers. One of them, a preserved field " +
				"default, is text an earlier parse already accepted. The other, a struct-tag default, is arbitrary text an author " +
				"typed; SchemaFor refuses a tag default nested past this bound, and Parse's bracket pre-scan refuses one nested less " +
				"that, inside the record SchemaFor builds around it, passes maxSchemaJSONDepth. There is no producer counterpart, " +
				"because nothing in this package emits that text",
		},
		{
			konst:         "maxParseFloatLen",
			applicability: capWireValue,
			limit:         text["maxParseFloatLen"],
			reason: "bounds float TEXT at parse; the producer counterpart is strconv formatting, whose output is bounded by the " +
				"float format itself, so no value this package emits can exceed it",
		},
		{
			konst:         "maxInt64LenientLen",
			applicability: capWireValue,
			limit:         text["maxInt64LenientLen"],
			reason: "bounds lenient int64 TEXT at parse; same shape as maxParseFloatLen — the producer side is bounded integer " +
				"formatting, so the text this package emits is always inside it",
		},
		{
			konst:         "defaultBlockBytes",
			applicability: capNotApplicable,
			reason: "the OCF writer's FLUSH THRESHOLD, not a bound on accepted input — it decides when a block is cut, and refuses " +
				"nothing. Distinct from the reader-only block-size pair despite the similar name",
		},
	}
}

// nestings are the shapes the leaf can sit at. This is the axis the
// default-carrier bug turned on. The charge was asked of the field's kind, so
// every nested leaf went unasked, and no existing generator varied it.
var capNestings = []struct {
	name string
	// field renders the record field holding the leaf, given the leaf schema
	// and a leaf default literal (empty for the value carrier).
	field func(inner, deflt string) string
	// value renders the Go value for the leaf at this nesting.
	value func(leaf any) any
}{
	{"flat", func(inner, d string) string { return fieldOf("d", inner, d) },
		func(leaf any) any { return leaf }},
	{"in-record", func(inner, d string) string {
		// The default has to sit on the outer field: a record-typed field
		// defaults as a whole object. Hanging it on the inner field instead
		// leaves the outer one defaultless, and the cell then measures
		// "missing key" rather than the cap.
		return fieldOf("d", `{"type":"record","name":"Inner","fields":[`+fieldOf("x", inner, "")+`]}`, objKeyOf("x", d))
	}, func(leaf any) any { return map[string]any{"x": leaf} }},
	{"in-array", func(inner, d string) string {
		return fieldOf("d", `{"type":"array","items":`+inner+`}`, arrOf(d))
	}, func(leaf any) any { return []any{leaf} }},
	{"in-map", func(inner, d string) string {
		return fieldOf("d", `{"type":"map","values":`+inner+`}`, objOf(d))
	}, func(leaf any) any { return map[string]any{"k": leaf} }},
	// A union default corresponds to the first branch, so the leaf's own
	// literal is the union's literal. This arm hid every cap until it was
	// driven. It selects a branch by trying each and keeping the first that
	// encodes, and it charged nothing at all.
	{"in-union", func(inner, d string) string {
		return fieldOf("d", `[`+inner+`,"null"]`, d)
	}, func(leaf any) any { return leaf }},
}

func fieldOf(name, typ, deflt string) string {
	if deflt == "" {
		return fmt.Sprintf(`{"name":%q,"type":%s}`, name, typ)
	}
	return fmt.Sprintf(`{"name":%q,"type":%s,"default":%s}`, name, typ, deflt)
}
func arrOf(d string) string {
	if d == "" {
		return ""
	}
	return "[" + d + "]"
}
func objKeyOf(k, d string) string {
	if d == "" {
		return ""
	}
	return `{"` + k + `":` + d + `}`
}
func objOf(d string) string {
	if d == "" {
		return ""
	}
	return `{"k":` + d + `}`
}

// TestMatrix_CapProducerCompliance drives cap x carrier x nesting x wire.
func TestMatrix_CapProducerCompliance(t *testing.T) {
	t.Parallel()
	var driven, unruled int
	for _, row := range capRows() {
		if row.konst == "maxZeroByteItems" && avro.RaceEnabledForTest {
			// Each cell counts a million items on one goroutine, which is
			// minutes of work for the race detector and nothing for it to find.
			t.Logf("not driven under the race detector: %s", row.konst)
			continue
		}
		if row.limit != nil {
			capLimitCells(t, row)
		}
		if row.applicability == capUnruled {
			t.Logf("UNRULED: %s — %s", row.konst, row.reason)
			unruled++
			continue
		}
		if row.driver == nil {
			t.Logf("classified, not driven: %s [%s] — %s", row.konst, row.applicability, row.reason)
			continue
		}
		d := row.driver
		for _, nest := range capNestings {
			for _, carrier := range []string{"value", "default"} {
				for _, over := range []bool{false, true} {
					label := fmt.Sprintf("%s/%s/%s/%s", row.konst, carrier, nest.name, map[bool]string{false: "at-cap", true: "over-cap"}[over])
					t.Run(label, func(t *testing.T) {
						driven++
						var schema string
						var val any
						if carrier == "default" {
							lit := d.atCapDefault
							if over {
								lit = d.overCapDefault
							}
							schema = recordOf(nest.field(d.inner, lit()))
							val = map[string]any{"keep": int32(7)}
						} else {
							schema = recordOf(nest.field(d.inner, ""))
							leaf := d.atCapValue
							if over {
								leaf = d.overCapValue
							}
							val = map[string]any{"d": nest.value(leaf()), "keep": int32(7)}
						}
						s, err := avro.Parse(schema)
						if err != nil {
							// The rule forbids a parse reject for an
							// unwritable default: a reader that drops the
							// field must still be able to read its data.
							t.Fatalf("schema must parse; the bound belongs on encode: %v", err)
						}
						capCheckWires(t, s, val, over)
					})
				}
			}
		}
	}
	t.Logf("driven cells: %d, unruled rows: %d", driven, unruled)
}

func recordOf(field string) string {
	return `{"type":"record","name":"R","fields":[` + field + `,{"name":"keep","type":"int"}]}`
}

// capCheckWires asserts per-wire self-consistency: on each wire independently,
// if Encode succeeded then Decode of that same output must succeed. We do NOT
// require the cap to reject on every wire. Some caps are binary-only because
// the JSON representation cannot amplify, and demanding uniform rejection would
// encode an invariant the rule does not state.
func capCheckWires(t *testing.T, s *avro.Schema, val any, over bool) {
	t.Helper()
	if b, err := s.Encode(val); err == nil {
		var sink any
		if _, derr := s.Decode(b, &sink); derr != nil {
			t.Errorf("binary: Encode produced %d bytes its own Decode refuses: %v", len(b), derr)
		}
	}
	if j, err := s.EncodeJSON(val); err == nil {
		var sink any
		if derr := s.DecodeJSON(j, &sink); derr != nil {
			t.Errorf("json: EncodeJSON produced %d bytes its own DecodeJSON refuses: %v", len(j), derr)
		}
	}
	if so, err := s.AppendSingleObject(nil, val); err == nil {
		var sink any
		if _, derr := s.DecodeSingleObject(so, &sink); derr != nil {
			t.Errorf("single-object: Encode produced %d bytes its own Decode refuses: %v", len(so), derr)
		}
	}
	var buf bytes.Buffer
	if w, err := ocf.NewWriter(&buf, s); err == nil {
		if err := w.Encode(val); err == nil && w.Close() == nil {
			size := buf.Len()
			if r, rerr := ocf.NewReader(&buf); rerr != nil {
				t.Errorf("ocf: writer produced a %d-byte file NewReader refuses: %v", size, rerr)
			} else {
				var sink any
				if derr := r.Decode(&sink); derr != nil {
					t.Errorf("ocf: writer produced a %d-byte file the reader refuses: %v", size, derr)
				}
				r.Close()
			}
		}
	}
	// At or under the bound the value must actually make it onto the wire.
	// Otherwise the check moved the boundary inward and the cells above pass
	// vacuously.
	if !over {
		if _, err := s.Encode(val); err != nil {
			t.Fatalf("at-cap must still encode: %v", err)
		}
	}
}

// ---------------------------------------------------------------------------
// The limit cells.
//
// A row whose bound refuses input past a stated number carries a capLimit.
// We read the number from the constant and cross every shape that reaches the
// bound with every entry point a caller has: the input at the number passes,
// one more fails with the bound's own error, and twenty times the number
// fails. A bound that one entry point reaches at half its number, or that two
// entry points count differently, fails a cell.
// ---------------------------------------------------------------------------

// capLimit is the stated bound of a row.
type capLimit struct {
	// unit is what the caller counts toward the bound.
	unit string
	// refused reports whether err is the bound's own error, so that a failure
	// from another bound does not count.
	refused func(err error) bool
	shapes  []limitShape
	// skipCost is what the record around a skipped field adds in the unit.
	skipCost int
	// exempt names the entry points, or groups of them, that the bound does
	// not apply to, each with why.
	exempt map[string]string
	// unbounded names the entry points that read the shapes with no bound,
	// each with why. Their cells pass at every n.
	unbounded map[string]string
}

// limitShape builds an input that reaches the bound at n units. Every n must
// be reachable, so a shape that steps by more than one unit fixes the parity
// with records around it.
type limitShape struct {
	name string
	at   func(n int) *limitInput
}

// limitInput is one shape at one n. A field is set only where it carries n,
// and an entry point runs where the input has what it reads.
type limitInput struct {
	// text is a schema whose own nesting carries n, and node is the same
	// schema built by hand.
	text string
	node *avro.SchemaNode
	// schemaFor runs SchemaFor on a Go type that carries n.
	schemaFor func() error

	// schema is the schema that value, wire, and json are for. reader, for
	// Resolve, has a canonical form other than schema's.
	schema string
	opts   []avro.SchemaOpt
	reader string
	value  any
	wire   []byte
	json   []byte
	// target makes a typed decode target, and readerTarget one for reader.
	// targetOnly is set where n is in the target and not in the wire, so an
	// any reads the wire at every n.
	target       func() any
	readerTarget func() any
	targetOnly   bool
	// record is set where the schema is a record, which a map[string]any
	// reads.
	record bool

	fill *limitFill

	// skip is the input that carries n once a record around it, as a skipped
	// field, adds skipCost.
	skip func() *limitInput

	// bounded is set where the schema carries n: an unbounded entry meets
	// the bound when it parses the schema, and far past the bound another
	// bound on the schema may refuse it first. schemaReads lists the
	// unbounded entries that read this input through the schema.
	bounded     bool
	schemaReads []string

	parsed func() (*avro.Schema, error)
}

// limitFill is a record whose field r has a default that carries n, with a
// value and a JSON document that leave r out, and a writer schema without r
// and its wire.
type limitFill struct {
	schema      string
	opts        []avro.SchemaOpt
	missing     any
	missingJSON []byte
	lacking     string
	lackingWire []byte
	// target, where set, is what DecodeJSON fills, in place of an any.
	target func() any
}

func (in *limitInput) decodeTarget() any {
	if in.targetOnly {
		return in.target()
	}
	return new(any)
}

// limitEntry is one way a caller reaches a bound.
type limitEntry struct {
	// group is what the entry reads: a schema, a Go type, a value, a field
	// it skips, or a default it fills. A row can exempt a group by its name.
	group, name string
	// api lists the exported functions and methods the entry calls.
	api   []string
	needs func(in *limitInput) bool
	run   func(in *limitInput) error
}

const skipRecord = `{"type":"record","name":"SkipW","fields":[{"name":"a","type":"long"}%s]}`

type skipTarget struct {
	A int64 `avro:"a"`
}

func limitEntries() []limitEntry {
	text := func(in *limitInput) bool { return in.text != "" }
	node := func(in *limitInput) bool { return in.node != nil }
	value := func(in *limitInput) bool { return in.value != nil }
	hasWire := func(in *limitInput) bool { return in.wire != nil }
	hasJSON := func(in *limitInput) bool { return in.json != nil }
	anyWire := func(in *limitInput) bool { return in.wire != nil && !in.targetOnly }
	anyJSON := func(in *limitInput) bool { return in.json != nil && !in.targetOnly }
	typedWire := func(in *limitInput) bool { return in.wire != nil && in.target != nil }
	typedJSON := func(in *limitInput) bool { return in.json != nil && in.target != nil }
	resolvedAny := func(in *limitInput) bool { return in.reader != "" && !in.targetOnly }
	resolvedTyped := func(in *limitInput) bool { return in.reader != "" && in.readerTarget != nil }
	skipWire := func(in *limitInput) bool {
		return !in.targetOnly && in.skip != nil && in.skip() != nil && in.skip().wire != nil
	}
	skipJSON := func(in *limitInput) bool {
		return !in.targetOnly && in.skip != nil && in.skip() != nil && in.skip().json != nil
	}
	fill := func(in *limitInput) bool { return in.fill != nil }

	withText := func(fn func(s *avro.Schema) error) func(in *limitInput) error {
		return func(in *limitInput) error {
			s, err := avro.Parse(in.text)
			if err != nil {
				return err
			}
			return fn(s)
		}
	}
	withSchema := func(fn func(in *limitInput, s *avro.Schema) error) func(in *limitInput) error {
		return func(in *limitInput) error {
			s, err := in.parsed()
			if err != nil {
				return err
			}
			return fn(in, s)
		}
	}
	resolved := func(fn func(in *limitInput, s *avro.Schema) error) func(in *limitInput) error {
		return withSchema(func(in *limitInput, w *avro.Schema) error {
			r, err := avro.Parse(in.reader, in.opts...)
			if err != nil {
				return err
			}
			s, err := avro.Resolve(w, r)
			if err != nil {
				return err
			}
			return fn(in, s)
		})
	}
	// skipped runs fn on the record SkipW, which has the long a and then the
	// skip input as x, and on its wire and JSON.
	skipped := func(fn func(w *avro.Schema, wire, doc []byte) error) func(in *limitInput) error {
		return func(in *limitInput) error {
			sub := in.skip()
			w, err := avro.Parse(fmt.Sprintf(skipRecord, `,{"name":"x","type":`+sub.schema+`}`), sub.opts...)
			if err != nil {
				return err
			}
			var js []byte
			if sub.json != nil {
				js = append(append([]byte(`{"a":1,"x":`), sub.json...), '}')
			}
			return fn(w, append([]byte{0x02}, sub.wire...), js)
		}
	}
	dropped := func(fn func(s *avro.Schema, wire, doc []byte) error) func(in *limitInput) error {
		return skipped(func(w *avro.Schema, wire, doc []byte) error {
			s, err := avro.Resolve(w, avro.MustParse(fmt.Sprintf(skipRecord, "")))
			if err != nil {
				return err
			}
			return fn(s, wire, doc)
		})
	}
	filled := func(fn func(f *limitFill, s *avro.Schema) error) func(in *limitInput) error {
		return func(in *limitInput) error {
			s, err := avro.Parse(in.fill.schema, in.fill.opts...)
			if err != nil {
				return err
			}
			return fn(in.fill, s)
		}
	}
	fillResolved := func(fn func(f *limitFill, s *avro.Schema) error) func(in *limitInput) error {
		return filled(func(f *limitFill, r *avro.Schema) error {
			w, err := avro.Parse(f.lacking, f.opts...)
			if err != nil {
				return err
			}
			s, err := avro.Resolve(w, r)
			if err != nil {
				return err
			}
			return fn(f, s)
		})
	}

	return []limitEntry{
		{"schema", "Parse", []string{"Parse"}, text, func(in *limitInput) error { _, err := avro.Parse(in.text); return err }},
		{"schema", "SchemaCache.Parse", []string{"SchemaCache.Parse"}, text, func(in *limitInput) error {
			var c avro.SchemaCache
			_, err := c.Parse(in.text)
			return err
		}},
		{"schema", "SchemaNode.Schema", []string{"SchemaNode.Schema"}, node, func(in *limitInput) error { _, err := in.node.Schema(); return err }},
		{"schema", "ExpandReferences().Schema()", []string{"SchemaNode.ExpandReferences"}, node, func(in *limitInput) error {
			_, err := in.node.ExpandReferences().Schema()
			return err
		}},
		{"schema", "Root().Schema()", []string{"Schema.Root"}, text, withText(func(s *avro.Schema) error {
			root := s.Root()
			_, err := root.Schema()
			return err
		})},
		{"schema", "String() and Canonical()", []string{"Schema.String", "Schema.Canonical", "Schema.Fingerprint"}, text, withText(func(s *avro.Schema) error {
			if _, err := avro.Parse(s.String()); err != nil {
				return err
			}
			s.Fingerprint(avro.NewRabin())
			_, err := avro.Parse(string(s.Canonical()))
			return err
		})},
		{"schema", "CheckCompatibility", []string{"CheckCompatibility"}, text, withText(func(s *avro.Schema) error { return avro.CheckCompatibility(s, s) })},
		{"schema", "ocf NewReader of the header", []string{"NewReader"}, text, func(in *limitInput) error {
			_, err := ocf.NewReader(bytes.NewReader(ocfHeaderOnly(in.text)))
			return err
		}},
		{"type", "SchemaFor", []string{"SchemaFor"}, func(in *limitInput) bool { return in.schemaFor != nil }, func(in *limitInput) error { return in.schemaFor() }},

		{"value", "Encode", []string{"Schema.Encode", "Schema.AppendEncode"}, value, withSchema(func(in *limitInput, s *avro.Schema) error {
			_, err := s.Encode(in.value)
			return err
		})},
		{"value", "EncodeJSON", []string{"Schema.EncodeJSON", "Schema.AppendEncodeJSON"}, value, withSchema(func(in *limitInput, s *avro.Schema) error {
			_, err := s.EncodeJSON(in.value)
			return err
		})},
		{"value", "AppendSingleObject", []string{"Schema.AppendSingleObject"}, value, withSchema(func(in *limitInput, s *avro.Schema) error {
			_, err := s.AppendSingleObject(nil, in.value)
			return err
		})},
		{"value", "ocf Writer.Encode", []string{"NewWriter", "Writer.Encode"}, value, withSchema(func(in *limitInput, s *avro.Schema) error {
			w, err := ocf.NewWriter(new(bytes.Buffer), s)
			if err != nil {
				return err
			}
			if err := w.Encode(in.value); err != nil {
				return err
			}
			return w.Close()
		})},
		{"value", "Decode into an any", []string{"Schema.Decode"}, anyWire, withSchema(func(in *limitInput, s *avro.Schema) error {
			_, err := s.Decode(in.wire, new(any))
			return err
		})},
		{"value", "Decode into a typed target", []string{"Schema.Decode"}, typedWire, withSchema(func(in *limitInput, s *avro.Schema) error {
			_, err := s.Decode(in.wire, in.target())
			return err
		})},
		{"value", "Decode into a map", []string{"Schema.Decode"}, func(in *limitInput) bool { return anyWire(in) && in.record }, withSchema(func(in *limitInput, s *avro.Schema) error {
			_, err := s.Decode(in.wire, &map[string]any{})
			return err
		})},
		{"value", "DecodeJSON into an any", []string{"Schema.DecodeJSON"}, anyJSON, withSchema(func(in *limitInput, s *avro.Schema) error {
			return s.DecodeJSON(in.json, new(any))
		})},
		{"value", "DecodeJSON into a typed target", []string{"Schema.DecodeJSON"}, typedJSON, withSchema(func(in *limitInput, s *avro.Schema) error {
			return s.DecodeJSON(in.json, in.target())
		})},
		{"value", "DecodeSingleObject into an any", []string{"Schema.DecodeSingleObject"}, anyWire, withSchema(func(in *limitInput, s *avro.Schema) error {
			_, err := s.DecodeSingleObject(append(singleObjectHeader(s), in.wire...), new(any))
			return err
		})},
		{"value", "DecodeSingleObject into a typed target", []string{"Schema.DecodeSingleObject"}, typedWire, withSchema(func(in *limitInput, s *avro.Schema) error {
			_, err := s.DecodeSingleObject(append(singleObjectHeader(s), in.wire...), in.target())
			return err
		})},
		{"value", "ocf Reader.Decode", []string{"Writer.Write", "Reader.Decode"}, hasWire, withSchema(func(in *limitInput, s *avro.Schema) error {
			var buf bytes.Buffer
			w, err := ocf.NewWriter(&buf, s)
			if err != nil {
				return err
			}
			if _, err := w.Write(in.wire); err != nil {
				return err
			}
			if err := w.Close(); err != nil {
				return err
			}
			r, err := ocf.NewReader(&buf, ocf.WithSchemaOpts(in.opts...))
			if err != nil {
				return err
			}
			defer r.Close()
			return r.Decode(in.decodeTarget())
		})},
		{"value", "Resolve then Decode into an any", []string{"Resolve"}, func(in *limitInput) bool { return hasWire(in) && resolvedAny(in) }, resolved(func(in *limitInput, s *avro.Schema) error {
			_, err := s.Decode(in.wire, new(any))
			return err
		})},
		{"value", "Resolve then Decode into a typed target", []string{"Resolve"}, func(in *limitInput) bool { return hasWire(in) && resolvedTyped(in) }, resolved(func(in *limitInput, s *avro.Schema) error {
			_, err := s.Decode(in.wire, in.readerTarget())
			return err
		})},
		{"value", "Resolve then DecodeJSON into an any", []string{"Resolve"}, func(in *limitInput) bool { return hasJSON(in) && resolvedAny(in) }, resolved(func(in *limitInput, s *avro.Schema) error {
			return s.DecodeJSON(in.json, new(any))
		})},
		{"value", "Resolve then DecodeJSON into a typed target", []string{"Resolve"}, func(in *limitInput) bool { return hasJSON(in) && resolvedTyped(in) }, resolved(func(in *limitInput, s *avro.Schema) error {
			return s.DecodeJSON(in.json, in.readerTarget())
		})},
		{"skip", "SkipUnknown Decode", []string{"Schema.Decode"}, skipWire, skipped(func(w *avro.Schema, wire, _ []byte) error {
			_, err := w.Decode(wire, new(skipTarget), avro.SkipUnknown())
			return err
		})},
		{"skip", "SkipUnknown DecodeJSON", []string{"Schema.DecodeJSON"}, skipJSON, skipped(func(w *avro.Schema, _, doc []byte) error {
			return w.DecodeJSON(doc, new(skipTarget), avro.SkipUnknown())
		})},
		{"skip", "Decode of a field Resolve drops", []string{"Resolve"}, skipWire, dropped(func(s *avro.Schema, wire, _ []byte) error {
			_, err := s.Decode(wire, new(any))
			return err
		})},
		{"skip", "DecodeJSON of a field Resolve drops", []string{"Resolve"}, skipJSON, dropped(func(s *avro.Schema, _, doc []byte) error {
			return s.DecodeJSON(doc, new(any))
		})},
		{"skip", "DecodeJSON of an unknown key", []string{"Schema.DecodeJSON"}, skipJSON, skipped(func(_ *avro.Schema, _, doc []byte) error {
			return avro.MustParse(fmt.Sprintf(skipRecord, "")).DecodeJSON(doc, new(any))
		})},
		{"fill", "Encode that fills a default", []string{"Schema.Encode"}, fill, filled(func(f *limitFill, s *avro.Schema) error {
			_, err := s.Encode(f.missing)
			return err
		})},
		{"fill", "EncodeJSON that fills a default", []string{"Schema.EncodeJSON"}, fill, filled(func(f *limitFill, s *avro.Schema) error {
			_, err := s.EncodeJSON(f.missing)
			return err
		})},
		{"fill", "DecodeJSON that fills a default", []string{"Schema.DecodeJSON"}, fill, filled(func(f *limitFill, s *avro.Schema) error {
			if f.target != nil {
				return s.DecodeJSON(f.missingJSON, f.target())
			}
			return s.DecodeJSON(f.missingJSON, new(any))
		})},
		{"fill", "Resolve then Decode that fills a default", []string{"Resolve"}, fill, fillResolved(func(f *limitFill, s *avro.Schema) error {
			_, err := s.Decode(f.lackingWire, new(any))
			return err
		})},
		{"fill", "Resolve then DecodeJSON that fills a default", []string{"Resolve"}, fill, fillResolved(func(f *limitFill, s *avro.Schema) error {
			return s.DecodeJSON(f.missingJSON, new(any))
		})},
	}
}

// ocfHeaderOnly is an object container file with schema in its header and no
// blocks.
func ocfHeaderOnly(schema string) []byte {
	b := append([]byte("Obj\x01"), 0x02)
	b = putZigzag(b, int64(len("avro.schema")))
	b = append(b, "avro.schema"...)
	b = putZigzag(b, int64(len(schema)))
	b = append(b, schema...)
	return append(append(b, 0x00), make([]byte, 16)...)
}

// singleObjectHeader is the single-object marker and the schema's
// fingerprint, little-endian.
func singleObjectHeader(s *avro.Schema) []byte {
	h := avro.NewRabin()
	h.Write(s.Canonical())
	return binary.LittleEndian.AppendUint64([]byte{0xc3, 0x01}, h.Sum64())
}

func capLimitCells(t *testing.T, row capRow) {
	lim := row.limit
	n, ok := avro.CapLimitForTest[row.konst]
	if !ok {
		t.Fatalf("%s has a limit, but CapLimitForTest does not give its value", row.konst)
	}
	entries := limitEntries()
	var mu sync.Mutex
	reached := map[string]bool{}
	cells := 0
	t.Run(row.konst, func(t *testing.T) {
		for _, sh := range lim.shapes {
			t.Run(sh.name, func(t *testing.T) {
				t.Parallel()
				at := func(m int) *limitInput {
					in := sh.at(m)
					if in == nil {
						return nil
					}
					in.parsed = sync.OnceValues(func() (*avro.Schema, error) { return avro.Parse(in.schema, in.opts...) })
					in.skip = sync.OnceValue(func() *limitInput { return sh.at(m - lim.skipCost) })
					return in
				}
				ns := []int{n, n + 1, 20 * n}
				ins := []*limitInput{at(ns[0]), at(ns[1]), at(ns[2])}
				for _, e := range entries {
					if lim.exempts(e) || !e.needs(ins[0]) {
						continue
					}
					mu.Lock()
					reached[e.name] = true
					mu.Unlock()
					_, unbounded := lim.unbounded[e.name]
					for i, in := range ins {
						if in == nil || !e.needs(in) {
							if i < 2 {
								t.Errorf("%s: the shape has input for it at %d %s but not at %d", e.name, n, lim.unit, ns[i])
							}
							continue
						}
						unbounded := unbounded && !in.bounded && !slices.Contains(in.schemaReads, e.name)
						mu.Lock()
						cells++
						mu.Unlock()
						err := runLimitEntry(e, in)
						switch {
						case i == 0 || unbounded:
							if err != nil {
								t.Errorf("%s at %d %s: %.300v", e.name, ns[i], lim.unit, err)
							}
						case i == 1:
							if !lim.refused(err) {
								t.Errorf("%s at %d %s: got %.300v, want the error of %s", e.name, ns[i], lim.unit, err, row.konst)
							}
						case in.bounded:
							if err == nil {
								t.Errorf("%s at %d %s: accepted", e.name, ns[i], lim.unit)
							}
						default:
							if !lim.refused(err) {
								t.Errorf("%s at %d %s: got %.300v, want the error of %s", e.name, ns[i], lim.unit, err, row.konst)
							}
						}
					}
				}
			})
		}
	})
	t.Logf("%s: %d shapes, %d cells", row.konst, len(lim.shapes), cells)
	for _, e := range entries {
		if !lim.exempts(e) && !reached[e.name] {
			t.Errorf("%s: no shape reaches the entry point %q; add a shape that does, or exempt it with the reason", row.konst, e.name)
		}
	}
	for name := range lim.exempt {
		if !slices.ContainsFunc(entries, func(e limitEntry) bool { return e.name == name || e.group == name }) {
			t.Errorf("%s exempts %q, which is no entry point", row.konst, name)
		}
	}
}

func reasons(why string, names []string, more map[string]string) map[string]string {
	m := maps.Clone(more)
	if m == nil {
		m = map[string]string{}
	}
	for _, name := range names {
		m[name] = why
	}
	return m
}

var (
	binaryDecodes = []string{
		"Decode into an any", "Decode into a typed target", "Decode into a map", "DecodeSingleObject into an any",
		"DecodeSingleObject into a typed target", "ocf Reader.Decode", "Resolve then Decode into an any",
		"Resolve then Decode into a typed target",
	}
	anyDecodes = []string{
		"Decode into an any", "Decode into a map", "DecodeJSON into an any", "DecodeSingleObject into an any",
		"Resolve then Decode into an any", "Resolve then DecodeJSON into an any",
	}
)

func (lim *capLimit) exempts(e limitEntry) bool {
	_, entry := lim.exempt[e.name]
	_, group := lim.exempt[e.group]
	return entry || group
}

func runLimitEntry(e limitEntry, in *limitInput) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return e.run(in)
}

// stepped is a shape that build makes at d steps of per units over a base of
// base units. Records around the input fix the parity, so every n is
// reachable.
func stepped(per, base int, build func(d int) *limitInput) func(n int) *limitInput {
	return func(n int) *limitInput {
		k := (n - base) % per
		in := build((n - base - k) / per)
		for i := range k {
			in = wrapLimitInput(in, fmt.Sprintf("W%d", i))
		}
		return in
	}
}

// wrapLimitInput puts each part of in into the field o of a record named name,
// which adds one level to it.
func wrapLimitInput(in *limitInput, name string) *limitInput {
	rec := func(s string) string {
		if s == "" {
			return ""
		}
		return `{"type":"record","name":"` + name + `","fields":[{"name":"o","type":` + s + `}]}`
	}
	doc := func(b []byte) []byte {
		if b == nil {
			return nil
		}
		return append(append([]byte(`{"o":`), b...), '}')
	}
	out := *in
	out.text, out.schema, out.reader = rec(in.text), rec(in.schema), rec(in.reader)
	out.json, out.record = doc(in.json), true
	if in.node != nil {
		out.node = &avro.SchemaNode{Type: "record", Name: name, Fields: []avro.SchemaField{{Name: "o", Type: *in.node}}}
	}
	out.value = wrapValue(in.value)
	out.target, out.readerTarget = wrapTarget(in.target), wrapTarget(in.readerTarget)
	if f := in.fill; f != nil {
		out.fill = &limitFill{
			schema: rec(f.schema), opts: f.opts, missing: wrapValue(f.missing), missingJSON: doc(f.missingJSON),
			lacking: rec(f.lacking), lackingWire: f.lackingWire, target: wrapTarget(f.target),
		}
	}
	return &out
}

func wrapValue(v any) any {
	switch v := v.(type) {
	case nil:
		return nil
	case map[string]any:
		return map[string]any{"o": v}
	}
	w := reflect.New(oStruct(reflect.TypeOf(v))).Elem()
	w.Field(0).Set(reflect.ValueOf(v))
	return w.Interface()
}

func wrapTarget(mk func() any) func() any {
	if mk == nil {
		return nil
	}
	return func() any {
		inner := reflect.ValueOf(mk())
		w := reflect.New(oStruct(inner.Type().Elem()))
		w.Elem().Field(0).Set(inner.Elem())
		return w.Interface()
	}
}

func oStruct(t reflect.Type) reflect.Type {
	return reflect.StructOf([]reflect.StructField{{Name: "O", Type: t, Tag: `avro:"o"`}})
}

func repeatWire(pre, base, post string, n int) []byte {
	return []byte(strings.Repeat(pre, n) + base + strings.Repeat(post, n))
}

func nest[T any](d int, link func(*T) *T) *T {
	v := new(T)
	for range d {
		v = link(v)
	}
	return v
}

// links nests innermost under d maps in the field next, each of which also
// has every key of extra.
func links(innermost any, extra map[string]any) func(d int) any {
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

// ---------- maxDepth shapes ----------

// depthChain is a record T that recurses through body. Its value at d steps
// nests per*d+base levels, and its wire and JSON are pre d times, then base,
// then post d times. root, where set, is a format string that puts T's schema
// in another schema, and head has the text of the wire and of the JSON before
// and after T's.
type depthChain struct {
	name                 string
	body, root           string
	per, base            int
	wire, json           [3]string
	head                 [2][2]string
	value                func(d int) any
	target, readerTarget func() any
	opts                 []avro.SchemaOpt
	schemaReads          []string
	// readerBody, where set, is the reader's T in place of the body and a
	// defaulted field.
	readerBody string
}

func (c depthChain) shape() limitShape {
	around := func(body string) string {
		s := `{"type":"record","name":"T","fields":[` + body + `]}`
		if c.root != "" {
			s = fmt.Sprintf(c.root, s)
		}
		return s
	}
	reader := c.body + `,{"name":"extra","type":["null","int"],"default":null}`
	if c.readerBody != "" {
		reader = c.readerBody
	}
	return limitShape{c.name, stepped(c.per, c.base, func(d int) *limitInput {
		in := &limitInput{
			schema: around(c.body), reader: around(reader), record: c.root == "",
			opts: c.opts, target: c.target, readerTarget: c.readerTarget, schemaReads: c.schemaReads,
			wire: []byte(c.head[0][0] + string(repeatWire(c.wire[0], c.wire[1], c.wire[2], d)) + c.head[0][1]),
			json: []byte(c.head[1][0] + string(repeatWire(c.json[0], c.json[1], c.json[2], d)) + c.head[1][1]),
		}
		if c.value != nil {
			in.value = c.value(d)
		}
		return in
	})}
}

type llNode struct {
	Next *llNode `avro:"next"`
	V    int32   `avro:"v"`
}

type llReader struct {
	Next  *llReader `avro:"next"`
	V     int32     `avro:"v"`
	Extra *int32    `avro:"extra"`
}

type treeV struct {
	V    int32   `avro:"v"`
	Kids []treeV `avro:"kids"`
}

type treeVReader struct {
	V     int32         `avro:"v"`
	Kids  []treeVReader `avro:"kids"`
	Extra *int32        `avro:"extra"`
}

type treePtr struct {
	V    int32      `avro:"v"`
	Kids []*treePtr `avro:"kids"`
}

type mapNode struct {
	V    int32              `avro:"v"`
	Kids map[string]mapNode `avro:"kids"`
}

type mapPtrNode struct {
	V    int32                  `avro:"v"`
	Kids map[string]*mapPtrNode `avro:"kids"`
}

// arrPP has two pointers per element, which the unsafe array encoder
// declines.
type arrPP struct {
	V    int32     `avro:"v"`
	Kids []**arrPP `avro:"kids"`
}

type arrPtrReader struct {
	V     int32           `avro:"v"`
	Kids  []*arrPtrReader `avro:"kids"`
	Extra *int32          `avro:"extra"`
}

type nuArrNode struct {
	V    int32        `avro:"v"`
	Kids *[]nuArrNode `avro:"kids"`
}

type nuMapNode struct {
	V    int32                 `avro:"v"`
	Kids *map[string]nuMapNode `avro:"kids"`
}

type arrAnyNode struct {
	V    int32 `avro:"v"`
	Kids []any `avro:"kids"`
}

type arrMapNode struct {
	V    int32                    `avro:"v"`
	Kids []map[string]*arrMapNode `avro:"kids"`
}

type mapArrNode struct {
	V    int32                    `avro:"v"`
	Kids map[string][]*mapArrNode `avro:"kids"`
}

type llNullsNode struct {
	Next *llNullsNode `avro:"next"`
	V    int32        `avro:"v"`
	Xs   []*int32     `avro:"xs"`
}

type llLeafNode struct {
	Next *llLeafNode `avro:"next"`
	V    int32       `avro:"v"`
	R    struct {
		X *int32 `avro:"x"`
	} `avro:"r"`
}

type nextNode struct {
	Next *nextNode `avro:"next"`
}

type kidsNode struct {
	Kids []kidsNode `avro:"kids"`
}

type kidsPtrNode struct {
	Kids []*kidsPtrNode `avro:"kids"`
}

type kidsMapNode struct {
	Kids map[string]kidsMapNode `avro:"kids"`
}

type intsNode struct {
	Next *intsNode `avro:"next"`
	Xs   []int32   `avro:"xs"`
}

type omitNextNode struct {
	Next *omitNextNode `avro:"next,omitzero"`
}

type omitDefaultNode struct {
	Next *omitDefaultNode `avro:"next"`
	U    any              `avro:"u,omitzero"`
}

// Generic slices that nest 2^k levels, for a SchemaFor type of a given depth,
// and the same with a pointer before each element, which counts no level.
// They are defined types, since go vet ran for minutes on aliases of the same
// nesting.
type (
	sfS1[T any]   []T
	sfS2[T any]   sfS1[sfS1[T]]
	sfS4[T any]   sfS2[sfS2[T]]
	sfS8[T any]   sfS4[sfS4[T]]
	sfS16[T any]  sfS8[sfS8[T]]
	sfS32[T any]  sfS16[sfS16[T]]
	sfS64[T any]  sfS32[sfS32[T]]
	sfS128[T any] sfS64[sfS64[T]]
	sfS256[T any] sfS128[sfS128[T]]
	sfS512[T any] sfS256[sfS256[T]]
	sfP1[T any]   []*T
	sfP2[T any]   sfP1[sfP1[T]]
	sfP4[T any]   sfP2[sfP2[T]]
	sfP8[T any]   sfP4[sfP4[T]]
	sfP16[T any]  sfP8[sfP8[T]]
	sfP32[T any]  sfP16[sfP16[T]]
	sfP64[T any]  sfP32[sfP32[T]]
	sfP128[T any] sfP64[sfP64[T]]
	sfP256[T any] sfP128[sfP128[T]]
	sfP512[T any] sfP256[sfP256[T]]
)

// The records SchemaFor reads at maxDepth levels and one past: a record, and
// 999 or 1000 arrays.
type (
	sfSlicesAt struct {
		F sfS512[sfS256[sfS128[sfS64[sfS32[sfS4[sfS2[sfS1[int64]]]]]]]] `avro:"f"`
	}
	sfSlicesPast struct {
		F sfS512[sfS256[sfS128[sfS64[sfS32[sfS8[int64]]]]]] `avro:"f"`
	}
	sfPtrSlicesAt struct {
		F sfP512[sfP256[sfP128[sfP64[sfP32[sfP4[sfP2[sfP1[int64]]]]]]]] `avro:"f"`
	}
	sfPtrSlicesPast struct {
		F sfP512[sfP256[sfP128[sfP64[sfP32[sfP8[int64]]]]]] `avro:"f"`
	}
)

// schemaForAt returns SchemaFor of at or past, whichever has n levels, or nil
// for any other n. Each type is checked to nest the levels it stands for.
func schemaForAt[At, Past any](n int) func() error {
	levels := func(t reflect.Type) int {
		l := 1 // the record
		for t = t.Field(0).Type; t.Kind() != reflect.Int64; t = t.Elem() {
			if t.Kind() == reflect.Slice {
				l++
			}
		}
		return l
	}
	run := func(t reflect.Type, sf func(...avro.SchemaOpt) (*avro.Schema, error)) func() error {
		return func() error {
			if l := levels(t); l != n {
				return fmt.Errorf("the type %s stands for %d levels, but nests %d", t.Name(), n, l)
			}
			_, err := sf()
			return err
		}
	}
	switch n {
	case avro.CapLimitForTest["maxDepth"]:
		return run(reflect.TypeFor[At](), avro.SchemaFor[At])
	case avro.CapLimitForTest["maxDepth"] + 1:
		return run(reflect.TypeFor[Past](), avro.SchemaFor[Past])
	}
	return nil
}

// nestedSchema is a schema of n levels around leaf, with a value, wire, and
// JSON that nest as deep. reader is the leaf a reader has instead.
type nestedSchema struct {
	name         string
	text         func(n int, leaf string) string
	leaf, reader string
	node         func(n int) *avro.SchemaNode
	value        func(n int) any
	target       func(n int) func() any
	wire, json   func(n int) []byte
	schemaFor    func(n int) func() error
	record       bool
}

func (c nestedSchema) shape() limitShape {
	return limitShape{c.name, func(n int) *limitInput {
		in := &limitInput{text: c.text(n, c.leaf), reader: c.text(n, c.reader), node: c.node(n), bounded: true, record: c.record}
		in.schema = in.text
		if n <= 2*avro.CapLimitForTest["maxDepth"] {
			in.value, in.wire = c.value(n), c.wire(n)
			if c.target != nil {
				in.target = c.target(n)
			}
			if c.json != nil {
				in.json = c.json(n)
			}
		}
		if c.schemaFor != nil {
			in.schemaFor = c.schemaFor(n)
		}
		return in
	}}
}

// recordType is n structs, each the field f of the one around it, over an
// int32.
func recordType(n int) reflect.Type {
	t := reflect.TypeFor[int32]()
	for range n {
		t = reflect.StructOf([]reflect.StructField{{Name: "F", Type: t, Tag: `avro:"f"`}})
	}
	return t
}

// around is n opens around a leaf and n closes, where %d in open is the
// level.
func around(open, close string) func(n int, leaf string) string {
	return func(n int, leaf string) string {
		var b strings.Builder
		for i := range n {
			b.WriteString(strings.ReplaceAll(open, "%d", strconv.Itoa(i)))
		}
		return b.String() + leaf + strings.Repeat(close, n)
	}
}

// nestedValue is v in n maps of the key k, or in n arrays where k is "".
func nestedValue(k string, v any) func(n int) any {
	return func(n int) any {
		x := v
		for range n {
			if k == "" {
				x = []any{x}
			} else {
				x = map[string]any{k: x}
			}
		}
		return x
	}
}

func repeated(pre, base, post string) func(n int) []byte {
	return func(n int) []byte { return repeatWire(pre, base, post, n) }
}

func depthShapes() []limitShape {
	const (
		next      = `{"name":"next","type":["null","T"]}`
		nextV     = next + `,{"name":"v","type":"int"}`
		recordDef = next + `,{"name":"u","type":[{"type":"record","name":"X","fields":[]},"null"],"default":{}}`
	)
	llWire := [3]string{"\x02", "\x00\x00", "\x00"}
	llJSON := [3]string{`{"next":{"T":`, `{"next":null,"v":0}`, `},"v":0}`}
	nextJSON := [3]string{`{"next":{"T":`, `{"next":null}`, `}}`}
	nextJSON2 := [3]string{nextJSON[0], `{"next":{"T":{"next":null}}}`, nextJSON[2]}
	ll := func(d int) any { return nest(d, func(n *llNode) *llNode { return &llNode{Next: n} }) }
	llMaps := func(d int) any {
		v := map[string]any{"next": nil, "v": int32(0)}
		for range d {
			v = map[string]any{"next": v, "v": int32(0)}
		}
		return v
	}
	recordDefJSON := [3]string{`{"next":{"T":`, `{"next":null,"u":{"X":{}}}`, `},"u":{"X":{}}}`}
	vKids := func(kids string) string { return `{"name":"v","type":"int"},{"name":"kids","type":` + kids + `}` }
	skipRecords := avro.CustomType{
		AvroType: "record",
		Encode:   func(v any, _ *avro.SchemaNode) (any, error) { return v, avro.ErrSkipCustomType },
		Decode:   func(v any, _ *avro.SchemaNode) (any, error) { return v, avro.ErrSkipCustomType },
	}

	chains := []depthChain{
		{name: "linked list", body: nextV, per: 1, base: 1, wire: llWire, json: llJSON, value: ll,
			target: func() any { return new(llNode) }, readerTarget: func() any { return new(llReader) }},
		// The reader of this one drops v at every level.
		{name: "linked list of maps", body: nextV, readerBody: next, per: 1, base: 1, wire: llWire, json: llJSON, value: llMaps},
		{name: "linked list of ArrayRecords", body: nextV, per: 1, base: 1, wire: llWire, json: llJSON, value: func(d int) any {
			v := avro.ArrayRecord{nil, int32(0)}
			for range d {
				v = avro.ArrayRecord{v, int32(0)}
			}
			return v
		}},
		// A CustomType on the recursive record annotates it and adds no level.
		{name: "linked list under a CustomType", body: nextV, per: 1, base: 1, wire: llWire, json: llJSON, value: llMaps,
			opts: []avro.SchemaOpt{skipRecords}, target: func() any { return new(llNode) },
			// The CustomType reads a field that the target lacks through the
			// schema.
			schemaReads: []string{"SkipUnknown DecodeJSON"}},
		// A union of three branches, whose value is a map that names its
		// branch.
		{name: "linked list of tagged maps", body: `{"name":"next","type":["null","int","T"]},{"name":"v","type":"int"}`, per: 1, base: 1,
			wire: [3]string{"\x04", "\x00\x00", "\x00"}, json: llJSON, target: func() any { return new(llNode) }, value: func(d int) any {
				v := map[string]any{"next": nil, "v": int32(0)}
				for range d {
					v = map[string]any{"next": map[string]any{"T": v}, "v": int32(0)}
				}
				return v
			}},
		{name: "linked list under a root union", body: nextV, root: `["null",%s]`, per: 1, base: 1, wire: llWire, json: llJSON,
			head: [2][2]string{{"\x02", ""}, {`{"T":`, `}`}}, value: ll, target: func() any { return new(*llNode) }},
		{name: "linked list, one field", body: next, per: 1, base: 1, wire: [3]string{"\x02", "\x00", ""}, json: nextJSON,
			value:  func(d int) any { return *nest(d, func(n *nextNode) *nextNode { return &nextNode{Next: n} }) },
			target: func() any { return new(nextNode) }},
		{name: "linked list, null second", body: `{"name":"next","type":["T","null"]}`, per: 1, base: 1,
			wire: [3]string{"\x00", "\x02", ""}, json: nextJSON, value: links(map[string]any{"next": nil}, nil)},
		// The deepest node is a leaf under a union.
		{name: "linked list ending in an int", body: `{"name":"next","type":["null","T","int"]}`, per: 1, base: 1,
			wire: [3]string{"\x02", "\x04\x0e", ""}, json: [3]string{`{"next":{"T":`, `{"next":{"int":7}}`, `}}`},
			value: links(map[string]any{"next": int32(7)}, nil)},
		// An array decoded into the []int64 that an any already has counts
		// what a new []any counts.
		{name: "linked list of empty arrays, into an any with a []int64", body: `{"name":"a","type":{"type":"array","items":"long"}},{"name":"next","type":["null","T"]}`,
			per: 1, base: 2, wire: [3]string{"\x00\x02", "\x00\x00", ""}, json: [3]string{`{"a":[],"next":{"T":`, `{"a":[],"next":null}`, `}}`},
			target: func() any { var v any = map[string]any{"a": []int64{}}; return &v }},
		// A union two levels under the deepest record, in an array of nullable
		// ints and in a record with a nullable int.
		{name: "linked list of arrays of nullable ints", body: nextV + `,{"name":"xs","type":{"type":"array","items":["null","int"]}}`,
			per: 1, base: 2, wire: [3]string{"\x02", "\x00\x00\x02\x00\x00", "\x00\x02\x00\x00"},
			json:   [3]string{`{"next":{"T":`, `{"next":null,"v":0,"xs":[null]}`, `},"v":0,"xs":[null]}`},
			target: func() any { return new(llNullsNode) },
			value: func(d int) any {
				return nest(d, func(n *llNullsNode) *llNullsNode { return &llNullsNode{Next: n, Xs: []*int32{nil}} })
			}},
		{name: "linked list of records of a nullable int", body: nextV + `,{"name":"r","type":{"type":"record","name":"Leaf","fields":[{"name":"x","type":["null","int"]}]}}`,
			per: 1, base: 2, wire: [3]string{"\x02", "\x00\x00\x00", "\x00\x00"},
			json:   [3]string{`{"next":{"T":`, `{"next":null,"v":0,"r":{"x":null}}`, `},"v":0,"r":{"x":null}}`},
			target: func() any { return new(llLeafNode) },
			value:  func(d int) any { return nest(d, func(n *llLeafNode) *llLeafNode { return &llLeafNode{Next: n} }) }},
		{name: "linked list of int arrays", body: next + `,{"name":"xs","type":{"type":"array","items":"int"}}`,
			per: 1, base: 2, wire: [3]string{"\x02", "\x00\x02\x02\x00", "\x02\x02\x00"},
			json:   [3]string{`{"next":{"T":`, `{"next":null,"xs":[1]}`, `},"xs":[1]}`},
			target: func() any { return new(intsNode) },
			value: func(d int) any {
				return *nest(d, func(n *intsNode) *intsNode { n.Xs = []int32{1}; return &intsNode{Next: n, Xs: []int32{1}} })
			}},

		{name: "tree of records", body: vKids(`{"type":"array","items":"T"}`), per: 2, base: 2,
			wire: [3]string{"\x00\x02", "\x00\x00", "\x00"}, json: [3]string{`{"v":0,"kids":[`, `{"v":0,"kids":[]}`, `]}`},
			value:  func(d int) any { return nest(d, func(n *treeV) *treeV { return &treeV{Kids: []treeV{*n}} }) },
			target: func() any { return new(treeV) }, readerTarget: func() any { return new(treeVReader) }},
		{name: "tree of record pointers, read without v", body: vKids(`{"type":"array","items":"T"}`), per: 2, base: 2,
			readerBody: `{"name":"kids","type":{"type":"array","items":"T"}}`,
			wire:       [3]string{"\x00\x02", "\x00\x00", "\x00"}, json: [3]string{`{"v":0,"kids":[`, `{"v":0,"kids":[]}`, `]}`},
			value:  func(d int) any { return nest(d, func(n *treePtr) *treePtr { return &treePtr{Kids: []*treePtr{n}} }) },
			target: func() any { return new(treePtr) }},
		{name: "tree of records, one field", body: `{"name":"kids","type":{"type":"array","items":"T"}}`, per: 2, base: 2,
			wire: [3]string{"\x02", "\x00", "\x00"}, json: [3]string{`{"kids":[`, `{"kids":[]}`, `]}`},
			value: func(d int) any {
				return *nest(d, func(n *kidsNode) *kidsNode { return &kidsNode{Kids: []kidsNode{*n}} })
			},
			target: func() any { return new(kidsNode) }},
		{name: "tree of record pointers, one field", body: `{"name":"kids","type":{"type":"array","items":"T"}}`, per: 2, base: 2,
			wire: [3]string{"\x02", "\x00", "\x00"}, json: [3]string{`{"kids":[`, `{"kids":[]}`, `]}`},
			value: func(d int) any {
				return *nest(d, func(n *kidsPtrNode) *kidsPtrNode { return &kidsPtrNode{Kids: []*kidsPtrNode{n}} })
			},
			target: func() any { return new(kidsPtrNode) }},
		{name: "tree of nullable records, one field", body: `{"name":"kids","type":{"type":"array","items":["null","T"]}}`, per: 2, base: 2,
			wire: [3]string{"\x02\x02", "\x00", "\x00"}, json: [3]string{`{"kids":[{"T":`, `{"kids":[]}`, `}]}`},
			value: func(d int) any {
				return *nest(d, func(n *kidsPtrNode) *kidsPtrNode { return &kidsPtrNode{Kids: []*kidsPtrNode{n}} })
			},
			target: func() any { return new(kidsPtrNode) }},
		{name: "tree of maps", body: vKids(`{"type":"map","values":"T"}`), per: 2, base: 2,
			wire: [3]string{"\x00\x02\x02a", "\x00\x00", "\x00"}, json: [3]string{`{"v":0,"kids":{"a":`, `{"v":0,"kids":{}}`, `}}`},
			value: func(d int) any {
				return nest(d, func(n *mapNode) *mapNode { return &mapNode{Kids: map[string]mapNode{"a": *n}} })
			},
			target: func() any { return new(mapNode) }},
		{name: "tree of maps, one field", body: `{"name":"kids","type":{"type":"map","values":"T"}}`, per: 2, base: 2,
			wire: [3]string{"\x02\x02k", "\x00", "\x00"}, json: [3]string{`{"kids":{"k":`, `{"kids":{}}`, `}}`},
			value: func(d int) any {
				return *nest(d, func(n *kidsMapNode) *kidsMapNode { return &kidsMapNode{Kids: map[string]kidsMapNode{"k": *n}} })
			},
			target: func() any { return new(kidsMapNode) }},
		// A union between a container and the record in it, or around a
		// container, counts no level.
		{name: "tree of nullable records", body: vKids(`{"type":"array","items":["null","T"]}`), per: 2, base: 2,
			wire: [3]string{"\x00\x02\x02", "\x00\x00", "\x00"}, json: [3]string{`{"v":0,"kids":[{"T":`, `{"v":0,"kids":[]}`, `}]}`},
			value:  func(d int) any { return nest(d, func(n *treePtr) *treePtr { return &treePtr{Kids: []*treePtr{n}} }) },
			target: func() any { return new(treePtr) }, readerTarget: func() any { return new(arrPtrReader) }},
		{name: "tree of nullable records, two pointers each", body: vKids(`{"type":"array","items":["null","T"]}`), per: 2, base: 2,
			wire: [3]string{"\x00\x02\x02", "\x00\x00", "\x00"}, json: [3]string{`{"v":0,"kids":[{"T":`, `{"v":0,"kids":[]}`, `}]}`},
			value:  func(d int) any { return nest(d, func(n *arrPP) *arrPP { return &arrPP{Kids: []**arrPP{&n}} }) },
			target: func() any { return new(arrPP) }},
		{name: "tree of nullable records, null second", body: vKids(`{"type":"array","items":["T","null"]}`), per: 2, base: 2,
			wire: [3]string{"\x00\x02\x00", "\x00\x00", "\x00"}, json: [3]string{`{"v":0,"kids":[{"T":`, `{"v":0,"kids":[]}`, `}]}`},
			value:  func(d int) any { return nest(d, func(n *treePtr) *treePtr { return &treePtr{Kids: []*treePtr{n}} }) },
			target: func() any { return new(treePtr) }},
		{name: "tree of nullable map values", body: vKids(`{"type":"map","values":["null","T"]}`), per: 2, base: 2,
			wire: [3]string{"\x00\x02\x02a\x02", "\x00\x00", "\x00"}, json: [3]string{`{"v":0,"kids":{"a":{"T":`, `{"v":0,"kids":{}}`, `}}}`},
			value: func(d int) any {
				return nest(d, func(n *mapPtrNode) *mapPtrNode { return &mapPtrNode{Kids: map[string]*mapPtrNode{"a": n}} })
			},
			target: func() any { return new(mapPtrNode) }},
		{name: "tree of a nullable array", body: vKids(`["null",{"type":"array","items":"T"}]`), per: 2, base: 1,
			wire: [3]string{"\x00\x02\x02", "\x00\x00", "\x00"}, json: [3]string{`{"v":0,"kids":{"array":[`, `{"v":0,"kids":null}`, `]}}`},
			value: func(d int) any {
				return nest(d, func(n *nuArrNode) *nuArrNode { kids := []nuArrNode{*n}; return &nuArrNode{Kids: &kids} })
			},
			target: func() any { return new(nuArrNode) }},
		{name: "tree of a nullable map", body: vKids(`["null",{"type":"map","values":"T"}]`), per: 2, base: 1,
			wire: [3]string{"\x00\x02\x02\x02a", "\x00\x00", "\x00"}, json: [3]string{`{"v":0,"kids":{"map":{"a":`, `{"v":0,"kids":null}`, `}}}`},
			value: func(d int) any {
				return nest(d, func(n *nuMapNode) *nuMapNode { kids := map[string]nuMapNode{"a": *n}; return &nuMapNode{Kids: &kids} })
			},
			target: func() any { return new(nuMapNode) }},
		{name: "tree of a union of three branches", body: vKids(`{"type":"array","items":["null","int","T"]}`), per: 2, base: 2,
			wire: [3]string{"\x00\x02\x04", "\x00\x00", "\x00"}, json: [3]string{`{"v":0,"kids":[{"T":`, `{"v":0,"kids":[]}`, `}]}`},
			value: func(d int) any {
				return nest(d, func(n *arrAnyNode) *arrAnyNode { return &arrAnyNode{Kids: []any{n}} })
			},
			target: func() any { return new(arrAnyNode) }},
		{name: "tree of arrays of maps", body: vKids(`{"type":"array","items":{"type":"map","values":["null","T"]}}`), per: 3, base: 2,
			wire: [3]string{"\x00\x02\x02\x02a\x02", "\x00\x00", "\x00\x00"}, json: [3]string{`{"v":0,"kids":[{"a":{"T":`, `{"v":0,"kids":[]}`, `}}]}`},
			value: func(d int) any {
				return nest(d, func(n *arrMapNode) *arrMapNode { return &arrMapNode{Kids: []map[string]*arrMapNode{{"a": n}}} })
			},
			target: func() any { return new(arrMapNode) }},
		{name: "tree of maps of arrays", body: vKids(`{"type":"map","values":{"type":"array","items":["null","T"]}}`), per: 3, base: 2,
			wire: [3]string{"\x00\x02\x02a\x02\x02", "\x00\x00", "\x00\x00"}, json: [3]string{`{"v":0,"kids":{"a":[{"T":`, `{"v":0,"kids":{}}`, `}]}}`},
			value: func(d int) any {
				return nest(d, func(n *mapArrNode) *mapArrNode { return &mapArrNode{Kids: map[string][]*mapArrNode{"a": {n}}} })
			},
			target: func() any { return new(mapArrNode) }},

		// The rest end in what the encoder fills in: a default, or a null or
		// a default for a zero omitzero field.
		{name: "fill: a leaf default", body: next + `,{"name":"u","type":["int","null"],"default":7}`, per: 1, base: 1,
			wire: [3]string{"\x02", "\x00\x00\x0e", "\x00\x0e"}, json: [3]string{`{"next":{"T":`, `{"next":null,"u":{"int":7}}`, `},"u":{"int":7}}`},
			value: links(map[string]any{"next": nil}, nil)},
		{name: "fill: a record default", body: recordDef, per: 1, base: 2, wire: [3]string{"\x02", "\x00\x00", "\x00"}, json: recordDefJSON,
			value: links(map[string]any{"next": nil}, nil)},
		{name: "fill: a record default, under a named map", body: recordDef, per: 1, base: 2, wire: [3]string{"\x02", "\x00\x00", "\x00"}, json: recordDefJSON,
			value: links(darkNamedMap{"next": nil}, nil)},
		{name: "fill: a record default, under an omitzero struct", body: recordDef, per: 1, base: 2, wire: [3]string{"\x02", "\x00\x00", "\x00"}, json: recordDefJSON,
			value: links(omitDefaultNode{}, nil)},
		{name: "fill: a record default, under an omitzero struct pointer", body: recordDef, per: 1, base: 3,
			wire: [3]string{"\x02", "\x02\x00\x00\x00", "\x00"}, json: [3]string{recordDefJSON[0], `{"next":{"T":{"next":null,"u":{"X":{}}}},"u":{"X":{}}}`, recordDefJSON[2]},
			value: links(&omitDefaultNode{Next: &omitDefaultNode{}}, nil)},
		{name: "fill: an empty array default", body: next + `,{"name":"u","type":[{"type":"array","items":"int"},"null"],"default":[]}`, per: 1, base: 2,
			wire: [3]string{"\x02", "\x00\x00\x00", "\x00\x00"}, json: [3]string{`{"next":{"T":`, `{"next":null,"u":{"array":[]}}`, `},"u":{"array":[]}}`},
			value: links(map[string]any{"next": nil}, nil)},
		{name: "fill: a map default", body: next + `,{"name":"u","type":[{"type":"map","values":"int"},"null"],"default":{"k":1}}`, per: 1, base: 2,
			wire: [3]string{"\x02", "\x00\x00\x02\x02k\x02\x00", "\x00\x02\x02k\x02\x00"}, json: [3]string{`{"next":{"T":`, `{"next":null,"u":{"map":{"k":1}}}`, `},"u":{"map":{"k":1}}}`},
			value: links(map[string]any{"next": nil}, nil)},
		{name: "fill: a null default", body: `{"name":"next","type":["null","T"],"default":null}`, per: 1, base: 1,
			wire: [3]string{"\x02", "\x00", ""}, json: nextJSON, value: links(map[string]any{}, nil)},
		{name: "fill: omitzero, null first", body: next, per: 1, base: 1, wire: [3]string{"\x02", "\x00", ""}, json: nextJSON,
			value: links(omitNextNode{}, nil)},
		{name: "fill: omitzero, null first, struct pointer", body: next, per: 1, base: 2, wire: [3]string{"\x02", "\x02\x00", ""}, json: nextJSON2,
			value: links(&omitNextNode{Next: &omitNextNode{}}, nil)},
		{name: "fill: omitzero, null second", body: `{"name":"next","type":["T","null"]}`, per: 1, base: 1,
			wire: [3]string{"\x00", "\x02", ""}, json: nextJSON, value: links(omitNextNode{}, nil)},
		{name: "fill: omitzero, null second, struct pointer", body: `{"name":"next","type":["T","null"]}`, per: 1, base: 2,
			wire: [3]string{"\x00", "\x00\x02", ""}, json: nextJSON2, value: links(&omitNextNode{Next: &omitNextNode{}}, nil)},
		// A container of a primitive type as the deepest node, under a union
		// so that nothing else sits at its depth.
		{name: "fill: a nullable int array", body: next + `,{"name":"xs","type":["null",{"type":"array","items":"int"}]}`, per: 1, base: 2,
			wire: [3]string{"\x02", "\x00\x02\x02\x02\x00", "\x00"}, json: [3]string{`{"next":{"T":`, `{"next":null,"xs":{"array":[1]}}`, `},"xs":null}`},
			value: links(map[string]any{"next": nil, "xs": []int32{1}}, map[string]any{"xs": nil})},
		{name: "fill: a nullable int map", body: next + `,{"name":"xs","type":["null",{"type":"map","values":"int"}]}`, per: 1, base: 2,
			wire: [3]string{"\x02", "\x00\x02\x02\x02k\x02\x00", "\x00"}, json: [3]string{`{"next":{"T":`, `{"next":null,"xs":{"map":{"k":1}}}`, `},"xs":null}`},
			value: links(map[string]any{"next": nil, "xs": map[string]int32{"k": 1}}, map[string]any{"xs": nil})},
	}

	nodes := func(leaf string, wrap func(i int, inner avro.SchemaNode) avro.SchemaNode) func(n int) *avro.SchemaNode {
		return func(n int) *avro.SchemaNode {
			v := avro.SchemaNode{Type: leaf}
			for i := n - 1; i >= 0; i-- {
				v = wrap(i, v)
			}
			return &v
		}
	}
	record := func(i int, typ avro.SchemaNode) avro.SchemaNode {
		return avro.SchemaNode{Type: "record", Name: fmt.Sprintf("R%d", i), Fields: []avro.SchemaField{{Name: "f", Type: typ}}}
	}
	nested := []nestedSchema{
		{name: "schema of arrays", text: around(`{"type":"array","items":`, `}`), leaf: `"long"`, reader: `"double"`,
			node:  nodes("long", func(_ int, v avro.SchemaNode) avro.SchemaNode { return avro.SchemaNode{Type: "array", Items: &v} }),
			value: nestedValue("", int64(1)), wire: repeated("\x02", "\x02", "\x00"), json: repeated("[", "1", "]"),
			// SchemaFor of a record of slices, with and without a pointer
			// before each element, at the same levels.
			schemaFor: func(n int) func() error {
				plain, ptrs := schemaForAt[sfSlicesAt, sfSlicesPast](n), schemaForAt[sfPtrSlicesAt, sfPtrSlicesPast](n)
				if plain == nil {
					return nil
				}
				return func() error { return errors.Join(plain(), ptrs()) }
			}},
		{name: "schema of maps", text: around(`{"type":"map","values":`, `}`), leaf: `"int"`, reader: `"long"`,
			node:  nodes("int", func(_ int, v avro.SchemaNode) avro.SchemaNode { return avro.SchemaNode{Type: "map", Values: &v} }),
			value: nestedValue("k", int32(1)), wire: repeated("\x02\x02k", "\x02", "\x00"), json: repeated(`{"k":`, "1", "}")},
		// Structs by value, each the field of the one around it.
		{name: "schema of records", text: around(`{"type":"record","name":"R%d","fields":[{"name":"f","type":`, `}]}`), leaf: `"int"`, reader: `"long"`,
			node: nodes("int", record), record: true, wire: repeated("", "\x02", ""), json: repeated(`{"f":`, "1", "}"),
			value: func(n int) any {
				v := reflect.New(recordType(n))
				f := v.Elem()
				for range n {
					f = f.Field(0)
				}
				f.SetInt(1)
				return v.Interface()
			},
			target: func(n int) func() any {
				t := recordType(n)
				return func() any { return reflect.New(t).Interface() }
			}},
		// Every record but the deepest has the next in a union field. A record
		// takes four brackets, so one level past the limit is still under the
		// bracket pre-scan.
		{name: "schema of records through union fields", leaf: `"int"`, reader: `"long"`, record: true,
			text: func(n int, leaf string) string {
				var b strings.Builder
				for i := range n {
					fmt.Fprintf(&b, `{"type":"record","name":"R%d","fields":[{"name":"f","type":`, i)
					if i < n-1 {
						b.WriteString(`["null",`)
					}
				}
				return b.String() + leaf + `}]}` + strings.Repeat(`]}]}`, n-1)
			},
			node: func(n int) *avro.SchemaNode {
				v := record(n-1, avro.SchemaNode{Type: "int"})
				for i := n - 2; i >= 0; i-- {
					v = record(i, avro.SchemaNode{Type: "union", Branches: []avro.SchemaNode{{Type: "null"}, v}})
				}
				return &v
			},
			value: nestedValue("f", int32(1)), wire: func(n int) []byte { return repeatWire("\x02", "\x02", "", n-1) },
			json: func(n int) []byte {
				doc := `{"f":1}`
				for i := n - 1; i > 0; i-- {
					doc = fmt.Sprintf(`{"f":{"R%d":%s}}`, i, doc)
				}
				return []byte(doc)
			}},
	}

	var shapes []limitShape
	for _, c := range chains {
		shapes = append(shapes, c.shape())
	}
	for _, c := range nested {
		shapes = append(shapes, c.shape())
	}
	// A default that nests through unions, and one through array recursion,
	// in the field r of a record H.
	fillShape := func(name, typ string, per, base int, deflt func(d int) string) limitShape {
		return limitShape{name, stepped(per, base, func(d int) *limitInput {
			return &limitInput{bounded: true, fill: &limitFill{
				schema:      `{"type":"record","name":"H","fields":[{"name":"a","type":"long"},{"name":"r","type":` + typ + `,"default":` + deflt(d) + `}]}`,
				missing:     map[string]any{"a": int64(1)},
				missingJSON: []byte(`{"a":1}`),
				lacking:     `{"type":"record","name":"H","fields":[{"name":"a","type":"long"}]}`,
				lackingWire: []byte{0x02},
			}}
		})}
	}
	shapes = append(shapes,
		fillShape("fill: a default of records through unions", `{"type":"record","name":"L","fields":[{"name":"n","type":["null","L"]}]}`, 1, 2,
			func(d int) string { return string(repeatWire(`{"n":`, `{"n":null}`, `}`, d)) }),
		fillShape("fill: a default of records in arrays", `{"type":"record","name":"L","fields":[{"name":"kids","type":{"type":"array","items":"L"}}]}`, 2, 3,
			func(d int) string { return string(repeatWire(`{"kids":[`, `{"kids":[]}`, `]}`, d)) }),
	)
	return shapes
}

// ---------- maxSchemaJSONDepth shapes ----------

// bracketShapes are schemas whose text nests n brackets. A property can nest
// anything, and the deepest schema the builder accepts, maxDepth records
// through union fields under a root union with an enum at the bottom, nests
// exactly maxSchemaJSONDepth brackets before its property adds more.
func bracketShapes() []limitShape {
	arrays := func(k int) any {
		v := []any{}
		for range k - 1 {
			v = []any{v}
		}
		return v
	}
	brackets := func(k int) string { return strings.Repeat("[", k) + strings.Repeat("]", k) }
	deepest := func(n int) *limitInput {
		levels := avro.CapLimitForTest["maxDepth"]
		k := n - (4*levels + 2) // the brackets of the enum's property
		prop, props := "", map[string]any(nil)
		if k > 0 {
			prop, props = `,"p":`+brackets(k), map[string]any{"p": arrays(k)}
		}
		var b strings.Builder
		b.WriteString(`["null",`)
		for i := range levels {
			fmt.Fprintf(&b, `{"type":"record","name":"R%d","fields":[{"name":"f","type":["null",`, i)
		}
		b.WriteString(`{"type":"enum","name":"E","symbols":["A"]` + prop + `}`)
		b.WriteString(strings.Repeat(`]}]}`, levels) + `]`)
		node := avro.SchemaNode{Type: "enum", Name: "E", Symbols: []string{"A"}, Props: props}
		for i := levels - 1; i >= 0; i-- {
			node = avro.SchemaNode{Type: "record", Name: fmt.Sprintf("R%d", i), Fields: []avro.SchemaField{
				{Name: "f", Type: avro.SchemaNode{Type: "union", Branches: []avro.SchemaNode{{Type: "null"}, node}}}}}
		}
		return &limitInput{text: b.String(), node: &avro.SchemaNode{Type: "union", Branches: []avro.SchemaNode{{Type: "null"}, node}}}
	}
	return []limitShape{
		{"a property of a schema", func(n int) *limitInput {
			return &limitInput{text: `{"type":"int","p":` + brackets(n-1) + `}`,
				node: &avro.SchemaNode{Type: "int", Props: map[string]any{"p": arrays(n - 1)}}}
		}},
		{"a property of a field", func(n int) *limitInput {
			return &limitInput{text: `{"type":"record","name":"R","fields":[{"name":"f","type":"int","p":` + brackets(n-3) + `}]}`,
				node: &avro.SchemaNode{Type: "record", Name: "R", Fields: []avro.SchemaField{
					{Name: "f", Type: avro.SchemaNode{Type: "int"}, Props: map[string]any{"p": arrays(n - 3)}}}}}
		}},
		{"the deepest schema, and a property of its enum", deepest},
	}
}

// ---------- maxIndirectDepth shapes ----------

// ptrIndirect is a schema whose value and decode target have a chain of n
// pointers, and the wire and JSON of the chain's value.
type ptrIndirect struct {
	name, schema string
	wire, json   string
	// value and target build the shape's value and decode target around a chain
	// of n pointers to the int64 7, and to a zero int64.
	value, target func(chain func(reflect.Value) reflect.Value) any
	// record is set where the schema is a record, which a reader extends.
	record    bool
	schemaFor func(n int) func() error
}

func (c ptrIndirect) shape() limitShape {
	return limitShape{c.name, func(n int) *limitInput {
		chain := func(v reflect.Value) reflect.Value { return ptrChain(v, n) }
		in := &limitInput{schema: c.schema, targetOnly: true}
		if c.wire != "" {
			in.wire, in.json = []byte(c.wire), []byte(c.json)
		}
		in.value = c.value(chain)
		if c.target != nil {
			in.target = func() any { return c.target(chain) }
		}
		if c.record {
			in.reader = c.schema[:len(c.schema)-2] + `,{"name":"zz","type":["null","long"],"default":null}]}`
			in.readerTarget = func() any {
				t := reflect.ValueOf(in.target()).Elem()
				r := reflect.New(reflect.StructOf([]reflect.StructField{
					{Name: "F", Type: t.Field(0).Type(), Tag: `avro:"f"`},
					{Name: "ZZ", Type: reflect.TypeFor[*int64](), Tag: `avro:"zz"`},
				}))
				r.Elem().Field(0).Set(t.Field(0))
				return r.Interface()
			}
		}
		if c.schemaFor != nil {
			in.schemaFor = c.schemaFor(n)
		}
		return in
	}}
}

type (
	ptrsAt struct {
		F *****int64 `avro:"f"`
	}
	ptrsPast struct {
		F ******int64 `avro:"f"`
	}
	ptrNamedMap map[string]any
)

func indirectShapes() []limitShape {
	seven := reflect.ValueOf(int64(7))
	zero := reflect.ValueOf(int64(0))
	rec := func(typ string) string {
		return `{"type":"record","name":"R","fields":[{"name":"f","type":` + typ + `}]}`
	}
	// field returns a pointer to a new struct whose field F is v.
	field := func(v reflect.Value) any {
		p := reflect.New(reflect.StructOf([]reflect.StructField{{Name: "F", Type: v.Type(), Tag: `avro:"f"`}}))
		p.Elem().Field(0).Set(v)
		return p.Interface()
	}
	slice := func(v reflect.Value) reflect.Value {
		s := reflect.MakeSlice(reflect.SliceOf(v.Type()), 1, 1)
		s.Index(0).Set(v)
		return s
	}
	mapOf := func(v reflect.Value) reflect.Value {
		m := reflect.MakeMap(reflect.MapOf(reflect.TypeFor[string](), v.Type()))
		m.SetMapIndex(reflect.ValueOf("k"), v)
		return m
	}
	top := func(c func(reflect.Value) reflect.Value) any { return c(seven).Interface() }
	newTop := func(c func(reflect.Value) reflect.Value) any { return reflect.New(c(zero).Type()).Interface() }
	ptrTo := func(v reflect.Value) any { p := reflect.New(v.Type()); p.Elem().Set(v); return p.Interface() }
	record := reflect.ValueOf(ptrIndRec{X: 7})
	return []limitShape{
		ptrIndirect{name: "a long", schema: `"long"`, wire: "\x0e", json: "7", value: top, target: newTop}.shape(),
		ptrIndirect{name: "a union", schema: `["null","int"]`, wire: "\x02\x0e", json: `{"int":7}`, value: top, target: newTop}.shape(),
		ptrIndirect{name: "an array", schema: `{"type":"array","items":"long"}`, wire: "\x02\x0e\x00", json: "[7]",
			value:  func(c func(reflect.Value) reflect.Value) any { return slice(c(seven)).Interface() },
			target: func(c func(reflect.Value) reflect.Value) any { return ptrTo(slice(c(zero))) }}.shape(),
		ptrIndirect{name: "a map", schema: `{"type":"map","values":"long"}`, wire: "\x02\x02k\x0e\x00", json: `{"k":7}`,
			value:  func(c func(reflect.Value) reflect.Value) any { return mapOf(c(seven)).Interface() },
			target: func(c func(reflect.Value) reflect.Value) any { return ptrTo(mapOf(c(zero))) }}.shape(),
		ptrIndirect{name: "a record field", schema: rec(`"long"`), wire: "\x0e", json: `{"f":7}`, record: true,
			value:     func(c func(reflect.Value) reflect.Value) any { return field(c(seven)) },
			target:    func(c func(reflect.Value) reflect.Value) any { return field(c(zero)) },
			schemaFor: func(n int) func() error { return schemaForPtrs(n) }}.shape(),
		ptrIndirect{name: "a field of a nullable long", schema: rec(`["null","long"]`), wire: "\x02\x0e", json: `{"f":{"long":7}}`, record: true,
			value:  func(c func(reflect.Value) reflect.Value) any { return field(c(seven)) },
			target: func(c func(reflect.Value) reflect.Value) any { return field(c(zero)) }}.shape(),
		ptrIndirect{name: "a field of a long array", schema: rec(`{"type":"array","items":"long"}`), wire: "\x02\x0e\x00", json: `{"f":[7]}`, record: true,
			value:  func(c func(reflect.Value) reflect.Value) any { return field(slice(c(seven))) },
			target: func(c func(reflect.Value) reflect.Value) any { return field(slice(c(zero))) }}.shape(),
		ptrIndirect{name: "a field of a nullable long array", schema: rec(`{"type":"array","items":["null","long"]}`), wire: "\x02\x02\x0e\x00",
			json: `{"f":[{"long":7}]}`, record: true,
			value:  func(c func(reflect.Value) reflect.Value) any { return field(slice(c(seven))) },
			target: func(c func(reflect.Value) reflect.Value) any { return field(slice(c(zero))) }}.shape(),
		ptrIndirect{name: "a field of a long map", schema: rec(`{"type":"map","values":"long"}`), wire: "\x02\x02k\x0e\x00", json: `{"f":{"k":7}}`, record: true,
			value:  func(c func(reflect.Value) reflect.Value) any { return field(mapOf(c(seven))) },
			target: func(c func(reflect.Value) reflect.Value) any { return field(mapOf(c(zero))) }}.shape(),
		ptrIndirect{name: "a field of a record array", schema: rec(`{"type":"array","items":` + ptrIndRecSchema + `}`), wire: "\x02\x0e\x00",
			json: `{"f":[{"x":7}]}`, record: true,
			value:  func(c func(reflect.Value) reflect.Value) any { return field(slice(c(record))) },
			target: func(c func(reflect.Value) reflect.Value) any { return field(slice(c(reflect.ValueOf(ptrIndRec{})))) }}.shape(),
		ptrIndirect{name: "a field of a nullable record", schema: rec(`["null",` + ptrIndRecSchema + `]`), wire: "\x02\x0e",
			json: `{"f":{"PIRec":{"x":7}}}`, record: true,
			value:  func(c func(reflect.Value) reflect.Value) any { return field(c(record)) },
			target: func(c func(reflect.Value) reflect.Value) any { return field(c(reflect.ValueOf(ptrIndRec{}))) }}.shape(),
		// An interface in the chain counts no pointer, wherever it is.
		ptrIndirect{name: "an any field", schema: rec(`"long"`), wire: "\x0e", json: `{"f":7}`,
			value: func(c func(reflect.Value) reflect.Value) any {
				return &struct {
					F any `avro:"f"`
				}{c(seven).Interface()}
			},
			target: func(c func(reflect.Value) reflect.Value) any {
				return &struct {
					F any `avro:"f"`
				}{c(zero).Interface()}
			}}.shape(),
		ptrIndirect{name: "an any in an array", schema: `{"type":"array","items":"long"}`,
			value: func(c func(reflect.Value) reflect.Value) any { return []any{c(seven).Interface()} }}.shape(),
		ptrIndirect{name: "an any in a map", schema: `{"type":"map","values":"long"}`,
			value: func(c func(reflect.Value) reflect.Value) any { return map[string]any{"k": c(seven).Interface()} }}.shape(),
		ptrIndirect{name: "an any in a map for a record", schema: rec(`"long"`),
			value: func(c func(reflect.Value) reflect.Value) any { return map[string]any{"f": c(seven).Interface()} }}.shape(),
		ptrIndirect{name: "an any in a named map for a record", schema: rec(`"long"`),
			value: func(c func(reflect.Value) reflect.Value) any { return ptrNamedMap{"f": c(seven).Interface()} }}.shape(),
		ptrIndirect{name: "an any in an ArrayRecord", schema: rec(`"long"`),
			value: func(c func(reflect.Value) reflect.Value) any { return avro.ArrayRecord{c(seven).Interface()} }}.shape(),
	}
}

// schemaForPtrs returns SchemaFor of a record field of maxIndirectDepth
// pointers, or of one more, whichever is n, or nil for any other n.
func schemaForPtrs(n int) func() error {
	pointers := func(t reflect.Type) int {
		p := 0
		for t = t.Field(0).Type; t.Kind() == reflect.Pointer; t = t.Elem() {
			p++
		}
		return p
	}
	run := func(t reflect.Type, sf func(...avro.SchemaOpt) (*avro.Schema, error)) func() error {
		return func() error {
			if p := pointers(t); p != n {
				return fmt.Errorf("the type %s stands for %d pointers, but has %d", t.Name(), n, p)
			}
			_, err := sf()
			return err
		}
	}
	switch n {
	case avro.CapLimitForTest["maxIndirectDepth"]:
		return run(reflect.TypeFor[ptrsAt](), avro.SchemaFor[ptrsAt])
	case avro.CapLimitForTest["maxIndirectDepth"] + 1:
		return run(reflect.TypeFor[ptrsPast](), avro.SchemaFor[ptrsPast])
	}
	return nil
}

// ---------- maxZeroByteItems shapes ----------

func zeroByteShapes() []limitShape {
	big := 2 * avro.CapLimitForTest["maxZeroByteItems"]
	nulls := func(n int) string { return "[" + strings.TrimPrefix(strings.Repeat(",null", n), ",") + "]" }
	skipArrays := avro.CustomType{AvroType: "array", Decode: func(any, *avro.SchemaNode) (any, error) { return nil, avro.ErrSkipCustomType }}
	nullToOne := avro.CustomType{AvroType: "null", Decode: func(any, *avro.SchemaNode) (any, error) { return 1, nil }}
	// split is two arrays of nulls in an array, whose items pass the bound
	// only together.
	split := func(name string, field bool, target func() any, opts ...avro.SchemaOpt) limitShape {
		readerTarget := func() any { return new([][]*int32) }
		return limitShape{name, func(n int) *limitInput {
			a, b := n/2, n-n/2
			in := &limitInput{
				schema: `{"type":"array","items":{"type":"array","items":"null"}}`, opts: opts,
				reader: `{"type":"array","items":{"type":"array","items":["null","int"]}}`,
				target: target, readerTarget: readerTarget,
			}
			in.wire = append(append(append(putZigzag(putZigzag(nil, 2), int64(a)), 0), append(putZigzag(nil, int64(b)), 0)...), 0)
			if n <= big {
				in.value = [][]any{make([]any, a), make([]any, b)}
				in.json = []byte("[" + nulls(a) + "," + nulls(b) + "]")
			}
			if field {
				in = wrapLimitInput(in, "R")
				in.target = target
			}
			return in
		}}
	}
	const perDefault = 1 << 10
	return []limitShape{
		{"an array of nulls", func(n int) *limitInput {
			in := &limitInput{
				schema: `{"type":"array","items":"null"}`, reader: `{"type":"array","items":["null","int"]}`,
				wire: append(putZigzag(nil, int64(n)), 0), target: func() any { return new([]struct{}) },
				readerTarget: func() any { return new([]*int32) },
			}
			if n <= big {
				in.value = make([]any, n)
				in.json = []byte(nulls(n))
			}
			return in
		}},
		{"an array of nulls, into a Go array", func(n int) *limitInput {
			array := func(elem reflect.Type) any { return reflect.New(reflect.ArrayOf(n, elem)).Interface() }
			in := &limitInput{
				schema: `{"type":"array","items":"null"}`, reader: `{"type":"array","items":["null","int"]}`,
				wire: append(putZigzag(nil, int64(n)), 0), target: func() any { return array(reflect.TypeFor[struct{}]()) },
				readerTarget: func() any { return array(reflect.TypeFor[*int32]()) },
			}
			if n <= big {
				in.value = reflect.ValueOf(array(reflect.TypeFor[any]())).Elem().Interface()
				in.json = []byte(nulls(n))
			}
			return in
		}},
		{"an array of empty records, from a slice of empty structs", func(n int) *limitInput {
			return &limitInput{schema: `{"type":"array","items":{"type":"record","name":"E","fields":[]}}`, value: make([]struct{}, n)}
		}},
		split("arrays of nulls", false, func() any { return new([][]struct{}) }),
		split("arrays of nulls in a record field", true, func() any {
			return new(struct {
				O [][]*int `avro:"o"`
			})
		}),
		// A typed target under a decoder that skips reads the bytes twice, and
		// the items count once.
		split("arrays of nulls, under a CustomType that skips", false, func() any { return new([][]any) }, skipArrays),
		split("arrays of nulls, under a CustomType that skips around one that does not", false, func() any { return new([][]any) }, skipArrays, nullToOne),
		// A block with a byte size (negative-count framing).
		{"an array of nulls in a sized block", func(n int) *limitInput {
			return &limitInput{
				schema: `{"type":"record","name":"R","fields":[{"name":"drop","type":{"type":"array","items":"null"}},{"name":"keep","type":"int"}]}`,
				wire:   append(putZigzag(nil, int64(-n)), 0x00, 0x00, 0x54), // a body of no bytes, the end, keep
			}
		}},
		{"arrays of nulls in a sized block", func(n int) *limitInput {
			body := append(append(putZigzag(nil, int64(n/2)), 0), append(putZigzag(nil, int64(n-n/2)), 0)...)
			wire := append(putZigzag(putZigzag(nil, -2), int64(len(body))), body...)
			return &limitInput{schema: `{"type":"array","items":{"type":"array","items":"null"}}`, wire: append(wire, 0)}
		}},
		{"arrays of nulls in a sized block of a map", func(n int) *limitInput {
			body := append(append(putZigzag([]byte{2, 'a'}, int64(n/2)), 0, 2, 'b'), append(putZigzag(nil, int64(n-n/2)), 0)...)
			wire := append(putZigzag(putZigzag(nil, -2), int64(len(body))), body...)
			return &limitInput{schema: `{"type":"map","values":{"type":"array","items":"null"}}`, wire: append(wire, 0)}
		}},
		// Each record of the array fills the default of f, perDefault nulls,
		// and pad has the rest.
		{"defaults of nulls", func(n int) *limitInput {
			k, pad := n/perDefault, n%perDefault
			schema := func(f string) string {
				return `{"type":"record","name":"W","fields":[{"name":"pad","type":{"type":"array","items":"null"}},` +
					`{"name":"x","type":{"type":"array","items":{"type":"record","name":"R","fields":[{"name":"i","type":"int"}` + f + `]}}}]}`
			}
			recs := make([]any, k)
			for i := range recs {
				recs[i] = map[string]any{"i": int32(0)}
			}
			wire := putZigzag(nil, int64(pad))
			if pad > 0 {
				wire = append(wire, 0)
			}
			wire = append(append(putZigzag(wire, int64(k)), make([]byte, k)...), 0)
			return &limitInput{fill: &limitFill{
				schema:      schema(`,{"name":"f","type":{"type":"array","items":"null"},"default":` + nulls(perDefault) + `}`),
				missing:     map[string]any{"pad": make([]any, pad), "x": recs},
				missingJSON: []byte(`{"pad":` + nulls(pad) + `,"x":[` + strings.TrimPrefix(strings.Repeat(`,{"i":0}`, k), ",") + `]}`),
				lacking:     schema(""),
				lackingWire: wire,
				opts:        []avro.SchemaOpt{skipArrays},
				target: func() any {
					return new(struct {
						Pad []any `avro:"pad"`
						X   []struct {
							I int32 `avro:"i"`
							F []any `avro:"f"`
						} `avro:"x"`
					})
				},
			}}
		}},
	}
}

// ---------- text and byte length shapes ----------

// textLimit is a row whose bound is the length of a number's text or of a
// decimal's bytes, which no skip converts and no Go type has. exempt adds the
// row's own exemptions.
func textLimit(konst, unit, refusal string, exempt map[string]string, shapes ...limitShape) *capLimit {
	exempt["skip"] = "a skip scans the text or the bytes of a value without converting them"
	exempt["SchemaFor"] = "a Go type has no text of a number"
	return &capLimit{
		unit: unit,
		refused: func(err error) bool {
			return err != nil && strings.Contains(err.Error(), fmt.Sprintf(refusal, avro.CapLimitForTest[konst]))
		},
		shapes: shapes,
		exempt: exempt,
	}
}

// numberText is a schema of a number, whose JSON number text, a json.Number
// value, and a default are n bytes long.
func numberText(name, schema string, target func() any, deflt bool) limitShape {
	return limitShape{name, func(n int) *limitInput {
		text := "1." + strings.Repeat("0", n-2)
		in := &limitInput{schema: schema, value: json.Number(text), json: []byte(text), reader: `["null",` + schema + `]`, target: target,
			readerTarget: func() any { return reflect.New(reflect.TypeOf(target())).Interface() }}
		if deflt {
			in.fill = &limitFill{
				schema:      `{"type":"record","name":"H","fields":[{"name":"a","type":"long"},{"name":"r","type":` + schema + `,"default":` + text + `}]}`,
				missing:     map[string]any{"a": int64(1)},
				missingJSON: []byte(`{"a":1}`),
				lacking:     `{"type":"record","name":"H","fields":[{"name":"a","type":"long"}]}`,
				lackingWire: []byte{0x02},
			}
		}
		return in
	}}
}

func textLimits() map[string]*capLimit {
	decimal := `{"type":"bytes","logicalType":"decimal","precision":16384,"scale":0}`
	escaped := func(b []byte) []byte {
		var sb strings.Builder
		sb.WriteByte('"')
		for _, c := range b {
			fmt.Fprintf(&sb, "\\u%04x", c)
		}
		sb.WriteByte('"')
		return []byte(sb.String())
	}
	text := func(more map[string]string) map[string]string {
		more = reasons("binary has no text", binaryDecodes, more)
		more["schema"] = "the bound is on the text of a value"
		return more
	}
	schemaOnly := func(why string, more map[string]string) map[string]string {
		m := map[string]string{"value": why, "fill": why}
		maps.Copy(m, more)
		return m
	}
	return map[string]*capLimit{
		"maxDecimalUnscaledBytes": textLimit("maxDecimalUnscaledBytes", "unscaled bytes", "exceeds %d byte limit",
			map[string]string{"schema": "the bound is on the bytes of a value", "Decode into a map": "a decimal is no record"},
			limitShape{"the unscaled bytes of a decimal", func(n int) *limitInput {
				b := bytes.Repeat([]byte{0x01}, n)
				return &limitInput{schema: decimal, reader: `["null",` + decimal + `]`, value: b,
					wire: append(putZigzag(nil, int64(n)), b...), json: escaped(b), target: func() any { return new(big.Rat) },
					readerTarget: func() any { return new(*big.Rat) },
					fill: &limitFill{
						schema:      `{"type":"record","name":"H","fields":[{"name":"a","type":"long"},{"name":"r","type":` + decimal + `,"default":` + string(escaped(b)) + `}]}`,
						missing:     map[string]any{"a": int64(1)},
						missingJSON: []byte(`{"a":1}`),
						lacking:     `{"type":"record","name":"H","fields":[{"name":"a","type":"long"}]}`,
						lackingWire: []byte{0x02},
					}}
			}}),
		"decimalScaleLimit": textLimit("decimalScaleLimit", "places of scale", "exceeds %d limit",
			schemaOnly("the bound is on the scale a schema declares", nil),
			limitShape{"the scale of a decimal", func(n int) *limitInput {
				return &limitInput{
					text: fmt.Sprintf(`{"type":"bytes","logicalType":"decimal","precision":%d,"scale":%d}`, n, n),
					node: &avro.SchemaNode{Type: "bytes", LogicalType: "decimal", Precision: n, Scale: n},
				}
			}}),
		"maxRatInputLen": textLimit("maxRatInputLen", "bytes of decimal text", "exceeds %d byte length cap",
			text(map[string]string{"fill": "a decimal default is a string of bytes, not number text"}),
			numberText("decimal text", decimal, func() any { return new(big.Rat) }, false)),
		"maxLaxIntDataLen": textLimit("maxLaxIntDataLen", "bytes of a fixed size", "exceeds %d byte length cap",
			schemaOnly("the bound is on the text of a schema", map[string]string{
				"SchemaNode.Schema":           "a SchemaNode has the size as an int, which has no text",
				"ExpandReferences().Schema()": "a SchemaNode has the size as an int, which has no text",
			}),
			limitShape{"a quoted fixed size", func(n int) *limitInput {
				return &limitInput{text: `{"type":"fixed","name":"F","size":"` + strings.Repeat("0", n-3) + `1"}`}
			}}),
		"maxParseFloatLen": textLimit("maxParseFloatLen", "bytes of float text", "exceeds %d byte length cap", text(nil),
			numberText("double text", `"double"`, func() any { return new(float64) }, true)),
		"maxInt64LenientLen": textLimit("maxInt64LenientLen", "bytes of integer text", "exceeds %d-byte length cap", text(nil),
			numberText("long text", `"long"`, func() any { return new(int64) }, true)),
	}
}

// limitAPIExcluded lists the exported functions and methods that read a schema
// or a value but are no entry point of the limit cells, each with why.
var limitAPIExcluded = map[string]string{
	"MustParse":                "panics with what Parse returns",
	"MustSchemaFor":            "panics with what SchemaFor returns",
	"NewCustomType":            "builds a SchemaOpt",
	"JavaNaming":               "checks one name",
	"NewRabin":                 "returns a hash",
	"RatFromBytes":             "returns a zero big.Rat past its bounds rather than an error; TestDoSBattery_C8_DirectByteAPIs drives it",
	"DurationFromBytes":        "reads 12 bytes",
	"SingleObjectFingerprint":  "reads the 10-byte header",
	"SchemaNode.OkLogicalType": "reads one node",
	"Writer.Schema":            "returns the Writer's schema",
	"Reader.Schema":            "returns the Reader's schema",
	"Reader.Metadata":          "returns the Reader's metadata",
	"Writer.Flush":             "takes no input",
	"Writer.Close":             "takes no input",
	"Writer.Reset":             "takes no input",
	"Reader.Close":             "takes no input",
	"NewAppendWriter":          "reads the header of a file through readHeader, as NewReader does",
}

var (
	exportedFunc = regexp.MustCompile(`^func (?:\(\w+ \*?(\w+)\) )?([A-Z]\w*)`)
	optionResult = regexp.MustCompile(`\) \(?(Opt|SchemaOpt|WriterOpt|ReaderOpt|Codec)(, error\))? \{`)
)

// checkLimitEntryPoints fails for an exported function or method of the
// package or of ocf that the limit cells do not call and do not exclude.
// Options and codecs read no input, so we skip them.
func checkLimitEntryPoints(t *testing.T) {
	called := map[string]bool{}
	for _, e := range limitEntries() {
		for _, name := range e.api {
			called[name] = true
		}
	}
	receivers := map[string]bool{"": true, "Schema": true, "SchemaNode": true, "SchemaCache": true, "Writer": true, "Reader": true}
	seen := map[string]bool{}
	for _, root := range []string{".", "ocf"} {
		files, err := filepath.Glob(filepath.Join(root, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range files {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			src, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			for _, line := range strings.Split(string(src), "\n") {
				m := exportedFunc.FindStringSubmatch(line)
				if m == nil || !receivers[m[1]] || optionResult.MatchString(line) {
					continue
				}
				name := m[2]
				if m[1] != "" {
					name = m[1] + "." + name
				}
				seen[name] = true
				if _, ok := limitAPIExcluded[name]; !ok && !called[name] {
					t.Errorf("%s (%s) reads input, but no limit cell calls it; add an entry point, or exclude it with the reason", name, path)
				}
			}
		}
	}
	for name := range limitAPIExcluded {
		if !seen[name] {
			t.Errorf("limitAPIExcluded names %s, which the sources no longer have", name)
		}
	}
	for name := range called {
		if !seen[name] {
			t.Errorf("an entry point calls %s, which the scan did not find", name)
		}
	}
}

// TestInvariant_OCFBlockCapsStayReaderOnly asserts the exception as a cell. The
// block-size pair is reader-only by design, and the type system says so
// already. WithMaxBlockBytes is a ReaderOpt, so it cannot even be handed to
// NewWriter. That is a stronger statement of the exception than any behavioral
// probe: producer enforcement is not merely absent but unexpressible. It was
// implemented once and reverted, since it traps data at flush and leaves an
// unclosable compressed-size residual. We keep this cell to fail if a later
// round re-adds it.
func TestInvariant_OCFBlockCapsStayReaderOnly(t *testing.T) {
	var _ ocf.ReaderOpt = ocf.WithMaxBlockBytes(1 << 10)
	var _ ocf.ReaderOpt = ocf.WithMaxDecompressedBlockBytes(1 << 10)

	// And behaviorally: a writer given a datum far larger than any reader
	// bound still writes it, because the bound governs reading.
	s := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"b","type":"bytes"}]}`)
	var buf bytes.Buffer
	w := ocftest.MustNewWriter(t, &buf, s)
	if err := w.Encode(map[string]any{"b": bytes.Repeat([]byte{0x01}, 1<<20)}); err != nil {
		t.Fatalf("the block-size cap is reader-only by design; the writer must not enforce it: %v", err)
	}
	avrotest.MustClose(t, w)
	// The matching reader bound then refuses that file: the exception is a
	// working reader-side bound, not an absent one.
	if _, err := ocf.NewReader(bytes.NewReader(buf.Bytes()), ocf.WithMaxBlockBytes(1<<10)); err == nil {
		var sink any
		r, _ := ocf.NewReader(bytes.NewReader(buf.Bytes()), ocf.WithMaxBlockBytes(1<<10))
		if r != nil && r.Decode(&sink) == nil {
			t.Error("the reader-side block bound accepted a block far above it; the exception rests on that bound working")
		}
	}
}

// capNamePattern matches the identifiers this family names its bounds with.
// We apply it only to const declarations: an assignment like
// `maxBlockBytes = o.n` inside a constructor binds a bound declared elsewhere.
// It is not a new bound, and matching it would make the guard demand rows for
// things that are not caps.
var capNamePattern = regexp.MustCompile(`^(max[A-Z]\w*|default[A-Z]\w*Bytes|\w*SafetyLimit|\w*ScaleLimit)$`)

var capConstDecl = regexp.MustCompile(`^\s*(?:const\s+)?([A-Za-z_]\w*)\s+=`)

// scanCapConsts returns every cap-shaped constant declared in path.
func scanCapConsts(src string) []string {
	var out []string
	inBlock := false
	for _, line := range strings.Split(src, "\n") {
		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trimmed, "const ("):
			inBlock = true
			continue
		case inBlock && trimmed == ")":
			inBlock = false
			continue
		}
		isConst := strings.HasPrefix(trimmed, "const ") || inBlock
		if !isConst {
			continue
		}
		m := capConstDecl.FindStringSubmatch(line)
		if m == nil || !capNamePattern.MatchString(m[1]) {
			continue
		}
		out = append(out, m[1])
	}
	return out
}

// capNotABound lists identifiers the pattern catches that are not reader-side
// DoS caps, each with the reason. An entry here is a classification too: it
// says someone looked.
var capNotABound = map[string]string{
	"maxVarintLen":        "an encoding width, not a bound on accepted input",
	"maxOCFZeroByteSlack": "the OCF writer's flush threshold for records that take no bytes, not a bound on accepted input",
	"maxVarlongLen":       "an encoding width, not a bound on accepted input",
	// Saturating a magnitude refuses nothing: a schema declaring a fixed
	// larger than this still parses, encodes and decodes exactly as before.
	// The ceiling only keeps arithmetic on that magnitude inside the integer
	// range. There is then no over-cap input to build and no producer-side
	// compliance to check. Its own guards are the ones that watch the
	// arithmetic (magnitude_arithmetic_test.go).
	"maxSchemaMagnitude": "an arithmetic ceiling, not a bound on accepted input — nothing is refused for exceeding it",
	// ExpandReferences is a metadata-API transform, not a reader: it takes a
	// tree and decides how much of it to expand. Over the ceiling it returns an
	// unexpanded copy of the tree, so no input is refused and no producer has
	// anything to comply with.
	"maxExpandedNodes": "a ceiling on how large a copy ExpandReferences will build, not a bound on accepted input — over it the tree comes back unexpanded rather than rejected",
}

// TestInvariant_EveryCapIsClassified is the completeness half: a cap added
// later lands with no row and fails here until someone classifies it. Without
// this the table is a snapshot, and the next cap repeats the rounds that found
// this one. It fails as well for a wire-value row that no shape drives and
// that does not say why, and for an exported function or method that reads
// input and that no limit cell calls.
func TestInvariant_EveryCapIsClassified(t *testing.T) {
	classified := map[string]bool{}
	for _, r := range capRows() {
		classified[r.konst] = true
	}
	roots := []string{".", "ocf"}
	found := map[string]string{}
	for _, root := range roots {
		entries, err := os.ReadDir(root)
		if err != nil {
			t.Fatalf("read %s: %v", root, err)
		}
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
				continue
			}
			path := filepath.Join(root, e.Name())
			src, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			for _, name := range scanCapConsts(string(src)) {
				found[name] = path
			}
		}
	}
	if len(found) == 0 {
		t.Fatal("the scan matched no cap constants at all — the pattern has rotted and this guard is watching nothing")
	}
	for name, path := range found {
		if classified[name] {
			continue
		}
		if why, ok := capNotABound[name]; ok {
			t.Logf("not a bound: %s (%s) — %s", name, path, why)
			continue
		}
		t.Errorf("cap %s (%s) has no row in the producer-compliance table.\n"+
			"  Classify it: wire-value (and drive both carriers), reader-only-by-design (assert the exception),\n"+
			"  not-applicable (with the reason), or UNRULED — or add it to capNotABound if it is not a reader-side bound.",
			name, path)
	}
	for name := range classified {
		if _, ok := found[name]; !ok {
			t.Errorf("row %s names no constant in the sources — it was renamed or deleted, and this row now watches nothing", name)
		}
	}
	// A wire-value row states a number, so shapes drive it, or the row says
	// why none can. A limit's number comes from the constant itself.
	limited := map[string]bool{}
	for _, r := range capRows() {
		switch {
		case r.limit != nil && len(r.limit.shapes) == 0:
			t.Errorf("%s has a limit with no shapes", r.konst)
		case r.applicability == capWireValue && r.limit == nil && r.noShapes == "":
			t.Errorf("%s bounds wire content, but no shape drives it and the row does not say why", r.konst)
		}
		if r.limit != nil {
			limited[r.konst] = true
			if _, ok := avro.CapLimitForTest[r.konst]; !ok {
				t.Errorf("%s has a limit, but CapLimitForTest does not give its value", r.konst)
			}
		}
	}
	for konst := range avro.CapLimitForTest {
		if !limited[konst] {
			t.Errorf("CapLimitForTest gives %s, which no row drives", konst)
		}
	}
	checkLimitEntryPoints(t)
}

// ---------- error_bound_test.go ----------

// TestMatrix_DeepSchemaBounds checks what a schema past the depth limits costs
// to refuse. The pre-scan refuses more than maxSchemaJSONDepth brackets before
// anything recurses, so a 1.25 MB chain never reaches the unmarshal, and the
// builder refuses more than maxDepth records, arrays, and maps, wrapping its
// cause once per level, so that rejection stays bounded whatever the depth. A
// 256 KiB doc at the bottom of a 900-deep chain is what a per-level re-scan or
// re-marshal would turn quadratic.
func TestMatrix_DeepSchemaBounds(t *testing.T) {
	arrays := func(depth int) string {
		return strings.Repeat(`{"type":"array","items":`, depth) + `"int"` + strings.Repeat(`}`, depth)
	}
	records := func(depth int, leaf string) string {
		var b strings.Builder
		for i := range depth {
			fmt.Fprintf(&b, `{"type":"record","name":"R%d","fields":[{"name":"f","type":`, i)
		}
		b.WriteString(leaf)
		for range depth {
			b.WriteString(`}]}`)
		}
		return b.String()
	}
	bigLeaf := `{"type":"record","name":"Leaf","doc":"` + strings.Repeat("x", 256*1024) + `","fields":[{"name":"v","type":"int"}]}`
	for _, c := range []struct {
		name    string
		schema  string
		reject  bool
		wantErr string // a token the rejection must carry, if any
	}{
		{"array 1500 deep", arrays(1500), true, ""},
		{"array 3000 deep", arrays(3000), true, ""},
		{"array 4004 deep, past the pre-scan", arrays(4004), true, "brackets"},
		{"array 50000 deep, 1.25 MB", arrays(50000), true, "deep"},
		{"record 900 deep over a 256 KiB doc", records(900, bigLeaf), false, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, err := avro.Parse(c.schema)
			var cache avro.SchemaCache
			if _, cerr := cache.Parse(c.schema); (cerr == nil) != (err == nil) {
				t.Errorf("Parse returned %v, and SchemaCache.Parse returned %v", err, cerr)
			}
			if c.reject {
				if err == nil {
					t.Fatal("parsed; the depth is past a limit and must be refused")
				}
				if n := len(err.Error()); n > 4096 {
					t.Errorf("the rejection is %d bytes; the per-level wrap must stay bounded", n)
				}
				if c.wantErr != "" && !strings.Contains(err.Error(), c.wantErr) {
					t.Errorf("rejection %v does not name %q", err, c.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("a schema under both depth limits must parse: %v", err)
			}
			if len(s.Canonical()) == 0 {
				t.Error("Canonical() is empty")
			}
			root := s.Root()
			avrotest.MustNodeSchema(t, root)
		})
	}
}

// Canonical() must emit valid JSON (and a sound fingerprint) for a name
// containing a literal backslash, reachable via WithLaxNames. The former
// path HTML-escaped then bytes.ReplaceAll-un-escaped, which collapsed the
// \uXXXX target inside a \\uXXXX escape, producing invalid JSON.
func TestMatrix_CanonicalBackslashNameValid(t *testing.T) {
	for _, name := range []string{`a&b`, `x<y`, `p q`, `back\\slash`} {
		schema := `{"type":"record","name":"` + jsonEscapeForTest(name) + `","fields":[]}`
		s, err := avro.Parse(schema, avro.WithLaxNames(nil))
		if err != nil {
			t.Fatalf("parse %q: %v", name, err)
		}
		c := s.Canonical()
		if !json.Valid(c) {
			t.Errorf("Canonical() for name %q is invalid JSON: %s", name, c)
		}
		// The PCF must round-trip-parse (registries re-parse canonical form).
		if _, err := avro.Parse(string(c), avro.WithLaxNames(nil)); err != nil {
			t.Errorf("Parse(Canonical()) for name %q: %v\ncanonical: %s", name, err, c)
		}
	}
}

func jsonEscapeForTest(s string) string {
	b, _ := json.Marshal(s)
	return string(b[1 : len(b)-1]) // strip surrounding quotes
}

// A schema field name has no length cap at parse: validName is pure grammar,
// and WithLaxNames permits any non-empty string. A registry schema can
// therefore carry a multi-megabyte name. Runtime per-datum errors that echo it
// amplify 1:N, one oversized error string on every Encode/Decode call. The
// binary type-mismatch path routes the name through SemanticError.Field, which
// Error() render-truncates. These four paths must apply the same bound at
// construction: JSON missing-field on encode and decode, JSON alias collision,
// and the binary struct-mapping missing-field. That last one's name rides in
// .Err rather than the truncated .Field. The control proves the asymmetry: the
// .Field path is already bounded, so a failure here is a missed sibling of that
// bound.
func TestMatrix_FieldNameErrorEchoBounded(t *testing.T) {
	const hostileLen = 1 << 20 // 1 MiB
	const cap = 4096

	hugeNameSchema := func(t *testing.T) *avro.Schema {
		t.Helper()
		huge := strings.Repeat("A", hostileLen)
		s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[{"name":"`+huge+`","type":"int"}]}`)
		return s
	}
	assertBounded := func(t *testing.T, err error) {
		t.Helper()
		if err == nil {
			t.Fatal("expected an error")
		}
		if n := len(err.Error()); n > cap {
			t.Errorf("error message is %d bytes for a %d-byte hostile name (cap %d): echo unbounded\nfirst 160: %.160s",
				n, hostileLen, cap, err.Error())
		}
	}

	t.Run("json encode missing required field", func(t *testing.T) {
		s := hugeNameSchema(t)
		_, err := s.EncodeJSON(map[string]any{})
		assertBounded(t, err)
	})
	t.Run("json decode missing required field", func(t *testing.T) {
		s := hugeNameSchema(t)
		var out map[string]any
		assertBounded(t, s.DecodeJSON([]byte(`{}`), &out))
	})
	t.Run("binary encode struct mapping missing field", func(t *testing.T) {
		s := hugeNameSchema(t)
		type empty struct{}
		_, err := s.Encode(empty{})
		assertBounded(t, err)
	})
	t.Run("json decode alias collision echoes two wire keys", func(t *testing.T) {
		huge := strings.Repeat("B", hostileLen)
		s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[{"name":"f","aliases":["`+huge+`"],"type":"int"}]}`)
		var out map[string]any
		assertBounded(t, s.DecodeJSON([]byte(`{"f":1,"`+huge+`":2}`), &out))
	})

	// Control: the binary type-mismatch path routes the field name through
	// SemanticError.Field (render-truncated in errors.go). It is already
	// bounded, and is here so a future change that breaks the render truncation
	// is caught. It also documents that the four cases above are an asymmetry
	// with this path, not field names being inherently echo-safe.
	t.Run("control: binary type mismatch already bounded", func(t *testing.T) {
		huge := strings.Repeat("A", hostileLen)
		s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[{"name":"`+huge+`","type":"int"}]}`)
		_, err := s.Encode(map[string]any{huge: "not-an-int"})
		assertBounded(t, err)
	})
}

// nestStrayContainer builds a stray-container-key chain d levels deep on a
// non-binding kind ("int"). key is one of the recursive stray-routed keys:
// "items"/"values" wrap a schema, "fields" wraps a one-field record shape.
// Every level's key is a stray, since int binds none of them, so the whole
// input is accepted as inert metadata. Each level's body is a valid schema
// shape, so the parser and the Root() metadata walker both descend it.
func nestStrayContainer(key string, d int) string {
	open, closeStr := `{"type":"int","`+key+`":`, `}`
	if key == "fields" {
		open, closeStr = `{"type":"int","fields":[{"name":"f","type":`, `}]}`
	}
	var sb strings.Builder
	for range d {
		sb.WriteString(open)
	}
	sb.WriteString(`"int"`)
	for range d {
		sb.WriteString(closeStr)
	}
	return sb.String()
}

// wantAccept asserts fn accepts (nil error). It is the avro_test twin of the
// helper in package avro. We restate the rule rather than reach it, since this
// package cannot see the internal one. Having it here lets us row an external
// cost cell with the magnitudes it drives. Without it the cell gets waved
// through as an exemption. The registry's cross-check requires a cell rowed
// with values to take a harness, and this is the harness.
func wantAccept(t *testing.T, name string, fn func() error) {
	t.Helper()
	if err := fn(); err != nil {
		t.Errorf("%s: %v", name, err)
	}
}

// A reserved structural/naming key on a kind that does not bind it is decoded
// once by the parser's arm, to decide whether it surfaces as-written or rides
// in Props. That decode must not be repeated. The props-routing loop and the
// Root() metadata walk each route the same bodies, and a second decode
// re-enters the recursive schema decode. Two decodes per level compound to
// O(2^depth), and on a sub-KB input a doubled decode cannot finish at all.
//
// Every entry point must accept the chain. We drive it at a depth where a
// doubled decode is still conceivably survivable (20, on a sub-KB input), and
// again at depths where it is not (400 and 800). The deeper pair is what the
// exponential cannot reach: 2^400 subtree decodes do not complete, so a
// regression surfaces as this cell failing to finish rather than as a number.
func TestMatrix_NestedStrayContainerKeyLinearCost(t *testing.T) {
	t.Parallel()

	// Here we drive every parse entry point plus the metadata rebuild, for
	// each recursive stray-routed key, on a sub-KB input.
	const shallowDepth = 20
	for _, key := range []string{"items", "values", "fields"} {
		schema := nestStrayContainer(key, shallowDepth)
		if len(schema) >= 1024 {
			t.Fatalf("%s depth %d schema is %d bytes, not sub-KB", key, shallowDepth, len(schema))
		}
		entryPoints := []struct {
			name string
			run  func() error
		}{
			{"Parse", func() error {
				_, err := avro.Parse(schema)
				return err
			}},
			{"MustParse", func() error { _ = avro.MustParse(schema); return nil }},
			{"SchemaCache.Parse", func() error {
				var c avro.SchemaCache
				_, err := c.Parse(schema)
				return err
			}},
			{"Root().Schema()", func() error {
				_, err := avro.MustParse(schema).Root().Schema()
				return err
			}},
		}
		for _, ep := range entryPoints {
			wantAccept(t, fmt.Sprintf("%s/%s/depth=%d", ep.name, key, shallowDepth), ep.run)
		}
		// Root has each level's stray body as a node, down to the "int".
		n := avro.MustParse(schema).Root()
		for level := range shallowDepth {
			switch {
			case key == "items" && n.Items != nil:
				n = n.Items
			case key == "values" && n.Values != nil:
				n = n.Values
			case key == "fields" && len(n.Fields) == 1:
				n = &n.Fields[0].Type
			default:
				t.Fatalf("%s: Root has no %s node at level %d", key, key, level+1)
			}
		}
	}

	// The depths a doubled decode cannot reach. Parse and the metadata
	// rebuild must both come back with an answer on a 400- and an 800-level
	// chain. At 2^400 subtree decodes the regression does not return, so
	// there is nothing to time and nothing to compare: the cell simply does
	// not finish.
	for _, depth := range []int{400, 800} {
		deep := nestStrayContainer("items", depth)
		wantAccept(t, fmt.Sprintf("Parse/items/depth=%d", depth), func() error {
			_, err := avro.Parse(deep)
			return err
		})
		wantAccept(t, fmt.Sprintf("Root().Schema()/items/depth=%d", depth), func() error {
			_, err := avro.MustParse(deep).Root().Schema()
			return err
		})
	}
}

// ---------- audit_regression_test.go ----------

// A forward reference (a name used before its definition) to a type that
// inherits an enclosing namespace must resolve. The byte-identical
// definition-first ordering already does. We share the namespace-qualified
// retry between build-time backward-ref resolution and finalize-time
// forward-ref resolution. We exercise all three positions a forward ref can
// appear: record field, array items, union branch.
func TestRegression_ForwardRefNamespaceResolves(t *testing.T) {
	cases := map[string]string{
		"record field": `{"type":"record","name":"Outer","namespace":"com.x","fields":[
			{"name":"a","type":"Inner"},
			{"name":"b","type":{"type":"record","name":"Inner","fields":[{"name":"v","type":"int"}]}}]}`,
		"array items": `{"type":"record","name":"Outer","namespace":"com.x","fields":[
			{"name":"a","type":{"type":"array","items":"Inner"}},
			{"name":"b","type":{"type":"record","name":"Inner","fields":[{"name":"v","type":"int"}]}}]}`,
		"union branch": `{"type":"record","name":"Outer","namespace":"com.x","fields":[
			{"name":"a","type":["null","Inner"]},
			{"name":"b","type":{"type":"record","name":"Inner","fields":[{"name":"v","type":"int"}]}}]}`,
	}
	for name, schema := range cases {
		if _, err := avro.Parse(schema); err != nil {
			t.Errorf("%s forward-ref to namespaced Inner failed: %v", name, err)
		}
	}
	// Definition-first ordering pins the symmetry.
	back := `{"type":"record","name":"Outer","namespace":"com.x","fields":[
		{"name":"b","type":{"type":"record","name":"Inner","fields":[{"name":"v","type":"int"}]}},
		{"name":"a","type":"Inner"}]}`
	if _, err := avro.Parse(back); err != nil {
		t.Fatalf("definition-first namespaced ref should parse: %v", err)
	}
	// A genuinely unknown forward ref must still fail.
	if _, err := avro.Parse(`{"type":"record","name":"Outer","namespace":"com.x","fields":[{"name":"a","type":"Nope"}]}`); err == nil {
		t.Fatal("unknown forward ref should be rejected")
	}
}

// Parsing Canonical Form emits each named type's full body at its *first*
// occurrence in the field walk, not at the textual definition site, per
// Apache Avro's SchemaNormalization rule. For a forward reference the two
// differ: the full body belongs at the reference, with a bare (full)name at
// the later definition. The fingerprint depends on this, so a mismatch breaks
// single-object-encoding and schema-registry interop with Java.
func TestRegression_CanonicalForwardRefFirstOccurrence(t *testing.T) {
	s := avrotest.MustParse(t, `{"type":"record","name":"outer","fields":[
		{"name":"ref","type":{"type":"inner"}},
		{"name":"def","type":{"type":"record","name":"inner","fields":[{"name":"x","type":"int"}]}}]}`)
	const want = `{"name":"outer","type":"record","fields":[` +
		`{"name":"ref","type":{"name":"inner","type":"record","fields":[{"name":"x","type":"int"}]}},` +
		`{"name":"def","type":"inner"}]}`
	if got := string(s.Canonical()); got != want {
		t.Fatalf("Canonical mismatch:\n got %s\nwant %s", got, want)
	}

	// Definition-first ordering of the same field names: the full body stays
	// at the definition, which is also the first occurrence. That is
	// byte-identical to the un-transformed behavior, so existing schemas are
	// unaffected.
	s2 := avro.MustParse(`{"type":"record","name":"outer","fields":[
		{"name":"def","type":{"type":"record","name":"inner","fields":[{"name":"x","type":"int"}]}},
		{"name":"ref","type":"inner"}]}`)
	const wantBack = `{"name":"outer","type":"record","fields":[` +
		`{"name":"def","type":{"name":"inner","type":"record","fields":[{"name":"x","type":"int"}]}},` +
		`{"name":"ref","type":"inner"}]}`
	if got := string(s2.Canonical()); got != wantBack {
		t.Fatalf("definition-first Canonical mismatch:\n got %s\nwant %s", got, wantBack)
	}

	// A namespaced forward ref normalizes its bare reference to the resolved
	// fullname, and emits the full body at the first occurrence.
	s3 := avro.MustParse(`{"type":"record","name":"Outer","namespace":"com.x","fields":[
		{"name":"a","type":"Inner"},
		{"name":"b","type":{"type":"record","name":"Inner","fields":[{"name":"v","type":"int"}]}}]}`)
	canon := string(s3.Canonical())
	if !strings.Contains(canon, `{"name":"a","type":{"name":"com.x.Inner","type":"record"`) ||
		!strings.Contains(canon, `{"name":"b","type":"com.x.Inner"}`) {
		t.Fatalf("namespaced forward-ref canonical not first-occurrence/fullname: %s", canon)
	}

	// A forward reference to a type named like a primitive, a.int, also has
	// the body at the reference.
	s4 := avro.MustParse(`{"type":"record","name":"R","namespace":"a","fields":[{"name":"x","type":"a.int"},{"name":"y","type":{"type":"fixed","name":"int","size":1}}]}`)
	if got, want := string(s4.Canonical()), `{"name":"a.R","type":"record","fields":[{"name":"x","type":{"name":"a.int","type":"fixed","size":1}},{"name":"y","type":"a.int"}]}`; got != want {
		t.Fatalf("forward reference to a.int:\n got %s\nwant %s", got, want)
	}

	// The fingerprint is a pure function of the canonical bytes.
	if h := s.Fingerprint(sha256.New()); len(h) != 32 {
		t.Fatalf("unexpected fingerprint length %d", len(h))
	}
}

// A bare forward reference whose short name is shared across namespaces must
// still resolve to its in-scope fullname in the canonical form. Full body at
// the first walk occurrence, fullname after, matching Java
// SchemaNormalization. Upgrading a bare reference only when its short name is
// globally unique lets an ambiguous one leak through verbatim. That diverges
// the PCF, fingerprint and single-object header from Java. We cover all four
// forward-ref containers, and String() still preserves the short name as
// written.
func TestMatrix_CanonicalForwardRefAmbiguousShortName(t *testing.T) {
	// f1 forward-refs a.Inner (defined at f2) via each container; f3 defines
	// b.Inner, making the short name "Inner" ambiguous across namespaces.
	defs := `,
		{"name":"f2","type":{"type":"record","name":"Inner","namespace":"a","fields":[{"name":"x","type":"int"}]}},
		{"name":"f3","type":{"type":"record","name":"Inner","namespace":"b","fields":[{"name":"y","type":"int"}]}}]}`
	const aInnerBody = `{"name":"a.Inner","type":"record","fields":[{"name":"x","type":"int"}]}`
	const tail = `,{"name":"f2","type":"a.Inner"},` +
		`{"name":"f3","type":{"name":"b.Inner","type":"record","fields":[{"name":"y","type":"int"}]}}]}`
	cases := []struct{ name, in, want string }{
		{
			"field",
			`{"type":"record","name":"R","namespace":"a","fields":[{"name":"f1","type":"Inner"}` + defs,
			`{"name":"a.R","type":"record","fields":[{"name":"f1","type":` + aInnerBody + `}` + tail,
		},
		{
			"array",
			`{"type":"record","name":"R","namespace":"a","fields":[{"name":"f1","type":{"type":"array","items":"Inner"}}` + defs,
			`{"name":"a.R","type":"record","fields":[{"name":"f1","type":{"type":"array","items":` + aInnerBody + `}}` + tail,
		},
		{
			"map",
			`{"type":"record","name":"R","namespace":"a","fields":[{"name":"f1","type":{"type":"map","values":"Inner"}}` + defs,
			`{"name":"a.R","type":"record","fields":[{"name":"f1","type":{"type":"map","values":` + aInnerBody + `}}` + tail,
		},
		{
			"union",
			`{"type":"record","name":"R","namespace":"a","fields":[{"name":"f1","type":["null","Inner"]}` + defs,
			`{"name":"a.R","type":"record","fields":[{"name":"f1","type":["null",` + aInnerBody + `]}` + tail,
		},
	}
	// A bare "N" inside b, where the null namespace and b both define N:
	// before b.N and after the null-namespace N, the parse binds N; before
	// both, it binds b.N once it has read every definition.
	nullN := `{"name":"q","type":{"type":"record","name":"Q","namespace":"","fields":[{"name":"u","type":{"type":"record","name":"N","fields":[{"name":"v","type":"int"}]}}]}}`
	const canonQ = `{"name":"q","type":{"name":"Q","type":"record","fields":[{"name":"u","type":{"name":"N","type":"record","fields":[{"name":"v","type":"int"}]}}]}}`
	const bN, canonBN = `{"name":"e","type":{"type":"enum","name":"N","symbols":["A"]}}`, `{"name":"e","type":{"name":"b.N","type":"enum","symbols":["A"]}}`
	for _, pos := range []struct{ name, open, close string }{
		{"field", "", ""}, {"array", `{"type":"array","items":`, "}"}, {"map", `{"type":"map","values":`, "}"}, {"union", `["null",`, "]"},
	} {
		ref := func(t string) string { return `{"name":"f1","type":` + pos.open + t + pos.close + `}` }
		cases = append(cases, struct{ name, in, want string }{
			"shadowed-after-null/" + pos.name,
			`{"type":"record","name":"R","namespace":"b","fields":[` + nullN + `,` + ref(`"N"`) + `,` + bN + `]}`,
			`{"name":"b.R","type":"record","fields":[` + canonQ + `,` + ref(`"N"`) + `,` + canonBN + `]}`,
		}, struct{ name, in, want string }{
			"shadowed-before-both/" + pos.name,
			`{"type":"record","name":"R","namespace":"b","fields":[` + ref(`"N"`) + `,` + bN + `,` + nullN + `]}`,
			`{"name":"b.R","type":"record","fields":[` + ref(`{"name":"b.N","type":"enum","symbols":["A"]}`) + `,{"name":"e","type":"b.N"},` + canonQ + `]}`,
		})
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, err := avro.Parse(c.in)
			if err != nil {
				t.Fatal(err)
			}
			got := string(s.Canonical())
			if got != c.want {
				t.Fatalf("Canonical mismatch:\n got %s\nwant %s", got, c.want)
			}
			// Idempotency: re-parsing the canonical form and re-canonicalizing is
			// a fixed point (the emitted fullnames re-resolve identically). The
			// canonical form drops Q's empty namespace, as Java's does, so this
			// check skips the re-parse for the shadowed rows.
			if strings.HasPrefix(c.name, "shadowed") {
				return
			}
			s2, err := avro.Parse(got)
			if err != nil {
				t.Fatalf("reparse canonical: %v", err)
			}
			if got2 := string(s2.Canonical()); got2 != got {
				t.Fatalf("Canonical not idempotent:\n round1 %s\nround2 %s", got, got2)
			}
		})
	}

	// Nested: a forward ref "T" inside b.S resolves to b.T (S's namespace),
	// *not* a.T, even though a.T also exists. The resolution namespace
	// switches when descending into a type with its own namespace.
	nested := avro.MustParse(`{"type":"record","name":"R","namespace":"a","fields":[
		{"name":"outer","type":{"type":"record","name":"S","namespace":"b","fields":[
			{"name":"f1","type":"T"},
			{"name":"f2","type":{"type":"record","name":"T","namespace":"b","fields":[{"name":"x","type":"int"}]}}
		]}},
		{"name":"other","type":{"type":"record","name":"T","namespace":"a","fields":[{"name":"y","type":"int"}]}}
	]}`)
	const wantNested = `{"name":"a.R","type":"record","fields":[` +
		`{"name":"outer","type":{"name":"b.S","type":"record","fields":[` +
		`{"name":"f1","type":{"name":"b.T","type":"record","fields":[{"name":"x","type":"int"}]}},` +
		`{"name":"f2","type":"b.T"}]}},` +
		`{"name":"other","type":{"name":"a.T","type":"record","fields":[{"name":"y","type":"int"}]}}]}`
	if got := string(nested.Canonical()); got != wantNested {
		t.Fatalf("nested Canonical mismatch:\n got %s\nwant %s", got, wantNested)
	}

	// We change canonical form only. String() preserves the short reference
	// as written, which is re-parseable in the enclosing namespace.
	field := avro.MustParse(`{"type":"record","name":"R","namespace":"a","fields":[{"name":"f1","type":"Inner"}` + defs)
	if str := field.String(); !strings.Contains(str, `{"name":"f1","type":"Inner"}`) {
		t.Fatalf("String() should preserve the bare short reference, got %s", str)
	}
}

// Resolve must agree with CheckCompatibility. PCF strips decimal
// precision/scale, so decimal(10,2) and decimal(10,3) are canonical-equal.
// Resolve's canonical-equal fast path therefore accepted a pair
// CheckCompatibility rejects, silently rescaling 3.14 to 0.314. Non-decimal
// logical mismatches are canonical-equal too, but CheckCompatibility allows
// them (reader-logical wins), so those must keep resolving. A decimal and a
// big-decimal write different bytes, so neither resolves to the other.
func TestMatrix_ResolveHonorsDecimalCompatibility(t *testing.T) {
	dec := func(p, s int) *avro.Schema {
		return avro.MustParse(fmt.Sprintf(`{"type":"bytes","logicalType":"decimal","precision":%d,"scale":%d}`, p, s))
	}
	const bigDec = `{"type":"bytes","logicalType":"big-decimal"}`
	big := avro.MustParse(bigDec)
	union := func(branches string) *avro.Schema { return avro.MustParse(`["null",` + branches + `]`) }
	pairs := []struct {
		name           string
		writer, reader *avro.Schema
		wantErr        bool
	}{
		{"scale-mismatch", dec(10, 2), dec(10, 3), true},
		{"precision-mismatch", dec(10, 2), dec(12, 2), true},
		{"identical-decimal", dec(10, 2), dec(10, 2), false},
		{"long-to-timestamp", avro.MustParse(`"long"`), avro.MustParse(`{"type":"long","logicalType":"timestamp-millis"}`), false},
		{"decimal-to-big-decimal", dec(10, 2), big, true},
		{"big-decimal-to-decimal", big, dec(10, 2), true},
		{"decimal-to-big-decimal-in-unions", union(dec(10, 2).String()), union(bigDec), true},
		{"big-decimal-to-decimal-in-reader-union", big, union(dec(10, 2).String()), true},
		// The branch of the writer's own type wins over a promotion to string.
		{"scale-mismatch-beside-a-string", dec(10, 2), union(dec(10, 3).String() + `,"string"`), true},
		{"decimal-to-big-decimal-beside-a-string", dec(10, 2), union(bigDec + `,"string"`), true},
		{"identical-big-decimal", big, big, false},
		{"bytes-to-big-decimal", avro.MustParse(`"bytes"`), big, false},
		{"big-decimal-to-bytes", big, avro.MustParse(`"bytes"`), false},
		{"decimal-to-bytes", dec(10, 2), avro.MustParse(`"bytes"`), false},
		{"string-to-big-decimal", avro.MustParse(`"string"`), big, false},
	}
	for _, p := range pairs {
		t.Run(p.name, func(t *testing.T) {
			checkErr := avro.CheckCompatibility(p.writer, p.reader)
			_, resolveErr := avro.Resolve(p.writer, p.reader)
			if (checkErr == nil) != (resolveErr == nil) {
				t.Fatalf("Resolve and CheckCompatibility disagree: CheckCompatibility err=%v, Resolve err=%v", checkErr, resolveErr)
			}
			if (resolveErr != nil) != p.wantErr {
				t.Fatalf("Resolve err=%v, want an error: %v", resolveErr, p.wantErr)
			}
		})
	}
}

// Resolve runs CheckCompatibility before its canonical-equal fast path. So a
// schema must be compatible with *itself* for every shape, or a Resolve that
// would have short-circuited through the fast path fails. We pin
// CheckCompatibility(s,s)==nil and Resolve(s,s) success across the schema zoo:
// recursion, mutual recursion, forward references, defaultless enums, and
// logical types. Those are the shapes most likely to trip a compatibility
// walker.
func TestMatrix_ResolveSelfCompatAllShapes(t *testing.T) {
	schemas := []string{
		`"null"`, `"boolean"`, `"int"`, `"long"`, `"float"`, `"double"`, `"bytes"`, `"string"`,
		`{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}`,
		`{"type":"string","logicalType":"uuid"}`,
		`{"type":"int","logicalType":"date"}`,
		`{"type":"long","logicalType":"timestamp-micros"}`,
		`{"type":"fixed","name":"Dur","size":12,"logicalType":"duration"}`,
		`{"type":"enum","name":"E","symbols":["A","B","C"]}`,               // no default
		`{"type":"enum","name":"E","symbols":["A","B","C"],"default":"A"}`, // with default
		`{"type":"fixed","name":"F","size":16}`,
		`{"type":"array","items":"int"}`,
		`{"type":"map","values":"long"}`,
		`["null","int"]`, `["int","null"]`, `["null","string","long","bytes"]`,
		`{"type":"record","name":"R","fields":[{"name":"a","type":"int"}]}`,                                                                                               // required field
		`{"type":"record","name":"R","fields":[{"name":"a","type":"int","default":7}]}`,                                                                                   // defaulted field
		`{"type":"record","name":"R","fields":[{"name":"a","type":"int","aliases":["b"]}]}`,                                                                               // field alias
		`{"type":"record","name":"R","fields":[{"name":"u","type":["null",{"type":"record","name":"S","fields":[{"name":"x","type":"int"}]}]}]}`,                          // record in union
		`{"type":"array","items":{"type":"record","name":"R","fields":[{"name":"a","type":"int"}]}}`,                                                                      // array of records
		`{"type":"map","values":["null","string"]}`,                                                                                                                       // map of unions
		`{"type":"record","name":"Node","fields":[{"name":"next","type":["null","Node"]}]}`,                                                                               // recursive
		`{"type":"record","name":"A","fields":[{"name":"b","type":{"type":"record","name":"B","fields":[{"name":"a","type":["null","A"]}]}}]}`,                            // mutually recursive
		`{"type":"record","name":"R","fields":[{"name":"f1","type":"Inner"},{"name":"f2","type":{"type":"record","name":"Inner","fields":[{"name":"x","type":"int"}]}}]}`, // forward ref
	}
	for _, sc := range schemas {
		t.Run(sc, func(t *testing.T) {
			s := avrotest.MustParse(t, sc)
			if err := avro.CheckCompatibility(s, s); err != nil {
				t.Errorf("CheckCompatibility(s,s) rejected a schema as incompatible with itself: %v", err)
			}
			if _, err := avro.Resolve(s, s); err != nil {
				t.Errorf("Resolve(s,s) failed: %v", err)
			}
		})
	}
}

// Parsing Canonical Form requires names, namespaces and enum symbols be
// rendered as raw UTF-8 (the STRINGS rule). Java's SchemaNormalization appends
// them verbatim. The characters < > & are reachable in names through the
// public WithLaxNames option (Java's parallel is NameValidator.NO_VALIDATION).
// They must *not* appear as \u00XX escapes, or the Rabin/SHA/MD5 fingerprint
// and the Single Object Encoding header diverge from every other Avro impl.
func TestMatrix_CanonicalRawUTF8ForHTMLChars(t *testing.T) {
	cases := []struct {
		name   string
		schema string
		want   string
	}{
		{"enum symbol", `{"type":"enum","name":"E","symbols":["a<b"]}`, `{"name":"E","type":"enum","symbols":["a<b"]}`},
		{"record fullname", `{"type":"record","name":"R&S","fields":[{"name":"x","type":"int"}]}`, `{"name":"R&S","type":"record","fields":[{"name":"x","type":"int"}]}`},
		{"namespace", `{"type":"record","name":"R","namespace":"a<b.c","fields":[{"name":"x","type":"int"}]}`, `{"name":"a<b.c.R","type":"record","fields":[{"name":"x","type":"int"}]}`},
		{"field name", `{"type":"record","name":"R","fields":[{"name":"x>y","type":"int"}]}`, `{"name":"R","type":"record","fields":[{"name":"x>y","type":"int"}]}`},
		{"name reference", `{"type":"record","name":"R","fields":[{"name":"a","type":{"type":"enum","name":"E&E","symbols":["X"]}},{"name":"b","type":"E&E"}]}`,
			`{"name":"R","type":"record","fields":[{"name":"a","type":{"name":"E&E","type":"enum","symbols":["X"]}},{"name":"b","type":"E&E"}]}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := avrotest.MustParse(t, c.schema, avro.WithLaxNames(nil))
			got := string(s.Canonical())
			if got != c.want {
				t.Errorf("canonical mismatch:\n got = %s\nwant = %s", got, c.want)
			}
			// The fingerprint must hash the raw-UTF-8 bytes. It equals the
			// Rabin of the want form, which is what Java/fastavro produce.
			// The got == want check above already proves the raw chars are
			// present. This guards the cross-impl fingerprint agreement.
			h := avro.NewRabin()
			h.Write([]byte(c.want))
			want64 := h.Sum64()
			h2 := avro.NewRabin()
			h2.Write(s.Canonical())
			if h2.Sum64() != want64 {
				t.Errorf("Rabin fingerprint %#016x != raw-UTF-8 fingerprint %#016x", h2.Sum64(), want64)
			}
		})
	}

	// Boundary: control characters (below 0x20) stay JSON-escaped, only < > &
	// are un-escaped. We emit valid JSON where Java would emit the raw control
	// byte and produce invalid JSON. The un-escape must not over-reach.
	s, err := avro.Parse("{\"type\":\"enum\",\"name\":\"E\",\"symbols\":[\"a\\u001fb\"]}", avro.WithLaxNames(nil))
	if err != nil {
		t.Fatalf("parse control-char symbol: %v", err)
	}
	ctrlGot := string(s.Canonical())
	ctrlEsc := string([]byte{'\\', 'u', '0', '0', '1', 'f'}) // literal 6-char escape for U+001F
	if !strings.Contains(ctrlGot, ctrlEsc) {
		t.Errorf("control char must remain JSON-escaped in canonical form: %s", ctrlGot)
	}
	if strings.ContainsRune(ctrlGot, rune(0x1f)) {
		t.Errorf("raw control byte must not appear in canonical form: %q", ctrlGot)
	}

	// Boundary: an ordinary schema (no special chars) is byte-identical.
	plain := avro.MustParse(`{"type":"record","name":"P","fields":[{"name":"x","type":"long"}]}`)
	if got, want := string(plain.Canonical()), `{"name":"P","type":"record","fields":[{"name":"x","type":"long"}]}`; got != want {
		t.Errorf("plain canonical changed:\n got = %s\nwant = %s", got, want)
	}
}

// SchemaCache: a cached named type and the Parse referencing it must agree on
// whether a matching CustomType is registered. The custom's effect is baked
// onto the shared cached node. A mismatch then silently changes what the
// referencing Schema decodes and encodes on both wires. We reject both
// directions with a clear error, and resolve a consistent registration. A
// current-Parse self- or forward reference is exempt, its CustomTypes being in
// scope for its single definition.
func TestMatrix_SchemaCacheCustomBoundaryGuard(t *testing.T) {
	tsCustom := avro.CustomType{LogicalType: "timestamp-millis"}
	rSchema := `{"type":"record","name":"R","fields":[{"name":"ts","type":{"type":"long","logicalType":"timestamp-millis"}}]}`
	outer := `{"type":"record","name":"Outer","fields":[{"name":"r","type":"R"}]}`

	// In backEdge, R refers back to the record A around it, and the field
	// with the logical type comes after R: the walk that asks whether a
	// CustomType matches under R is inside A's walk when it returns.
	backEdge := `{"type":"record","name":"A","fields":[
		{"name":"r","type":{"type":"record","name":"R","fields":[{"name":"a","type":["null","A"]}]}},
		{"name":"ts","type":{"type":"long","logicalType":"timestamp-millis"}}]}`
	t.Run("reverse-custom-cached-nocustom-ref-rejects", func(t *testing.T) {
		for _, cached := range []string{rSchema, backEdge} {
			var cache avro.SchemaCache
			if _, err := cache.Parse(cached, tsCustom); err != nil {
				t.Fatalf("cache R with custom: %v", err)
			}
			_, err := cache.Parse(outer) // no custom -> must reject (would inherit suppression)
			if err == nil {
				t.Fatalf("%s: expected error referencing custom-built cached type without the CustomType", cached)
			}
			if !strings.Contains(err.Error(), "R") || !strings.Contains(err.Error(), "CustomType") {
				t.Errorf("error should name the cached type and CustomType: %v", err)
			}
		}
	})
	t.Run("forward-clean-cached-custom-ref-rejects", func(t *testing.T) {
		var cache avro.SchemaCache
		if _, err := cache.Parse(rSchema); err != nil { // no custom
			t.Fatalf("cache R clean: %v", err)
		}
		_, err := cache.Parse(outer, tsCustom) // custom -> must reject (would drop the custom)
		if err == nil {
			t.Fatal("expected error: custom would match a clean cached type's subtree")
		}
	})
	t.Run("consistent-custom-both-resolves", func(t *testing.T) {
		var cache avro.SchemaCache
		if _, err := cache.Parse(rSchema, tsCustom); err != nil {
			t.Fatalf("cache R with custom: %v", err)
		}
		if _, err := cache.Parse(outer, tsCustom); err != nil { // same custom -> OK
			t.Errorf("consistent custom reference should resolve, got: %v", err)
		}
	})
	t.Run("clean-both-resolves", func(t *testing.T) {
		var cache avro.SchemaCache
		if _, err := cache.Parse(rSchema); err != nil {
			t.Fatalf("cache R clean: %v", err)
		}
		if _, err := cache.Parse(outer); err != nil { // both clean -> OK
			t.Errorf("clean reference should resolve, got: %v", err)
		}
	})
	// A custom type's JSON decoder for a named type goes on the reference,
	// as the binary decoder's wrap does, so one parse's custom types change
	// nothing another parse decodes, and each schema decodes the same on both
	// wires. A pair the guard above refuses is skipped.
	t.Run("custom-decoders-stay-with-their-parse", func(t *testing.T) {
		dec := func(avroType, out string) avro.CustomType {
			return avro.CustomType{AvroType: avroType, Decode: func(v any, sn *avro.SchemaNode) (any, error) {
				if sn.Type != "fixed" {
					return nil, avro.ErrSkipCustomType
				}
				return out, nil
			}}
		}
		regs := map[string][]avro.SchemaOpt{
			"none":       nil,
			"wildcard A": {dec("", "A")},
			"wildcard B": {dec("", "B")},
			"fixed A":    {dec("fixed", "A")},
			"fixed B":    {dec("fixed", "B")},
		}
		both := func(t *testing.T, s *avro.Schema, bin []byte, js string) string {
			t.Helper()
			var b, j any
			if _, err := s.Decode(bin, &b); err != nil {
				t.Fatal(err)
			}
			if err := s.DecodeJSON([]byte(js), &j); err != nil {
				t.Fatal(err)
			}
			if !matEqual(b, j) {
				t.Errorf("Decode gives %#v and DecodeJSON %#v", b, j)
			}
			return fmt.Sprint(b)
		}
		for n1, r1 := range regs {
			for n2, r2 := range regs {
				t.Run(n1+" then "+n2, func(t *testing.T) {
					var cache avro.SchemaCache
					s1, err := cache.Parse(`{"type":"fixed","name":"N","size":2}`, r1...)
					if err != nil {
						t.Fatal(err)
					}
					before := both(t, s1, []byte("ab"), `"ab"`)
					s2, err := cache.Parse(`{"type":"record","name":"W","fields":[{"name":"n","type":"N"}]}`, r2...)
					if err != nil {
						return
					}
					both(t, s2, []byte("ab"), `{"n":"ab"}`)
					if after := both(t, s1, []byte("ab"), `"ab"`); after != before {
						t.Errorf("the first schema decoded %v, and %v after the second parse", before, after)
					}
				})
			}
		}
	})
	// A reference to a cached type uses the custom types of its own parse, and
	// the references inside the type use those of the parse that defined it,
	// through each encoder and decoder.
	t.Run("custom-types-at-a-reference", func(t *testing.T) {
		rec := func(k int) avro.SchemaOpt { // adds k to d on encode, and notes k on decode
			return avro.CustomType{AvroType: "record", Encode: func(v any, sn *avro.SchemaNode) (any, error) {
				m, ok := v.(map[string]any)
				if !ok || sn.Name != "T" {
					return nil, avro.ErrSkipCustomType
				}
				m = maps.Clone(m)
				m["d"] = m["d"].(int) + k
				return m, nil
			}, Decode: func(v any, sn *avro.SchemaNode) (any, error) {
				if sn.Name != "T" {
					return nil, avro.ErrSkipCustomType
				}
				v.(map[string]any)["by"] = k
				return v, nil
			}}
		}
		regs := map[int][]avro.SchemaOpt{0: {avro.CustomType{LogicalType: "date"}}}
		for _, k := range []int{10, 200} {
			regs[k] = []avro.SchemaOpt{rec(k), avro.CustomType{LogicalType: "date"}}
		}
		const def = `{"type":"record","name":"T","fields":[%s{"name":"d","type":{"type":"int","logicalType":"date"}},{"name":"n","type":["null","T"]}]}`
		shapes := map[string]func(any) any{
			`%s`: func(v any) any { return v },
			`{"type":"record","name":"W","fields":[{"name":"r","type":%s}]}`: func(v any) any { return map[string]any{"r": v} },
			`{"type":"array","items":%s}`:                                    func(v any) any { return []any{v} },
			`{"type":"map","values":%s}`:                                     func(v any) any { return map[string]any{"k": v} },
			`["null",%s]`:                                                    func(v any) any { return v },
		}
		node := func(d, by int, next any) map[string]any {
			m := map[string]any{"d": int32(d), "n": next}
			if by != 0 {
				m["by"] = by
			}
			return m
		}
		for first, r1 := range regs {
			for later, r2 := range regs {
				for shape, in := range shapes {
					for _, ref := range []string{`"T"`, `{"type":"T","x":1}`} {
						name := fmt.Sprintf("%d then %d, %s", first, later, fmt.Sprintf(shape, ref))
						var cache avro.SchemaCache
						if _, err := cache.Parse(fmt.Sprintf(def, ""), r1...); err != nil {
							t.Fatal(err)
						}
						s, err := cache.Parse(fmt.Sprintf(shape, ref), r2...)
						if err != nil {
							t.Fatalf("%s: %v", name, err)
						}
						raw := avro.CustomType{LogicalType: "date"}
						plain := avrotest.MustParse(t, fmt.Sprintf(shape, fmt.Sprintf(def, "")), raw)
						writer := avrotest.MustParse(t, fmt.Sprintf(shape, fmt.Sprintf(def, `{"name":"z","type":"int","default":0},`)), raw)
						resolved, err := avro.Resolve(writer, s)
						if err != nil {
							t.Fatalf("%s: %v", name, err)
						}

						v := in(map[string]any{"d": 1, "n": map[string]any{"d": 1, "n": nil}})
						wantEnc := in(node(1+later, 0, node(1+first, 0, nil)))
						wantDec := in(node(1, later, node(1, first, nil)))
						check := func(what string, want any, decode func(into any) error) {
							var got any
							if err := decode(&got); err != nil {
								t.Errorf("%s: %s: %v", name, what, err)
							} else if !reflect.DeepEqual(got, want) {
								t.Errorf("%s: %s gives %v, want %v", name, what, got, want)
							}
						}
						bin, js := avrotest.MustEncode(t, plain, v), avrotest.MustEncodeJSON(t, plain, v)
						check("Encode", wantEnc, func(into any) error {
							b, err := s.Encode(v)
							if err != nil {
								return err
							}
							_, err = plain.Decode(b, into)
							return err
						})
						check("EncodeJSON", wantEnc, func(into any) error {
							b, err := s.EncodeJSON(v)
							if err != nil {
								return err
							}
							return plain.DecodeJSON(b, into)
						})
						check("Decode", wantDec, func(into any) error { _, err := s.Decode(bin, into); return err })
						check("DecodeJSON", wantDec, func(into any) error { return s.DecodeJSON(js, into) })
						check("a resolved Decode", wantDec, func(into any) error {
							_, err := resolved.Decode(avrotest.MustEncode(t, writer, v), into)
							return err
						})
						check("a resolved DecodeJSON", wantDec, func(into any) error {
							return resolved.DecodeJSON(avrotest.MustEncodeJSON(t, writer, v), into)
						})
					}
				}
			}
		}
	})
	// Inside a cached type, both encoders use the custom types of the parse
	// that defined it, even when a later parse registers others.
	t.Run("custom-encoders-inside-a-cached-type", func(t *testing.T) {
		times := func(n int64) avro.CustomType {
			return avro.CustomType{LogicalType: "cents", AvroType: "long", Encode: func(v any, _ *avro.SchemaNode) (any, error) {
				return v.(int64) * n, nil
			}}
		}
		var cache avro.SchemaCache
		if _, err := cache.Parse(`{"type":"record","name":"Inner","fields":[{"name":"c","type":{"type":"long","logicalType":"cents"}}]}`, times(10)); err != nil {
			t.Fatal(err)
		}
		s, err := cache.Parse(`{"type":"record","name":"Outer","fields":[{"name":"i","type":"Inner"}]}`, times(100))
		if err != nil {
			t.Fatal(err)
		}
		v := map[string]any{"i": map[string]any{"c": int64(5)}}
		bin, err := s.Encode(v)
		if err != nil {
			t.Fatal(err)
		}
		js, err := s.EncodeJSON(v)
		if err != nil {
			t.Fatal(err)
		}
		var fromBin, fromJSON any
		avrotest.MustDecode(t, s, bin, &fromBin)
		avrotest.MustDecodeJSON(t, s, js, &fromJSON)
		if want := map[string]any{"i": map[string]any{"c": int64(50)}}; !reflect.DeepEqual(fromBin, want) || !reflect.DeepEqual(fromJSON, want) {
			t.Errorf("Encode gives %v and EncodeJSON %v, want %v from the first parse's custom type", fromBin, fromJSON, want)
		}
		// A resolved decode with the later schema as reader uses the first
		// parse's custom type inside the type too, as a plain Decode does.
		named := func(out string) avro.CustomType {
			return avro.CustomType{LogicalType: "cents", AvroType: "long", Decode: func(any, *avro.SchemaNode) (any, error) { return out, nil }}
		}
		var dcache avro.SchemaCache
		if _, err := dcache.Parse(`{"type":"record","name":"Inner","fields":[{"name":"c","type":{"type":"long","logicalType":"cents"}}]}`, named("first")); err != nil {
			t.Fatal(err)
		}
		reader, err := dcache.Parse(`{"type":"record","name":"Outer","fields":[{"name":"i","type":"Inner"}]}`, named("later"))
		if err != nil {
			t.Fatal(err)
		}
		writer := avro.MustParse(`{"type":"record","name":"Outer","fields":[{"name":"i","type":{"type":"record","name":"Inner","fields":[{"name":"c","type":"long"}]}},{"name":"x","type":"long"}]}`)
		rs, err := avro.Resolve(writer, reader)
		if err != nil {
			t.Fatal(err)
		}
		var resolved any
		avrotest.MustDecode(t, rs, avrotest.MustEncode(t, writer, map[string]any{"i": map[string]any{"c": int64(5)}, "x": int64(1)}), &resolved)
		if want := map[string]any{"i": map[string]any{"c": "first"}}; !reflect.DeepEqual(resolved, want) {
			t.Errorf("a resolved decode gives %v, want %v from the first parse's custom type", resolved, want)
		}
	})
}

// A self-referential schema cached without a CustomType and re-parsed (the
// same string) with a matching one must Parse and apply the custom. The
// re-parse re-defines the name, so its self-reference resolves to this parse's
// fresh node. rejectCachedRefIfCustomTypeWouldMatch must *not* fire. The guard
// asks whether this parse defined the name. Asking whether the cache has the
// name instead false-rejects, and does so depending on field order. The genuine
// cross-parse hazard must still reject, asserted below.
func TestMatrix_SchemaCacheSelfRefReParseWithCustom(t *testing.T) {
	const ms = int64(1700000000000)
	// A value-transforming decoder: under suppression it receives the raw
	// int64 millis and returns a distinctive marker. "custom applied" is then
	// observable as a string in the decoded map. A no-op decoder would be
	// indistinguishable from the built-in time.Time decode, and a
	// callback-firing claim needs a value-transforming callback.
	customMS := func() avro.CustomType {
		return avro.CustomType{
			LogicalType: "timestamp-millis",
			Decode: func(v any, _ *avro.SchemaNode) (any, error) {
				return fmt.Sprintf("MS=%v", v), nil
			},
		}
	}
	wantMarker := fmt.Sprintf("MS=%v", ms)

	at := func(t *testing.T, m any, path ...string) any {
		t.Helper()
		cur := m
		for _, k := range path {
			mm, ok := cur.(map[string]any)
			if !ok {
				t.Fatalf("navigating %v: %T is not a map", path, cur)
			}
			cur = mm[k]
		}
		return cur
	}

	cases := []struct {
		name   string
		schema string
		value  any
		tPath  []string
	}{
		{
			// custom-matched field *before* the self-reference: the
			// partially-built node already shows the match, the shape a
			// name-keyed guard rejects.
			"flat-t-before-selfref",
			`{"type":"record","name":"Node","fields":[
				{"name":"t","type":{"type":"long","logicalType":"timestamp-millis"}},
				{"name":"next","type":["null","Node"]}]}`,
			map[string]any{"t": time.UnixMilli(ms).UTC(), "next": nil},
			[]string{"t"},
		},
		{
			// self-reference *before* the custom-matched field: the node's
			// fields slice is empty at resolve time. We pin that the accept is
			// order-independent.
			"flat-selfref-before-t",
			`{"type":"record","name":"Node","fields":[
				{"name":"next","type":["null","Node"]},
				{"name":"t","type":{"type":"long","logicalType":"timestamp-millis"}}]}`,
			map[string]any{"t": time.UnixMilli(ms).UTC(), "next": nil},
			[]string{"t"},
		},
		{
			// Node nested two record levels deep.
			"depth-nested-selfref",
			`{"type":"record","name":"L1","fields":[
				{"name":"a","type":{"type":"record","name":"L2","fields":[
					{"name":"b","type":{"type":"record","name":"Node","fields":[
						{"name":"t","type":{"type":"long","logicalType":"timestamp-millis"}},
						{"name":"next","type":["null","Node"]}]}}]}}]}`,
			map[string]any{"a": map[string]any{"b": map[string]any{"t": time.UnixMilli(ms).UTC(), "next": nil}}},
			[]string{"a", "b", "t"},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			// Control: bare Parse with the custom succeeds. The cache must not
			// change the accept/reject outcome of an identical (schema, opts).
			bare, err := avro.Parse(c.schema, avro.WithCustomType(customMS()))
			if err != nil {
				t.Fatalf("CONTROL: bare Parse(schema, custom) should succeed: %v", err)
			}

			var cache avro.SchemaCache
			if _, err := cache.Parse(c.schema); err != nil { // parse 1: no custom
				t.Fatalf("cache parse 1 (no custom): %v", err)
			}
			s, err := cache.Parse(c.schema, avro.WithCustomType(customMS())) // parse 2: same string, matching custom
			if err != nil {
				t.Fatalf("cache parse 2 falsely rejected a valid self-ref re-parse: %v", err)
			}

			// Wire produced by the plain (no-custom) schema: a raw long for the
			// timestamp-millis leaf.
			plain := avro.MustParse(c.schema)
			wire, err := plain.Encode(c.value)
			if err != nil {
				t.Fatalf("plain encode: %v", err)
			}

			// The cache-reparsed schema must decode with the custom applied
			// (marker string), identically to the bare-parsed schema. That
			// proves the custom is wired, not merely that Parse returned nil.
			var gotCache, gotBare any
			if _, err := s.Decode(wire, &gotCache); err != nil {
				t.Fatalf("cache schema decode: %v", err)
			}
			if _, err := bare.Decode(wire, &gotBare); err != nil {
				t.Fatalf("bare schema decode: %v", err)
			}
			if leaf := at(t, gotCache, c.tPath...); leaf != wantMarker {
				t.Errorf("custom NOT applied through cache re-parse: t leaf = %#v, want %q", leaf, wantMarker)
			}
			if cv, bv := at(t, gotCache, c.tPath...), at(t, gotBare, c.tPath...); cv != bv {
				t.Errorf("cache re-parse not equivalent to bare: cache=%#v bare=%#v", cv, bv)
			}
		})
	}

	// Reverse direction: cached with a custom, then re-parsed without one,
	// matches a bare no-custom Parse. It accepts, and the custom is *not*
	// applied: the leaf decodes to the built-in time.Time, not the marker.
	t.Run("reverse-custom-then-clean-matches-bare", func(t *testing.T) {
		schema := cases[0].schema
		var cache avro.SchemaCache
		if _, err := cache.Parse(schema, avro.WithCustomType(customMS())); err != nil {
			t.Fatalf("cache parse 1 (custom): %v", err)
		}
		s, err := cache.Parse(schema) // re-parse, no custom
		if err != nil {
			t.Fatalf("cache parse 2 (no custom) should succeed: %v", err)
		}
		plain := avro.MustParse(schema)
		wire, err := plain.Encode(map[string]any{"t": time.UnixMilli(ms).UTC(), "next": nil})
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		var got any
		avrotest.MustDecode(t, s, wire, &got)
		// No custom -> built-in timestamp-millis -> time.Time, *not* the marker.
		if leaf := at(t, got, "t"); leaf == wantMarker {
			t.Errorf("custom wrongly applied on a no-custom re-parse: leaf = %#v", leaf)
		} else if _, ok := leaf.(time.Time); !ok {
			t.Errorf("no-custom leaf should be time.Time, got %T (%#v)", leaf, leaf)
		}
	})

	// Safety boundary (must keep rejecting): a genuine cross-parse reference is
	// the real stale-node hazard. That is a different schema referencing the
	// clean cached Node by name with a matching custom. The resolved node is
	// the cached clone, which this parse did not define. The guard must still
	// fire; TestMatrix_SchemaCacheCustomBoundaryGuard pins it too.
	t.Run("safety-boundary-cross-parse-reference-still-rejects", func(t *testing.T) {
		var cache avro.SchemaCache
		nodeDef := `{"type":"record","name":"Node","fields":[
			{"name":"t","type":{"type":"long","logicalType":"timestamp-millis"}}]}`
		if _, err := cache.Parse(nodeDef); err != nil { // cache Node clean
			t.Fatalf("cache Node clean: %v", err)
		}
		outer := `{"type":"record","name":"Outer","fields":[{"name":"n","type":"Node"}]}`
		if _, err := cache.Parse(outer, avro.WithCustomType(customMS())); err == nil {
			t.Fatal("expected rejection: a cross-parse REFERENCE to a clean cached type with a matching custom must still reject (stale-node hazard)")
		}
	})
}

// Parsing a fixed schema whose size is large must not allocate proportional to
// that size. A fixed size is schema-controlled and only validated non-negative,
// matching fastavro/avro-rs. When a CustomType matches a fixed logical node,
// parse asks convertsLogical, which must not make a buffer of the fixed's size.
// Here we pin the end-to-end parse path.
// TestMatrix_JSONDecodeAppliesLogicalMatchesDecode pins the probe-level answer.
func TestRegression_FixedLogicalProbeSizeBounded(t *testing.T) {
	ct := avro.CustomType{AvroType: "fixed", LogicalType: "duration"}
	const schema = `{"type":"fixed","size":9223372036854775807,"logicalType":"duration","name":"f"}`

	// The goroutine is the panic harness: a make([]byte, 2^63-1) is a fatal
	// runtime error the test must attribute, not an error return.
	done := make(chan struct{})
	var panicVal any
	go func() {
		defer func() { panicVal = recover(); close(done) }()
		_, _ = avro.Parse(schema, avro.WithCustomType(ct))
	}()
	<-done
	if panicVal != nil {
		t.Fatalf("Parse panicked on a large fixed size (parse-time make([]byte, size) DoS): %v", panicVal)
	}

	// Answer-preservation at the in-range sizes: a no-callback CustomType on a
	// uuid fixed (size 16) suppresses the logical. DecodeJSON into any then
	// yields the raw 16 bytes (matching binary), not an enriched [16]byte. If
	// the probe cap broke the size-16/12 cases, suppression would not install
	// and JSON would leak the enriched type.
	suppressed := avro.MustParse(`{"type":"fixed","size":16,"logicalType":"uuid","name":"u"}`, avro.WithCustomType(avro.CustomType{AvroType: "fixed", LogicalType: "uuid"}))
	in := []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	jb := avrotest.MustAppendEncodeJSON(t, suppressed, nil, in)
	var got any
	avrotest.MustDecodeJSON(t, suppressed, jb, &got)
	if _, ok := got.([]byte); !ok {
		t.Fatalf("uuid suppression broken by probe cap: DecodeJSON into any returned %T, want []byte (raw)", got)
	}
}

// A schema written in the flat (goavro-style) field format parses by design.
// The wire parser lifts the defining keys into a nested type definition named
// after the field. Root() must describe that same post-lift schema. That means
// the type node carrying the name and defining content, not an empty shell with
// the keys stranded in Field.Props. Root().Schema() must rebuild it canonically
// identically. The metadata walker shares the parser's lift predicate and key
// routing, so we pin here that the two sides describe one schema.
func TestMatrix_FlatFieldRootSchemaRoundTrip(t *testing.T) {
	for _, tt := range []struct {
		name, schema string
		check        func(t *testing.T, f avro.SchemaField)
	}{
		{
			"enum",
			`{"type":"record","name":"R","fields":[{"name":"E","type":"enum","symbols":["A","B"]}]}`,
			func(t *testing.T, f avro.SchemaField) {
				if f.Type.Name != "E" || len(f.Type.Symbols) != 2 {
					t.Errorf("lifted enum: Name=%q Symbols=%v, want E / [A B]", f.Type.Name, f.Type.Symbols)
				}
			},
		},
		{
			"fixed",
			`{"type":"record","name":"R","fields":[{"name":"F","type":"fixed","size":4}]}`,
			func(t *testing.T, f avro.SchemaField) {
				if f.Type.Name != "F" || f.Type.Size != 4 {
					t.Errorf("lifted fixed: Name=%q Size=%d, want F / 4", f.Type.Name, f.Type.Size)
				}
			},
		},
		{
			"array",
			`{"type":"record","name":"R","fields":[{"name":"A","type":"array","items":"int"}]}`,
			func(t *testing.T, f avro.SchemaField) {
				if f.Type.Items == nil || f.Type.Items.Type != "int" {
					t.Errorf("lifted array: Items=%v, want int items", f.Type.Items)
				}
			},
		},
		{
			"map",
			`{"type":"record","name":"R","fields":[{"name":"M","type":"map","values":"long"}]}`,
			func(t *testing.T, f avro.SchemaField) {
				if f.Type.Values == nil || f.Type.Values.Type != "long" {
					t.Errorf("lifted map: Values=%v, want long values", f.Type.Values)
				}
			},
		},
		{
			"record",
			`{"type":"record","name":"R","fields":[{"name":"Sub","type":"record","fields":[{"name":"x","type":"int"}]}]}`,
			func(t *testing.T, f avro.SchemaField) {
				if f.Type.Name != "Sub" || len(f.Type.Fields) != 1 {
					t.Errorf("lifted record: Name=%q Fields=%v, want Sub with 1 field", f.Type.Name, f.Type.Fields)
				}
			},
		},
		{
			"error",
			`{"type":"record","name":"R","fields":[{"name":"Sub","type":"error","fields":[{"name":"x","type":"int"}]}]}`,
			func(t *testing.T, f avro.SchemaField) {
				if f.Type.Type != "error" || f.Type.Name != "Sub" || len(f.Type.Fields) != 1 {
					t.Errorf("lifted error: Type=%q Name=%q Fields=%v, want error/Sub with 1 field", f.Type.Type, f.Type.Name, f.Type.Fields)
				}
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := avrotest.MustParse(t, tt.schema)
			root := s.Root()
			if len(root.Fields) != 1 {
				t.Fatalf("Root fields: %d, want 1", len(root.Fields))
			}
			tt.check(t, root.Fields[0])
			rebuilt := avrotest.MustNodeSchema(t, root)
			if got, want := string(rebuilt.Canonical()), string(s.Canonical()); got != want {
				t.Fatalf("canonical mismatch:\n got %s\nwant %s", got, want)
			}
		})
	}
}

// A sibling field referencing a flat-defined fixed by name must surface its
// default as []byte, per the SchemaField.Default contract ("bytes and fixed
// schemas give []byte"). The lifted fixed carries the field's name, so it is
// registered in the metadata name table. The name-referencing sibling's default
// then coerces exactly as it would against a nested-form definition.
func TestRegression_FlatFixedNameRefDefaultCoerced(t *testing.T) {
	s := avrotest.MustParse(t, `{"type":"record","name":"R","fields":[
		{"name":"F","type":"fixed","size":4},
		{"name":"F2","type":"F","default":"abcd"}]}`)
	f2 := s.Root().Fields[1]
	b, ok := f2.Default.([]byte)
	if !ok {
		t.Fatalf("F2 default: got %T (%v), want []byte", f2.Default, f2.Default)
	}
	if string(b) != "abcd" {
		t.Fatalf("F2 default bytes: %q, want %q", b, "abcd")
	}
}

// ---------- lax_internal_reparse_test.go ----------

// Internal re-parses vs user lax names. SchemaCache.Parse re-parses the JSON
// it splices together. WithLaxNames(nil) does not subsume any user validator,
// being stricter for empty name components. That is the only class lax(nil)
// rejects that a user fn can accept. The original parse already validated those
// names, so the re-parse uses internalReparseNames.

// ctLong is a decode-side domain type so the custom wiring in these tests
// is observable, not just registered.
type ctLong struct{ V int64 }

func ctLongDecodeOnly() avro.CustomType {
	return avro.CustomType{
		AvroType: "long",
		Decode: func(v any, _ *avro.SchemaNode) (any, error) {
			n, ok := v.(int64)
			if !ok {
				return nil, fmt.Errorf("ctLong decode: got %T", v)
			}
			return ctLong{n}, nil
		},
	}
}

// Siblings of the canonical empty-name emission fix, in the metadata rebuild.
// toJSONWalk guards its name-key, namespace, cycle-reference and dedup arms
// with Name != "", and three more helpers share that idiom. All conflate
// "structurally unnamed node" with "named kind whose short name is empty".
// Reachable damage is threefold. The "ok." class rebuilds to the wrong schema
// silently. Recursive and diamond shapes hard-fail the rebuilt re-parse. A
// named child inside an empty-named parent loses its inherited scope. The named
// kind, or a non-empty fullname where a reference must exist, is the
// distinction.
func TestMatrix_SchemaNodeRebuildEmptyNames(t *testing.T) {
	acceptAll := func(string) error { return nil }
	for _, c := range []struct{ desc, js string }{
		{"bare", `{"type":"record","name":"","fields":[{"name":"f","type":"long"}]}`},
		{"ok", `{"type":"record","name":"","namespace":"ok","fields":[{"name":"f","type":"long"}]}`},
		{"ab", `{"type":"record","name":"R","namespace":"a..b","fields":[{"name":"f","type":"long"}]}`},
		{"recursive-ok", `{"type":"record","name":"","namespace":"ok","fields":[{"name":"f","type":"long"},{"name":"next","type":["null","ok."]}]}`},
		{"diamond-ok", `{"type":"record","name":"Top","fields":[{"name":"a","type":{"type":"record","name":"","namespace":"ok","fields":[{"name":"f","type":"long"}]}},{"name":"b","type":"ok."}]}`},
		{"nested-child-in-ok", `{"type":"record","name":"","namespace":"ok","fields":[{"name":"c","type":{"type":"record","name":"Child","fields":[{"name":"f","type":"long"}]}}]}`},
	} {
		t.Run(c.desc, func(t *testing.T) {
			s, err := avro.Parse(c.js, avro.WithLaxNames(acceptAll))
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			root := s.Root()
			re, err := root.Schema(avro.WithLaxNames(acceptAll))
			if err != nil {
				t.Fatalf("Root().Schema() rebuild: %v", err)
			}
			if !bytes.Equal(re.Canonical(), s.Canonical()) {
				t.Errorf("rebuilt schema diverges:\n orig %s\n rebuilt %s", s.Canonical(), re.Canonical())
			}
		})
	}
}

// AUDIT_PATTERNS.md B7 second instance, the stale-splice arm. A keyless
// definition registers the parser fullname "x." and builds its children under
// x, so the nested Inner is x.Inner. Gating both the def visit and the child
// namespace scope on a string "name" key being present misfiles parse-1's
// nested definition under the enclosing-scoped "Inner". A later parse
// referencing the short name *before* locally defining a different Inner binds
// to the local one. The splice walker then finds the misfiled stale def and
// rewrites that definition to a reference, shipping metadata describing a field
// the wire rejects.
func TestRegression_CacheKeylessDefStaleSplice(t *testing.T) {
	acceptAll := func(string) error { return nil }
	var c avro.SchemaCache
	if _, err := c.Parse(`{"type":"record","namespace":"x","fields":[{"name":"i","type":{"type":"record","name":"Inner","fields":[{"name":"w","type":"long"}]}}]}`, avro.WithLaxNames(acceptAll)); err != nil {
		t.Fatalf("parse-1 (keyless define): %v", err)
	}
	src := `{"type":"record","name":"Outer2","fields":[{"name":"a","type":"Inner"},{"name":"b","type":{"type":"record","name":"Inner","fields":[{"name":"z","type":"string"}]}}]}`
	writer, err := c.Parse(src)
	if err != nil {
		t.Fatalf("parse-2 (reference-then-define): %v", err)
	}
	// The text is self-contained (the reference forward-binds the local
	// definition), so the cache-less parse of the same bytes is the twin.
	twin, err := avro.Parse(src)
	if err != nil {
		t.Fatalf("twin parse: %v", err)
	}
	if !bytes.Equal(writer.Canonical(), twin.Canonical()) {
		t.Errorf("canonical diverges from directly-parsed twin:\n got: %s\nwant: %s", writer.Canonical(), twin.Canonical())
	}
	if fp, fpTwin := writer.Fingerprint(avro.NewRabin()), twin.Fingerprint(avro.NewRabin()); !bytes.Equal(fp, fpTwin) {
		t.Errorf("rabin fingerprint diverges from directly-parsed twin: %x vs %x", fp, fpTwin)
	}
	re, err := avro.Parse(writer.String())
	if err != nil {
		t.Fatalf("String() must re-parse standalone: %v\nString(): %s", err, writer.String())
	}
	if !bytes.Equal(re.Canonical(), twin.Canonical()) {
		t.Errorf("String() re-parse describes a different schema than the wire codec:\n re: %s\nwant: %s", re.Canonical(), twin.Canonical())
	}
	// Root(): field a is the bare forward reference, field b the local
	// definition carrying the string field z (the schema the wire
	// implements). A stale splice inverts this, giving field a the
	// inherited Inner{w:long} definition and rewriting field b to a
	// reference.
	root := writer.Root()
	if got := root.Fields[0].Type.Type; got != "Inner" {
		t.Errorf("Root() field a: got type %q, want the bare reference %q", got, "Inner")
	}
	fb := root.Fields[1].Type
	if fb.Type != "record" || len(fb.Fields) != 1 || fb.Fields[0].Name != "z" || fb.Fields[0].Type.Type != "string" {
		t.Errorf("Root() field b: got %s %v, want the local record definition with the single string field z", fb.Type, fb.Fields)
	}
	// Wire controls: the codec implements the local Inner{z:string} at both
	// fields and rejects the stale inherited shape.
	in := map[string]any{"a": map[string]any{"z": "p"}, "b": map[string]any{"z": "q"}}
	wire := assertTwinWire(t, writer, twin, in)
	var out map[string]any
	avrotest.MustDecode(t, writer, wire, &out)
	if !reflect.DeepEqual(out, in) {
		t.Errorf("decode round-trip: got %#v, want %#v", out, in)
	}
	if _, err := writer.Encode(map[string]any{"a": map[string]any{"w": int64(7)}, "b": map[string]any{"w": int64(8)}}); err == nil {
		t.Error("wire unexpectedly accepts the stale inherited Inner{w:long} shape")
	}
}

// AUDIT_PATTERNS.md B7 third instance, arm one: parser self-consistency for
// leading-dot names. One leading dot and no other is the explicit
// null-namespace escape. qualifyAliases already applies that rule to aliases,
// and Java's Name constructor applies it to every name. So {"name":".x"} builds
// as "x" in the null namespace, lax-only. Registering the name verbatim,
// prefixing child registration with parentName[:dot+1] while reference
// resolution gives ".x" the null namespace, makes the parser disagree with
// itself. A bare sibling reference inside ".x" then fails to parse.
func TestRegression_LeadingDotSiblingRefResolves(t *testing.T) {
	acceptAll := func(string) error { return nil }
	src := `{"type":"record","name":".x","fields":[{"name":"k","type":{"type":"record","name":"Inner","fields":[{"name":"f","type":"long"}]}},{"name":"r","type":"Inner"}]}`
	writer, err := avro.Parse(src, avro.WithLaxNames(acceptAll))
	if err != nil {
		t.Fatalf("bare sibling reference inside a leading-dot name must parse: %v", err)
	}
	// The ".x" spelling and the plain "x" spelling are the same type.
	twin, err := avro.Parse(`{"type":"record","name":"x","fields":[{"name":"k","type":{"type":"record","name":"Inner","fields":[{"name":"f","type":"long"}]}},{"name":"r","type":"Inner"}]}`)
	if err != nil {
		t.Fatalf("twin parse: %v", err)
	}
	if !bytes.Equal(writer.Canonical(), twin.Canonical()) {
		t.Errorf("canonical diverges from the plain-spelled twin:\n got: %s\nwant: %s", writer.Canonical(), twin.Canonical())
	}
	if fp, fpTwin := writer.Fingerprint(avro.NewRabin()), twin.Fingerprint(avro.NewRabin()); !bytes.Equal(fp, fpTwin) {
		t.Errorf("rabin fingerprint diverges from the plain-spelled twin: %x vs %x", fp, fpTwin)
	}
	in := map[string]any{"k": map[string]any{"f": int64(7)}, "r": map[string]any{"f": int64(8)}}
	wire, err := writer.Encode(in)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	wireTwin, err := twin.Encode(in)
	if err != nil {
		t.Fatalf("twin encode: %v", err)
	}
	if !bytes.Equal(wire, wireTwin) {
		t.Errorf("wire bytes diverge from the plain-spelled twin: %x vs %x", wire, wireTwin)
	}
}

// AUDIT_PATTERNS.md B7 third instance, arm three: the executed stale-splice
// divergence. Registering {"name":".x"} as ".x" in the parser but "x" in the
// def table lets a later parse reference-then-locally-define the bare "x". The
// reference forward-binds to the local x{z:string}, and the stale misfiled def
// then splices in: canonical describes x{w:long} while the wire accepts
// {z:string}. Since ".x" *is* the fullname "x", the local re-definition is a
// duplicate and we reject the parse.
func TestRegression_LeadingDotStaleSpliceHealed(t *testing.T) {
	acceptAll := func(string) error { return nil }
	var c avro.SchemaCache
	if _, err := c.Parse(`{"type":"record","name":".x","fields":[{"name":"w","type":"long"}]}`, avro.WithLaxNames(acceptAll)); err != nil {
		t.Fatalf("parse-1 (leading-dot define): %v", err)
	}
	_, err := c.Parse(`{"type":"record","name":"Outer2","fields":[{"name":"a","type":"x"},{"name":"b","type":{"type":"record","name":"x","fields":[{"name":"z","type":"string"}]}}]}`)
	if err == nil {
		t.Fatal("local re-definition of the cache-inherited fullname x unexpectedly parsed")
	}
	if !strings.Contains(err.Error(), `duplicate named type "x"`) {
		t.Errorf("rejection shape changed: %v", err)
	}
}

// ---------- lax_internal_reparse_matrix_test.go ----------

// Class matrix for the internal re-parse surfaces against the full name class
// the original parse can accept:
//
//	{site: resolve-view, cache-splice}
//	  x {name class: strict, lax-nonempty, empty-component ns, empty-string name}
//	  x {custom: none, decode-only, encode+decode}
//	  x {reference: direct (recursive self-ref), transitive (diamond)}
//	plus a cache cell whose outer parse carries the user lax fn, and pinned
//	verdicts for the structurally-unreferenceable bare "" name.
//
// Every cell is parity with the original parse. Whatever the public parse
// accepted must survive Resolve, the String()/Canonical() re-parse, and
// resolved DecodeJSON, with wire bytes and fingerprints equal to the twin's.
// The reader always differs from the writer, so Resolve's canonical fast path
// cannot mask the writer-view construction.

func ctLongEncDec() avro.CustomType {
	return avro.CustomType{
		AvroType: "long",
		GoType:   reflect.TypeFor[ctLong](),
		Encode: func(v any, _ *avro.SchemaNode) (any, error) {
			c, ok := v.(ctLong)
			if !ok {
				return nil, fmt.Errorf("ctLong encode: got %T", v)
			}
			return c.V, nil
		},
		Decode: func(v any, _ *avro.SchemaNode) (any, error) {
			n, ok := v.(int64)
			if !ok {
				return nil, fmt.Errorf("ctLong decode: got %T", v)
			}
			return ctLong{n}, nil
		},
	}
}

type reparseNameClass struct {
	key  string
	ns   string // namespace of the lax-named type
	name string // short name of the lax-named type ("" = empty short name)
	full string // expected verbatim fullname in canonical/spliced forms
	opt  avro.SchemaOpt
}

type reparseCustomMode struct {
	key  string
	opts []avro.SchemaOpt
	wrap bool // decoded longs surface as ctLong
}

func TestMatrix_InternalReparseLaxNames(t *testing.T) {
	acceptAll := func(string) error { return nil }
	classes := []reparseNameClass{
		{"strict", "com.example", "N", "com.example.N", nil},
		{"laxnonempty", "a-b", "N", "a-b.N", avro.WithLaxNames(nil)},
		{"emptycomponent", "a..b", "N", "a..b.N", avro.WithLaxNames(acceptAll)},
		{"emptyname", "ok", "", "ok.", avro.WithLaxNames(acceptAll)},
	}
	customs := []reparseCustomMode{
		{"none", nil, false},
		{"decodeonly", []avro.SchemaOpt{ctLongDecodeOnly()}, true},
		{"encdec", []avro.SchemaOpt{ctLongEncDec()}, true},
	}
	withCustom := func(nc reparseNameClass, cm reparseCustomMode) []avro.SchemaOpt {
		return append(nameOnlyOpts(nc), cm.opts...)
	}
	L := func(wrap bool, v int64) any {
		if wrap {
			return ctLong{v}
		}
		return v
	}

	// Site: resolve-view. The lax-named type is the writer root with a
	// recursive self-reference (direct) or a nested definition whose name is
	// referenced a second time (transitive; diamond).
	for _, nc := range classes {
		for _, cm := range customs {
			var writerJSON, readerJSON string
			var in, inCt, want map[string]any
			innerDef := fmt.Sprintf(`{"type":"record","name":%q,"namespace":%q,"fields":[{"name":"f","type":"long"}]}`, nc.name, nc.ns)

			t.Run("resolve/"+nc.key+"/direct/"+cm.key, func(t *testing.T) {
				writerJSON = fmt.Sprintf(`{"type":"record","name":%q,"namespace":%q,"fields":[{"name":"f","type":"long"},{"name":"next","type":["null",%q]}]}`, nc.name, nc.ns, nc.full)
				readerJSON = fmt.Sprintf(`{"type":"record","name":%q,"namespace":%q,"fields":[{"name":"f","type":"long"},{"name":"next","type":["null",%q]},{"name":"added","type":"string","default":"x"}]}`, nc.name, nc.ns, nc.full)
				in = map[string]any{"f": int64(7), "next": map[string]any{"f": int64(8), "next": nil}}
				if cm.key == "encdec" {
					inCt = map[string]any{"f": ctLong{7}, "next": map[string]any{"f": ctLong{8}, "next": nil}}
				}
				want = map[string]any{"f": L(cm.wrap, 7), "next": map[string]any{"f": L(cm.wrap, 8), "next": nil, "added": "x"}, "added": "x"}

				writer, err := avro.Parse(writerJSON, withCustom(nc, cm)...)
				if err != nil {
					t.Fatalf("writer parse: %v", err)
				}
				twin, err := avro.Parse(writerJSON, nameOnlyOpts(nc)...)
				if err != nil {
					t.Fatalf("twin parse: %v", err)
				}
				reader, err := avro.Parse(readerJSON, withCustom(nc, cm)...)
				if err != nil {
					t.Fatalf("reader parse: %v", err)
				}
				battery(t, nc, writer, twin, reader, in, inCt, want)
			})

			t.Run("resolve/"+nc.key+"/transitive/"+cm.key, func(t *testing.T) {
				writerJSON = fmt.Sprintf(`{"type":"record","name":"Top","namespace":"root.ns","fields":[{"name":"a","type":%s},{"name":"b","type":%q}]}`, innerDef, nc.full)
				readerJSON = fmt.Sprintf(`{"type":"record","name":"Top","namespace":"root.ns","fields":[{"name":"a","type":%s},{"name":"b","type":%q},{"name":"added","type":"string","default":"x"}]}`, innerDef, nc.full)
				in = map[string]any{"a": map[string]any{"f": int64(7)}, "b": map[string]any{"f": int64(8)}}
				if cm.key == "encdec" {
					inCt = map[string]any{"a": map[string]any{"f": ctLong{7}}, "b": map[string]any{"f": ctLong{8}}}
				}
				want = map[string]any{"a": map[string]any{"f": L(cm.wrap, 7)}, "b": map[string]any{"f": L(cm.wrap, 8)}, "added": "x"}

				writer, err := avro.Parse(writerJSON, withCustom(nc, cm)...)
				if err != nil {
					t.Fatalf("writer parse: %v", err)
				}
				twin, err := avro.Parse(writerJSON, nameOnlyOpts(nc)...)
				if err != nil {
					t.Fatalf("twin parse: %v", err)
				}
				reader, err := avro.Parse(readerJSON, withCustom(nc, cm)...)
				if err != nil {
					t.Fatalf("reader parse: %v", err)
				}
				battery(t, nc, writer, twin, reader, in, inCt, want)
			})
		}
	}

	// Site: cache-splice. The lax-named type is defined in an earlier cache parse
	// and reaches the final parse's metadata only through the splice. The final
	// parse passes no name option, transitive reachability being the point.
	// Custom cells carry the custom on every parse in the chain, the cross-parse
	// custom-boundary guard requiring cache and referencing parse to agree. The
	// cache-parsed writer then feeds Resolve, composing both re-parse sites.
	for _, nc := range classes {
		for _, cm := range customs {
			innerDef := fmt.Sprintf(`{"type":"record","name":%q,"namespace":%q,"fields":[{"name":"f","type":"long"}]}`, nc.name, nc.ns)

			t.Run("cache/"+nc.key+"/direct/"+cm.key, func(t *testing.T) {
				var c avro.SchemaCache
				if _, err := c.Parse(innerDef, withCustom(nc, cm)...); err != nil {
					t.Fatalf("cache define: %v", err)
				}
				writer, err := c.Parse(fmt.Sprintf(`{"type":"record","name":"Outer","fields":[{"name":"i","type":%q}]}`, nc.full), cm.opts...)
				if err != nil {
					t.Fatalf("cache reference parse: %v", err)
				}
				twinJSON := fmt.Sprintf(`{"type":"record","name":"Outer","fields":[{"name":"i","type":%s}]}`, innerDef)
				twin, err := avro.Parse(twinJSON, nameOnlyOpts(nc)...)
				if err != nil {
					t.Fatalf("twin parse: %v", err)
				}
				readerJSON := fmt.Sprintf(`{"type":"record","name":"Outer","fields":[{"name":"i","type":%s},{"name":"added","type":"string","default":"x"}]}`, innerDef)
				reader, err := avro.Parse(readerJSON, withCustom(nc, cm)...)
				if err != nil {
					t.Fatalf("reader parse: %v", err)
				}
				in := map[string]any{"i": map[string]any{"f": int64(7)}}
				var inCt map[string]any
				if cm.key == "encdec" {
					inCt = map[string]any{"i": map[string]any{"f": ctLong{7}}}
				}
				want := map[string]any{"i": map[string]any{"f": L(cm.wrap, 7)}, "added": "x"}
				battery(t, nc, writer, twin, reader, in, inCt, want)
			})

			t.Run("cache/"+nc.key+"/transitive/"+cm.key, func(t *testing.T) {
				var c avro.SchemaCache
				if _, err := c.Parse(innerDef, withCustom(nc, cm)...); err != nil {
					t.Fatalf("cache define: %v", err)
				}
				// Two wrappers referencing the same inner type. The final
				// splice inlines both wrapper definitions, and the second
				// arrival of the inner definition must dedupe to a reference
				// (the diamond).
				for _, w := range []string{"WrapA", "WrapB"} {
					if _, err := c.Parse(fmt.Sprintf(`{"type":"record","name":%q,"namespace":"mid","fields":[{"name":"i","type":%q}]}`, w, nc.full), cm.opts...); err != nil {
						t.Fatalf("cache wrapper %s parse: %v", w, err)
					}
				}
				writer, err := c.Parse(`{"type":"record","name":"Outer","fields":[{"name":"x","type":"mid.WrapA"},{"name":"y","type":"mid.WrapB"}]}`, cm.opts...)
				if err != nil {
					t.Fatalf("cache transitive reference parse: %v", err)
				}
				twinJSON := fmt.Sprintf(`{"type":"record","name":"Outer","fields":[{"name":"x","type":{"type":"record","name":"WrapA","namespace":"mid","fields":[{"name":"i","type":%s}]}},{"name":"y","type":{"type":"record","name":"WrapB","namespace":"mid","fields":[{"name":"i","type":%q}]}}]}`, innerDef, nc.full)
				twin, err := avro.Parse(twinJSON, nameOnlyOpts(nc)...)
				if err != nil {
					t.Fatalf("twin parse: %v", err)
				}
				readerJSON := fmt.Sprintf(`{"type":"record","name":"Outer","fields":[{"name":"x","type":{"type":"record","name":"WrapA","namespace":"mid","fields":[{"name":"i","type":%s}]}},{"name":"y","type":{"type":"record","name":"WrapB","namespace":"mid","fields":[{"name":"i","type":%q}]}},{"name":"added","type":"string","default":"x"}]}`, innerDef, nc.full)
				reader, err := avro.Parse(readerJSON, withCustom(nc, cm)...)
				if err != nil {
					t.Fatalf("reader parse: %v", err)
				}
				in := map[string]any{"x": map[string]any{"i": map[string]any{"f": int64(7)}}, "y": map[string]any{"i": map[string]any{"f": int64(8)}}}
				var inCt map[string]any
				if cm.key == "encdec" {
					inCt = map[string]any{"x": map[string]any{"i": map[string]any{"f": ctLong{7}}}, "y": map[string]any{"i": map[string]any{"f": ctLong{8}}}}
				}
				want := map[string]any{"x": map[string]any{"i": map[string]any{"f": L(cm.wrap, 7)}}, "y": map[string]any{"i": map[string]any{"f": L(cm.wrap, 8)}}, "added": "x"}
				battery(t, nc, writer, twin, reader, in, inCt, want)
			})
		}
	}

	// Extra cell: the outer cache parse itself carries the user lax fn. The
	// splice rebuild's first attempt (this call's own opts) then succeeds and
	// the internal retry never fires. This guards the opts passthrough.
	t.Run("cache/emptycomponent/direct/none/outer-lax", func(t *testing.T) {
		nc := classes[2] // emptycomponent
		innerDef := fmt.Sprintf(`{"type":"record","name":%q,"namespace":%q,"fields":[{"name":"f","type":"long"}]}`, nc.name, nc.ns)
		var c avro.SchemaCache
		if _, err := c.Parse(innerDef, nc.opt); err != nil {
			t.Fatalf("cache define: %v", err)
		}
		writer, err := c.Parse(fmt.Sprintf(`{"type":"record","name":"Outer","fields":[{"name":"i","type":%q}]}`, nc.full), nc.opt)
		if err != nil {
			t.Fatalf("cache reference parse (outer lax): %v", err)
		}
		twin, err := avro.Parse(fmt.Sprintf(`{"type":"record","name":"Outer","fields":[{"name":"i","type":%s}]}`, innerDef), nc.opt)
		if err != nil {
			t.Fatalf("twin parse: %v", err)
		}
		reader, err := avro.Parse(fmt.Sprintf(`{"type":"record","name":"Outer","fields":[{"name":"i","type":%s},{"name":"added","type":"string","default":"x"}]}`, innerDef), nc.opt)
		if err != nil {
			t.Fatalf("reader parse: %v", err)
		}
		in := map[string]any{"i": map[string]any{"f": int64(7)}}
		want := map[string]any{"i": map[string]any{"f": int64(7)}, "added": "x"}
		battery(t, nc, writer, twin, reader, in, nil, want)
	})
}

// Reader-side cells for the overlay-completion fix. A cache-parsed reader whose
// custom matches only SchemaCache-inherited subtrees must apply the custom on
// resolved decode exactly as on direct decode. Every cell asserts resolved ==
// direct on value and type against an explicit want. It also asserts resolved
// DecodeJSON agreement, and that the no-custom twin's wire is unchanged by the
// registration. The evolution axis lives inside the inherited subtree and picks
// the three resolve-time re-application families: added-field, promotion,
// reorder.
func TestMatrix_CacheReaderInheritedCustomResolve(t *testing.T) {
	type evo struct {
		key         string
		writerInner string // writer Inner fields (pre-evolution)
		readerInner string // reader Inner fields (post-evolution)
		writerVal   map[string]any
		nativeVal   map[string]any // reader-shaped, native values
		ctVal       map[string]any // reader-shaped, domain-typed values
		wantInner   map[string]any
	}
	evos := []evo{
		{
			key:         "addedfield",
			writerInner: `[{"name":"f","type":"long"}]`,
			readerInner: `[{"name":"f","type":"long"},{"name":"g","type":"long","default":9}]`,
			writerVal:   map[string]any{"f": int64(7)},
			nativeVal:   map[string]any{"f": int64(7), "g": int64(9)},
			ctVal:       map[string]any{"f": ctLong{7}, "g": ctLong{9}},
			wantInner:   map[string]any{"f": ctLong{7}, "g": ctLong{9}},
		},
		{
			key:         "promotion",
			writerInner: `[{"name":"f","type":"int"}]`,
			readerInner: `[{"name":"f","type":"long"}]`,
			writerVal:   map[string]any{"f": int32(7)},
			nativeVal:   map[string]any{"f": int64(7)},
			ctVal:       map[string]any{"f": ctLong{7}},
			wantInner:   map[string]any{"f": ctLong{7}},
		},
		{
			key:         "reorder",
			writerInner: `[{"name":"f","type":"long"},{"name":"g","type":"string"}]`,
			readerInner: `[{"name":"g","type":"string"},{"name":"f","type":"long"}]`,
			writerVal:   map[string]any{"f": int64(7), "g": "z"},
			nativeVal:   map[string]any{"f": int64(7), "g": "z"},
			ctVal:       map[string]any{"f": ctLong{7}, "g": "z"},
			wantInner:   map[string]any{"f": ctLong{7}, "g": "z"},
		},
	}
	customs := []struct {
		key string
		ct  avro.CustomType
	}{
		{"decodeonly", ctLongDecodeOnly()},
		{"encdec", ctLongEncDec()},
	}

	for _, e := range evos {
		for _, cm := range customs {
			readerInnerDef := `{"type":"record","name":"Inner","fields":` + e.readerInner + `}`
			writerInnerDef := `{"type":"record","name":"Inner","fields":` + e.writerInner + `}`

			runCell := func(t *testing.T, reader, twin, writer *avro.Schema, wrap func(map[string]any) map[string]any) {
				t.Helper()
				want := wrap(e.wantInner)
				resolved, err := avro.Resolve(writer, reader)
				if err != nil {
					t.Fatalf("Resolve: %v", err)
				}
				// Direct decode, the parity target.
				directWire, err := reader.Encode(wrap(e.nativeVal))
				if err != nil {
					t.Fatalf("direct encode: %v", err)
				}
				var direct map[string]any
				if _, err := reader.Decode(directWire, &direct); err != nil {
					t.Fatalf("direct decode: %v", err)
				}
				if !reflect.DeepEqual(direct, want) {
					t.Fatalf("direct decode: got %#v, want %#v", direct, want)
				}
				// Resolved decode must match it, value and type.
				wire, err := writer.Encode(wrap(e.writerVal))
				if err != nil {
					t.Fatalf("writer encode: %v", err)
				}
				var viaBinary map[string]any
				if _, err := resolved.Decode(wire, &viaBinary); err != nil {
					t.Fatalf("resolved decode: %v", err)
				}
				if !reflect.DeepEqual(viaBinary, want) {
					t.Errorf("resolved binary decode: got %#v, want %#v", viaBinary, want)
				}
				wjson, err := writer.EncodeJSON(wrap(e.writerVal))
				if err != nil {
					t.Fatalf("writer EncodeJSON: %v", err)
				}
				var viaJSON map[string]any
				if err := resolved.DecodeJSON(wjson, &viaJSON); err != nil {
					t.Fatalf("resolved DecodeJSON: %v", err)
				}
				if !reflect.DeepEqual(viaJSON, want) {
					t.Errorf("resolved DecodeJSON: got %#v, want %#v", viaJSON, want)
				}
				// The custom never changes the wire: reader bytes equal the
				// no-custom twin's, from native input and (encode+decode
				// cells) from domain-typed input.
				twinWire, err := twin.Encode(wrap(e.nativeVal))
				if err != nil {
					t.Fatalf("twin encode: %v", err)
				}
				if !bytes.Equal(directWire, twinWire) {
					t.Errorf("reader wire bytes diverge from no-custom twin: %x vs %x", directWire, twinWire)
				}
				if cm.key == "encdec" {
					ctWire, err := reader.Encode(wrap(e.ctVal))
					if err != nil {
						t.Fatalf("domain-typed encode: %v", err)
					}
					if !bytes.Equal(ctWire, twinWire) {
						t.Errorf("domain-typed wire bytes diverge from no-custom twin: %x vs %x", ctWire, twinWire)
					}
				}
			}

			t.Run("reader/"+e.key+"/direct/"+cm.key, func(t *testing.T) {
				var c avro.SchemaCache
				if _, err := c.Parse(readerInnerDef, cm.ct); err != nil {
					t.Fatalf("cache define: %v", err)
				}
				reader, err := c.Parse(`{"type":"record","name":"Outer","fields":[{"name":"i","type":"Inner"}]}`, cm.ct)
				if err != nil {
					t.Fatalf("cache reader parse: %v", err)
				}
				twin, err := avro.Parse(`{"type":"record","name":"Outer","fields":[{"name":"i","type":` + readerInnerDef + `}]}`)
				if err != nil {
					t.Fatalf("twin parse: %v", err)
				}
				writer, err := avro.Parse(`{"type":"record","name":"Outer","fields":[{"name":"i","type":` + writerInnerDef + `}]}`)
				if err != nil {
					t.Fatalf("writer parse: %v", err)
				}
				runCell(t, reader, twin, writer, func(inner map[string]any) map[string]any {
					return map[string]any{"i": inner}
				})
			})

			t.Run("reader/"+e.key+"/transitive/"+cm.key, func(t *testing.T) {
				var c avro.SchemaCache
				if _, err := c.Parse(readerInnerDef, cm.ct); err != nil {
					t.Fatalf("cache define: %v", err)
				}
				if _, err := c.Parse(`{"type":"record","name":"Wrapper","namespace":"mid","fields":[{"name":"i","type":"Inner"}]}`, cm.ct); err != nil {
					t.Fatalf("cache wrapper parse: %v", err)
				}
				reader, err := c.Parse(`{"type":"record","name":"Outer","fields":[{"name":"w","type":"mid.Wrapper"}]}`, cm.ct)
				if err != nil {
					t.Fatalf("cache reader parse: %v", err)
				}
				twin, err := avro.Parse(`{"type":"record","name":"Outer","fields":[{"name":"w","type":{"type":"record","name":"Wrapper","namespace":"mid","fields":[{"name":"i","type":` + readerInnerDef + `}]}}]}`)
				if err != nil {
					t.Fatalf("twin parse: %v", err)
				}
				writer, err := avro.Parse(`{"type":"record","name":"Outer","fields":[{"name":"w","type":{"type":"record","name":"Wrapper","namespace":"mid","fields":[{"name":"i","type":` + writerInnerDef + `}]}}]}`)
				if err != nil {
					t.Fatalf("writer parse: %v", err)
				}
				runCell(t, reader, twin, writer, func(inner map[string]any) map[string]any {
					return map[string]any{"w": map[string]any{"i": inner}}
				})
			})
		}
	}
}

// The bare empty name ("" with no namespace) is definable under a user
// accept-all validator but not referenceable. Its only spelling as a reference
// is the empty string, which the parser rejects structurally upstream of any
// name validator. We pin these verdicts as the original parse's behavior, so
// the reference cells of the empty-name class run on the namespaced form
// (fullname "ok.") in TestMatrix_InternalReparseLaxNames.
func TestMatrix_InternalReparseBareEmptyName(t *testing.T) {
	acceptAll := func(string) error { return nil }

	// Definition accepted; reference rejected, single parse.
	if _, err := avro.Parse(`{"type":"record","name":"","fields":[{"name":"f","type":"long"}]}`, avro.WithLaxNames(acceptAll)); err != nil {
		t.Fatalf("bare empty-name definition must parse under accept-all: %v", err)
	}
	dia := `{"type":"record","name":"Top","fields":[{"name":"a","type":{"type":"record","name":"","fields":[{"name":"f","type":"long"}]}},{"name":"b","type":""}]}`
	if _, err := avro.Parse(dia, avro.WithLaxNames(acceptAll)); err == nil {
		t.Error(`reference "" must be structurally rejected (in-schema)`)
	} else if !strings.Contains(err.Error(), "not a primitive") {
		t.Errorf("in-schema rejection changed shape: %v", err)
	}
	// An object with no type is no reference to the empty name either, before
	// or after the definition, with or without a namespace.
	const emptyDef = `{"type":"record","name":"","fields":[{"name":"f","type":"long"}]}`
	for _, ref := range []string{`{}`, `{"type":""}`, `{"type":"","doc":"d"}`} {
		for _, ns := range []string{``, `"namespace":"ns",`} {
			for _, fields := range []string{
				`{"name":"a","type":` + emptyDef + `},{"name":"b","type":` + ref + `}`,
				`{"name":"b","type":` + ref + `},{"name":"a","type":` + emptyDef + `}`,
			} {
				s := `{"type":"record","name":"Top",` + ns + `"fields":[` + fields + `]}`
				if _, err := avro.Parse(s, avro.WithLaxNames(acceptAll)); err == nil || !strings.Contains(err.Error(), `unknown type ""`) {
					t.Errorf("Parse(%s) = %v, want unknown type \"\"", s, err)
				}
			}
		}
	}
	// A node you build with no Type is no reference either: ExpandReferences
	// leaves the node as it is, and Schema refuses the tree.
	for _, ns := range []string{"", "ns"} {
		top := &avro.SchemaNode{Type: "record", Name: "Top", Namespace: ns, Fields: []avro.SchemaField{
			{Name: "a", Type: avro.SchemaNode{Type: "record", Namespace: ns, Fields: []avro.SchemaField{{Name: "f", Type: avro.SchemaNode{Type: "long"}}}}},
			{Name: "b", Type: avro.SchemaNode{}},
		}}
		if got := top.ExpandReferences().Fields[1].Type; got.Type != "" || got.Fields != nil {
			t.Errorf("namespace %q: ExpandReferences wrote %+v for a node with no Type", ns, got)
		}
		if _, err := top.Schema(avro.WithLaxNames(acceptAll)); err == nil {
			t.Errorf("namespace %q: Schema built a tree whose field b has no Type", ns)
		}
	}
	// Reference rejected, cache cross-parse.
	var c avro.SchemaCache
	if _, err := c.Parse(emptyDef, avro.WithLaxNames(acceptAll)); err != nil {
		t.Fatalf("cache bare empty-name definition: %v", err)
	}
	if _, err := c.Parse(`{"type":"record","name":"Outer","fields":[{"name":"i","type":{}}]}`); err == nil || !strings.Contains(err.Error(), `unknown type ""`) {
		t.Errorf("cache reference {} = %v, want unknown type \"\"", err)
	}
	if _, err := c.Parse(`{"type":"record","name":"Outer","fields":[{"name":"i","type":""}]}`); err == nil {
		t.Error(`reference "" must be structurally rejected (cache cross-parse)`)
	} else if !strings.Contains(err.Error(), "not a primitive") {
		t.Errorf("cache rejection changed shape: %v", err)
	}

	// A bare empty-name root still survives the resolve-view re-parse: the
	// writer's own text carries "name":"" and parses under the internal
	// accept-all validator.
	writer, err := avro.Parse(`{"type":"record","name":"","fields":[{"name":"f","type":"long"}]}`, avro.WithLaxNames(acceptAll), ctLongDecodeOnly())
	if err != nil {
		t.Fatalf("bare empty-name custom writer parse: %v", err)
	}
	reader, err := avro.Parse(`{"type":"record","name":"","fields":[{"name":"f","type":"long"},{"name":"added","type":"string","default":"x"}]}`, avro.WithLaxNames(acceptAll), ctLongDecodeOnly())
	if err != nil {
		t.Fatalf("bare empty-name reader parse: %v", err)
	}
	resolved, err := avro.Resolve(writer, reader)
	if err != nil {
		t.Fatalf("Resolve of bare empty-name custom writer: %v", err)
	}
	wire, err := writer.Encode(map[string]any{"f": int64(7)})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	want := map[string]any{"f": ctLong{7}, "added": "x"}
	var viaBinary map[string]any
	if _, err := resolved.Decode(wire, &viaBinary); err != nil {
		t.Fatalf("resolved binary decode: %v", err)
	}
	if !reflect.DeepEqual(viaBinary, want) {
		t.Errorf("resolved binary decode: got %#v, want %#v", viaBinary, want)
	}
	var viaJSON map[string]any
	if err := resolved.DecodeJSON([]byte(`{"f":7}`), &viaJSON); err != nil {
		t.Fatalf("resolved DecodeJSON: %v", err)
	}
	if !reflect.DeepEqual(viaJSON, want) {
		t.Errorf("resolved DecodeJSON: got %#v, want %#v", viaJSON, want)
	}
	// String() re-parses (the as-written text keeps "name":"").
	if _, err := avro.Parse(writer.String(), avro.WithLaxNames(acceptAll)); err != nil {
		t.Errorf("String() re-parse: %v\nString(): %s", err, writer.String())
	}

	// The bare empty-name root emits "name":"" in canonical
	// form, matching fastavro (1.12.2, executed), the only other
	// implementation known to parse the shape. Omitting the name emits a
	// spelling that fingerprints like nothing else. We pin canonical bytes and
	// the Rabin fingerprint against fastavro's executed values. The re-parse
	// holds either way, so the bytes are the discriminator.
	wantCanon := `{"name":"","type":"record","fields":[{"name":"f","type":"long"}]}`
	if canon := string(writer.Canonical()); canon != wantCanon {
		t.Errorf("bare empty-name canonical:\n got %s\nwant %s", canon, wantCanon)
	}
	if got, want := writer.Fingerprint(avro.NewRabin()), fastavroRabinBytes(t, "3d741707ff4bfa45"); !bytes.Equal(got, want) {
		t.Errorf("bare empty-name rabin: got %x, want %x (fastavro-executed)", got, want)
	}
	if _, err := avro.Parse(string(writer.Canonical()), avro.WithLaxNames(acceptAll)); err != nil {
		t.Errorf("bare empty-name canonical must re-parse under accept-all: %v", err)
	}
}

// Class matrix for keyless definitions in the SchemaCache def table: named-kind
// nodes with no "name" key at all, parseable only under a WithLaxNames fn
// accepting "". The parser registers a fullname for them regardless and scopes
// their children by it, so the def-collection and splice walkers must too.
//
//	{namespace attr: present "x", absent}
//	  x {parse-2 shape: cross-parse reference to the parser fullname,
//	     reference-then-local-define of the nested short name,
//	     local-define-then-reference}
//	plus keyless-def-visit, seen-parity, and same-string lax re-parse cells.
//
// Per cell the metadata forms describe the wire codec's schema, with
// twin-parity where a twin exists. The bare-namespace reference-then-define
// orders have no twin, the parser rejecting the parse, so they pin the
// rejection.
func TestMatrix_CacheKeylessDefCollection(t *testing.T) {
	acceptAll := func(string) error { return nil }
	lax := avro.WithLaxNames(acceptAll)

	const keylessNS = `{"type":"record","namespace":"x","fields":[{"name":"i","type":{"type":"record","name":"Inner","fields":[{"name":"w","type":"long"}]}}]}`
	const keylessBare = `{"type":"record","fields":[{"name":"i","type":{"type":"record","name":"Inner","fields":[{"name":"w","type":"long"}]}}]}`

	// Cross-parse reference to the nested definition's parser-scoped
	// fullname (define-then-reference across parses). With the namespace
	// attribute present the nested def is x.Inner; misfiled under "Inner"
	// the exact dotted lookup dangles.
	t.Run("ns/crossref-inner", func(t *testing.T) {
		var c avro.SchemaCache
		if _, err := c.Parse(keylessNS, lax); err != nil {
			t.Fatalf("keyless define: %v", err)
		}
		writer, err := c.Parse(`{"type":"record","name":"Outer2","fields":[{"name":"a","type":"x.Inner"}]}`)
		if err != nil {
			t.Fatalf("reference parse: %v", err)
		}
		nc := reparseNameClass{"keyless-ns", "x", "Inner", "x.Inner", nil}
		twinJSON := `{"type":"record","name":"Outer2","fields":[{"name":"a","type":{"type":"record","name":"Inner","namespace":"x","fields":[{"name":"w","type":"long"}]}}]}`
		in := map[string]any{"a": map[string]any{"w": int64(7)}}
		want := map[string]any{"a": map[string]any{"w": int64(7)}, "added": "x"}
		runReparseBattery(t, nc, writer, twinJSON, in, want)
	})

	// With the namespace attribute absent, the parser scopes the nested
	// def in the enclosing (null) namespace. This cell is the control for
	// the scope rule's other half. The spliced definition carries the
	// explicit-empty namespace escape and stays strict-parseable.
	t.Run("bare/crossref-inner", func(t *testing.T) {
		var c avro.SchemaCache
		if _, err := c.Parse(keylessBare, lax); err != nil {
			t.Fatalf("keyless define: %v", err)
		}
		writer, err := c.Parse(`{"type":"record","name":"Outer2","fields":[{"name":"a","type":"Inner"}]}`)
		if err != nil {
			t.Fatalf("reference parse: %v", err)
		}
		nc := reparseNameClass{"keyless-bare", "", "Inner", "Inner", nil}
		twinJSON := `{"type":"record","name":"Outer2","fields":[{"name":"a","type":{"type":"record","name":"Inner","namespace":"","fields":[{"name":"w","type":"long"}]}}]}`
		in := map[string]any{"a": map[string]any{"w": int64(7)}}
		want := map[string]any{"a": map[string]any{"w": int64(7)}, "added": "x"}
		runReparseBattery(t, nc, writer, twinJSON, in, want)
	})

	// Reference-then-define: parse-2 references the short name "Inner"
	// *before* locally defining a different Inner{z:string}. The parser
	// forward-binds the reference to the local definition (the cache's
	// named table holds only x-scoped keys). A splice walker that inlines
	// the misfiled stale Inner{w:long} instead, rewriting the local
	// definition to a reference, is the stale-splice divergence.
	t.Run("ns/refdefine", func(t *testing.T) {
		var c avro.SchemaCache
		if _, err := c.Parse(keylessNS, lax); err != nil {
			t.Fatalf("keyless define: %v", err)
		}
		src := `{"type":"record","name":"Outer2","fields":[{"name":"a","type":"Inner"},{"name":"b","type":{"type":"record","name":"Inner","fields":[{"name":"z","type":"string"}]}}]}`
		writer, err := c.Parse(src)
		if err != nil {
			t.Fatalf("reference-then-define parse: %v", err)
		}
		nc := reparseNameClass{"keyless-ns-refdefine", "", "Inner", "Inner", nil}
		in := map[string]any{"a": map[string]any{"z": "p"}, "b": map[string]any{"z": "q"}}
		want := map[string]any{"a": map[string]any{"z": "p"}, "b": map[string]any{"z": "q"}, "added": "x"}
		runReparseBattery(t, nc, writer, src, in, want)
		if _, err := writer.Encode(map[string]any{"a": map[string]any{"w": int64(7)}, "b": map[string]any{"w": int64(8)}}); err == nil {
			t.Error("wire unexpectedly accepts the stale inherited Inner{w:long} shape")
		}
	})

	// Define-then-reference: the local definition precedes the
	// reference, so the parser and the splice walker's positional seen
	// tracking both bind the local type. This is the order dual that
	// makes the matrix's position axis non-vacuous.
	t.Run("ns/definref", func(t *testing.T) {
		var c avro.SchemaCache
		if _, err := c.Parse(keylessNS, lax); err != nil {
			t.Fatalf("keyless define: %v", err)
		}
		src := `{"type":"record","name":"Outer2","fields":[{"name":"a","type":{"type":"record","name":"Inner","fields":[{"name":"z","type":"string"}]}},{"name":"b","type":"Inner"}]}`
		writer, err := c.Parse(src)
		if err != nil {
			t.Fatalf("define-then-reference parse: %v", err)
		}
		nc := reparseNameClass{"keyless-ns-definref", "", "Inner", "Inner", nil}
		in := map[string]any{"a": map[string]any{"z": "p"}, "b": map[string]any{"z": "q"}}
		want := map[string]any{"a": map[string]any{"z": "p"}, "b": map[string]any{"z": "q"}, "added": "x"}
		runReparseBattery(t, nc, writer, src, in, want)
	})

	// With the namespace attribute absent the nested def registers the
	// bare "Inner" in the parser's named table, so a parse that locally
	// re-defines it is a duplicate, rejected by the parser in either
	// order. No twin exists; the rejection is the pinned verdict.
	for _, order := range []struct{ key, src string }{
		{"bare/refdefine", `{"type":"record","name":"Outer2","fields":[{"name":"a","type":"Inner"},{"name":"b","type":{"type":"record","name":"Inner","fields":[{"name":"z","type":"string"}]}}]}`},
		{"bare/definref", `{"type":"record","name":"Outer2","fields":[{"name":"a","type":{"type":"record","name":"Inner","fields":[{"name":"z","type":"string"}]}},{"name":"b","type":"Inner"}]}`},
	} {
		t.Run(order.key, func(t *testing.T) {
			var c avro.SchemaCache
			if _, err := c.Parse(keylessBare, lax); err != nil {
				t.Fatalf("keyless define: %v", err)
			}
			_, err := c.Parse(order.src)
			if err == nil {
				t.Fatal("local re-definition of the cache-inherited bare Inner unexpectedly parsed")
			}
			if !strings.Contains(err.Error(), `duplicate named type "Inner"`) {
				t.Errorf("rejection shape changed: %v", err)
			}
		})
	}

	// The def visit itself: the keyless definition is collected under
	// the parser's fullname "x." and is referenceable across parses by
	// exact dotted lookup. The definition self-references (recursive),
	// so the spliced body's own "x." reference must stay bare.
	t.Run("ns/crossref-outer-recursive", func(t *testing.T) {
		var c avro.SchemaCache
		if _, err := c.Parse(`{"type":"record","namespace":"x","fields":[{"name":"f","type":"long"},{"name":"next","type":["null","x."]}]}`, lax); err != nil {
			t.Fatalf("keyless recursive define: %v", err)
		}
		writer, err := c.Parse(`{"type":"record","name":"Outer2","fields":[{"name":"a","type":"x."}]}`)
		if err != nil {
			t.Fatalf("reference parse: %v", err)
		}
		nc := reparseNameClass{"keyless-outer", "x", "", "x.", lax}
		twinJSON := `{"type":"record","name":"Outer2","fields":[{"name":"a","type":{"type":"record","name":"","namespace":"x","fields":[{"name":"f","type":"long"},{"name":"next","type":["null","x."]}]}}]}`
		in := map[string]any{"a": map[string]any{"f": int64(7), "next": map[string]any{"f": int64(8), "next": nil}}}
		want := map[string]any{"a": map[string]any{"f": int64(7), "next": map[string]any{"f": int64(8), "next": nil}}, "added": "x"}
		runReparseBattery(t, nc, writer, twinJSON, in, want)
	})

	// Diamond through the keyless def: parse-2 references both "x." and the
	// x.Inner nested inside it. The splice at the first reference carries the
	// Inner definition. Walking the spliced copy registers it, so the second
	// reference stays bare and resolves backward into the first splice. That is
	// one definition per name, the first-define-then-reference rule
	// spliceSchema implements.
	t.Run("ns/diamond", func(t *testing.T) {
		var c avro.SchemaCache
		if _, err := c.Parse(keylessNS, lax); err != nil {
			t.Fatalf("keyless define: %v", err)
		}
		writer, err := c.Parse(`{"type":"record","name":"Outer2","fields":[{"name":"a","type":"x."},{"name":"b","type":"x.Inner"}]}`)
		if err != nil {
			t.Fatalf("diamond reference parse: %v", err)
		}
		nc := reparseNameClass{"keyless-diamond", "x", "", "x.", lax}
		twinJSON := `{"type":"record","name":"Outer2","fields":[{"name":"a","type":{"type":"record","name":"","namespace":"x","fields":[{"name":"i","type":{"type":"record","name":"Inner","fields":[{"name":"w","type":"long"}]}}]}},{"name":"b","type":"x.Inner"}]}`
		in := map[string]any{"a": map[string]any{"i": map[string]any{"w": int64(7)}}, "b": map[string]any{"w": int64(8)}}
		want := map[string]any{"a": map[string]any{"i": map[string]any{"w": int64(7)}}, "b": map[string]any{"w": int64(8)}, "added": "x"}
		runReparseBattery(t, nc, writer, twinJSON, in, want)
	})

	// Seen-parity, map arm: a keyless definition arriving inside a
	// spliced subtree (as-written, no name key) must register its
	// parser fullname "n." during the walk. Otherwise the later "n."
	// reference splices a second copy, and the duplicate-rejecting rebuild
	// degrades the metadata to the dangling original.
	t.Run("ns/nested-keyless-diamond", func(t *testing.T) {
		var c avro.SchemaCache
		if _, err := c.Parse(`{"type":"record","name":"X","namespace":"n","fields":[{"name":"k","type":{"type":"record","fields":[{"name":"f","type":"long"}]}}]}`, lax); err != nil {
			t.Fatalf("nested keyless define: %v", err)
		}
		writer, err := c.Parse(`{"type":"record","name":"Outer2","fields":[{"name":"a","type":"n.X"},{"name":"b","type":"n."}]}`)
		if err != nil {
			t.Fatalf("diamond reference parse: %v", err)
		}
		nc := reparseNameClass{"nested-keyless", "n", "", "n.", lax}
		twinJSON := `{"type":"record","name":"Outer2","fields":[{"name":"a","type":{"type":"record","name":"X","namespace":"n","fields":[{"name":"k","type":{"type":"record","fields":[{"name":"f","type":"long"}]}}]}},{"name":"b","type":"n."}]}`
		in := map[string]any{"a": map[string]any{"k": map[string]any{"f": int64(7)}}, "b": map[string]any{"f": int64(8)}}
		want := map[string]any{"a": map[string]any{"k": map[string]any{"f": int64(7)}}, "b": map[string]any{"f": int64(8)}, "added": "x"}
		runReparseBattery(t, nc, writer, twinJSON, in, want)
	})

	// Seen-parity, flat-field arm: the keyless definition is spelled as
	// a flat field (goavro-style, no field name either, so the lift
	// produces the keyless type). The parse-1 pins lock the flat
	// keyless lift end-to-end: canonical form, the metadata walker's
	// keyless handling, and the empty-string field name on the wire.
	t.Run("ns/flat-keyless", func(t *testing.T) {
		var c avro.SchemaCache
		s1, err := c.Parse(`{"type":"record","name":"X","namespace":"n","fields":[{"type":"record","fields":[{"name":"f","type":"long"}]}]}`, lax)
		if err != nil {
			t.Fatalf("flat keyless define: %v", err)
		}
		wantCanon := `{"name":"n.X","type":"record","fields":[{"name":"","type":{"name":"n.","type":"record","fields":[{"name":"f","type":"long"}]}}]}`
		if got := string(s1.Canonical()); got != wantCanon {
			t.Errorf("flat keyless canonical:\n got %s\nwant %s", got, wantCanon)
		}
		f0 := s1.Root().Fields[0]
		if f0.Name != "" || f0.Type.Type != "record" || f0.Type.Name != "" || f0.Type.Namespace != "n" || len(f0.Type.Fields) != 1 || f0.Type.Fields[0].Name != "f" {
			t.Errorf("Root() flat keyless field: got name=%q type=%q typeName=%q ns=%q fields=%v", f0.Name, f0.Type.Type, f0.Type.Name, f0.Type.Namespace, f0.Type.Fields)
		}
		wire1, err := s1.Encode(map[string]any{"": map[string]any{"f": int64(7)}})
		if err != nil {
			t.Fatalf("encode by empty field name: %v", err)
		}
		if !bytes.Equal(wire1, []byte{0x0e}) {
			t.Errorf("flat keyless wire: got %x, want 0e", wire1)
		}

		writer, err := c.Parse(`{"type":"record","name":"Outer2","fields":[{"name":"a","type":"n."}]}`)
		if err != nil {
			t.Fatalf("reference parse: %v", err)
		}
		nc := reparseNameClass{"flat-keyless", "n", "", "n.", lax}
		twinJSON := `{"type":"record","name":"Outer2","fields":[{"name":"a","type":{"type":"record","name":"","namespace":"n","fields":[{"name":"f","type":"long"}]}}]}`
		in := map[string]any{"a": map[string]any{"f": int64(7)}}
		want := map[string]any{"a": map[string]any{"f": int64(7)}, "added": "x"}
		runReparseBattery(t, nc, writer, twinJSON, in, want)
	})

	// Same-string lax re-parse: the second parse re-enters the builder with the
	// first parse's defs in the cache, and binds the forward reference at field
	// a to the text's own keyless definition at field b, as the first parse
	// did, so String() is the same for both parses.
	t.Run("samestring-reparse", func(t *testing.T) {
		src := `{"type":"record","name":"Top","fields":[{"name":"a","type":["null","x."]},{"name":"b","type":{"type":"record","namespace":"x","fields":[{"name":"f","type":"long"}]}}]}`
		var c avro.SchemaCache
		s1, err := c.Parse(src, lax)
		if err != nil {
			t.Fatalf("parse-1: %v", err)
		}
		s2, err := c.Parse(src, lax)
		if err != nil {
			t.Fatalf("parse-2 (same string): %v", err)
		}
		if !bytes.Equal(s1.Canonical(), s2.Canonical()) {
			t.Errorf("canonical unstable across same-string re-parse:\n s1: %s\n s2: %s", s1.Canonical(), s2.Canonical())
		}
		twin, err := avro.Parse(src, lax)
		if err != nil {
			t.Fatalf("twin parse: %v", err)
		}
		if !bytes.Equal(s2.Canonical(), twin.Canonical()) {
			t.Errorf("canonical diverges from directly-parsed twin:\n got: %s\nwant: %s", s2.Canonical(), twin.Canonical())
		}
		if _, err := avro.Parse(s2.String(), lax); err != nil {
			t.Fatalf("String() must re-parse: %v\nString(): %s", err, s2.String())
		}
		if s2.String() != s1.String() {
			t.Errorf("String() differs across the same-string re-parse:\n s1: %s\n s2: %s", s1.String(), s2.String())
		}
		in := map[string]any{"a": map[string]any{"f": int64(7)}, "b": map[string]any{"f": int64(8)}}
		w1, err := s1.Encode(in)
		if err != nil {
			t.Fatalf("s1 encode: %v", err)
		}
		w2, err := s2.Encode(in)
		if err != nil {
			t.Fatalf("s2 encode: %v", err)
		}
		if !bytes.Equal(w1, w2) {
			t.Errorf("wire bytes diverge across same-string re-parse: %x vs %x", w1, w2)
		}
	})
}

// Class matrix for leading-dot names. A single leading dot with no other dot is
// the explicit null-namespace escape. {"name":".x"} builds as "x" in the null
// namespace, and "." collapses to the bare empty name. That is the rule
// qualifyAliases already applies to aliases and Java's Name constructor applies
// to every name. Lax-only. fastavro 1.12.2 holds a third posture (executed
// 2026-07-14): it keeps ".x" verbatim in PCF and rejects the bare-"x"
// reference. We follow Java's normalized identity, which also keeps references
// self-consistent.
//
//	{".x" definition x reference spelling {"x", ".x"} x cross-parse
//	 x {pure reference, reference-then-define, define-then-reference}}
//	plus same-parse equivalence, the "." -> empty-name cell,
//	a multi-dot verbatim control, and the Root()/parser agreement cell.
func TestMatrix_LeadingDotNameNormalization(t *testing.T) {
	acceptAll := func(string) error { return nil }
	lax := avro.WithLaxNames(acceptAll)
	const dotXDef = `{"type":"record","name":".x","fields":[{"name":"w","type":"long"}]}`

	// Cross-parse reference, both spellings: definition ".x" and
	// references "x" / ".x" all denote the null-namespace fullname "x",
	// so the splice fires and the spliced form (name "x") is
	// strict-parseable.
	for _, ref := range []string{"x", ".x"} {
		t.Run("crossref/"+strings.ReplaceAll(ref, ".", "dot"), func(t *testing.T) {
			var c avro.SchemaCache
			if _, err := c.Parse(dotXDef, lax); err != nil {
				t.Fatalf("leading-dot define: %v", err)
			}
			writer, err := c.Parse(fmt.Sprintf(`{"type":"record","name":"Outer2","fields":[{"name":"a","type":%q}]}`, ref))
			if err != nil {
				t.Fatalf("reference parse (%q): %v", ref, err)
			}
			nc := reparseNameClass{"leadingdot", "", "x", "x", nil}
			twinJSON := `{"type":"record","name":"Outer2","fields":[{"name":"a","type":{"type":"record","name":"x","fields":[{"name":"w","type":"long"}]}}]}`
			in := map[string]any{"a": map[string]any{"w": int64(7)}}
			want := map[string]any{"a": map[string]any{"w": int64(7)}, "added": "x"}
			runReparseBattery(t, nc, writer, twinJSON, in, want)
		})
	}

	// Reference-then-define and define-then-reference with a local "x"
	// definition. ".x" *is* the fullname "x", so the local re-definition
	// duplicates the cache-inherited name in either order and with either
	// reference spelling. That is the parser's standard conflict
	// rejection, same as every other same-fullname family.
	for _, order := range []struct{ key, src string }{
		{"refdefine/x", `{"type":"record","name":"Outer2","fields":[{"name":"a","type":"x"},{"name":"b","type":{"type":"record","name":"x","fields":[{"name":"z","type":"string"}]}}]}`},
		{"refdefine/dotx", `{"type":"record","name":"Outer2","fields":[{"name":"a","type":".x"},{"name":"b","type":{"type":"record","name":"x","fields":[{"name":"z","type":"string"}]}}]}`},
		{"definref", `{"type":"record","name":"Outer2","fields":[{"name":"a","type":{"type":"record","name":"x","fields":[{"name":"z","type":"string"}]}},{"name":"b","type":"x"}]}`},
	} {
		t.Run(order.key, func(t *testing.T) {
			var c avro.SchemaCache
			if _, err := c.Parse(dotXDef, lax); err != nil {
				t.Fatalf("leading-dot define: %v", err)
			}
			_, err := c.Parse(order.src)
			if err == nil {
				t.Fatal("local re-definition of the cache-inherited fullname x unexpectedly parsed")
			}
			if !strings.Contains(err.Error(), `duplicate named type "x"`) {
				t.Errorf("rejection shape changed: %v", err)
			}
		})
	}

	// Same-parse spelling equivalence: the ".x" spelling and the plain
	// "x" spelling are one type. That holds in both definition positions
	// and both reference directions (backward and forward). The twin is the same
	// schema spelled plainly; canonical, fingerprint, and wire bytes
	// must be identical.
	for _, cell := range []struct{ key, src, twin string }{
		{"sameparse/definref", `{"type":"record","name":"Top","fields":[{"name":"a","type":` + dotXDef + `},{"name":"b","type":"x"}]}`,
			`{"type":"record","name":"Top","fields":[{"name":"a","type":{"type":"record","name":"x","fields":[{"name":"w","type":"long"}]}},{"name":"b","type":"x"}]}`},
		{"sameparse/refdefine", `{"type":"record","name":"Top","fields":[{"name":"a","type":"x"},{"name":"b","type":` + dotXDef + `}]}`,
			`{"type":"record","name":"Top","fields":[{"name":"a","type":"x"},{"name":"b","type":{"type":"record","name":"x","fields":[{"name":"w","type":"long"}]}}]}`},
		{"sameparse/dotx-ref", `{"type":"record","name":"Top","fields":[{"name":"a","type":{"type":"record","name":"x","fields":[{"name":"w","type":"long"}]}},{"name":"b","type":".x"}]}`,
			`{"type":"record","name":"Top","fields":[{"name":"a","type":{"type":"record","name":"x","fields":[{"name":"w","type":"long"}]}},{"name":"b","type":"x"}]}`},
	} {
		t.Run(cell.key, func(t *testing.T) {
			writer := avrotest.MustParse(t, cell.src, lax)
			nc := reparseNameClass{"leadingdot-sameparse", "", "x", "x", lax}
			in := map[string]any{"a": map[string]any{"w": int64(7)}, "b": map[string]any{"w": int64(8)}}
			want := map[string]any{"a": map[string]any{"w": int64(7)}, "b": map[string]any{"w": int64(8)}, "added": "x"}
			runReparseBattery(t, nc, writer, cell.twin, in, want)
		})
	}

	// "." collapses into the empty-name family. Its canonical
	// form and Rabin fingerprint are byte-identical to the bare {"name":""}
	// definition's, 3d741707ff4bfa45 being the fastavro-executed value. The
	// type stays unreferenceable in every spelling. fastavro 1.12.2 keeps
	// "." verbatim in PCF (executed: rabin b1eae635ed69c128), the same
	// verbatim-identity divergence as the ".x" root: documented, not adopted.
	t.Run("dot-family", func(t *testing.T) {
		s, err := avro.Parse(`{"type":"record","name":".","fields":[{"name":"f","type":"long"}]}`, lax)
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		wantCanon := `{"name":"","type":"record","fields":[{"name":"f","type":"long"}]}`
		if got := string(s.Canonical()); got != wantCanon {
			t.Errorf("canonical:\n got %s\nwant %s", got, wantCanon)
		}
		if got, want := s.Fingerprint(avro.NewRabin()), fastavroRabinBytes(t, "3d741707ff4bfa45"); !bytes.Equal(got, want) {
			t.Errorf("rabin: got %x, want %x (the #60 family value)", got, want)
		}
		twin, err := avro.Parse(`{"type":"record","name":"","fields":[{"name":"f","type":"long"}]}`, lax)
		if err != nil {
			t.Fatalf("twin parse: %v", err)
		}
		if !bytes.Equal(s.Canonical(), twin.Canonical()) {
			t.Errorf("canonical diverges from the {\"name\":\"\"} twin:\n got: %s\nwant: %s", s.Canonical(), twin.Canonical())
		}
		in := map[string]any{"f": int64(7)}
		wire, err := s.Encode(in)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		wireTwin, err := twin.Encode(in)
		if err != nil {
			t.Fatalf("twin encode: %v", err)
		}
		if !bytes.Equal(wire, wireTwin) {
			t.Errorf("wire bytes diverge from the {\"name\":\"\"} twin: %x vs %x", wire, wireTwin)
		}
		// Unreferenceable in the "." spelling, same-parse and cross-parse.
		if _, err := avro.Parse(`{"type":"record","name":"Top","fields":[{"name":"a","type":{"type":"record","name":".","fields":[{"name":"f","type":"long"}]}},{"name":"b","type":"."}]}`, lax); err == nil {
			t.Error(`same-parse "." reference unexpectedly bound`)
		} else if !strings.Contains(err.Error(), `unknown type "."`) {
			t.Errorf("same-parse rejection shape changed: %v", err)
		}
		var c avro.SchemaCache
		if _, err := c.Parse(`{"type":"record","name":".","fields":[{"name":"f","type":"long"}]}`, lax); err != nil {
			t.Fatalf("cache define: %v", err)
		}
		if _, err := c.Parse(`{"type":"record","name":"Outer2","fields":[{"name":"a","type":"."}]}`); err == nil {
			t.Error(`cross-parse "." reference unexpectedly bound`)
		} else if !strings.Contains(err.Error(), `unknown type "."`) {
			t.Errorf("cross-parse rejection shape changed: %v", err)
		}
	})

	// Multi-dot control: the escape is only the single leading dot.
	// ".a.b" keeps its verbatim identity (namespace ".a"). Java's Name
	// ctor keeps any non-empty space, and fastavro's executed PCF agrees
	// byte-for-byte (rabin 013f503d468af517, 2026-07-14). Three-way
	// agreement pins the boundary of the rule.
	t.Run("multidot-verbatim", func(t *testing.T) {
		s, err := avro.Parse(`{"type":"record","name":".a.b","fields":[{"name":"f","type":"long"}]}`, lax)
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		wantCanon := `{"name":".a.b","type":"record","fields":[{"name":"f","type":"long"}]}`
		if got := string(s.Canonical()); got != wantCanon {
			t.Errorf("canonical:\n got %s\nwant %s", got, wantCanon)
		}
		if got, want := s.Fingerprint(avro.NewRabin()), fastavroRabinBytes(t, "013f503d468af517"); !bytes.Equal(got, want) {
			t.Errorf("rabin: got %x, want %x (fastavro-executed)", got, want)
		}
		re, err := avro.Parse(string(s.Canonical()), lax)
		if err != nil {
			t.Fatalf("canonical re-parse under accept-all: %v", err)
		}
		if !bytes.Equal(re.Canonical(), s.Canonical()) {
			t.Errorf("canonical not idempotent:\n re %s\ngot %s", re.Canonical(), s.Canonical())
		}
	})

	// Agreement cell: the metadata walkers, the cache walkers, and the
	// parser agree on the ".x" identity. SchemaNode preserves the
	// as-written spellings (Name ".x" on the definition, Type ".x" on
	// the reference). Every computed identity resolves to the fullname
	// "x": canonical form, name-ref binding, and the Schema() rebuild's
	// dedup/cycle emission.
	t.Run("agreement", func(t *testing.T) {
		writer, err := avro.Parse(`{"type":"record","name":"Top","fields":[{"name":"k","type":`+dotXDef+`},{"name":"r","type":".x"}]}`, lax)
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		twin, err := avro.Parse(`{"type":"record","name":"Top","fields":[{"name":"k","type":{"type":"record","name":"x","fields":[{"name":"w","type":"long"}]}},{"name":"r","type":"x"}]}`)
		if err != nil {
			t.Fatalf("twin parse: %v", err)
		}
		if !bytes.Equal(writer.Canonical(), twin.Canonical()) {
			t.Errorf("canonical diverges from the plain-spelled twin:\n got: %s\nwant: %s", writer.Canonical(), twin.Canonical())
		}
		root := writer.Root()
		if got := root.Fields[0].Type.Name; got != ".x" {
			t.Errorf("Root() definition Name: got %q, want the as-written %q", got, ".x")
		}
		if got := root.Fields[1].Type.Type; got != ".x" {
			t.Errorf("Root() reference Type: got %q, want the as-written %q", got, ".x")
		}
		rebuilt, err := root.Schema(lax)
		if err != nil {
			t.Fatalf("Root().Schema() rebuild: %v", err)
		}
		if !bytes.Equal(rebuilt.Canonical(), writer.Canonical()) {
			t.Errorf("Schema() rebuild canonical diverges:\n got: %s\nwant: %s", rebuilt.Canonical(), writer.Canonical())
		}
	})
}

// nameOnlyOpts returns the schema opts for a class's name validator
// alone (nil for strict), shared by the reparse batteries' twin/reader
// parses.
func nameOnlyOpts(nc reparseNameClass) []avro.SchemaOpt {
	if nc.opt != nil {
		return []avro.SchemaOpt{nc.opt}
	}
	return nil
}

// reparseAddedReader derives the reader schema for a battery cell by
// appending a defaulted top-level field to the twin's JSON.
func reparseAddedReader(twinJSON string) string {
	i := strings.LastIndex(twinJSON, "]")
	return twinJSON[:i] + `,{"name":"added","type":"string","default":"x"}` + twinJSON[i:]
}

// runReparseBattery parses the twin and reader from twinJSON under the
// class's name opts and runs the shared battery against writer.
func runReparseBattery(t *testing.T, nc reparseNameClass, writer *avro.Schema, twinJSON string, in, want map[string]any) {
	t.Helper()
	twin, err := avro.Parse(twinJSON, nameOnlyOpts(nc)...)
	if err != nil {
		t.Fatalf("twin parse: %v", err)
	}
	reader, err := avro.Parse(reparseAddedReader(twinJSON), nameOnlyOpts(nc)...)
	if err != nil {
		t.Fatalf("reader parse: %v", err)
	}
	battery(t, nc, writer, twin, reader, in, nil, want)
}

// battery runs the shared per-cell assertions for the reparse matrices.
// writer is the schema under test (plain-parsed or cache-parsed, possibly
// custom-typed). twin is the independent oracle: the same self-contained
// schema text parsed directly with the name opt only. reader adds a
// defaulted field.
func battery(t *testing.T, nc reparseNameClass, writer, twin, reader *avro.Schema, in, inCt, want map[string]any) {
	t.Helper()
	// Names pass through verbatim.
	if canon := string(writer.Canonical()); !strings.Contains(canon, `"`+nc.full+`"`) {
		t.Errorf("canonical does not carry fullname %q verbatim: %s", nc.full, canon)
	}
	// String()/Canonical() re-parse self-contained under the user's
	// validator, preserving canonical identity.
	re, err := avro.Parse(writer.String(), nameOnlyOpts(nc)...)
	if err != nil {
		t.Fatalf("String() re-parse: %v\nString(): %s", err, writer.String())
	}
	if !bytes.Equal(re.Canonical(), writer.Canonical()) {
		t.Errorf("String() re-parse canonical diverges:\n re: %s\ngot: %s", re.Canonical(), writer.Canonical())
	}
	reC, err := avro.Parse(string(writer.Canonical()), nameOnlyOpts(nc)...)
	if err != nil {
		t.Fatalf("Canonical() re-parse: %v\nCanonical(): %s", err, writer.Canonical())
	}
	if !bytes.Equal(reC.Canonical(), writer.Canonical()) {
		t.Errorf("Canonical() re-parse not idempotent:\n re: %s\ngot: %s", reC.Canonical(), writer.Canonical())
	}
	// Parity with the twin: canonical, fingerprint, wire bytes.
	if !bytes.Equal(writer.Canonical(), twin.Canonical()) {
		t.Errorf("canonical diverges from twin:\n got: %s\nwant: %s", writer.Canonical(), twin.Canonical())
	}
	if fp, fpTwin := writer.Fingerprint(avro.NewRabin()), twin.Fingerprint(avro.NewRabin()); !bytes.Equal(fp, fpTwin) {
		t.Errorf("rabin fingerprint diverges from twin: %x vs %x", fp, fpTwin)
	}
	wire, err := writer.Encode(in)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	wireTwin, err := twin.Encode(in)
	if err != nil {
		t.Fatalf("twin encode: %v", err)
	}
	if !bytes.Equal(wire, wireTwin) {
		t.Errorf("wire bytes diverge from twin: %x vs %x", wire, wireTwin)
	}
	if inCt != nil {
		wireCt, err := writer.Encode(inCt)
		if err != nil {
			t.Fatalf("custom-typed encode: %v", err)
		}
		if !bytes.Equal(wireCt, wire) {
			t.Errorf("custom-typed input wire bytes diverge: %x vs %x", wireCt, wire)
		}
	}
	// Resolve survives, then binary decode and resolved DecodeJSON agree
	// on the exact expected value (writer-shaped JSON from the twin).
	resolved, err := avro.Resolve(writer, reader)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	var viaBinary map[string]any
	if _, err := resolved.Decode(wire, &viaBinary); err != nil {
		t.Fatalf("resolved binary decode: %v", err)
	}
	if !reflect.DeepEqual(viaBinary, want) {
		t.Errorf("resolved binary decode: got %#v, want %#v", viaBinary, want)
	}
	wjson, err := twin.EncodeJSON(in)
	if err != nil {
		t.Fatalf("twin EncodeJSON: %v", err)
	}
	var viaJSON map[string]any
	if err := resolved.DecodeJSON(wjson, &viaJSON); err != nil {
		t.Fatalf("resolved DecodeJSON(%s): %v", wjson, err)
	}
	if !reflect.DeepEqual(viaJSON, want) {
		t.Errorf("resolved DecodeJSON: got %#v, want %#v", viaJSON, want)
	}
}

// fastavroRabinBytes converts a fastavro-printed CRC-64-AVRO fingerprint
// (little-endian hex, fastavro printing the single-object wire order) to the
// big-endian byte order Schema.Fingerprint(NewRabin()) returns. Pins then
// compare bytes rather than presentation. The 64-bit value is the same one;
// only the order differs.
func fastavroRabinBytes(t *testing.T, leHex string) []byte {
	t.Helper()
	b, err := hex.DecodeString(leHex)
	if err != nil {
		t.Fatalf("bad hex %q: %v", leHex, err)
	}
	slices.Reverse(b)
	return b
}

// Canonical-form parity for the empty-name classes against executed fastavro
// 1.12.2. Every Canonical() must byte-match fastavro's PCF and Rabin
// fingerprint for {class} x {position}, and re-parse under the user's
// accept-all validator. The reference-position bare cell is a documented
// divergence: we structurally reject the "" reference spelling upstream of any
// validator while fastavro accepts it. fastavro rejects forward references
// entirely, so that cell pins the Java-rule first-occurrence form with no
// comparison.
func TestMatrix_CanonicalEmptyNameFastavroParity(t *testing.T) {
	acceptAll := func(string) error { return nil }
	const (
		bareDef = `{"type":"record","name":"","fields":[{"name":"f","type":"long"}]}`
		okDef   = `{"type":"record","name":"","namespace":"ok","fields":[{"name":"f","type":"long"}]}`
		abDef   = `{"type":"record","name":"R","namespace":"a..b","fields":[{"name":"f","type":"long"}]}`
	)
	nested := func(def string) string {
		return `{"type":"record","name":"Top","fields":[{"name":"a","type":` + def + `}]}`
	}
	diamond := func(def, ref string) string {
		return `{"type":"record","name":"Top","fields":[{"name":"a","type":` + def + `},{"name":"b","type":"` + ref + `"}]}`
	}
	cells := []struct {
		key       string
		schema    string
		wantPCF   string // fastavro's executed PCF, byte-for-byte
		rabinLEHx string // fastavro's executed fingerprint (little-endian hex)
	}{
		{"root/bare", bareDef,
			`{"name":"","type":"record","fields":[{"name":"f","type":"long"}]}`, "3d741707ff4bfa45"},
		{"root/ok", okDef,
			`{"name":"ok.","type":"record","fields":[{"name":"f","type":"long"}]}`, "6cfba61a610c50c2"},
		{"root/ab", abDef,
			`{"name":"a..b.R","type":"record","fields":[{"name":"f","type":"long"}]}`, "cad3b2bee0fed6fa"},
		{"nested/bare", nested(bareDef),
			`{"name":"Top","type":"record","fields":[{"name":"a","type":{"name":"","type":"record","fields":[{"name":"f","type":"long"}]}}]}`, "c5948d734d487874"},
		{"nested/ok", nested(okDef),
			`{"name":"Top","type":"record","fields":[{"name":"a","type":{"name":"ok.","type":"record","fields":[{"name":"f","type":"long"}]}}]}`, "0c2a9622507ffbc7"},
		{"nested/ab", nested(abDef),
			`{"name":"Top","type":"record","fields":[{"name":"a","type":{"name":"a..b.R","type":"record","fields":[{"name":"f","type":"long"}]}}]}`, "493fc67a41ba56e9"},
		{"reference/ok", diamond(okDef, "ok."),
			`{"name":"Top","type":"record","fields":[{"name":"a","type":{"name":"ok.","type":"record","fields":[{"name":"f","type":"long"}]}},{"name":"b","type":"ok."}]}`, "3801ed908d3951d8"},
		{"reference/ab", diamond(abDef, "a..b.R"),
			`{"name":"Top","type":"record","fields":[{"name":"a","type":{"name":"a..b.R","type":"record","fields":[{"name":"f","type":"long"}]}},{"name":"b","type":"a..b.R"}]}`, "b6e281b385d18d8c"},
		{"recursive/ok", `{"type":"record","name":"","namespace":"ok","fields":[{"name":"f","type":"long"},{"name":"next","type":["null","ok."]}]}`,
			`{"name":"ok.","type":"record","fields":[{"name":"f","type":"long"},{"name":"next","type":["null","ok."]}]}`, "fe8d701fc807f4ec"},
	}
	for _, c := range cells {
		t.Run(c.key, func(t *testing.T) {
			s, err := avro.Parse(c.schema, avro.WithLaxNames(acceptAll))
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if got := string(s.Canonical()); got != c.wantPCF {
				t.Errorf("canonical vs fastavro PCF:\n got %s\nwant %s", got, c.wantPCF)
			}
			if got, want := s.Fingerprint(avro.NewRabin()), fastavroRabinBytes(t, c.rabinLEHx); !bytes.Equal(got, want) {
				t.Errorf("rabin bytes vs fastavro: got %x, want %x", got, want)
			}
			re, err := avro.Parse(string(s.Canonical()), avro.WithLaxNames(acceptAll))
			if err != nil {
				t.Fatalf("canonical re-parse under accept-all: %v", err)
			}
			if !bytes.Equal(re.Canonical(), s.Canonical()) {
				t.Errorf("canonical not idempotent:\n re %s\ngot %s", re.Canonical(), s.Canonical())
			}
		})
	}

	// Documented divergence: the "" reference spelling. We reject it
	// structurally (a field type must be a primitive, complex, or union);
	// fastavro accepts and resolves it (executed: PCF keeps the bare ""
	// ref, rabin f9afa0dabf6cd566). Pinned as the rejection.
	t.Run("reference/bare-divergence", func(t *testing.T) {
		_, err := avro.Parse(diamond(bareDef, ""), avro.WithLaxNames(acceptAll))
		if err == nil {
			t.Fatal(`"" reference unexpectedly accepted (divergence pin flipped — recalibrate against fastavro)`)
		}
		if !strings.Contains(err.Error(), "not a primitive") {
			t.Errorf("rejection shape changed: %v", err)
		}
	})

	// Forward reference to the empty-named type, which only we accept
	// (fastavro rejects every forward reference; executed: UnknownType
	// "ok."). Java's first-occurrence rule: the full body is emitted at
	// the first walk occurrence (the referencing field), a bare fullname
	// afterward.
	t.Run("fwdref/ok", func(t *testing.T) {
		s := avrotest.MustParse(t, `{"type":"record","name":"Top","fields":[{"name":"b","type":"ok."},{"name":"a","type":`+okDef+`}]}`, avro.WithLaxNames(acceptAll))
		want := `{"name":"Top","type":"record","fields":[{"name":"b","type":{"name":"ok.","type":"record","fields":[{"name":"f","type":"long"}]}},{"name":"a","type":"ok."}]}`
		if got := string(s.Canonical()); got != want {
			t.Errorf("fwd-ref first-occurrence canonical:\n got %s\nwant %s", got, want)
		}
		if _, err := avro.Parse(string(s.Canonical()), avro.WithLaxNames(acceptAll)); err != nil {
			t.Fatalf("canonical re-parse: %v", err)
		}
	})
}

// Tagged-union JSON naming for an empty-named union branch (reachable only
// under a user WithLaxNames fn). The tag is the branch's fullname, as for any
// other named branch, matching fastavro's json_writer. fastavro cannot write
// the bare class but its reader accepts the "" key, so our `{"":"A"}` is
// fastavro-readable on both.
//
//	{class: bare "", namespaced "ok."}
//	  x {tagged encode emission, decode of own emission (plain and
//	     TaggedUnions), tagged-map encode routing, resolved DecodeJSON routing}
func TestMatrix_EmptyNameTaggedUnion(t *testing.T) {
	acceptAll := func(string) error { return nil }
	for _, tc := range []struct {
		class    string
		schema   string
		wantTag  string // exact tagged EncodeJSON output for symbol "A"
		mapKeys  []string
		rejected []string
	}{
		{
			class:   "ok",
			schema:  `["null",{"type":"enum","name":"","namespace":"ok","symbols":["A","B"]}]`,
			wantTag: `{"ok.":"A"}`,
			// The "" key routes through the unique-short-name fallback
			// (the short name of "ok." is ""), the same input leniency every
			// namespaced branch's short name gets. The kind never tags a
			// named branch (goavro/Java: the envelope key is the fullname).
			mapKeys:  []string{"ok.", ""},
			rejected: []string{"enum"},
		},
		{
			class:    "bare",
			schema:   `["null",{"type":"enum","name":"","symbols":["A","B"]}]`,
			wantTag:  `{"":"A"}`,
			mapKeys:  []string{""},
			rejected: []string{"ok.", "enum"},
		},
	} {
		t.Run(tc.class, func(t *testing.T) {
			s, err := avro.Parse(tc.schema, avro.WithLaxNames(acceptAll))
			if err != nil {
				t.Fatalf("parse: %v", err)
			}

			got, err := s.EncodeJSON("A", avro.TaggedUnions())
			if err != nil {
				t.Fatalf("tagged EncodeJSON: %v", err)
			}
			if string(got) != tc.wantTag {
				t.Errorf("tagged emission: got %s, want %s", got, tc.wantTag)
			}

			var plain any
			if err := s.DecodeJSON(got, &plain); err != nil {
				t.Errorf("plain decode of own tagged emission: %v", err)
			} else if plain != "A" {
				t.Errorf("plain decode: got %#v, want %q", plain, "A")
			}
			wantKey := "ok."
			if tc.class == "bare" {
				wantKey = ""
			}
			var tagged any
			if err := s.DecodeJSON(got, &tagged, avro.TaggedUnions()); err != nil {
				t.Errorf("tagged decode of own tagged emission: %v", err)
			} else if !reflect.DeepEqual(tagged, map[string]any{wantKey: "A"}) {
				t.Errorf("tagged decode: got %#v, want map[%q:A]", tagged, wantKey)
			}

			wire, err := s.Encode("A")
			if err != nil {
				t.Fatalf("binary encode: %v", err)
			}
			for _, key := range tc.mapKeys {
				in := map[string]any{key: "A"}
				bin, err := s.Encode(in)
				if err != nil {
					t.Errorf("binary Encode(map[%q]): %v", key, err)
				} else if !bytes.Equal(bin, wire) {
					t.Errorf("binary Encode(map[%q]): wire %x, want %x", key, bin, wire)
				}
				j, err := s.EncodeJSON(in, avro.TaggedUnions())
				if err != nil {
					t.Errorf("tagged EncodeJSON(map[%q]): %v", key, err)
				} else if string(j) != tc.wantTag {
					t.Errorf("tagged EncodeJSON(map[%q]): got %s, want %s", key, j, tc.wantTag)
				}
			}
			for _, key := range tc.rejected {
				if _, err := s.Encode(map[string]any{key: "A"}); err == nil {
					t.Errorf("binary Encode(map[%q]) unexpectedly accepted", key)
				}
			}
		})
	}

	// Resolved DecodeJSON keeps the empty-named branch's identity. The writer
	// names the enum branch whose value "B" would also satisfy the string
	// branch, and the reader's enum drops "B" for its declared default. A
	// routing flip is then observable both as branch identity and as the
	// resolved value.
	t.Run("resolved-routing", func(t *testing.T) {
		w, err := avro.Parse(`["null",{"type":"enum","name":"","namespace":"ok","symbols":["A","B"]},"string"]`, avro.WithLaxNames(acceptAll))
		if err != nil {
			t.Fatalf("parse writer: %v", err)
		}
		r, err := avro.Parse(`["null","string",{"type":"enum","name":"","namespace":"ok","symbols":["A"],"default":"A"}]`, avro.WithLaxNames(acceptAll))
		if err != nil {
			t.Fatalf("parse reader: %v", err)
		}
		resolved, err := avro.Resolve(w, r)
		if err != nil {
			t.Fatalf("resolve: %v", err)
		}
		wire, err := w.Encode(map[string]any{"ok.": "B"})
		if err != nil {
			t.Fatalf("writer encode: %v", err)
		}
		var viaBinary, viaJSON any
		if _, err := resolved.Decode(wire, &viaBinary); err != nil {
			t.Fatalf("resolved binary decode: %v", err)
		}
		if err := resolved.DecodeJSON([]byte(`{"ok.": "B"}`), &viaJSON); err != nil {
			t.Fatalf("resolved DecodeJSON: %v", err)
		}
		if viaBinary != "A" || viaJSON != "A" {
			t.Errorf("resolved enum-default routing: binary %#v, JSON %#v, want %q on both (string-branch flip would keep %q)", viaBinary, viaJSON, "A", "B")
		}
	})
}

// ---------- cache_canonical_test.go ----------

// assertSelfContained checks that a cache-built schema is byte-for-byte the
// same logical schema as its inline-defined twin. Identical wire for a value,
// identical canonical form and fingerprint, and re-parseable Canonical()/
// String()/Root().Schema().
func assertSelfContained(t *testing.T, viaCache, inline *avro.Schema, val map[string]any) {
	t.Helper()
	wc, err := viaCache.Encode(val)
	if err != nil {
		t.Fatalf("cache encode: %v", err)
	}
	wi, err := inline.Encode(val)
	if err != nil {
		t.Fatalf("inline encode: %v", err)
	}
	if string(wc) != string(wi) {
		t.Fatalf("control: wire differs (not the same logical schema)")
	}
	if string(viaCache.Canonical()) != string(inline.Canonical()) {
		t.Errorf("Canonical() diverges:\n cache : %s\n inline: %s", viaCache.Canonical(), inline.Canonical())
	}
	if _, err := avro.Parse(string(viaCache.Canonical())); err != nil {
		t.Errorf("Parse(cache.Canonical()) FAILS — not self-contained: %v", err)
	}
	if _, err := avro.Parse(viaCache.String()); err != nil {
		t.Errorf("Parse(cache.String()) FAILS — not self-contained: %v", err)
	}
	if string(viaCache.Fingerprint(avro.NewRabin())) != string(inline.Fingerprint(avro.NewRabin())) {
		t.Errorf("Fingerprint() diverges for the same logical schema (SOE/registry interop break)")
	}
	root := viaCache.Root()
	if _, err := root.Schema(); err != nil {
		t.Errorf("Root().Schema() FAILS to rebuild a cache-built schema: %v", err)
	}
}

// TestMatrix_SchemaCacheSelfContainedEdgeCases exercises the converter's
// delicate paths: a recursive cache type (cycle handling), a cache type with a
// field default (default round-trip), and enum/fixed cache refs. The bug is
// kind-agnostic. Each cache-built schema must have canonical form and
// fingerprint identical to the inline-defined equivalent, and re-parse.
func TestMatrix_SchemaCacheSelfContainedEdgeCases(t *testing.T) {
	cases := []struct {
		name   string
		defs   []string // types to register first
		ref    string   // schema referencing them (cache-built)
		inline string   // logically-identical inline schema
		str    string   // text that the cache-built String must contain, if set
	}{
		{
			name: "recursive",
			defs: []string{`{"type":"record","name":"Node","fields":[{"name":"next","type":["null","Node"]},{"name":"v","type":"int"}]}`},
			ref:  `{"type":"record","name":"Wrap","fields":[{"name":"head","type":"Node"}]}`,
			inline: `{"type":"record","name":"Wrap","fields":[{"name":"head","type":` +
				`{"type":"record","name":"Node","fields":[{"name":"next","type":["null","Node"]},{"name":"v","type":"int"}]}}]}`,
		},
		{
			name: "field-default",
			defs: []string{`{"type":"record","name":"D","fields":[{"name":"x","type":"int","default":7}]}`},
			ref:  `{"type":"record","name":"DW","fields":[{"name":"d","type":"D"}]}`,
			inline: `{"type":"record","name":"DW","fields":[{"name":"d","type":` +
				`{"type":"record","name":"D","fields":[{"name":"x","type":"int","default":7}]}}]}`,
		},
		{
			name: "enum-and-fixed",
			defs: []string{`{"type":"enum","name":"E","symbols":["A","B"]}`, `{"type":"fixed","name":"F","size":4}`},
			ref:  `{"type":"record","name":"EF","fields":[{"name":"e","type":"E"},{"name":"f","type":"F"}]}`,
			inline: `{"type":"record","name":"EF","fields":[` +
				`{"name":"e","type":{"type":"enum","name":"E","symbols":["A","B"]}},` +
				`{"name":"f","type":{"type":"fixed","name":"F","size":4}}]}`,
		},
		{
			name: "namespaced",
			defs: []string{`{"type":"record","name":"Inner","namespace":"a.b","fields":[{"name":"x","type":"int"}]}`},
			ref:  `{"type":"record","name":"Outer","namespace":"a.b","fields":[{"name":"i","type":"Inner"}]}`,
			inline: `{"type":"record","name":"Outer","namespace":"a.b","fields":[{"name":"i","type":` +
				`{"type":"record","name":"Inner","namespace":"a.b","fields":[{"name":"x","type":"int"}]}}]}`,
		},
		{
			// T has a field in the flat form, which defines the fixed N.
			name:   "flat-field",
			defs:   []string{`{"type":"record","name":"T","fields":[{"name":"N","type":"fixed","size":4}]}`},
			ref:    `{"type":"record","name":"R","fields":[{"name":"a","type":"T"},{"name":"b","type":"N"}]}`,
			inline: `{"type":"record","name":"R","fields":[{"name":"a","type":{"type":"record","name":"T","fields":[{"name":"N","type":"fixed","size":4}]}},{"name":"b","type":"N"}]}`,
		},
		{
			name:   "forward-reference",
			defs:   []string{`{"type":"fixed","name":"A","size":1}`},
			ref:    `{"type":"record","name":"R","fields":[{"name":"x","type":"B"},{"name":"a","type":"A"},{"name":"b","type":{"type":"fixed","name":"B","size":2}}]}`,
			inline: `{"type":"record","name":"R","fields":[{"name":"x","type":"B"},{"name":"a","type":{"type":"fixed","name":"A","size":1}},{"name":"b","type":{"type":"fixed","name":"B","size":2}}]}`,
			str:    `{"name":"x","type":"B"}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var c avro.SchemaCache
			for _, d := range tc.defs {
				if _, err := c.Parse(d); err != nil {
					t.Fatalf("register %s: %v", d, err)
				}
			}
			viaCache, err := c.Parse(tc.ref)
			if err != nil {
				t.Fatalf("parse ref via cache: %v", err)
			}
			inline := avro.MustParse(tc.inline)
			if string(viaCache.Canonical()) != string(inline.Canonical()) {
				t.Errorf("Canonical diverges:\n cache : %s\n inline: %s", viaCache.Canonical(), inline.Canonical())
			}
			if string(viaCache.Fingerprint(avro.NewRabin())) != string(inline.Fingerprint(avro.NewRabin())) {
				t.Errorf("Fingerprint diverges")
			}
			if _, err := avro.Parse(string(viaCache.Canonical())); err != nil {
				t.Errorf("Parse(cache.Canonical()) FAILS: %v", err)
			}
			root := viaCache.Root()
			if _, err := root.Schema(); err != nil {
				t.Errorf("Root().Schema() FAILS: %v", err)
			}
			if !strings.Contains(viaCache.String(), tc.str) {
				t.Errorf("String() %s does not contain %s", viaCache.String(), tc.str)
			}
		})
	}
}

// TestRegression_SchemaCacheTransitiveRefs pins transitive cross-parse
// references: C to B to A, each defined in its own Parse. C's self-contained
// form must inline B (which itself inlines A), matching the fully-inline
// schema.
func TestRegression_SchemaCacheTransitiveRefs(t *testing.T) {
	var c avro.SchemaCache
	aDef := `{"type":"record","name":"A","fields":[{"name":"x","type":"int"}]}`
	bDef := `{"type":"record","name":"B","fields":[{"name":"a","type":"A"}]}`
	if _, err := c.Parse(aDef); err != nil {
		t.Fatalf("A: %v", err)
	}
	if _, err := c.Parse(bDef); err != nil {
		t.Fatalf("B: %v", err)
	}
	viaCache, err := c.Parse(`{"type":"record","name":"C","fields":[{"name":"b","type":"B"}]}`)
	if err != nil {
		t.Fatalf("C: %v", err)
	}
	inline := avro.MustParse(`{"type":"record","name":"C","fields":[{"name":"b","type":` +
		`{"type":"record","name":"B","fields":[{"name":"a","type":` +
		`{"type":"record","name":"A","fields":[{"name":"x","type":"int"}]}}]}}]}`)
	if string(viaCache.Canonical()) != string(inline.Canonical()) {
		t.Errorf("transitive Canonical diverges:\n cache : %s\n inline: %s", viaCache.Canonical(), inline.Canonical())
	}
	if string(viaCache.Fingerprint(avro.NewRabin())) != string(inline.Fingerprint(avro.NewRabin())) {
		t.Errorf("transitive Fingerprint diverges")
	}
	if _, err := avro.Parse(string(viaCache.Canonical())); err != nil {
		t.Errorf("Parse(transitive cache.Canonical()) FAILS: %v", err)
	}
}

// TestMatrix_SchemaCacheCrossNamespaceSplice pins that splicing an inherited
// definition preserves its resolved namespace regardless of the enclosing
// namespace at the reference site. A definition that inherited its namespace is
// stored with no explicit "namespace". Splicing it verbatim into a different
// scope re-inherits that scope and resolves to the wrong fullname. That is a
// self-contained but *wrong* form, whose canonical and fingerprint silently
// diverge from the wire schema. Stored definitions therefore carry an explicit
// namespace.
func TestMatrix_SchemaCacheCrossNamespaceSplice(t *testing.T) {
	cases := []struct {
		name   string
		defs   []string
		ref    string
		inline string
		value  any
		text   string // what String writes, if set: only Mid names its namespace
	}{
		{
			name:   "inherited-ns-referenced-from-other-ns",
			defs:   []string{`{"type":"record","name":"P","namespace":"com.a","fields":[{"name":"inner","type":{"type":"record","name":"Inner","fields":[{"name":"x","type":"int"}]}}]}`},
			ref:    `{"type":"record","name":"Q","namespace":"com.b","fields":[{"name":"y","type":"com.a.Inner"}]}`,
			inline: `{"type":"record","name":"Q","namespace":"com.b","fields":[{"name":"y","type":{"type":"record","name":"Inner","namespace":"com.a","fields":[{"name":"x","type":"int"}]}}]}`,
			value:  map[string]any{"y": map[string]any{"x": int32(1)}},
		},
		{
			name:   "null-ns-referenced-from-namespaced",
			defs:   []string{`{"type":"record","name":"X","fields":[{"name":"v","type":"int"}]}`},
			ref:    `{"type":"record","name":"Q","namespace":"com.b","fields":[{"name":"x","type":"X"}]}`,
			inline: `{"type":"record","name":"Q","namespace":"com.b","fields":[{"name":"x","type":{"type":"record","name":"X","namespace":"","fields":[{"name":"v","type":"int"}]}}]}`,
			value:  map[string]any{"x": map[string]any{"v": int32(2)}},
		},
		{
			name:   "deep-inherited-chain-into-other-ns",
			defs:   []string{`{"type":"record","name":"Root","namespace":"x.y","fields":[{"name":"m","type":{"type":"record","name":"Mid","fields":[{"name":"l","type":{"type":"record","name":"Leaf","fields":[{"name":"z","type":"int"}]}}]}}]}`},
			ref:    `{"type":"record","name":"Q","namespace":"other","fields":[{"name":"mid","type":"x.y.Mid"}]}`,
			inline: `{"type":"record","name":"Q","namespace":"other","fields":[{"name":"mid","type":{"type":"record","name":"Mid","namespace":"x.y","fields":[{"name":"l","type":{"type":"record","name":"Leaf","namespace":"x.y","fields":[{"name":"z","type":"int"}]}}]}}]}`,
			value:  map[string]any{"mid": map[string]any{"l": map[string]any{"z": int32(4)}}},
			text:   `{"fields":[{"name":"mid","type":{"fields":[{"name":"l","type":{"fields":[{"name":"z","type":"int"}],"name":"Leaf","type":"record"}}],"name":"Mid","namespace":"x.y","type":"record"}}],"name":"Q","namespace":"other","type":"record"}`,
		},
		{
			name:   "recursive-inherited-ns-into-other-ns",
			defs:   []string{`{"type":"record","name":"Holder","namespace":"r.s","fields":[{"name":"node","type":{"type":"record","name":"Node","fields":[{"name":"next","type":["null","Node"]},{"name":"v","type":"int"}]}}]}`},
			ref:    `{"type":"record","name":"W","namespace":"diff","fields":[{"name":"head","type":"r.s.Node"}]}`,
			inline: `{"type":"record","name":"W","namespace":"diff","fields":[{"name":"head","type":{"type":"record","name":"Node","namespace":"r.s","fields":[{"name":"next","type":["null","Node"]},{"name":"v","type":"int"}]}}]}`,
			value:  map[string]any{"head": map[string]any{"next": nil, "v": int32(8)}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var c avro.SchemaCache
			for _, d := range tc.defs {
				if _, err := c.Parse(d); err != nil {
					t.Fatalf("register %q: %v", d, err)
				}
			}
			viaCache, err := c.Parse(tc.ref)
			if err != nil {
				t.Fatalf("parse ref via cache: %v", err)
			}
			inline := avro.MustParse(tc.inline)

			// Control: identical wire confirms the node tree resolved the same
			// fullnames, so canonical/fingerprint must match too.
			wc, errc := viaCache.Encode(tc.value)
			wi, erri := inline.Encode(tc.value)
			if errc != nil || erri != nil {
				t.Fatalf("encode err: cache=%v inline=%v", errc, erri)
			}
			if fmt.Sprintf("%x", wc) != fmt.Sprintf("%x", wi) {
				t.Fatalf("control wire mismatch:\n cache=%x\n inline=%x", wc, wi)
			}
			if string(viaCache.Canonical()) != string(inline.Canonical()) {
				t.Errorf("Canonical diverges:\n cache : %s\n inline: %s", viaCache.Canonical(), inline.Canonical())
			}
			if string(viaCache.Fingerprint(avro.NewRabin())) != string(inline.Fingerprint(avro.NewRabin())) {
				t.Errorf("Fingerprint diverges (namespace lost on splice)")
			}
			if _, err := avro.Parse(string(viaCache.Canonical())); err != nil {
				t.Errorf("Parse(cache.Canonical()) FAILS: %v\n  %s", err, viaCache.Canonical())
			}
			if tc.text != "" && viaCache.String() != tc.text {
				t.Errorf("String:\n got:  %s\n want: %s", viaCache, tc.text)
			}
		})
	}
}

// The three reference spellings of the same schema, bare string, sole-key
// wrapper, and props-carrying wrapper, must produce identical canonical bytes.
// Canonical form strips props and resolves references, so spelling cannot be
// identity.
func TestRegression_WrappedRefSpellingsCanonicalInvariant(t *testing.T) {
	t.Parallel()
	def := `{"type":"record","name":"R","fields":[{"name":"x","type":"int"}]}`
	use := func(ref string) string {
		return `{"type":"record","name":"Top","fields":[{"name":"a","type":` + ref + `}]}`
	}
	canonical := func(ref string) string {
		var c avro.SchemaCache
		if _, err := c.Parse(def); err != nil {
			t.Fatalf("parse def: %v", err)
		}
		s, err := c.Parse(use(ref))
		if err != nil {
			t.Fatalf("parse use %s: %v", ref, err)
		}
		return string(s.Canonical())
	}
	bare := canonical(`"R"`)
	sole := canonical(`{"type":"R"}`)
	props := canonical(`{"type":"R","foo":1}`)
	if bare != sole || bare != props {
		t.Errorf("canonical bytes differ across reference spellings:\n bare:  %s\n sole:  %s\n props: %s", bare, sole, props)
	}

	// A wrapper with one more key is a reference unless the key defines a
	// type: a key with an empty body defines nothing. Where Parse takes the
	// wrapper for a reference, Root's node for it is a reference too, and its
	// own Schema is the definition.
	wantDef := string(avro.MustParse(def).Canonical())
	for _, c := range []struct {
		extra   string
		defines bool // Parse takes the object for a definition, and refuses it
	}{
		{`"doc":""`, false}, {`"doc":"d"`, false}, {`"aliases":[]`, false}, {`"aliases":["q"]`, false},
		{`"namespace":""`, false}, {`"namespace":"n"`, false}, {`"logicalType":""`, false}, {`"logicalType":"x"`, false},
		{`"precision":0`, false}, {`"scale":0`, false}, {`"precision":4,"scale":1`, false},
		{`"default":"A"`, false}, {`"order":"ascending"`, false}, {`"custom":1`, false},
		{`"name":""`, false}, {`"symbols":[]`, false}, {`"fields":[]`, false}, {`"symbols":null`, false}, {`"fields":null`, false},
		{`"symbols":[],"fields":[],"name":"","doc":"d","custom":1`, false},
		{`"symbols":["a"]`, true}, {`"fields":[{"name":"z","type":"int"}]`, true},
		{`"size":0`, true}, {`"size":4`, true}, {`"items":"int"`, true}, {`"values":"int"`, true},
	} {
		ref := `{"type":"R",` + c.extra + `}`
		s, err := avro.Parse(`{"type":"record","name":"Top","fields":[{"name":"d","type":` + def + `},{"name":"a","type":` + ref + `}]}`)
		if c.defines {
			if err == nil {
				t.Errorf("%s: Parse took a wrapper with a key that defines a type", ref)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", ref, err)
			continue
		}
		if got := canonical(ref); got != bare {
			t.Errorf("%s: canonical %s, want the bare reference's %s", ref, got, bare)
		}
		root := s.Root()
		if ns, err := root.Fields[1].Type.Schema(); err != nil || string(ns.Canonical()) != wantDef {
			t.Errorf("%s: the node's Schema is %v, %v; want the definition %s", ref, ns, err, wantDef)
		}
		if rs, err := root.Schema(); err != nil || string(rs.Canonical()) != string(s.Canonical()) {
			t.Errorf("%s: the root's Schema is %v, %v; want %s", ref, rs, err, s.Canonical())
		}
	}
}

// ---------- cache_overlap_test.go ----------

// TestMatrix_SchemaCacheOverlappingSpliceDefs pins self-containment when two
// cache-inherited references carry overlapping definitions. Each cached
// definition is stored self-contained. A schema referencing two types that
// share a transitive type (the diamond A over {B,C} over D) would then, with a
// naive splice, define the shared name twice. The splice must keep the first
// definition and rewrite later occurrences to name references, exactly as the
// parser's node tree shares one resolved type and as Java's toString emits via
// writeNameRef.
func TestMatrix_SchemaCacheOverlappingSpliceDefs(t *testing.T) {
	cases := []struct {
		name   string
		defs   []string // parsed into the cache first, in order
		ref    string   // the schema under test (cache-built)
		inline string   // logically-identical self-contained twin
		val    map[string]any
	}{
		{
			// Diamond with a shared record: D defined once (inside the first
			// reference's splice), referenced from the second.
			name: "diamond_record",
			defs: []string{
				`{"type":"record","name":"x.D","fields":[{"name":"n","type":"int"}]}`,
				`{"type":"record","name":"x.B","fields":[{"name":"d","type":"x.D"}]}`,
				`{"type":"record","name":"x.C","fields":[{"name":"d","type":"x.D"}]}`,
			},
			ref: `{"type":"record","name":"x.A","fields":[{"name":"b","type":"x.B"},{"name":"c","type":"x.C"}]}`,
			inline: `{"type":"record","name":"x.A","fields":[
				{"name":"b","type":{"type":"record","name":"x.B","fields":[
					{"name":"d","type":{"type":"record","name":"x.D","fields":[{"name":"n","type":"int"}]}}]}},
				{"name":"c","type":{"type":"record","name":"x.C","fields":[{"name":"d","type":"x.D"}]}}]}`,
			val: map[string]any{
				"b": map[string]any{"d": map[string]any{"n": 1}},
				"c": map[string]any{"d": map[string]any{"n": 2}},
			},
		},
		{
			// The mechanism is kind-agnostic: shared enum.
			name: "diamond_enum",
			defs: []string{
				`{"type":"enum","name":"x.D","symbols":["A","B"]}`,
				`{"type":"record","name":"x.B","fields":[{"name":"d","type":"x.D"}]}`,
				`{"type":"record","name":"x.C","fields":[{"name":"d","type":"x.D"}]}`,
			},
			ref: `{"type":"record","name":"x.A","fields":[{"name":"b","type":"x.B"},{"name":"c","type":"x.C"}]}`,
			inline: `{"type":"record","name":"x.A","fields":[
				{"name":"b","type":{"type":"record","name":"x.B","fields":[
					{"name":"d","type":{"type":"enum","name":"x.D","symbols":["A","B"]}}]}},
				{"name":"c","type":{"type":"record","name":"x.C","fields":[{"name":"d","type":"x.D"}]}}]}`,
			val: map[string]any{
				"b": map[string]any{"d": "A"},
				"c": map[string]any{"d": "B"},
			},
		},
		{
			// Shared fixed.
			name: "diamond_fixed",
			defs: []string{
				`{"type":"fixed","name":"x.D","size":2}`,
				`{"type":"record","name":"x.B","fields":[{"name":"d","type":"x.D"}]}`,
				`{"type":"record","name":"x.C","fields":[{"name":"d","type":"x.D"}]}`,
			},
			ref: `{"type":"record","name":"x.A","fields":[{"name":"b","type":"x.B"},{"name":"c","type":"x.C"}]}`,
			inline: `{"type":"record","name":"x.A","fields":[
				{"name":"b","type":{"type":"record","name":"x.B","fields":[
					{"name":"d","type":{"type":"fixed","name":"x.D","size":2}}]}},
				{"name":"c","type":{"type":"record","name":"x.C","fields":[{"name":"d","type":"x.D"}]}}]}`,
			val: map[string]any{
				"b": map[string]any{"d": []byte("xy")},
				"c": map[string]any{"d": []byte("zw")},
			},
		},
		{
			// Null-namespace diamond: the duplicate's rewrite must emit a bare
			// short-name reference (the only spelling a null-namespace type has).
			name: "diamond_null_namespace",
			defs: []string{
				`{"type":"record","name":"D","fields":[{"name":"n","type":"int"}]}`,
				`{"type":"record","name":"B","fields":[{"name":"d","type":"D"}]}`,
				`{"type":"record","name":"C","fields":[{"name":"d","type":"D"}]}`,
			},
			ref: `{"type":"record","name":"A","fields":[{"name":"b","type":"B"},{"name":"c","type":"C"}]}`,
			inline: `{"type":"record","name":"A","fields":[
				{"name":"b","type":{"type":"record","name":"B","fields":[
					{"name":"d","type":{"type":"record","name":"D","fields":[{"name":"n","type":"int"}]}}]}},
				{"name":"c","type":{"type":"record","name":"C","fields":[{"name":"d","type":"D"}]}}]}`,
			val: map[string]any{
				"b": map[string]any{"d": map[string]any{"n": 1}},
				"c": map[string]any{"d": map[string]any{"n": 2}},
			},
		},
		{
			// A nested type referenced *before* the container whose definition
			// carries it: the standalone splice lands first, so the copy inside
			// the container's splice is the duplicate.
			name: "nested_ref_before_container",
			defs: []string{
				`{"type":"record","name":"x.Outer","fields":[{"name":"i","type":{"type":"record","name":"Inner","fields":[{"name":"n","type":"int"}]}}]}`,
			},
			ref: `{"type":"record","name":"x.Wrap","fields":[{"name":"f1","type":"x.Inner"},{"name":"f2","type":"x.Outer"}]}`,
			inline: `{"type":"record","name":"x.Wrap","fields":[
				{"name":"f1","type":{"type":"record","name":"x.Inner","fields":[{"name":"n","type":"int"}]}},
				{"name":"f2","type":{"type":"record","name":"x.Outer","fields":[{"name":"i","type":"x.Inner"}]}}]}`,
			val: map[string]any{
				"f1": map[string]any{"n": 1},
				"f2": map[string]any{"i": map[string]any{"n": 2}},
			},
		},
		{
			// Control: container referenced first, so the nested definition
			// arrives with it and the later standalone reference stays
			// bare.
			name: "container_ref_before_nested",
			defs: []string{
				`{"type":"record","name":"x.Outer","fields":[{"name":"i","type":{"type":"record","name":"Inner","fields":[{"name":"n","type":"int"}]}}]}`,
			},
			ref: `{"type":"record","name":"x.Wrap","fields":[{"name":"f2","type":"x.Outer"},{"name":"f1","type":"x.Inner"}]}`,
			inline: `{"type":"record","name":"x.Wrap","fields":[
				{"name":"f2","type":{"type":"record","name":"x.Outer","fields":[
					{"name":"i","type":{"type":"record","name":"x.Inner","fields":[{"name":"n","type":"int"}]}}]}},
				{"name":"f1","type":"x.Inner"}]}`,
			val: map[string]any{
				"f1": map[string]any{"n": 1},
				"f2": map[string]any{"i": map[string]any{"n": 2}},
			},
		},
		{
			// A flat-form ("linkedin/goavro") field definition arriving as the
			// duplicate: the field must rewrite to normal form with a name
			// reference (a field object cannot be replaced by a bare string).
			name: "flat_form_duplicate",
			defs: []string{
				// H's flat field both defines x.B and registers it in the
				// cache (the def store captures the lifted form), so a later
				// schema can reference x.B standalone and through x.H.
				`{"type":"record","name":"x.H","fields":[{"name":"B","type":"record","fields":[{"name":"v","type":"int"}]}]}`,
			},
			ref: `{"type":"record","name":"x.Wrap","fields":[{"name":"f1","type":"x.B"},{"name":"f2","type":"x.H"}]}`,
			inline: `{"type":"record","name":"x.Wrap","fields":[
				{"name":"f1","type":{"type":"record","name":"x.B","fields":[{"name":"v","type":"int"}]}},
				{"name":"f2","type":{"type":"record","name":"x.H","fields":[{"name":"B","type":"x.B"}]}}]}`,
			val: map[string]any{
				"f1": map[string]any{"v": 1},
				"f2": map[string]any{"B": map[string]any{"v": 2}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var c avro.SchemaCache
			for i, d := range tc.defs {
				if _, err := c.Parse(d); err != nil {
					t.Fatalf("parse def %d: %v", i, err)
				}
			}
			s, err := c.Parse(tc.ref)
			if err != nil {
				t.Fatalf("parse referencing schema: %v", err)
			}
			inline, err := avro.Parse(tc.inline)
			if err != nil {
				t.Fatalf("parse inline twin: %v", err)
			}
			assertSelfContained(t, s, inline, tc.val)
		})
	}
}

// TestMatrix_SchemaCacheSpliceCascade pins that a self-contained schema
// built from overlapping splices is itself a usable cache definition. A later
// parse referencing it splices the coherent definition and stays
// self-contained. Without the duplicate-definition rewrite the diamond's failed
// rebuild records a dangling definition into the cache's def store, cascading
// the breakage into every downstream referencing schema.
func TestMatrix_SchemaCacheSpliceCascade(t *testing.T) {
	var c avro.SchemaCache
	for i, d := range []string{
		`{"type":"record","name":"x.D","fields":[{"name":"n","type":"int"}]}`,
		`{"type":"record","name":"x.B","fields":[{"name":"d","type":"x.D"}]}`,
		`{"type":"record","name":"x.C","fields":[{"name":"d","type":"x.D"}]}`,
		`{"type":"record","name":"x.A","fields":[{"name":"b","type":"x.B"},{"name":"c","type":"x.C"}]}`,
	} {
		if _, err := c.Parse(d); err != nil {
			t.Fatalf("parse def %d: %v", i, err)
		}
	}
	e, err := c.Parse(`{"type":"record","name":"x.E","fields":[{"name":"a","type":"x.A"}]}`)
	if err != nil {
		t.Fatalf("parse E: %v", err)
	}
	inline, err := avro.Parse(`{"type":"record","name":"x.E","fields":[{"name":"a","type":
		{"type":"record","name":"x.A","fields":[
			{"name":"b","type":{"type":"record","name":"x.B","fields":[
				{"name":"d","type":{"type":"record","name":"x.D","fields":[{"name":"n","type":"int"}]}}]}},
			{"name":"c","type":{"type":"record","name":"x.C","fields":[{"name":"d","type":"x.D"}]}}]}}]}`)
	if err != nil {
		t.Fatalf("parse inline twin: %v", err)
	}
	assertSelfContained(t, e, inline, map[string]any{
		"a": map[string]any{
			"b": map[string]any{"d": map[string]any{"n": 1}},
			"c": map[string]any{"d": map[string]any{"n": 2}},
		},
	})
}

// TestMatrix_SchemaCacheShortNameShadowNoMisbind pins that the
// duplicate-definition rewrite never emits a reference that would re-bind to a
// different type. A null-namespace type's only reference spelling is its bare
// short name, which the parser binds enclosing-namespace-first. So when a
// same-short-name namespaced type is defined earlier, rewriting the
// null-namespace duplicate to a bare reference silently re-binds it. The
// rewrite must decline in exactly that case. The forms may then stay
// non-self-contained, since the format has no absolute-reference spelling for
// null-namespace names and Java has the same limitation. They must never
// describe the wrong schema.
func TestMatrix_SchemaCacheShortNameShadowNoMisbind(t *testing.T) {
	var c avro.SchemaCache
	for i, d := range []string{
		// Null-namespace D, referenced from namespaced carriers F and G
		// (legal at their parse time: x.D does not exist yet, so the bare
		// "D" falls through to the null-namespace type).
		`{"type":"record","name":"D","fields":[{"name":"n","type":"int"}]}`,
		`{"type":"record","name":"x.F","fields":[{"name":"d","type":"D"}]}`,
		`{"type":"record","name":"x.G","fields":[{"name":"d","type":"D"}]}`,
		// A different type that shadows D's short name inside namespace x.
		`{"type":"record","name":"x.D","fields":[{"name":"z","type":"string"}]}`,
	} {
		if _, err := c.Parse(d); err != nil {
			t.Fatalf("parse def %d: %v", i, err)
		}
	}
	// p splices x.D first (registering its name), then f and g each carry the
	// null-namespace D definition: the duplicate inside g's splice cannot be
	// rewritten to "D" (it would re-bind to x.D at that position).
	a, err := c.Parse(`{"type":"record","name":"x.A","fields":[
		{"name":"p","type":"x.D"},
		{"name":"f","type":"x.F"},
		{"name":"g","type":"x.G"}]}`)
	if err != nil {
		t.Fatalf("parse A: %v", err)
	}

	val := map[string]any{
		"p": map[string]any{"z": "s"},
		"f": map[string]any{"d": map[string]any{"n": 1}},
		"g": map[string]any{"d": map[string]any{"n": 2}},
	}
	wire, err := a.Encode(val)
	if err != nil {
		t.Fatalf("wire path must be unaffected: %v", err)
	}
	var decoded any
	if _, err := a.Decode(wire, &decoded); err != nil {
		t.Fatalf("wire decode: %v", err)
	}

	// The correct schema here has no self-contained JSON spelling. The
	// null-namespace D inside g's subtree can only be written as a second
	// definition (duplicate, rejected) or as the bare reference "D", which
	// re-binds to x.D at that position. The metadata forms are therefore allowed
	// to stay non-self-contained, but if they do re-parse they must describe the
	// same schema the wire codec implements. A rewrite emitting the bare "D"
	// re-parses with g.d bound to x.D and fails this value-level check.
	if reparsed, err := avro.Parse(a.String()); err == nil {
		wire2, err := reparsed.Encode(val)
		if err != nil {
			t.Errorf("String() re-parses but rejects a value the wire codec accepts (mis-bound short-name reference): %v", err)
		} else if string(wire2) != string(wire) {
			t.Errorf("String() re-parses but produces different wire bytes for the same value (mis-bound short-name reference)")
		}
	}
}

// TestMatrix_SchemaCacheWrappedFormCrossParseRefSelfContains pins that a
// cross-parse reference spelled {"type":"X"} self-contains exactly like the
// bare "X". Both are documented-accepted spellings, including for forward refs.
// The splice replaces the whole wrapped object with the definition. Recursing
// into the "type" value instead produces the invalid {"type":{X-def}}, failing
// the rebuild Parse and falling the metadata back to a dangling reference. The
// oracle is the inline-defined twin, crossed over every nesting position.
func TestMatrix_SchemaCacheWrappedFormCrossParseRefSelfContains(t *testing.T) {
	const xDef = `{"type":"record","name":"X","fields":[{"name":"n","type":"int"}]}`
	cases := []struct {
		name    string
		wrapped string // Y referencing X via {"type":"X"}, cache-built after X
		inline  string // logically-identical twin with X defined inline
		val     map[string]any
	}{
		{
			name:    "field",
			wrapped: `{"type":"record","name":"Y","fields":[{"name":"f","type":{"type":"X"}}]}`,
			inline:  `{"type":"record","name":"Y","fields":[{"name":"f","type":` + xDef + `}]}`,
			val:     map[string]any{"f": map[string]any{"n": int32(5)}},
		},
		{
			name:    "union_branch",
			wrapped: `{"type":"record","name":"Y","fields":[{"name":"f","type":["null",{"type":"X"}]}]}`,
			inline:  `{"type":"record","name":"Y","fields":[{"name":"f","type":["null",` + xDef + `]}]}`,
			val:     map[string]any{"f": map[string]any{"n": int32(6)}},
		},
		{
			name:    "array_items",
			wrapped: `{"type":"record","name":"Y","fields":[{"name":"f","type":{"type":"array","items":{"type":"X"}}}]}`,
			inline:  `{"type":"record","name":"Y","fields":[{"name":"f","type":{"type":"array","items":` + xDef + `}}]}`,
			val:     map[string]any{"f": []any{map[string]any{"n": int32(7)}}},
		},
		{
			name:    "map_values",
			wrapped: `{"type":"record","name":"Y","fields":[{"name":"f","type":{"type":"map","values":{"type":"X"}}}]}`,
			inline:  `{"type":"record","name":"Y","fields":[{"name":"f","type":{"type":"map","values":` + xDef + `}}]}`,
			val:     map[string]any{"f": map[string]any{"k": map[string]any{"n": int32(8)}}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &avro.SchemaCache{}
			if _, err := c.Parse(xDef); err != nil {
				t.Fatalf("parse X into cache: %v", err)
			}
			y, err := c.Parse(tc.wrapped)
			if err != nil {
				t.Fatalf("parse wrapped Y: %v", err)
			}
			twin := avro.MustParse(tc.inline)

			// The wire codec is the logical-identity anchor; match it to the twin.
			wire, err := y.Encode(tc.val)
			if err != nil {
				t.Fatalf("Y.Encode: %v", err)
			}
			twinWire, err := twin.Encode(tc.val)
			if err != nil {
				t.Fatalf("twin.Encode: %v", err)
			}
			if string(wire) != string(twinWire) {
				t.Errorf("wrapped-form wire != inline-twin wire")
			}

			// Self-containment: String()/Canonical() must re-parse and match the
			// twin's canonical form + fingerprint (the surfaces the bug broke).
			if _, err := avro.Parse(y.String()); err != nil {
				t.Errorf("Parse(Y.String()) failed (dangling metadata): %v\n  %s", err, y.String())
			}
			if _, err := avro.Parse(string(y.Canonical())); err != nil {
				t.Errorf("Parse(Y.Canonical()) failed (dangling metadata): %v\n  %s", err, y.Canonical())
			}
			// Canonical-form equality is the fingerprint surface (the Rabin/SHA
			// fingerprint is a hash of these bytes), so matching the inline twin
			// here pins the SOE / schema-registry interop the bug broke.
			if string(y.Canonical()) != string(twin.Canonical()) {
				t.Errorf("wrapped-form Canonical != inline-twin Canonical:\n got:  %s\n want: %s", y.Canonical(), twin.Canonical())
			}
		})
	}

	// Boundary-1 control: the bare-string form already self-contains and must
	// stay correct.
	t.Run("bare_form_control", func(t *testing.T) {
		c := &avro.SchemaCache{}
		if _, err := c.Parse(xDef); err != nil {
			t.Fatalf("parse X: %v", err)
		}
		y, err := c.Parse(`{"type":"record","name":"Y2","fields":[{"name":"f","type":"X"}]}`)
		if err != nil {
			t.Fatalf("parse bare Y2: %v", err)
		}
		if _, err := avro.Parse(y.String()); err != nil {
			t.Errorf("control: Parse(bare Y2.String()) must succeed: %v", err)
		}
	})

	// A type referencing the same cached type twice via the wrapped form. The
	// first occurrence inlines X's definition. A later wrapped occurrence
	// resolves to an already-inlined type and so does not splice. Its wrapper
	// must collapse to the bare "X" the inline twin carries, or {"type":"X"}
	// survives in String() where the canonical bare reference belongs.
	// Single-reference cases can never reach this later-occurrence path.
	t.Run("repeated_ref_collapses_in_string", func(t *testing.T) {
		c := &avro.SchemaCache{}
		if _, err := c.Parse(xDef); err != nil {
			t.Fatalf("parse X: %v", err)
		}
		y, err := c.Parse(`{"type":"record","name":"Y3","fields":[{"name":"f1","type":{"type":"X"}},{"name":"f2","type":{"type":"X"}}]}`)
		if err != nil {
			t.Fatalf("parse wrapped Y3: %v", err)
		}
		twin := avro.MustParse(`{"type":"record","name":"Y3","fields":[{"name":"f1","type":` + xDef + `},{"name":"f2","type":"X"}]}`)

		// The surviving-wrapper signature is the value {"type":"X"} (a wrapped
		// name reference). f1 inlines X's full record definition, whose "type" is
		// "record" and whose only "X" is "name":"X". f2's bare reference is the
		// string "X", so {"type":"X"} appears nowhere unless a wrapper survived
		// the rebuild.
		if strings.Contains(y.String(), `{"type":"X"}`) {
			t.Errorf("String() kept a wrapped {\"type\":\"X\"} reference; the later occurrence must collapse to bare \"X\":\n  %s", y.String())
		}
		if !strings.Contains(y.String(), `"name":"X"`) {
			t.Errorf("String() lost X's inlined definition entirely:\n  %s", y.String())
		}
		// Wire (logical-identity anchor) and Canonical/fingerprint must match the
		// inline twin; String is the surface a surviving wrapper breaks.
		val := map[string]any{"f1": map[string]any{"n": int32(1)}, "f2": map[string]any{"n": int32(2)}}
		yw, err := y.Encode(val)
		if err != nil {
			t.Fatalf("Y3.Encode: %v", err)
		}
		tw, err := twin.Encode(val)
		if err != nil {
			t.Fatalf("twin.Encode: %v", err)
		}
		if string(yw) != string(tw) {
			t.Errorf("wrapped repeated-ref wire != inline-twin wire")
		}
		if string(y.Canonical()) != string(twin.Canonical()) {
			t.Errorf("Canonical diverges:\n got:  %s\n want: %s", y.Canonical(), twin.Canonical())
		}
		if _, err := avro.Parse(y.String()); err != nil {
			t.Errorf("Parse(Y3.String()) must succeed: %v\n  %s", err, y.String())
		}
	})
}

// TestMatrix_SpliceWrapperReservedKeyMerge drives the splice merge's
// reserved-key routing with wrapper props on cached definitions. A wrapper key
// the def's kind/logical consumes never survives the splice, matching Java's
// reference arms. An unconsumed key merges onto the definition as an ordinary
// custom property, definition-wins on collision. The decimal def omits "scale"
// on purpose: a consumed wrapper "scale" must be dropped by the routing, not
// masked by the def-wins presence check.
func TestMatrix_SpliceWrapperReservedKeyMerge(t *testing.T) {
	plainDef := `{"type":"fixed","name":"F","size":4}`
	decimalDef := `{"type":"fixed","name":"D","size":4,"logicalType":"decimal","precision":2}`

	cases := []struct {
		name    string
		def     string
		wrapper string
		check   func(t *testing.T, n avro.SchemaNode)
	}{
		{
			"custom-prop-on-both-definition-wins",
			`{"type":"fixed","name":"F","size":4,"my.k":"def"}`,
			`{"type":"F","my.k":"use","my.z":"z"}`,
			func(t *testing.T, n avro.SchemaNode) {
				if got := n.Props["my.k"]; got != "def" {
					t.Errorf("Props[my.k] = %#v; want the definition's \"def\"", got)
				}
				if got := n.Props["my.z"]; got != "z" {
					t.Errorf("Props[my.z] = %#v; want the wrapper's \"z\" merged", got)
				}
			},
		},
		{
			"nonstring-logicaltype-numeric-merges",
			plainDef,
			`{"type":"F","logicalType":123}`,
			func(t *testing.T, n avro.SchemaNode) {
				if got := n.Props["logicalType"]; got != int64(123) {
					t.Errorf("Props[logicalType] = %#v; want int64(123) merged as ordinary prop", got)
				}
				if n.LogicalType != "" {
					t.Errorf("non-string logicalType activated: %q", n.LogicalType)
				}
			},
		},
		{
			"nonstring-logicaltype-null-merges",
			plainDef,
			`{"type":"F","logicalType":null}`,
			func(t *testing.T, n avro.SchemaNode) {
				if got, ok := n.Props["logicalType"]; !ok || got != nil {
					t.Errorf("Props[logicalType] = %#v (present=%v); want JSON null merged as nil prop", got, ok)
				}
			},
		},
		{
			"string-logicaltype-consumed-drops",
			plainDef,
			`{"type":"F","logicalType":"decimal"}`,
			func(t *testing.T, n avro.SchemaNode) {
				if got, ok := n.Props["logicalType"]; ok {
					t.Errorf("consumed usage-site logicalType survived the splice as a prop: %#v", got)
				}
				if n.LogicalType != "" {
					t.Errorf("usage-site logicalType activated on the def: %q", n.LogicalType)
				}
			},
		},
		{
			"unconsumed-precision-valid-merges",
			plainDef,
			`{"type":"F","precision":3}`,
			func(t *testing.T, n avro.SchemaNode) {
				if got := n.Props["precision"]; got != int64(3) {
					t.Errorf("Props[precision] = %#v; want int64(3)", got)
				}
				if n.Precision != 0 {
					t.Errorf("unconsumed precision landed structurally: %d", n.Precision)
				}
			},
		},
		{
			"unconsumed-precision-malformed-merges-verbatim",
			plainDef,
			`{"type":"F","precision":"x"}`,
			func(t *testing.T, n avro.SchemaNode) {
				if got := n.Props["precision"]; got != "x" {
					t.Errorf("Props[precision] = %#v; want verbatim \"x\"", got)
				}
				if n.Precision != 0 {
					t.Errorf("malformed precision landed structurally: %d", n.Precision)
				}
			},
		},
		{
			"consumed-scale-malformed-drops",
			decimalDef,
			`{"type":"D","scale":"bogus"}`,
			func(t *testing.T, n avro.SchemaNode) {
				if got, ok := n.Props["scale"]; ok {
					t.Errorf("consumed usage-site scale survived the splice as a prop: %#v", got)
				}
				if n.Scale != 0 {
					t.Errorf("usage-site scale mutated the def: Scale = %d; want spec-default 0", n.Scale)
				}
			},
		},
		{
			"consumed-scale-valid-drops-def-wins",
			decimalDef,
			`{"type":"D","scale":1}`,
			func(t *testing.T, n avro.SchemaNode) {
				if got, ok := n.Props["scale"]; ok {
					t.Errorf("consumed usage-site scale survived the splice as a prop: %#v", got)
				}
				if n.Scale != 0 {
					t.Errorf("usage-site scale mutated the def: Scale = %d; want spec-default 0", n.Scale)
				}
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cache := &avro.SchemaCache{}
			if _, err := cache.Parse(c.def); err != nil {
				t.Fatalf("def Parse: %v", err)
			}
			s, err := cache.Parse(c.wrapper)
			if err != nil {
				t.Fatalf("wrapper Parse: %v", err)
			}
			n := s.Root()
			c.check(t, *n)

			// Wrapper props are metadata: the wire image is the def's own
			// ([]byte is the opaque carrier for both plain and decimal
			// fixed).
			def := avro.MustParse(c.def)
			got, err := s.Encode([]byte{1, 2, 3, 4})
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			want, err := def.Encode([]byte{1, 2, 3, 4})
			if err != nil {
				t.Fatalf("def Encode: %v", err)
			}
			if string(got) != string(want) {
				t.Errorf("wrapper props changed the wire: %x vs %x", got, want)
			}

			// The spliced, self-contained metadata tree must rebuild to a
			// schema that reparses and keeps the same routing.
			rb, err := n.Schema()
			if err != nil {
				t.Fatalf("Root().Schema() rebuild: %v", err)
			}
			c.check(t, *rb.Root())
		})
	}
}

// spliceStrayRoutedKeys is the shape-conditional reserved-key axis: keys with a
// SchemaNode structural field to land on. A stray placement then routes on
// whether its body parses as that key's schema shape, rather than on the key
// alone. It mirrors the parser's own strayRoutedKeys, and
// TestInvariant_StrayRoutedKeyAxisMirrorsTheSource reds if the source list
// changes. The three keys the older cells drive are *not* here: their binding
// turns on the value or the logical type, so each short-circuits first.
var spliceStrayRoutedKeys = []string{
	"items", "values", "fields", "symbols", "size", "name", "namespace", "aliases",
}

// spliceStrayOutcome is a cell's ruled verdict for a stray-routed key on a
// cached definition.
type spliceStrayOutcome string

const (
	// spliceReject: the wrapper carries a shape-OK structural attribute, so
	// it is no longer a bare reference object: the parse reads its "type"
	// as a kind name and fails before any splice runs. This is the parse
	// boundary that keeps a reference from being poisoned into a different
	// kind by a usage-site attribute.
	spliceReject spliceStrayOutcome = "reject"
	// spliceDrop: the definition's kind binds the key, so it is a consumed
	// usage-site attribute and dies at the splice, reaching neither Props
	// nor the definition's structural field.
	spliceDrop spliceStrayOutcome = "drop"
	// spliceMerge: the key is a stray on the definition's kind and its body
	// does not parse as the key's schema shape, so it is an ordinary custom
	// property and merges verbatim, asserted against the image the same
	// body takes under a non-reserved key.
	spliceMerge spliceStrayOutcome = "merge"
)

// spliceStrayBody is one body class per key. shapeOK parses as the key's
// schema shape; badElem is the right container with a wrong element; and
// badScalar is the wrong container entirely. The two bad classes are distinct
// arms of the shape decode, an array-valued key rejecting a non-array body
// before it ever inspects elements. Collapsing them would leave the container
// check unexercised.
type spliceStrayBody struct {
	class string
	json  string
}

var spliceStrayBodies = map[string][]spliceStrayBody{
	"items":     {{"shapeOK", `"int"`}, {"badElem", `[1]`}, {"badScalar", `123`}},
	"values":    {{"shapeOK", `"int"`}, {"badElem", `[1]`}, {"badScalar", `123`}},
	"fields":    {{"shapeOK", `[{"name":"f","type":"int"}]`}, {"badElem", `[1]`}, {"badScalar", `123`}},
	"symbols":   {{"shapeOK", `["A"]`}, {"badElem", `[1]`}, {"badScalar", `123`}},
	"size":      {{"shapeOK", `8`}, {"badScalar", `"x"`}},
	"name":      {{"shapeOK", `"nm"`}, {"badScalar", `12`}},
	"namespace": {{"shapeOK", `"ns"`}, {"badScalar", `12`}},
	"aliases":   {{"shapeOK", `["al"]`}, {"badElem", `[1]`}, {"badScalar", `12`}},
}

// spliceStrayDefs are the three named kinds a cached definition can be: the
// kind axis, which is what decides binding. Each kind binds a different subset
// of the stray-routed keys (size on fixed, symbols on enum, fields on record,
// and name/namespace/aliases on all three). A single kind would leave both
// sides of the binding split untested for most keys.
var spliceStrayDefs = []struct{ kind, schema string }{
	{"fixed", `{"type":"fixed","name":"F","size":4}`},
	{"enum", `{"type":"enum","name":"F","symbols":["A"]}`},
	{"record", `{"type":"record","name":"F","fields":[{"name":"x","type":"int"}]}`},
}

// spliceStrayRuling is the ruled outcome per (def kind, key, body class).
// Absent entries are spliceReject.
var spliceStrayRuling = map[string]spliceStrayOutcome{
	// fixed binds size / name / namespace / aliases.
	"fixed/items/badElem": spliceMerge, "fixed/items/badScalar": spliceMerge,
	"fixed/values/badElem": spliceMerge, "fixed/values/badScalar": spliceMerge,
	"fixed/fields/badElem": spliceMerge, "fixed/fields/badScalar": spliceMerge,
	"fixed/symbols/badElem": spliceMerge, "fixed/symbols/badScalar": spliceMerge,
	"fixed/size/badScalar":    spliceDrop,
	"fixed/name/badScalar":    spliceDrop,
	"fixed/namespace/shapeOK": spliceDrop, "fixed/namespace/badScalar": spliceDrop,
	"fixed/aliases/shapeOK": spliceDrop, "fixed/aliases/badElem": spliceDrop, "fixed/aliases/badScalar": spliceDrop,

	// enum binds symbols / name / namespace / aliases.
	"enum/items/badElem": spliceMerge, "enum/items/badScalar": spliceMerge,
	"enum/values/badElem": spliceMerge, "enum/values/badScalar": spliceMerge,
	"enum/fields/badElem": spliceMerge, "enum/fields/badScalar": spliceMerge,
	"enum/symbols/badElem": spliceDrop, "enum/symbols/badScalar": spliceDrop,
	"enum/size/badScalar":    spliceMerge,
	"enum/name/badScalar":    spliceDrop,
	"enum/namespace/shapeOK": spliceDrop, "enum/namespace/badScalar": spliceDrop,
	"enum/aliases/shapeOK": spliceDrop, "enum/aliases/badElem": spliceDrop, "enum/aliases/badScalar": spliceDrop,

	// record binds fields / name / namespace / aliases.
	"record/items/badElem": spliceMerge, "record/items/badScalar": spliceMerge,
	"record/values/badElem": spliceMerge, "record/values/badScalar": spliceMerge,
	"record/fields/badElem": spliceDrop, "record/fields/badScalar": spliceDrop,
	"record/symbols/badElem": spliceMerge, "record/symbols/badScalar": spliceMerge,
	"record/size/badScalar":    spliceMerge,
	"record/name/badScalar":    spliceDrop,
	"record/namespace/shapeOK": spliceDrop, "record/namespace/badScalar": spliceDrop,
	"record/aliases/shapeOK": spliceDrop, "record/aliases/badElem": spliceDrop, "record/aliases/badScalar": spliceDrop,
}

// TestMatrix_SpliceWrapperStrayRoutedKeyShape widens the wrapper-key axis onto
// the shape-conditional class. The older cells drive only keys settled before
// the routing reaches its shape question, leaving the splice's shape verdict
// unrun: the nil-verdict arm, the one call site with no recorded parse verdict
// to consult.
//
// The cross product is stray-routed key x definition kind x body class. Each
// cell is checked against an independent image rather than the routing's own
// answer. A merged body must equal what the same body becomes under a
// non-reserved key. Every cell must leave the definition's structural surface,
// wire image and canonical form untouched.
func TestMatrix_SpliceWrapperStrayRoutedKeyShape(t *testing.T) {
	t.Parallel()
	counts := map[spliceStrayOutcome]int{}
	shapeArms := map[string]int{}
	for _, d := range spliceStrayDefs {
		for _, key := range spliceStrayRoutedKeys {
			for _, body := range spliceStrayBodies[key] {
				cell := d.kind + "/" + key + "/" + body.class
				want, ok := spliceStrayRuling[cell]
				if !ok {
					want = spliceReject
				}
				t.Run(cell, func(t *testing.T) {
					wrapper := `{"type":"F","` + key + `":` + body.json + `}`
					cache := &avro.SchemaCache{}
					if _, err := cache.Parse(d.schema); err != nil {
						t.Fatalf("def Parse: %v", err)
					}
					s, err := cache.Parse(wrapper)
					if want == spliceReject {
						if err == nil {
							t.Fatalf("shape-OK stray %q on a %s reference accepted; want the parse to reject it as a kind name\n  surface: %+v", key, d.kind, *s.Root())
						}
						return
					}
					if err != nil {
						t.Fatalf("wrapper Parse: %v", err)
					}
					n := s.Root()

					// The definition is never redefined by a usage-site
					// attribute: structural surface, wire and canonical form
					// all stay the plain definition's.
					def := avro.MustParse(d.schema)
					ctl := def.Root()
					if n.Type != ctl.Type || n.Name != ctl.Name || n.Namespace != ctl.Namespace ||
						n.Size != ctl.Size || !reflect.DeepEqual(n.Symbols, ctl.Symbols) ||
						!reflect.DeepEqual(n.Aliases, ctl.Aliases) || len(n.Fields) != len(ctl.Fields) ||
						(n.Items == nil) != (ctl.Items == nil) || (n.Values == nil) != (ctl.Values == nil) {
						t.Fatalf("wrapper %q mutated the definition's structural surface:\n got:  %+v\n want: %+v", key, *n, *ctl)
					}
					if got, want := string(s.Canonical()), string(def.Canonical()); got != want {
						t.Errorf("wrapper %q changed the canonical form:\n got:  %s\n want: %s", key, got, want)
					}

					got, inProps := n.Props[key]
					switch want {
					case spliceDrop:
						if inProps {
							t.Errorf("consumed usage-site %q survived the splice as a prop: %#v", key, got)
						}
					case spliceMerge:
						// The independent image: the same body under a key
						// the routing has no opinion about.
						twinCache := &avro.SchemaCache{}
						if _, err := twinCache.Parse(d.schema); err != nil {
							t.Fatalf("twin def Parse: %v", err)
						}
						twin, err := twinCache.Parse(`{"type":"F","zzcustom":` + body.json + `}`)
						if err != nil {
							t.Fatalf("twin Parse: %v", err)
						}
						wantV := twin.Root().Props["zzcustom"]
						if !inProps {
							t.Fatalf("stray %q did not merge as a custom property; Props = %#v", key, n.Props)
						}
						if !reflect.DeepEqual(got, wantV) {
							t.Errorf("Props[%q] = %#v; want the custom-prop image %#v", key, got, wantV)
						}
					}

					// The spliced tree rebuilds and keeps the same routing.
					rb, err := n.Schema()
					if err != nil {
						t.Fatalf("Root().Schema() rebuild: %v", err)
					}
					if _, again := rb.Root().Props[key]; again != inProps {
						t.Errorf("rebuild changed the %q route: inProps %v -> %v", key, inProps, again)
					}
				})
				counts[want]++
				if want == spliceMerge {
					shapeArms[spliceStrayShapeArm(key)]++
				}
			}
		}
	}
	t.Logf("splice stray-routed cells: %d reject, %d drop, %d merge", counts[spliceReject], counts[spliceDrop], counts[spliceMerge])
}

// spliceStrayShapeArm groups the stray-routed keys by the arm of the shape
// decode they run: the decode switches on the key, and keys sharing an arm
// share the code the cell exercises.
func spliceStrayShapeArm(key string) string {
	switch key {
	case "items", "values":
		return "schema-position"
	case "fields":
		return "field-array"
	case "symbols", "aliases":
		return "string-array"
	case "size":
		return "lax-int"
	}
	return "string" // name, namespace
}

// TestMatrix_SpliceWrapperStrayRoutedKeyShapeIsNotVacuous is the liveness
// floor. Every cell above is generated, which says nothing about whether it is
// exercised. A ruling table that drifted to all-reject, or a body table whose
// "bad" bodies quietly became shape-OK, would still generate 66 cells and
// assert nothing about the splice's shape verdict. This fails when an arm of
// that verdict stops being reached.
func TestMatrix_SpliceWrapperStrayRoutedKeyShapeIsNotVacuous(t *testing.T) {
	t.Parallel()
	counts := map[spliceStrayOutcome]int{}
	arms := map[string]int{}
	keys := map[string]int{}
	kinds := map[string]int{}
	for _, d := range spliceStrayDefs {
		for _, key := range spliceStrayRoutedKeys {
			for _, body := range spliceStrayBodies[key] {
				want, ok := spliceStrayRuling[d.kind+"/"+key+"/"+body.class]
				if !ok {
					want = spliceReject
				}
				counts[want]++
				keys[key]++
				kinds[d.kind]++
				if want == spliceMerge {
					arms[spliceStrayShapeArm(key)]++
				}
			}
		}
	}
	if len(keys) != len(spliceStrayRoutedKeys) {
		t.Errorf("the matrix drives %d keys, the axis names %d", len(keys), len(spliceStrayRoutedKeys))
	}
	if len(kinds) != len(spliceStrayDefs) {
		t.Errorf("the matrix drives %d definition kinds, the axis names %d", len(kinds), len(spliceStrayDefs))
	}
	// All three outcomes must occur: a table that collapsed to one verdict
	// would pass while asking nothing.
	for _, o := range []spliceStrayOutcome{spliceReject, spliceDrop, spliceMerge} {
		if counts[o] == 0 {
			t.Errorf("no %q cells; the ruling table has collapsed to a single verdict", o)
		}
	}
	// The merge cells are the only ones that reach the splice's nil-verdict
	// shape decode: a bound key is settled before the shape is asked, and a
	// rejected one never reaches the splice. Each arm of that decode needs at
	// least one. "string" is deliberately absent: name, namespace and aliases
	// bind on every named kind, so no cached definition can carry one there.
	for _, arm := range []string{"schema-position", "field-array", "string-array", "lax-int"} {
		if arms[arm] == 0 {
			t.Errorf("shape-decode arm %q has no merge cell; the splice never runs it", arm)
		}
	}
	if counts[spliceMerge] < 12 {
		t.Fatalf("only %d merge cells reach the shape decode; the wrapper-key axis has narrowed", counts[spliceMerge])
	}
}

// ---------- wildcard_cache_test.go ----------

// ---------- cyclic_field_type_test.go ----------

// A cyclic non-struct pointer type (type P *P, whose reflect graph has
// P.Elem() == P) used as a struct field must *not* crash the process. The
// unsafe struct-field encode compiler walks the field's pointer type graph.
// Without a bound it recurses forever at compile time and overflows the
// goroutine stack. The bound declines to the reflect slow path, which errors
// cleanly on the nil cyclic value, matching every other indirect walk in the
// package.
type cyclicPtrFieldType *cyclicPtrFieldType

type recordWithCyclicPtrField struct {
	F cyclicPtrFieldType `avro:"F"`
}

func TestRegression_EncodeStructCyclicPointerFieldTerminates(t *testing.T) {
	s := avro.MustParse(`{"type":"record","name":"S","fields":[{"name":"F","type":"int"}]}`)
	// Run in a goroutine with a generous deadline, so a lost bound surfaces as
	// a timeout rather than hanging the whole suite. A true stack overflow is
	// fatal and aborts the binary, which is itself an unmistakable failure
	// signal.
	done := make(chan error, 1)
	go func() {
		_, err := s.Encode(&recordWithCyclicPtrField{})
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("encode of a cyclic-pointer-typed field must error, got nil")
		}
	case <-time.After(15 * time.Second):
		t.Fatal("encode of a cyclic-pointer-typed field did not terminate")
	}
}

// The unsafe struct-field fast encode path must accept exactly the
// pointer-chain depths the reflect encoder accepts, and every accepted chain
// must round-trip through Decode. Without the bound, the fast path accepts
// arbitrarily deep chains the reflect encoder and the package's own Decode
// reject. That encodes wire that cannot be read back. We drive a struct field
// of int-pointer depth 1..8, asserting fast == reflect on the verdict plus a
// decode-back on every accept.
func TestGenerative_StructFieldPointerChainMatchesReflect(t *testing.T) {
	rec := avro.MustParse(`{"type":"record","name":"S","fields":[{"name":"F","type":"int"}]}`)
	scalar := avro.MustParse(`"int"`)
	intType := reflect.TypeOf(int(0))

	anyAccepted := false
	for depth := 1; depth <= 8; depth++ {
		ptrType := intType
		for i := 0; i < depth; i++ {
			ptrType = reflect.PointerTo(ptrType)
		}
		structType := reflect.StructOf([]reflect.StructField{
			{Name: "F", Type: ptrType, Tag: `avro:"F"`},
		})

		// Build a fully-allocated chain ending in int(7).
		leaf := reflect.New(intType)
		leaf.Elem().SetInt(7)
		cur := leaf
		for i := 1; i < depth; i++ {
			p := reflect.New(cur.Type())
			p.Elem().Set(cur)
			cur = p
		}
		sv := reflect.New(structType)
		sv.Elem().Field(0).Set(cur)

		_, structErr := rec.Encode(sv.Interface())
		_, scalarErr := scalar.Encode(cur.Interface())

		if (structErr == nil) != (scalarErr == nil) {
			t.Fatalf("depth=%d: struct-field encode (err=%v) and reflect scalar encode (err=%v) disagree — fast path accepts a depth the reflect path rejects",
				depth, structErr, scalarErr)
		}
		if structErr == nil {
			anyAccepted = true
			// Accepted: the wire must round-trip back to the int.
			wire, err := rec.Encode(sv.Interface())
			if err != nil {
				t.Fatalf("depth=%d: re-encode failed: %v", depth, err)
			}
			out := reflect.New(structType)
			if _, err := rec.Decode(wire, out.Interface()); err != nil {
				t.Fatalf("depth=%d: struct-field encode accepted but Decode rejected the wire: %v", depth, err)
			}
		}
	}
	if !anyAccepted {
		t.Fatal("expected at least the shallow pointer depths to be accepted")
	}
}

// The same bound must cover the array-element route into the pointer arm: a
// cyclic pointer as a slice element must not crash the field-type compile, and
// a shallow pointer element must still round-trip.
type cyclicSliceElem *cyclicSliceElem

func TestRegression_SliceElementPointerChainBounded(t *testing.T) {
	t.Run("cyclic_element_terminates", func(t *testing.T) {
		type R struct {
			F []cyclicSliceElem `avro:"f"`
		}
		s := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"f","type":{"type":"array","items":"int"}}]}`)
		done := make(chan struct{}, 1)
		go func() {
			s.Encode(&R{}) // nil slice; the compile of the cyclic element type must terminate
			done <- struct{}{}
		}()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			t.Fatal("slice-of-cyclic-pointer field compile did not terminate")
		}
	})
	t.Run("shallow_element_roundtrips", func(t *testing.T) {
		type R struct {
			F []*int32 `avro:"f"`
		}
		s := avro.MustParse(`{"type":"record","name":"R","fields":[{"name":"f","type":{"type":"array","items":"int"}}]}`)
		v := int32(7)
		wire := avrotest.MustEncode(t, s, &R{F: []*int32{&v}})
		var out R
		avrotest.MustDecode(t, s, wire, &out)
		if len(out.F) != 1 || out.F[0] == nil || *out.F[0] != 7 {
			t.Fatalf("roundtrip wrong: %#v", out)
		}
	})
}

// Binary and JSON decode must accept the same set of pointer-target depths. A
// JSON union decode that indirects at two stages (the union's walk to its
// target, then the branch's decodeKind) peels up to 2*maxIndirectDepth levels
// and accepts targets binary rejects. Sweep every depth and assert the two
// wires agree.
func TestGenerative_UnionPointerTargetDepthBinaryJSONParity(t *testing.T) {
	s := avro.MustParse(`["null","int"]`)
	bin, _ := s.Encode(int64(7))
	js, _ := s.EncodeJSON(int64(7))
	intType := reflect.TypeOf(int64(0))
	for depth := 1; depth <= 9; depth++ {
		pt := intType
		for i := 0; i < depth; i++ {
			pt = reflect.PointerTo(pt)
		}
		binOut, jsonOut := reflect.New(pt), reflect.New(pt)
		_, binErr := s.Decode(bin, binOut.Interface())
		jsonErr := s.DecodeJSON(js, jsonOut.Interface())
		if fmt.Sprint(binErr) != fmt.Sprint(jsonErr) || binErr == nil && !reflect.DeepEqual(binOut.Interface(), jsonOut.Interface()) {
			t.Errorf("depth=%d: binary and JSON decode disagree (binErr=%v, jsonErr=%v)", depth, binErr, jsonErr)
		}
	}
}
