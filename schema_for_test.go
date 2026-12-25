package avro

import (
	"bytes"
	"cmp"
	"encoding"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"math/big"
	"net/url"
	"os"
	"reflect"
	"runtime/debug"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"
)

// ---------- schema_for_test.go ----------

// type-alias is rejected on fields that do not reference a named type
// (record, enum, fixed).
func TestSchemaForTypeAliasErrors(t *testing.T) {
	t.Run("primitive int", func(t *testing.T) {
		type R struct {
			X int32 `avro:"x,type-alias=old_x"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("primitive string", func(t *testing.T) {
		type R struct {
			X string `avro:"x,type-alias=old_x"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("primitive bytes", func(t *testing.T) {
		type R struct {
			X []byte `avro:"x,type-alias=old_x"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("nullable primitive", func(t *testing.T) {
		type R struct {
			X *int32 `avro:"x,type-alias=old_x"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error: union of null+int has no named type")
		}
	})

	t.Run("slice of primitives", func(t *testing.T) {
		type R struct {
			X []int32 `avro:"x,type-alias=old_x"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error: array of int has no named type")
		}
	})

	t.Run("map of primitives", func(t *testing.T) {
		type R struct {
			X map[string]int32 `avro:"x,type-alias=old_x"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error: map of int has no named type")
		}
	})

	t.Run("nullable slice of primitives", func(t *testing.T) {
		type R struct {
			X *[]int32 `avro:"x,type-alias=old_x"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error: nullable array of int has no named type")
		}
	})

	// No field defines the top record, so a field can only reference it.
	t.Run("top record self-reference", func(t *testing.T) {
		type R struct {
			Next *R `avro:"next,type-alias=old_r"`
		}
		_, err := SchemaFor[R](WithNamespace("b"))
		want := `avro: field "next": type-alias on field "next" has no effect: the field references type "b.R"; put the type-alias on the field that defines the type (the top record takes no type-alias from a field)`
		if err == nil || err.Error() != want {
			t.Fatalf("got %v, want %s", err, want)
		}
	})

	// The error has the reference as the CustomType's Schema writes it.
	t.Run("escaped reference under a dotted WithName", func(t *testing.T) {
		type R struct {
			F customValue `avro:"f,type-alias=old_f"`
		}
		_, err := SchemaFor[R](WithName("x.Y"), CustomType{GoType: reflect.TypeFor[customValue](), Schema: &SchemaNode{Type: ".N"}})
		if err == nil || !strings.Contains(err.Error(), `the field references type ".N";`) {
			t.Fatalf("got %v, want an error that names .N", err)
		}
	})

	// A reference matches the aliases of the type it names, however a
	// CustomType's Schema writes it and wherever the type's namespace is.
	t.Run("reference to a CustomType's type", func(t *testing.T) {
		type def struct{ V int }
		type ref struct{ V int }
		type same struct {
			F def `avro:"f,type-alias=z"`
			G ref `avro:"g,type-alias=z"`
		}
		type differ struct {
			F def `avro:"f,type-alias=z"`
			G ref `avro:"g,type-alias=y"`
		}
		for _, c := range []struct {
			opt          SchemaOpt
			ns, name, to string // the definition's names, and the reference
		}{
			{WithName("Y"), "", "N", "N"},
			{WithName("Y"), "", "N", ".N"},
			{WithName("Y"), "", "union", "union"},
			{WithName("x.Y"), "", "N", "N"},
			{WithName("x.Y"), "", "N", ".N"},
			{WithName("x.Y"), "", "union", "union"},
			{WithName("x.Y"), "x", "N", "x.N"},
			{WithName("x.Y"), "q", "N", "q.N"},
			{WithNamespace("x"), "", "N", "N"},
			{WithNamespace("x"), "", "union", "union"},
			{WithNamespace("x"), "x", "N", "x.N"},
		} {
			for _, props := range []map[string]any{nil, {"p": 1}} {
				opts := []SchemaOpt{c.opt,
					CustomType{GoType: reflect.TypeFor[def](), Schema: &SchemaNode{Type: "fixed", Name: c.name, Namespace: c.ns, Size: 4}},
					CustomType{GoType: reflect.TypeFor[ref](), Schema: &SchemaNode{Type: c.to, Props: props}},
				}
				s, err := SchemaFor[same](opts...)
				if err != nil {
					t.Errorf("%v, %q in %q, props %v: %v", c.opt, c.to, c.ns, props, err)
				} else if f := s.node.fields; f[0].node != f[1].node || !slices.Equal(s.Root().Fields[0].Type.Aliases, []string{"z"}) {
					t.Errorf("%v, %q in %q, props %v: got %s", c.opt, c.to, c.ns, props, s)
				}
				if _, err := SchemaFor[differ](opts...); err == nil || !strings.Contains(err.Error(), "conflicts with type-alias") {
					t.Errorf("%v, %q in %q, props %v: got %v, want a conflict", c.opt, c.to, c.ns, props, err)
				}
			}
		}

		// The null-namespace N stays inside q.R, so ".N" is not x.N.
		type in struct{ V int }
		n := SchemaNode{Type: "fixed", Name: "N", Size: 2}
		s, err := SchemaFor[struct {
			E in
			F def `avro:"f,type-alias=z"`
			G ref `avro:"g,type-alias=z"`
		}](WithName("x.Y"),
			CustomType{GoType: reflect.TypeFor[in](), Schema: &SchemaNode{Type: "record", Name: "R", Namespace: "q", Fields: []SchemaField{{Name: "n", Type: n}}}},
			CustomType{GoType: reflect.TypeFor[def](), Schema: &SchemaNode{Type: "fixed", Name: "N", Namespace: "x", Size: 4}},
			CustomType{GoType: reflect.TypeFor[ref](), Schema: &SchemaNode{Type: ".N"}})
		if err == nil || !strings.Contains(err.Error(), `the field references type ".N";`) {
			t.Errorf("got %v, %v, want an error that names .N", s, err)
		}
		// "N" names the x.N inside q.R, which takes no type-alias from G.
		s, err = SchemaFor[struct {
			F def `avro:"f,type-alias=z"`
			E in
			G ref `avro:"g,type-alias=z"`
		}](WithName("Y"), WithNamespace("x"),
			CustomType{GoType: reflect.TypeFor[def](), Schema: &n},
			CustomType{GoType: reflect.TypeFor[in](), Schema: &SchemaNode{Type: "record", Name: "R", Namespace: "q", Fields: []SchemaField{{Name: "n", Type: SchemaNode{Type: "fixed", Name: "N", Namespace: "x", Size: 4}}}}},
			CustomType{GoType: reflect.TypeFor[ref](), Schema: &SchemaNode{Type: "N"}})
		if err == nil || !strings.Contains(err.Error(), `type-alias on field "g" has no effect`) {
			t.Errorf("got %v, %v, want an error for the type-alias of g", s, err)
		}
	})
}

// InlineScalarAlias is a named non-struct type used by
// TestSchemaForInlineRejectsNonStructFieldType to exercise the
// anonymous-embed-of-named-scalar shape. It must live at package scope,
// because Go field names for anonymous embeds come from the type name, and the
// embed has to be exported (start with an uppercase letter) to reach the
// regular field-handling code path.
type InlineScalarAlias string

// The decimal logical type requires either *big.Rat or big.Rat. Other Go types
// (int, string, []byte, and so on) carrying the ",decimal(p,s)" tag are
// rejected at SchemaFor time. We used to drop the decimal tag silently,
// producing a schema that did not reflect the user's intent.
func TestSchemaForDecimalRejectsNonBigRat(t *testing.T) {
	cases := []struct {
		name string
		fn   func() (*Schema, error)
	}{
		{"int32", func() (*Schema, error) {
			type R struct {
				X int32 `avro:"x,decimal(10,2)"`
			}
			return SchemaFor[R]()
		}},
		{"int64", func() (*Schema, error) {
			type R struct {
				X int64 `avro:"x,decimal(10,2)"`
			}
			return SchemaFor[R]()
		}},
		{"float64", func() (*Schema, error) {
			type R struct {
				X float64 `avro:"x,decimal(10,2)"`
			}
			return SchemaFor[R]()
		}},
		{"string", func() (*Schema, error) {
			type R struct {
				X string `avro:"x,decimal(10,2)"`
			}
			return SchemaFor[R]()
		}},
		{"[]byte", func() (*Schema, error) {
			type R struct {
				X []byte `avro:"x,decimal(10,2)"`
			}
			return SchemaFor[R]()
		}},
		{"[16]byte", func() (*Schema, error) {
			type R struct {
				X [16]byte `avro:"x,decimal(10,2)"`
			}
			return SchemaFor[R]()
		}},
		{"bool", func() (*Schema, error) {
			type R struct {
				X bool `avro:"x,decimal(10,2)"`
			}
			return SchemaFor[R]()
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.fn()
			if err == nil {
				t.Errorf("expected error for decimal on %s; SchemaFor should reject", tc.name)
			}
		})
	}
}

// The uuid logical type requires Go string, [16]byte, or a type implementing
// TextMarshaler / TextUnmarshaler / TextAppender. Other Go kinds would produce
// a schema declaring string, or fixed of a non-16 size, while the Go field is
// something else. That schema lies about the field type, and Encode then fails
// at runtime far from the SchemaFor call.
func TestSchemaForUUIDRejectsUnsupportedKind(t *testing.T) {
	cases := []struct {
		name string
		fn   func() (*Schema, error)
	}{
		{"int32", func() (*Schema, error) {
			type R struct {
				U int32 `avro:"u,uuid"`
			}
			return SchemaFor[R]()
		}},
		{"int64", func() (*Schema, error) {
			type R struct {
				U int64 `avro:"u,uuid"`
			}
			return SchemaFor[R]()
		}},
		{"uint32", func() (*Schema, error) {
			type R struct {
				U uint32 `avro:"u,uuid"`
			}
			return SchemaFor[R]()
		}},
		{"float64", func() (*Schema, error) {
			type R struct {
				U float64 `avro:"u,uuid"`
			}
			return SchemaFor[R]()
		}},
		{"bool", func() (*Schema, error) {
			type R struct {
				U bool `avro:"u,uuid"`
			}
			return SchemaFor[R]()
		}},
		{"[]byte (slice)", func() (*Schema, error) {
			type R struct {
				U []byte `avro:"u,uuid"`
			}
			return SchemaFor[R]()
		}},
		{"[32]byte (wrong size)", func() (*Schema, error) {
			type R struct {
				U [32]byte `avro:"u,uuid"`
			}
			return SchemaFor[R]()
		}},
		{"plain struct (no text marshaler)", func() (*Schema, error) {
			type Inner struct{ X int32 }
			type R struct {
				U Inner `avro:"u,uuid"`
			}
			return SchemaFor[R]()
		}},
		{"map", func() (*Schema, error) {
			type R struct {
				U map[string]int32 `avro:"u,uuid"`
			}
			return SchemaFor[R]()
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.fn()
			if err == nil {
				t.Errorf("expected error for uuid logical on %s; SchemaFor should reject", tc.name)
			}
		})
	}
}

func TestSchemaForMustPanics(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic")
		}
	}()
	MustSchemaFor[chan int]()
}

func TestSchemaForWithName(t *testing.T) {
	type UserV2 struct {
		Name string `avro:"name"`
	}
	s := mustSchemaFor[UserV2](t, WithNamespace("com.example"), WithName("User"))
	// The schema must be compatible with a writer using the name "User".
	writer := mustParse(t, `{"type":"record","name":"User","namespace":"com.example","fields":[{"name":"name","type":"string"}]}`)
	if err := CheckCompatibility(writer, s); err != nil {
		t.Fatalf("schemas should be compatible: %v", err)
	}

	// String writes WithNamespace's namespace on records, and a Hash inherits
	// the namespace of the record around it. A CustomType's null-namespace type
	// inherits a dotted name's namespace, and keeps the null one under
	// WithNamespace.
	type Hash [4]byte
	type In struct {
		H Hash `avro:"h"`
	}
	type Cust struct{}
	type Top struct {
		A In   `avro:"a"`
		B In   `avro:"b"`
		H Hash `avro:"h"`
		C Cust `avro:"c"`
	}
	ct := CustomType{GoType: reflect.TypeFor[Cust](), Schema: &SchemaNode{Type: "fixed", Name: "C", Size: 2}}
	for _, c := range []struct {
		want string
		opts []SchemaOpt
	}{
		{`{"fields":[{"name":"a","type":{"fields":[{"name":"h","type":{"name":"Hash","size":4,"type":"fixed"}}],"name":"In","type":"record"}},{"name":"b","type":"In"},{"name":"h","type":"Hash"},{"name":"c","type":{"name":"C","size":2,"type":"fixed"}}],"name":"Top","type":"record"}`, nil},
		{`{"fields":[{"name":"a","type":{"fields":[{"name":"h","type":{"name":"Hash","size":4,"type":"fixed"}}],"name":"In","namespace":"n","type":"record"}},{"name":"b","type":"n.In"},{"name":"h","type":"n.Hash"},{"name":"c","type":{"name":"C","namespace":"","size":2,"type":"fixed"}}],"name":"Top","namespace":"n","type":"record"}`, []SchemaOpt{WithNamespace("n")}},
		{`{"fields":[{"name":"a","type":{"fields":[{"name":"h","type":{"name":"Hash","size":4,"type":"fixed"}}],"name":"In","type":"record"}},{"name":"b","type":"d.In"},{"name":"h","type":"d.Hash"},{"name":"c","type":{"name":"C","size":2,"type":"fixed"}}],"name":"d.T","type":"record"}`, []SchemaOpt{WithName("d.T")}},
		{`{"fields":[{"name":"a","type":{"fields":[{"name":"h","type":{"name":"Hash","size":4,"type":"fixed"}}],"name":"In","namespace":"n","type":"record"}},{"name":"b","type":"n.In"},{"name":"h","type":"n.Hash"},{"name":"c","type":{"name":"C","namespace":"","size":2,"type":"fixed"}}],"name":"d.T","type":"record"}`, []SchemaOpt{WithName("d.T"), WithNamespace("n")}},
	} {
		if got := mustSchemaFor[Top](t, append(c.opts, ct)...).String(); got != c.want {
			t.Errorf("got  %s\nwant %s", got, c.want)
		}
	}
}

func TestSchemaForFieldConflict(t *testing.T) {
	type Base struct {
		Name string // untagged, inlined at depth 1
	}
	type User struct {
		Base
		FullName string `avro:"Name"` // tagged as "Name", depth 0
	}
	s := mustSchemaFor[User](t)
	u := User{FullName: "direct"}
	data := mustEncode(t, s, &u)
	var got User
	mustDecode(t, s, data, &got)
	if got.FullName != "direct" {
		t.Errorf("got %q, want %q", got.FullName, "direct")
	}
}

// Types used for unexported field/embed tests. These must be package-level,
// because unexported fields are only meaningful within the declaring package.

type unexportedInt int

type unexportedEmbedStruct struct {
	unexportedInt
	Name string `avro:"name"`
}

type unexportedFieldStruct struct {
	Name     string `avro:"name"`
	internal int
}

type embeddedBadTag struct {
	X int32 `avro:"x,bogus"`
}

type namedEmbeddedBadTag struct {
	X int32 `avro:"x,bogus"`
}

func TestSchemaForUnexportedFields(t *testing.T) {
	t.Run("unexported field", func(t *testing.T) {
		s := mustSchemaFor[unexportedFieldStruct](t)
		data, _ := s.Encode(&unexportedFieldStruct{Name: "test"})
		var got unexportedFieldStruct
		s.Decode(data, &got)
		if got.Name != "test" {
			t.Errorf("got %q, want %q", got.Name, "test")
		}
	})

	t.Run("unexported embed", func(t *testing.T) {
		s := mustSchemaFor[unexportedEmbedStruct](t)
		data, _ := s.Encode(&unexportedEmbedStruct{Name: "test"})
		var got unexportedEmbedStruct
		s.Decode(data, &got)
		if got.Name != "test" {
			t.Errorf("got %q, want %q", got.Name, "test")
		}
	})
}

func TestSchemaForErrors(t *testing.T) {
	// T alone has the schema of a field of type T. WithName names a record,
	// and a CustomType can be for a pointer.
	t.Run("T alone", func(t *testing.T) {
		errOf := func(_ *Schema, err error) error { return err }
		const noDecimal = "big.Rat and *big.Rat have a schema only as a struct field with a decimal(precision,scale) tag"
		claimed := CustomType{GoType: reflect.TypeFor[rtRecord](), AvroType: "long"}
		needsSchema := CustomType{GoType: reflect.TypeFor[rtRecord](), AvroType: "record"}
		for _, c := range []struct {
			err  error
			want string
		}{
			{errOf(SchemaFor[chan int]()), "avro: unsupported Go type chan int"},
			{errOf(SchemaFor[map[int]string]()), "avro: map key must be string, got int"},
			{errOf(SchemaFor[[]struct{ A int }]()), "avro: anonymous struct types are not supported; use a named type"},
			{errOf(SchemaFor[[]rtBox[int32]]()), "avro: the generic type avro.rtBox[int32] has no valid Avro name; register a CustomType with a Schema for it"},
			{errOf(SchemaFor[url.URL]()), ""}, // url.URL's User field is a pointer to a struct with no exported field
			{errOf(SchemaFor[struct{ A int }]()), "avro: SchemaFor: struct { A int } has no Avro name; name the record with WithName"},
			{errOf(SchemaFor[struct{ A int }](WithName("X"))), ""},
			{errOf(SchemaFor[rtRecord](WithName("X"))), ""},
			{errOf(SchemaFor[rtRecord](WithName("A[B]"))), `invalid record name "A[B]": invalid name "A[B]"`},
			// A big.Rat has no schema where no tag can give its precision
			// and scale.
			{errOf(SchemaFor[*big.Rat]()), "avro: " + noDecimal},
			{errOf(SchemaFor[**big.Rat]()), "avro: " + noDecimal},
			{errOf(SchemaFor[[]*big.Rat]()), "avro: " + noDecimal},
			{errOf(SchemaFor[map[string]big.Rat]()), "avro: " + noDecimal},
			{errOf(SchemaFor[struct{ R *big.Rat }](WithName("X"))), `avro: field "R": ` + noDecimal},
			// A CustomType with a complex AvroType needs a Schema.
			{errOf(SchemaFor[rtRecord](needsSchema)), `avro: CustomType for avro.rtRecord has the AvroType "record" and no Schema; cannot infer schema (set Schema for SchemaFor)`},
			{errOf(SchemaFor[struct{ F rtRecord }](WithName("X"), needsSchema)), `avro: field "F": CustomType for avro.rtRecord has the AvroType "record" and no Schema; cannot infer schema (set Schema for SchemaFor)`},
			{errOf(SchemaFor[rtRecord](CustomType{GoType: reflect.TypeFor[rtRecord](), AvroType: "union"})), `avro: CustomType for avro.rtRecord has the AvroType "union" and no Schema; cannot infer schema (set Schema for SchemaFor)`},
			{errOf(SchemaFor[rtRecord](claimed)), ""},
		} {
			if c.want == "" && c.err != nil || c.want != "" && (c.err == nil || c.err.Error() != c.want) {
				t.Errorf("got %v, want %q", c.err, c.want)
			}
		}
		// WithName names the record of a struct T, and SchemaFor ignores it
		// for a T with no record.
		if s, err := SchemaFor[rtRecord](WithName("X")); err != nil || s.Root().Name != "X" {
			t.Errorf("WithName on a struct: got %v, %v, want a record named X", s, err)
		}
		if s, err := SchemaFor[[]rtRecord](WithName("X")); err != nil || s.Root().Items.Name != "rtRecord" {
			t.Errorf("WithName on a slice of a struct: got %v, %v, want an array of rtRecord", s, err)
		}
		forPointer := CustomType{GoType: reflect.TypeFor[*rtRecord](), AvroType: "long"}
		if s, err := SchemaFor[*rtRecord](forPointer); err != nil || s.String() != `"long"` {
			t.Errorf("a CustomType for *rtRecord: got %v, %v, want long", s, err)
		}
		if s, err := SchemaFor[*rtRecord](claimed); err != nil || s.String() != `"long"` {
			t.Errorf("a CustomType for rtRecord, through a pointer: got %v, %v, want long", s, err)
		}
	})

	t.Run("decimal requires tag", func(t *testing.T) {
		type R struct {
			Price big.Rat `avro:"price"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("bad decimal tag", func(t *testing.T) {
		type R struct {
			Price *big.Rat `avro:"price,decimal(bad)"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error")
		}
	})

	// A decimal(...) tag must contain exactly two integers and nothing else.
	// We used to discard trailing content after the scale (a third argument,
	// junk characters, an exponent), producing a decimal(precision,scale)
	// schema that does not reflect what the user wrote. That was inconsistent
	// with decimal()/decimal(9)/decimal(9,)/decimal(bad), which all error. Each
	// of these must be rejected, not truncated.
	t.Run("decimal tag rejects trailing content", func(t *testing.T) {
		t.Run("three args", func(t *testing.T) {
			type R struct {
				Price *big.Rat `avro:"price,decimal(9,2,3)"`
			}
			if _, err := SchemaFor[R](); err == nil {
				t.Fatal("expected error for decimal(9,2,3)")
			}
		})
		t.Run("trailing junk", func(t *testing.T) {
			type R struct {
				Price *big.Rat `avro:"price,decimal(9,2x)"`
			}
			if _, err := SchemaFor[R](); err == nil {
				t.Fatal("expected error for decimal(9,2x)")
			}
		})
		t.Run("exponent scale", func(t *testing.T) {
			type R struct {
				Price *big.Rat `avro:"price,decimal(9,2e1)"`
			}
			if _, err := SchemaFor[R](); err == nil {
				t.Fatal("expected error for decimal(9,2e1)")
			}
		})
		// Boundary: the well-formed two-integer form must still parse.
		t.Run("well formed still accepted", func(t *testing.T) {
			type R struct {
				Price *big.Rat `avro:"price,decimal(9,2)"`
			}
			if _, err := SchemaFor[R](); err != nil {
				t.Fatalf("decimal(9,2) should parse: %v", err)
			}
		})
	})

	t.Run("unknown tag option", func(t *testing.T) {
		type R struct {
			X int32 `avro:"x,bogus"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("unsupported type", func(t *testing.T) {
		type R struct {
			C chan int `avro:"c"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error")
		}
	})

	// An error under a field names the package once.
	t.Run("nested errors name avro once", func(t *testing.T) {
		type inner struct {
			G chan int `avro:"g"`
		}
		type outer struct {
			F inner `avro:"f"`
		}
		type money struct{ V int64 }
		type holder struct {
			M money `avro:"m"`
		}
		cyclic := &SchemaNode{Type: "array"}
		cyclic.Items = cyclic
		identity := func(v any, _ *SchemaNode) (any, error) { return v, nil }
		_, nested := SchemaFor[outer]()
		_, custom := SchemaFor[holder](WithCustomType(CustomType{GoType: reflect.TypeFor[money](), Schema: cyclic, Encode: identity, Decode: identity}))
		for _, c := range []struct {
			err  error
			want string
		}{
			{nested, `avro: field "f": field "g": unsupported Go type chan int`},
			{custom, `avro: field "m": SchemaFor: CustomType.Schema: cyclic SchemaNode detected`},
		} {
			if c.err == nil || c.err.Error() != c.want {
				t.Errorf("got %v, want %s", c.err, c.want)
			}
		}
	})

	// A generic type's name, such as "rtBox[int32]", is no valid Avro name.
	// WithName names the top type, and a CustomType a nested one; a generic
	// struct we flatten needs no name, and WithLaxNames decides on one itself.
	t.Run("generic types", func(t *testing.T) {
		type nested struct{ A rtBox[int32] }
		type nestedPkg struct{ A rtBox[rtRecord] }
		type nestedFixed struct{ A rtBoxFixed[int] }
		type embedded struct {
			rtBox[int32]
		}
		box := CustomType{GoType: reflect.TypeFor[rtBox[int32]](), Schema: &SchemaNode{Type: "record", Name: "Box",
			Fields: []SchemaField{{Name: "V", Type: SchemaNode{Type: "int"}}}}}
		errOf := func(_ *Schema, err error) error { return err }
		for _, c := range []struct {
			err  error
			want string
		}{
			{errOf(SchemaFor[rtBox[int32]]()), "avro: SchemaFor: the generic type avro.rtBox[int32] has no valid Avro name; name the record with WithName"},
			{errOf(SchemaFor[nested]()), `avro: field "A": the generic type avro.rtBox[int32] has no valid Avro name; register a CustomType with a Schema for it`},
			{errOf(SchemaFor[nestedPkg]()), `avro: field "A": the generic type avro.rtBox[github.com/twmb/avro.rtRecord] has no valid Avro name; register a CustomType with a Schema for it`},
			{errOf(SchemaFor[nestedFixed]()), `avro: field "A": the generic type avro.rtBoxFixed[int] has no valid Avro name; register a CustomType with a Schema for it`},
			{errOf(SchemaFor[rtBox[int32]](WithName("Box"))), ""},
			{errOf(SchemaFor[rtBoxList[int32]](WithName("List"))), ""},
			{errOf(SchemaFor[nested](box)), ""},
			{errOf(SchemaFor[embedded]()), ""},
			{errOf(SchemaFor[rtBox[int32]](WithLaxNames(nil))), ""},
			{errOf(SchemaFor[nested](WithLaxNames(nil))), ""},
			{errOf(SchemaFor[nestedFixed](WithLaxNames(nil))), ""},
			{errOf(SchemaFor[nested](WithLaxNames(JavaNaming))), `invalid record field: invalid record name "rtBox[int32]": ` + JavaNaming("rtBox[int32]").Error()},
		} {
			if c.want == "" && c.err != nil || c.want != "" && (c.err == nil || c.err.Error() != c.want) {
				t.Errorf("got %v, want %q", c.err, c.want)
			}
		}
	})

	t.Run("unsupported in slice", func(t *testing.T) {
		type R struct {
			C []chan int `avro:"c"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("unsupported in map", func(t *testing.T) {
		type R struct {
			M map[string]chan int `avro:"m"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("unsupported in array", func(t *testing.T) {
		type R struct {
			A [3]chan int `avro:"a"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("non-string map key", func(t *testing.T) {
		type R struct {
			M map[int]string `avro:"m"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("embedded bad tag", func(t *testing.T) {
		type R struct {
			embeddedBadTag
			Y int32 `avro:"y"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("named embedded bad tag", func(t *testing.T) {
		type R struct {
			namedEmbeddedBadTag `avro:"inner,bogus"`
			Y                   int32 `avro:"y"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("inline error", func(t *testing.T) {
		type Bad struct {
			C chan int `avro:"c"`
		}
		type R struct {
			Name string `avro:"name"`
			Bad  Bad    `avro:",inline"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("type-alias on primitive", func(t *testing.T) {
		type R struct {
			X int32 `avro:"x,type-alias=old_x"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error for type-alias on non-named type")
		}
	})

	t.Run("empty alias", func(t *testing.T) {
		type R struct {
			X int32 `avro:"x,alias="`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error for empty alias")
		}
	})

	t.Run("empty brackets", func(t *testing.T) {
		type R struct {
			X int32 `avro:"x,alias=[]"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error for empty brackets")
		}
	})

	t.Run("empty element in brackets", func(t *testing.T) {
		type R struct {
			X int32 `avro:"x,alias=[a,,b]"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error for empty element in brackets")
		}
	})

	t.Run("trailing comma in brackets", func(t *testing.T) {
		type R struct {
			X int32 `avro:"x,alias=[a,]"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error for trailing comma in brackets")
		}
	})

	t.Run("unclosed bracket", func(t *testing.T) {
		type R struct {
			X int32 `avro:"x,alias=[a,b"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error for unclosed bracket")
		}
	})
}

type customString struct{ v string }

func (c customString) MarshalText() ([]byte, error)  { return []byte(c.v), nil }
func (c *customString) UnmarshalText(b []byte) error { c.v = string(b); return nil }

func TestSchemaForTextMarshalerInferredAsString(t *testing.T) {
	type Record struct {
		A customString `avro:"a"`
	}
	s := mustSchemaFor[Record](t)
	root := s.Root()
	if len(root.Fields) == 0 {
		t.Fatal("expected fields")
	}
	if root.Fields[0].Type.Type != "string" {
		t.Fatalf("expected string, got %s", root.Fields[0].Type.Type)
	}
}

func TestSchemaForOmitzeroTag(t *testing.T) {
	type Record struct {
		Name string `avro:"name,omitzero"`
	}
	mustSchemaFor[Record](t)
}

func TestSchemaForDuplicateUUID(t *testing.T) {
	type TwoUUIDs struct {
		A [16]byte `avro:"a,uuid"`
		B [16]byte `avro:"b,uuid"`
	}
	s, err := SchemaFor[TwoUUIDs]()
	if err != nil {
		t.Fatalf("SchemaFor with duplicate UUID fields should succeed: %v", err)
	}
	input := TwoUUIDs{A: [16]byte{1}, B: [16]byte{2}}
	enc, err := s.Encode(&input)
	if err != nil {
		t.Fatal(err)
	}
	var out TwoUUIDs
	mustDecode(t, s, enc, &out)
	if out != input {
		t.Fatalf("round-trip: got %v, want %v", out, input)
	}
}

func TestSchemaForDuplicateFixedConflictErrors(t *testing.T) {
	type Conflict struct {
		A [16]byte `avro:"a"`
		B [8]byte  `avro:"b"`
	}
	// Both infer fixed with name "fixed_16" / "fixed_8", so no conflict.
	// But if we use custom types that map both to the same Avro name...
	_, err := SchemaFor[Conflict](
		CustomType{
			GoType:      reflect.TypeFor[[16]byte](),
			LogicalType: "uuid",
			Schema:      &SchemaNode{Type: "fixed", Name: "shared", Size: 16, LogicalType: "uuid"},
		},
		CustomType{
			GoType:      reflect.TypeFor[[8]byte](),
			LogicalType: "uuid",
			Schema:      &SchemaNode{Type: "fixed", Name: "shared", Size: 8}, // same name, different size
		},
	)
	if err == nil {
		t.Fatal("expected error for conflicting named type definitions in SchemaFor")
	}
}

func TestSchemaForCustomTypeNoAvroType(t *testing.T) {
	type MyType struct{ X int }
	type Rec struct {
		F MyType `avro:"f"`
	}
	// CustomType has GoType but neither AvroType nor Schema set.
	ct := CustomType{GoType: reflect.TypeFor[MyType]()}
	_, err := SchemaFor[Rec](ct)
	if err == nil {
		t.Fatal("expected error for CustomType without AvroType or Schema")
	}
}

// A single Go [N]byte type can be referenced both ,uuid-tagged (Avro fixed(16)
// + uuid logical, named "uuid") and plain (Avro fixed named after the Go
// type). Those are distinct Avro types, so we must emit a definition for each
// form rather than a name reference under the other form's name, which would
// dangle and fail Parse. Both field orders are exercised, because the
// definition/reference bookkeeping is order-sensitive.
func TestRegression_SchemaForMixedUUIDAndPlainSameType(t *testing.T) {
	type ID [16]byte

	t.Run("uuid then plain round-trips", func(t *testing.T) {
		type R struct {
			A ID `avro:"a,uuid"`
			B ID `avro:"b"`
		}
		s := mustSchemaFor[R](t)
		// Two distinct fixed(16) definitions, not one definition plus a
		// dangling reference.
		if c := strings.Count(s.String(), `"size":16`); c != 2 {
			t.Fatalf("want 2 fixed(16) definitions, got %d in %s", c, s.String())
		}
		in := R{A: ID{1, 2, 3}, B: ID{4, 5, 6}}
		data := mustEncode(t, s, &in)
		var got R
		mustDecode(t, s, data, &got)
		if got != in {
			t.Fatalf("round trip: got %+v want %+v", got, in)
		}
	})

	t.Run("plain then uuid", func(t *testing.T) {
		type R struct {
			B ID `avro:"b"`
			A ID `avro:"a,uuid"`
		}
		mustSchemaFor[R](t)
	})

	// Boundary: the same type used the *same* way twice still collapses to one
	// definition plus a name reference, with no duplicate-name error.
	t.Run("both uuid dedups to one definition", func(t *testing.T) {
		type R struct {
			A ID `avro:"a,uuid"`
			B ID `avro:"b,uuid"`
		}
		s := mustSchemaFor[R](t)
		if c := strings.Count(s.String(), `"size":16`); c != 1 {
			t.Fatalf("want 1 fixed(16) definition (rest references), got %d in %s", c, s.String())
		}
	})
}

// A [16]byte Go type whose name is exactly the uuid logical name ("uuid")
// yields the same Avro fixed name ("uuid") for both its ,uuid-logical form and
// its plain form. Using it both ways would emit two distinct Avro types under
// one name, which Avro cannot represent. We reject it rather than silently
// merge, which would mean dropping the ,uuid logical or adding it to a plain
// field. Sibling of TestRegression_SchemaForMixedUUIDAndPlainSameType, which
// uses a distinct name (ID) where the two forms coexist; that pin structurally
// cannot reach this name coincidence.
func TestMatrix_SchemaForUUIDNamedTypeMemoCollision(t *testing.T) {
	type uuid [16]byte // Name() == "uuid", colliding with the hard-coded logical name

	t.Run("uuid then plain rejected", func(t *testing.T) {
		type R struct {
			A uuid `avro:"a,uuid"`
			B uuid `avro:"b"`
		}
		_, err := SchemaFor[R]()
		if err == nil {
			t.Fatal("want error: type uuid used as both a uuid-logical and a plain fixed")
		}
		if !strings.Contains(err.Error(), "uuid") {
			t.Fatalf("error should name the conflict: %v", err)
		}
		// SchemaFor's dedup produced this, not Parse's fallback duplicate-name
		// error. Both name the type, so without this the pin passes even with
		// dedupNamedTypes' conflict error reverted.
		if !strings.Contains(err.Error(), "two different") {
			t.Fatalf("conflict should be caught by SchemaFor's dedup, not the Parse fallback: %v", err)
		}
	})

	t.Run("plain then uuid rejected", func(t *testing.T) {
		type R struct {
			A uuid `avro:"a"`
			B uuid `avro:"b,uuid"`
		}
		_, err := SchemaFor[R]()
		if err == nil {
			t.Fatal("want error (plain first)")
		}
		if !strings.Contains(err.Error(), "two different") {
			t.Fatalf("conflict should be caught by SchemaFor's dedup, not the Parse fallback: %v", err)
		}
	})

	// No regression: a uuid-named type used *consistently* (all plain, or all
	// ,uuid) has no name conflict and must still succeed.
	t.Run("plain only ok", func(t *testing.T) {
		type R struct {
			A uuid `avro:"a"`
			B uuid `avro:"b"`
		}
		if _, err := SchemaFor[R](); err != nil {
			t.Fatalf("plain-only uuid-named type should succeed: %v", err)
		}
	})

	t.Run("uuid only ok", func(t *testing.T) {
		type R struct {
			A uuid `avro:"a,uuid"`
			B uuid `avro:"b,uuid"`
		}
		if _, err := SchemaFor[R](); err != nil {
			t.Fatalf("uuid-only should succeed: %v", err)
		}
	})
}

// default= takes the remainder of the tag verbatim. So a string default whose
// value contains unbalanced parens/brackets, or commas, or JSON object braces,
// must be preserved rather than rejected by the tag bracket-balance scan. That
// scan exists only for the alias=[...] / decimal(...) option forms.
func TestMatrix_SchemaForDefaultWithBrackets(t *testing.T) {
	t.Run("unbalanced open paren", func(t *testing.T) {
		type R struct {
			X string `avro:"x,default=note (a"`
		}
		s := mustSchemaFor[R](t)
		if !strings.Contains(s.String(), "note (a") {
			t.Fatalf("default not preserved: %s", s.String())
		}
	})

	t.Run("unbalanced close bracket", func(t *testing.T) {
		type R struct {
			X string `avro:"x,default=a]b"`
		}
		s := mustSchemaFor[R](t)
		if !strings.Contains(s.String(), "a]b") {
			t.Fatalf("default not preserved: %s", s.String())
		}
	})

	t.Run("commas in value", func(t *testing.T) {
		type R struct {
			X string `avro:"x,default=a,b,c"`
		}
		s := mustSchemaFor[R](t)
		if !strings.Contains(s.String(), "a,b,c") {
			t.Fatalf("default not preserved: %s", s.String())
		}
	})

	// Regression guard: a JSON-object default (internal commas plus braces)
	// still survives, because default= rejoins everything after it.
	t.Run("json object default", func(t *testing.T) {
		type R struct {
			M map[string]int32 `avro:"m,default={\"a\":1,\"b\":2}"`
		}
		mustSchemaFor[R](t)
	})

	// Boundary: a malformed bracketed non-default option still errors: the scan
	// is suppressed only once a segment begins with default=.
	t.Run("non-default unbalanced bracket still errors", func(t *testing.T) {
		type R struct {
			X string `avro:"x,alias=[a,b"`
		}
		if _, err := SchemaFor[R](); err == nil {
			t.Fatal("expected error for unbalanced bracket in alias= option")
		}
	})
}

// sfDefaultClass is the JSON-parse class of a default= tag body. We offer the
// tag text to a JSON decoder, and what comes back decides whether the default
// is a decoded *value* or the verbatim *text*. The bracket cells above vary
// the tag's punctuation, a different question, since every one of them is
// non-JSON and so takes the verbatim arm without ever reaching the decision.
//
//	whole-json      the decoder consumes the entire tag -> the decoded value
//	json-then-space trailing whitespace only, still whole -> the decoded value
//	json-then-junk  a valid JSON prefix with content after it -> verbatim
//	not-json        the decoder fails outright -> verbatim
//
// json-then-junk separates "decoded the whole tag" from "decoded as much as it
// could". The decoder stops at the end of the first value and reports no
// error, so without the trailing check the tag would silently truncate to its
// prefix. json-then-space is its boundary twin and must land on the other
// side.
//
// The JSON spellings are quote-free. A struct tag cannot carry a raw double
// quote, so a bare JSON string is not expressible as a default= tag, and an
// array stands in for the container shape.
//
// We pair each class with a field type its decoded form is valid for, since a
// default that survives the parse must still typecheck. The verbatim classes
// sit on a string field, the only type their fallback text is valid for. That
// also makes truncation visible: a truncated "42 oops" would emit the number
// 42, which a string field rejects.
type sfDefaultClass struct {
	name string
	tag  string
	typ  reflect.Type
	// verbatim says the whole tag text must survive as a JSON string. Otherwise
	// the tag is decoded and decodedWant is the emitted form.
	verbatim    bool
	decodedWant string
}

var sfDefaultClasses = []sfDefaultClass{
	{name: "whole-json-number", tag: `42`, typ: reflect.TypeFor[int64](), decodedWant: `"default":42`},
	{name: "whole-json-array", tag: `[1,2]`, typ: reflect.TypeFor[[]int64](), decodedWant: `"default":[1,2]`},
	{name: "whole-json-true", tag: `true`, typ: reflect.TypeFor[bool](), decodedWant: `"default":true`},
	{name: "json-then-space", tag: "42 ", typ: reflect.TypeFor[int64](), decodedWant: `"default":42`},
	{name: "json-then-junk-word", tag: `42 oops`, typ: reflect.TypeFor[string](), verbatim: true},
	{name: "json-then-junk-number", tag: `42 43`, typ: reflect.TypeFor[string](), verbatim: true},
	{name: "json-then-junk-array", tag: `[1,2] there`, typ: reflect.TypeFor[string](), verbatim: true},
	{name: "not-json-bare", tag: `oops`, typ: reflect.TypeFor[string](), verbatim: true},
	{name: "not-json-leading-junk", tag: `oops 42`, typ: reflect.TypeFor[string](), verbatim: true},
}

// TestMatrix_SchemaForDefaultParseClass drives the class axis above. A
// verbatim cell's expected text comes from marshalling the tag as a JSON
// string rather than from hand-escaping it. The cell then asserts "the whole
// tag survived" without restating the emitter's escaping rules.
func TestMatrix_SchemaForDefaultParseClass(t *testing.T) {
	t.Parallel()
	verbatim, decoded := 0, 0
	for _, c := range sfDefaultClasses {
		t.Run(c.name, func(t *testing.T) {
			fields := []reflect.StructField{{
				Name: "X",
				Type: c.typ,
				Tag:  reflect.StructTag(`avro:"x,default=` + c.tag + `"`),
			}}
			s, err := schemaForScopeCell(t, fields, "", nil)
			if err != nil {
				t.Fatalf("SchemaFor: %v", err)
			}
			want := c.decodedWant
			if c.verbatim {
				b, err := json.Marshal(c.tag)
				if err != nil {
					t.Fatalf("marshal tag: %v", err)
				}
				want = `"default":` + string(b)
			}
			if got := s.String(); !strings.Contains(got, want) {
				t.Fatalf("emitted default is not %s:\n %s", want, got)
			}
			if c.verbatim {
				verbatim++
			} else {
				decoded++
			}
		})
	}
	// Both arms must occur. A build that stopped decoding altogether, or
	// stopped falling back, would satisfy every cell on one side.
	if verbatim == 0 || decoded == 0 {
		t.Fatalf("the parse-class axis collapsed: %d verbatim, %d decoded", verbatim, decoded)
	}
	if verbatim < 3 || decoded < 3 {
		t.Errorf("the axis has thinned: %d verbatim, %d decoded", verbatim, decoded)
	}
}

func TestMatrix_SchemaForNarrowIntDefaultBounds(t *testing.T) {
	for _, tc := range []struct {
		name   string
		fn     func() (*Schema, error)
		reject bool
	}{
		{"int8 in range", func() (*Schema, error) {
			type R struct {
				X int8 `avro:"x,default=5"`
			}
			return SchemaFor[R]()
		}, false},
		{"int8 at max", func() (*Schema, error) {
			type R struct {
				X int8 `avro:"x,default=127"`
			}
			return SchemaFor[R]()
		}, false},
		{"int8 over max", func() (*Schema, error) {
			type R struct {
				X int8 `avro:"x,default=128"`
			}
			return SchemaFor[R]()
		}, true},
		{"int8 at min", func() (*Schema, error) {
			type R struct {
				X int8 `avro:"x,default=-128"`
			}
			return SchemaFor[R]()
		}, false},
		{"int8 under min", func() (*Schema, error) {
			type R struct {
				X int8 `avro:"x,default=-129"`
			}
			return SchemaFor[R]()
		}, true},
		{"int8 far over (valid Avro int)", func() (*Schema, error) {
			type R struct {
				X int8 `avro:"x,default=99999"`
			}
			return SchemaFor[R]()
		}, true},
		{"int8 exponent form over", func() (*Schema, error) {
			type R struct {
				X int8 `avro:"x,default=1e3"`
			}
			return SchemaFor[R]()
		}, true},
		{"uint8 at max", func() (*Schema, error) {
			type R struct {
				X uint8 `avro:"x,default=255"`
			}
			return SchemaFor[R]()
		}, false},
		{"uint8 over max", func() (*Schema, error) {
			type R struct {
				X uint8 `avro:"x,default=256"`
			}
			return SchemaFor[R]()
		}, true},
		{"uint8 negative", func() (*Schema, error) {
			type R struct {
				X uint8 `avro:"x,default=-1"`
			}
			return SchemaFor[R]()
		}, true},
		// The range check leaves a default that is not a number to Parse.
		{"uint8 not a number", func() (*Schema, error) {
			type R struct {
				X uint8 `avro:"x,default=many"`
			}
			return SchemaFor[R]()
		}, true},
		{"uint32 over max (valid Avro long)", func() (*Schema, error) {
			type R struct {
				X uint32 `avro:"x,default=4294967296"`
			}
			return SchemaFor[R]()
		}, true},
		{"int32 full range ok (no narrowing)", func() (*Schema, error) {
			type R struct {
				X int32 `avro:"x,default=2147483647"`
			}
			return SchemaFor[R]()
		}, false},
		{"pointer narrow int over", func() (*Schema, error) {
			type R struct {
				X *int8 `avro:"x,default=200"`
			}
			return SchemaFor[R]()
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.fn()
			if tc.reject && err == nil {
				t.Fatal("expected SchemaFor to reject out-of-range default")
			}
			if tc.reject && strings.Count(err.Error(), `"x"`) != 1 {
				t.Errorf("the error names field x other than once: %v", err)
			}
			if !tc.reject && err != nil {
				t.Fatalf("expected SchemaFor to accept in-range default, got: %v", err)
			}
		})
	}
}

// json.Number cannot be a SchemaFor field type. Its Kind() is reflect.String
// and it implements no text interface, so the Kind switch's String arm would
// emit an Avro "string" schema. But our documented json.Number policy is
// numeric-only, with string/bytes/fixed/enum rejecting it on both encode and
// decode. SchemaFor is our one builder, so emitting the single Avro type our
// own codec is guaranteed to reject is a build-accepts / encode-rejects
// deferred failure, exactly the shape the uuid/decimal/time SchemaFor
// strictness eliminated.
func TestSchemaForRejectsJSONNumber(t *testing.T) {
	type Event struct {
		Seq json.Number `avro:"seq"`
	}
	if _, err := SchemaFor[Event](); err == nil {
		t.Fatal("SchemaFor[json.Number field] must reject at build time, not defer to Encode")
	}

	// Siblings: every shape carrying json.Number through inferType's recursion
	// must reject for the same root reason.
	type SliceR struct {
		V []json.Number `avro:"v"`
	}
	type MapValR struct {
		V map[string]json.Number `avro:"v"`
	}
	type PtrR struct {
		V *json.Number `avro:"v"`
	}
	for name, build := range map[string]func() (*Schema, error){
		"slice":     func() (*Schema, error) { return SchemaFor[SliceR]() },
		"map-value": func() (*Schema, error) { return SchemaFor[MapValR]() },
		"pointer":   func() (*Schema, error) { return SchemaFor[PtrR]() },
		"top-level": func() (*Schema, error) { return SchemaFor[json.Number]() },
	} {
		if _, err := build(); err == nil {
			t.Errorf("%s: SchemaFor with a json.Number must reject at build time", name)
		}
	}

	// map[json.Number]V as a *key* is the documented exception. Avro map keys
	// are strings whose json.Number form round-trips, so the key path must stay
	// accepted. The fix must not touch it.
	type KeyR struct {
		V map[json.Number]int32 `avro:"v"`
	}
	ks, err := SchemaFor[KeyR]()
	if err != nil {
		t.Fatalf("map[json.Number]V key must remain accepted (documented exception): %v", err)
	}
	if _, err := ks.Encode(&KeyR{V: map[json.Number]int32{"7": 1}}); err != nil {
		t.Errorf("map[json.Number]int32 must round-trip on encode: %v", err)
	}

	// A named alias (type N json.Number) is a distinct reflect.Type that we
	// treat as a plain string, so it must stay a plain "string" schema and
	// round-trip. The reject is exact-type only.
	type NamedNum json.Number
	type NamedR struct {
		V NamedNum `avro:"v"`
	}
	ns, err := SchemaFor[NamedR]()
	if err != nil {
		t.Fatalf("named json.Number alias must stay a plain string schema: %v", err)
	}
	if _, err := ns.Encode(&NamedR{V: "hello"}); err != nil {
		t.Errorf("named-alias string field must round-trip: %v", err)
	}
}

// sampleValue builds a non-empty value of t, so the encode-parity sweep really
// materializes leaf types buried in pointers/slices/maps. A nil pointer or
// empty slice never encodes its element type, which would hide a
// build-accepts/encode-rejects bug on that element, say *json.Number.
func sampleValue(t reflect.Type) reflect.Value { return sampleValuePath(t, nil) }

// sampleValuePath is sampleValue with a cycle guard, so a recursive Go type (a
// linked-list `Next *Node`, a `type S []S`, a `map[string]M`) terminates
// instead of recursing forever. A type already on the construction path yields
// the zero value at that point (a nil pointer / empty slice / empty map /
// zero-filled array or struct), all of which are valid round-trip values. For
// a non-recursive type no type ever reaches itself, so the guard never fires
// and the produced value is identical to the original sampleValue: the
// existing TestSchemaForEncodeParity sweep is unchanged. The cycle safety lets
// the round-trip-consistency net carry recursive-struct leaves through the
// same shared sampler.
func sampleValuePath(t reflect.Type, onPath map[reflect.Type]bool) reflect.Value {
	if t == timeType {
		// A representative in-range, whole-second, UTC time. The zero time.Time is
		// year 1, which overflows int64-nanoseconds-since-epoch (~1678..2262 AD).
		// A timestamp-nanos schema, valid for in-range times and one we rightly
		// build for the explicit tag, would then reject the zero value at Encode,
		// masking a correct schema as a build-accepts/encode-rejects. A
		// whole-second 2020 time is representable by every time/date logical
		// without overflow or sub-unit truncation, with no monotonic reading and a
		// UTC location, so it round-trips identically.
		return reflect.ValueOf(time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC))
	}
	if t == avroDurationType {
		// A representative non-zero duration, so the parity net exercises the
		// 12-byte fixed payload rather than an all-zero wire. Without this the
		// Struct case below would zero each uint32 field: a valid round-trip, but
		// one that never moves a non-zero byte through the duration codec.
		return reflect.ValueOf(Duration{Months: 3, Days: 4, Milliseconds: 5})
	}
	switch t.Kind() {
	case reflect.Pointer:
		if onPath[t.Elem()] {
			return reflect.Zero(t) // nil pointer breaks a *Node->Node->*Node cycle
		}
		p := reflect.New(t.Elem())
		p.Elem().Set(sampleValuePath(t.Elem(), withSamplePath(onPath, t.Elem())))
		return p
	case reflect.Slice:
		if onPath[t.Elem()] {
			return reflect.MakeSlice(t, 0, 0) // empty slice breaks a []S->S cycle
		}
		sl := reflect.MakeSlice(t, 1, 1)
		sl.Index(0).Set(sampleValuePath(t.Elem(), withSamplePath(onPath, t.Elem())))
		return sl
	case reflect.Array:
		a := reflect.New(t).Elem()
		if onPath[t.Elem()] {
			return a // zero-filled array breaks an [N]A->A cycle
		}
		next := withSamplePath(onPath, t.Elem())
		for i := 0; i < t.Len(); i++ {
			a.Index(i).Set(sampleValuePath(t.Elem(), next))
		}
		return a
	case reflect.Map:
		m := reflect.MakeMap(t)
		if onPath[t.Elem()] || onPath[t.Key()] {
			return m // empty map breaks a map[K]M->M cycle
		}
		m.SetMapIndex(sampleValuePath(t.Key(), withSamplePath(onPath, t.Key())),
			sampleValuePath(t.Elem(), withSamplePath(onPath, t.Elem())))
		return m
	case reflect.Struct:
		v := reflect.New(t).Elem()
		if onPath[t] {
			return v // zero struct breaks a by-value struct cycle
		}
		next := withSamplePath(onPath, t)
		for i := 0; i < t.NumField(); i++ {
			if t.Field(i).IsExported() {
				v.Field(i).Set(sampleValuePath(t.Field(i).Type, next))
			}
		}
		return v
	case reflect.String:
		// "1" is a valid json.Number and a valid string/map-key, so it works for
		// every String-kind type the sweep carries.
		return reflect.ValueOf("1").Convert(t)
	default:
		return reflect.New(t).Elem() // zero is representative for scalars/time
	}
}

// withSamplePath returns a copy of onPath with t added. Copy-on-descend, so
// sibling fields do not see each other's path; only a type reaching itself is
// cut.
func withSamplePath(onPath map[reflect.Type]bool, t reflect.Type) map[reflect.Type]bool {
	next := make(map[reflect.Type]bool, len(onPath)+1)
	for k := range onPath {
		next[k] = true
	}
	next[t] = true
	return next
}

// Recursive non-struct Go types have a cyclic type graph. inferType's
// pointer/slice/map arms recurse on the element type, so without a depth bound
// we recurse until the goroutine stack overflows and the process dies. The
// bound makes us return a clean error instead. A recursive *struct* is
// unaffected: inferRecord registers the type name before recursing, so a
// self-reference becomes a name reference. Non-vacuity: reverting the depth
// bound makes each of these stack-overflow at SchemaFor time, killing the test
// binary rather than failing one case, so these pins assert the post-fix clean
// error directly.
type sfRecursiveSlice []sfRecursiveSlice
type sfRecursivePtr *sfRecursivePtr
type sfRecursiveMap map[string]sfRecursiveMap

// sfCyclicFamilies are the three shapes a Go type graph can close a cycle in
// without a struct to break it. A struct terminates by registering its name
// before recursing into its fields. These register nothing, so every walker
// over a Go type graph has to carry its own ceiling.
var sfCyclicFamilies = []struct {
	name string
	typ  reflect.Type
}{
	{"slice", reflect.TypeFor[sfRecursiveSlice]()},
	{"pointer", reflect.TypeFor[sfRecursivePtr]()},
	{"map", reflect.TypeFor[sfRecursiveMap]()},
}

// TestMatrix_CyclicGoTypeBoundedAtEveryEntryPoint crosses the cyclic families
// with the entry points that walk a Go type graph. Each entry point carries
// its own ceiling, constant and error, and the suite reached them one at a
// time: the schema builder had a cell per family, the custom-decode pointer
// walk a single pointer cell, and the plain decode and encode walks none.
//
// The axis is the entry-point set, because a ceiling is not a property of the
// type but of each walker, and a walker added without one does not fail
// anywhere else. Every cell asserts the same thing: the call *terminates*,
// with an error rather than a panic or stack overflow. An unbounded walk takes
// the process down, so "returned at all" is the assertion and the timeout is a
// hang detector.
func TestMatrix_CyclicGoTypeBoundedAtEveryEntryPoint(t *testing.T) {
	t.Parallel()
	// Generous, because it only distinguishes "returned" from "did not". A
	// bounded walk over these types returns in microseconds.
	const hangTimeout = 10 * time.Second

	customLong := CustomType{AvroType: "long", Decode: func(v any, _ *SchemaNode) (any, error) { return v, nil }}
	plainLong := MustParse(`"long"`)
	customSchema := MustParse(`"long"`, customLong)
	wire, err := plainLong.Encode(int64(5))
	if err != nil {
		t.Fatalf("encode probe wire: %v", err)
	}

	entries := []struct {
		name string
		// namesBound marks an entry point whose error must say *why*, so a user
		// hitting the ceiling can act on it. The decode and encode walks report
		// the ordinary type mismatch instead, which is the documented shape
		// there.
		namesBound bool
		run        func(reflect.Type) error
	}{
		{"schemafor", true, func(ft reflect.Type) error {
			fields := []reflect.StructField{{Name: "F", Type: ft, Tag: `avro:"f"`}}
			st := reflect.StructOf(fields)
			seen := make(map[reflect.Type]seenForm)
			_, err := inferRecord(st, "Top", schemaOpts{}, seen, nil, make(appliedTypeAliases), nil)
			return err
		}},
		{"custom-decode", false, func(ft reflect.Type) error {
			_, err := customSchema.Decode(wire, reflect.New(ft).Interface())
			return err
		}},
		{"plain-decode", false, func(ft reflect.Type) error {
			_, err := plainLong.Decode(wire, reflect.New(ft).Interface())
			return err
		}},
		{"encode", false, func(ft reflect.Type) error {
			_, err := plainLong.Encode(reflect.New(ft).Elem().Interface())
			return err
		}},
	}

	// Liveness floor, counted inside the cell. An entry point that started
	// returning nil, or a family that stopped being cyclic, would leave its
	// walker's ceiling unexercised.
	bounded := 0

	for _, fam := range sfCyclicFamilies {
		for _, e := range entries {
			t.Run(fam.name+"/"+e.name, func(t *testing.T) {
				type result struct {
					err   error
					panic any
				}
				done := make(chan result, 1)
				go func() {
					defer func() {
						if r := recover(); r != nil {
							done <- result{panic: r}
						}
					}()
					done <- result{err: e.run(fam.typ)}
				}()
				select {
				case got := <-done:
					if got.panic != nil {
						t.Fatalf("walking a cyclic %s panicked instead of hitting a ceiling: %v", fam.name, got.panic)
					}
					if got.err == nil {
						t.Fatalf("walking a cyclic %s returned no error; the walk either found a schema for a type that has none, or silently truncated one", fam.name)
					}
					if e.namesBound &&
						!strings.Contains(got.err.Error(), "recursive") &&
						!strings.Contains(got.err.Error(), "nests too deeply") &&
						!strings.Contains(got.err.Error(), "nests deeper") {
						t.Fatalf("error does not name the recursion or depth cause: %v", got.err)
					}
					bounded++
				case <-time.After(hangTimeout):
					t.Fatalf("walking a cyclic %s did not terminate: the %s walk has no ceiling", fam.name, e.name)
				}
			})
		}
	}
	if want := len(sfCyclicFamilies) * len(entries); bounded != want {
		t.Errorf("%d of %d entry-point cells reached a ceiling", bounded, want)
	}
}

func TestRegression_SchemaForRecursiveNonStructTypeErrors(t *testing.T) {
	wantErr := func(t *testing.T, _ *Schema, err error) {
		t.Helper()
		if err == nil {
			t.Fatal("expected a recursion error, got nil")
		}
		// slice/map recurse to the maxDepth ceiling ("nests too deeply or is
		// recursive"). A cyclic pointer type (type P *P) is an unbounded
		// consecutive-pointer chain, caught earlier at the codec's unwrap cap
		// ("pointer chain nests deeper than the codec supports"). Either names the
		// recursion/depth cause.
		if !strings.Contains(err.Error(), "recursive") &&
			!strings.Contains(err.Error(), "nests too deeply") &&
			!strings.Contains(err.Error(), "nests deeper") {
			t.Fatalf("error should name the recursion/depth cause, got: %v", err)
		}
	}
	t.Run("slice", func(t *testing.T) {
		type R struct {
			F sfRecursiveSlice `avro:"f"`
		}
		s, err := SchemaFor[R]()
		wantErr(t, s, err)
	})
	t.Run("pointer", func(t *testing.T) {
		type R struct {
			F sfRecursivePtr `avro:"f"`
		}
		s, err := SchemaFor[R]()
		wantErr(t, s, err)
	})
	t.Run("map", func(t *testing.T) {
		type R struct {
			F sfRecursiveMap `avro:"f"`
		}
		s, err := SchemaFor[R]()
		wantErr(t, s, err)
	})
}

// The depth bound must not false-reject nested non-struct containers: a
// handful of pointer, slice, and map levels, or as many arrays as maxDepth
// allows, where a pointer and a leaf count no level. Past that, the schema
// does not build.
func TestSchemaForNestedNonStructContainersStillBuild(t *testing.T) {
	type R struct {
		A [][]int32                    `avro:"a"`
		B map[string][]*int64          `avro:"b"`
		C map[string]map[string]string `avro:"c"`
	}
	// nested wraps int64 in n slices, each of a pointer to the next when ptr
	// is set.
	nested := func(n int, ptr bool) reflect.Type {
		t := reflect.TypeFor[int64]()
		for range n {
			if ptr {
				t = reflect.PointerTo(t)
			}
			t = reflect.SliceOf(t)
		}
		return t
	}
	inRecord := func(t reflect.Type) reflect.Type {
		return reflect.StructOf([]reflect.StructField{{Name: "X", Type: t, Tag: `avro:"x"`}})
	}
	for _, c := range []struct {
		name string
		t    reflect.Type
		want string // a part of the error, or "" where the schema builds
	}{
		{"ordinary nested containers", reflect.TypeFor[R](), ""},
		{"a record and 999 slices of pointers", inRecord(nested(999, true)), ""},
		{"a record and 1000 slices of pointers", inRecord(nested(1000, true)), "nests deeper than the supported limit"},
		{"1000 slices", nested(1000, false), ""},
		{"1001 slices", nested(1001, false), "nests too deeply or is recursive"},
	} {
		_, err := schemaFor(c.t, WithName("R"))
		if c.want == "" && err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
		if c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
			t.Errorf("%s: got %v, want an error that the type nests too deeply", c.name, err)
		}
	}
}

// Control: a self-referential *struct* (linked list) still builds and
// round-trips. The depth bound must not break legitimate recursive structs,
// which terminate via inferRecord's seen[t] name registration.
func TestSchemaForRecursiveStructStillBuilds(t *testing.T) {
	type LinkedNode struct {
		Val  int32       `avro:"val"`
		Next *LinkedNode `avro:"next"`
	}
	for _, opts := range [][]SchemaOpt{
		nil,
		{WithNamespace("c")},
		{WithName("a.B")},
		{WithName("a.B"), WithNamespace("c")},
	} {
		s, err := SchemaFor[LinkedNode](opts...)
		if err != nil {
			t.Fatalf("recursive struct must build with %v: %v", opts, err)
		}
		in := &LinkedNode{Val: 1, Next: &LinkedNode{Val: 2}}
		b, err := s.Encode(in)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		var got LinkedNode
		mustDecode(t, s, b, &got)
		if got.Val != 1 || got.Next == nil || got.Next.Val != 2 {
			t.Fatalf("round-trip mismatch: %+v", got)
		}
	}
}

// checkIntDefaultFitsGoKind peels pointer levels off a field's Go type to
// range-check an integer default. When a CustomType matches the field,
// inferType returns before its own (bounded) recursion, so a recursive pointer
// field carrying a default reaches this peel. The peel must terminate, bounded
// by maxIndirectDepth, not loop forever. The watchdog makes a regression fail
// by timeout rather than hang the suite.
func TestRegression_SchemaForRecursivePtrDefaultTerminates(t *testing.T) {
	type R struct {
		F sfRecursivePtr `avro:"f,default=5"`
	}
	done := make(chan struct{}, 1)
	go func() {
		_, _ = SchemaFor[R](CustomType{
			GoType:   reflect.TypeFor[sfRecursivePtr](),
			AvroType: "long",
		})
		done <- struct{}{}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("SchemaFor did not terminate (checkIntDefaultFitsGoKind pointer peel unbounded)")
	}
}

// ---------- schema_for_scope_test.go ----------

// A CustomType.Schema is an independently-authored schema tree with its own
// namespace scoping. We embed it into the tree we infer, so the composed
// schema must preserve every declared fullname exactly. The spec defines a
// type's identity as its *fullname*, with the dotted and split spellings
// denoting the same name, and bare references resolving in the enclosing
// definition's namespace. These pins hold us to that contract for the three
// composition shapes that exercise it: a namespaced type shared across fields,
// distinct fullnames sharing a short name, and a null-namespace type embedded
// under WithNamespace.

type scopePinMoney struct{ Cents int64 }

type scopePinTwoFields struct {
	F1 scopePinMoney
	F2 scopePinMoney
}

// customSchemaFor builds the CustomType wiring for a Schema-carrying custom
// used by the pins below. GoType matches the struct field, and Schema supplies
// the emitted definition.
func customSchemaFor(t *testing.T, goType reflect.Type, schemaJSON string) CustomType {
	t.Helper()
	s, err := Parse(schemaJSON)
	if err != nil {
		t.Fatalf("parse custom schema: %v", err)
	}
	root := s.Root()
	return CustomType{GoType: goType, Schema: root}
}

// namedFullname reports the fullname a field's type denotes. For a named
// definition it joins the declared namespace and name. For a name reference,
// which the metadata API surfaces as a bare node whose Type holds the
// reference spelling, it is the spelling itself: a dotted reference is a
// fullname, and a bare reference is emitted only where it equals the
// referent's null-namespace fullname.
func namedFullname(n SchemaNode) string {
	switch n.Type {
	case "record", "error", "enum", "fixed":
		if n.Namespace == "" || strings.Contains(n.Name, ".") {
			return n.Name
		}
		return n.Namespace + "." + n.Name
	case "null", "boolean", "int", "long", "float", "double", "string", "bytes", "array", "map", "union":
		return ""
	default:
		return n.Type
	}
}

type scopePinOneField struct {
	F1 scopePinMoney
}

// We build on a private copy of a CustomType.Schema's rendered tree. The
// metadata walk hands Props container values over by reference when they need
// no JSON fixup, and the composition walkers (namespace pinning, named-type
// dedup) write into the tree they are given. Without the copy a build would
// write into the caller's own storage.
func TestRegression_SchemaForLeavesCallerSchemaStorageUnmutated(t *testing.T) {
	userOwned := map[string]any{"type": "fixed", "name": "F", "size": 1}
	want := map[string]any{"type": "fixed", "name": "F", "size": 1}
	ct := CustomType{
		GoType: reflect.TypeFor[scopePinMoney](),
		Schema: &SchemaNode{Type: "string", Props: map[string]any{"items": userOwned}},
	}
	if _, err := SchemaFor[scopePinOneField](WithNamespace("com.example"), ct); err != nil {
		t.Fatalf("build: %v", err)
	}
	if !reflect.DeepEqual(userOwned, want) {
		t.Fatalf("SchemaFor mutated caller-owned Props storage:\n got:  %v\n want: %v", userOwned, want)
	}
}

// Every axis of the schema-tree walk budget must surface as a build error from
// SchemaFor, matching the error-reporting posture of SchemaNode.Schema, which
// is the same deduper-carrying walk: the bytes axis (scalar payload), the
// nodes axis (emitted node count), and the unnamed-cycle detection. A modest
// schema stays well under every budget, the success control.
func TestMatrix_SchemaForCustomSchemaBudgetAxes(t *testing.T) {
	t.Parallel()
	build := func(node *SchemaNode) error {
		ct := CustomType{GoType: reflect.TypeFor[scopePinMoney](), Schema: node}
		_, err := SchemaFor[scopePinOneField](ct)
		return err
	}

	t.Run("bytes", func(t *testing.T) {
		huge := strings.Repeat("x", 1<<26+1024)
		err := build(&SchemaNode{Type: "fixed", Name: "F", Size: 4, Props: map[string]any{"p": huge}})
		if err == nil || !strings.Contains(err.Error(), "bytes") {
			t.Fatalf("bytes-axis overflow must fail the build with the budget error, got: %v", err)
		}
	})
	t.Run("nodes", func(t *testing.T) {
		wide := make([]any, 1<<20+1024)
		for i := range wide {
			wide[i] = 0
		}
		err := build(&SchemaNode{Type: "fixed", Name: "F", Size: 4, Props: map[string]any{"p": wide}})
		if err == nil || !strings.Contains(err.Error(), "nodes") {
			t.Fatalf("nodes-axis overflow must fail the build with the budget error, got: %v", err)
		}
	})
	t.Run("cycle", func(t *testing.T) {
		n := &SchemaNode{Type: "array"}
		n.Items = n
		err := build(n)
		if err == nil || !strings.Contains(err.Error(), "cyclic") {
			t.Fatalf("an unnamed pointer cycle must fail the build with the cycle error, got: %v", err)
		}
	})
	t.Run("control", func(t *testing.T) {
		if err := build(&SchemaNode{Type: "fixed", Name: "F", Size: 4,
			Props: map[string]any{"p": strings.Repeat("x", 1<<10)}}); err != nil {
			t.Fatalf("a modest custom schema must build: %v", err)
		}
	})
}

// Control: the *dotted* spelling of the shared-type pin. The parser stores a
// dotted name verbatim, so this spelling worked before the split spelling did.
// It must keep working, and per the spec the two spellings must agree.
func TestRegression_SchemaForDottedCustomSchemaControl(t *testing.T) {
	ct := customSchemaFor(t, reflect.TypeFor[scopePinMoney](),
		`{"type":"record","name":"a.X","fields":[{"name":"n","type":"int"}]}`)
	s, err := SchemaFor[scopePinTwoFields](ct)
	if err != nil {
		t.Fatalf("SchemaFor with a dotted-name custom schema on two fields: %v", err)
	}
	root := s.Root()
	for i := range root.Fields {
		if got := namedFullname(root.Fields[i].Type); got != "a.X" {
			t.Errorf("field %q type fullname = %q, want %q", root.Fields[i].Name, got, "a.X")
		}
	}
	if _, err := Parse(s.String()); err != nil {
		t.Errorf("SchemaFor output does not re-parse: %v", err)
	}
}

// Marker Go types: the first defines a named type, such as the type named
// "union", and a CustomType for the second references it.
type (
	unionNamedDef struct{ X int64 }
	unionNamedRef struct{ X int64 }
)

// TestSchemaForCustomSchemaReferencesUnionNamedType: one CustomType's Schema
// can reference a type that another CustomType's Schema defines. A reference
// to a type named "union" that carries a property waits for the whole tree
// before SchemaFor writes it, and a pointer field puts it inside a union.
func TestSchemaForCustomSchemaReferencesUnionNamedType(t *testing.T) {
	type holder struct {
		D unionNamedDef
		R *unionNamedRef
	}
	def := CustomType{GoType: reflect.TypeFor[unionNamedDef](), Schema: &SchemaNode{Type: "fixed", Name: "union", Size: 1}}
	ref := func(p any) CustomType {
		return CustomType{GoType: reflect.TypeFor[unionNamedRef](), Schema: &SchemaNode{Type: "union", Props: map[string]any{"p": p}}}
	}
	s, err := SchemaFor[holder](def, ref("x"))
	if err != nil {
		t.Fatal(err)
	}
	want := mustParse(t, `{"type":"record","name":"holder","fields":[{"name":"D","type":{"type":"fixed","name":"union","size":1}},
		{"name":"R","type":["null",{"type":"union","p":"x"}],"default":null}]}`)
	if !bytes.Equal(s.Canonical(), want.Canonical()) || !strings.Contains(s.String(), `"p":"x"`) {
		t.Errorf("got %s, want %s", s, want)
	}
	// A property json cannot write fails the build.
	if _, err := SchemaFor[holder](def, ref(rtNamedFloat(math.NaN()))); err == nil || !strings.Contains(err.Error(), "NaN") {
		t.Errorf("a NaN property: %v, want an error that names NaN", err)
	}
}

// ---------- schema_for_straykey_test.go ----------

// Marker Go types for the stray-structural-key pins. Identity only matters
// within one test.
type (
	strayKeyCarrier struct{ X int64 }
	strayKeyRealA   struct{ Y int64 }
)

// realNXNode returns a caller SchemaNode defining n.X with an int field.
func realNXNode() *SchemaNode {
	return &SchemaNode{
		Type: "record", Name: "n.X",
		Fields: []SchemaField{{Name: "a", Type: SchemaNode{Type: "int"}}},
	}
}

// jsonReencode round-trips v through JSON, so trees built with different
// container types (say []any vs []map[string]any) and numeric widths compare
// structurally.
func jsonReencode(t *testing.T, v any) any {
	t.Helper()
	b := mustMarshal(t, v)
	var out any
	mustUnmarshal(t, b, &out)
	return out
}

// strayUnderF1 extracts fields[0].type[key] from a schema's stored text.
func strayUnderF1(t *testing.T, s *Schema, key string) any {
	t.Helper()
	var root map[string]any
	if err := json.Unmarshal([]byte(s.String()), &root); err != nil {
		t.Fatalf("composed schema text does not unmarshal: %v", err)
	}
	fields, _ := root["fields"].([]any)
	if len(fields) == 0 {
		t.Fatalf("composed schema has no fields: %s", s.String())
	}
	f0, _ := fields[0].(map[string]any)
	typ, _ := f0["type"].(map[string]any)
	if typ == nil {
		t.Fatalf("composed F1 type is not an object: %s", s.String())
	}
	return typ[key]
}

// Under WithNamespace, the scope pin must not inject "namespace":"" into a
// named-kind-shaped value inside an inert stray. The parser treats the stray
// as captured metadata, so the injection is a silent alteration of caller
// metadata in the stored schema text.
func TestRegression_StrayStructuralKeyPinInjection(t *testing.T) {
	stray := map[string]any{
		"type": "record", "name": "Bare",
		"fields": []any{map[string]any{"name": "a", "type": "int"}},
	}
	ct := CustomType{
		GoType: reflect.TypeFor[strayKeyCarrier](),
		Schema: &SchemaNode{Type: "int", Props: map[string]any{"items": stray}},
	}
	type S struct{ F1 strayKeyCarrier }
	s, err := SchemaFor[S](WithCustomType(ct), WithNamespace("x.y"))
	if err != nil {
		t.Fatalf("build failed: %v", err)
	}
	want := jsonReencode(t, map[string]any{
		"type": "record", "name": "Bare",
		"fields": []any{map[string]any{"name": "a", "type": "int"}},
	})
	if got := strayUnderF1(t, s, "items"); !reflect.DeepEqual(got, want) {
		t.Errorf("stray value altered by composition (scope pin wrote into it):\n got:  %#v\n want: %#v", got, want)
	}
}

// Control: the identical builds without the stray succeed.
func TestStrayStructuralKeyControl(t *testing.T) {
	ct1 := CustomType{GoType: reflect.TypeFor[strayKeyCarrier](), Schema: &SchemaNode{Type: "int"}}
	ct2 := CustomType{GoType: reflect.TypeFor[strayKeyRealA](), Schema: realNXNode()}
	type S struct {
		F1 strayKeyCarrier
		F2 strayKeyRealA
	}
	if _, err := SchemaFor[S](WithCustomType(ct1), WithCustomType(ct2)); err != nil {
		t.Fatalf("no-stray control failed: %v", err)
	}
	type S2 struct{ F1 strayKeyRealA }
	if _, err := SchemaFor[S2](WithCustomType(ct2), WithNamespace("x.y")); err != nil {
		t.Fatalf("no-stray namespaced control failed: %v", err)
	}
}

// strayMatrixThird is the matrix's third marker type, alongside
// scopeMatrixPrimary / scopeMatrixPartner, so one cell can carry a stray-key
// custom plus two same-definition customs.
type strayMatrixThird struct{ C int64 }

// TestMatrix_SchemaForStrayStructuralKey crosses every carrier kind with every
// structural key the kind does NOT bind, a spread of stray bodies, both build
// scopes, and one-vs-two occurrences of a genuine same-fullname definition.
// The per-cell oracle is the parser itself:
//
//   - verdict parity: our accept/reject equals Parse's verdict on the
//     hand-composed counterfactual tree carrying the same stray verbatim;
//   - preservation: on accepted cells the stray survives byte-identical in the
//     composed text, never walked, rewritten, or injected into;
//   - genuine behavior: the real definition stays a full inline body and a
//     second occurrence still dedups to a name reference.
//
// Cells where the key *is* the kind's defining key are the genuine-schema
// controls pinned by the scope and casefold matrices, so they are skipped.
func TestMatrix_SchemaForStrayStructuralKey(t *testing.T) {
	// bodyJSON builds a fresh tree per call. The planted copy and the
	// counterfactual copy must be independent, so a (hypothetically) misbehaving
	// walker mutating one cannot corrupt the other's oracle.
	bodyJSON := func(body string) any {
		switch body {
		case "identdef":
			return map[string]any{"type": "record", "name": "n.X",
				"fields": []any{map[string]any{"name": "a", "type": "int"}}}
		case "diffdef":
			return map[string]any{"type": "record", "name": "n.X",
				"fields": []any{map[string]any{"name": "a", "type": "long"}}}
		case "baredef":
			// Bare-named: the shape the scope pin's injection arm targets. A
			// dotted name pins its own scope and is skipped.
			return map[string]any{"type": "record", "name": "Bare",
				"fields": []any{map[string]any{"name": "a", "type": "int"}}}
		case "plain":
			return map[string]any{"type": "array", "items": "long"}
		case "nonschema":
			return 42
		}
		return nil
	}

	carrierNode := func(kind string) *SchemaNode {
		switch kind {
		case "fixed":
			return &SchemaNode{Type: "fixed", Name: "FX", Size: 2}
		case "enum":
			return &SchemaNode{Type: "enum", Name: "EN", Symbols: []string{"A"}}
		case "record":
			return &SchemaNode{Type: "record", Name: "RC",
				Fields: []SchemaField{{Name: "a", Type: SchemaNode{Type: "int"}}}}
		case "array":
			return &SchemaNode{Type: "array", Items: &SchemaNode{Type: "int"}}
		case "map":
			return &SchemaNode{Type: "map", Values: &SchemaNode{Type: "int"}}
		}
		return &SchemaNode{Type: kind}
	}
	carrierJSON := func(kind string) map[string]any {
		switch kind {
		case "fixed":
			return map[string]any{"type": "fixed", "name": "FX", "size": 2}
		case "enum":
			return map[string]any{"type": "enum", "name": "EN", "symbols": []any{"A"}}
		case "record":
			return map[string]any{"type": "record", "name": "RC",
				"fields": []any{map[string]any{"name": "a", "type": "int"}}}
		case "array":
			return map[string]any{"type": "array", "items": "int"}
		case "map":
			return map[string]any{"type": "map", "values": "int"}
		}
		return map[string]any{"type": kind}
	}

	definingKey := map[string]string{"array": "items", "map": "values", "record": "fields"}

	for _, kind := range []string{"int", "string", "fixed", "enum", "record", "array", "map"} {
		for _, key := range []string{"items", "values", "fields"} {
			if definingKey[kind] == key {
				continue // the genuine schema position, not a stray
			}
			for _, route := range []string{"props", "typed"} {
				for _, body := range []string{"identdef", "diffdef", "baredef", "plain", "nonschema"} {
					if route == "typed" && body == "nonschema" {
						continue // a non-schema value has no SchemaNode spelling
					}
					for _, ns := range []string{"", "b"} {
						if route == "typed" && ns != "" {
							// The typed route's expected stray image is the node's
							// render, which at a namespaced scope adds the
							// "namespace":"" escape for bare-named defs. The props
							// route covers the ns axis.
							continue
						}
						for _, occ := range []int{1, 2} {
							name := kind + "/" + key + "/" + body + "/occ" + string(rune('0'+occ))
							if ns != "" {
								name += "/ns"
							}
							if route == "typed" {
								name += "/typed"
							}
							t.Run(name, func(t *testing.T) {
								// Two planting routes for a key the node's kind does not
								// bind. "props": the value rides in Props and the render
								// emits it verbatim. "typed": the caller sets the
								// structural field directly, and the render preserves it
								// as-written too, since bare-string emission requires
								// structural emptiness. Both routes compose the same schema
								// text. A "fields" stray wraps its body in a proper field
								// list so it decodes.
								strayFor := func() any {
									switch {
									case body == "nonschema":
										return 42
									case key == "fields":
										return []any{map[string]any{"name": "f", "type": bodyJSON(body)}}
									}
									return bodyJSON(body)
								}
								bodyNode := func() *SchemaNode {
									switch body {
									case "identdef":
										return &SchemaNode{Type: "record", Name: "n.X",
											Fields: []SchemaField{{Name: "a", Type: SchemaNode{Type: "int"}}}}
									case "diffdef":
										return &SchemaNode{Type: "record", Name: "n.X",
											Fields: []SchemaField{{Name: "a", Type: SchemaNode{Type: "long"}}}}
									case "baredef":
										return &SchemaNode{Type: "record", Name: "Bare",
											Fields: []SchemaField{{Name: "a", Type: SchemaNode{Type: "int"}}}}
									case "plain":
										return &SchemaNode{Type: "array", Items: &SchemaNode{Type: "long"}}
									}
									return nil
								}
								carrier := carrierNode(kind)
								if route == "props" {
									carrier.Props = map[string]any{key: strayFor()}
								} else {
									switch key {
									case "items":
										carrier.Items = bodyNode()
									case "values":
										carrier.Values = bodyNode()
									case "fields":
										carrier.Fields = []SchemaField{{Name: "f", Type: *bodyNode()}}
									}
								}
								strayJSON := strayFor()

								customs := []CustomType{
									{GoType: reflect.TypeFor[scopeMatrixPrimary](), Schema: carrier},
									{GoType: reflect.TypeFor[scopeMatrixPartner](), Schema: realNXNode()},
								}
								fields := []reflect.StructField{
									{Name: "F1", Type: reflect.TypeFor[scopeMatrixPrimary]()},
									{Name: "F2", Type: reflect.TypeFor[scopeMatrixPartner]()},
								}
								if occ == 2 {
									customs = append(customs,
										CustomType{GoType: reflect.TypeFor[strayMatrixThird](), Schema: realNXNode()})
									fields = append(fields,
										reflect.StructField{Name: "F3", Type: reflect.TypeFor[strayMatrixThird]()})
								}

								// Hand-composed counterfactual: same carrier plus stray
								// verbatim, the real definition inline once, a reference at
								// the second occurrence.
								cfCarrier := carrierJSON(kind)
								cfCarrier[key] = strayJSON
								cfFields := []any{
									map[string]any{"name": "F1", "type": cfCarrier},
									map[string]any{"name": "F2", "type": bodyJSON("identdef")},
								}
								if occ == 2 {
									cfFields = append(cfFields, map[string]any{"name": "F3", "type": "n.X"})
								}
								cfRoot := map[string]any{"type": "record", "name": "Top", "fields": cfFields}
								if ns != "" {
									cfRoot["namespace"] = ns
								}
								cfText, err := json.Marshal(cfRoot)
								if err != nil {
									t.Fatalf("marshal counterfactual: %v", err)
								}
								_, cfErr := Parse(string(cfText))

								s, err := schemaForScopeCell(t, fields, ns, customs)
								if (err == nil) != (cfErr == nil) {
									t.Fatalf("verdict parity broken:\n build: %v\n parse of counterfactual: %v", err, cfErr)
								}
								if err != nil {
									return // reject cell: parity established
								}

								var root map[string]any
								if err := json.Unmarshal([]byte(s.String()), &root); err != nil {
									t.Fatalf("composed text: %v", err)
								}
								composed, _ := root["fields"].([]any)
								if len(composed) < 2 {
									t.Fatalf("composed fields missing: %s", s.String())
								}
								f1type, _ := composed[0].(map[string]any)["type"].(map[string]any)
								if f1type == nil {
									t.Fatalf("composed F1 type not an object: %s", s.String())
								}
								if got, want := f1type[key], jsonReencode(t, strayJSON); !reflect.DeepEqual(got, want) {
									t.Errorf("stray not preserved verbatim:\n got:  %#v\n want: %#v", got, want)
								}
								f2type, _ := composed[1].(map[string]any)["type"].(map[string]any)
								if f2type == nil || f2type["name"] != "n.X" {
									t.Errorf("real definition not inline at F2: %s", s.String())
								}
								if occ == 2 {
									if ref, _ := composed[2].(map[string]any)["type"].(string); ref != "n.X" {
										t.Errorf("second genuine occurrence did not dedup to a reference: %s", s.String())
									}
								}
							})
						}
					}
				}
			}
		}
	}
}

// Go types for TestMatrix_TypeAliasAliasOwnership: a record, a fixed, and a
// record whose own field references it with a type-alias.
type (
	aliasRec struct{ A int32 }
	aliasFix [2]byte

	aliasNode struct {
		V    int32
		Next *aliasNode `avro:"next,type-alias=Extra"`
	}
	aliasNodeOther struct {
		V    int32
		Next *aliasNodeOther `avro:"next,type-alias=Other"`
	}
)

// TestMatrix_TypeAliasAliasOwnership drives a type-alias'd field through every
// named kind whose CustomType.Schema carries caller []string inputs (type
// aliases; enum symbols; record field aliases), and through a Go struct, a Go
// [N]byte, and avro.Duration, at each build scope. The type occurs on one
// field, on two fields with the tag on both, on the first, or on the second,
// with different tags on the two, or as a tagged reference from inside
// itself. The harness plants a sentinel past the length of every caller
// slice, so any append we make into caller-owned backing memory, rather than
// into our own copy, fails the cell. The composed type must carry the
// declared aliases plus the tag alias, once. A tag on a later field only is
// an error, as are two different tags.
func TestMatrix_TypeAliasAliasOwnership(t *testing.T) {
	primary := reflect.TypeFor[scopeMatrixPrimary]()
	occurrences := []string{"one", "both", "first", "second", "conflict", "self", "self-untagged", "self-conflict"}
	for _, kind := range []string{"fixed", "enum", "record", "go-struct", "go-fixed", "duration"} {
		for _, sc := range scopeAxis() {
			for _, occ := range occurrences {
				if strings.HasPrefix(occ, "self") && kind != "go-struct" {
					continue
				}
				t.Run(kind+"/"+sc.label+"/"+occ, func(t *testing.T) {
					var customs []CustomType
					var declared []string
					typ := primary
					var short string
					switch kind {
					case "fixed":
						declared, short = []string{"OldF"}, "FX"
						customs = []CustomType{{GoType: primary, Schema: &SchemaNode{Type: "fixed", Name: short, Size: 2,
							Aliases: []string{"OldF"}}}}
					case "enum":
						declared, short = []string{"OldE"}, "EN"
						customs = []CustomType{{GoType: primary, Schema: &SchemaNode{Type: "enum", Name: short, Symbols: []string{"A"},
							Aliases: []string{"OldE"}}}}
					case "record":
						declared, short = []string{"OldR"}, "RC"
						customs = []CustomType{{GoType: primary, Schema: &SchemaNode{Type: "record", Name: short,
							Aliases: []string{"OldR"},
							Fields: []SchemaField{{Name: "a", Type: SchemaNode{Type: "int"},
								Aliases: []string{"olda"}}}}}}
					case "go-struct":
						typ, short = reflect.TypeFor[aliasRec](), "aliasRec"
					case "go-fixed":
						typ, short = reflect.TypeFor[aliasFix](), "aliasFix"
					case "duration":
						typ, short = avroDurationType, "duration"
					}
					tagged := func(name, alias string) reflect.StructField {
						return reflect.StructField{Name: name, Type: typ, Tag: reflect.StructTag(`avro:",type-alias=` + alias + `"`)}
					}
					plain := reflect.StructField{Name: "F2", Type: typ}
					var fields []reflect.StructField
					var wantErr string
					switch occ {
					case "one":
						fields = []reflect.StructField{tagged("F1", "Extra")}
					case "both":
						fields = []reflect.StructField{tagged("F1", "Extra"), tagged("F2", "Extra")}
					case "first":
						fields = []reflect.StructField{tagged("F1", "Extra"), plain}
					case "second":
						plain.Name = "F1"
						fields = []reflect.StructField{plain, tagged("F2", "Extra")}
						wantErr = `type-alias on field "F2" has no effect`
					case "conflict":
						fields = []reflect.StructField{tagged("F1", "Extra"), tagged("F2", "Other")}
						wantErr = `type-alias on field "F2" conflicts`
					case "self":
						short = "aliasNode"
						fields = []reflect.StructField{{Name: "F1", Type: reflect.TypeFor[*aliasNode](), Tag: `avro:",type-alias=Extra"`}}
					case "self-untagged":
						fields = []reflect.StructField{{Name: "F1", Type: reflect.TypeFor[*aliasNode]()}}
						full := "aliasNode"
						if sc.inner() != "" {
							full = sc.inner() + "." + full
						}
						wantErr = `type-alias on field "next" has no effect: the field references type "` + full +
							`"; put the type-alias on the field that defines the type (the top record takes no type-alias from a field)`
					case "self-conflict":
						fields = []reflect.StructField{{Name: "F1", Type: reflect.TypeFor[*aliasNodeOther](), Tag: `avro:",type-alias=Extra"`}}
						wantErr = `type-alias on field "next" conflicts`
					}
					s, err := schemaForScopeCell(t, fields, sc.ns, customs, sc.opts()...)
					if wantErr != "" {
						if err == nil || !strings.Contains(err.Error(), wantErr) {
							t.Fatalf("got error %v, want %q", err, wantErr)
						}
						return
					}
					if err != nil {
						t.Fatalf("build failed: %v", err)
					}
					want := append(declared, "Extra")
					if got := findNodeAliases(*s.Root(), short); !reflect.DeepEqual(got, want) {
						t.Errorf("composed aliases = %#v, want %v: %s", got, want, s)
					}
				})
			}
		}
	}
}

// ---------- schemafor_roundtrip_generative_test.go ----------

// ===========================================================================
// The generative SchemaFor round-trip self-consistency net.
//
// SchemaFor (Go type -> Avro schema) is twmb-unique. Go->Avro inference is not
// a standardized transform, so there is no spec, Java, or fastavro counterpart
// to differential against, and the schema->value matrix, the encode/decode
// parity invariant, the external oracles, and a byte-fuzzer all sail past it.
// A fuzzer cannot synthesize a Go field type, and SchemaFor[T] is compile-time
// generic. Its one machine-checkable contract is round-trip self-consistency:
// for every Go type T, SchemaFor[T] must either
//
//	(a) build a schema our own codecs round-trip a value of T through, on both
//	    the binary and the JSON wire, so a path divergence is caught too, or
//	(b) reject cleanly at build time, a non-empty error and no panic.
//
// The forbidden outcome is the highest-yield SchemaFor bug shape,
// build-accepts/encode-rejects: the schema "lies" about the Go type and the
// failure lands far from the SchemaFor call. Two past SchemaFor bugs are
// instances: json.Number inferred as "string", a pointer chain deeper than we
// unwrap inferred as ["null",T].
//
// A leaf with one text direction is the exception: it builds as the string
// that a leaf with both directions is, its direction works on both wires, and
// the other direction is an error that names the interface the leaf lacks.
//
// One generator crosses the four axes those bugs live at, same oracle per cell:
//
//	shape   : direct, *L, **L, at-cap and past-cap pointer chains, []L, [N]L,
//	          map[string]L, []*L (plus recursive-struct and named-struct leaves)
//	tag     : none, rename, alias=, default=, every logical (valid- and
//	          wrong-underlying for the leaf), decimal(p,s), and malformed forms
//	text    : a leaf implementing none / MarshalText-only / UnmarshalText-only /
//	          both, over string / []byte / non-string(struct) base kinds
//	logical : one whose required underlying matches the leaf (date-on-int,
//	          uuid-on-[16]byte) and one whose underlying is wrong (uuid-on-int)
//
// For the tags none, name, type-alias, uuid, and default, it also crosses a
// layout axis (one field; two fields of the type with the tag; two with the
// tag on the first only) with an options axis (WithNamespace, a dotted
// WithName, both). Leaves include CustomTypes with hooks, and names we never
// make from a Go type. A schema that builds must also name each named type as
// we infer it, and re-parse from its String to the same canonical form, and
// two fields must build if each builds alone.
//
// We reuse schemaForType (since the bulk of the cross is reflect.StructOf
// types that SchemaFor[T] cannot take at run time), sampleValue (made
// cycle-safe) so a leaf buried in *T / []T / map[K]T reaches the codec, and
// the same malformed-tag alphabet embed_shape_tagedge_test.go pins for walker
// agreement.
//
// With no tag, we also pass each leaf in each shape to SchemaFor alone.
// SchemaFor must return the schema that a field of that type has.
//
// The per-axis nets each fix one axis, and none crosses leaf x shape x tag x
// text x logical, where the build-accepts/encode-rejects interactions hide.
// Non-vacuity is recorded at the bottom: reverting the json.Number reject or
// the pointer-chain cap each turns a measured set of cells red.
// ===========================================================================

// ---- text-interface leaf alphabet -----------------------------------------
//
// Each base kind (non-string struct, string, []byte) x {none, MarshalText-only,
// UnmarshalText-only, both}. A struct round-trips as a string only if it
// implements both directions; a string/[]byte kind covers the missing
// direction via the kind itself. Methods are identity transforms, so the
// "both" cells round-trip the value faithfully.

type rtStructNone struct{ S string } // no text methods -> inferred as a record
type rtStructMarshal struct{ S string }

func (v rtStructMarshal) MarshalText() ([]byte, error) { return []byte(v.S), nil }

type rtStructUnmarshal struct{ S string }

func (v *rtStructUnmarshal) UnmarshalText(b []byte) error { v.S = string(b); return nil }

type rtStructBoth struct{ S string }

func (v rtStructBoth) MarshalText() ([]byte, error)  { return []byte(v.S), nil }
func (v *rtStructBoth) UnmarshalText(b []byte) error { v.S = string(b); return nil }

type rtStrPlain string // string kind, no methods -> "string"
type rtStrMarshal string

func (v rtStrMarshal) MarshalText() ([]byte, error) { return []byte(v), nil }

type rtStrUnmarshal string

func (v *rtStrUnmarshal) UnmarshalText(b []byte) error { *v = rtStrUnmarshal(b); return nil }

type rtStrBoth string

func (v rtStrBoth) MarshalText() ([]byte, error)  { return []byte(v), nil }
func (v *rtStrBoth) UnmarshalText(b []byte) error { *v = rtStrBoth(b); return nil }

type rtStrAppend string // exercises the AppendText encode arm

func (v rtStrAppend) AppendText(b []byte) ([]byte, error) { return append(b, v...), nil }
func (v *rtStrAppend) UnmarshalText(b []byte) error       { *v = rtStrAppend(b); return nil }

type rtBytesPlain []byte // []byte kind, no methods -> "bytes"
type rtBytesMarshal []byte

func (v rtBytesMarshal) MarshalText() ([]byte, error) { return append([]byte(nil), v...), nil }

type rtBytesUnmarshal []byte

func (v *rtBytesUnmarshal) UnmarshalText(b []byte) error { *v = append((*v)[:0], b...); return nil }

type rtBytesBoth []byte

func (v rtBytesBoth) MarshalText() ([]byte, error)  { return append([]byte(nil), v...), nil }
func (v *rtBytesBoth) UnmarshalText(b []byte) error { *v = append((*v)[:0], b...); return nil }

// More text types: an AppendText, a MarshalText on the pointer, and an
// integer kind, which has no string of its own to fall back to.
type rtStructAppend struct{ S string }

func (v rtStructAppend) AppendText(b []byte) ([]byte, error) { return append(b, v.S...), nil }

type rtStructPtrMarshal struct{ S string }

func (v *rtStructPtrMarshal) MarshalText() ([]byte, error) { return []byte(v.S), nil }

type (
	rtIntMarshal   int32
	rtIntUnmarshal int32
	rtIntBoth      int32
)

func (v rtIntMarshal) MarshalText() ([]byte, error) { return fmt.Append(nil, int32(v)), nil }
func (v rtIntBoth) MarshalText() ([]byte, error)    { return fmt.Append(nil, int32(v)), nil }
func (v *rtIntUnmarshal) UnmarshalText(b []byte) error {
	_, err := fmt.Sscan(string(b), (*int32)(v))
	return err
}
func (v *rtIntBoth) UnmarshalText(b []byte) error {
	_, err := fmt.Sscan(string(b), (*int32)(v))
	return err
}

// named primitives (distinct reflect.Type that must follow its Kind honestly).
type rtNamedInt int32
type rtNamedFloat float64

// a named struct (record) leaf and a recursive-struct (linked-list) leaf.
type rtRecord struct {
	A int32  `avro:"a"`
	B string `avro:"b"`
}
type rtLinked struct {
	Val  int32     `avro:"val"`
	Next *rtLinked `avro:"next"`
}

// Names we never make from a Go type: a generic struct, whose name has
// brackets and package paths; a [N]byte named after a primitive, which only a
// namespace makes a valid fixed name; and two distinct Go types of one name,
// each the twin of the other.
type (
	rtBox[T any]      struct{ V T }
	rtBoxList[T any]  struct{ Next *rtBoxList[T] }
	rtBoxFixed[T any] [4]byte
)

var rtPrimNamedFixed = func() reflect.Type {
	type bytes [4]byte
	return reflect.TypeFor[bytes]()
}()

type (
	rtSameRec struct {
		A int32 `avro:"a"`
	}
	rtSameFix [4]byte
)

var (
	rtSameRecTwin = func() reflect.Type {
		type rtSameRec struct {
			A int32 `avro:"a"`
		}
		return reflect.TypeFor[rtSameRec]()
	}()
	rtSameFixTwin = func() reflect.Type {
		type rtSameFix [4]byte
		return reflect.TypeFor[rtSameFix]()
	}()
)

// The CustomType leaves: a NewCustomType to a long, a fixed in the null
// namespace, and a record in namespace "q", each with hooks. A logical type
// keeps each CustomType on its own nodes.
type (
	rtCustomPrim   struct{ V int64 }
	rtCustomFixed  struct{ V [2]byte }
	rtCustomRecord struct{ V int32 }
)

func rtCustomPrimType() CustomType {
	return NewCustomType("rt-prim",
		func(v rtCustomPrim, _ *SchemaNode) (int64, error) { return v.V, nil },
		func(v int64, _ *SchemaNode) (rtCustomPrim, error) { return rtCustomPrim{v}, nil })
}

func rtCustomFixedType() CustomType {
	return CustomType{
		GoType:      reflect.TypeFor[rtCustomFixed](),
		AvroType:    "fixed",
		LogicalType: "rt-fix",
		Schema:      &SchemaNode{Type: "fixed", Name: "RTF", Size: 2, LogicalType: "rt-fix"},
		Encode:      func(v any, _ *SchemaNode) (any, error) { b := v.(rtCustomFixed).V; return b[:], nil },
		Decode:      func(v any, _ *SchemaNode) (any, error) { return rtCustomFixed{[2]byte(v.([]byte))}, nil },
	}
}

func rtCustomRecordType() CustomType {
	return CustomType{
		GoType:      reflect.TypeFor[rtCustomRecord](),
		AvroType:    "record",
		LogicalType: "rt-rec",
		Schema: &SchemaNode{Type: "record", Name: "RTR", Namespace: "q", LogicalType: "rt-rec",
			Fields: []SchemaField{{Name: "n", Type: SchemaNode{Type: "int"}}}},
		Encode: func(v any, _ *SchemaNode) (any, error) { return map[string]any{"n": v.(rtCustomRecord).V}, nil },
		Decode: func(v any, _ *SchemaNode) (any, error) { return rtCustomRecord{v.(map[string]any)["n"].(int32)}, nil },
	}
}

// ---- leaf specs ------------------------------------------------------------

// rtLeaf is one leaf type. twin, when set, is the type of the second field in
// a two-field layout; otherwise the second field has the leaf's type too.
// customs are the CustomTypes the leaf needs. `both` is set for a leaf with
// text methods for one direction only, and is a type of the leaf's kind with
// both directions.
type rtLeaf struct {
	typ      reflect.Type
	label    string
	faithful bool // round-trip preserves the value under reflect.DeepEqual
	twin     reflect.Type
	customs  []CustomType
	both     reflect.Type
}

func rtLeaves() []rtLeaf {
	leaf := func(t reflect.Type, faithful bool) rtLeaf {
		return rtLeaf{typ: t, label: t.String(), faithful: faithful}
	}
	return []rtLeaf{
		// primitive kinds the inference switch handles. faithful: zero/"1"
		// round-trips bit-exactly through the codec.
		leaf(reflect.TypeFor[bool](), true),
		leaf(reflect.TypeFor[int8](), true),
		leaf(reflect.TypeFor[int32](), true),
		leaf(reflect.TypeFor[int64](), true),
		leaf(reflect.TypeFor[int](), true),
		leaf(reflect.TypeFor[uint8](), true),
		leaf(reflect.TypeFor[uint32](), true),
		leaf(reflect.TypeFor[uint64](), true),
		leaf(reflect.TypeFor[float32](), true),
		leaf(reflect.TypeFor[float64](), true),
		leaf(reflect.TypeFor[string](), true),
		// byte containers
		leaf(reflect.TypeFor[[]byte](), true),
		leaf(reflect.TypeFor[[4]byte](), true),
		leaf(reflect.TypeFor[[16]byte](), true),
		// named primitives
		leaf(reflect.TypeFor[rtNamedInt](), true),
		leaf(reflect.TypeFor[rtNamedFloat](), true),
		// codec-special-cased stdlib types whose Kind misleads. Not faithful
		// under DeepEqual, but the encode/decode-accepts half of the oracle still
		// catches build-accepts/encode-rejects on them.
		leaf(reflect.TypeFor[json.Number](), false),
		leaf(reflect.TypeFor[time.Time](), false),
		leaf(reflect.TypeFor[time.Duration](), false),
		// avro.Duration is a struct whose Kind would mislead to a record, but
		// inferType maps it to the duration fixed(12). It round-trips bit-exactly
		// (three uint32s), so faithful: true. We reject any logical tag on it,
		// since the duration logical takes no tag, a clean reject the oracle
		// allows.
		leaf(reflect.TypeFor[Duration](), true),
		leaf(reflect.TypeFor[big.Rat](), false),
		leaf(reflect.TypeFor[*big.Rat](), false),
		// text-interface combos over three base kinds (the text axis).
		leaf(reflect.TypeFor[rtStructNone](), true),   // a record
		leaf(reflect.TypeFor[time.Location](), false), // no exported fields: a record with none
		{typ: reflect.TypeFor[rtStructMarshal](), label: "avro.rtStructMarshal", both: reflect.TypeFor[rtStructBoth]()},
		{typ: reflect.TypeFor[rtStructUnmarshal](), label: "avro.rtStructUnmarshal", both: reflect.TypeFor[rtStructBoth]()},
		{typ: reflect.TypeFor[rtStructAppend](), label: "avro.rtStructAppend", both: reflect.TypeFor[rtStructBoth]()},
		{typ: reflect.TypeFor[rtStructPtrMarshal](), label: "avro.rtStructPtrMarshal", both: reflect.TypeFor[rtStructBoth]()},
		{typ: reflect.TypeFor[rtIntMarshal](), label: "avro.rtIntMarshal", both: reflect.TypeFor[rtIntBoth]()},
		{typ: reflect.TypeFor[rtIntUnmarshal](), label: "avro.rtIntUnmarshal", both: reflect.TypeFor[rtIntBoth]()},
		leaf(reflect.TypeFor[rtIntBoth](), false),
		leaf(reflect.TypeFor[rtStructBoth](), false),
		leaf(reflect.TypeFor[rtStrPlain](), true),
		leaf(reflect.TypeFor[rtStrMarshal](), false),
		leaf(reflect.TypeFor[rtStrUnmarshal](), false),
		leaf(reflect.TypeFor[rtStrBoth](), false),
		leaf(reflect.TypeFor[rtStrAppend](), false),
		leaf(reflect.TypeFor[rtBytesPlain](), true),
		leaf(reflect.TypeFor[rtBytesMarshal](), false),
		leaf(reflect.TypeFor[rtBytesUnmarshal](), false),
		leaf(reflect.TypeFor[rtBytesBoth](), false),
		// named struct + recursive struct
		leaf(reflect.TypeFor[rtRecord](), true),
		leaf(reflect.TypeFor[rtLinked](), false),
		// an interface leaf -> unsupported -> clean reject on every shape.
		leaf(reflect.TypeFor[any](), false),
		// names we never make from a Go type
		leaf(reflect.TypeFor[rtBox[int32]](), false),
		leaf(rtPrimNamedFixed, true),
		{typ: reflect.TypeFor[rtSameRec](), label: "rtSameRec+twin", faithful: true, twin: rtSameRecTwin},
		{typ: reflect.TypeFor[rtSameFix](), label: "rtSameFix+twin", faithful: true, twin: rtSameFixTwin},
		// CustomType leaves
		{typ: reflect.TypeFor[rtCustomPrim](), label: "custom-prim", faithful: true, customs: []CustomType{rtCustomPrimType()}},
		{typ: reflect.TypeFor[rtCustomFixed](), label: "custom-null-fixed", faithful: true, customs: []CustomType{rtCustomFixedType()}},
		{typ: reflect.TypeFor[rtCustomRecord](), label: "custom-q-record", faithful: true, customs: []CustomType{rtCustomRecordType()}},
	}
}

// ---- shape wrappers --------------------------------------------------------
//
// Each wraps a leaf type L into the struct field's Go type. The pointer chains
// straddle the codec's maxIndirectDepth unwrap cap. At-cap must build and
// round-trip a non-nil value; past-cap must reject at build, the
// build-accepts/encode-rejects pointer shape. Containers reset the cap, so an
// at-cap chain per element still builds.

type rtShape struct {
	label string
	wrap  func(reflect.Type) reflect.Type
}

func ptrChain(t reflect.Type, n int) reflect.Type {
	for range n {
		t = reflect.PointerTo(t)
	}
	return t
}

func rtShapes() []rtShape {
	return []rtShape{
		{"direct", func(t reflect.Type) reflect.Type { return t }},
		{"ptr", func(t reflect.Type) reflect.Type { return reflect.PointerTo(t) }},
		{"ptr2", func(t reflect.Type) reflect.Type { return ptrChain(t, 2) }},
		{"ptrAtCap", func(t reflect.Type) reflect.Type { return ptrChain(t, maxIndirectDepth) }},
		{"ptrPastCap", func(t reflect.Type) reflect.Type { return ptrChain(t, maxIndirectDepth+1) }},
		{"slice", func(t reflect.Type) reflect.Type { return reflect.SliceOf(t) }},
		{"array2", func(t reflect.Type) reflect.Type { return reflect.ArrayOf(2, t) }},
		{"map", func(t reflect.Type) reflect.Type { return reflect.MapOf(reflect.TypeFor[string](), t) }},
		{"slicePtr", func(t reflect.Type) reflect.Type { return reflect.SliceOf(reflect.PointerTo(t)) }},
	}
}

// ---- tag specs -------------------------------------------------------------
//
// "f" is the field name, so a missing-name fallback never masks a tag effect.
// We apply the logical set uniformly: for a leaf whose wire matches it the
// cell must round-trip, and for a leaf whose wire is wrong the cell must
// reject (uuid-on-int, decimal-on-bool). We never build a schema the codec
// then fights. omitzero is deliberately absent: it is a runtime encode
// directive that does not shape the schema, netted by omitzero_bsoft_test.go
// plus tag_grammar_runtime_test.go, so the only omitzero here is the malformed
// "-,omitzero" build-reject.

type rtTag struct {
	label string
	tag   string
}

func rtTags() []rtTag {
	return []rtTag{
		{"none", ``},
		{"name", `avro:"f"`},
		{"alias", `avro:"f,alias=old"`},
		{"type-alias", `avro:"f,type-alias=old"`},
		{"inline", `avro:",inline"`},
		{"default", `avro:"f,default=5"`},
		// logicals (valid-underlying for some leaves, wrong for others)
		{"uuid", `avro:"f,uuid"`},
		{"timestamp-millis", `avro:"f,timestamp-millis"`},
		{"timestamp-micros", `avro:"f,timestamp-micros"`},
		{"timestamp-nanos", `avro:"f,timestamp-nanos"`},
		{"date", `avro:"f,date"`},
		{"time-millis", `avro:"f,time-millis"`},
		{"time-micros", `avro:"f,time-micros"`},
		{"local-timestamp-millis", `avro:"f,local-timestamp-millis"`},
		{"local-timestamp-micros", `avro:"f,local-timestamp-micros"`},
		{"local-timestamp-nanos", `avro:"f,local-timestamp-nanos"`},
		{"decimal", `avro:"f,decimal(9,2)"`},
		// malformed forms (every one must reject at build)
		{"bad-option", `avro:"f,bogus"`},
		{"unclosed-bracket", `avro:"f,alias=[a"`},
		{"decimal-junk", `avro:"f,decimal(9,2,3)"`},
		{"empty-alias", `avro:"f,alias=[]"`},
		{"dash-options", `avro:"-,omitzero"`},
	}
}

// ---- the oracle ------------------------------------------------------------

type rtDivergence struct {
	label  string
	kind   string // "panic" | "encode-rejects" | "decode-own-wire" | "typed-decode" | "faithful" | "empty-error" | "json-encode-rejects" | "json-decode-own-wire" | "json-typed-decode" | "json-differs" | "fullname" | "reparse" | "verdict" | "alone" | "one-way" | "logical"
	detail string
}

// rtOptsAxis is the options axis. WithName is always set, since a StructOf
// type has no name.
func rtOptsAxis() []scopeOpt {
	return []scopeOpt{
		{"none", "", "RT"},
		{"ns", "b", "RT"},
		{"dotted", "", "a.RT"},
		{"dotted+ns", "b", "a.RT"},
	}
}

func rtSchemaOpts(o scopeOpt, customs []CustomType) []SchemaOpt {
	opts := o.opts()
	for _, ct := range customs {
		opts = append(opts, ct)
	}
	return opts
}

// rtLayouts is the layout axis: one field F; F and G with the same tag; F
// with the tag and G without one.
var rtLayouts = []string{"one", "both", "first"}

// rtFields returns the cell's fields for a layout. G has type twin and the
// Avro name "g" where F's tag names "f".
func rtFields(ft, twin reflect.Type, tag, layout string) []reflect.StructField {
	fields := []reflect.StructField{{Name: "F", Type: ft, Tag: reflect.StructTag(tag)}}
	switch layout {
	case "both":
		gtag := strings.Replace(tag, `avro:"f`, `avro:"g`, 1)
		fields = append(fields, reflect.StructField{Name: "G", Type: twin, Tag: reflect.StructTag(gtag)})
	case "first":
		fields = append(fields, reflect.StructField{Name: "G", Type: twin})
	}
	return fields
}

// rtLogicalTags are the tags of rtTags that name a logical type.
var rtLogicalTags = []string{
	"uuid", "date", "decimal", "time-millis", "time-micros",
	"timestamp-millis", "timestamp-micros", "timestamp-nanos",
	"local-timestamp-millis", "local-timestamp-micros", "local-timestamp-nanos",
}

// rtCell is one generated struct and the options SchemaFor builds it with.
type rtCell struct {
	label    string
	fields   []reflect.StructField
	opts     scopeOpt
	customs  []CustomType
	faithful bool
	oneWay   reflect.Type // the leaf, if it has one text direction
	both     reflect.Type // the leaf's rtLeaf.both
}

// rtSwapLeaf returns t with each `from` in it replaced by `to`. It does not
// look inside a struct that has a name.
func rtSwapLeaf(t, from, to reflect.Type) reflect.Type {
	switch {
	case t == from:
		return to
	case t.Kind() == reflect.Pointer:
		return reflect.PointerTo(rtSwapLeaf(t.Elem(), from, to))
	case t.Kind() == reflect.Slice:
		return reflect.SliceOf(rtSwapLeaf(t.Elem(), from, to))
	case t.Kind() == reflect.Array:
		return reflect.ArrayOf(t.Len(), rtSwapLeaf(t.Elem(), from, to))
	case t.Kind() == reflect.Map:
		return reflect.MapOf(t.Key(), rtSwapLeaf(t.Elem(), from, to))
	case t.Kind() == reflect.Struct && t.Name() == "":
		fields := make([]reflect.StructField, t.NumField())
		for i := range fields {
			fields[i] = t.Field(i)
			fields[i].Type = rtSwapLeaf(fields[i].Type, from, to)
		}
		return reflect.StructOf(fields)
	}
	return t
}

// rtWire is the encode and the decode of a schema in one wire format.
type rtWire struct {
	name   string
	encode func(any, ...Opt) ([]byte, error)
	decode func([]byte, any) error
}

func rtWires(s *Schema) []rtWire {
	return []rtWire{
		{"binary", s.Encode, func(b []byte, out any) error { _, err := s.Decode(b, out); return err }},
		{"JSON", s.EncodeJSON, func(b []byte, out any) error { return s.DecodeJSON(b, out) }},
	}
}

// rtOneWay checks the schema s that SchemaFor built for t, where the leaf in
// t has one text direction. The leaf's direction must work on both wires, and
// the other direction must be an error that names the interface the leaf
// lacks. For a leaf that only decodes, we encode a copy of t with `both` in
// place of the leaf, and decode those bytes.
func rtOneWay(s *Schema, t, leaf, both reflect.Type) error {
	ptr := reflect.PointerTo(leaf)
	encodes := ptr.Implements(reflect.TypeFor[encoding.TextMarshaler]()) || ptr.Implements(reflect.TypeFor[encoding.TextAppender]())
	src, want := t, "decoding needs the Go type to implement TextUnmarshaler"
	if !encodes {
		src, want = rtSwapLeaf(t, leaf, both), "encoding needs the Go type to implement TextMarshaler or TextAppender"
	}
	for _, wire := range rtWires(s) {
		b, err := wire.encode(sampleValue(src).Interface())
		if err != nil {
			return fmt.Errorf("%s encode of %s: %w", wire.name, src, err)
		}
		out := reflect.New(t)
		err = wire.decode(b, out.Interface())
		if !encodes {
			if err != nil {
				return fmt.Errorf("%s decode into %s: %w", wire.name, t, err)
			}
			if v := sampleValue(t); !reflect.DeepEqual(out.Elem().Interface(), v.Interface()) {
				return fmt.Errorf("%s: decoded %#v, want %#v", wire.name, out.Elem(), v)
			}
			_, err = wire.encode(sampleValue(t).Interface())
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			return fmt.Errorf("%s: the direction that %s lacks: got %v, want an error with %q", wire.name, leaf, err, want)
		}
	}
	return nil
}

// rtTopLevel checks that SchemaFor of ft alone fails exactly when a record
// with a field of type ft fails. If the field builds, SchemaFor of ft must
// have the canonical form of a field's schema, where the field has the type
// ft points to if ft is a pointer. The caller passes an o with no dotted name,
// since a record gives a dotted name's namespace to the field's type. For ft
// alone we pass only o's namespace, since WithName names a record: with
// WithName, the schema must differ by a record's name at most. The schema must
// encode and decode a value of ft on both wires, or pass rtOneWay if oneWay
// is the leaf in ft. rtTopLevel reports whether the schema built.
func rtTopLevel(label string, ft reflect.Type, o scopeOpt, customs []CustomType, faithful bool, oneWay, both reflect.Type) (built bool, div *rtDivergence) {
	defer func() {
		if r := recover(); r != nil {
			built, div = false, &rtDivergence{label, "panic", fmt.Sprintf("alone: %v\n%s", r, debug.Stack())}
		}
	}()
	base := ft
	if base.Kind() == reflect.Pointer {
		base = base.Elem()
	}
	opts := rtSchemaOpts(scopeOpt{ns: o.ns}, customs)
	asField := func(t reflect.Type) (*Schema, error) {
		return schemaForType(reflect.StructOf([]reflect.StructField{{Name: "F", Type: t, Tag: `avro:"f"`}}), rtSchemaOpts(o, customs)...)
	}
	alone, err := schemaFor(ft, opts...)
	if _, ferr := asField(ft); (err == nil) != (ferr == nil) {
		return err == nil, &rtDivergence{label, "alone", fmt.Sprintf("alone: %v\n as a field: %v", err, ferr)}
	}
	if err != nil {
		return false, nil
	}
	rec, err := asField(base)
	if err != nil {
		return true, &rtDivergence{label, "alone", fmt.Sprintf("a field of %s: %v", base, err)}
	}
	field, err := rec.Root().Fields[0].Type.Schema(opts...)
	if err != nil {
		return true, &rtDivergence{label, "alone", fmt.Sprintf("the field's type has no schema: %v", err)}
	}
	if !bytes.Equal(alone.Canonical(), field.Canonical()) {
		return true, &rtDivergence{label, "alone", fmt.Sprintf("alone: %s\n as a field: %s", alone.Canonical(), field.Canonical())}
	}
	// WithName names the record of a struct, and changes no other schema.
	named, err := schemaFor(ft, append(slices.Clip(opts), WithName("Named"))...)
	if err != nil {
		return true, &rtDivergence{label, "alone", fmt.Sprintf("with WithName: %v", err)}
	}
	if root := named.Root(); !bytes.Equal(named.Canonical(), alone.Canonical()) && (alone.Root().Type != "record" || root.Type != "record" || root.Name != "Named") {
		return true, &rtDivergence{label, "alone", fmt.Sprintf("WithName changed more than a record's name: %s\n without it: %s", named.Canonical(), alone.Canonical())}
	}
	if oneWay != nil {
		if err := rtOneWay(alone, ft, oneWay, both); err != nil {
			return true, &rtDivergence{label, "alone", fmt.Sprintf("%v\n schema=%s", err, alone)}
		}
		return true, nil
	}
	v := sampleValue(ft)
	var outs []any
	for _, wire := range rtWires(alone) {
		b, err := wire.encode(v.Interface())
		if err != nil {
			return true, &rtDivergence{label, "alone", fmt.Sprintf("%s encode: %v\n schema=%s", wire.name, err, alone)}
		}
		out := reflect.New(ft)
		if err := wire.decode(b, out.Interface()); err != nil {
			return true, &rtDivergence{label, "alone", fmt.Sprintf("%s decode of its own encoding: %v\n schema=%s", wire.name, err, alone)}
		}
		if faithful && !reflect.DeepEqual(out.Elem().Interface(), v.Interface()) {
			return true, &rtDivergence{label, "alone", fmt.Sprintf("%s: decoded %#v, want %#v\n schema=%s", wire.name, out.Elem(), v, alone)}
		}
		outs = append(outs, out.Elem().Interface())
	}
	if !reflect.DeepEqual(outs[0], outs[1]) {
		return true, &rtDivergence{label, "alone", fmt.Sprintf("binary decoded %#v, JSON %#v\n schema=%s", outs[0], outs[1], alone)}
	}
	return true, nil
}

// rtRunCell applies the round-trip-or-clean-reject oracle to one cell. It never
// fails the test directly. It returns at most one divergence, so the caller can
// tally the whole landscape and report it together. Otherwise a single broken
// axis would spam thousands of Fatalf lines. A schema that builds must also
// name each type as rtCheckNames expects, and re-parse from its String to the
// same canonical form.
func rtRunCell(c rtCell) (built bool, div *rtDivergence) {
	label := c.label
	defer func() {
		if r := recover(); r != nil {
			built = false
			div = &rtDivergence{label, "panic", fmt.Sprintf("%v\n%s", r, debug.Stack())}
		}
	}()

	st := reflect.StructOf(c.fields)
	s, err := schemaForType(st, rtSchemaOpts(c.opts, c.customs)...)
	if c.oneWay != nil {
		// A leaf with one text direction has the schema of one with both.
		both, berr := schemaForType(rtSwapLeaf(st, c.oneWay, c.both), rtSchemaOpts(c.opts, c.customs)...)
		if (err == nil) != (berr == nil) || err == nil && !bytes.Equal(s.Canonical(), both.Canonical()) {
			return err == nil, &rtDivergence{label, "one-way", fmt.Sprintf("%s, %v\n with both directions: %s, %v", s, err, both, berr)}
		}
	}
	if err != nil {
		// (b) clean reject: a non-empty error and (via recover) no panic.
		if strings.TrimSpace(err.Error()) == "" {
			return false, &rtDivergence{label, "empty-error", "build rejected with an empty error string"}
		}
		return false, nil
	}
	if err := rtCheckNames(s, st, c.opts, c.customs); err != nil {
		return true, &rtDivergence{label, "fullname", fmt.Sprintf("%v\n schema=%s", err, s)}
	}
	if p, err := Parse(s.String()); err != nil || !bytes.Equal(p.Canonical(), s.Canonical()) {
		return true, &rtDivergence{label, "reparse", fmt.Sprintf("err=%v\n schema=%s", err, s)}
	}
	// A schema that builds with a logical type's tag has that logical type.
	// The round trip below passes without the logical type too, so this check
	// is the one that sees it.
	if _, opts, _ := strings.Cut(c.fields[0].Tag.Get("avro"), ","); opts != "" {
		logical, _, _ := strings.Cut(opts, "(")
		if slices.Contains(rtLogicalTags, logical) && !strings.Contains(s.String(), `"logicalType":"`+logical+`"`) {
			return true, &rtDivergence{label, "logical", fmt.Sprintf("the schema has no logicalType %s\n schema=%s", logical, s)}
		}
	}

	// A leaf with one text direction is a string, except where the inline
	// tag makes the leaf's fields the record's own, and where a tag makes an
	// integer a logical type.
	if c.oneWay != nil && !strings.Contains(string(c.fields[0].Tag), "inline") && bytes.Contains(s.Canonical(), []byte(`"string"`)) {
		if err := rtOneWay(s, st, c.oneWay, c.both); err != nil {
			return true, &rtDivergence{label, "one-way", fmt.Sprintf("%v\n schema=%s", err, s)}
		}
		return true, nil
	}

	// (a) build accepted -> Encode of a value of this exact type must accept.
	ptr := reflect.New(st)
	for i, f := range c.fields {
		ptr.Elem().Field(i).Set(sampleValue(f.Type))
	}
	wire, encErr := s.Encode(ptr.Interface())
	if encErr != nil {
		return true, &rtDivergence{label, "encode-rejects",
			fmt.Sprintf("schema=%s\n encErr=%v", s, encErr)}
	}
	// The schema's own wire must decode into any, an internal consistency check.
	var sink any
	if _, decErr := s.Decode(wire, &sink); decErr != nil {
		return true, &rtDivergence{label, "decode-own-wire",
			fmt.Sprintf("schema=%s\n decErr=%v", s, decErr)}
	}
	// It must also decode into a fresh typed value, the typed decode direction.
	dst := reflect.New(st)
	if _, decErr := s.Decode(wire, dst.Interface()); decErr != nil {
		return true, &rtDivergence{label, "typed-decode",
			fmt.Sprintf("schema=%s\n decErr=%v", s, decErr)}
	}
	if c.faithful {
		got := dst.Elem().Interface()
		want := ptr.Elem().Interface()
		if !reflect.DeepEqual(got, want) {
			return true, &rtDivergence{label, "faithful",
				fmt.Sprintf("got=%#v want=%#v\n schema=%s", got, want, s)}
		}
	}

	// The schema must also round-trip through the JSON wire, our other codec. A
	// build-accepts/JSON-encode-rejects asymmetry (a schema we build whose value
	// the JSON path then refuses, or one that binary round-trips but JSON
	// cannot) is the binary-vs-JSON path-divergence class, invisible to the
	// binary checks above.
	jwire, jencErr := s.EncodeJSON(ptr.Interface())
	if jencErr != nil {
		return true, &rtDivergence{label, "json-encode-rejects",
			fmt.Sprintf("schema=%s\n jsonEncErr=%v", s, jencErr)}
	}
	var jsink any
	if decErr := s.DecodeJSON(jwire, &jsink); decErr != nil {
		return true, &rtDivergence{label, "json-decode-own-wire",
			fmt.Sprintf("schema=%s\n json=%s\n jsonDecErr=%v", s, jwire, decErr)}
	}
	jdst := reflect.New(st)
	if decErr := s.DecodeJSON(jwire, jdst.Interface()); decErr != nil {
		return true, &rtDivergence{label, "json-typed-decode",
			fmt.Sprintf("schema=%s\n json=%s\n jsonDecErr=%v", s, jwire, decErr)}
	}
	// Every leaf, faithful or not, decodes to the same value on both wires.
	if got, want := jdst.Elem().Interface(), dst.Elem().Interface(); !reflect.DeepEqual(got, want) {
		return true, &rtDivergence{label, "json-differs",
			fmt.Sprintf("json=%#v binary=%#v\n json=%s\n schema=%s", got, want, jwire, s)}
	}
	return true, nil
}

// rtCheckNames walks the parsed tree beside the Go fields, and checks that
// each struct, [N]byte, and avro.Duration has a node of the kind we infer
// for it, with its name in the namespace the options give it: WithNamespace's
// for a struct, and the one the record around it passes down for the others. A
// repeated [N]byte has its first name. A CustomType's GoType has the kind its
// Schema declares, with the fullname that o gives it.
func rtCheckNames(s *Schema, st reflect.Type, o scopeOpt, customs []CustomType) error {
	if top := o.top(); s.node.kind != "record" || s.node.fullname() != top {
		return fmt.Errorf("top is %s %q, want record %q", s.node.kind, s.node.fullname(), top)
	}
	w := rtNameWalk{o: o, ns: namespaceOf(o.top()), customs: customs, seen: make(map[*schemaNode]bool), fixed: make(map[reflect.Type]string)}
	for i := range st.NumField() {
		f := st.Field(i)
		if strings.Contains(string(f.Tag), "inline") {
			return nil // the fields are F's own
		}
		if i >= len(s.node.fields) {
			return fmt.Errorf("field %s has no node", f.Name)
		}
		if err := w.check(f.Type, strings.Contains(string(f.Tag), ",uuid"), s.node.fields[i].node); err != nil {
			return fmt.Errorf("field %s: %w", f.Name, err)
		}
	}
	return nil
}

type rtNameWalk struct {
	o       scopeOpt
	ns      string // what the record around the node passes down
	customs []CustomType
	seen    map[*schemaNode]bool
	fixed   map[reflect.Type]string // the name a [N]byte has in its last form
}

func (w *rtNameWalk) expect(n *schemaNode, kind, full string) error {
	if n.kind != kind || n.fullname() != full {
		return fmt.Errorf("the node is %s %q, want %s %q", n.kind, n.fullname(), kind, full)
	}
	return nil
}

// check checks the node n of Go type t. uuid reports a uuid tag, which reaches
// t through pointers only.
func (w *rtNameWalk) check(t reflect.Type, uuid bool, n *schemaNode) error {
	if t.Kind() == reflect.Pointer {
		// A pointer chain collapses to one ["null", T] union.
		if n.kind != "union" {
			return fmt.Errorf("%s has a node of kind %s, want a union", t, n.kind)
		}
		for t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		n = n.branches[len(n.branches)-1]
	}
	for _, ct := range w.customs {
		if ct.GoType != t {
			continue
		}
		if ct.Schema == nil {
			if n.kind != ct.AvroType {
				return fmt.Errorf("%s has a node of kind %s, want %s", t, n.kind, ct.AvroType)
			}
			return nil
		}
		full := ct.Schema.Name
		if ct.Schema.Namespace != "" && !strings.Contains(full, ".") {
			full = ct.Schema.Namespace + "." + full
		}
		return w.expect(n, ct.Schema.Type, w.o.custom(full))
	}
	switch {
	case t == avroDurationType:
		return w.expect(n, "fixed", avroFullName(w.ns, "duration"))
	case t.Kind() == reflect.Array && t.Elem().Kind() == reflect.Uint8:
		name := t.Name()
		switch {
		case uuid && t.Len() == 16:
			name = "uuid"
		case name == "":
			name = fmt.Sprintf("fixed_%d", t.Len())
		}
		if splitName(w.fixed[t]).short != name {
			w.fixed[t] = avroFullName(w.ns, name)
		}
		return w.expect(n, "fixed", w.fixed[t])
	case t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8:
		return nil
	case t.Kind() == reflect.Slice || t.Kind() == reflect.Array:
		if n.kind != "array" {
			return fmt.Errorf("%s has a node of kind %s, want an array", t, n.kind)
		}
		return w.check(t.Elem(), false, n.items)
	case t.Kind() == reflect.Map:
		if n.kind != "map" {
			return fmt.Errorf("%s has a node of kind %s, want a map", t, n.kind)
		}
		return w.check(t.Elem(), false, n.values)
	case t.Kind() == reflect.Struct && t != timeType && t != bigRatValueType &&
		!implementsTextMarshaler(t) && !implementsTextUnmarshaler(t):
		if err := w.expect(n, "record", avroFullName(cmp.Or(w.o.ns, w.ns), t.Name())); err != nil {
			return err
		}
		if w.seen[n] {
			return nil
		}
		w.seen[n] = true
		defer func(ns string) { w.ns = ns }(w.ns)
		w.ns = n.name.ns
		for i := range t.NumField() {
			f := t.Field(i)
			if !f.IsExported() {
				continue
			}
			tag := f.Tag.Get("avro")
			name, _, _ := strings.Cut(tag, ",")
			if name == "" {
				name = f.Name
			}
			idx, ok := n.fieldIdx[name]
			if !ok {
				return fmt.Errorf("%s has no field %q", n.fullname(), name)
			}
			if err := w.check(f.Type, strings.Contains(tag, ",uuid"), n.fields[idx].node); err != nil {
				return err
			}
		}
	}
	return nil
}

// shapePreservesFaithful reports whether wrapping a faithful leaf in this shape
// keeps the round-trip faithful under DeepEqual. Every shape does: a non-nil
// pointer, a one-element slice/array, and a one-entry map all round-trip
// exactly. past-cap rejects at build, so its faithfulness is moot. Kept
// explicit so a future lossy shape is a one-line opt-out rather than a silent
// false pass.
func shapePreservesFaithful(_ rtShape) bool { return true }

func TestGenerative_SchemaForRoundTripConsistency(t *testing.T) {
	t.Parallel()
	leaves := rtLeaves()
	shapes := rtShapes()
	tags := rtTags()

	var (
		cells, builds, rejects, faithfulChecks int
		tops, topRejects, oneWays              int
		divs                                   []rtDivergence
		byKind                                 = map[string]int{}
	)

	// The layout and options axes cross only the tags that two fields of one
	// type, or a namespace, can change the outcome of.
	axisTags := map[string]bool{"none": true, "name": true, "type-alias": true, "uuid": true, "default": true}
	buildsAlone := func(ft reflect.Type, tag string, o scopeOpt, customs []CustomType) bool {
		st := reflect.StructOf([]reflect.StructField{{Name: "F", Type: ft, Tag: reflect.StructTag(tag)}})
		_, err := schemaForType(st, rtSchemaOpts(o, customs)...)
		return err == nil
	}
	for _, lf := range leaves {
		for _, sh := range shapes {
			ft := sh.wrap(lf.typ)
			twin := ft
			if lf.twin != nil {
				twin = sh.wrap(lf.twin)
			}
			faithful := lf.faithful && shapePreservesFaithful(sh)
			var oneWay reflect.Type
			if lf.both != nil {
				oneWay = lf.typ
			}
			for _, tg := range tags {
				for _, o := range rtOptsAxis() {
					for _, layout := range rtLayouts {
						if (o.label != "none" || layout != "one") && !axisTags[tg.label] {
							continue
						}
						cells++
						label := fmt.Sprintf("leaf=%s shape=%s tag=%s opts=%s layout=%s", lf.label, sh.label, tg.label, o.label, layout)
						built, div := rtRunCell(rtCell{label, rtFields(ft, twin, tg.tag, layout), o, lf.customs, faithful, oneWay, lf.both})
						// A second field builds as it builds alone.
						if div == nil && layout != "one" {
							gtag := ""
							if layout == "both" {
								gtag = tg.tag
							}
							want := buildsAlone(ft, tg.tag, o, lf.customs) && buildsAlone(twin, gtag, o, lf.customs)
							if built != want {
								div = &rtDivergence{label, "verdict", fmt.Sprintf("built=%v, but each field alone builds=%v", built, want)}
							}
						}
						if div == nil && tg.label == "none" && layout == "one" && !strings.Contains(o.name, ".") {
							var alone bool
							if alone, div = rtTopLevel(label, ft, o, lf.customs, faithful, oneWay, lf.both); alone {
								tops++
							} else {
								topRejects++
							}
						}
						if built {
							builds++
							if faithful {
								faithfulChecks++
							}
							if oneWay != nil {
								oneWays++
							}
						} else {
							rejects++
						}
						if div != nil {
							byKind[div.kind]++
							divs = append(divs, *div)
						}
					}
				}
			}
		}
	}

	// Report the whole landscape together, so a broken axis is one summary, not
	// thousands of lines.
	if len(divs) > 0 {
		kinds := make([]string, 0, len(byKind))
		for k := range byKind {
			kinds = append(kinds, k)
		}
		sort.Strings(kinds)
		var b strings.Builder
		fmt.Fprintf(&b, "%d/%d cells diverged from the round-trip-or-clean-reject oracle:\n", len(divs), cells)
		for _, k := range kinds {
			fmt.Fprintf(&b, "  %-16s %d\n", k, byKind[k])
		}
		const show = 40
		for i, d := range divs {
			if i >= show {
				fmt.Fprintf(&b, "  ... and %d more\n", len(divs)-show)
				break
			}
			fmt.Fprintf(&b, "\n[%s] %s\n  %s\n", d.kind, d.label, d.detail)
		}
		t.Fatal(b.String())
	}

	// Non-vacuity floor: both halves of the oracle must be substantially
	// exercised. If a generation change collapses the build set or the reject
	// set, the net silently stops testing one half. Fail loudly instead.
	if builds < 400 || rejects < 400 || cells < 3000 || tops < 150 || topRejects < 20 || oneWays < 400 {
		t.Fatalf("generator under-covered (a generation regression hides one half of the oracle): cells=%d builds=%d rejects=%d faithfulChecks=%d alone=%d aloneRejects=%d oneWay=%d",
			cells, builds, rejects, faithfulChecks, tops, topRejects, oneWays)
	}
	t.Logf("round-trip net: %d cells | %d built+round-tripped (%d faithful-value-checked, %d with one text direction) | %d clean rejects | 0 divergences",
		cells, builds, faithfulChecks, oneWays, rejects)
}

// TestGenerative_SchemaForRoundTripRealEntryPoint drives the generic
// SchemaFor[T] on the leaves that a compile-time type can name, where the
// StructOf cross calls schemaFor with a reflect.Type. Each case applies the
// same round-trip-or-clean-reject oracle.
func TestGenerative_SchemaForRoundTripRealEntryPoint(t *testing.T) {
	check := func(name string, build func() (*Schema, error), mk func() any, faithful bool) {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panic: %v\n%s", r, debug.Stack())
				}
			}()
			s, err := build()
			if err != nil {
				if strings.TrimSpace(err.Error()) == "" {
					t.Fatal("rejected with an empty error string")
				}
				return // clean reject
			}
			v := mk()
			wire, err := s.Encode(v)
			if err != nil {
				t.Fatalf("SchemaFor accepted but Encode rejects (build-accepts/encode-rejects):\n schema=%s\n err=%v", s, err)
			}
			var sink any
			if _, err := s.Decode(wire, &sink); err != nil {
				t.Fatalf("schema cannot decode its own wire: %v\n schema=%s", err, s)
			}
			if faithful {
				out := reflect.New(reflect.TypeOf(v).Elem()).Interface()
				if _, err := s.Decode(wire, out); err != nil {
					t.Fatalf("typed decode failed: %v", err)
				}
				if !reflect.DeepEqual(out, v) {
					t.Fatalf("faithful round-trip mismatch: got %#v want %#v", out, v)
				}
			}
		})
	}

	// struct, named-primitive, pointer chains, slice, array, map, interface,
	// recursive: all exercised through the generic entry point.
	type Prim struct {
		A int32   `avro:"a"`
		B string  `avro:"b"`
		C float64 `avro:"c"`
	}
	check("struct", func() (*Schema, error) { return SchemaFor[Prim]() },
		func() any { return &Prim{A: 1, B: "x", C: 2} }, true)

	type NamedPrim struct {
		N rtNamedInt `avro:"n"`
	}
	check("named-primitive", func() (*Schema, error) { return SchemaFor[NamedPrim]() },
		func() any { return &NamedPrim{N: 7} }, true)

	type DoublePtr struct {
		V **int32 `avro:"v"`
	}
	check("multi-level-pointer", func() (*Schema, error) { return SchemaFor[DoublePtr]() },
		func() any { n := int32(3); p := &n; return &DoublePtr{V: &p} }, false)

	type AtCap struct {
		V *****int32 `avro:"v"`
	}
	check("ptr-at-cap", func() (*Schema, error) { return SchemaFor[AtCap]() },
		func() any {
			n := int32(9)
			p1 := &n
			p2 := &p1
			p3 := &p2
			p4 := &p3
			p5 := &p4
			return &AtCap{V: p5}
		}, false)

	type PastCap struct {
		V ******int32 `avro:"v"`
	}
	check("ptr-past-cap-rejects", func() (*Schema, error) { return SchemaFor[PastCap]() },
		func() any { return &PastCap{} }, false)

	type Slice struct {
		V []rtRecord `avro:"v"`
	}
	check("slice-of-record", func() (*Schema, error) { return SchemaFor[Slice]() },
		func() any { return &Slice{V: []rtRecord{{A: 1, B: "y"}}} }, true)

	type Map struct {
		V map[string]int64 `avro:"v"`
	}
	check("map", func() (*Schema, error) { return SchemaFor[Map]() },
		func() any { return &Map{V: map[string]int64{"k": 4}} }, true)

	type Iface struct {
		V any `avro:"v"`
	}
	check("interface-rejects", func() (*Schema, error) { return SchemaFor[Iface]() },
		func() any { return &Iface{} }, false)

	check("recursive-struct", func() (*Schema, error) { return SchemaFor[rtLinked]() },
		func() any { return &rtLinked{Val: 1, Next: &rtLinked{Val: 2}} }, false)

	type JSONNum struct {
		V json.Number `avro:"v"`
	}
	check("json-number-rejects", func() (*Schema, error) { return SchemaFor[JSONNum]() },
		func() any { return &JSONNum{} }, false)

	// A type that refers to itself and has every named kind we infer builds
	// under each option the generator sets, with two CustomTypes.
	type Inner struct {
		P int32  `avro:"p"`
		Q string `avro:"q"`
	}
	type Anchor struct {
		A int32             `avro:"a"`
		B string            `avro:"b"`
		C Inner             `avro:"c"`
		D []int64           `avro:"d"`
		E map[string]string `avro:"e"`
		F *int32            `avro:"f"`
		G *Anchor           `avro:"g"`
		H [4]byte           `avro:"h"`
		I Duration          `avro:"i"`
		J rtCustomFixed     `avro:"j"`
		K rtCustomRecord    `avro:"k"`
	}
	for _, o := range []scopeOpt{{"none", "", ""}, {"ns", "b", ""}, {"dotted", "", "a.RT"}, {"dotted+ns", "b", "a.RT"}} {
		if _, err := SchemaFor[Anchor](append(o.opts(), rtCustomFixedType(), rtCustomRecordType())...); err != nil {
			t.Errorf("anchor, %s: %v", o.label, err)
		}
	}
}

// ---- embed x leaf-inference composition ------------------------------------
//
// The main generator builds field types with reflect.StructOf, which cannot
// anonymously embed an unnamed per-leaf carrier. So the diamond/equal-depth
// embed shape over varying leaves is covered here with hand-declared carriers
// driven through the real SchemaFor[T]. The composition under test: a
// single-arm embed resolves the promoted field, then inferType runs on its
// leaf type exactly as for a direct field. So a leaf with one text direction,
// the pointer-chain cap, the json.Number reject, and decimal acceptance must
// all compose through the embed. The diamond case pins that an equal-depth
// ambiguous collision still rejects independent of the leaf type.

// Special-leaf carriers: value-embedded or reject-at-build, so unexported is
// fine. A value embed of an unexported struct decodes, and the refused cases
// never reach decode. The leaf each carries is the one whose inference must
// compose through the embed.
type rtEmbOneWay struct {
	V rtStructMarshal `avro:"v"` // non-string base, encode-only text -> a string
}
type rtEmbDeepPtr struct {
	V ******int32 `avro:"v"` // past the codec's pointer-unwrap cap -> refused
}
type rtEmbJSONNum struct {
	V json.Number `avro:"v"` // numeric-only carrier, no single Avro type -> refused
}
type rtEmbDecimal struct {
	V *big.Rat `avro:"v,decimal(9,2)"`
}

type rtTopDecimal struct{ rtEmbDecimal }
type rtTopOneWay struct{ rtEmbOneWay }
type rtTopDeepPtr struct{ rtEmbDeepPtr }
type rtTopJSONNum struct{ rtEmbJSONNum }

// The plain / pointer-embed / diamond controls reuse the exported carriers from
// embed_shape_generative_test.go (GA, GL, GR over an int32 "N"), reconciling
// with TestGenerative_EmbedShapeWalkerAgreement, which owns field selection,
// rather than re-declaring int32 carriers. An exported carrier is required
// only for the pointer-embed control, where decode must allocate the embed.
type rtTopPlain struct{ GA }     // struct{ N int32 }
type rtTopPlainPtr struct{ *GA } // exported pointer embed -> decode allocates it
type rtTopDiamond struct {       // "N" via GL.GBase.N and GR.GBase.N at equal depth -> ambiguous
	GL
	GR
}
type rtTopSingleArm struct{ GL } // one arm: "N" resolves

func TestGenerative_SchemaForEmbedLeafComposition(t *testing.T) {
	cases := []struct {
		name      string
		build     func() (*Schema, error)
		value     any // non-nil when the schema is expected to build
		wantBuild bool
		faithful  bool // assert decode==value (off for decimal: *big.Rat repr)
	}{
		// Leaf inference composes through a single-arm embed exactly as for a
		// direct field: the pointer-chain cap and the json.Number reject fire,
		// and decimal builds.
		{"decimal", func() (*Schema, error) { return SchemaFor[rtTopDecimal]() }, &rtTopDecimal{rtEmbDecimal{V: big.NewRat(3, 1)}}, true, false},
		{"deep-pointer-refused", func() (*Schema, error) { return SchemaFor[rtTopDeepPtr]() }, nil, false, false},
		{"json-number-refused", func() (*Schema, error) { return SchemaFor[rtTopJSONNum]() }, nil, false, false},
		// Controls (reused carriers): a clean embed builds and round-trips
		// through value and pointer embeds; an equal-depth diamond rejects.
		{"plain", func() (*Schema, error) { return SchemaFor[rtTopPlain]() }, &rtTopPlain{GA{N: 1}}, true, true},
		{"plain-ptr-embed", func() (*Schema, error) { return SchemaFor[rtTopPlainPtr]() }, &rtTopPlainPtr{&GA{N: 1}}, true, true},
		{"single-arm-resolves", func() (*Schema, error) { return SchemaFor[rtTopSingleArm]() }, &rtTopSingleArm{GL{GBase{N: 5}}}, true, true},
		{"diamond-ambiguous-refused", func() (*Schema, error) { return SchemaFor[rtTopDiamond]() }, nil, false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, err := c.build()
			if !c.wantBuild {
				if err == nil {
					t.Fatalf("expected a clean build-time reject, got schema %s", s)
				}
				if strings.TrimSpace(err.Error()) == "" {
					t.Fatal("rejected with an empty error string")
				}
				return
			}
			if err != nil {
				t.Fatalf("expected the embed to compose into a buildable schema, got: %v", err)
			}
			wire, err := s.Encode(c.value)
			if err != nil {
				t.Fatalf("embed composed but Encode rejects (build-accepts/encode-rejects): %v\n schema=%s", err, s)
			}
			var sink any
			if _, err := s.Decode(wire, &sink); err != nil {
				t.Fatalf("schema cannot decode its own wire: %v\n schema=%s", err, s)
			}
			out := reflect.New(reflect.TypeOf(c.value).Elem()).Interface()
			if _, err := s.Decode(wire, out); err != nil {
				t.Fatalf("typed decode of own wire failed: %v\n schema=%s", err, s)
			}
			if c.faithful && !reflect.DeepEqual(out, c.value) {
				t.Fatalf("embed round-trip mismatch: got %#v want %#v", out, c.value)
			}
		})
	}
	t.Run("one-way-text", func(t *testing.T) {
		s, err := SchemaFor[rtTopOneWay]()
		if err == nil {
			err = rtOneWay(s, reflect.TypeFor[rtTopOneWay](), reflect.TypeFor[rtStructMarshal](), nil)
		}
		if err != nil {
			t.Fatal(err)
		}
	})
}

// rtUnexpEmbed is value-decodable, but behind a pointer it names the one embed
// shape decode cannot fill: a field promoted through a nil *unexported*
// embedded pointer, which reflect cannot allocate, since it cannot Set an
// unexported field.
type rtUnexpEmbed struct {
	V int32 `avro:"v"`
}
type rtTopUnexpPtr struct{ *rtUnexpEmbed }

// TestRegression_SchemaForUnexportedEmbedPointerDecodeConstraint pins a
// documented decode constraint the round-trip net surfaced, NOT a SchemaFor
// divergence. We build a valid record for struct{ *unexportedEmbed }, and
// Encode of a value whose embed is non-nil succeeds. But typed Decode into a
// fresh value must allocate the nil unexported embedded pointer to fill the
// promoted field, which reflect forbids. We reject cleanly with a specific
// message rather than panicking or silently dropping the field. This is a
// general decode property of that Go shape, since any hand-written schema hits
// it identically, so it is expected, not a build-accepts/encode-rejects bug.
// It also pins the otherwise-untested guard in reflect.go.
func TestRegression_SchemaForUnexportedEmbedPointerDecodeConstraint(t *testing.T) {
	s, err := SchemaFor[rtTopUnexpPtr]()
	if err != nil {
		t.Fatalf("SchemaFor must build a record for struct{ *unexportedEmbed }: %v", err)
	}
	wire, err := s.Encode(&rtTopUnexpPtr{&rtUnexpEmbed{V: 7}})
	if err != nil {
		t.Fatalf("Encode of a non-nil embed must succeed (the embed is read, not allocated): %v", err)
	}
	var sink any
	if _, err := s.Decode(wire, &sink); err != nil {
		t.Fatalf("decode into any must succeed: %v", err)
	}
	// Typed decode into a fresh value must error cleanly: the nil unexported
	// embedded pointer cannot be allocated. It must never panic or silently
	// drop.
	_, err = s.Decode(wire, &rtTopUnexpPtr{})
	if err == nil {
		t.Fatal("typed decode through a nil unexported embedded pointer must error, not silently drop the promoted field")
	}
	if !strings.Contains(err.Error(), "nil unexported embedded pointer") {
		t.Fatalf("decode error should name the unexported-embedded-pointer constraint, got: %v", err)
	}
}

// ---- neutering record (non-vacuity proof) ----------------------------------
//
// The round-trip oracle is proven to fail when each historical SchemaFor fix is
// reverted in inferType. Counts are of the 35343-cell cross, from the
// divergence report. With every fix intact, divergences == 0.
//
//	NEUTER-1  json.Number reject: make `case jsonNumberType:` return
//	          `"string", nil`. 288 cells red, all encode-rejects, all on the
//	          json.Number leaf: it infers its Kind and builds for every
//	          non-malformed tag (the case returns before the logical/text
//	          checks), but the codec rejects json.Number against a string schema.
//
//	NEUTER-2  Pointer-chain cap: remove the `ptrChain >= maxIndirectDepth`
//	          refusal. 1719 cells red, all on a chain of six pointers
//	          (ptrPastCap, and ptrAtCap of the *big.Rat leaf): every leaf
//	          that builds now produces a ["null",T] and Encode of the non-nil
//	          sample fails with errIndirectDeep. ptr2 and the other ptrAtCap
//	          cells stay green, so the boundary is exactly the codec's unwrap
//	          depth. The depth>=maxDepth ceiling still prevents a stack
//	          overflow, so the measurement is a clean count, not a crash.
//
// The two counts are unchanged whether or not the JSON wire is exercised.
// Each manifests on the binary path, which rtRunCell checks first and which
// short-circuits the cell. The JSON checks add coverage only for a
// hypothetical binary-passes/JSON-fails bug, of which the net currently finds
// none.

// ---------- schemafor_skip_directive_test.go ----------

// We validate the avro struct tag on two structurally distinct paths in
// collectFields: the named-field path (an ordinary field, and an anonymous
// non-struct field, which falls through to it) and the
// anonymous-embedded-struct path, which handles its own tag before the named
// path is reached. A validation living on only one path is a hole: the same
// tag string then means different things depending on where it is written.
//
// Every row is a tag whose verdict must NOT depend on which path reads it,
// exercised through both a named field and an anonymous embed of the same
// struct type, under strict and lax name validation. Lax matters because a
// guard that only appears to work by way of Avro's name grammar stops working
// the moment a caller supplies their own validator.

type skipCensusInner struct{ A string }

// skipCensusStruct builds `struct { F skipCensusInner "tag"; G string }` when
// embed is false, and `struct { skipCensusInner "tag"; G string }` when true.
func skipCensusStruct(tag string, embed bool, ft reflect.Type) reflect.Type {
	if ft == nil {
		ft = reflect.TypeFor[skipCensusInner]()
	}
	first := reflect.StructField{
		Name: "F",
		Type: ft,
		Tag:  reflect.StructTag(tag),
	}
	if embed {
		// Only a struct type can be embedded and still carry fields, so the embed
		// path keeps the census's own inner type. A row with a scalar field type
		// is a named-path row.
		first.Name = "SkipCensusInner"
		first.Type = reflect.TypeFor[skipCensusInner]()
		first.Anonymous = true
	}
	return reflect.StructOf([]reflect.StructField{
		first,
		{Name: "G", Type: reflect.TypeFor[string]()},
	})
}

// skipCensusBuild runs the SchemaFor pipeline over a runtime-built struct.
func skipCensusBuild(t *testing.T, tag string, embed bool, opts ...SchemaOpt) (*Schema, error) {
	t.Helper()
	return skipCensusBuildTyped(t, tag, embed, nil, nil, opts...)
}

// skipCensusBuildTyped is skipCensusBuild with the census field's Go type
// chosen by the caller. The type decides which guards a tag can even reach. We
// check a logical-type tag against the Go type BEFORE asking the custom-match
// question, so a row that wants the custom-match verdict must supply a type
// the logical tag is valid for.
func skipCensusBuildTyped(t *testing.T, tag string, embed bool, ft reflect.Type, customs []CustomType, opts ...SchemaOpt) (*Schema, error) {
	t.Helper()
	st := skipCensusStruct(tag, embed, ft)
	fields := make([]reflect.StructField, st.NumField())
	for i := range fields {
		fields[i] = st.Field(i)
	}
	// customs go to inference, which is where the custom-match question is asked.
	// A CustomType handed in as a plain option reaches only the final parse and
	// would never match a field.
	return schemaForScopeCell(t, fields, "", customs, opts...)
}

// TestMatrix_SchemaForTagGuardPathCensus is the pattern-14a census: for every
// tag validation on the named-field path, the anonymous-embed path must reach
// the same verdict. A row's wantErr is the substring the error must name. An
// empty wantErr means the tag is valid and the build must succeed.
func TestMatrix_SchemaForTagGuardPathCensus(t *testing.T) {
	// The custom-match axis. Every row below previously ran with no CustomType
	// registered, so the field's match state had one value. The guard that
	// rejects a logical-type tag on a custom-matched field (the field's tag has
	// nothing to apply to, because the custom supplies the schema) was then
	// unreachable from this census. wantErrCustom is the verdict when a
	// CustomType claims the field's Go type. An empty string means the same
	// verdict as without one.
	census := []struct {
		guard         string
		tag           string
		wantErr       string
		wantErrCustom string
		customDiffers bool
		// fieldType overrides the census field's Go type. Rows that want the
		// custom-match verdict need a type their logical tag is valid for, since
		// the Go-type check runs first.
		fieldType reflect.Type
		// namedOnly marks a row whose field type cannot be embedded.
		namedOnly bool
	}{
		{guard: "exact skip directive", tag: `avro:"-"`, wantErr: ""},
		{guard: "skip directive is exact-match only (options)", tag: `avro:"-,omitzero"`, wantErr: "exact-match only"},
		{guard: "skip directive is exact-match only (suffix)", tag: `avro:"-foo"`, wantErr: "exact-match only"},
		{guard: "splitTag unclosed bracket", tag: `avro:"X,alias=[a"`, wantErr: "unclosed"},
		{guard: "splitTag unexpected close", tag: `avro:"X,alias=a]"`, wantErr: "unexpected"},
		{guard: "inline with an explicit name", tag: `avro:"X,inline"`, wantErr: "inline is incompatible with an explicit field name"},
		{guard: "inline with another option", tag: `avro:",inline,omitzero"`, wantErr: "inline is incompatible with option"},
		{guard: "alias empty brackets", tag: `avro:"X,alias=[]"`, wantErr: "empty brackets"},
		{guard: "alias empty element", tag: `avro:"X,alias=[a,]"`, wantErr: "empty element"},
		{guard: "type-alias empty brackets", tag: `avro:"X,type-alias=[]"`, wantErr: "empty brackets"},
		{guard: "decimal trailing junk", tag: `avro:"X,decimal(1,2,3)"`, wantErr: "invalid decimal tag"},
		{guard: "unknown tag option", tag: `avro:"X,bogusopt"`, wantErr: ": unknown avro tag option"},
		// We ask the custom-match question BEFORE the Go-type check, so a matched
		// field is rejected for the tag having nothing to apply to rather than for
		// the type being wrong, even when the type is also wrong. The pair of
		// verdicts per row is what records that order. A single verdict could
		// not.
		{guard: "uuid on an incompatible Go type", tag: `avro:"X,uuid"`, wantErr: "uuid logical type",
			wantErrCustom: "has no effect", customDiffers: true},
		{guard: "decimal on an incompatible Go type", tag: `avro:"X,decimal(4,2)"`, wantErr: "decimal logical type requires",
			wantErrCustom: "has no effect", customDiffers: true},
		// Compatible Go types, so the tag is valid on its own terms and the
		// rejection can only be coming from the custom match. Without these the
		// rows above could be rejecting for the type all along.
		{guard: "uuid on a compatible Go type", tag: `avro:"X,uuid"`, wantErr: "",
			wantErrCustom: "has no effect", customDiffers: true,
			fieldType: reflect.TypeFor[string](), namedOnly: true},
		{guard: "decimal on a compatible Go type", tag: `avro:"X,decimal(4,2)"`, wantErr: "",
			wantErrCustom: "has no effect", customDiffers: true,
			fieldType: reflect.TypeFor[big.Rat](), namedOnly: true},
		// The control for the axis: with no logical tag, a custom-matched field
		// builds. Without it the custom arm could reject everything and the rows
		// above would pass for the wrong reason.
		{guard: "no logical tag", tag: `avro:"X"`, wantErr: "", wantErrCustom: ""},
	}

	lax := WithLaxNames(func(string) error { return nil })
	// A CustomType claiming the census field's own Go type, so the field arrives
	// at inference already matched.
	claimsField := customSchemaFor(t, reflect.TypeFor[skipCensusInner](),
		`{"type":"record","name":"CM","fields":[{"name":"c","type":"long"}]}`)
	// Liveness floor for the new axis: the rows whose verdict *changes* under a
	// matched custom must really have been run on both sides.
	differing := 0
	for _, mode := range []struct {
		name string
		opts []SchemaOpt
	}{
		{"strict", nil},
		{"lax", []SchemaOpt{lax}},
	} {
		for _, row := range census {
			for _, embed := range []bool{false, true} {
				if embed && row.namedOnly {
					continue
				}
				path := "named"
				if embed {
					path = "embed"
				}
				for _, matched := range []bool{false, true} {
					match := "unmatched"
					opts := mode.opts
					wantErr := row.wantErr
					claim := claimsField
					if row.fieldType != nil {
						claim = customSchemaFor(t, row.fieldType,
							`{"type":"record","name":"CM","fields":[{"name":"c","type":"long"}]}`)
					}
					var customs []CustomType
					if matched {
						match = "custom-matched"
						customs = []CustomType{claim}
						wantErr = row.wantErrCustom
						if wantErr == "" && !row.customDiffers {
							wantErr = row.wantErr
						}
					}
					t.Run(fmt.Sprintf("%s/%s/%s/%s", mode.name, path, match, row.guard), func(t *testing.T) {
						_, err := skipCensusBuildTyped(t, row.tag, embed, row.fieldType, customs, opts...)
						switch {
						case wantErr == "" && err != nil:
							t.Fatalf("tag %s must build on the %s path (%s), got: %v", row.tag, path, match, err)
						case wantErr == "":
							return
						case err == nil:
							t.Fatalf("tag %s must be rejected on the %s path (%s) naming %q, but the build succeeded",
								row.tag, path, match, wantErr)
						case !strings.Contains(err.Error(), wantErr):
							t.Fatalf("tag %s on the %s path (%s) rejected with %q, which does not name %q",
								row.tag, path, match, err, wantErr)
						}
					})
					if matched && row.customDiffers {
						differing++
					}
				}
				t.Run(fmt.Sprintf("%s/%s/%s", mode.name, path, row.guard), func(t *testing.T) {
					_, err := skipCensusBuildTyped(t, row.tag, embed, row.fieldType, nil, mode.opts...)
					switch {
					case row.wantErr == "" && err != nil:
						t.Fatalf("tag %s must build on the %s path, got: %v", row.tag, path, err)
					case row.wantErr == "":
						return
					case err == nil:
						t.Fatalf("tag %s must be rejected on the %s path naming %q, but the build succeeded",
							row.tag, path, row.wantErr)
					case !strings.Contains(err.Error(), row.wantErr):
						t.Fatalf("tag %s on the %s path rejected with %q, which does not name %q",
							row.tag, path, err, row.wantErr)
					}
				})
			}
		}
	}
	// Rows whose verdict changes under a matched custom: 2 rows x 2 modes x 2
	// paths. A census that stopped registering the custom, or a row that stopped
	// differing, would leave the custom-matched arm asserting only what the
	// unmatched arm already did.
	// 2 incompatible-type rows x 2 modes x 2 paths, plus 2 compatible-type rows
	// x 2 modes x 1 path (a scalar field cannot be embedded).
	if want := 2*2*2 + 2*2*1; differing != want {
		t.Errorf("%d cells exercised a verdict that differs under a matched custom, want %d", differing, want)
	}
}

// TestMatrix_SchemaForEmbeddedSkipDirectiveExactMatch is the per-symptom pin
// for the census row that was open. The "-" skip directive is exact-match
// only, and the anonymous-embed path must say so in the same actionable terms
// as the named path rather than deferring to Avro's name grammar. Under
// WithLaxNames the grammar does not fire at all, so before the guard was
// shared the embed path emitted a field literally named "-" carrying the whole
// embedded record, the opposite of the skip the tag asked for.
func TestMatrix_SchemaForEmbeddedSkipDirectiveExactMatch(t *testing.T) {
	lax := WithLaxNames(func(string) error { return nil })

	for _, mode := range []struct {
		name string
		opts []SchemaOpt
	}{
		{"strict", nil},
		{"lax", []SchemaOpt{lax}},
	} {
		for _, tag := range []string{`avro:"-,omitzero"`, `avro:"-,inline"`, `avro:"-foo"`} {
			t.Run(mode.name+"/"+tag, func(t *testing.T) {
				s, err := skipCensusBuild(t, tag, true, mode.opts...)
				if err == nil {
					t.Fatalf("embedded %s accepted; emitted %s", tag, s.String())
				}
				if !strings.Contains(err.Error(), "exact-match only") {
					t.Fatalf("embedded %s rejected with %q, which does not name the skip directive", tag, err)
				}
			})
		}
	}

	// Controls: the exact "-" directive still skips on both paths, in both name
	// modes. The guard must not widen into the directive it protects.
	for _, mode := range []struct {
		name string
		opts []SchemaOpt
	}{
		{"strict", nil},
		{"lax", []SchemaOpt{lax}},
	} {
		for _, embed := range []bool{false, true} {
			path := "named"
			if embed {
				path = "embed"
			}
			t.Run("control/"+mode.name+"/"+path+"/exact-dash-skips", func(t *testing.T) {
				s, err := skipCensusBuild(t, `avro:"-"`, embed, mode.opts...)
				if err != nil {
					t.Fatalf("exact avro:\"-\" must skip cleanly on the %s path: %v", path, err)
				}
				root := s.Root()
				if len(root.Fields) != 1 || root.Fields[0].Name != "G" {
					t.Fatalf("exact avro:\"-\" did not skip on the %s path: %s", path, s.String())
				}
			})
		}
	}
}

// dashEmbedRuntime carries the tag whose SchemaFor build we reject, so the
// runtime field mapper can be exercised against a hand-written schema
// SchemaFor would never emit.
type dashEmbedRuntime struct {
	skipCensusInner `avro:"-,omitzero"`
	G               string
}

// TestRegression_SkipDirectiveGuardIsSchemaForScoped pins the boundary of the
// tag guard. It is a SchemaFor-side build validation, and it does not change
// how the runtime field mapper (reflect.go's typeFieldMapping) binds Go fields
// to Avro names. The mapper answers "which Go field owns this Avro name" for a
// caller-supplied schema. It has never enforced tag grammar, and none of
// collectFields' other tag rejections (unknown option, bad decimal,
// inline-on-non-struct) has a mapper counterpart either. A caller who
// hand-writes a lax schema with a field named "-" therefore keeps the exact
// encode/decode behavior they had.
func TestRegression_SkipDirectiveGuardIsSchemaForScoped(t *testing.T) {
	lax := WithLaxNames(func(string) error { return nil })
	s, err := Parse(`{"type":"record","name":"R","fields":[
		{"name":"-","type":{"type":"record","name":"Inner","fields":[{"name":"A","type":"string"}]}},
		{"name":"G","type":"string"}]}`, lax)
	if err != nil {
		t.Fatalf("hand-written lax schema must parse: %v", err)
	}
	in := dashEmbedRuntime{skipCensusInner: skipCensusInner{A: "a"}, G: "g"}
	wire, err := s.Encode(in)
	if err != nil {
		t.Fatalf("encode against the hand-written schema: %v", err)
	}
	var out dashEmbedRuntime
	if _, err := s.Decode(wire, &out); err != nil {
		t.Fatalf("decode against the hand-written schema: %v", err)
	}
	if out != in {
		t.Fatalf("runtime mapping changed: got %#v want %#v", out, in)
	}
}

// ---------- matrix_schemafor_exactcase_test.go ----------

// TestMatrix_SchemaForReservedKeyExactCase pins that our composition walkers
// (pinCustomSchemaScope and dedupNamedTypes) read reserved attribute keys the
// way the Parse they feed does: by exact lowercase name only. A Props key differing from a
// reserved name only by letter case is an ordinary custom property. So the
// walkers must neither key, descend, nor inject through it, and it must
// survive composition verbatim.
//
// Axes: reserved key {namespace, the identity axis; items / values / a union
// slice under items, the descent routes; fields, field descent} x spelling
// {exact-case, UPPER, mIxed} x occurrences {1, 2} x SchemaFor scope {default,
// WithNamespace}.
//
// Oracles: for namespace, the exact spelling declares identity x.y.F while a
// variant declares nothing, so the identity is the null-namespace F,
// byte-identical to the no-namespace control, with the variant key riding to
// Props verbatim. The two identities must diverge, and asserting that is what
// makes a reintroduced case-fold visible. For items/values/union-slice/fields,
// an exact-spelled stray keeps the structural-key inertness posture and a
// variant is a plain prop, so both compose verbatim with identical verdicts,
// canonicals, and inline-body counts. No spelling of a key on a kind that does
// not bind it may be walked, registered, or deduped.
func TestMatrix_SchemaForReservedKeyExactCase(t *testing.T) {
	primary := reflect.TypeFor[scopeMatrixPrimary]()
	variants := map[string]func(string) string{
		"upper": strings.ToUpper,
		"mixed": func(k string) string {
			// First letter upper, rest as-is: "Namespace", "Items", ...
			return strings.ToUpper(k[:1]) + k[1:]
		},
	}

	// namespace × occurrences × scope: the identity axis.
	for _, occ := range []int{1, 2} {
		for _, ns := range []string{"", "b"} {
			// Exact spelling: the namespace attribute, identity x.y.F.
			t.Run(fmt.Sprintf("namespace/exact/occ%d/ns=%q", occ, ns), func(t *testing.T) {
				node := &SchemaNode{Type: "fixed", Name: "F", Size: 4,
					Props: map[string]any{"namespace": "x.y"}}
				s, err := schemaForScopeCell(t, scopeCellFields(occ, primary), ns, []CustomType{{GoType: primary, Schema: node}})
				if err != nil {
					t.Fatalf("cell errored: %v", err)
				}
				assertScopeFullnames(t, s, []string{topName(ns), "x.y.F"})
				if !strings.Contains(string(s.Canonical()), `"x.y.F"`) {
					t.Errorf("declared identity x.y.F missing from canonical: %s", s.Canonical())
				}
				if occ == 2 {
					if n := strings.Count(s.String(), `"size"`); n != 1 {
						t.Errorf("want one inline definition + a reference at two occurrences, found %d bodies: %s", n, s.String())
					}
				}
			})
			// Variant spellings are inert props. The identity is the
			// null-namespace F, verdict- and byte-identical to the no-namespace
			// control, with the variant preserved on the definition.
			control := &SchemaNode{Type: "fixed", Name: "F", Size: 4}
			sControl, controlErr := schemaForScopeCell(t, scopeCellFields(occ, primary), ns, []CustomType{{GoType: primary, Schema: control}})
			for spell, f := range variants {
				t.Run(fmt.Sprintf("namespace/%s/occ%d/ns=%q", spell, occ, ns), func(t *testing.T) {
					key := f("namespace")
					node := &SchemaNode{Type: "fixed", Name: "F", Size: 4,
						Props: map[string]any{key: "x.y"}}
					s, err := schemaForScopeCell(t, scopeCellFields(occ, primary), ns, []CustomType{{GoType: primary, Schema: node}})
					if controlErr != nil {
						if err == nil || err.Error() != controlErr.Error() {
							t.Fatalf("variant %q verdict diverges from the no-namespace control:\n control: %v\n varied:  %v", key, controlErr, err)
						}
						return
					}
					if err != nil {
						t.Fatalf("cell errored where the control built: %v", err)
					}
					assertScopeFullnames(t, s, []string{topName(ns), "F"})
					if got, want := string(s.Canonical()), string(sControl.Canonical()); got != want {
						t.Errorf("variant %q canonical diverges from the no-namespace control (the variant must be inert):\n control: %s\n varied:  %s", key, want, got)
					}
					def := findNodeByTypeName(*s.Root(), "fixed", "F")
					if def == nil {
						t.Fatalf("definition F not found")
					}
					if got := def.Props[key]; !reflect.DeepEqual(got, "x.y") {
						t.Errorf("Props[%q] = %#v; want the variant preserved verbatim", key, got)
					}
				})
			}
		}
	}

	// Stray-carried routes: items, values, union slice, fields. The carrier is
	// an unnamed node whose Props hold a named definition under a container key
	// the carrier's kind does not bind. No spelling may be walked as a schema
	// position (exact: the stray-key inertness posture; variant: not a reserved
	// key at all), so every spelling composes verbatim: same verdict, same
	// canonical, same inline-body count.
	spellings := map[string]func(string) string{
		"exact": func(k string) string { return k },
		"upper": strings.ToUpper,
		"mixed": func(k string) string { return strings.ToUpper(k[:1]) + k[1:] },
	}
	routes := []struct {
		route string
		key   string // reserved key the carried value sits under
		build func(spelledKey string) *SchemaNode
	}{
		{"items", "items", func(k string) *SchemaNode {
			return &SchemaNode{Type: "string", Props: map[string]any{
				k: map[string]any{"type": "fixed", "name": "G", "size": 1}}}
		}},
		{"values", "values", func(k string) *SchemaNode {
			return &SchemaNode{Type: "string", Props: map[string]any{
				k: map[string]any{"type": "fixed", "name": "G", "size": 1}}}
		}},
		{"unionslice", "items", func(k string) *SchemaNode {
			return &SchemaNode{Type: "string", Props: map[string]any{
				k: []any{map[string]any{"type": "fixed", "name": "G", "size": 1}}}}
		}},
		{"fields", "fields", func(k string) *SchemaNode {
			// A record body carried under an exact-case stray items, with its
			// fields key case-varied. Only the exact spelling makes the body a
			// well-formed record, but the body sits at a stray position either way,
			// so every spelling stays inert.
			return &SchemaNode{Type: "string", Props: map[string]any{
				"items": map[string]any{"type": "record", "name": "R", "namespace": "x.y",
					k: []map[string]any{{"name": "f", "type": "int"}}}}}
		}},
	}
	for _, r := range routes {
		for _, occ := range []int{1, 2} {
			for _, ns := range []string{"", "b"} {
				verdicts := map[string]string{}
				canonicals := map[string]string{}
				bodies := map[string]int{}
				for spell, f := range spellings {
					spelledKey := f(r.key)
					t.Run(fmt.Sprintf("%s/%s/occ%d/ns=%q", r.route, spell, occ, ns), func(t *testing.T) {
						node := r.build(spelledKey)
						s, err := schemaForScopeCell(t, scopeCellFields(occ, primary), ns, []CustomType{{GoType: primary, Schema: node}})
						if err != nil {
							verdicts[spell] = err.Error()
							return
						}
						verdicts[spell] = "ok"
						canonicals[spell] = string(s.Canonical())
						// Inline-body marker, spelling-neutral. The carried fixed G
						// always emits "size"; the carried record R always emits its
						// field "f". The container key spelling varies by cell, the
						// body content never does.
						marker := `"size"`
						if r.route == "fields" {
							marker = `"name":"f"`
						}
						bodies[spell] = strings.Count(s.String(), marker)
					})
				}
				name := fmt.Sprintf("%s/occ%d/ns=%q", r.route, occ, ns)
				assertOneValue(t, name+" verdict", verdicts)
				if verdicts["exact"] == "ok" {
					assertOneCanonical(t, name, canonicals)
					assertOneIntValue(t, name+" inline bodies", bodies)
				}
			}
		}
	}

	// Inert controls: the render always emits exact-case "name" and "type", so a
	// case-variant of either is an extra custom property that neither the
	// walkers nor Parse bind. The composed output must equal the variant-free
	// control's canonical.
	for _, extra := range []string{"NAME", "TYPE"} {
		t.Run("inertcontrol/"+extra, func(t *testing.T) {
			control := &SchemaNode{Type: "fixed", Name: "F", Namespace: "x.y", Size: 4}
			varied := &SchemaNode{Type: "fixed", Name: "F", Namespace: "x.y", Size: 4,
				Props: map[string]any{extra: "Zed"}}
			sControl, err := schemaForScopeCell(t, scopeCellFields(2, primary), "b", []CustomType{{GoType: primary, Schema: control}})
			if err != nil {
				t.Fatalf("control: %v", err)
			}
			sVaried, err := schemaForScopeCell(t, scopeCellFields(2, primary), "b", []CustomType{{GoType: primary, Schema: varied}})
			if err != nil {
				t.Fatalf("varied: %v", err)
			}
			if string(sControl.Canonical()) != string(sVaried.Canonical()) {
				t.Errorf("case-variant %s prop is not inert:\n control: %s\n varied:  %s", extra, sControl.Canonical(), sVaried.Canonical())
			}
		})
	}
}

// findNodeAliases returns the Aliases slice of the named-type definition called
// name anywhere in the tree, or nil if no definition carries it. References are
// bare type-name nodes with no Name, so only the definition matches.
func findNodeAliases(n SchemaNode, name string) []string {
	if f := findNodeByTypeName(n, "", name); f != nil {
		return f.Aliases
	}
	return nil
}

// findNodeByTypeName walks a SchemaNode tree for the first node with the
// given Name (and Type, when non-empty).
func findNodeByTypeName(n SchemaNode, typ, name string) *SchemaNode {
	if n.Name == name && (typ == "" || n.Type == typ) {
		return &n
	}
	if n.Items != nil {
		if f := findNodeByTypeName(*n.Items, typ, name); f != nil {
			return f
		}
	}
	if n.Values != nil {
		if f := findNodeByTypeName(*n.Values, typ, name); f != nil {
			return f
		}
	}
	for i := range n.Branches {
		if f := findNodeByTypeName(n.Branches[i], typ, name); f != nil {
			return f
		}
	}
	for i := range n.Fields {
		if f := findNodeByTypeName(n.Fields[i].Type, typ, name); f != nil {
			return f
		}
	}
	return nil
}

// typeAliasExactCaseDefX is the named record definition the binding-key
// cells park behind a container key.
func typeAliasExactCaseDefX() map[string]any {
	return map[string]any{"type": "record", "name": "X",
		"fields": []any{map[string]any{"name": "c", "type": "long"}}}
}

// TestMatrix_TypeAliasExactCase extends the reserved-key exact-case contract
// with the type-alias axis. The tag's walk routes through a container's binding
// key and reads/extends the aliases attribute exactly as Parse binds them, by
// exact name only.
//
//   - binding-key routing: carrier {array, map, union whose first named type
//     sits behind the carrier's binding key} x spelling {exact, upper, mixed} x
//     structural-field {nil, set}. Exact cells and every structural=set cell
//     build with the alias on X; a variant-only cell has no binding key and
//     fails its parse loudly, and all accepting cells of one carrier agree on
//     canonical bytes.
//   - aliases-attribute routes: the field route and the exact-Props route are
//     extended identically; a variant-Props route gets a fresh exact "aliases"
//     with the variant preserved verbatim.
//   - name/namespace case-variant Props beside the real attributes: inert.
//   - two tagged fields sharing the custom type: the namespace-field route
//     composes one x.y.X definition + one dotted reference.
func TestMatrix_TypeAliasExactCase(t *testing.T) {
	primary := reflect.TypeFor[scopeMatrixPrimary]()
	tagged := []reflect.StructField{{Name: "L", Type: primary, Tag: `avro:"l,type-alias=Old"`}}
	spellings := map[string]func(string) string{
		"exact": func(k string) string { return k },
		"upper": strings.ToUpper,
		"mixed": func(k string) string { return strings.ToUpper(k[:1]) + k[1:] },
	}
	itemsX := func() *SchemaNode {
		return &SchemaNode{Type: "record", Name: "X",
			Fields: []SchemaField{{Name: "c", Type: SchemaNode{Type: "long"}}}}
	}

	// Binding-key routing: array / map / union carriers.
	type carrierShape struct {
		name    string
		key     string // binding key the carrier's kind consumes
		missing string // the missing-structural-key reject for the kind
		build   func(spelledKey string, structuralSet bool) *SchemaNode
	}
	// The variant-only reject differs by carrier. With no named type reachable
	// at all (array/map), the type-alias walk itself fails loudly first. The
	// union's later named branch satisfies the walk, so the itemless array
	// branch is caught by the composed schema's parse.
	carriers := []carrierShape{
		{"array", "items", "type is not a named type", func(k string, set bool) *SchemaNode {
			n := &SchemaNode{Type: "array", Props: map[string]any{k: typeAliasExactCaseDefX()}}
			if set {
				n.Items = itemsX()
			}
			return n
		}},
		{"map", "values", "type is not a named type", func(k string, set bool) *SchemaNode {
			n := &SchemaNode{Type: "map", Props: map[string]any{k: typeAliasExactCaseDefX()}}
			if set {
				n.Values = itemsX()
			}
			return n
		}},
		{"union", "items", "array is missing items schema", func(k string, set bool) *SchemaNode {
			arr := SchemaNode{Type: "array", Props: map[string]any{k: typeAliasExactCaseDefX()}}
			if set {
				arr.Items = itemsX()
			}
			return &SchemaNode{Type: "union", Branches: []SchemaNode{arr,
				{Type: "record", Name: "Y", Fields: []SchemaField{{Name: "n", Type: SchemaNode{Type: "int"}}}}}}
		}},
	}
	for _, c := range carriers {
		canonicals := map[string]string{}
		for spell, f := range spellings {
			for _, set := range []bool{false, true} {
				cell := fmt.Sprintf("%s/%v", spell, set)
				t.Run(fmt.Sprintf("route/%s/%s/structural=%v", c.name, spell, set), func(t *testing.T) {
					node := c.build(f(c.key), set)
					s, err := schemaForScopeCell(t, tagged, "", []CustomType{{GoType: primary, Schema: node}})
					if spell != "exact" && !set {
						// The only spelling present is a variant, an ordinary prop,
						// so the container has no binding key and the composed schema
						// fails its parse.
						if err == nil || !strings.Contains(err.Error(), c.missing) {
							t.Errorf("variant-only cell: got %v; want the %q reject", err, c.missing)
						}
						return
					}
					if err != nil {
						t.Fatalf("cell errored: %v", err)
					}
					canonicals[cell] = string(s.Canonical())
					root := s.Root()
					if got := findNodeAliases(*root, "X"); !reflect.DeepEqual(got, []string{"Old"}) {
						t.Errorf("alias not on X: %#v", got)
					}
					if got := findNodeAliases(*root, "Y"); got != nil {
						t.Errorf("alias misdirected to later branch Y: %#v", got)
					}
				})
			}
		}
		assertOneValue(t, "route/"+c.name+" canonical", canonicals)
	}

	// Aliases-attribute routes.
	{
		aliasSets := map[string]string{}
		build := func(name string, node *SchemaNode, wantLen int) {
			t.Run("aliases/"+name, func(t *testing.T) {
				s, err := schemaForScopeCell(t, tagged, "", []CustomType{{GoType: primary, Schema: node}})
				if err != nil {
					t.Fatalf("build: %v", err)
				}
				got := findNodeAliases(*s.Root(), "F")
				aliasSets[name] = fmt.Sprintf("%v", got)
				if len(got) != wantLen {
					t.Errorf("aliases = %#v; want %d entries", got, wantLen)
				}
			})
		}
		// The real attribute routes are extended: caller alias + tag alias.
		build("field", &SchemaNode{Type: "fixed", Name: "F", Size: 4, Aliases: []string{"prior.P"}}, 2)
		build("props-exact", &SchemaNode{Type: "fixed", Name: "F", Size: 4,
			Props: map[string]any{"aliases": []any{"prior.P"}}}, 2)
		if aliasSets["field"] != aliasSets["props-exact"] {
			t.Errorf("field and exact-Props aliases routes diverge: %v vs %v", aliasSets["field"], aliasSets["props-exact"])
		}
		// Variant routes are inert: only the tag's alias binds.
		build("props-upper", &SchemaNode{Type: "fixed", Name: "F", Size: 4,
			Props: map[string]any{"ALIASES": []any{"prior.P"}}}, 1)
		build("props-mixed", &SchemaNode{Type: "fixed", Name: "F", Size: 4,
			Props: map[string]any{"Aliases": []any{"prior.P"}}}, 1)
	}

	// name / namespace case-variant Props riding beside the real attributes are
	// inert for the walk and for Parse, since the exact attributes win. The
	// composed output equals the variant-free control's.
	for _, extra := range []struct{ key, val string }{{"NAME", "Zed"}, {"NAMESPACE", "zed"}} {
		t.Run("inert/"+extra.key, func(t *testing.T) {
			control := &SchemaNode{Type: "fixed", Name: "F", Namespace: "x.y", Size: 4}
			varied := &SchemaNode{Type: "fixed", Name: "F", Namespace: "x.y", Size: 4,
				Props: map[string]any{extra.key: extra.val}}
			sc, err := schemaForScopeCell(t, tagged, "", []CustomType{{GoType: primary, Schema: control}})
			if err != nil {
				t.Fatalf("control: %v", err)
			}
			sv, err := schemaForScopeCell(t, tagged, "", []CustomType{{GoType: primary, Schema: varied}})
			if err != nil {
				t.Fatalf("varied: %v", err)
			}
			if string(sc.Canonical()) != string(sv.Canonical()) {
				t.Errorf("case-variant %s not inert under a type-alias tag:\n control: %s\n varied:  %s",
					extra.key, sc.Canonical(), sv.Canonical())
			}
			if got := findNodeAliases(*sv.Root(), "F"); !reflect.DeepEqual(got, []string{"Old"}) {
				t.Errorf("alias not applied: %#v", got)
			}
		})
	}

	// Two tagged fields sharing the custom type.
	{
		twoTagged := []reflect.StructField{
			{Name: "F1", Type: primary, Tag: `avro:"f1,type-alias=Old"`},
			{Name: "F2", Type: primary, Tag: `avro:"f2,type-alias=Old"`},
		}
		// The exact namespace-field route: one x.y.X definition + one
		// dotted reference.
		t.Run("twofields/nsfield", func(t *testing.T) {
			node := &SchemaNode{Type: "record", Name: "X", Namespace: "x.y",
				Fields: []SchemaField{{Name: "c", Type: SchemaNode{Type: "long"}}}}
			s, err := schemaForScopeCell(t, twoTagged, "", []CustomType{{GoType: primary, Schema: node}})
			if err != nil {
				t.Fatalf("build: %v", err)
			}
			defs := strings.Count(s.String(), `"c"`)
			refs := strings.Count(s.String(), `"x.y.X"`)
			if defs != 1 || refs != 1 {
				t.Errorf("want one definition + one dotted reference, got %d defs %d refs: %s", defs, refs, s.String())
			}
			if got := findNodeAliases(*s.Root(), "X"); !reflect.DeepEqual(got, []string{"Old"}) {
				t.Errorf("alias not applied: %#v", got)
			}
		})
		// A "NameSpace" variant-Props route declares nothing. The type is
		// null-namespace X, one definition plus one bare reference, and the
		// variant rides on the definition verbatim.
		t.Run("twofields/nsprops", func(t *testing.T) {
			node := &SchemaNode{Type: "record", Name: "X",
				Fields: []SchemaField{{Name: "c", Type: SchemaNode{Type: "long"}}},
				Props:  map[string]any{"NameSpace": "x.y"}}
			s, err := schemaForScopeCell(t, twoTagged, "", []CustomType{{GoType: primary, Schema: node}})
			if err != nil {
				t.Fatalf("build: %v", err)
			}
			if strings.Contains(s.String(), `"x.y.X"`) {
				t.Errorf("variant NameSpace scoped the type: %s", s.String())
			}
			if defs := strings.Count(s.String(), `"c"`); defs != 1 {
				t.Errorf("want one inline definition, got %d bodies: %s", defs, s.String())
			}
			def := findNodeByTypeName(*s.Root(), "record", "X")
			if def == nil {
				t.Fatalf("definition X not found")
			}
			if got := def.Props["NameSpace"]; !reflect.DeepEqual(got, "x.y") {
				t.Errorf(`Props["NameSpace"] = %#v; want the variant preserved verbatim`, got)
			}
			if got := findNodeAliases(*s.Root(), "X"); !reflect.DeepEqual(got, []string{"Old"}) {
				t.Errorf("alias not applied: %#v", got)
			}
		})
	}
}

func topName(ns string) string {
	if ns == "" {
		return "Top"
	}
	return ns + ".Top"
}

func assertOneCanonical(t *testing.T, name string, got map[string]string) {
	t.Helper()
	assertOneValue(t, name+" canonical", got)
}

func assertOneValue(t *testing.T, name string, got map[string]string) {
	t.Helper()
	var first string
	var firstKey string
	for k, v := range got {
		if firstKey == "" {
			firstKey, first = k, v
			continue
		}
		if v != first {
			t.Errorf("%s diverges across spellings:\n %s: %s\n %s: %s", name, firstKey, first, k, v)
		}
	}
}

func assertOneIntValue(t *testing.T, name string, got map[string]int) {
	t.Helper()
	asStr := make(map[string]string, len(got))
	for k, v := range got {
		asStr[k] = fmt.Sprint(v)
	}
	assertOneValue(t, name, asStr)
}

// ---------- matrix_schemafor_scope_test.go ----------

// TestMatrix_SchemaForCustomSchemaScope crosses the namespace-composition space
// of CustomType.Schema embedding. A custom schema is an independently authored
// tree with its own namespace scoping, and we must preserve every declared
// fullname when composing it into the inferred tree.
//
// Axes: custom-schema spelling {split Root()-derived, dotted hand-built
// SchemaNode, null-namespace} x kind {record, enum, fixed} x occurrences {one,
// two fields} x SchemaFor scope {default, WithNamespace} x shape {flat;
// recursive, so internal references must still bind after embedding; a nested
// named type in a different namespace inside the custom subtree}, plus
// coexistence cells (a.X + null-namespace X; a.X + b.X; two customs carrying
// identical definitions dedup to one definition + a reference) and cells where
// a namespace's own type shares the short name of a null-namespace type, whose
// reference must not bind the namespace's own.
//
// Oracle per cell: the pipeline succeeds; the output re-parses; the parsed
// metadata preserves every declared fullname; split and dotted spellings
// produce byte-identical Canonical(), since the spec makes the two spellings
// one name; and an executed fastavro arm parses representative outputs and must
// agree on the full parsing canonical form, which subsumes fingerprint equality
// without any byte-order presentation trap.

// Marker Go types the matrix's CustomTypes match on. Identity only matters
// within one cell, so two markers cover every layout.
type (
	scopeMatrixPrimary struct{ A int64 }
	scopeMatrixPartner struct{ B int64 }
)

// schemaForScopeCell mirrors SchemaFor's pipeline (inferRecord ->
// dedupNamedTypes -> Marshal -> Parse with the same opts) over a
// reflect.StructOf-built struct, so cells can vary field layout at runtime
// where the compile-time-generic SchemaFor[T] cannot.
//
// Every cell doubles as a mutation probe. We deep-snapshot each
// CustomType.Schema before the build and deep-compare after, pinning that a
// build never writes into caller-owned SchemaNode storage: the metadata render
// hands Props containers over by reference and the composition walkers mutate
// the tree they are given, so the boundary copy in renderCustomSchemaTree is
// what keeps those writes off the caller's maps. The comparison runs whether
// or not the build errors. extra carries SchemaOpts beyond the customs through
// to the final Parse, and a WithName in extra names the record in place of
// "Top", as in SchemaFor.
func schemaForScopeCell(t *testing.T, fields []reflect.StructField, namespace string, customs []CustomType, extra ...SchemaOpt) (*Schema, error) {
	t.Helper()
	// Every []string reachable from a cell's SchemaNode gets one sentinel element
	// hidden past its length (len < cap) before the build. A deep-equal of the
	// tree cannot see a write into the [len:cap) region of a caller-owned
	// backing array, where an append with spare capacity lands exactly, so the
	// sentinels are checked separately after.
	var sentinels []func() error
	for _, ct := range customs {
		plantStringSliceSentinels(ct.Schema, make(map[*SchemaNode]bool), &sentinels)
	}
	snaps := make([]*SchemaNode, len(customs))
	for i, ct := range customs {
		snaps[i] = snapshotSchemaNode(ct.Schema, make(map[*SchemaNode]*SchemaNode))
	}
	defer func() {
		for i, ct := range customs {
			if !reflect.DeepEqual(snaps[i], ct.Schema) {
				t.Errorf("build mutated caller-owned CustomType.Schema storage (custom %d):\n before: %#v\n after:  %#v", i, snaps[i], ct.Schema)
			}
		}
		for _, check := range sentinels {
			if err := check(); err != nil {
				t.Error(err)
			}
		}
	}()
	name := "Top"
	for _, o := range extra {
		if n, ok := o.(withName); ok {
			name = string(n)
		}
	}
	st := reflect.StructOf(fields)
	o := schemaOpts{namespace: namespace, treeNames: new(treeNames)}
	s, err := dedupNamedTypes(o.treeNames, func() (any, error) {
		o.treeNames.applied = make(appliedTypeAliases)
		return inferRecord(st, name, o, make(map[reflect.Type]seenForm), customs, o.treeNames.applied, nil)
	})
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	opts := make([]SchemaOpt, 0, len(customs)+len(extra))
	for _, ct := range customs {
		opts = append(opts, ct)
	}
	opts = append(opts, extra...)
	return Parse(string(b), opts...)
}

// plantStringSliceSentinels rebuilds every []string reachable from n (type
// aliases, enum symbols, field aliases) as a slice with one sentinel element
// past its length over a fresh backing array. It appends a checker per slice
// that verifies the sentinel after the build. A build that appends into one of
// these slices in place, instead of into its own copy, overwrites the
// sentinel.
func plantStringSliceSentinels(n *SchemaNode, visited map[*SchemaNode]bool, checks *[]func() error) {
	if n == nil || visited[n] {
		return
	}
	visited[n] = true
	n.Aliases = plantOneStringSentinel(n.Aliases, "SchemaNode.Aliases", checks)
	n.Symbols = plantOneStringSentinel(n.Symbols, "SchemaNode.Symbols", checks)
	plantStringSliceSentinels(n.Items, visited, checks)
	plantStringSliceSentinels(n.Values, visited, checks)
	for i := range n.Branches {
		plantStringSliceSentinels(&n.Branches[i], visited, checks)
	}
	for i := range n.Fields {
		n.Fields[i].Aliases = plantOneStringSentinel(n.Fields[i].Aliases, "SchemaField.Aliases", checks)
		plantStringSliceSentinels(&n.Fields[i].Type, visited, checks)
	}
}

func plantOneStringSentinel(ss []string, what string, checks *[]func() error) []string {
	if ss == nil {
		return nil
	}
	const sentinel = "caller-owned-past-len"
	backing := make([]string, len(ss)+1)
	copy(backing, ss)
	backing[len(ss)] = sentinel
	*checks = append(*checks, func() error {
		if got := backing[len(backing)-1]; got != sentinel {
			return fmt.Errorf("build wrote past len into a caller-owned %s backing array: %q", what, got)
		}
		return nil
	})
	return backing[: len(ss) : len(ss)+1]
}

// snapshotSchemaNode deep-copies a SchemaNode tree, including the dynamic
// containers reachable through Props and Default values, so a post-build
// reflect.DeepEqual against the original detects any write the build made into
// caller-owned storage. visited maps original Items/Values pointers to their
// copies, so pointer-built cycles copy with their topology intact.
func snapshotSchemaNode(n *SchemaNode, visited map[*SchemaNode]*SchemaNode) *SchemaNode {
	if n == nil {
		return nil
	}
	if c, ok := visited[n]; ok {
		return c
	}
	c := &SchemaNode{}
	visited[n] = c
	*c = *n
	c.Aliases = append([]string(nil), n.Aliases...)
	c.Symbols = append([]string(nil), n.Symbols...)
	c.Items = snapshotSchemaNode(n.Items, visited)
	c.Values = snapshotSchemaNode(n.Values, visited)
	if n.Props != nil {
		c.Props = snapshotAnyValue(n.Props).(map[string]any)
	}
	if n.Branches != nil {
		c.Branches = make([]SchemaNode, len(n.Branches))
		for i := range n.Branches {
			c.Branches[i] = *snapshotSchemaNode(&n.Branches[i], visited)
		}
	}
	if n.Fields != nil {
		c.Fields = make([]SchemaField, len(n.Fields))
		for i, f := range n.Fields {
			cf := f
			cf.Aliases = append([]string(nil), f.Aliases...)
			cf.Type = *snapshotSchemaNode(&f.Type, visited)
			cf.Default = snapshotAnyValue(f.Default)
			if f.Props != nil {
				cf.Props = snapshotAnyValue(f.Props).(map[string]any)
			}
			c.Fields[i] = cf
		}
	}
	return c
}

// snapshotAnyValue deep-copies the JSON-shaped dynamic containers a Props or
// Default value can hold. Scalars are immutable and copy by value. The
// snapshot must reproduce the value exactly for the post-build DeepEqual, so
// every arm preserves nil-ness: nil in, nil out; empty in, empty out. A
// snapshot that normalized nil would report a phantom mutation.
func snapshotAnyValue(v any) any {
	switch v := v.(type) {
	case map[string]any:
		if v == nil {
			return v
		}
		out := make(map[string]any, len(v))
		for k, val := range v {
			out[k] = snapshotAnyValue(val)
		}
		return out
	case []any:
		if v == nil {
			return v
		}
		out := make([]any, len(v))
		for i, e := range v {
			out[i] = snapshotAnyValue(e)
		}
		return out
	case []map[string]any:
		if v == nil {
			return v
		}
		out := make([]map[string]any, len(v))
		for i, m := range v {
			out[i] = snapshotAnyValue(m).(map[string]any)
		}
		return out
	case []string:
		if v == nil {
			return v
		}
		out := make([]string, len(v))
		copy(out, v)
		return out
	case []byte:
		if v == nil {
			return v
		}
		out := make([]byte, len(v))
		copy(out, v)
		return out
	}
	return v
}

// buildScopeCustomNode returns the custom schema for one (spelling, kind,
// shape) combination plus the fullnames it declares. The spelling axis also
// varies the construction route. Split and null-namespace schemas arrive via
// Parse(...).Root(), the metadata-derived path; the dotted spelling is a
// hand-built SchemaNode, the literal-construction path.
func buildScopeCustomNode(t *testing.T, spelling, kind, shape string) (*SchemaNode, []string) {
	t.Helper()
	if kind != "record" && shape != "flat" {
		t.Fatalf("shape %q applies to records only", shape)
	}
	// The declared name per spelling: base short name with namespace "a" for
	// split/dotted, bare for null-namespace. Recursive cells use a distinct short
	// name.
	short := "X"
	if shape == "recursive" {
		short = "N"
	}
	if spelling == "dotted" {
		n := &SchemaNode{Type: kind, Name: "a." + short}
		switch kind {
		case "enum":
			n.Symbols = []string{"A", "B"}
		case "fixed":
			n.Size = 4
		case "record":
			switch shape {
			case "flat":
				n.Fields = []SchemaField{{Name: "n", Type: SchemaNode{Type: "int"}}}
			case "recursive":
				n.Fields = []SchemaField{{Name: "next", Type: SchemaNode{
					Type: "union", Branches: []SchemaNode{{Type: "null"}, {Type: "a." + short}},
				}}}
			case "nestedforeign":
				n.Fields = []SchemaField{{Name: "inner", Type: SchemaNode{
					Type: "record", Name: "q.Inner",
					Fields: []SchemaField{{Name: "m", Type: SchemaNode{Type: "int"}}},
				}}}
			}
		}
		full := []string{"a." + short}
		if shape == "nestedforeign" {
			full = append(full, "q.Inner")
		}
		return n, full
	}

	nsAttr := `,"namespace":"a"`
	fullPrefix := "a."
	if spelling == "nullns" {
		nsAttr = ""
		fullPrefix = ""
	}
	var body string
	switch kind {
	case "enum":
		body = fmt.Sprintf(`{"type":"enum","name":"%s"%s,"symbols":["A","B"]}`, short, nsAttr)
	case "fixed":
		body = fmt.Sprintf(`{"type":"fixed","name":"%s"%s,"size":4}`, short, nsAttr)
	case "record":
		switch shape {
		case "flat":
			body = fmt.Sprintf(`{"type":"record","name":"%s"%s,"fields":[{"name":"n","type":"int"}]}`, short, nsAttr)
		case "recursive":
			body = fmt.Sprintf(`{"type":"record","name":"%s"%s,"fields":[{"name":"next","type":["null","%s"]}]}`, short, nsAttr, short)
		case "nestedforeign":
			body = fmt.Sprintf(`{"type":"record","name":"%s"%s,"fields":[{"name":"inner","type":{"type":"record","name":"Inner","namespace":"q","fields":[{"name":"m","type":"int"}]}}]}`, short, nsAttr)
		}
	}
	s, err := Parse(body)
	if err != nil {
		t.Fatalf("parse custom schema %s: %v", body, err)
	}
	root := s.Root()
	full := []string{fullPrefix + short}
	if shape == "nestedforeign" {
		full = append(full, "q.Inner")
	}
	return root, full
}

// collectScopeNames walks the metadata tree with the parser's scope rules,
// gathering every named definition's resolved fullname into defs and every
// name-reference spelling with its enclosing namespace into refs. Root()
// resolves a definition's Namespace field, so a definition's fullname reads
// directly off the node. A reference surfaces as a bare node whose Type holds
// the spelling as written, whose meaning depends on the enclosing scope.
func collectScopeNames(n SchemaNode, enclosingNS string, defs map[string]bool, refs *[][2]string) {
	switch n.Type {
	case "record", "error", "enum", "fixed":
		full := n.Name
		if n.Namespace != "" && !strings.Contains(n.Name, ".") {
			full = n.Namespace + "." + n.Name
		}
		defs[full] = true
		childNS := ""
		if i := strings.LastIndex(full, "."); i >= 0 {
			childNS = full[:i]
		}
		for i := range n.Fields {
			collectScopeNames(n.Fields[i].Type, childNS, defs, refs)
		}
	case "array":
		if n.Items != nil {
			collectScopeNames(*n.Items, enclosingNS, defs, refs)
		}
	case "map":
		if n.Values != nil {
			collectScopeNames(*n.Values, enclosingNS, defs, refs)
		}
	case "union":
		for i := range n.Branches {
			collectScopeNames(n.Branches[i], enclosingNS, defs, refs)
		}
	case "null", "boolean", "int", "long", "float", "double", "string", "bytes":
	default:
		*refs = append(*refs, [2]string{n.Type, enclosingNS})
	}
}

// assertScopeFullnames asserts the schema's definition fullname set equals want
// exactly, since a namespace capture or a duplicated definition both change
// the set. It also asserts every name reference binds to one of those
// definitions under the parser's rules: enclosing-namespace-qualified first,
// then the null-namespace fallback for a bare spelling.
func assertScopeFullnames(t *testing.T, s *Schema, want []string) {
	t.Helper()
	defs := make(map[string]bool)
	var refs [][2]string
	root := s.Root()
	collectScopeNames(*root, "", defs, &refs)
	wantSet := make(map[string]bool, len(want))
	for _, w := range want {
		wantSet[w] = true
	}
	for w := range wantSet {
		if !defs[w] {
			t.Errorf("fullname %q missing from output definitions (got %v)", w, defs)
		}
	}
	for d := range defs {
		if !wantSet[d] {
			t.Errorf("unexpected definition %q in output (want %v)", d, want)
		}
	}
	for _, r := range refs {
		spelling, scope := r[0], r[1]
		switch {
		case strings.Contains(spelling, "."):
			if !defs[spelling] {
				t.Errorf("dotted reference %q does not bind any definition (%v)", spelling, defs)
			}
		case scope != "" && defs[scope+"."+spelling]:
			// binds in the enclosing namespace
		case defs[spelling]:
			// null-namespace fallback
		default:
			t.Errorf("bare reference %q in scope %q does not bind any definition (%v)", spelling, scope, defs)
		}
	}
}

// scopeOpt is one build scope: WithNamespace's value, and WithName's, whose
// dotted name's namespace the record's fields inherit. The record is "Top"
// without WithName.
type scopeOpt struct{ label, ns, name string }

func scopeAxis() []scopeOpt {
	return []scopeOpt{
		{`ns=""`, "", ""},
		{`ns="b"`, "b", ""},
		{"WithName a.Top", "", "a.Top"},
	}
}

func (s scopeOpt) opts() []SchemaOpt {
	var opts []SchemaOpt
	if s.name != "" {
		opts = append(opts, WithName(s.name))
	}
	if s.ns != "" {
		opts = append(opts, WithNamespace(s.ns))
	}
	return opts
}

// top returns the record's fullname.
func (s scopeOpt) top() string {
	name := s.name
	if name == "" {
		name = "Top"
	}
	if strings.Contains(name, ".") || s.ns == "" {
		return name
	}
	return s.ns + "." + name
}

// custom returns the fullname that a CustomType's type full takes: a
// null-namespace type keeps the null namespace under WithNamespace, and under
// a dotted WithName alone it inherits the name's.
func (s scopeOpt) custom(full string) string {
	if s.ns != "" {
		return full
	}
	return avroFullName(s.inner(), full)
}

// inner returns the namespace the types we infer for the fields take.
func (s scopeOpt) inner() string {
	if i := strings.LastIndex(s.name, "."); i >= 0 && s.ns == "" {
		return s.name[:i]
	}
	return s.ns
}

func scopeCellFields(occurrences int, goType reflect.Type) []reflect.StructField {
	fields := []reflect.StructField{{Name: "F1", Type: goType}}
	if occurrences == 2 {
		fields = append(fields, reflect.StructField{Name: "F2", Type: goType})
	}
	return fields
}

func TestMatrix_SchemaForCustomSchemaScope(t *testing.T) {
	primary := reflect.TypeFor[scopeMatrixPrimary]()
	partner := reflect.TypeFor[scopeMatrixPartner]()

	kindShapes := []struct{ kind, shape string }{
		{"record", "flat"},
		{"record", "recursive"},
		{"record", "nestedforeign"},
		{"enum", "flat"},
		{"fixed", "flat"},
	}

	for _, spelling := range []string{"split", "dotted", "nullns"} {
		for _, ks := range kindShapes {
			for _, occurrences := range []int{1, 2} {
				for _, sc := range scopeAxis() {
					name := fmt.Sprintf("%s/%s_%s/occ%d/%s", spelling, ks.kind, ks.shape, occurrences, sc.label)
					t.Run(name, func(t *testing.T) {
						node, fullnames := buildScopeCustomNode(t, spelling, ks.kind, ks.shape)
						ct := CustomType{GoType: primary, Schema: node}
						s, err := schemaForScopeCell(t, scopeCellFields(occurrences, primary), sc.ns, []CustomType{ct}, sc.opts()...)

						if err != nil {
							t.Fatalf("cell errored: %v", err)
						}
						if _, err := Parse(s.String()); err != nil {
							t.Fatalf("output does not re-parse: %v", err)
						}
						want := []string{sc.top()}
						for _, full := range fullnames {
							want = append(want, sc.custom(full))
						}
						assertScopeFullnames(t, s, want)
					})
				}
			}
		}
	}

	// Coexistence cells. Distinct fullnames sharing a short name must coexist,
	// and identical definitions supplied by two different customs must dedup to
	// one definition plus a reference.
	for _, ns := range []string{"", "b"} {
		nsName := fmt.Sprintf("ns=%q", ns)
		top := "Top"
		if ns != "" {
			top = ns + ".Top"
		}
		t.Run("coexist/aX_nullX/"+nsName, func(t *testing.T) {
			aNode, _ := buildScopeCustomNode(t, "split", "record", "flat")
			nullNode, _ := buildScopeCustomNode(t, "nullns", "record", "flat")
			fields := []reflect.StructField{
				{Name: "F1", Type: primary},
				{Name: "F2", Type: partner},
			}
			customs := []CustomType{
				{GoType: primary, Schema: aNode},
				{GoType: partner, Schema: nullNode},
			}
			s, err := schemaForScopeCell(t, fields, ns, customs)
			if err != nil {
				t.Fatalf("a.X + null-namespace X must coexist: %v", err)
			}
			assertScopeFullnames(t, s, []string{top, "a.X", "X"})
		})
		t.Run("coexist/aX_bX/"+nsName, func(t *testing.T) {
			aNode, _ := buildScopeCustomNode(t, "split", "record", "flat")
			bSchema, err := Parse(`{"type":"record","name":"X","namespace":"b","fields":[{"name":"n","type":"int"}]}`)
			if err != nil {
				t.Fatal(err)
			}
			bRoot := bSchema.Root()
			fields := []reflect.StructField{
				{Name: "F1", Type: primary},
				{Name: "F2", Type: partner},
			}
			customs := []CustomType{
				{GoType: primary, Schema: aNode},
				{GoType: partner, Schema: bRoot},
			}
			s, err := schemaForScopeCell(t, fields, ns, customs)
			if err != nil {
				t.Fatalf("a.X + b.X must coexist: %v", err)
			}
			assertScopeFullnames(t, s, []string{top, "a.X", "b.X"})
		})
		t.Run("coexist/identical_dedup/"+nsName, func(t *testing.T) {
			n1, _ := buildScopeCustomNode(t, "split", "record", "flat")
			n2, _ := buildScopeCustomNode(t, "dotted", "record", "flat")
			// Two distinct customs carry the same definition of a.X, one
			// split-derived and one dotted hand-built. So the dedup must treat the
			// spellings as one name and emit one definition plus a reference,
			// exercising the scope-normalized equality.
			fields := []reflect.StructField{
				{Name: "F1", Type: primary},
				{Name: "F2", Type: partner},
			}
			customs := []CustomType{
				{GoType: primary, Schema: n1},
				{GoType: partner, Schema: n2},
			}
			s, err := schemaForScopeCell(t, fields, ns, customs)
			if err != nil {
				t.Fatalf("identical a.X definitions from two customs must dedup: %v", err)
			}
			assertScopeFullnames(t, s, []string{top, "a.X"})
			// Exactly one inline definition: the second occurrence is a reference,
			// so the schema text contains a single "fields" body for a.X.
			if n := strings.Count(s.String(), `"name":"n"`); n != 1 {
				t.Errorf("want exactly one inline a.X definition, found %d bodies in %s", n, s.String())
			}
		})
	}

	// Wrong-bind decoy: a null-namespace custom X used before and after a
	// Go-inferred record that owns fullname b.X. The second X inside scope b
	// is written ".X", since a bare "X" would bind the different type b.X.
	t.Run("corner/wrongbind_decoy", func(t *testing.T) {
		nullNode, _ := buildScopeCustomNode(t, "nullns", "record", "flat")
		type X struct{ M int32 }
		fields := []reflect.StructField{
			{Name: "F1", Type: primary},
			{Name: "F2", Type: reflect.TypeFor[X]()},
			{Name: "F3", Type: primary},
		}
		customs := []CustomType{{GoType: primary, Schema: nullNode}}
		s, err := schemaForScopeCell(t, fields, "b", customs)
		if err != nil {
			t.Fatal(err)
		}
		if f := s.node.fields; f[1].node.fullname() != "b.X" || f[2].node != f[0].node {
			t.Errorf("F2 is %s and F3 is %s, want b.X and the X of F1: %s", f[1].node.fullname(), f[2].node.fullname(), s)
		}
	})

	// A custom R whose x binds b.N on its own, beside a custom with the
	// null-namespace enum N before it: x keeps b.N. A custom T whose x binds
	// its own null-namespace N, beside a custom with b.N before it: a bare
	// "N" would bind b.N, so we write ".N". x is the name alone, or an object
	// with a doc beside the name.
	t.Run("corner/shadowed_reference", func(t *testing.T) {
		fields := []reflect.StructField{{Name: "F1", Type: primary}, {Name: "F2", Type: partner}}
		for _, refN := range []SchemaNode{{Type: "N"}, {Type: "N", Doc: "usage"}} {
			r := &SchemaNode{Type: "record", Name: "R", Namespace: "b", Fields: []SchemaField{
				{Name: "x", Type: refN}, {Name: "n", Type: SchemaNode{Type: "fixed", Name: "N", Namespace: "b", Size: 1}}}}
			rs, err := r.Schema()
			if err != nil {
				t.Fatal(err)
			}
			// Schema writes x as written.
			if x := rs.Root().Fields[0].Type.Type; x != "N" {
				t.Errorf("Schema wrote x as %q, want N", x)
			}
			for _, r := range []*SchemaNode{r, rs.Root()} {
				s, err := schemaForScopeCell(t, fields, "", []CustomType{
					{GoType: primary, Schema: &SchemaNode{Type: "enum", Name: "N", Symbols: []string{"A"}}},
					{GoType: partner, Schema: r}})
				if err != nil {
					t.Fatal(err)
				}
				if x := s.node.fields[1].node.fields[0].node; x.fullname() != "b.N" {
					t.Errorf("x binds %s %q, want the fixed b.N: %s", x.kind, x.fullname(), s)
				}
			}
			tr := &SchemaNode{Type: "record", Name: "T", Namespace: "b", Fields: []SchemaField{
				{Name: "e", Type: SchemaNode{Type: "enum", Name: "N", Symbols: []string{"A"}}}, {Name: "x", Type: refN}}}
			s, err := schemaForScopeCell(t, fields, "", []CustomType{
				{GoType: primary, Schema: &SchemaNode{Type: "record", Name: "R", Namespace: "b", Fields: []SchemaField{{Name: "n", Type: SchemaNode{Type: "fixed", Name: "N", Namespace: "b", Size: 1}}}}},
				{GoType: partner, Schema: tr}})
			if err != nil {
				t.Errorf("x with doc %q: %v", refN.Doc, err)
			} else if x := s.node.fields[1].node.fields[1].node; x.kind != "enum" {
				t.Errorf("x with doc %q binds the %s %s, want the enum N: %s", refN.Doc, x.kind, x.fullname(), s)
			}
			// The same with T first, so no N is defined yet at x.
			s, err = schemaForScopeCell(t, fields, "", []CustomType{
				{GoType: primary, Schema: &SchemaNode{Type: "record", Name: "T", Namespace: "b", Fields: []SchemaField{
					{Name: "x", Type: refN}, {Name: "e", Type: SchemaNode{Type: "enum", Name: "N", Symbols: []string{"A"}}}}}},
				{GoType: partner, Schema: &SchemaNode{Type: "record", Name: "R", Namespace: "b", Fields: []SchemaField{{Name: "n", Type: SchemaNode{Type: "fixed", Name: "N", Namespace: "b", Size: 1}}}}}})
			if err != nil {
				t.Errorf("T first, x with doc %q: %v", refN.Doc, err)
			} else if x := s.node.fields[0].node.fields[0].node; x.kind != "enum" {
				t.Errorf("T first, x with doc %q binds the %s %s, want the enum N: %s", refN.Doc, x.kind, x.fullname(), s)
			}
		}

		// x binds b.N beside a null-namespace N at a stray key, which defines
		// nothing, and y binds a.N beside b.a.N, since a dotted name is a
		// fullname.
		for _, c := range []struct {
			name, ref, want string
			beside          SchemaNode
		}{
			{"stray", "N", "b.N", SchemaNode{Type: "int", Fields: []SchemaField{{Name: "y", Type: SchemaNode{Type: "fixed", Name: "N", Size: 2}}}}},
			{"dotted", "a.N", "a.N", SchemaNode{Type: "record", Name: "Y", Fields: []SchemaField{
				{Name: "a", Type: SchemaNode{Type: "fixed", Name: "N", Namespace: "a", Size: 2}},
				{Name: "ba", Type: SchemaNode{Type: "fixed", Name: "N", Namespace: "b.a", Size: 3}}}}},
		} {
			s, err := schemaForScopeCell(t, fields, "", []CustomType{
				{GoType: primary, Schema: &SchemaNode{Type: "record", Name: "R", Namespace: "b", Fields: []SchemaField{{Name: "n", Type: SchemaNode{Type: "fixed", Name: "N", Namespace: "b", Size: 1}}}}},
				{GoType: partner, Schema: &SchemaNode{Type: "record", Name: "S", Namespace: "b", Fields: []SchemaField{{Name: "x", Type: SchemaNode{Type: c.ref}}, {Name: "s", Type: c.beside}}}}})
			if err != nil {
				t.Errorf("%s: %v", c.name, err)
			} else if x := s.node.fields[1].node.fields[0].node; x.fullname() != c.want {
				t.Errorf("%s: x binds %s %q, want %s: %s", c.name, x.kind, x.fullname(), c.want, s)
			}
		}

		// The primitive bytes before the one reference to a.bytes, whose
		// definition only the second copy of X holds, stays bytes: we write
		// a.bytes at that reference.
		x := func(f SchemaNode) SchemaNode {
			return SchemaNode{Type: "record", Name: "X", Namespace: "a", Fields: []SchemaField{{Name: "f", Type: f}}}
		}
		s, err := schemaForScopeCell(t, fields, "", []CustomType{
			{GoType: primary, Schema: &SchemaNode{Type: "record", Name: "P", Namespace: "a", Fields: []SchemaField{
				{Name: "v", Type: SchemaNode{Type: "bytes"}}, {Name: "x", Type: x(SchemaNode{Type: "a.bytes"})}}}},
			{GoType: partner, Schema: &SchemaNode{Type: "record", Name: "Q", Namespace: "a", Fields: []SchemaField{
				{Name: "x", Type: x(SchemaNode{Type: "fixed", Name: "bytes", Namespace: "a", Size: 2})}}}}})
		if err != nil {
			t.Errorf("bytes before a.bytes: %v", err)
		} else if v := s.node.fields[0].node.fields[0].node; v.kind != "bytes" {
			t.Errorf("v became %s %q, want bytes: %s", v.kind, v.fullname(), s)
		}
	})

	// A Go byte array or an avro.Duration on two fields under a namespace,
	// beside a custom that defines a null-namespace fixed of the same short
	// name: the second field references the fixed that the first field
	// defined, and a type-alias on both fields reaches that fixed. A Go type
	// named after a primitive is the same, beside a custom of another name,
	// since a null-namespace fixed cannot take a primitive's name. So is a type
	// under a dotted WithName alone, where the custom's fixed inherits the same
	// namespace. The first field is the record's own, or a field of a record
	// defined before the second.
	t.Run("corner/repeated_fixed", func(t *testing.T) {
		type Hash [4]byte
		type bytes [4]byte
		type holdHash struct{ H Hash }
		type holdUUID struct {
			H [16]byte `avro:"h,uuid"`
		}
		type holdBytes struct{ H bytes }
		type holdDuration struct{ H Duration }
		scopes := []scopeOpt{
			{`ns="b"`, "b", ""},
			{"WithName a.Top", "", "a.Top"},
			{`WithName a.Top ns="c"`, "c", "a.Top"},
		}
		for _, c := range []struct {
			short, custom string
			typ, holder   reflect.Type
			tag           string
		}{
			{"Hash", "Hash", reflect.TypeFor[Hash](), reflect.TypeFor[holdHash](), ""},
			{"uuid", "uuid", reflect.TypeFor[[16]byte](), reflect.TypeFor[holdUUID](), ",uuid"},
			{"bytes", "Other", reflect.TypeFor[bytes](), reflect.TypeFor[holdBytes](), ""},
			{"duration", "duration", avroDurationType, reflect.TypeFor[holdDuration](), ""},
		} {
			for _, sc := range scopes {
				for _, order := range []string{"flat", "nested", "flat,type-alias=Old"} {
					_, alias, _ := strings.Cut(order, "flat")
					first := reflect.StructField{Name: "A", Type: c.typ, Tag: reflect.StructTag(`avro:"a` + c.tag + alias + `"`)}
					custom := c.custom
					if sc.ns == "" {
						custom = "Other"
					}
					// A fixed takes the namespace of the record around it,
					// and a repeat references it, where an avro.Duration
					// defines the type again.
					nsA, nsB := namespaceOf(sc.top()), namespaceOf(sc.top())
					if order == "nested" {
						nsA = sc.inner()
						if c.typ != avroDurationType {
							nsB = nsA
						}
					}
					want := []string{sc.top(), nsA + "." + c.short, sc.custom(custom)}
					if nsB != nsA {
						want = append(want, nsB+"."+c.short)
					}
					if order == "nested" {
						first = reflect.StructField{Name: "I", Type: c.holder}
						want = append(want, sc.inner()+"."+c.holder.Name())
					}
					fields := []reflect.StructField{
						first,
						{Name: "B", Type: c.typ, Tag: reflect.StructTag(`avro:"b` + c.tag + alias + `"`)},
						{Name: "C", Type: primary},
					}
					s, err := schemaForScopeCell(t, fields, sc.ns, []CustomType{
						{GoType: primary, Schema: &SchemaNode{Type: "fixed", Name: custom, Size: 8}}}, sc.opts()...)
					if err != nil {
						t.Errorf("%s %s %s: %v", c.short, sc.label, order, err)
						continue
					}
					assertScopeFullnames(t, s, want)
					if b := s.node.fields[1].node; b.fullname() != nsB+"."+c.short || b.kind != "fixed" {
						t.Errorf("%s: b binds %s %q, want the fixed %s.%s: %s", sc.label, b.kind, b.fullname(), nsB, c.short, s)
					}
					if got := findNodeAliases(*s.Root(), c.short); alias != "" && !reflect.DeepEqual(got, []string{"Old"}) {
						t.Errorf("%s %s: alias not applied: %#v", c.short, sc.label, got)
					}
				}
			}
		}
	})

	// A reserved key whose value is the wrong JSON type is an error, on one
	// field and on two, in each scope.
	t.Run("corner/badly_typed_key", func(t *testing.T) {
		for _, c := range []struct{ key, want string }{
			{"namespace", `"namespace" must be a JSON string`},
			{"aliases", `"aliases" must be a JSON array`},
			{"default", "enum default 5 is not a string"},
			{"order", `"order" must be a JSON string`},
		} {
			for _, sc := range scopeAxis() {
				for _, occurrences := range []int{1, 2} {
					node := &SchemaNode{Type: "enum", Name: "E", Symbols: []string{"A"}, Props: map[string]any{c.key: 5}}
					if c.key != "namespace" {
						node.Namespace = "q" // so that two fields can share it
					}
					if c.key == "order" {
						node = &SchemaNode{Type: "record", Name: "E", Namespace: "q", Fields: []SchemaField{{Name: "f", Type: SchemaNode{Type: "int"}, Props: node.Props}}}
					}
					s, err := schemaForScopeCell(t, scopeCellFields(occurrences, primary), sc.ns, []CustomType{{GoType: primary, Schema: node}}, sc.opts()...)
					if err == nil || !strings.Contains(err.Error(), c.want) {
						t.Errorf("%s on %d fields, %s: got %v, %v, want %q", c.key, occurrences, sc.label, s, err, c.want)
					}
				}
			}
		}
	})

	// Spelling equivalence. The spec makes the split and dotted spellings one
	// name, so for every (kind, shape, occurrences, scope) the two spellings'
	// outputs must agree byte-for-byte on Canonical().
	for _, ks := range kindShapes {
		for _, occurrences := range []int{1, 2} {
			for _, ns := range []string{"", "b"} {
				name := fmt.Sprintf("equiv/%s_%s/occ%d/ns=%q", ks.kind, ks.shape, occurrences, ns)
				t.Run(name, func(t *testing.T) {
					splitNode, _ := buildScopeCustomNode(t, "split", ks.kind, ks.shape)
					dottedNode, _ := buildScopeCustomNode(t, "dotted", ks.kind, ks.shape)
					sSplit, err := schemaForScopeCell(t, scopeCellFields(occurrences, primary), ns, []CustomType{{GoType: primary, Schema: splitNode}})
					if err != nil {
						t.Fatalf("split: %v", err)
					}
					sDotted, err := schemaForScopeCell(t, scopeCellFields(occurrences, primary), ns, []CustomType{{GoType: primary, Schema: dottedNode}})
					if err != nil {
						t.Fatalf("dotted: %v", err)
					}
					if string(sSplit.Canonical()) != string(sDotted.Canonical()) {
						t.Errorf("split and dotted spellings disagree:\n split: %s\ndotted: %s", sSplit.Canonical(), sDotted.Canonical())
					}
				})
			}
		}
	}

	// Props-carried container routes. A Props value shaped like (or containing)
	// a named definition is reachable by the composition walkers through the
	// items/values keys and union slices, and the metadata render hands it over
	// by reference when it needs no JSON fixup. Every route x scope must leave
	// the caller's storage untouched, which the cell helper's snapshot asserts,
	// and the direct map check below re-asserts it on the user's own map object,
	// independent of the snapshot machinery.
	for _, route := range []string{"items", "values", "unionslice"} {
		for _, ns := range []string{"", "b"} {
			t.Run(fmt.Sprintf("propscarried/%s/ns=%q", route, ns), func(t *testing.T) {
				userOwned := map[string]any{"type": "fixed", "name": "G", "size": 1}
				want := map[string]any{"type": "fixed", "name": "G", "size": 1}
				var carried any = userOwned
				if route == "unionslice" {
					carried = []any{userOwned}
				}
				key := route
				if route == "unionslice" {
					key = "items"
				}
				node := &SchemaNode{Type: "string", Props: map[string]any{key: carried}}
				_, err := schemaForScopeCell(t, scopeCellFields(1, primary), ns, []CustomType{{GoType: primary, Schema: node}})
				if err != nil {
					t.Fatalf("cell errored: %v", err)
				}
				if !reflect.DeepEqual(userOwned, want) {
					t.Errorf("caller-owned Props map changed: %v, want %v", userOwned, want)
				}
			})
		}
	}
}

// The executed fastavro arm for this matrix lives in
// matrix_schemafor_scope_differential_test.go (package avro_test, where the
// oracle harness lives). It drives representative cells through the public
// SchemaFor entry point.

// ---------- null_spelling_schemafor_test.go ----------

// Avro spells the null type two ways, the bare primitive "null" and the wrapped
// object {"type":"null"}, and they denote the same type: same branch, same
// wire bytes, same canonical form. Props and a logicalType on a wrapped null
// are inert, Avro defining no null logical type, so a carrier-bearing wrapped
// null is still a null branch.
//
// We decide "is this union branch null?" on a pre-parse tree of `any`, a
// representation distinct from the parsed aschema and the compiled node, at
// two points: the pointer collapse and the null-first default fill. Both must
// see both spellings, because the tree they decide on is handed straight to
// the parser that treats the two as one type. The renderer emits a wrapped
// null bare when it carries nothing, so only a carrier-bearing one survives
// the render as an object.

// nullSpellUnions returns the union spellings that must behave identically,
// keyed by a subtest-safe name. "bare" is the control: it exercised the
// pre-fix code path, so a test whose control fails is measuring the wrong
// thing.
func nullSpellUnions() []struct{ name, union string } {
	return []struct{ name, union string }{
		{"bare", `["null","string"]`},
		{"wrapped_plain", `[{"type":"null"},"string"]`},
		{"wrapped_props", `[{"type":"null","x":1},"string"]`},
		{"wrapped_logicaltype", `[{"type":"null","logicalType":"nope"},"string"]`},
	}
}

// nullSpellMarker is the Go type the spelling tests' CustomTypes match on.
type nullSpellMarker struct{ A int64 }

// nullSpellCustom builds a CustomType whose Schema is the parsed union.
func nullSpellCustom(t *testing.T, union string) CustomType {
	t.Helper()
	s, err := Parse(union)
	if err != nil {
		t.Fatalf("parse custom union %s: %v", union, err)
	}
	root := s.Root()
	return CustomType{GoType: reflect.TypeFor[nullSpellMarker](), Schema: root}
}

// TestCensus_SchemaForPointerCollapseWrappedNullBranch pins that the pointer
// arm's union collapse recognizes a null first branch in either spelling. A *T
// field whose CustomType supplies a null-first union must collapse to that
// union. Keying the collapse on the bare spelling alone emits ["null",
// [<union>]], which Avro forbids, so the build then fails on a schema whose
// bare-spelled twin builds fine.
func TestCensus_SchemaForPointerCollapseWrappedNullBranch(t *testing.T) {
	ptrTo := reflect.PointerTo(reflect.TypeFor[nullSpellMarker]())
	fields := []reflect.StructField{{Name: "F", Type: ptrTo}}

	var want string
	for _, tc := range nullSpellUnions() {
		t.Run(tc.name, func(t *testing.T) {
			s, err := schemaForScopeCell(t, fields, "", []CustomType{nullSpellCustom(t, tc.union)})
			if err != nil {
				t.Fatalf("build failed for a null-first union: %v", err)
			}
			if strings.Contains(s.String(), `[["null"`) || strings.Contains(s.String(), `,["null"`) {
				t.Fatalf("emitted a union nested directly inside a union: %s", s.String())
			}
			// Every spelling denotes one type, so the canonical forms, which strip
			// the inert carriers, must be byte-identical.
			if want == "" {
				want = string(s.Canonical())
			} else if got := string(s.Canonical()); got != want {
				t.Fatalf("canonical form differs by null spelling:\n got %s\nwant %s", got, want)
			}
		})
	}
}

// TestCensus_SchemaForNullFirstDefaultWrappedNullBranch pins that the
// null-first default fill recognizes both spellings. The assertion is on the
// *emitted* schema text, not on our decode behavior. We synthesize an implicit
// null default for a nullable union at parse, so the omission is invisible
// in-process. But the emitted text is what a caller publishes to a registry or
// hands to another implementation, and Java and fastavro do not infer the
// default. Without "default":null those readers cannot read data written
// before the field existed.
func TestCensus_SchemaForNullFirstDefaultWrappedNullBranch(t *testing.T) {
	fields := []reflect.StructField{{Name: "F", Type: reflect.TypeFor[nullSpellMarker]()}}

	for _, tc := range nullSpellUnions() {
		t.Run(tc.name, func(t *testing.T) {
			s, err := schemaForScopeCell(t, fields, "", []CustomType{nullSpellCustom(t, tc.union)})
			if err != nil {
				t.Fatalf("build: %v", err)
			}
			var doc struct {
				Fields []map[string]json.RawMessage `json:"fields"`
			}
			if err := json.Unmarshal([]byte(s.String()), &doc); err != nil {
				t.Fatalf("emitted schema does not unmarshal: %v", err)
			}
			if len(doc.Fields) != 1 {
				t.Fatalf("want 1 field, got %d: %s", len(doc.Fields), s.String())
			}
			raw, ok := doc.Fields[0]["default"]
			if !ok {
				t.Fatalf("emitted schema omits the null-first union's \"default\":null: %s", s.String())
			}
			if string(raw) != "null" {
				t.Fatalf("default is %s, want null: %s", raw, s.String())
			}
			// The metadata surface must agree with the emitted text.
			if f := s.Root().Fields[0]; !f.HasDefault || f.Default != nil {
				t.Fatalf("Root() reports HasDefault=%v Default=%#v, want true/nil", f.HasDefault, f.Default)
			}
		})
	}
}

// TestMatrix_SchemaForNullBranchSpellingParity crosses the null-spelling axis
// into the SchemaFor composition space. For every union-bearing cell,
// respelling the null branch must not change the built schema.
//
// Axes: spelling {bare, wrapped-plain, wrapped-props, wrapped-logicalType} x
// union shape {null-first 2-branch, null-first 3-branch, null-second 2-branch}
// x field shape {value, pointer} x occurrences {1, 2} x scope {default,
// WithNamespace}.
//
// The oracle is per-cell equivalence against the bare spelling, the control the
// pre-fix code already handled: identical build verdict, identical Canonical()
// (PCF strips the inert carriers, so the four spellings collapse, a
// calibration-free comparison), identical fingerprint, identical per-field
// default presence, and identical wire for a probe value. Cells whose bare
// form is itself an error must fail the same way in every spelling. The
// invariant is agreement, not success.
func TestMatrix_SchemaForNullBranchSpellingParity(t *testing.T) {
	marker := reflect.TypeFor[nullSpellMarker]()
	ptrTo := reflect.PointerTo(marker)

	// Each shape names how to spell its null branch. %s is substituted with the
	// spelling under test.
	shapes := []struct{ name, tmpl string }{
		{"nullfirst2", `[%s,"string"]`},
		{"nullfirst3", `[%s,"string","long"]`},
		{"nullsecond2", `["string",%s]`},
	}
	spellings := []struct{ name, null string }{
		{"bare", `"null"`},
		{"wrapped_plain", `{"type":"null"}`},
		{"wrapped_props", `{"type":"null","x":1}`},
		{"wrapped_logicaltype", `{"type":"null","logicalType":"nope"}`},
	}

	type outcome struct {
		errored     bool
		canonical   string
		fingerprint string
		defaults    string
		emitted     string
	}

	cells := 0
	for _, shape := range shapes {
		for _, fieldShape := range []string{"value", "pointer"} {
			for _, occurrences := range []int{1, 2} {
				for _, ns := range []string{"", "b"} {
					goType := marker
					if fieldShape == "pointer" {
						goType = ptrTo
					}
					var control outcome
					for i, sp := range spellings {
						name := fmt.Sprintf("%s/%s/occ%d/ns=%q/%s", shape.name, fieldShape, occurrences, ns, sp.name)
						t.Run(name, func(t *testing.T) {
							cells++
							union := fmt.Sprintf(shape.tmpl, sp.null)
							s, err := schemaForScopeCell(t, scopeCellFields(occurrences, goType), ns, []CustomType{nullSpellCustom(t, union)})
							got := outcome{errored: err != nil}
							if err == nil {
								got.canonical = string(s.Canonical())
								got.fingerprint = fmt.Sprintf("%x", s.Fingerprint(NewRabin()))
								got.defaults = nullSpellDefaults(t, s)
								got.emitted = s.String()
								if _, perr := Parse(got.emitted); perr != nil {
									t.Fatalf("emitted schema does not re-parse: %v\n%s", perr, got.emitted)
								}
							}
							if i == 0 {
								control = got
								return
							}
							if got.errored != control.errored {
								t.Fatalf("build verdict differs from the bare control: errored=%v (control %v); emitted %s",
									got.errored, control.errored, got.emitted)
							}
							if got.errored {
								return // both spellings reject: agreement is the invariant
							}
							if got.canonical != control.canonical {
								t.Fatalf("canonical differs from the bare control:\n got %s\nwant %s", got.canonical, control.canonical)
							}
							if got.fingerprint != control.fingerprint {
								t.Fatalf("fingerprint differs from the bare control: got %s want %s", got.fingerprint, control.fingerprint)
							}
							if got.defaults != control.defaults {
								t.Fatalf("field defaults differ from the bare control:\n got %s\nwant %s\nemitted %s",
									got.defaults, control.defaults, got.emitted)
							}
						})
					}
				}
			}
		}
	}
	t.Logf("cells=%d", cells)
}

// nullSpellDefaults renders each field's default presence and value from the
// *emitted* text, so the comparison sees exactly what a caller publishes.
func nullSpellDefaults(t *testing.T, s *Schema) string {
	t.Helper()
	var doc struct {
		Fields []map[string]json.RawMessage `json:"fields"`
	}
	if err := json.Unmarshal([]byte(s.String()), &doc); err != nil {
		t.Fatalf("emitted schema does not unmarshal: %v", err)
	}
	var b strings.Builder
	for i, f := range doc.Fields {
		if i > 0 {
			b.WriteByte(';')
		}
		if raw, ok := f["default"]; ok {
			fmt.Fprintf(&b, "default=%s", raw)
		} else {
			b.WriteString("absent")
		}
	}
	return b.String()
}

// ---------- embed_placement_test.go ----------

// Embedded-field name collisions: *where* the decision is made.
//
// Two implementations answer "which of two same-named promoted fields wins, and
// when is the collision ambiguous?": collectFields, for SchemaFor, and
// typeFieldMapping, the shared field map for encode and decode. They agree on
// the rule. What we guard here is that they agree on where the rule runs.
//
// The rule ranges over the whole collected field set: shallowest depth wins,
// and only a tie at the winning depth is ambiguous. A resolution step written
// as the trailing block of the recursive collector runs once per level instead
// of once per type, on a partial set. A collision one level below the root is
// then decided before the level that resolves it has been read, and any index
// it resolves is in the root's coordinate space while its receiver is the
// nested type. No verdict-comparison net can see that: at the root both
// placements agree. The discriminating observation is the same construct at
// several nesting depths, which is the axis this matrix drives.
//
// The oracle is Go itself. reflect.Type.FieldByName implements the language's
// promotion rule and reports an ambiguous promoted name by returning false. It
// is placement-blind by construction, so it decides every untagged cell
// without reference to anything we do.

// ---------- the shapes ----------
//
// epLeaf's V is reachable through two sibling embed paths, which is what makes
// epCollide's V a genuine same-depth ambiguity. Everything below places that
// one construct at a different distance from the root.

type epLeaf struct{ V int }

type epWrapA struct{ epLeaf }
type epWrapB struct{ epLeaf }

// epCollide: V promoted from two paths at equal depth, so ambiguous.
type epCollide struct {
	epWrapA
	epWrapB
}

type epCollideD1 struct{ epCollide }
type epCollideD2 struct{ epCollideD1 }
type epCollideD3 struct{ epCollideD2 }

// epResolved: the same ambiguity with a shallower V that resolves it. Go
// promotes the shallow one, and encoding/json marshals it.
type epResolved struct {
	epCollide
	V int
}

type epResolvedD1 struct{ epResolved }
type epResolvedD2 struct{ epResolvedD1 }
type epResolvedD3 struct{ epResolvedD2 }

// epRootResolves is the sharpest cell. The ambiguity is three levels down and
// the field that resolves it is at the *root*, so a decision taken at the
// collision's own level cannot possibly see it.
type epRootResolves struct {
	epCollideD2
	V int
}

// Pointer carrier: the promotion path crosses an embedded *struct.
type epWrapPA struct{ *epLeaf }
type epWrapPB struct{ *epLeaf }
type epCollideP struct {
	epWrapPA
	epWrapPB
}
type epCollidePD1 struct{ epCollideP }
type epResolvedP struct {
	epCollideP
	V int
}
type epResolvedPD1 struct{ epResolvedP }

// Tag tier: the collision exists only in Avro name space (the Go names
// differ), so Go has no opinion and our documented tiebreaker decides. Tagged
// beats untagged at equal depth. Placement must not change that either.
type epTagPlain struct{ Shared int32 }
type epTagNamed struct {
	Renamed int32 `avro:"Shared"`
}
type epTagCollide struct {
	epTagPlain
	epTagNamed
}
type epTagCollideD1 struct{ epTagCollide }
type epTagCollideD2 struct{ epTagCollideD1 }

// ---------- the matrix ----------

type epCell struct {
	name  string
	typ   reflect.Type
	depth int // how far below the root the colliding pair sits
}

// epUntagged are the cells Go's own promotion rule decides.
func epUntagged() []epCell {
	return []epCell{
		{"struct/collide/d0", reflect.TypeFor[epCollide](), 0},
		{"struct/collide/d1", reflect.TypeFor[epCollideD1](), 1},
		{"struct/collide/d2", reflect.TypeFor[epCollideD2](), 2},
		{"struct/collide/d3", reflect.TypeFor[epCollideD3](), 3},
		{"struct/resolved/d0", reflect.TypeFor[epResolved](), 0},
		{"struct/resolved/d1", reflect.TypeFor[epResolvedD1](), 1},
		{"struct/resolved/d2", reflect.TypeFor[epResolvedD2](), 2},
		{"struct/resolved/d3", reflect.TypeFor[epResolvedD3](), 3},
		{"struct/root-resolves-deep-collision", reflect.TypeFor[epRootResolves](), 3},
		{"pointer/collide/d0", reflect.TypeFor[epCollideP](), 0},
		{"pointer/collide/d1", reflect.TypeFor[epCollidePD1](), 1},
		{"pointer/resolved/d0", reflect.TypeFor[epResolvedP](), 0},
		{"pointer/resolved/d1", reflect.TypeFor[epResolvedPD1](), 1},
	}
}

// TestMatrix_EmbedCollisionVerdictIsPlacementInvariant is the class
// elimination. Every cell is the same collision at a different distance from
// the root. Go decides each one, and both of our answerers must return Go's
// verdict at every distance.
func TestMatrix_EmbedCollisionVerdictIsPlacementInvariant(t *testing.T) {
	for _, c := range epUntagged() {
		t.Run(c.name, func(t *testing.T) {
			// The oracle: Go's own promotion. false means "ambiguous selector",
			// which is a compile error for a program that writes x.V, the exact
			// condition we report as a duplicate field name.
			_, goResolves := c.typ.FieldByName("V")

			cfErr := epCollectErr(t, c.typ)
			tfmErr := epMappingErr(t, c.typ)

			if goResolves {
				if cfErr != nil {
					t.Errorf("SchemaFor's collector rejects a type Go promotes unambiguously (x.V compiles): %v", cfErr)
				}
				if tfmErr != nil {
					t.Errorf("the runtime field map rejects a type Go promotes unambiguously (x.V compiles): %v", tfmErr)
				}
			} else {
				if cfErr == nil {
					t.Errorf("SchemaFor's collector accepts a type whose V is an ambiguous selector in Go")
				}
				if tfmErr == nil {
					t.Errorf("the runtime field map accepts a type whose V is an ambiguous selector in Go")
				}
			}
			// The two answerers must not merely both be right about Go. They must
			// agree with each other, which is what makes a schema SchemaFor built
			// usable by Encode and Decode.
			if (cfErr == nil) != (tfmErr == nil) {
				t.Errorf("the two answerers disagree: collector err=%v, runtime field map err=%v", cfErr, tfmErr)
			}
		})
	}
}

// TestMatrix_EmbedCollisionErrorNamesTheCollidingFields pins the other half of
// the placement fact. We build the error by resolving field index paths, and
// an index path accumulated from the root only denotes a field when it is
// resolved against the root. Reported against any other type it names a
// different field, or steps into a non-struct and panics.
func TestMatrix_EmbedCollisionErrorNamesTheCollidingFields(t *testing.T) {
	for _, c := range epUntagged() {
		if _, ok := c.typ.FieldByName("V"); ok {
			continue // no error to inspect
		}
		t.Run(c.name, func(t *testing.T) {
			err := epCollectErr(t, c.typ)
			if err == nil {
				t.Fatalf("want a duplicate-field error")
			}
			msg := err.Error()
			// The colliding Go fields are both named V, and the type the caller
			// asked about is the one we must name.
			if !strings.Contains(msg, `"V" and "V"`) {
				t.Errorf("error names the wrong Go fields: %s", msg)
			}
			if !strings.Contains(msg, c.typ.String()) {
				t.Errorf("error blames %s, but the type asked about is %s: %s", "another type", c.typ, msg)
			}
		})
	}
}

// TestMatrix_EmbedTagTierIsPlacementInvariant covers the tier Go has no
// opinion about. The collision is in Avro name space only, so our documented
// tiebreaker decides, and it must decide the same way wherever the pair
// sits.
func TestMatrix_EmbedTagTierIsPlacementInvariant(t *testing.T) {
	cells := []epCell{
		{"tag/d0", reflect.TypeFor[epTagCollide](), 0},
		{"tag/d1", reflect.TypeFor[epTagCollideD1](), 1},
		{"tag/d2", reflect.TypeFor[epTagCollideD2](), 2},
	}
	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			fields, err := collectFields(c.typ, make(map[reflect.Type]bool))
			if err != nil {
				t.Fatalf("tagged beats untagged at equal depth, so this resolves: %v", err)
			}
			var got []string
			for _, f := range fields {
				got = append(got, f.name)
			}
			if len(got) != 1 || got[0] != "Shared" {
				t.Fatalf("want exactly one field %q; got %v", "Shared", got)
			}
			// The winner must be the *tagged* field, at every depth. The runtime
			// map selects by index path, so we ask it which Go field it picked
			// rather than trusting the name.
			m, err := typeFieldMapping([]string{"Shared"}, nil, c.typ)
			if err != nil {
				t.Fatalf("runtime field map: %v", err)
			}
			ft := fieldTypeByIndex(c.typ, m.indices[0])
			if ft.Kind() != reflect.Int32 {
				t.Fatalf("runtime map selected a %s field; the tagged winner is int32", ft)
			}
			sf := epFieldByIndexPath(c.typ, m.indices[0])
			if sf.Name != "Renamed" {
				t.Errorf("runtime map selected Go field %q; the tagged field %q wins at equal depth", sf.Name, "Renamed")
			}
		})
	}
}

// TestMatrix_EmbedCollisionBelowRootDoesNotPanic is the public-entry pin.
// SchemaFor is generic, so these are written out rather than generated. The
// panic they lock is a reflect index path resolved against the wrong type, and
// it needs no collision at the root to fire.
func TestMatrix_EmbedCollisionBelowRootDoesNotPanic(t *testing.T) {
	cases := []struct {
		name     string
		fn       func() (*Schema, error)
		wantErr  bool
		goResolv bool
	}{
		{"collide-at-root", func() (*Schema, error) { return SchemaFor[epCollide]() }, true, false},
		{"collide-one-below-root", func() (*Schema, error) { return SchemaFor[epCollideD1]() }, true, false},
		{"collide-three-below-root", func() (*Schema, error) { return SchemaFor[epCollideD3]() }, true, false},
		{"resolved-at-root", func() (*Schema, error) { return SchemaFor[epResolved]() }, false, true},
		{"resolved-one-below-root", func() (*Schema, error) { return SchemaFor[epResolvedD1]() }, false, true},
		{"root-resolves-deep-collision", func() (*Schema, error) { return SchemaFor[epRootResolves]() }, false, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("SchemaFor panicked: %v", r)
				}
			}()
			s, err := c.fn()
			switch {
			case c.wantErr && err == nil:
				t.Errorf("want a duplicate-field error, got schema %s", s.String())
			case !c.wantErr && err != nil:
				t.Errorf("want a schema, got error: %v", err)
			}
		})
	}
}

// ---------- helpers ----------

func epCollectErr(t *testing.T, typ reflect.Type) (err error) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("PANIC: %v", r)
			t.Errorf("collectFields panicked on %s: %v", typ, r)
		}
	}()
	_, err = collectFields(typ, make(map[reflect.Type]bool))
	return err
}

func epMappingErr(t *testing.T, typ reflect.Type) (err error) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("PANIC: %v", r)
			t.Errorf("typeFieldMapping panicked on %s: %v", typ, r)
		}
	}()
	_, err = typeFieldMapping([]string{"V"}, nil, typ)
	return err
}

// epFieldByIndexPath walks an index path the way the encoders do, so the test
// reads the same coordinate space they do.
func epFieldByIndexPath(t reflect.Type, index []int) reflect.StructField {
	var sf reflect.StructField
	for _, i := range index {
		if t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		sf = t.Field(i)
		t = sf.Type
	}
	return sf
}

// ---------- embed_selection_test.go ----------

// Exported carrier types, so reflect.StructOf can embed them anonymously.
// StructOf rejects unexported embedded types. Each EX_k promotes a field "X"
// at a distinct depth, so a struct embedding a subset of them has X reachable
// at several different depths through different paths, the shape the
// repeated-embed bug lived in.
type EmbedX0 struct {
	X int32 `avro:"X"`
}
type EmbedX1 struct{ EmbedX0 }
type EmbedX2 struct{ EmbedX1 }
type EmbedX3 struct{ EmbedX2 }

// TestGenerative_EmbedSelectionMatchesGoPromotion is the generative net for
// embedded-field selection. It sweeps the embed lattice (structs embedding
// every ordered subset of the depth carriers, as value and pointer embeds,
// with and without a direct field). For every shape it asserts our selected
// field equals Go's own field promotion (reflect.FieldByName). That is the
// narrow, correct oracle for doc.go's "shallowest wins". NOT encoding/json,
// whose tag namespace, tag options and case-insensitive decode differ, but Go
// promotion itself, which is tag-independent.
//
// Oracle scope: every field's avro name equals its Go field name, so "which
// field does name N resolve to" is a pure Go-promotion question. Out of scope,
// pinned separately as policy we define: tagged renames colliding with
// promoted names, and equal-depth ties where reflect abstains.
func TestGenerative_EmbedSelectionMatchesGoPromotion(t *testing.T) {
	carriers := []reflect.Type{
		reflect.TypeFor[EmbedX0](), reflect.TypeFor[EmbedX1](),
		reflect.TypeFor[EmbedX2](), reflect.TypeFor[EmbedX3](),
	}
	i32 := reflect.TypeFor[int32]()
	s := MustParse(`{"type":"record","name":"R","fields":[{"name":"X","type":"int"}]}`)

	carrierName := func(ct reflect.Type) string {
		if ct.Kind() == reflect.Pointer {
			return ct.Elem().Name()
		}
		return ct.Name()
	}

	var checked int
	check := func(t *testing.T, fields []reflect.StructField) {
		st := reflect.StructOf(fields)
		pv := reflect.New(st)
		setEveryX(pv.Elem()) // distinct value in every physical X occurrence

		of := pv.Elem().FieldByName("X")
		if !of.IsValid() {
			return // equal-depth ambiguity: Go abstains, separate policy pin
		}
		want := of.Int()
		checked++

		// Encode must read the Go-promoted field.
		data, err := s.AppendEncode(nil, pv.Interface())
		if err != nil {
			t.Fatalf("%s: encode: %v", fieldList(st), err)
		}
		var out map[string]any
		if _, err := s.Decode(data, &out); err != nil {
			t.Fatalf("%s: decode: %v", fieldList(st), err)
		}
		if int64(out["X"].(int32)) != want {
			t.Fatalf("%s: encode selected a field disagreeing with Go promotion: twmb X=%v, reflect.FieldByName=%d",
				fieldList(st), out["X"], want)
		}

		// Decode must write the Go-promoted field.
		zero := reflect.New(st)
		allocPointers(zero.Elem())
		wire, _ := s.AppendEncode(nil, map[string]any{"X": int32(12345)})
		if _, err := s.Decode(wire, zero.Interface()); err != nil {
			t.Fatalf("%s: decode into struct: %v", fieldList(st), err)
		}
		if got := zero.Elem().FieldByName("X").Int(); got != 12345 {
			t.Fatalf("%s: decode wrote a field disagreeing with Go promotion: FieldByName=%d, want 12345",
				fieldList(st), got)
		}
	}

	// Depth lattice: every ordered subset (size 1..3) of the value carriers, with
	// and without a direct field, in two orders.
	t.Run("depth-lattice", func(t *testing.T) {
		var combos [][]int
		var gen func(prefix []int, start int)
		gen = func(prefix []int, start int) {
			if len(prefix) >= 1 {
				combos = append(combos, append([]int(nil), prefix...))
			}
			if len(prefix) == 3 {
				return
			}
			for i := start; i < len(carriers); i++ {
				gen(append(prefix, i), i+1)
			}
		}
		gen(nil, 0)
		for _, direct := range []bool{false, true} {
			for _, combo := range combos {
				for _, order := range [][]int{combo, reversed(combo)} {
					var fields []reflect.StructField
					if direct {
						fields = append(fields, reflect.StructField{Name: "X", Type: i32, Tag: `avro:"X"`})
					}
					for _, ci := range order {
						ct := carriers[ci]
						fields = append(fields, reflect.StructField{Name: ct.Name(), Type: ct, Anonymous: true})
					}
					check(t, fields)
				}
			}
		}
	})

	// Pointer dimension: every ordered pair of distinct carriers as value or
	// pointer embeds. The field-mapper unwraps pointer embeds.
	t.Run("value-and-pointer-embeds", func(t *testing.T) {
		var variants []reflect.Type
		for _, c := range carriers {
			variants = append(variants, c, reflect.PointerTo(c))
		}
		for i := range variants {
			for j := range variants {
				if i == j {
					continue
				}
				vi, vj := variants[i], variants[j]
				if carrierName(vi) == carrierName(vj) {
					continue // two fields can't share the embedded type name
				}
				check(t, []reflect.StructField{
					{Name: carrierName(vi), Type: vi, Anonymous: true},
					{Name: carrierName(vj), Type: vj, Anonymous: true},
				})
			}
		}
	})

	if checked < 40 {
		t.Fatalf("generator covered only %d shapes — generation regressed", checked)
	}
	t.Logf("checked %d generated embed shapes against Go promotion", checked)
}

// setEveryX sets a distinct value in every physical X occurrence, allocating
// pointer embeds along the way.
var embedXSeq int32

func setEveryX(v reflect.Value) {
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		setEveryX(v.Elem())
		return
	}
	if v.Kind() != reflect.Struct {
		return
	}
	t := v.Type()
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if f.Name == "X" && f.Type.Kind() == reflect.Int32 {
			embedXSeq++
			v.Field(i).SetInt(int64(embedXSeq))
			continue
		}
		if f.Anonymous {
			setEveryX(v.Field(i))
		}
	}
}

// allocPointers pre-allocates pointer embeds so a decode-target struct can
// receive the promoted field. Decode does its own allocation, but the
// FieldByName oracle read afterward must not hit a nil pointer.
func allocPointers(v reflect.Value) {
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		allocPointers(v.Elem())
		return
	}
	if v.Kind() != reflect.Struct {
		return
	}
	for i := 0; i < v.NumField(); i++ {
		if v.Type().Field(i).Anonymous {
			allocPointers(v.Field(i))
		}
	}
}

func reversed(a []int) []int {
	r := make([]int, len(a))
	for i, x := range a {
		r[len(a)-1-i] = x
	}
	return r
}

func fieldList(t reflect.Type) string {
	s := "struct{"
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		s += " " + f.Name
		if f.Type.Kind() == reflect.Pointer {
			s += "*"
		}
	}
	return s + " }"
}

// ---------- embed_shape_generative_test.go ----------

// ===========================================================================
// The generative adversarial-struct-shape net for SchemaFor's field selection.
//
// One generator (genStructuralShapes / genTagEdgeShapes), not hand cases. Every
// shape is a reflect.StructOf type built by crossing the axes the
// embedded-field selection bugs lived in: diamond embeds (a base reached
// through two arms at equal depth), equal-depth collisions, repeated-type
// two-depth (one type reached directly and through an embed), embedded vs
// named fields, tagged vs untagged, and malformed / edge tags.
//
// For every shape the net asserts the two field-mapping walkers agree:
//
//     SchemaFor's    collectFields    (schema_for.go)  -- the schema builder
//     the runtime's  typeFieldMapping (reflect.go)     -- shared by encode and
//                                                         decode
//
// on (1) which Go field each Avro name resolves to and (2) the resolved schema,
// exercised end-to-end through the real Encode/Decode path. The two diverging
// is the failure mode Family 5 keeps hitting (692b039, a1c4b25, 6ce8257): a
// silently-picked wrong field, an embed pruned by a marked-forever visited
// map, an ambiguity one walker rejects and the other first-wins.
//
// Non-vacuity is NOT self-asserted. The walkers are cross-checked against an
// independent oracle: Go's own field promotion (reflect.FieldByName) for the
// untagged shapes, and a from-scratch precedence resolver (oracleResolve,
// validated against FieldByName on those) for the tagged ones. If the two
// walkers drifted in lockstep, FieldByName still catches it. The neutering
// record at the bottom documents the exact reverts that turn cells red.
//
// The eager/lazy split is part of the contract, not a divergence. SchemaFor
// rejects any ambiguous collision, since it must emit every field, while the
// runtime defers and errors only when a schema field actually resolves to an
// ambiguous name, so a coincidental collision the schema never references does
// not break the struct. The net asserts both halves.
// ===========================================================================

// ---- carrier alphabet -----------------------------------------------------
//
// Exported named types (reflect.StructOf rejects unexported embedded fields),
// each promoting an "N" field at a controlled depth through a controlled type.
// Subsets of them embedded as siblings then synthesize every structural
// family.

type GA struct{ N int32 } // untagged N, depth 1 when embedded
type GB struct{ N int32 } // distinct type, also untagged N
type GTag struct {
	M int32 `avro:"N"`
}                            // tagged N (Go field "M")
type GMid struct{ GA }       // N one level deeper
type GDeep struct{ GMid }    // N two levels deeper
type GBase struct{ N int32 } // diamond base
type GL struct{ GBase }      // diamond arm L
type GR struct{ GBase }      // diamond arm R
type GHid struct{ n int32 }  // no exported field: nothing to encode
type GNone struct{}          // no field
type GSkip struct {
	Skip int32 `avro:"-"`
} // an exported field with the skip tag

func structuralCarriers() []reflect.Type {
	return []reflect.Type{
		reflect.TypeFor[GA](), reflect.TypeFor[GB](), reflect.TypeFor[GTag](),
		reflect.TypeFor[GMid](), reflect.TypeFor[GDeep](),
		reflect.TypeFor[GBase](), reflect.TypeFor[GL](), reflect.TypeFor[GR](),
		reflect.TypeFor[GHid](), reflect.TypeFor[GNone](), reflect.TypeFor[GSkip](),
	}
}

// embedName is the field name an anonymous embed of ct must carry: the
// unqualified type name, or the element name for a pointer embed.
func embedName(ct reflect.Type) string {
	if ct.Kind() == reflect.Pointer {
		return ct.Elem().Name()
	}
	return ct.Name()
}

func anonEmbed(ct reflect.Type) reflect.StructField {
	return reflect.StructField{Name: embedName(ct), Type: ct, Anonymous: true}
}

// schemaForType is SchemaFor for a type that the generator makes at run time,
// which a generic call cannot take. A StructOf type has no name, so we name it
// where the options do not.
func schemaForType(t reflect.Type, opts ...SchemaOpt) (*Schema, error) {
	named := slices.ContainsFunc(opts, func(o SchemaOpt) bool { _, ok := o.(withName); return ok })
	if base := t; !named {
		if base.Kind() == reflect.Pointer {
			base = base.Elem()
		}
		if base.Kind() == reflect.Struct && base.Name() == "" {
			opts = append(slices.Clone(opts), WithName("GenRec"))
		}
	}
	return schemaFor(t, opts...)
}

// ---- the independent oracle ------------------------------------------------
//
// oracleResolve computes from scratch which Go field each Avro name resolves to
// and which names are ambiguous. It uses a naive per-path walk, with a cycle
// guard on the on-path slice, so it cannot share the marked-forever prune bug,
// and applies the documented precedence rule to the full candidate set at
// once, as opposed to the two walkers' single-pass iterative dedup. It calls
// neither collectFields nor typeFieldMapping. Its structural walk is validated
// against reflect.FieldByName on every untagged shape. The only logic
// FieldByName does not cover, tagged-beats-untagged, is additionally pinned by
// the kept hand regressions.

type oracleCand struct {
	index  []int
	tagged bool
}

type oracleResult struct {
	names     []string // every resolvable Avro name, sorted
	winner    map[string][]int
	ambiguous map[string]bool
	cands     map[string][]oracleCand // every physical occurrence per name
}

// minimalTag splits an avro tag the way a reader that only needs name + inline
// would, a plain comma split. The structural family uses only bracket-free
// tags (rename, "-", ",inline", ",omitzero"), so this matches splitTag without
// borrowing its code, keeping the oracle independent.
func minimalTag(tag string) (name string, opts []string) {
	parts := strings.Split(tag, ",")
	return parts[0], parts[1:]
}

func oracleResolve(t reflect.Type) oracleResult {
	cands := map[string][]oracleCand{}
	var walk func(t reflect.Type, index []int, onPath []reflect.Type)
	walk = func(t reflect.Type, index []int, onPath []reflect.Type) {
		if slices.Contains(onPath, t) {
			return // cycle: this type is already on the current path
		}
		onPath = append(onPath, t)
		for i := 0; i < t.NumField(); i++ {
			sf := t.Field(i)
			idx := append(append([]int(nil), index...), i)
			tag := sf.Tag.Get("avro")
			if sf.Anonymous {
				ft := sf.Type
				if ft.Kind() == reflect.Pointer {
					ft = ft.Elem()
				}
				if ft.Kind() == reflect.Struct {
					if tag == "-" {
						continue
					}
					name, _ := minimalTag(tag)
					if name != "" {
						// Explicit name on an embed: a single named field, not flattened.
						cands[name] = append(cands[name], oracleCand{idx, true})
						continue
					}
					walk(ft, idx, onPath)
					continue
				}
				if !sf.IsExported() {
					continue
				}
			} else if !sf.IsExported() {
				continue
			}
			if tag == "-" {
				continue
			}
			name, opts := minimalTag(tag)
			if slices.Contains(opts, "inline") {
				ft := sf.Type
				if ft.Kind() == reflect.Pointer {
					ft = ft.Elem()
				}
				if ft.Kind() == reflect.Struct {
					walk(ft, idx, onPath)
					continue
				}
			}
			tagged := name != ""
			if name == "" {
				name = sf.Name
			}
			cands[name] = append(cands[name], oracleCand{idx, tagged})
		}
	}
	walk(t, nil, nil)

	res := oracleResult{
		winner:    map[string][]int{},
		ambiguous: map[string]bool{},
		cands:     cands,
	}
	for name, cs := range cands {
		// Tagged beats untagged at any depth. If any candidate is tagged, only
		// tagged candidates remain in contention.
		anyTagged := false
		for _, c := range cs {
			if c.tagged {
				anyTagged = true
				break
			}
		}
		pool := cs[:0:0]
		for _, c := range cs {
			if c.tagged == anyTagged {
				pool = append(pool, c)
			}
		}
		// Among the pool, the shallowest (shortest index) wins. A tie at the
		// shallowest depth is genuinely ambiguous.
		minDepth := len(pool[0].index)
		for _, c := range pool {
			if len(c.index) < minDepth {
				minDepth = len(c.index)
			}
		}
		var atMin []oracleCand
		for _, c := range pool {
			if len(c.index) == minDepth {
				atMin = append(atMin, c)
			}
		}
		if len(atMin) == 1 {
			res.winner[name] = atMin[0].index
		} else {
			res.ambiguous[name] = true
		}
		res.names = append(res.names, name)
	}
	sort.Strings(res.names)
	return res
}

// ---- generated structural shapes -------------------------------------------

type genShape struct {
	label     string
	t         reflect.Type
	hasTag    bool // any avro tag anywhere -> FieldByName oracle applies only when false
	hasInline bool // ,inline-flattened fields have no Go-promotion analog -> skip FieldByName
	hasPtr    bool // carrier 0 is a pointer embed -> the occupancy axis applies
}

// genStructuralShapes crosses: every ordered subset (size 1..3) of the carrier
// alphabet as the embeds; an optional direct field colliding on "N" (untagged,
// or tagged via a differently-named Go field) placed before or after the
// embeds; an optional clean non-colliding "Keep" field; and a pointer variant,
// the first embed made a pointer. Names per shape are a subset of {N, Keep}.
func genStructuralShapes() []genShape {
	carriers := structuralCarriers()
	var embedArrangements [][]reflect.Type
	var gen func(prefix []reflect.Type, used map[string]bool)
	gen = func(prefix []reflect.Type, used map[string]bool) {
		if len(prefix) >= 1 {
			embedArrangements = append(embedArrangements, append([]reflect.Type(nil), prefix...))
		}
		if len(prefix) == 3 {
			return
		}
		for _, c := range carriers {
			if used[embedName(c)] {
				continue // two embeds cannot share a Go field name
			}
			used[embedName(c)] = true
			gen(append(prefix, c), used)
			delete(used, embedName(c))
		}
	}
	gen(nil, map[string]bool{})

	type directOpt struct {
		label string
		field *reflect.StructField // nil = none
		tag   bool
	}
	i32 := reflect.TypeFor[int32]()
	directOpts := []directOpt{
		{"noDirect", nil, false},
		{"directN", &reflect.StructField{Name: "N", Type: i32}, false},
		{"directTagN", &reflect.StructField{Name: "Dir", Type: i32, Tag: `avro:"N"`}, true},
	}
	keepField := reflect.StructField{Name: "Keep", Type: i32}

	var shapes []genShape
	for _, arr := range embedArrangements {
		// inl renders the carriers as ,inline-flattened named fields instead of
		// anonymous embeds, the other flattening mechanism. The collision tree is
		// identical, since both walk into the carrier at the same index, but
		// inline has no Go-promotion analog, so FieldByName cannot oracle it.
		// oracleResolve (validated against FieldByName on the anonymous-embed
		// shapes) plus the two-walker agreement carry it.
		for _, inl := range []bool{false, true} {
			for _, ptr := range []bool{false, true} {
				embeds := make([]reflect.StructField, len(arr))
				for i, c := range arr {
					ct := c
					if ptr && i == 0 {
						ct = reflect.PointerTo(c)
					}
					if inl {
						embeds[i] = reflect.StructField{Name: fmt.Sprintf("Inl%d", i), Type: ct, Tag: `avro:",inline"`}
					} else {
						embeds[i] = anonEmbed(ct)
					}
				}
				for _, d := range directOpts {
					positions := []string{"after"}
					if d.field != nil {
						positions = []string{"before", "after"}
					}
					for _, pos := range positions {
						for _, keep := range []bool{false, true} {
							var fields []reflect.StructField
							addDirect := func() {
								if d.field != nil {
									fields = append(fields, *d.field)
								}
								if keep {
									fields = append(fields, keepField)
								}
							}
							if pos == "before" {
								addDirect()
								fields = append(fields, embeds...)
							} else {
								fields = append(fields, embeds...)
								addDirect()
							}
							st := reflect.StructOf(fields)
							hasTag := d.tag || inl // ,inline is itself a tag
							for _, c := range arr {
								if c == reflect.TypeFor[GTag]() {
									hasTag = true
								}
							}
							names := make([]string, 0, len(arr))
							for _, c := range arr {
								names = append(names, c.Name()[1:])
							}
							label := fmt.Sprintf("carriers=%v inline=%v ptr=%v %s/%s keep=%v",
								names, inl, ptr, d.label, pos, keep)
							shapes = append(shapes, genShape{label: label, t: st, hasTag: hasTag, hasInline: inl, hasPtr: ptr})
						}
					}
				}
			}
		}
	}
	return shapes
}

// ---- value plumbing for the round-trip ------------------------------------

// setLeafInt sets the int32 at index, allocating any nil pointer along the path
// (say a ,inline *struct field, which allocPointers, being anonymous-only,
// skips).
func setLeafInt(structVal reflect.Value, index []int, v int32) {
	fv := structVal
	for _, i := range index {
		for fv.Kind() == reflect.Pointer {
			if fv.IsNil() {
				fv.Set(reflect.New(fv.Type().Elem()))
			}
			fv = fv.Elem()
		}
		fv = fv.Field(i)
	}
	fv.SetInt(int64(v))
}

// readLeafInt reads the int32 at index, returning 0 when a pointer along the
// path is nil, a field the decoder legitimately never allocated.
func readLeafInt(structVal reflect.Value, index []int) int32 {
	fv := structVal
	for _, i := range index {
		for fv.Kind() == reflect.Pointer {
			if fv.IsNil() {
				return 0
			}
			fv = fv.Elem()
		}
		fv = fv.Field(i)
	}
	return int32(fv.Int())
}

func intRecord(names []string) string {
	var b strings.Builder
	b.WriteString(`{"type":"record","name":"R","fields":[`)
	for i, n := range names {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"name":%q,"type":"int"}`, n)
	}
	b.WriteString(`]}`)
	return b.String()
}

// ---- the net ---------------------------------------------------------------

func TestGenerative_EmbedShapeWalkerAgreement(t *testing.T) {
	t.Parallel()
	shapes := genStructuralShapes()
	var checkedWinners, checkedAmbig, roundTripped, fieldByNameChecks int
	var empties int
	var nilEmbedRoundTrips int

	for _, sh := range shapes {
		or := oracleResolve(sh.t)
		anyAmbig := len(or.ambiguous) > 0

		// (A) Validate the oracle against Go's own promotion for every name
		//     with no tagged candidate, a pure Go-promotion question. Skipped for
		//     ,inline shapes: inline flattening has no Go-promotion analog, since
		//     Go does not promote through a non-anonymous field, so FieldByName
		//     would not find the flattened name. oracleResolve (validated here on
		//     the anonymous-embed shapes) and the two-walker agreement carry the
		//     inline shapes instead.
		for _, n := range or.names {
			if sh.hasInline {
				break
			}
			tagged := false
			for _, c := range or.cands[n] {
				if c.tagged {
					tagged = true
				}
			}
			if tagged {
				continue
			}
			fbn, ok := sh.t.FieldByName(n)
			fieldByNameChecks++
			if or.ambiguous[n] {
				if ok {
					t.Fatalf("%s: oracle says %q ambiguous but reflect.FieldByName resolved it to %v", sh.label, n, fbn.Index)
				}
			} else {
				if !ok {
					t.Fatalf("%s: oracle resolved %q to %v but reflect.FieldByName abstained (ambiguous)", sh.label, n, or.winner[n])
				}
				if !reflect.DeepEqual(fbn.Index, or.winner[n]) {
					t.Fatalf("%s: oracle %q=%v disagrees with reflect.FieldByName=%v", sh.label, n, or.winner[n], fbn.Index)
				}
			}
		}

		// (B) collectFields (SchemaFor's walker) eager-rejects any ambiguity,
		//     else resolves every name to the oracle's winner.
		cf, cfErr := collectFields(sh.t, make(map[reflect.Type]bool))
		if anyAmbig {
			if cfErr == nil {
				t.Fatalf("%s: collectFields accepted an ambiguous shape (oracle ambiguous: %v)", sh.label, ambigNames(or))
			}
		} else {
			if cfErr != nil {
				t.Fatalf("%s: collectFields rejected an unambiguous shape: %v", sh.label, cfErr)
			}
			cfMap := map[string][]int{}
			for _, f := range cf {
				cfMap[f.name] = f.index
			}
			if len(cfMap) != len(or.names) {
				t.Fatalf("%s: collectFields names %v != oracle names %v", sh.label, sortedKeys(cfMap), or.names)
			}
			for _, n := range or.names {
				if !reflect.DeepEqual(cfMap[n], or.winner[n]) {
					t.Fatalf("%s: collectFields %q=%v != oracle %v", sh.label, n, cfMap[n], or.winner[n])
				}
			}
		}

		// (C) typeFieldMapping (the runtime walker): per-name lazy resolution.
		for _, n := range or.names {
			m, err := typeFieldMapping([]string{n}, nil, sh.t)
			if or.ambiguous[n] {
				if err == nil {
					t.Fatalf("%s: typeFieldMapping([%q]) accepted an ambiguous name", sh.label, n)
				}
				checkedAmbig++
			} else {
				if err != nil {
					t.Fatalf("%s: typeFieldMapping([%q]) rejected a resolvable name: %v", sh.label, n, err)
				}
				if !reflect.DeepEqual(m.indices[0], or.winner[n]) {
					t.Fatalf("%s: typeFieldMapping %q=%v != oracle %v", sh.label, n, m.indices[0], or.winner[n])
				}
				checkedWinners++
			}
		}

		// (C2) typeFieldMapping over all names at once mirrors collectFields'
		//      verdict: ambiguous means reject, else resolve every name.
		mAll, errAll := typeFieldMapping(or.names, nil, sh.t)
		if anyAmbig {
			if errAll == nil {
				t.Fatalf("%s: typeFieldMapping(all names) accepted despite an ambiguous name", sh.label)
			}
		} else {
			if errAll != nil {
				t.Fatalf("%s: typeFieldMapping(all names) rejected: %v", sh.label, errAll)
			}
			for i, n := range or.names {
				if !reflect.DeepEqual(mAll.indices[i], or.winner[n]) {
					t.Fatalf("%s: typeFieldMapping(all) %q=%v != oracle %v", sh.label, n, mAll.indices[i], or.winner[n])
				}
			}
		}

		// (D) Resolved schema + end-to-end round trip.
		if !anyAmbig {
			s, err := schemaForType(sh.t, WithName("R"))
			if err != nil {
				t.Fatalf("%s: schemaForType rejected an unambiguous shape: %v", sh.label, err)
			}
			// A shape with nothing to encode, such as one with no exported
			// field, is a record with no fields.
			if len(or.names) == 0 {
				empties++
			}
			gotNames := map[string]bool{}
			for _, f := range s.Root().Fields {
				gotNames[f.Name] = true
			}
			if len(gotNames) != len(or.names) {
				t.Fatalf("%s: schema field names %v != oracle %v", sh.label, gotNames, or.names)
			}
			roundTripWinners(t, sh, s, or)
			roundTripped++
			if sh.hasPtr {
				roundTripNilEmbed(t, sh, s, or)
				nilEmbedRoundTrips++
			}
		} else {
			// Lazy contract: a schema over only the non-ambiguous names still
			// round-trips, so the coincidental collision does not break the struct.
			// A schema over an ambiguous name rejects on encode and decode
			// (parity), never silently first-wins.
			var clean []string
			for _, n := range or.names {
				if !or.ambiguous[n] {
					clean = append(clean, n)
				}
			}
			if len(clean) > 0 {
				cs := MustParse(intRecord(clean))
				roundTripWinners(t, sh, cs, restrict(or, clean))
			}
			as := MustParse(intRecord([]string{firstAmbig(or)}))
			src := reflect.New(sh.t)
			allocPointers(src.Elem())
			if _, err := as.AppendEncode(nil, src.Interface()); err == nil {
				t.Fatalf("%s: encode must reject a schema resolving to ambiguous %q", sh.label, firstAmbig(or))
			}
			wire, _ := as.AppendEncode(nil, map[string]any{firstAmbig(or): int32(1)})
			dst := reflect.New(sh.t)
			if _, err := as.Decode(wire, dst.Interface()); err == nil {
				t.Fatalf("%s: decode must reject a schema resolving to ambiguous %q (parity)", sh.label, firstAmbig(or))
			}
		}
	}

	if checkedWinners < 100 || checkedAmbig < 50 || roundTripped < 100 || empties < 50 {
		t.Fatalf("generator under-covered: winners=%d ambig=%d roundtrips=%d empties=%d shapes=%d: generation regressed",
			checkedWinners, checkedAmbig, roundTripped, empties, len(shapes))
	}
	// The occupancy arm is only meaningful if pointer-embed shapes actually reach
	// it. allocPointers made every generated pointer embed non-nil for this net's
	// whole history, so a zero here means the axis went dead again.
	if nilEmbedRoundTrips < 100 {
		t.Fatalf("nil-embed occupancy arm ran %d times — the pointer-embed axis is not being generated",
			nilEmbedRoundTrips)
	}
	t.Logf("structural net: %d shapes | %d winner resolutions | %d ambiguity rejections | %d round trips (%d with a NIL pointer embed) | %d FieldByName cross-checks",
		len(shapes), checkedWinners, checkedAmbig, roundTripped, nilEmbedRoundTrips, fieldByNameChecks)
}

// roundTripNilEmbed is the occupancy arm of the pointer-embed axis. The shape
// generator wraps carrier 0 in a pointer on half the shapes, but
// roundTripWinners calls allocPointers before encoding, so for this net's whole
// history every generated pointer embed reached the codecs allocated. A nil
// embed takes a different arm, fieldByIndexZero returning the zero of the
// resolved type instead of walking, reached from three distinct encode sites,
// any of which could panic on a nil deref without the net noticing.
//
// We do not read the expectation off this package. A value whose fields are all
// zero has one image, so the struct with the embed left nil must encode to
// exactly what the same schema produces for an explicit all-zero map, the map
// encoder never touching fieldByIndexZero. Encode then implies decode.
func roundTripNilEmbed(t *testing.T, sh genShape, s *Schema, or oracleResult) {
	t.Helper()

	zeros := map[string]any{}
	for _, n := range or.names {
		zeros[n] = int32(0)
	}
	want, err := s.AppendEncode(nil, zeros)
	if err != nil {
		t.Fatalf("%s: encoding the all-zero map twin: %v", sh.label, err)
	}
	wantJSON, err := s.EncodeJSON(zeros)
	if err != nil {
		t.Fatalf("%s: JSON-encoding the all-zero map twin: %v", sh.label, err)
	}

	// nilV's pointer embeds are left exactly as reflect.New made them: nil.
	nilV := reflect.New(sh.t)
	for _, c := range []struct {
		route string
		enc   func() ([]byte, error)
		want  []byte
	}{
		// Addressable: the compiled record, whose promoted field cannot have a
		// fixed offset and so takes the slow fieldByIndexZero arm.
		{"binary/compiled", func() ([]byte, error) { return s.AppendEncode(nil, nilV.Interface()) }, want},
		// Non-addressable: ser.go's reflect path.
		{"binary/reflect", func() ([]byte, error) { return s.AppendEncode(nil, nilV.Elem().Interface()) }, want},
		{"json", func() ([]byte, error) { return s.EncodeJSON(nilV.Interface()) }, wantJSON},
	} {
		got, err := func() (b []byte, err error) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("%s: %s encode PANICKED on a nil embedded pointer: %v", sh.label, c.route, r)
				}
			}()
			return c.enc()
		}()
		if err != nil {
			t.Fatalf("%s: %s encode of a nil embedded pointer: %v", sh.label, c.route, err)
		}
		if !bytes.Equal(got, c.want) {
			t.Fatalf("%s: %s encode of a nil embedded pointer = %x, want the all-zero image %x",
				sh.label, c.route, got, c.want)
		}
	}

	// Encode implies decode. The zero image must read back into the same shape,
	// which is where fieldByIndex allocates the embed it just read as zero.
	dst := reflect.New(sh.t)
	if _, err := s.Decode(want, dst.Interface()); err != nil {
		t.Fatalf("%s: decoding the all-zero image back into the shape: %v", sh.label, err)
	}
	for _, n := range or.names {
		if got := readLeafInt(dst.Elem(), or.winner[n]); got != 0 {
			t.Fatalf("%s: %q read back as %d, want 0", sh.label, n, got)
		}
	}
}

// embedIndexSites is the set of fieldByIndex / fieldByIndexZero call sites,
// keyed "file.go:enclosingFunc" and valued by the number of calls there. It is
// the set TestMatrix_NilEmbedPointerRouteAgreement claims to drive, and
// TestInvariant_EveryFieldByIndexSiteHasARouteCell derives the real set from
// source and fails when the two disagree in either direction: a new call site
// landing without a route cell, or a listed one going away.
//
// A promoted field's Go destination is reached only through these two helpers,
// so this table is the route inventory for the whole embedded-pointer class.
var embedIndexSites = map[string]int{
	// decode (fieldByIndex: allocates a nil embed, or refuses cleanly)
	"unsafe.go:deserRecordFast":                     1, // binary: the only binary decode route (struct records always compile)
	"json_decode.go:jsonDecoder.decodeRecordStruct": 2, // JSON: present-key arm + default-fill arm
	"resolve.go:resolvedRecord.deserStruct":         2, // resolved: writer-op arm + reader-default arm
	"json_decode.go:jsonDecoder.undoTagged":         1, // JSON: zeroes the fields a tagged union form wrote before the bare form decodes
	// encode (fieldByIndexZero: reads a nil embed as zero)
	"ser.go:serRecord.ser":               1, // binary, non-addressable (reflect path)
	"ser.go:serRecord.value":             1, // both encoders, before they try the branches of a union
	"unsafe.go:serRecordFast":            1, // binary, addressable (compiled slow-field arm)
	"json_codec.go:appendAvroJSONRecord": 1, // JSON
}

// A field promoted through an embedded pointer reaches its Go destination via
// fieldByIndex (decode) and fieldByIndexZero (encode). Those helpers allocate a
// nil embed on the way in, refuse cleanly when Go reflection cannot allocate it
// (an embed named through an unexported type is unsettable), and read a nil
// embed as zero on the way out.
//
// The verdict is a property of the Go shape, not of the wire, so every route
// reaching those helpers owes the same answer, and the routes are not one path.
// Binary decode reaches fieldByIndex only through the compiled record. JSON
// decode has a present-key arm and a separate default-fill arm. The resolved
// decoder has its own writer-op and reader-default arms. Five decode sites,
// three encode sites, all in embedIndexSites.
//
// The axes are occupancy {nil, pre-allocated} x embed exportedness x route.
//
// The oracle is encoding/json, decoded into the same Go types: an independent
// implementation of the same Go-reflection constraint, and fieldByIndex's own
// comment claims parity with it, so we take the verdict from it cell for cell.
// Its encode behavior is deliberately NOT the oracle: json omits a nil embed's
// promoted fields, while an Avro record has no absent field and writes the
// zero. The encode arm uses the all-zero map twin instead.
//
// An embed with a name tag is a field and not promoted, so every route decodes
// into it whether or not its type is exported.
func TestMatrix_NilEmbedPointerRouteAgreement(t *testing.T) {
	for _, text := range []string{`{"type":"record","name":"I","fields":[{"name":"a","type":"int"}]}`, `["null",{"type":"record","name":"I","fields":[{"name":"a","type":"int"}]}]`} {
		s := MustParse(`{"type":"record","name":"R","fields":[{"name":"x","type":` + text + `},{"name":"c","type":"int"}]}`)
		wide := MustParse(`{"type":"record","name":"R","fields":[{"name":"gone","type":"int"},{"name":"x","type":` + text + `},{"name":"c","type":"int"}]}`)
		resolved, err := Resolve(wide, s)
		if err != nil {
			t.Fatal(err)
		}
		in := map[string]any{"gone": 1, "x": map[string]any{"a": 7}, "c": 3}
		for name, decode := range map[string]func(any) error{
			"Decode":           func(v any) error { _, err := s.Decode(mustEncode(t, s, in), v); return err },
			"DecodeJSON":       func(v any) error { return s.DecodeJSON([]byte(`{"x":{"a":7},"c":3}`), v) },
			"Decode, resolved": func(v any) error { _, err := resolved.Decode(mustEncode(t, wide, in), v); return err },
		} {
			var v struct {
				*unexportedInner `avro:"x"`
				C                int32 `avro:"c"`
			}
			if err := decode(&v); err != nil || v.unexportedInner == nil || v.A != 7 || v.C != 3 {
				t.Errorf("%s of %s into a tagged unexported embed: %+v, %v", name, text, v, err)
			}
		}
	}

	// Every route reads and writes a tagged embed, whatever the embed's type
	// is: a record, a type with text methods, a CustomType, or a type we
	// know. The embed's type is exported or not, and the embed is a value, a
	// pointer, or a nil pointer. A map with the same value is the oracle: the
	// struct encodes as the map does, and a struct that a route decoded
	// encodes to the bytes the route read.
	type (
		timeAlias     = time.Time
		ratAlias      = big.Rat
		durationAlias = Duration
	)
	at := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	// setEmbed sets the embed, field 0 of the struct behind p, where reflect
	// sets no unexported field.
	setEmbed := func(p, v reflect.Value) {
		f := p.Elem().Field(0)
		reflect.NewAt(f.Type(), f.Addr().UnsafePointer()).Elem().Set(v)
	}
	var encoded, decoded int
	for _, c := range []struct {
		typ, def string // the schema of field x, and a default for x
		opts     []SchemaOpt
		v, twin  any   // the embed's value, and the value a map has for x
		structs  []any // with an unexported embed: by value, then by pointer
	}{
		{`{"type":"record","name":"I","fields":[{"name":"a","type":"int"}]}`, `{"a":5}`, nil, unexportedInner{7}, map[string]any{"a": 7}, []any{
			struct {
				unexportedInner `avro:"x"`
			}{},
			struct {
				*unexportedInner `avro:"x"`
			}{},
		}},
		{`"string"`, `"d"`, nil, rtStructBoth{"hi"}, "hi", []any{
			struct {
				rtStructBoth `avro:"x"`
			}{},
			struct {
				*rtStructBoth `avro:"x"`
			}{},
		}},
		{`"string"`, `"d"`, nil, textKeyPtr{"hi"}, "hi", []any{
			struct {
				textKeyPtr `avro:"x"`
			}{},
			struct {
				*textKeyPtr `avro:"x"`
			}{},
		}},
		{`{"type":"long","logicalType":"timestamp-millis"}`, `5`, nil, at, at, []any{
			struct {
				timeAlias `avro:"x"`
			}{},
			struct {
				*timeAlias `avro:"x"`
			}{},
		}},
		{`{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}`, `"\u0001"`, nil, *big.NewRat(3, 2), big.NewRat(3, 2), []any{
			struct {
				ratAlias `avro:"x"`
			}{},
			struct {
				*ratAlias `avro:"x"`
			}{},
		}},
		{`{"type":"fixed","name":"d","size":12,"logicalType":"duration"}`, `"\u0001\u0000\u0000\u0000\u0002\u0000\u0000\u0000\u0003\u0000\u0000\u0000"`, nil, Duration{1, 2, 3}, Duration{1, 2, 3}, []any{
			struct {
				durationAlias `avro:"x"`
			}{},
			struct {
				*durationAlias `avro:"x"`
			}{},
		}},
		{`{"type":"long","logicalType":"rt-prim"}`, `5`, []SchemaOpt{rtCustomPrimType()}, rtCustomPrim{7}, rtCustomPrim{7}, []any{
			struct {
				rtCustomPrim `avro:"x"`
			}{},
			struct {
				*rtCustomPrim `avro:"x"`
			}{},
		}},
	} {
		embed := reflect.TypeOf(c.v)
		var types []reflect.Type
		for _, st := range c.structs {
			types = append(types, reflect.TypeOf(st))
		}
		// reflect builds the two structs again with an exported embed.
		for _, et := range []reflect.Type{embed, reflect.PointerTo(embed)} {
			types = append(types, reflect.StructOf([]reflect.StructField{{Name: "Emb", Anonymous: true, Type: et, Tag: `avro:"x"`}}))
		}
		// A type with no UnmarshalText does not decode from a string.
		noDecode := c.typ == `"string"` && !implementsTextUnmarshaler(embed)
		for _, st := range types {
			// A pointer embed is also nil, for Encode, and set before the
			// decode, for the decoders.
			pointer, both := st.Field(0).Type.Kind() == reflect.Pointer, []bool{false}
			if pointer {
				both = []bool{false, true}
			}
			for _, nullable := range []bool{false, true} {
				typ, def := c.typ, c.def
				if nullable {
					typ, def = `["null",`+c.typ+`]`, `null`
				}
				field := `{"name":"x","type":` + typ + `,"default":` + def + `}`
				rec := `{"type":"record","name":"R","fields":[` + field + `]}`
				s := MustParse(rec, c.opts...)
				label := fmt.Sprintf("%s with x of %s", st, typ)

				// Encode: the embed set, and a nil pointer embed.
				for _, isNil := range both {
					p, twin := reflect.New(st), map[string]any{"x": c.twin}
					switch {
					case isNil:
						twin["x"] = nil
					case pointer:
						e := reflect.New(embed)
						e.Elem().Set(reflect.ValueOf(c.v))
						setEmbed(p, e)
					default:
						setEmbed(p, reflect.ValueOf(c.v))
					}
					same := func(what string, encode func(any, ...Opt) ([]byte, error), v, twin any) {
						t.Helper()
						encoded++
						want, wantErr := encode(twin)
						got, err := func() (b []byte, err error) {
							defer func() {
								if r := recover(); r != nil {
									err = fmt.Errorf("panic: %v", r)
								}
							}()
							return encode(v)
						}()
						if (err != nil) != (wantErr != nil) || !bytes.Equal(got, want) {
							t.Errorf("%s of %s, nil embed %v: %x, %v; the map gives %x, %v", what, label, isNil, got, err, want, wantErr)
						}
					}
					same("Encode by value", s.Encode, p.Elem().Interface(), twin)
					same("Encode by pointer", s.Encode, p.Interface(), twin)
					same("EncodeJSON by value", s.EncodeJSON, p.Elem().Interface(), twin)
					same("EncodeJSON by pointer", s.EncodeJSON, p.Interface(), twin)
					for in, wrap := range map[string]func(any) any{
						`{"type":"array","items":%s}`: func(v any) any { return []any{v} },
						`{"type":"map","values":%s}`:  func(v any) any { return map[string]any{"k": v} },
					} {
						same("Encode in "+in, MustParse(fmt.Sprintf(in, rec), c.opts...).Encode, wrap(p.Elem().Interface()), wrap(twin))
					}
				}

				// Decode: into a zero struct, and into a pointer embed that
				// is set already.
				full, wfull := map[string]any{"x": c.twin}, map[string]any{"w": int64(1), "x": c.twin}
				var dflt map[string]any
				if err := s.DecodeJSON([]byte(`{}`), &dflt); err != nil {
					t.Fatalf("%s: the default into a map: %v", label, err)
				}
				bin, doc := mustEncode(t, s, full), mustEncodeJSON(t, s, full)
				binDflt, docDflt := mustEncode(t, s, dflt), mustEncodeJSON(t, s, dflt)
				// wide has a field that the reader drops, and thin lacks x,
				// so the reader's default fills x.
				wide := MustParse(`{"type":"record","name":"R","fields":[{"name":"w","type":"long"},`+field+`]}`, c.opts...)
				thin := MustParse(`{"type":"record","name":"R","fields":[]}`, c.opts...)
				fromWide, fromThin := mustResolve(t, wide, s), mustResolve(t, thin, s)
				wbin, wdoc := mustEncode(t, wide, wfull), mustEncodeJSON(t, wide, wfull)
				union := MustParse(`[`+rec+`,"string"]`, c.opts...)
				type route struct {
					name    string
					run     func(any) error
					want    []byte
					dfltVal bool // the route fills x from the default
				}
				for _, r := range []route{
					{"Decode", func(out any) error { _, err := s.Decode(bin, out); return err }, bin, false},
					{"DecodeJSON", func(out any) error { return s.DecodeJSON(doc, out) }, bin, false},
					{"resolved Decode", func(out any) error { _, err := fromWide.Decode(wbin, out); return err }, bin, false},
					{"resolved DecodeJSON", func(out any) error { return fromWide.DecodeJSON(wdoc, out) }, bin, false},
					// The tagged form decodes the default and its object
					// does not close, so the bare form decodes the object.
					{"DecodeJSON after a tagged form", func(out any) error {
						return union.DecodeJSON([]byte(`{"R":`+string(docDflt)+`,`+string(doc[1:])), out)
					}, bin, false},
					{"DecodeJSON, x absent", func(out any) error { return s.DecodeJSON([]byte(`{}`), out) }, binDflt, true},
					{"resolved Decode, x absent", func(out any) error { _, err := fromThin.Decode(nil, out); return err }, binDflt, true},
				} {
					// A null default has no value for an embed by value.
					if r.dfltVal && (noDecode || nullable && !pointer) {
						continue
					}
					for _, alloc := range both {
						decoded++
						out := reflect.New(st)
						if alloc {
							setEmbed(out, reflect.New(embed))
						}
						err := r.run(out.Interface())
						if noDecode {
							if err == nil || !strings.HasSuffix(err.Error(), "decoding needs the Go type to implement TextUnmarshaler") {
								t.Errorf("%s into %s, which has no UnmarshalText: %v", r.name, label, err)
							}
							continue
						}
						if got, encErr := s.Encode(out.Elem().Interface()); err != nil || encErr != nil || !bytes.Equal(got, r.want) {
							t.Errorf("%s into %s, embed set before %v: %v; the struct encodes to %x, %v, want %x", r.name, label, alloc, err, got, encErr, r.want)
						}
					}
				}
			}
		}
	}

	if encoded < 500 || decoded < 500 {
		t.Fatalf("the tagged-embed cross ran %d encode cells and %d decode cells, want at least 500 of each", encoded, decoded)
	}

	// omitzero reads the embed's IsZero method: a zero instant with a zone
	// encodes as the default, and another instant as itself.
	type omitzeroEmbed struct {
		timeAlias `avro:"x,omitzero"`
	}
	oz := MustParse(`{"type":"record","name":"R","fields":[{"name":"x","type":{"type":"long","logicalType":"timestamp-millis"},"default":5}]}`)
	for _, c := range []struct {
		v    omitzeroEmbed
		twin time.Time
	}{{omitzeroEmbed{time.Time{}.In(time.FixedZone("z", 0))}, time.UnixMilli(5)}, {omitzeroEmbed{at}, at}} {
		for name, encode := range map[string]func(any, ...Opt) ([]byte, error){"Encode": oz.Encode, "EncodeJSON": oz.EncodeJSON} {
			want, _ := encode(map[string]any{"x": c.twin})
			for form, v := range map[string]any{"value": c.v, "pointer": &c.v} {
				if got, err := encode(v); err != nil || !bytes.Equal(got, want) {
					t.Errorf("%s of an omitzero embed of %v, by %s: %x, %v, want %x", name, c.v.timeAlias, form, got, err, want)
				}
			}
		}
	}

	full := MustParse(`{"type":"record","name":"R","fields":[{"name":"a","type":"int"},{"name":"c","type":"int"}]}`)
	// withDefault carries a default for "a", so the JSON decoder's default-fill
	// arm, a second fieldByIndex site, runs when "a" is absent.
	withDefault := MustParse(`{"type":"record","name":"R","fields":[{"name":"a","type":"int","default":5},{"name":"c","type":"int"}]}`)
	// wideWriter carries a field the reader drops, so resolution is real (a skip
	// op beside the reads) and the resolved decoder's wire-op arm runs.
	wideWriter := MustParse(`{"type":"record","name":"R","fields":[{"name":"a","type":"int"},{"name":"x","type":"int"},{"name":"c","type":"int"}]}`)
	// thinWriter lacks "a" entirely, so the reader's own default fills it and the
	// resolved decoder's default arm runs.
	thinWriter := MustParse(`{"type":"record","name":"R","fields":[{"name":"c","type":"int"}]}`)

	// unionOfR has R as its one record branch, so a tagged form can decode
	// into the target before the bare form does.
	unionOfR := MustParse(`[{"type":"record","name":"R","fields":[{"name":"a","type":"int"},{"name":"c","type":"int"}]},"string"]`)

	resolvedWire, err := Resolve(wideWriter, full)
	if err != nil {
		t.Fatalf("resolve (writer-op arm): %v", err)
	}
	resolvedDflt, err := Resolve(thinWriter, withDefault)
	if err != nil {
		t.Fatalf("resolve (reader-default arm): %v", err)
	}
	mustEnc := func(s *Schema, v any) []byte {
		t.Helper()
		b, err := s.AppendEncode(nil, v)
		if err != nil {
			t.Fatalf("encode fixture: %v", err)
		}
		return b
	}
	binFull := mustEnc(full, map[string]any{"a": int32(7), "c": int32(3)})
	binWide := mustEnc(wideWriter, map[string]any{"a": int32(7), "x": int32(9), "c": int32(3)})
	binThin := mustEnc(thinWriter, map[string]any{"c": int32(3)})

	// The two targets differ only in whether the embedded pointer's type is
	// exported. Everything else (field names, tags, promoted depth) is equal, so
	// a verdict that differs between them can only be the exportedness rule.
	type target struct {
		label string
		fresh func(alloc bool) any
		read  func(any) (a, c int32, embedSet bool)
	}
	targets := []target{{
		label: "exported embed type (*EmbeddedInner)",
		fresh: func(alloc bool) any {
			v := &withNilEmbedPtr{}
			if alloc {
				v.EmbeddedInner = &EmbeddedInner{}
			}
			return v
		},
		read: func(p any) (int32, int32, bool) {
			v := p.(*withNilEmbedPtr)
			if v.EmbeddedInner == nil {
				return 0, v.C, false
			}
			return v.A, v.C, true
		},
	}, {
		label: "unexported embed type (*unexportedInner)",
		fresh: func(alloc bool) any {
			v := &withUnexportedEmbedPtr{}
			if alloc {
				v.unexportedInner = &unexportedInner{}
			}
			return v
		},
		read: func(p any) (int32, int32, bool) {
			v := p.(*withUnexportedEmbedPtr)
			if v.unexportedInner == nil {
				return 0, v.C, false
			}
			return v.A, v.C, true
		},
	}}

	type route struct {
		label string
		site  string // must be a key of embedIndexSites
		wantA int32  // 7 from the wire, 5 from a schema default
		run   func(dst any) error
	}
	routes := []route{{
		"binary, compiled record", "unsafe.go:deserRecordFast", 7,
		func(dst any) error { _, e := full.Decode(binFull, dst); return e },
	}, {
		"JSON, key present", "json_decode.go:jsonDecoder.decodeRecordStruct", 7,
		func(dst any) error { return full.DecodeJSON([]byte(`{"a":7,"c":3}`), dst) },
	}, {
		"JSON, key absent (default fill)", "json_decode.go:jsonDecoder.decodeRecordStruct", 5,
		func(dst any) error { return withDefault.DecodeJSON([]byte(`{"c":3}`), dst) },
	}, {
		// The tagged form decodes and its object does not close, so the
		// fields it wrote are zeroed and the bare form decodes the object.
		"JSON, a tagged union form that does not close", "json_decode.go:jsonDecoder.undoTagged", 7,
		func(dst any) error { return unionOfR.DecodeJSON([]byte(`{"R":{"a":1,"c":2},"a":7,"c":3}`), dst) },
	}, {
		"resolved, writer op", "resolve.go:resolvedRecord.deserStruct", 7,
		func(dst any) error { _, e := resolvedWire.Decode(binWide, dst); return e },
	}, {
		"resolved, reader default", "resolve.go:resolvedRecord.deserStruct", 5,
		func(dst any) error { _, e := resolvedDflt.Decode(binThin, dst); return e },
	}}
	for _, r := range routes {
		if _, ok := embedIndexSites[r.site]; !ok {
			t.Fatalf("route %q names site %q, which is not in embedIndexSites", r.label, r.site)
		}
	}

	var accepted, rejected int
	for _, tg := range targets {
		for _, alloc := range []bool{false, true} {
			occ := "nil embed"
			if alloc {
				occ = "pre-allocated embed"
			}

			// The oracle runs on the identical Go shape, one document carrying the
			// same two values under encoding/json's own field names.
			oracleDst := tg.fresh(alloc)
			oracleErr := json.Unmarshal([]byte(`{"A":7,"C":3}`), oracleDst)
			wantReject := oracleErr != nil
			if wantReject {
				rejected++
			} else {
				accepted++
			}

			for _, r := range routes {
				t.Run(fmt.Sprintf("%s/%s/%s", tg.label, occ, r.label), func(t *testing.T) {
					dst := tg.fresh(alloc)
					err := func() (err error) {
						defer func() {
							if p := recover(); p != nil {
								t.Fatalf("PANICKED where encoding/json returns %v: %v", oracleErr, p)
							}
						}()
						return r.run(dst)
					}()
					if wantReject {
						if err == nil {
							t.Fatalf("accepted a shape encoding/json refuses (%v)", oracleErr)
						}
						if !strings.Contains(err.Error(), "unexported embedded pointer") {
							t.Errorf("error must name what refused it, got: %v", err)
						}
						return
					}
					if err != nil {
						t.Fatalf("refused a shape encoding/json accepts: %v", err)
					}
					a, c, set := tg.read(dst)
					if !set {
						t.Fatalf("decode left the embedded pointer nil")
					}
					if a != r.wantA || c != 3 {
						t.Fatalf("promoted a=%d c=%d, want a=%d c=3", a, c, r.wantA)
					}
				})
			}
		}
	}
	// A matrix whose oracle answers the same way in every cell is measuring
	// nothing. The exportedness axis must actually split the verdict.
	if accepted == 0 || rejected == 0 {
		t.Fatalf("oracle never split: %d accepting cells, %d rejecting — the exportedness axis is not being exercised", accepted, rejected)
	}

	// Encode: fieldByIndexZero never needs to set the embed, so a nil one is read
	// as zero whatever its exportedness, on all three encode routes, which must
	// agree with the all-zero map twin.
	zeroImage := mustEnc(full, map[string]any{"a": int32(0), "c": int32(0)})
	zeroJSON, err := full.EncodeJSON(map[string]any{"a": int32(0), "c": int32(0)})
	if err != nil {
		t.Fatalf("encoding the all-zero JSON twin: %v", err)
	}
	// deep has the record in a union of records, so that pick looks
	// at the value first.
	deep := MustParse(strings.Repeat(`{"type":"array","items":`, 5) + `["null",{"type":"record","name":"Other","fields":[{"name":"a","type":"int"},{"name":"c","type":"string"}]},` + full.String() + `]` + strings.Repeat("}", 5))
	nest := func(v any) any {
		for range 5 {
			v = []any{v}
		}
		return v
	}
	for _, tg := range targets {
		nilV := tg.fresh(false)
		for _, c := range []struct {
			label, site string
			enc         func() ([]byte, error)
			want        []byte
		}{
			{"binary, compiled record", "unsafe.go:serRecordFast",
				func() ([]byte, error) { return full.AppendEncode(nil, nilV) }, zeroImage},
			{"binary, reflect path (non-addressable)", "ser.go:serRecord.ser",
				func() ([]byte, error) { return full.AppendEncode(nil, reflect.ValueOf(nilV).Elem().Interface()) }, zeroImage},
			{"JSON", "json_codec.go:appendAvroJSONRecord",
				func() ([]byte, error) { return full.EncodeJSON(nilV) }, zeroJSON},
			{"binary, in a union of records", "ser.go:serRecord.value",
				func() ([]byte, error) { return deep.Encode(nest(nilV)) }, mustEnc(deep, nest(map[string]any{"a": int32(0), "c": int32(0)}))},
		} {
			t.Run(fmt.Sprintf("%s/nil embed/encode %s", tg.label, c.label), func(t *testing.T) {
				if _, ok := embedIndexSites[c.site]; !ok {
					t.Fatalf("encode route names site %q, which is not in embedIndexSites", c.site)
				}
				got, err := func() (b []byte, err error) {
					defer func() {
						if p := recover(); p != nil {
							t.Fatalf("PANICKED encoding a nil embedded pointer: %v", p)
						}
					}()
					return c.enc()
				}()
				if err != nil {
					t.Fatalf("encoding a nil embedded pointer: %v", err)
				}
				if !bytes.Equal(got, c.want) {
					t.Fatalf("nil embed encoded as %q, want the all-zero image %q", got, c.want)
				}
			})
		}
	}
}

// The route inventory must be derived, not listed. A new fieldByIndex /
// fieldByIndexZero call site is a new route through the embedded-pointer class,
// and one landing without a cell in TestMatrix_NilEmbedPointerRouteAgreement is
// exactly how four of the five decode sites came to be unreachable by the whole
// suite. The guard fails in both directions, an unlisted site appearing and a
// listed site going away, so it can neither let a new member ship unexercised
// nor go stale after a removal.
func TestInvariant_EveryFieldByIndexSiteHasARouteCell(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read package dir: %v", err)
	}
	found := map[string]int{}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), e.Name(), nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", e.Name(), err)
		}
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			name := fd.Name.Name
			if fd.Recv != nil && len(fd.Recv.List) == 1 {
				rt := fd.Recv.List[0].Type
				if star, ok := rt.(*ast.StarExpr); ok {
					rt = star.X
				}
				if id, ok := rt.(*ast.Ident); ok {
					name = id.Name + "." + name
				}
			}
			ast.Inspect(fd.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				id, ok := call.Fun.(*ast.Ident)
				if !ok {
					return true
				}
				if id.Name == "fieldByIndex" || id.Name == "fieldByIndexZero" {
					found[e.Name()+":"+name]++
				}
				return true
			})
		}
	}

	for site, n := range found {
		switch want, ok := embedIndexSites[site]; {
		case !ok:
			t.Errorf("%s calls fieldByIndex/fieldByIndexZero %d time(s) but has no route cell — "+
				"add it to embedIndexSites and drive it from TestMatrix_NilEmbedPointerRouteAgreement", site, n)
		case want != n:
			t.Errorf("%s has %d call(s), embedIndexSites claims %d — the extra call is a route with no cell", site, n, want)
		}
	}
	for site := range embedIndexSites {
		if _, ok := found[site]; !ok {
			t.Errorf("embedIndexSites lists %s, which no longer calls fieldByIndex/fieldByIndexZero — "+
				"the table is stale and its cell is measuring nothing", site)
		}
	}
}

// roundTripWinners proves, through the real Encode/Decode path (which consumes
// typeFieldMapping in ser.go / deser.go), that encode reads the winning field
// and decode writes it, never a shadowed loser. For each name it sets the
// winner to a sentinel and every loser to a distinct decoy; encode-then-decode-
// to-map must yield the sentinel, so encode read the winner. Then it encodes a
// known map and decodes into a fresh struct: the winner must hold the value and
// every loser must stay zero, so decode wrote the winner.
func roundTripWinners(t *testing.T, sh genShape, s *Schema, or oracleResult) {
	t.Helper()
	src := reflect.New(sh.t)
	allocPointers(src.Elem())
	sentinel := map[string]int32{}
	k := int32(0)
	for _, n := range or.names {
		k++
		sentinel[n] = 1000 + k
		decoy := int32(0)
		for _, c := range or.cands[n] {
			if reflect.DeepEqual(c.index, or.winner[n]) {
				setLeafInt(src.Elem(), c.index, sentinel[n])
			} else {
				decoy--
				setLeafInt(src.Elem(), c.index, -100+decoy)
			}
		}
	}
	data, err := s.AppendEncode(nil, src.Interface())
	if err != nil {
		t.Fatalf("%s: encode: %v", sh.label, err)
	}
	var out map[string]any
	if _, err := s.Decode(data, &out); err != nil {
		t.Fatalf("%s: decode-to-map: %v", sh.label, err)
	}
	for _, n := range or.names {
		if got, _ := out[n].(int32); got != sentinel[n] {
			t.Fatalf("%s: encode read a non-winner for %q: got %v want %d (winner index %v)",
				sh.label, n, out[n], sentinel[n], or.winner[n])
		}
	}

	wireVals := map[string]int32{}
	wm := map[string]any{}
	for i, n := range or.names {
		wireVals[n] = 2000 + int32(i)
		wm[n] = wireVals[n]
	}
	wire, err := s.AppendEncode(nil, wm)
	if err != nil {
		t.Fatalf("%s: encode map: %v", sh.label, err)
	}
	dst := reflect.New(sh.t)
	if _, err := s.Decode(wire, dst.Interface()); err != nil {
		t.Fatalf("%s: decode into struct: %v", sh.label, err)
	}
	for _, n := range or.names {
		for _, c := range or.cands[n] {
			got := readLeafInt(dst.Elem(), c.index)
			if reflect.DeepEqual(c.index, or.winner[n]) {
				if got != wireVals[n] {
					t.Fatalf("%s: decode did not write winner %q@%v: got %d want %d", sh.label, n, c.index, got, wireVals[n])
				}
			} else if got != 0 {
				t.Fatalf("%s: decode wrote a non-winner %q@%v: got %d want 0", sh.label, n, c.index, got)
			}
		}
	}
}

func ambigNames(or oracleResult) []string {
	var a []string
	for n := range or.ambiguous {
		a = append(a, n)
	}
	sort.Strings(a)
	return a
}

func firstAmbig(or oracleResult) string { return ambigNames(or)[0] }

func restrict(or oracleResult, names []string) oracleResult {
	r := oracleResult{winner: map[string][]int{}, ambiguous: map[string]bool{}, cands: map[string][]oracleCand{}}
	for _, n := range names {
		r.names = append(r.names, n)
		r.winner[n] = or.winner[n]
		r.cands[n] = or.cands[n]
	}
	return r
}

func sortedKeys(m map[string][]int) []string {
	var k []string
	for s := range m {
		k = append(k, s)
	}
	sort.Strings(k)
	return k
}

// ---- neutering record (non-vacuity proof) ----------------------------------
//
// This net is proven to fail when each Family-5 fix is reverted in the
// production walkers. Measured over the 16000 generated structural shapes with a
// temporary count-don't-fatal harness. With both fixes intact all four counts
// are 0.
//
//	NEUTER-1  Remove `defer delete(visited, t)` from both walkers (revert
//	          6ce8257, restoring the marked-forever visited map):
//	            collectFields wrong-winner ......... 200 shapes (100 inline)
//	            collectFields accepted-ambiguous ... 304 shapes
//	            typeFieldMapping mirrors both (200 / 304)
//	          A type reached through two embed paths has its shallow occurrence
//	          pruned, so the deeper field wins (caught by FieldByName on the
//	          embed shapes and by oracleResolve on the inline shapes, where
//	          FieldByName does not apply, hence the 100 inline reds), and a
//	          diamond's second arm is pruned, so the collision is silently
//	          first-won instead of flagged ambiguous.
//
//	NEUTER-2  Drop the equal-depth `ambiguous[...]` mark in both walkers (revert
//	          692b039 + a1c4b25), restoring silent first-win:
//	            collectFields accepted-ambiguous ... 912 shapes
//	            typeFieldMapping accepted-ambiguous  912 names
//	          912 == the net's own ambiguity-rejection count, i.e. every
//	          ambiguous cell goes red.

// ---------- embed_shape_tagedge_test.go ----------

// ===========================================================================
// The tag-edge half of the generative net: malformed / edge struct tags.
//
// SchemaFor's parser is strict. It rejects inline-on-non-struct, inline with an
// explicit name, a decimal tag with trailing junk, a "-" skip carrying options,
// an unknown option, a default overflowing the field's narrow integer kind, a
// logical type on an incompatible Go type, an empty alias list. The runtime
// field-mapper is lenient: it needs only name, inline, and omitzero, ignores
// the rest, and on an unbalanced-bracket tag falls back to a naive split, so
// the runtime never newly errors on a tag a hand-written-schema user already
// relies on.
//
// That strict/lenient split is the tag-dimension analog of the eager/lazy
// ambiguity split, and it is safe only as long as it never becomes a
// both-succeed-disagree. The two walkers share splitTag's tokenization and
// extract name/inline/omitzero with identical logic, so whenever SchemaFor
// builds a field the runtime must map the same name to the same Go field. This
// family proves that across defect x placement. Where collectFields succeeds,
// typeFieldMapping agrees on every name and the documented verdict is pinned.
// Where collectFields rejects, the runtime is asserted non-corrupting: it
// errors loudly or maps a syntactically-valid name to a real field, never
// silently picks a contradictory winner.
// ===========================================================================

type GUUID [16]byte

func ratType() reflect.Type { return reflect.TypeFor[*big.Rat]() }

// a valid struct to attach an (invalid) inline+name to.
func innerNamedStruct() reflect.Type {
	return reflect.StructOf([]reflect.StructField{
		{Name: "A", Type: reflect.TypeFor[int32](), Tag: `avro:"a"`},
	})
}

type tagDefect struct {
	label       string
	field       reflect.StructField
	schemaForOK bool     // does the full SchemaFor pipeline accept it?
	probes      []string // names a user might reference; typeFieldMapping must stay non-corrupting
}

func tagDefects() []tagDefect {
	i32 := reflect.TypeFor[int32]()
	i8 := reflect.TypeFor[int8]()
	str := reflect.TypeFor[string]()
	return []tagDefect{
		// --- rejected by the strict tag parser (collectFields errors) ---
		{"inline-on-nonstruct", reflect.StructField{Name: "F", Type: i32, Tag: `avro:",inline"`}, false, []string{"F"}},
		{"inline-with-name", reflect.StructField{Name: "F", Type: innerNamedStruct(), Tag: `avro:"foo,inline"`}, false, []string{"foo", "a"}},
		{"decimal-trailing-junk", reflect.StructField{Name: "F", Type: ratType(), Tag: `avro:"f,decimal(9,2,3)"`}, false, []string{"f"}},
		{"dash-with-options", reflect.StructField{Name: "F", Type: i32, Tag: `avro:"-,omitzero"`}, false, []string{"-", "F"}},
		{"unknown-option", reflect.StructField{Name: "F", Type: i32, Tag: `avro:"f,bogus"`}, false, []string{"f"}},
		{"empty-alias-bracket", reflect.StructField{Name: "F", Type: i32, Tag: `avro:"f,alias=[]"`}, false, []string{"f"}},
		// The runtime mapper keeps the name before the first comma.
		{"unbalanced-close-paren", reflect.StructField{Name: "F", Type: i32, Tag: `avro:"f,x)"`}, false, []string{"f"}},
		// --- parsed fine, rejected later by inferField/inferType (collectFields succeeds) ---
		{"narrow-int-default-overflow", reflect.StructField{Name: "F", Type: i8, Tag: `avro:"f,default=9999"`}, false, []string{"f"}},
		{"uuid-on-wrong-kind", reflect.StructField{Name: "F", Type: i32, Tag: `avro:",uuid"`}, false, []string{"F"}},
		{"decimal-on-non-bigrat", reflect.StructField{Name: "F", Type: i32, Tag: `avro:"f,decimal(9,2)"`}, false, []string{"f"}},
		// --- valid controls: both walkers succeed and must agree ---
		{"valid-omitzero", reflect.StructField{Name: "F", Type: i32, Tag: `avro:"f,omitzero"`}, true, []string{"f"}},
		{"valid-alias", reflect.StructField{Name: "F", Type: i32, Tag: `avro:"f,alias=old"`}, true, []string{"f"}},
		{"valid-alias-list", reflect.StructField{Name: "F", Type: i32, Tag: `avro:"f,alias=[old,older]"`}, true, []string{"f"}},
		{"valid-decimal", reflect.StructField{Name: "F", Type: ratType(), Tag: `avro:"f,decimal(9,2)"`}, true, []string{"f"}},
		{"valid-uuid-on-string", reflect.StructField{Name: "F", Type: str, Tag: `avro:"f,uuid"`}, true, []string{"f"}},
		{"valid-narrow-int-default-ok", reflect.StructField{Name: "F", Type: i8, Tag: `avro:"f,default=5"`}, true, []string{"f"}},
	}
}

type tagEdgeShape struct {
	label       string
	t           reflect.Type
	schemaForOK bool
	probes      []string
}

// genTagEdgeShapes crosses every defect with three placements: the defect field
// alone; alongside a clean sibling, where the defect must not poison the clean
// field's mapping; and nested one level inside an inlined struct, where the
// parse path must behave identically at depth.
func genTagEdgeShapes() []tagEdgeShape {
	keep := reflect.StructField{Name: "Keep", Type: reflect.TypeFor[int32](), Tag: `avro:"keep"`}
	var shapes []tagEdgeShape
	for _, d := range tagDefects() {
		// alone
		shapes = append(shapes, tagEdgeShape{
			label: d.label + "/alone", schemaForOK: d.schemaForOK, probes: d.probes,
			t: reflect.StructOf([]reflect.StructField{d.field}),
		})
		// with a clean sibling
		shapes = append(shapes, tagEdgeShape{
			label: d.label + "/with-keep", schemaForOK: d.schemaForOK, probes: append([]string{"keep"}, d.probes...),
			t: reflect.StructOf([]reflect.StructField{d.field, keep}),
		})
		// nested one level inside an inlined wrapper
		inner := reflect.StructOf([]reflect.StructField{d.field})
		shapes = append(shapes, tagEdgeShape{
			label: d.label + "/nested-inline", schemaForOK: d.schemaForOK, probes: d.probes,
			t: reflect.StructOf([]reflect.StructField{
				{Name: "Wrap", Type: inner, Tag: `avro:",inline"`},
			}),
		})
	}
	return shapes
}

func TestGenerative_TagEdgeWalkerAgreement(t *testing.T) {
	shapes := genTagEdgeShapes()
	var verdictPins, twoWalkerAgreements, nonCorruptionProbes, bothSucceedDisagree int

	for _, sh := range shapes {
		// (1) SchemaFor verdict pin (independent: the documented accept/reject).
		_, sfErr := schemaForType(sh.t, WithName("R"))
		if (sfErr == nil) != sh.schemaForOK {
			t.Fatalf("%s: SchemaFor verdict mismatch: got err=%v, want accept=%v", sh.label, sfErr, sh.schemaForOK)
		}
		verdictPins++

		cf, cfErr := collectFields(sh.t, make(map[reflect.Type]bool))
		if cfErr == nil {
			// (2) Two-walker agreement: every field collectFields produced must
			// map to the same Go field under typeFieldMapping. A both-succeed-
			// disagree here is a Family-5 divergence.
			for _, f := range cf {
				m, err := typeFieldMapping([]string{f.name}, nil, sh.t)
				if err != nil {
					bothSucceedDisagree++
					t.Fatalf("%s: collectFields produced field %q@%v but typeFieldMapping rejected it: %v",
						sh.label, f.name, f.index, err)
				}
				if !reflect.DeepEqual(m.indices[0], f.index) {
					bothSucceedDisagree++
					t.Fatalf("%s: BOTH-SUCCEED-DISAGREE on %q: collectFields=%v typeFieldMapping=%v",
						sh.label, f.name, f.index, m.indices[0])
				}
				twoWalkerAgreements++
			}
		}

		// (3) Non-corruption: probing any name on the runtime mapper must either
		// error loudly (missing or ambiguous) or return a valid, in-bounds field
		// index. FieldByIndex must land on a real field, never a panic, never a
		// path that does not exist in the type.
		for _, p := range sh.probes {
			m, err := typeFieldMapping([]string{p}, nil, sh.t)
			if err != nil {
				nonCorruptionProbes++
				continue
			}
			assertValidIndex(t, sh.label, p, sh.t, m.indices[0])
			nonCorruptionProbes++
		}
	}

	if bothSucceedDisagree != 0 {
		t.Fatalf("found %d both-succeed-disagree tag divergences", bothSucceedDisagree)
	}
	t.Logf("tag-edge net: %d shapes | %d verdict pins | %d two-walker agreements | %d non-corruption probes | 0 both-succeed-disagree",
		len(shapes), verdictPins, twoWalkerAgreements, nonCorruptionProbes)
}

// assertValidIndex confirms an index path returned by the runtime mapper points
// at a real field of t, navigating embeds and pointers, so a "successful"
// mapping can never be a fabricated or out-of-bounds path.
func assertValidIndex(t *testing.T, label, name string, typ reflect.Type, index []int) {
	t.Helper()
	cur := typ
	for _, i := range index {
		for cur.Kind() == reflect.Pointer {
			cur = cur.Elem()
		}
		if cur.Kind() != reflect.Struct || i >= cur.NumField() {
			t.Fatalf("%s: typeFieldMapping(%q) returned invalid index %v (overran %s)", label, name, index, cur)
		}
		cur = cur.Field(i).Type
	}
}

// TestGenerative_UUIDPlainDedup pins the resolved-schema corner the task names.
// The same [16]byte Go type used once ,uuid-tagged and once plain is two
// distinct Avro fixed types, since they differ by logicalType. So we must emit
// both definitions (the name-guarded seen[t] dedup must not collapse them), the
// schema must Parse, and the runtime mapper must round-trip both fields to
// their distinct Go fields. Crossed over field order, so neither "first
// occurrence defines" path is privileged.
func TestGenerative_UUIDPlainDedup(t *testing.T) {
	u16 := reflect.TypeFor[GUUID]()
	uuidField := reflect.StructField{Name: "U", Type: u16, Tag: `avro:"u,uuid"`}
	plainField := reflect.StructField{Name: "P", Type: u16, Tag: `avro:"p"`}

	for _, order := range [][]reflect.StructField{
		{uuidField, plainField},
		{plainField, uuidField},
	} {
		st := reflect.StructOf(order)
		s, err := schemaForType(st, WithName("R"))
		if err != nil {
			t.Fatalf("order %v: uuid/plain dedup must build a schema: %v", fieldNamesOf(st), err)
		}
		// Two-walker agreement on both names.
		cf, err := collectFields(st, make(map[reflect.Type]bool))
		if err != nil {
			t.Fatalf("order %v: collectFields: %v", fieldNamesOf(st), err)
		}
		for _, f := range cf {
			m, err := typeFieldMapping([]string{f.name}, nil, st)
			if err != nil || !reflect.DeepEqual(m.indices[0], f.index) {
				t.Fatalf("order %v: walker disagree on %q: cf=%v tfm=%v err=%v", fieldNamesOf(st), f.name, f.index, m, err)
			}
		}
		// Round-trip: distinct 16-byte values land in their distinct fields.
		pv := reflect.New(st)
		var a, b GUUID
		for i := range a {
			a[i] = byte(i)
			b[i] = byte(255 - i)
		}
		setUUIDField(pv.Elem(), "u", "U", a)
		setUUIDField(pv.Elem(), "p", "P", b)
		_ = cf
		data, err := s.AppendEncode(nil, pv.Interface())
		if err != nil {
			t.Fatalf("order %v: encode: %v", fieldNamesOf(st), err)
		}
		dst := reflect.New(st)
		if _, err := s.Decode(data, dst.Interface()); err != nil {
			t.Fatalf("order %v: decode: %v", fieldNamesOf(st), err)
		}
		gotU := dst.Elem().FieldByName("U").Interface().(GUUID)
		gotP := dst.Elem().FieldByName("P").Interface().(GUUID)
		if gotU != a {
			t.Fatalf("order %v: uuid field round-trip: got %v want %v", fieldNamesOf(st), gotU, a)
		}
		if gotP != b {
			t.Fatalf("order %v: plain field round-trip: got %v want %v", fieldNamesOf(st), gotP, b)
		}
	}
}

func setUUIDField(structVal reflect.Value, _ string, goName string, v GUUID) {
	structVal.FieldByName(goName).Set(reflect.ValueOf(v))
}

func fieldNamesOf(t reflect.Type) []string {
	var n []string
	for i := 0; i < t.NumField(); i++ {
		n = append(n, fmt.Sprintf("%s(%s)", t.Field(i).Name, t.Field(i).Tag))
	}
	return n
}

// ---------- embed_diamond_cost_test.go ----------

// The reflect collectors' cost is a product, and only one of its factors was
// ever driven.
//
// walkPromotedFields, the one struct walk behind SchemaFor and behind a record
// decode/encode, marks the type it is descending per path and unmarks on the
// way out. That is correct for embed cycles and
// deliberate: a type reached through two sibling embed paths has to be
// collected at each occurrence, so the shallower one reaches the
// shallowest-wins dedup and a type genuinely inlined twice surfaces as the
// duplicate-field collision it is. The consequence is that a Go type graph
// which is a DAG is re-descended once per path, and a diamond of embeds has
// 2^depth of them.
//
// That is a cost, not a bug: the carrier is a Go type fixed at compile time, so
// nothing an attacker sends can grow it. What made it worth a permanent cell is
// that the ruling closing it rested on the two callers being equivalent, and
// they are not. The cost is paths-through-the-embed-DAG x calls, and the second
// factor differs. typeFieldMapping's result is memoized per reflect.Type in a
// sync.Map, so a decode pays the walk once; collectFields has no memo, so
// every SchemaFor call re-pays it in full. Driving depth alone cannot see that.
//
// Sibling-embed diamond: T_k embeds A_k and B_k, both embedding T_{k+1}, so T1
// reaches the leaf by 2^depth distinct paths while the type graph is linear in
// the depth. The leaf is empty, so the type is accepted and the walk runs to
// completion rather than stopping at a duplicate-field error.
type embedDiamondLeaf struct{}

type T13 = embedDiamondLeaf
type A12 struct{ T13 }
type B12 struct{ T13 }
type T12 struct {
	A12
	B12
}
type A11 struct{ T12 }
type B11 struct{ T12 }
type T11 struct {
	A11
	B11
}
type A10 struct{ T11 }
type B10 struct{ T11 }
type T10 struct {
	A10
	B10
}
type A9 struct{ T10 }
type B9 struct{ T10 }
type T9 struct {
	A9
	B9
}
type A8 struct{ T9 }
type B8 struct{ T9 }
type T8 struct {
	A8
	B8
}
type A7 struct{ T8 }
type B7 struct{ T8 }
type T7 struct {
	A7
	B7
}
type A6 struct{ T7 }
type B6 struct{ T7 }
type T6 struct {
	A6
	B6
}
type A5 struct{ T6 }
type B5 struct{ T6 }
type T5 struct {
	A5
	B5
}
type A4 struct{ T5 }
type B4 struct{ T5 }
type T4 struct {
	A4
	B4
}
type A3 struct{ T4 }
type B3 struct{ T4 }
type T3 struct {
	A3
	B3
}
type A2 struct{ T3 }
type B2 struct{ T3 }
type T2 struct {
	A2
	B2
}
type A1 struct{ T2 }
type B1 struct{ T2 }
type T1 struct {
	A1
	B1
}

// TestInvariant_EmbedDiamondCostFactors drives both factors of the reflect
// collectors, sibling-embed DAG depth and repeated calls at one depth, and
// asserts that every combination still produces an answer.
//
// The two factors are here because they are the two axes the collectors respond
// to differently. The decode mapping is memoized per reflect.Type
// (deserRecord.fast holds the compiled unsafe path and is consulted first,
// typeFieldMapping's sync.Map holds the field mapping behind it), while
// SchemaFor's collector re-walks on every call. A cell driving depth alone
// would exercise only the axis they agree on.
//
// What it no longer does is assert that the second decode is *cheaper* than the
// first. That was a wall-clock comparison, and the caches it credited cannot be
// distinguished from their absence except by a clock or by reaching into the
// cache itself. Both calls still run, so both the cold and the warm path are
// exercised. Which one served the second call is not asserted here.
func TestInvariant_EmbedDiamondCostFactors(t *testing.T) {
	depths := costFactorValues(t, "TestInvariant_EmbedDiamondCostFactors")
	if len(depths) < 2 {
		t.Fatalf("need two depths, row gives %v", depths)
	}
	// The row's two values are the depths the two concrete types carry. The types
	// cannot be indexed by a variable, so the mapping is stated here and
	// asserted rather than assumed.
	const shallowDepth, deepDepth = 8, 12
	if depths[0] != shallowDepth || depths[1] != deepDepth {
		t.Fatalf("row drives %v but the declared types carry depths %d and %d — the row and the types disagree",
			depths, shallowDepth, deepDepth)
	}

	// Factor 1: paths. T5 is depth 8, T1 is depth 12, so 16x the paths.
	wantAccept(t, fmt.Sprintf("SchemaFor/depth=%d", shallowDepth), func() error {
		_, err := SchemaFor[T5]()
		return err
	})
	wantAccept(t, fmt.Sprintf("SchemaFor/depth=%d", deepDepth), func() error {
		_, err := SchemaFor[T1]()
		return err
	})

	// Factor 2: calls, on the SchemaFor collector. Each call re-pays the walk,
	// since there is no memo, which is the documented cost. What must hold is
	// that a repeated call still answers, so a cache keyed on something that is
	// not the type cannot start returning the wrong schema or failing outright.
	for i := range 3 {
		wantAccept(t, fmt.Sprintf("SchemaFor/call=%d", i), func() error {
			_, err := SchemaFor[T1]()
			return err
		})
	}

	// Factor 2 again, on the decode collector. The first decode compiles the
	// unsafe path and the field mapping, and the second must be served by them,
	// so both calls run and both must decode.
	s := mustSchemaFor[T1](t)
	wire := mustEncode(t, s, T1{})
	var out T1
	wantAccept(t, "Decode/first", func() error {
		_, err := s.Decode(wire, &out)
		return err
	})
	wantAccept(t, "Decode/second", func() error {
		_, err := s.Decode(wire, &out)
		return err
	})
}

// ---------- repeated_embed_test.go ----------

// TestRegression_EmbedCycleStillTerminates confirms the per-path fix did not
// reintroduce infinite recursion. A self-referential embed, a pointer to the
// same type, must still map cleanly: the cycle revisits a type while it is on
// the current path, which the per-path visited set still prunes.
func TestRegression_EmbedCycleStillTerminates(t *testing.T) {
	type Node struct {
		*Node       // embedded self-pointer (cycle)
		V     int32 `avro:"v"`
	}
	s := MustParse(`{"type":"record","name":"N","fields":[{"name":"v","type":"int"}]}`)
	data, err := s.AppendEncode(nil, &Node{V: 7})
	if err != nil {
		t.Fatalf("encode cyclic-embed type: %v", err)
	}
	var n Node
	if _, err := s.Decode(data, &n); err != nil {
		t.Fatalf("decode cyclic-embed type: %v", err)
	}
	if n.V != 7 {
		t.Fatalf("cyclic-embed round-trip: V=%d, want 7", n.V)
	}
}
