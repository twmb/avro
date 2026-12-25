package avro

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"iter"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unicode"
	"unsafe"
)

// Schema is a compiled Avro schema. Create one with [Parse] or [MustParse],
// then use [Schema.Encode] / [Schema.Decode] to convert between Go values and
// Avro binary. A Schema is safe for concurrent use.
type Schema struct {
	ser   serfn
	deser deserfn

	c    aschema     // canonical form, used for fingerprinting and schema comparison
	node *schemaNode // full metadata tree (aliases, defaults, etc.) for schema introspection and evolution
	full string      // original schema JSON, returned by String()

	// danglingText reports that full names a type it does not define. A
	// SchemaCache keeps such text where the text it rebuilds fails to parse or
	// binds a reference to another type. ocf refuses to write a header with
	// such text, since no reader could parse it.
	danglingText bool

	// parsed reports that Parse made this schema, so full alone describes what
	// it decodes. ocf asks before it trusts a schema for a header by its text.
	parsed bool

	// soe is the single-object encoding header: the 2-byte magic and the
	// little-endian CRC-64-AVRO fingerprint of the canonical form. It is
	// computed on first use by soeHeader, never at parse, since hashing was
	// up to a third of Parse. Read it only through soeHeader; a bare read
	// races with a concurrent first use. The header is a function of c, so a
	// site adopting another schema's canonical form adopts its header too.
	soeHashed atomic.Bool
	soeOnce   sync.Once
	soe       [10]byte

	// resolveWriter is the writer schema, set by Resolve when the writer and
	// reader differ. DecodeJSON uses it to apply writer-to-reader resolution
	// to writer-shaped JSON, and DecodeSingleObject uses it to accept a
	// message with the writer's fingerprint. nil means not resolved.
	resolveWriter *Schema

	// resolveReader is the reader schema, set by Resolve with resolveWriter.
	// This schema encodes what resolveReader encodes and decodes what
	// resolveWriter encodes. Resolve replaces a resolved argument with its
	// resolveReader, and DecodeSingleObject decodes a message with the
	// reader's fingerprint through it.
	resolveReader *Schema

	// resolveWriterRaw is a custom-free view of the writer, used only by
	// decodeJSONResolved to round-trip writer JSON into writer binary. That
	// intermediate must hold raw Avro-native values: a writer CustomType's
	// Decode would produce Go-domain values the re-encode cannot invert.
	// nil when the writer has no custom types, and decodeJSONResolved then
	// uses resolveWriter.
	resolveWriterRaw func() (*Schema, error)

	// Per-schema custom type overlay. Keyed by *schemaNode so we do not
	// mutate the shared node: different schemas parsed with different
	// custom types get different overlays.
	custom map[*schemaNode]*customWiring

	// customBaked reports custom-conversion effects reachable through this
	// schema's node tree even when the custom overlay above is empty: a
	// reference to a SchemaCache-inherited named type whose defining parse
	// wired custom types carries them inside the inherited ser/deser.
	// Resolve builds its custom-free writer view whenever either is set.
	customBaked bool

	// slabFree marks a schema whose compiled deser never needs the per-call
	// slab: a scalar leaf kind with no custom-decoder wiring. Decode then
	// passes a nil slab, so scalar decodes stay allocation-free even when GC
	// has drained the pool. false is the safe default.
	slabFree bool

	// zeroByteSkip skips a value of the schema, and is nil unless the schema
	// has an array of zero-byte items. AppendEncode runs it over what it
	// wrote, to count those items as Decode counts them.
	zeroByteSkip skipfn
}

// customWiring bundles the per-node custom-type artifacts. We allocate one
// per node matching at least one registered CustomType, and populate each
// slot independently based on which callbacks you provided.
type customWiring struct {
	// encode wraps your CustomType.Encode chain and runs before the
	// built-in serializer. nil if no encoders matched, or if every
	// matching CustomType had Encode == nil.
	encode func(reflect.Value) (reflect.Value, error)
	// decoders is the CustomType.Decode callback chain. We run it after
	// the built-in deserializer produces the raw Avro-native value. nil
	// if no decoders matched.
	decoders []func(any, *SchemaNode) (any, error)
	// sn is the public *SchemaNode we pass to the encode and decoder
	// callbacks. Built once at parse time and reused across calls.
	// Always populated when the wiring is non-nil.
	sn *SchemaNode
	// suppressLogical mirrors the binary decoder-suppression decision
	// (hasMatchingCustomType) so the JSON decode wrapper feeds the custom
	// decoder the same raw-vs-enriched value the binary path does. False
	// for wildcard CustomTypes (empty LogicalType and AvroType), which the
	// binary gate excludes: they must receive the enriched logical value.
	// Carried here so resolved nodes (resolve.go) reuse the parse-time
	// decision without re-running the gate.
	suppressLogical bool
	// encodeSuppresses mirrors the binary encoder-suppression decision
	// (hasMatchingCustomTypeWithEncode): the JSON logical encode arms skip
	// the built-in coercion iff the binary build replaced the logical
	// serializer with the base one, which is iff a non-wildcard matching
	// CustomType has an Encode. The runtime proxy custom[node].encode != nil
	// would wrongly skip the arm for a wildcard with Encode.
	encodeSuppresses bool
	// goTypes is the GoType of each matching CustomType with a Decode: what
	// a value of the node decodes to besides its Avro-native value. A union
	// with the node as a branch replaces a value of one of these types when
	// another branch arrives.
	goTypes []reflect.Type
	// encodeTypes is the GoType of each matching CustomType with an Encode.
	encodeTypes []reflect.Type
}

// schemaNode preserves full schema metadata that canonical form strips:
// aliases, defaults, enum defaults, and links to compiled ser/deser.
type schemaNode struct {
	kind        string        // "null","boolean","int","long","float","double","bytes","string","record","enum","array","map","fixed","union"
	name        nameKey       // named types only: the namespace and the short name
	aliases     []nameKey     // named type aliases (fully qualified)
	bareAliases []string      // aliases declared without a dot, as written (short-name match tier; see bareAliasShorts)
	logical     string        // logical type
	fields      []fieldNode   // record fields
	symbols     []string      // enum symbols
	enumDef     string        // enum default symbol
	hasEnumDef  bool          // whether enum default is specified
	items       *schemaNode   // array item type
	values      *schemaNode   // map value type
	size        int           // fixed size
	precision   int           // decimal precision
	scale       int           // decimal scale
	branches    []*schemaNode // union branches
	ser         serfn
	deser       deserfn
	decodeJSON  jsonDecodeFn // non-nil when a CustomType changes what DecodeJSON returns here
	serRecord   *serRecord
	deserRecord *deserRecord

	props    map[string]any // extra schema properties (for CustomType callbacks)
	fieldIdx map[string]int // record field name to index; built at parse time

	// zeroByteItems is set on an array whose items encode to no bytes. Then
	// EncodeJSON, as Encode does, refuses a huge slice of zero-size Go values.
	zeroByteItems bool

	// minBytes is the least number of bytes a value of this node encodes to. A
	// decoder bounds the count of an array's or a map's block by the minBytes
	// of its items or values. An array whose items have a minBytes of 0 counts
	// them against maxZeroByteItems instead. hasMinBytes is set once minBytes
	// is: setMinBytes sets both on the nodes of the parse that runs it, and
	// only reads them on a node that an earlier parse built, which a
	// SchemaCache shares. noMinBytes marks a node with no finite value, whose
	// minBytes is the stand-in 1.
	minBytes    int
	hasMinBytes bool
	noMinBytes  bool

	// tags is a union's name-to-branch lookup and symbolIdx is an enum's
	// symbol-to-ordinal lookup. Both live here, beside fieldIdx, rather than on
	// the serializer, because a per-value question has to be answerable from
	// whatever the asker holds, and the JSON codec holds a *schemaNode, never
	// a *serUnion. A table only one wire can reach is a table the other wire
	// re-derives per value by scanning the siblings, which is linear in a
	// count the schema's author chooses.
	tags      *unionTags     // union: see unionTags
	symbolIdx map[string]int // enum: symbol to ordinal; nil below enumIndexMin

	// rootLogical is the logical type a CustomType callback's SchemaNode
	// reports, the one [Schema.Root] reports here, as written; logical is
	// what we encode, decode, and match CustomTypes with.
	rootLogical string

	// full keeps the fullname once fullname builds it. A node with a nil full
	// keeps none.
	full *atomic.Pointer[string]
}

// fullname returns n's fullname, building it on first use.
func (n *schemaNode) fullname() string {
	if n.full == nil {
		return n.name.fullname()
	}
	if p := n.full.Load(); p != nil {
		return *p
	}
	s := n.name.fullname()
	n.full.Store(&s)
	return s
}

// jsonDecodeFn is the per-node JSON dispatch shape we use when custom
// decoders are wired (mirrors deserfn for the binary path). nil node
// means we fall back to kind dispatch.
type jsonDecodeFn func(*jsonDecoder, reflect.Value, *schemaNode) error

type fieldNode struct {
	name    string
	nameVal reflect.Value // pre-computed for map lookups without allocation
	// aliases: schema-evolution alternate field names. Every consumer is
	// decode/resolve side: JSON decode (via node.fieldIdx, built from this
	// slice at parse time), CheckCompatibility's findWriterField (compat.go),
	// and readerFieldLookup, which both Resolve and CheckCompatibility match
	// writer fields through (resolve.go). We never consult them on encode:
	// aliases are a reader-side concept per the Avro 1.12 spec.
	aliases    []string
	node       *schemaNode
	defaultVal any
	hasDefault bool
}

type parseOptLax struct{ fn func(string) error }

func (parseOptLax) schemaOpt() {}

// WithLaxNames relaxes name validation in [Parse] and [SchemaCache.Parse],
// overriding our default of the Avro strict name regex [A-Za-z_][A-Za-z0-9_]*.
// A nil fn requires only non-empty names; otherwise we split dot-separated
// fullnames and call fn for each name component, and you return an error for
// the names you reject. In [SchemaFor], fn also sees the Go name of a generic
// type, such as "Box[int32]", which we otherwise refuse. If the type argument
// is a named type, the name has its package, as in "Box[main.Addr]", and we
// split that name at the dot too.
func WithLaxNames(fn func(string) error) SchemaOpt { return parseOptLax{fn} }

var errEmptyName = errors.New("name must be non-empty")

// JavaNaming returns an error for a name that Java's Avro library rejects,
// for use with [WithLaxNames]. A name passes when its first character is a
// letter or '_' and the rest are letters, digits, or '_', where letters and
// digits include non-ASCII ones. Java tests each UTF-16 char, so a character
// outside the Basic Multilingual Plane never passes.
func JavaNaming(name string) error {
	if name == "" {
		return errEmptyName
	}
	for i, r := range name {
		switch {
		case r > 0xFFFF:
			return fmt.Errorf("character %q is outside the Basic Multilingual Plane", r)
		case r == '_' || unicode.IsLetter(r):
		case i > 0 && unicode.IsDigit(r):
		case i == 0:
			return fmt.Errorf("first character %q is not a letter or '_'", r)
		default:
			return fmt.Errorf("character %q is not a letter, digit, or '_'", r)
		}
	}
	return nil
}

// internalReparseNames is the name validator for our own re-parses of schema
// text we produced: Resolve's custom-free writer view and SchemaCache's
// self-contained splice. The original parse already validated the names
// under your validator, so we accept everything; WithLaxNames(nil) rejected
// empty name components your fn may have accepted. Names pass through
// verbatim, so the canonical and wire bytes match a standalone parse.
var internalReparseNames = WithLaxNames(func(string) error { return nil })

// MustParse is like [Parse] but panics on error.
func MustParse(schema string, opts ...SchemaOpt) *Schema {
	s, err := Parse(schema, opts...)
	if err != nil {
		panic("avro: " + err.Error())
	}
	return s
}

// Parse parses an Avro JSON schema string and returns a compiled [*Schema].
// The input can be a primitive name (e.g. `"string"`), a JSON object
// (record, enum, array, map, fixed), or a JSON array (union). Named types
// may self-reference. We fully validate: unknown types, duplicate names,
// invalid defaults, and so on all return errors.
//
// We limit what a small schema can cost. A decimal's scale is limited to 16,384
// and its precision to 78,912, and the encoded size of a schema's defaults,
// which can fill in each other, to 16 MiB plus 32 bytes for each value and
// object key in them and the bytes of each string and key. A default that
// fills in nothing always encodes within that size. Checking the defaults
// takes one step for each schema that a value in them is tried against, such
// as each branch of a union, and the steps have the same bound.
//
// To parse schemas that reference named types from other schemas, use
// [SchemaCache].
func Parse(schema string, opts ...SchemaOpt) (*Schema, error) {
	b := &builder{
		named:      new(nameTable[*namedType]),
		sites:      make(map[*schemaNode][]*schemaNode),
		definedSet: make(map[*namedType]bool),
	}
	applySchemaOpts(b, opts)
	s, err := parse(schema, b)
	if err != nil {
		return nil, err
	}
	s.parsed = true
	return s, nil
}

func applySchemaOpts(b *builder, opts []SchemaOpt) {
	for _, o := range opts {
		switch o := o.(type) {
		case parseOptLax:
			if o.fn != nil {
				b.checkName = o.fn
			} else {
				b.checkName = func(s string) error {
					if s == "" {
						return errEmptyName
					}
					return nil
				}
			}
		case CustomType:
			if o.needsAvroType && o.AvroType == "" {
				// Validated lazily: store now, error in parse.
				// We still append so the error is reported.
			}
			b.customTypes = append(b.customTypes, o)
		}
	}
	// The custom-match walk memos exist exactly when CustomTypes are
	// registered (their consumers are all gated on len(customTypes) > 0).
	// We allocate here, before any build work and before any nest(), which
	// shares them by reference, so the whole parse sees one memo. We never
	// append to b.customTypes after this point; that is what makes the memo
	// correct (see customMatchInSubtree).
	if len(b.customTypes) > 0 {
		b.custom = make(map[*schemaNode]*customWiring)
		b.customMatch = make(map[*schemaNode]customMatchAt)
		b.overlayDone = make(map[*schemaNode]bool)
	}
}

func parse(schema string, b *builder) (*Schema, error) {
	// We bound nesting depth with a single linear scan before building. The
	// build's maxDepth guard fires per record, array, and map, but the JSON
	// bracket nesting can run deeper than that (and json.Decode has its own
	// ~10000 limit). This O(input) pre-scan rejects pathologically deep
	// input up front. (Parse itself is O(n) via parseSchemaTree: a single
	// generic decode, no per-node subtree re-scan.)
	if err := checkSchemaNestingDepth(schema); err != nil {
		return nil, err
	}
	orig, err := parseSchemaTree(schema)
	if err != nil {
		return nil, err
	}
	if err := b.build("", orig); err != nil {
		return nil, boundErrorLen(err)
	}
	if err := b.finalize(); err != nil {
		return nil, boundErrorLen(err)
	}
	// Encoders and decoders on any goroutine read only ids after this. Only
	// `number`, at parse, uses `seen` and `spaces`, so we drop them.
	b.unionNames.seen, b.unionNames.spaces = nil, nil
	s := &Schema{
		ser:         b.ser,
		deser:       b.deser,
		c:           b.canon,
		node:        b.node,
		full:        schema,
		custom:      b.custom,
		customBaked: len(b.custom) > 0 || b.sawInheritedCustom,
	}
	s.slabFree = slabFreeKinds[b.node.kind] && !s.customBaked
	// An array of zero-byte items is one this parse built, or one in a type of
	// an earlier parse that a SchemaCache shares, so we walk only where there
	// can be one.
	if (b.zeroByteArrays || b.cached != nil) && hasZeroByteArray(b.node, make(map[any]bool)) {
		b.skippers.walk = true
		s.zeroByteSkip = buildSkip(b.node, &recordSkippers{walk: true})
	}
	return s, nil
}

// hasZeroByteArray reports whether n reaches an array whose items encode to no
// bytes. seen has the nodes we have looked at, so that we stop at a recursive
// schema. seen keys a record by its fields, which every copy that a custom type
// makes of the record shares, and any other node by itself.
func hasZeroByteArray(n *schemaNode, seen map[any]bool) bool {
	if n == nil || n.kind == "record" && len(n.fields) == 0 {
		return false
	}
	var key any = n
	if n.kind == "record" {
		key = &n.fields[0]
	}
	if seen[key] {
		return false
	}
	seen[key] = true
	switch n.kind {
	case "array":
		return n.zeroByteItems || hasZeroByteArray(n.items, seen)
	case "map":
		return hasZeroByteArray(n.values, seen)
	case "record":
		for i := range n.fields {
			if hasZeroByteArray(n.fields[i].node, seen) {
				return true
			}
		}
	case "union":
		for _, b := range n.branches {
			if hasZeroByteArray(b, seen) {
				return true
			}
		}
	}
	return false
}

// maxSchemaJSONDepth bounds the raw JSON bracket nesting of a schema string,
// which we check before we decode the text. A level of maxDepth takes at most
// four brackets: a union, a record in it, the record's fields, and a field.
// Below the deepest record, a field's union, an enum in it, and the enum's
// symbols take three more. So the pre-scan never refuses a schema whose types
// the builder accepts. A property or a default value nests within the same
// bound, so one on a deep node has fewer brackets left.
const maxSchemaJSONDepth = 4*maxDepth + 3

func checkSchemaNestingDepth(schema string) error {
	if nestsDeeper(schema, maxSchemaJSONDepth) {
		return fmt.Errorf("avro: schema JSON nests deeper than the supported limit (%d brackets)", maxSchemaJSONDepth)
	}
	return nil
}

// nestsDeeper is one linear pass counting '{'/'[' nesting against limit,
// skipping brackets inside JSON strings (backslash escapes honored).
// O(len(schema)) and constant space, cheap enough to gate every parse.
func nestsDeeper[T string | []byte](schema T, limit int) bool {
	depth := 0
	inStr := false
	esc := false
	for i := 0; i < len(schema); i++ {
		c := schema[i]
		if inStr {
			switch {
			case esc:
				esc = false
			case c == '\\':
				esc = true
			case c == '"':
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{', '[':
			depth++
			if depth > limit {
				return true
			}
		case '}', ']':
			depth--
		}
	}
	return false
}

// collectCanonDefs records every named-type definition (the aobject whose body
// is present) keyed by name.
func collectCanonDefs(s aschema, defs map[nameKey]*aobject) {
	switch {
	case s.object != nil:
		o := s.object
		if isNamedKind(o.Type) && o.key != (nameKey{}) {
			if _, dup := defs[o.key]; !dup {
				defs[o.key] = o
			}
		}
		for i := range o.Fields {
			collectCanonDefs(*o.Fields[i].Type, defs)
		}
		if o.Items != nil {
			collectCanonDefs(*o.Items, defs)
		}
		if o.Values != nil {
			collectCanonDefs(*o.Values, defs)
		}
	case len(s.union) != 0:
		for i := range s.union {
			collectCanonDefs(s.union[i], defs)
		}
	}
}

// Canonical returns the Parsing Canonical Form of the schema, stripping
// doc, aliases, defaults, and other non-essential attributes. The result
// is deterministic and matches Java's reference output byte-for-byte,
// so [Schema.Fingerprint] values are interoperable across implementations.
func (s *Schema) Canonical() []byte {
	return canonicalBytes(s.c)
}

// Fingerprint hashes the schema's canonical form with h and returns the
// digest. Use [NewRabin] for the spec's CRC-64-AVRO algorithm, or
// crypto/sha256 for its 256-bit recommendation.
//
// Note that byte order matters for CRC-64-AVRO. Go writes integer hashes high
// byte first, as crc32, crc64, adler32, and fnv all do, so [NewRabin] returns
// the fingerprint big-endian, while Java, fastavro, and the single-object
// header write the same 64-bit value little-endian. Compare as a uint64, or
// reverse the bytes. A crypto/sha256 fingerprint has no byte order and already
// matches Java and fastavro byte for byte.
//
// No call returns the little-endian CRC-64-AVRO form directly:
// [Schema.AppendSingleObject] writes that form into the message header,
// [SingleObjectFingerprint] reads it back, and [Schema.DecodeSingleObject]
// verifies it.
func (s *Schema) Fingerprint(h hash.Hash) []byte {
	// We reset on the way IN, so the digest is a function of the schema and
	// the algorithm alone. Neither a hash already used for an earlier
	// fingerprint nor one you wrote into can reach the answer. Resetting on
	// the way out would cover only the first of those, and it would clear the
	// state you read back. Taking Sum64 off the hash you passed is a
	// supported way to get the CRC-64-AVRO value as a number.
	h.Reset()
	for p := range canonChunks(s.c) {
		h.Write(p)
	}
	return h.Sum(nil)
}

// String returns the original JSON passed to [Parse], preserving all
// attributes (doc, aliases, defaults, etc.) unlike [Schema.Canonical].
func (s *Schema) String() string {
	return s.full
}

type aschema struct {
	primitive string
	ns        string // a canonical reference's namespace; primitive is its short name
	object    *aobject
	union     []aschema
}

// isNullBranch reports whether s is the "null" type in either spelling, bare
// "null" or the wrapped {"type":"null"}. Props and a logicalType on a wrapped
// null are inert and do not make it a non-null branch: Avro defines no null
// logical type, and deciding otherwise would make [{"type":"null","x":1},T]
// a two-non-null-branch union no other reader agrees with.
func (s *aschema) isNullBranch() bool {
	if s.primitive == "null" && s.ns == "" {
		return true
	}
	return s.object != nil && s.object.Type == "null"
}

// isNullableUnion reports whether s is a union whose first branch is "null".
// Per the Avro spec, such unions implicitly default to null.
func (s *aschema) isNullableUnion() bool {
	return len(s.union) >= 2 && s.union[0].isNullBranch()
}

// aschema, aobject, and afield are populated by parseSchemaTree
// (schema_parse.go) from a single generic decode. They are
// not json.Marshaler / json.Unmarshaler, so the stdlib decoder does not
// re-scan each nested node's subtree (which made Parse O(depth*size)).
// canonicalBytes (schema_canonical.go) writes the canonical form.

type afield struct {
	Name string   `json:"name"`
	Type *aschema `json:"type"`

	// In canonical form, the following are stripped.

	Aliases []string        `json:"aliases,omitempty"`
	Default json.RawMessage `json:"default,omitempty"`
	Order   string          `json:"order,omitempty"`

	// orderSet records that "order" was written, which Order alone cannot:
	// the empty string is its zero, so a validator reading Order != "" would
	// skip the one written value that is not a legal order. Java decides on
	// the node's presence, and so do we.
	orderSet bool

	// Field-level logical type annotations: the Java/JDBC idiom putting
	// logicalType (and decimal's precision/scale) beside `type` on the field
	// object rather than inside the type definition. Confluent's code
	// generator, kafka-connect-avro-converter and most Debezium CDC sources
	// emit this shape. We capture them here so the lift can move them into
	// the type; after that the parser sees only the canonical nested form.
	Logical   string `json:"logicalType,omitempty"`
	Scale     *int   `json:"scale,omitempty"`
	Precision *int   `json:"precision,omitempty"`

	// hasDefault is true if the field has a default value. We set it in
	// canonical afields (which strip Default) so resolveDefault can check
	// whether nested record fields have defaults.
	hasDefault bool
}

// afieldComplexKeys are the keys that signal a complex type definition at
// the field level (the "flat" field format accepted by linkedin/goavro).
var afieldComplexKeys = map[string]string{
	"symbols": "enum",
	"items":   "array",
	"values":  "map",
	"fields":  "record",
	"size":    "fixed",
}

// liftTarget returns the aschema that receives a field-level logicalType
// annotation, or nil when the field carries none or nothing can receive it.
// Both the lift and its precision/scale verdict navigate through here so
// they cannot address different types. The target is the field's type or
// its first non-null union branch, and only a primitive or a complex kind's
// declaration receives the annotation. A named-type reference, bare ("F")
// or wrapped ({"type":"F"}), receives nothing: we ignore a logicalType on a
// reference, and a bare reference to a type named after a complex kind
// would read as a declaration of that kind once wrapped.
func (f *afield) liftTarget() *aschema {
	if f.Logical == "" || f.Type == nil {
		return nil
	}
	t := f.Type
	if len(t.union) > 0 {
		t = nil
		for i := range f.Type.union {
			if !f.Type.union[i].isNullBranch() {
				t = &f.Type.union[i] // first non-null branch only, like the lift
				break
			}
		}
		if t == nil {
			return nil
		}
	}
	typ := t.primitive
	if t.object != nil {
		typ = t.object.Type
	}
	if _, prim := serPrimitive[typ]; !prim && (t.object == nil || !isComplexKind(typ)) {
		return nil
	}
	return t
}

// liftEffectiveLogical reports the lift target's kind and the logical type
// in effect there once the lift has run: the target's own annotation when it
// has one, otherwise the field's. A field-level "decimal" that never reaches
// its target cannot make that target read precision/scale, so the pair is
// inert metadata there.
func (f *afield) liftEffectiveLogical() (kind, logical string, ok bool) {
	t := f.liftTarget()
	if t == nil {
		return "", "", false
	}
	switch {
	case t.primitive != "":
		// A bare primitive carries no annotation of its own, so the field's
		// always takes effect.
		return t.primitive, f.Logical, true
	case t.object != nil:
		if t.object.Logical != "" {
			return t.object.Type, t.object.Logical, true
		}
		return t.object.Type, f.Logical, true
	}
	return "", "", false
}

// liftFieldLogicalIntoType moves a field-level logicalType annotation, with
// precision/scale for decimal, into the field's type definition, so the
// rest of the parser sees the canonical nested form. The form
//
//	{"name":"ts","type":"long","logicalType":"timestamp-millis"}
//
// is a common error (AVRO-2015, AVRO-3014) that hand-written .avsc files and
// older Java tooling emit widely. Apache Avro warns but does not lift;
// fastavro, hamba and goavro keep it as an inert field property. The wire
// encoding is identical either way. An annotation already inside the type
// definition wins.
func (f *afield) liftFieldLogicalIntoType() {
	// The target comes from the shared navigation, so the lift and the
	// consume verdict can never address different types. It is the first
	// non-null union branch, the type object, or the bare primitive. We do
	// not fall through to a later non-null branch. That would silently mutate
	// a different type than the spec-equivalent nested form would have
	// addressed, and on the `[null, T+logical, T]` shape it would even
	// synthesize a duplicate union member.
	target := f.liftTarget()
	if target == nil {
		return
	}

	// Closer to the type wins the annotation. The field still completes
	// missing precision/scale, but only where the effective logical is
	// "decimal"; anywhere else they annotate nothing.
	_, effLogical, _ := f.liftEffectiveLogical()
	fillParams := effLogical == "decimal"

	switch {
	case target.primitive != "":
		// A bare primitive, at the field's type position or as a union
		// branch: {"type":["null","long"], "logicalType":"x"} becomes
		//   {"type":["null",{"type":"long","logicalType":"x"}]}
		obj := &aobject{Type: target.primitive, Logical: f.Logical}
		if fillParams {
			obj.Scale = clonePtrInt(f.Scale)
			obj.Precision = clonePtrInt(f.Precision)
		}
		*target = aschema{object: obj}

	case target.object != nil:
		// {"type":{"type":"long"}, "logicalType":"x"} becomes
		//   {"type":{"type":"long","logicalType":"x"}}
		if target.object.Logical == "" {
			target.object.Logical = f.Logical
		}
		if fillParams {
			if target.object.Scale == nil {
				target.object.Scale = clonePtrInt(f.Scale)
			}
			if target.object.Precision == nil {
				target.object.Precision = clonePtrInt(f.Precision)
			}
		}
	}
}

// fieldDecimalLiftConsumesPrecisionScale reports whether the field-level
// logical lift consumes "precision"/"scale" as decimal parameters: the field
// declares logicalType "decimal" and the lift's target is a bytes/fixed
// carrier as written. Everywhere else the pair is inert field metadata.
func (f *afield) fieldDecimalLiftConsumesPrecisionScale() bool {
	kind, logical, ok := f.liftEffectiveLogical()
	return ok && decimalConsumesPrecisionScale(kind, logical)
}

func clonePtrInt(p *int) *int {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// maxParseErrorLen bounds the assembled length of a schema-parse error. The
// walkers wrap per nesting level, so a deeply nested schema can otherwise
// produce a multi-KB message from a small input; truncForError caps
// individual values and this caps the chain.
const maxParseErrorLen = 1024

// boundErrorLen returns err unchanged if its message fits maxParseErrorLen,
// otherwise an error that unwraps to err and whose message keeps the head
// (outer context) and the tail (the innermost cause, e.g. "recursion limit
// exceeded", which the wrap chain puts last) with the repeated middle elided.
func boundErrorLen(err error) error {
	msg := err.Error()
	if len(msg) <= maxParseErrorLen {
		return err
	}
	half := maxParseErrorLen / 2
	return &boundedError{msg[:half] + " ...[truncated]... " + msg[len(msg)-half:], err}
}

// boundJSONErrorEcho truncates user-controlled input echoed verbatim by
// json and strconv error types, so a hostile MiB-sized literal cannot
// produce a MiB-sized Parse error. It must run before the caller wraps with
// fmt.Errorf, which caches the formatted message.
func boundJSONErrorEcho(err error) error {
	var ute *json.UnmarshalTypeError
	if errors.As(err, &ute) && len(ute.Value) > 80 {
		ute.Value = truncForError(ute.Value)
	}
	var ne *strconv.NumError
	if errors.As(err, &ne) && len(ne.Num) > 80 {
		ne.Num = truncForError(ne.Num)
	}
	return err
}

type aobject struct {
	Name string `json:"name,omitempty"`
	Type string `json:"type"`

	// key is a named definition's name, by which the canonical form finds
	// and writes the definition; bindDefinitionName sets it.
	key nameKey

	// A complex type can be one of many options. In canonical form, the
	// json fields are ordered "type", "name", and then one of the fields
	// below.

	Fields  []afield `json:"fields,omitempty"`  // record
	Symbols []string `json:"symbols,omitempty"` // enum
	Items   *aschema `json:"items,omitempty"`   // array
	Values  *aschema `json:"values,omitempty"`  // map
	Size    *laxInt  `json:"size,omitempty"`    // fixed

	// In canonical form, the following are stripped.

	Namespace *string         `json:"namespace,omitempty"`
	Aliases   []string        `json:"aliases,omitempty"`
	Default   json.RawMessage `json:"default,omitempty"`

	Logical   string `json:"logicalType,omitempty"`
	Scale     *int   `json:"scale,omitempty"`     // decimal logical type
	Precision *int   `json:"precision,omitempty"` // decimal logical type

	// scaleErr and precisionErr hold the shape error of a malformed scale or
	// precision that the object's own logical type did not consume. A
	// field-level decimal lifted onto the object reads them.
	scaleErr, precisionErr error

	extra map[string]any // non-reserved properties, populated by aobjectFromMap

	// present records which structural and naming keys the parse arms
	// consumed from a body of the key's shape; see presenceSet.
	present presenceSet

	// rootLogical is the logical type [Schema.Root] reports for this object,
	// read before validateLogical clears or a CustomType restores Logical.
	rootLogical string
}

// laxInt is an int that also accepts JSON strings containing integers,
// per the Avro spec's [INTEGERS] canonical form rule which acknowledges
// that "size" may appear as a quoted integer.
type laxInt int

// maxLaxIntDataLen caps the raw JSON bytes laxInt.UnmarshalJSON accepts. An
// int64 fits in 20 chars, the quoted form adds 2, and 2 more cover a leading
// sign. We reject hostile literals at entry because both strconv.Atoi and
// json.Unmarshal embed the failing input verbatim in their errors.
const maxLaxIntDataLen = 24

func (l *laxInt) UnmarshalJSON(data []byte) error {
	if len(data) > maxLaxIntDataLen {
		return fmt.Errorf("integer value exceeds %d byte length cap", maxLaxIntDataLen)
	}
	data = bytes.TrimSpace(data)
	if len(data) > 0 && data[0] == '"' {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		n, err := strconv.Atoi(s)
		if err != nil {
			return fmt.Errorf("invalid integer string: %w", err)
		}
		*l = laxInt(n)
		return nil
	}
	var n int
	if err := json.Unmarshal(data, &n); err != nil {
		return err
	}
	*l = laxInt(n)
	return nil
}

// validName reports whether s matches [A-Za-z_][A-Za-z0-9_]*.
func validName(s string) bool {
	if s == "" {
		return false
	}
	for i, c := range s {
		if c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c == '_' {
			continue
		}
		if i > 0 && c >= '0' && c <= '9' {
			continue
		}
		return false
	}
	return true
}

// Fixup types for forward references. Avro allows named types to be
// referenced before they are defined (e.g. a union branch or record field
// whose type hasn't been parsed yet). We record what needs patching and
// resolve everything in finalize() once all types are built.

// unionMissing patches a union's ser and deser branch function tables
// (plus its branch nodes and name tables) when any branch type was a
// forward reference. One fixup record per union keeps the paired
// structures updated together.
type unionMissing struct {
	ser      *serUnion
	deser    *deserUnion
	branches []*schemaNode  // union node's branch slice; fwd-ref branch nodes are patched in finalize
	missing  map[int]string // branch index to type name
	parentNS string         // enclosing scope, for the finalize namespace-qualified retry
	canon    []aschema      // the union's canonical branches; a forward branch has its name as written until finalize binds it
	// props are the extra keys of a wrapped forward-referenced branch, by
	// branch index, which only that branch's custom types get.
	props map[int]map[string]any
}

// fieldMeta carries Avro-level type info for a record field, used by the
// unsafe fast path to select specialized ser/deser routines.
type fieldMeta struct {
	avroType      string
	logical       string // logical type (e.g. "timestamp-millis"), empty if none
	serRecord     *serRecord
	deserRecord   *deserRecord
	inner         *fieldMeta // for nullunion fields: the inner branch's metadata
	nullSecond    bool       // true for ["T","null"] unions (null is index 1)
	hasCustomType bool       // true if a CustomType was applied; disables unsafe fast path
	// iface is a null union's iface-direct decoder, which a record field, an
	// array item, or a map value decodes into an any with. It is nil for
	// every other kind and for a null union whose value branch is not a plain
	// primitive. See deserNullUnionIface.
	iface deserIfaceFn
	// minBytes is the minimum wire bytes required to encode one value of this
	// type. Set on an array's items' fieldMeta in finalize; used by the unsafe
	// array deser to bound block counts, and by the unsafe array ser to refuse
	// too many zero-byte items. 0 means items are zero-byte (array<null>,
	// array<EmptyRecord>).
	minBytes int
}

// metaFixup patches a fieldMeta's serRecord/deserRecord when the inner
// type of a null-union was a forward reference.
type metaFixup struct {
	meta     *fieldMeta
	name     string
	parentNS string
}

// recordFieldFixup patches a record field's ser/deser function, avroType,
// meta, and schemaNode when the field's type was a forward reference.
type recordFieldFixup struct {
	// nd is the enclosing record's node, and we reach the encode and decode
	// tables through it: nd.serRecord and nd.deserRecord are the very sr and
	// dr the record case builds, assigned into the node in the same literal.
	// Carrying them again would be three names for one record, which a fixup
	// could then be built holding a node from one record and tables from
	// another.
	nd       *schemaNode
	idx      int
	name     string
	parentNS string   // enclosing record's namespace, for the namespace-qualified retry
	canon    *aschema // the field's canonical type, the name as written until finalize binds it
	// props are the extra keys of a wrapped reference, which only this
	// field's custom types get.
	props map[string]any
}

// minFixup sets the parts of an array or a map that read its element's
// minimum, once finalize has every node's. set reports whether the container
// is an array whose items encode to no bytes.
type minFixup struct {
	elem **schemaNode // address of arrayNode.items / mapNode.values
	set  func(elem *schemaNode) bool
}

// containerFixup patches an array or map container whose element type
// (items / values) was a forward reference. Used by both case "array"
// and case "map" in buildComplex so the two contexts share one fixup
// path.
type containerFixup struct {
	serItem   *serfn       // address of serArray.serItem / serMap.serItem
	deserItem *deserfn     // address of deserArray.deserItem / deserMap.deserItem
	nodeChild **schemaNode // address of arrayNode.items / mapNode.values
	canon     *aschema     // the canonical items or values, the name as written until finalize binds it
	name      string       // referenced named-type name
	parentNS  string       // enclosing scope, for the namespace-qualified retry
	ctxLabel  string       // "array" or "map" for error messages
	// props are the extra keys of a wrapped reference, which only this
	// element's custom types get.
	props map[string]any
}

// defaultFixup is a record field's parsed JSON default. finalize resolves and
// encodes it.
type defaultFixup struct {
	nd  *schemaNode // the record; its serRecord and deserRecord are the field tables
	idx int
	val any
}

// captureFwdRef is the shared boilerplate used by every site that might
// encounter a forward reference inside a nested build (record field,
// array items, map values). An unknownPrimitiveError returns (true, name,
// nil) so the caller can queue a fixup; any other error is wrapped with
// ctxLabel.
func captureFwdRef(err error, ctxLabel string) (isFwdRef bool, fwdName string, wrapped error) {
	if err == nil {
		return false, "", nil
	}
	if pe := (*unknownPrimitiveError)(nil); errors.As(err, &pe) {
		return true, pe.p, nil
	}
	return false, "", fmt.Errorf("invalid %s: %s", ctxLabel, causeText(err))
}

// namedType holds the compiled artifacts for a named Avro type (record,
// enum, fixed) so they can be looked up by name during schema building.
type namedType struct {
	// node carries the type's compiled artifacts as well as its metadata. We
	// read ser/deser through it rather than copy them beside it, since a
	// custom-typed reference wraps b.ser while leaving node.ser bare, and a
	// copy could not be re-pointed.
	node *schemaNode
	// hadCustomType is true when a CustomType of the parse that defined this
	// named type matches somewhere in the type's subtree, as finalize stamps
	// it. The cache-reference boundary guard compares it against the
	// referencing parse's registrations to allow consistent reuse and reject
	// mismatches; the documented remediation path "re-parse Inner with the CT
	// first" depends on this signal.
	hadCustomType bool
	// custom is the custom-type overlay of the parse that defined this
	// named type. A later parse that references the type copies the
	// wiring of the type's nodes from it, so EncodeJSON and Resolve apply
	// the custom types that the type's compiled encoder and decoder have.
	custom map[*schemaNode]*customWiring
	// seq is the order in which a SchemaCache registered the name, from 1.
	// A parse of a string the cache parsed before compares it to
	// builder.hideFrom.
	seq int
}

type builder struct {
	ser   serfn
	deser deserfn

	named *nameTable[*namedType]
	// sites has, for each named node, the copies that siteNodeWith made of it
	// for custom-typed references to it. Once a record's fields are built,
	// buildRecord copies the record into the copies made so far, and
	// setMinBytes gives each copy the minimum of the node it copies. Shared
	// across nest(), like named.
	sites        map[*schemaNode][]*schemaNode
	definedNamed []*namedType // named types defined by this parse (vs inherited); stamped custom-affected at finalize
	// definedSet is the membership form of this-parse definitions. Unlike
	// definedNamed, which merges up only at unnest, it is shared by reference
	// across nest(), so a guard running in a nested builder can test whether
	// a reference points at a name this parse defined. A re-registered
	// cached name's fresh *namedType is here; cached cannot make that
	// distinction.
	definedSet      map[*namedType]bool
	missing         []unionMissing
	mfixups         []metaFixup
	fieldFixups     []recordFieldFixup
	containerFixups []containerFixup
	minFixups       []minFixup // every array and map, which read their element's minimum
	defaultFixups   []defaultFixup

	// zeroByteArrays is set in finalize where this parse built an array whose
	// items encode to no bytes.
	zeroByteArrays bool

	meta        fieldMeta
	canon       aschema
	node        *schemaNode
	checkName   func(string) error // nil means strict (default)
	customTypes []CustomType
	custom      map[*schemaNode]*customWiring
	// sawInheritedCustom is set when a reference resolves to a
	// SchemaCache-inherited named type stamped hadCustomType by its
	// defining parse: that type's subtree carries baked custom effects
	// this parse's own overlay (b.custom) knows nothing about. Feeds
	// Schema.customBaked.
	sawInheritedCustom bool
	// customMatch memoizes custom-match subtree verdicts per node for this
	// parse: a zero customMatchAt is proven match-free, another names the
	// node that matches, and key presence marks a computed verdict. Allocated
	// only when CustomTypes are registered and shared across nest(); every
	// write is nil-guarded for white-box test builders.
	customMatch map[*schemaNode]customMatchAt
	// overlayDone marks inherited subtrees overlayInheritedCustom has
	// completed, so N references to one cached type overlay its nodes once
	// per parse. Sharing is sound because the walk is idempotent: customTypes
	// is fixed after applySchemaOpts and existing entries are kept.
	overlayDone map[*schemaNode]bool
	// cached has the types that earlier parses left in a SchemaCache. It is the
	// cache's own table, whose names the parse does not change: named has what
	// this parse defines.
	cached *nameTable[*namedType]
	// hideFrom is the SchemaCache's hideFrom of this schema string, or 0 where
	// no SchemaCache has parsed the string.
	hideFrom int
	depth    int // current build recursion depth, bounded by maxDepth
	// skippers has the record skippers that [SkipUnknown]'s per-field
	// skippers compile at decode time, shared across the parse's records.
	skippers *recordSkippers
	// unionNames numbers the names in the parse's union tag tables. Every union
	// of the parse shares it, and so do the copies nest() makes.
	unionNames *unionNames
}

func (b *builder) validNameErr(s string) error {
	if b.checkName != nil {
		return b.checkName(s)
	}
	if !validName(s) {
		return fmt.Errorf("invalid name %q", truncForError(s))
	}
	return nil
}

func (b *builder) validFullnameErr(s string) error {
	if s == "" {
		if b.checkName != nil {
			return b.checkName(s)
		}
		return fmt.Errorf("invalid name %q", truncForError(s))
	}
	for part := range strings.SplitSeq(s, ".") {
		if err := b.validNameErr(part); err != nil {
			return err
		}
	}
	return nil
}

func (b *builder) nest() *builder {
	return &builder{
		named:       b.named,
		sites:       b.sites,
		checkName:   b.checkName,
		customTypes: b.customTypes,
		custom:      b.custom,
		customMatch: b.customMatch,
		overlayDone: b.overlayDone,
		cached:      b.cached,
		definedSet:  b.definedSet,
		hideFrom:    b.hideFrom,
		depth:       b.depth,
		skippers:    b.skippers,
		unionNames:  b.unionNames,
	}
}

func (b *builder) unnest(nest *builder) {
	b.missing = append(b.missing, nest.missing...)
	b.definedNamed = append(b.definedNamed, nest.definedNamed...)
	b.mfixups = append(b.mfixups, nest.mfixups...)
	b.fieldFixups = append(b.fieldFixups, nest.fieldFixups...)
	b.containerFixups = append(b.containerFixups, nest.containerFixups...)
	b.minFixups = append(b.minFixups, nest.minFixups...)
	b.defaultFixups = append(b.defaultFixups, nest.defaultFixups...)
	b.sawInheritedCustom = b.sawInheritedCustom || nest.sawInheritedCustom
}

// makeCustomSer wraps base with the custom-Encode function ce: apply ce to the
// value, then encode the converted value via base. This is the single
// definition of the binary custom-Encode wrap, shared by applyCustomTypes
// (in-order references) and customWrappedSer (forward-ref finalize fixups) so
// the two paths cannot drift. A forward reference to a custom-encoded named
// type must emit the same wire as an in-order one.
func makeCustomSer(ce func(reflect.Value) (reflect.Value, error), base serfn) serfn {
	return func(dst []byte, v reflect.Value, depth int) ([]byte, error) {
		v, err := ce(v)
		if err != nil {
			return nil, err
		}
		// Pass depth unchanged: the custom wrapper annotates an existing
		// schema node, it is not a new nesting level. base does the node's
		// own depth accounting, and the decode wrapper + JSON path both
		// charge 0 here. Re-entering at depth+1 would make a custom on a
		// recursive node trip errTooDeep a level shallower per recursion
		// than decode, breaking round-trips.
		return base(dst, v, depth)
	}
}

// customWrappedSer returns base wrapped with the custom-Encode chain of w, a
// reference's wiring, when w has one (the same wrap applyCustomTypes installs
// for an in-order reference), else base unchanged. The forward-ref fixups in finalize call this
// so a forward reference to a custom-encoded named type applies the CustomType
// on the binary path. Using the unwrapped namedType.ser instead silently
// diverges binary from JSON: the forward-referenced field encodes raw on
// binary but converted on JSON.
func customWrappedSer(w *customWiring, base serfn) serfn {
	if w != nil && w.encode != nil {
		return makeCustomSer(w.encode, base)
	}
	return base
}

// customWrappedDeser is the decode dual of customWrappedSer: base wrapped with
// the custom-Decode chain of w when w has one, else base unchanged.
// The forward-ref fixups in finalize call it so a forward reference to a
// custom-decoded named type applies the CustomType on the binary path as the
// JSON path already does. Logical suppression with no Decode callback needs
// no wrap, since the raw deser is baked onto the shared leaf node.
func customWrappedDeser(w *customWiring, base deserfn) deserfn {
	if w != nil && len(w.decoders) > 0 {
		return wrapDeserWithCustomDecoders(base, w.decoders, w.sn)
	}
	return base
}

// primFastInfo holds per-primitive bindings for both the array and map
// fast paths. Indexed by the canonical primitive name; missing entries
// fall back to the generic (function-pointer) per-element path.
type primFastInfo struct {
	elemKind            reflect.Kind
	serArrayFn          func(*serArray) serfn
	serMapFn            func(*serMap) serfn
	deserArrayLoop      func(src []byte, sliceVal reflect.Value, start, count int, sl *slab) ([]byte, error)
	deserArrayIfaceLoop func(src []byte, slice []any, start, count int, sl *slab) ([]byte, error)
	deserMapBlock       func(src []byte, mapVal, keyVal, elemVal reflect.Value, count int, sl *slab) ([]byte, error)
	deserMapIfaceVal    deserIfaceFn
	deserArrayNative    func(sliceVal reflect.Value, src []byte, start, count int, sl *slab) (bool, []byte, error)
	deserMapNative      func(mapVal reflect.Value, src []byte, count int, sl *slab) (bool, []byte, error)
}

var primFast = map[string]primFastInfo{
	"string": {
		reflect.String,
		func(s *serArray) serfn { return s.serString }, func(s *serMap) serfn { return s.serString },
		deserArrayStringLoop, deserArrayStringIfaceLoop, deserMapStringBlock, deserStringIface,
		deserNativeArrayStringLoop, deserNativeMapStringBlock,
	},
	"boolean": {
		reflect.Bool,
		func(s *serArray) serfn { return s.serBoolean }, func(s *serMap) serfn { return s.serBoolean },
		deserArrayBooleanLoop, deserArrayBooleanIfaceLoop, deserMapBooleanBlock, deserBooleanIface,
		deserNativeArrayBooleanLoop, deserNativeMapBooleanBlock,
	},
	"int": {
		reflect.Int32,
		func(s *serArray) serfn { return s.serInt }, func(s *serMap) serfn { return s.serInt },
		deserArrayIntLoop, deserArrayIntIfaceLoop, deserMapIntBlock, deserIntIface,
		deserNativeArrayIntLoop, deserNativeMapIntBlock,
	},
	"long": {
		reflect.Int64,
		func(s *serArray) serfn { return s.serLong }, func(s *serMap) serfn { return s.serLong },
		deserArrayLongLoop, deserArrayLongIfaceLoop, deserMapLongBlock, deserLongIface,
		deserNativeArrayLongLoop, deserNativeMapLongBlock,
	},
	"float": {
		reflect.Float32,
		func(s *serArray) serfn { return s.serFloat }, func(s *serMap) serfn { return s.serFloat },
		deserArrayFloatLoop, deserArrayFloatIfaceLoop, deserMapFloatBlock, deserFloatIface,
		deserNativeArrayFloatLoop, deserNativeMapFloatBlock,
	},
	"double": {
		reflect.Float64,
		func(s *serArray) serfn { return s.serDouble }, func(s *serMap) serfn { return s.serDouble },
		deserArrayDoubleLoop, deserArrayDoubleIfaceLoop, deserMapDoubleBlock, deserDoubleIface,
		deserNativeArrayDoubleLoop, deserNativeMapDoubleBlock,
	},
}

// registerNamed stores nt under name and records it as a definition of this
// parse. We stamp the custom-affected flag (hadCustomType) for all of this
// parse's definitions at finalize, after applyCustomTypes has wired every
// node. We register early so self-references resolve mid-build, and a stamp
// taken here would predate the wiring it reports. For a type whose own node
// matches the CustomType (fixed, enum) that is permanent, since no later
// per-arm re-stamp sees it.
func (b *builder) registerNamed(name nameKey, nt *namedType) {
	b.named.set(name, nt)
	b.definedNamed = append(b.definedNamed, nt)
	// Mirror the append into the reference-shared membership set so the
	// cached-ref guard can recognize a this-parse definition from inside a
	// nested builder. Nil only for white-box test builders that construct a
	// builder literal without the top-level init; those degrade to the
	// cached-only behavior (the guard's other early return).
	if b.definedSet != nil {
		b.definedSet[nt] = true
	}
}

// leadingDotName reports whether name spells the explicit null-namespace
// escape, a single leading dot with no other dot, and returns the fullname
// it denotes: ".x" is the null-namespace fullname "x", and "." is the empty
// name. This is Java's Name constructor rule. The definition build, reference
// resolution, and the metadata fullname computation all share it.
func leadingDotName(name string) (string, bool) {
	if strings.LastIndexByte(name, '.') == 0 {
		return name[1:], true
	}
	return name, false
}

// scopeKey applies the namespace rule to one named-type definition and
// returns the name it registers under, whose namespace its children resolve
// in. A dotted name carries its own namespace and ignores the attribute; its
// single leading dot spells the null-namespace escape, so ".x" is the
// fullname "x" and "." the empty name (Java's Name constructor rule). An
// undotted name takes the attribute when written, the explicit "" form
// included, else the enclosing namespace. The wire builder, the metadata
// walker, and the cache splice all derive a definition's name here, and
// refKeys below derives a reference's names, so a definition and the
// references to it cannot bind differently.
func scopeKey(name, nsAttr string, hasNSAttr bool, enclosing string) nameKey {
	if strings.Contains(name, ".") {
		if short, ok := leadingDotName(name); ok {
			return nameKey{"", short}
		}
		return splitName(name)
	}
	if hasNSAttr {
		return nameKey{nsAttr, name}
	}
	return nameKey{enclosing, name}
}

// nameKey is a fullname split at its last dot, into a namespace and a short
// name: "a.b.C" is {"a.b", "C"}, and a fullname with no dot is in the null
// namespace.
type nameKey struct{ ns, short string }

// splitName returns the nameKey of fullname. We look for the dot from the
// end, so the cost is the short name's.
func splitName(fullname string) nameKey {
	if i := strings.LastIndexByte(fullname, '.'); i >= 0 {
		return nameKey{fullname[:i], fullname[i+1:]}
	}
	return nameKey{"", fullname}
}

// is reports whether s spells k's fullname, without building it.
func (k nameKey) is(s string) bool {
	if k.ns == "" {
		return s == k.short
	}
	n := len(k.ns)
	return len(s) == n+1+len(k.short) && s[n] == '.' && s[:n] == k.ns && s[n+1:] == k.short
}

func (k nameKey) fullname() string {
	if k.ns == "" {
		return k.short
	}
	return k.ns + "." + k.short
}

// refKeys writes the names that the reference ref, written in namespace ns,
// can bind into dst, in binding-precedence order, and returns the filled
// prefix. A dotted reference names one fullname, and ".x" names the
// null-namespace fullname "x". A bare reference names the type in ns first,
// then the type in the null namespace, the order Java and fastavro use; the
// reverse would bind a null-namespace type over the in-scope one whenever the
// two share a short name. Every resolver derives its key order here.
func refKeys(dst *[2]nameKey, ref, ns string) []nameKey {
	// An object with no "type" has the empty name for a reference. The empty
	// name refers to nothing, even where WithLaxNames lets a type have that
	// name, and "." names nothing either.
	if ref == "" || ref == "." {
		return dst[:0]
	}
	if strings.LastIndexByte(ref, '.') >= 0 {
		dst[0] = splitName(ref)
		return dst[:1]
	}
	if ns != "" {
		dst[0], dst[1] = nameKey{ns, ref}, nameKey{"", ref}
		return dst[:2]
	}
	dst[0] = nameKey{"", ref}
	return dst[:1]
}

// nameTable maps fullnames to values. It keeps a map of short names for each
// namespace, so that a reference, which is a short name in a namespace, finds
// its type without building the fullname.
//
// A walk passes one string as the namespace of every reference in a scope, so
// we remember the names in each namespace by the address and length of the
// string we were given, which hash in constant time. We hash the text of a
// namespace once per string, and a lookup then costs its short name.
type nameTable[V any] struct {
	spaces map[string]*nameSpace[V]
	seen   map[nsAddr]*nameSpace[V]
	// fixed marks a SchemaCache's table, which a parse reads and which must
	// not grow with what the parse looks up. A lookup there remembers a
	// namespace the table lacks as missing, so adding a namespace forgets
	// what lookups remember. In any other table, a lookup adds the namespace
	// it lacks, empty.
	fixed bool
}

// nameSpace is the names that a nameTable has in one namespace. A table has
// one nameSpace for each namespace, so its address identifies the namespace
// whatever string spells it.
type nameSpace[V any] struct{ names map[string]V }

// nsAddr is a string's address and length, which identify its text.
type nsAddr struct {
	p *byte
	n int
}

// space returns the names that t has in namespace ns. It returns nil for a nil
// table, and for a fixed table that lacks ns.
func (t *nameTable[V]) space(ns string) *nameSpace[V] {
	if t == nil {
		return nil
	}
	// A namespace no longer than an nsAddr hashes as fast as its nsAddr, so we
	// remember only the longer ones in seen.
	a := nsAddr{unsafe.StringData(ns), len(ns)}
	long := len(ns) > int(unsafe.Sizeof(a))
	if long {
		if s, ok := t.seen[a]; ok {
			return s
		}
	}
	s := t.spaces[ns]
	if s == nil && !t.fixed {
		s = t.add(ns)
	}
	if !long {
		return s
	}
	if t.seen == nil {
		t.seen = make(map[nsAddr]*nameSpace[V])
	}
	t.seen[a] = s
	return s
}

func (t *nameTable[V]) add(ns string) *nameSpace[V] {
	s := &nameSpace[V]{names: make(map[string]V)}
	if t.spaces == nil {
		t.spaces = make(map[string]*nameSpace[V])
	}
	t.spaces[ns] = s
	if t.fixed {
		t.seen = nil
	}
	return s
}

func (t *nameTable[V]) getOK(k nameKey) (V, bool) {
	if s := t.space(k.ns); s != nil {
		v, ok := s.names[k.short]
		return v, ok
	}
	var zero V
	return zero, false
}

func (t *nameTable[V]) get(k nameKey) V {
	v, _ := t.getOK(k)
	return v
}

// has reports whether t has the fullname s. splitName reads ".x" as "x", but
// no fullname is spelled with a leading dot, so t has no ".x".
func (t *nameTable[V]) has(s string) bool {
	if strings.LastIndexByte(s, '.') == 0 {
		return false
	}
	_, ok := t.getOK(splitName(s))
	return ok
}

// lookup returns the value of the name that the reference ref, written in
// namespace ns, binds in t, or the zero value.
func (t *nameTable[V]) lookup(ref, ns string) V {
	_, v, _ := t.lookupKey(ref, ns)
	return v
}

// lookupKey returns the name that the reference ref, written in namespace ns,
// binds in t, and its value, and whether ref binds any.
func (t *nameTable[V]) lookupKey(ref, ns string) (nameKey, V, bool) {
	var keys [2]nameKey
	for _, k := range refKeys(&keys, ref, ns) {
		if v, ok := t.getOK(k); ok {
			return k, v, true
		}
	}
	var zero V
	return nameKey{}, zero, false
}

// same reports whether a and b are one name. t has one space for every string
// of a namespace, so we compare namespaces without reading them. t must not be
// fixed: a fixed table has no space for a namespace it lacks.
func (t *nameTable[V]) same(a, b nameKey) bool {
	return a.short == b.short && t.space(a.ns) == t.space(b.ns)
}

func (t *nameTable[V]) set(k nameKey, v V) {
	s := t.space(k.ns)
	if s == nil {
		s = t.add(k.ns)
	}
	s.names[k.short] = v
}

func (t *nameTable[V]) all() iter.Seq2[nameKey, V] {
	return func(yield func(nameKey, V) bool) {
		if t == nil {
			return
		}
		for ns, s := range t.spaces {
			for short, v := range s.names {
				if !yield(nameKey{ns, short}, v) {
					return
				}
			}
		}
	}
}

func (t *nameTable[V]) empty() bool {
	for range t.all() {
		return false
	}
	return true
}

func (t *nameTable[V]) clone() *nameTable[V] {
	c := new(nameTable[V])
	for k, v := range t.all() {
		c.set(k, v)
	}
	return c
}

// shadowed reports whether t has a type in the null namespace and a type of
// the same short name in another namespace. Only then can a short name bind
// a different type depending on where a parse reads it.
func (t *nameTable[V]) shadowed() bool {
	null := t.spaces[""]
	if null == nil {
		return false
	}
	for ns, s := range t.spaces {
		if ns == "" {
			continue
		}
		for short := range s.names {
			if _, ok := null.names[short]; ok {
				return true
			}
		}
	}
	return false
}

// resolveNamedRef looks up a named-type reference in the namespace parentNS,
// returning (nameKey{}, nil) when unresolved. Both the build-time backward
// references and finalize's forward-reference fixups use it, so a forward
// reference into a namespaced scope resolves the same as the byte-identical
// backward-ordered schema.
func (b *builder) resolveNamedRef(name, parentNS string) (nameKey, *namedType) {
	var keys [2]nameKey
	for _, k := range refKeys(&keys, name, parentNS) {
		if nt := b.lookup(k); nt != nil {
			// Every reference to the type shares the node's name.
			return nt.node.name, nt
		}
	}
	return nameKey{}, nil
}

// lookup returns the named type under k, which this parse or an earlier
// parse of the SchemaCache defined, or nil.
func (b *builder) lookup(k nameKey) *namedType {
	if nt := b.named.get(k); nt != nil {
		return nt
	}
	return b.inherited(k)
}

// inherited returns the type under k that an earlier parse of the SchemaCache
// defined, or nil. Where the cache parsed this schema string before, we inherit
// only the types the cache had before that first parse, so this parse defines
// its own types again, and a reference binds as it did there, even where a
// later string defined a type that the reference would bind first.
func (b *builder) inherited(k nameKey) *namedType {
	nt := b.cached.get(k)
	if nt != nil && b.hideFrom > 0 && nt.seq >= b.hideFrom {
		return nil
	}
	return nt
}

// tryAssignNamedRef resolves a named-type reference, possibly with
// namespace qualification against parentNS. Returns true on hit, with
// b.ser / b.deser / b.meta / b.node populated and b.canon set to the
// resolved name. Shared by buildPrimitive's bare-string named-ref path and
// buildComplex's wrapped-form {"type":"Name"} path so the
// rejectCachedRefIfCustomTypeWouldMatch gate and the namespace-qualified
// retry agree.
func (b *builder) tryAssignNamedRef(name, parentNS string) (bool, error) {
	resolved, nt := b.resolveNamedRef(name, parentNS)
	if nt == nil {
		return false, nil
	}
	if err := b.rejectCachedRefIfCustomTypeWouldMatch(resolved, nt); err != nil {
		return true, err
	}
	// Only an inherited type can carry the stamp at reference time: local
	// definitions are stamped at this parse's own finalize, after build.
	if nt.hadCustomType {
		b.sawInheritedCustom = true
	}
	// A cross-parse inherited subtree: complete the overlay so
	// resolve-time custom re-application sees the inherited nodes.
	// b.overlayDone makes repeated references walk the subtree once per
	// parse.
	if len(b.customTypes) > 0 && !b.definedSet[nt] && b.inherited(resolved) != nil {
		b.overlayInheritedCustom(nt.node, nt.custom, b.overlayDone)
	}
	b.canon = aschema{primitive: resolved.short, ns: resolved.ns}
	b.ser = nt.node.ser
	b.deser = nt.node.deser
	if nt.node.serRecord != nil {
		b.meta = fieldMeta{avroType: "record", serRecord: nt.node.serRecord, deserRecord: nt.node.deserRecord}
	}
	b.node = nt.node
	return true, nil
}

func (b *builder) finalize() error {
	for _, m := range b.missing {
		// In index order, so we report the first undefined branch.
		for _, idx := range slices.Sorted(maps.Keys(m.missing)) {
			name := m.missing[idx]
			resolved, nt := b.resolveNamedRef(name, m.parentNS)
			if nt == nil {
				return fmt.Errorf("unknown type %q", truncForError(name))
			}
			m.canon[idx] = aschema{primitive: resolved.short, ns: resolved.ns}
			w := b.refWiring(nt.node, m.props[idx])
			m.ser.fns[idx] = customWrappedSer(w, nt.node.ser)
			m.deser.fns[idx] = customWrappedDeser(w, nt.node.deser)
			// The builder left branches[idx] nil for this forward-ref
			// branch (the named type wasn't built yet). The binary path
			// dispatches through the ser/deser fn tables (patched above),
			// but the JSON encode/decode, schema-resolution, and
			// union-default-validation paths walk node.branches directly
			// and would dereference the nil node.
			if m.branches != nil {
				m.branches[idx] = b.siteNodeWith(nt.node, w)
			}
		}
		// With every branch node wired, re-derive the union's
		// name-dependent artifacts (duplicate-branch check, TaggedUnions
		// branch-name tables) from the resolved names: buildUnion ran
		// them with the unresolved as-written names for fwd-ref branches.
		if m.branches != nil && m.deser != nil {
			if err := finalizeUnionNames(m.ser.tags, m.deser, m.branches, b.custom); err != nil {
				return err
			}
		}
	}
	for _, m := range b.mfixups {
		_, nt := b.resolveNamedRef(m.name, m.parentNS)
		if nt == nil {
			return fmt.Errorf("unknown type %q", truncForError(m.name))
		}
		m.meta.serRecord = nt.node.serRecord
		m.meta.deserRecord = nt.node.deserRecord
		// We mark a custom type, as applyCustomTypes does for an in-order
		// reference, so the unsafe paths keep the wrap on the branch.
		m.meta.hasCustomType = b.custom[nt.node] != nil
	}
	// Phase 1: wire every forward-referenced record-field node. We defer
	// default encoding to phase 2 below so it runs only after every field
	// and container child node is wired: encodeDefaultDepth recurses into a
	// field's child nodes, and a not-yet-wired child would nil-panic.
	for _, m := range b.fieldFixups {
		resolved, nt := b.resolveNamedRef(m.name, m.parentNS)
		if nt == nil {
			return fmt.Errorf("unknown type %q", truncForError(m.name))
		}
		*m.canon = aschema{primitive: resolved.short, ns: resolved.ns}
		w := b.refWiring(nt.node, m.props)
		m.nd.serRecord.fields[m.idx].fn = customWrappedSer(w, nt.node.ser)
		m.nd.deserRecord.fields[m.idx].fn = customWrappedDeser(w, nt.node.deser)
		if nt.node.serRecord != nil {
			// The encode and decode entries for one field were handed the
			// same *fieldMeta when the field was built, so naming the type
			// once updates both.
			m.nd.serRecord.fields[m.idx].meta.avroType = "record"
			m.nd.serRecord.fields[m.idx].meta.serRecord = nt.node.serRecord
			m.nd.deserRecord.fields[m.idx].meta.deserRecord = nt.node.deserRecord
		}
		// We mark a custom type, as applyCustomTypes does for an in-order
		// reference, so the unsafe paths keep the wrap on fn.
		m.nd.serRecord.fields[m.idx].meta.hasCustomType = w != nil
		m.nd.fields[m.idx].node = b.siteNodeWith(nt.node, w)
	}
	// Phase 1b: wire every forward-referenced array/map container child.
	for _, m := range b.containerFixups {
		resolved, nt := b.resolveNamedRef(m.name, m.parentNS)
		if nt == nil {
			return fmt.Errorf("%s references unknown named type %q", m.ctxLabel, truncForError(m.name))
		}
		*m.canon = aschema{primitive: resolved.short, ns: resolved.ns}
		w := b.refWiring(nt.node, m.props)
		*m.serItem = customWrappedSer(w, nt.node.ser)
		*m.deserItem = customWrappedDeser(w, nt.node.deser)
		*m.nodeChild = b.siteNodeWith(nt.node, w)
	}
	// With every reference wired, each node gets its minimum, and then each
	// array and map reads its element's.
	roots := make([]*schemaNode, 1, 1+len(b.minFixups))
	roots[0] = b.node
	for _, m := range b.minFixups {
		roots = append(roots, *m.elem)
	}
	setMinBytes(roots, b.sites)
	for _, m := range b.minFixups {
		if m.set(*m.elem) {
			b.zeroByteArrays = true
		}
	}
	// Phase 2: field defaults, in two passes. encodeDefaultDepth fills an
	// absent nested record field from its resolved f.defaultVal, so we resolve
	// every field's default before encoding any default's bytes.
	budget := maxDefaultWork + defaultsSize(b.defaultFixups)
	r := defaultResolver{limit: budget}
	for _, m := range b.defaultFixups {
		f := &m.nd.fields[m.idx]
		val, err := r.resolveDefault(m.val, f.node)
		if err != nil {
			return fmt.Errorf("record field %q: invalid default: %v", truncForError(f.name), err)
		}
		f.defaultVal = val
	}
	room := budget
	for _, m := range b.defaultFixups {
		f, srf := &m.nd.fields[m.idx], &m.nd.serRecord.fields[m.idx]
		defaultBytes, nest, deferred, err := encodeDefaultCharged(f.defaultVal, f.node, &room)
		if err != nil {
			return fmt.Errorf("record field %q: encoding default: %v", truncForError(f.name), err)
		}
		srf.defaultBytes = defaultBytes
		srf.defaultNest = nest
		srf.hasDefault = true
		// Recorded, not returned: a default that cannot be *written* must not
		// stop the schema parsing, because a reader that drops this field never
		// writes it and reads such data correctly today. The encode-side
		// consumers of defaultBytes report this at the moment the default would
		// reach the wire. The verdict comes from inside the walk, where each
		// leaf asked the same predicate its serializer asks; asking here
		// instead would answer for the field's kind and miss every cap nested
		// inside a container. A default that no bytes are for is one too; see
		// encodeDefaultCharged.
		srf.defaultErr = deferred
	}
	// We stamp each named type this parse defined as custom-affected iff a
	// registration matches somewhere in its own subtree, a wildcard only
	// with a callback, which is when custom conversions live inside the
	// type. The predicate is the same one the cache-boundary guard applies
	// on the reference side, so stamp and guard cannot disagree. Asking
	// about the type's own subtree crosses into inherited subtrees, so a
	// wrapper around an inherited custom-wired reference is stampable, and
	// a sibling with no match is not stamped merely because the parse wired
	// something elsewhere. Taken at finalize, after the tree is built,
	// because registration happens early to support self-references.
	if len(b.customTypes) > 0 {
		for _, nt := range b.definedNamed {
			if b.customMatchInSubtree(nt.node).n != nil {
				nt.hadCustomType = true
			}
			nt.custom = b.custom
		}
	}
	return nil
}

func (s *aschema) unionTypeName() (string, error) {
	if s.primitive != "" {
		return s.primitive, nil
	}
	// Non-nil (even when empty) means the JSON was an array: a nested
	// union, which a union may not immediately contain (Java: "Nested
	// union" fires for any union-typed member, zero branches included).
	if s.union != nil {
		return "union", errNestedUnion
	}
	return s.object.Type, nil
}

var errNestedUnion = errors.New("unions cannot immediately contain other unions")

type unknownPrimitiveError struct{ p string }

func (e *unknownPrimitiveError) Error() string {
	return fmt.Sprintf("unknown primitive %q", truncForError(e.p))
}

func (b *builder) build(parentNS string, s *aschema) error {
	// We discriminate union-ness by non-nil, not length. `[]` parses to a
	// non-nil zero-branch union, which is legal: Java's UnionSchema
	// constructor, fastavro, and avro-rs all accept it. No value can ever
	// encode or decode against it, but the schema itself is well-formed.
	if s == nil || s.primitive == "" && s.object == nil && s.union == nil {
		return errors.New("schema is not a primitive, complex, nor union")
	}
	if o := s.object; o != nil && (kindNests(o.Type) || o.Type == "error") {
		if b.depth >= maxDepth {
			return fmt.Errorf("schema nests deeper than the supported limit (%d)", maxDepth)
		}
		b.depth++
		defer func() { b.depth-- }()
	}
	// We seed what nest() shares at the root's first build, before any nest()
	// copies it. Parse and SchemaCache.Parse make sites in their constructors;
	// this covers a builder constructed directly (white-box tests).
	if b.sites == nil {
		b.sites = make(map[*schemaNode][]*schemaNode)
	}
	if b.skippers == nil {
		b.skippers = new(recordSkippers)
	}
	if b.unionNames == nil {
		b.unionNames = new(unionNames)
	}

	var err error
	switch {
	case s.primitive != "":
		err = b.buildPrimitive(parentNS, s)
	case s.union != nil:
		err = b.buildUnion(parentNS, s)
	default:
		err = b.buildComplex(parentNS, s)
	}
	if err != nil {
		return err
	}
	// Propagate extra schema properties to the node (for CustomType
	// callbacks). A wrapped reference ({"type":"S","foo":1}) resolves to the
	// named type's node, which every reference shares, so its props go only
	// to this reference's custom types.
	var props map[string]any
	if b.node != nil && s.object != nil && len(s.object.extra) > 0 {
		if s.object.key == (nameKey{}) && isNamedKind(b.node.kind) {
			props = s.object.extra
		} else {
			b.node.props = s.object.extra
		}
	}
	// Apply custom types to newly built nodes (not unions: custom
	// types fire on individual branches, not the union container).
	if len(b.customTypes) > 0 && b.node != nil && b.node.kind != "union" {
		if err := b.applyCustomTypes(b.node, props); err != nil {
			return err
		}
	}
	return nil
}

// buildCustomSN builds the public SchemaNode we hand to CustomType callbacks:
// once per node at parse time, then cached.
func buildCustomSN(node *schemaNode) *SchemaNode {
	sn := &SchemaNode{
		Type:        node.kind,
		LogicalType: node.rootLogical,
		Name:        node.name.short,
		Namespace:   node.name.ns,
		Size:        node.size,
		Precision:   node.precision,
		Scale:       node.scale,
		Symbols:     node.symbols,
	}
	if node.props != nil {
		sn.Props = node.props
	}
	return sn
}

// hasMatchingCustomType reports whether any registered custom type would
// match a node with the given kind and logical type. We use it to skip the
// built-in logical-type decoder when a custom type replaces it. The encode
// side suppresses only when you provided an Encode callback, so it uses
// hasMatchingCustomTypeWithEncode instead.
func (b *builder) hasMatchingCustomType(kind, logical string) bool {
	return b.hasMatchingCustomTypeCond(kind, logical, false)
}

// logicalDeser returns the decoder of a node whose plain decoder is raw and
// whose logical type's is builtin. Where a CustomType replaces the logical
// type, we decode raw. Where one that does has a Decode, this is what its
// wrapper decodes a value with that every Decode skips, and a target with a Go
// type of its own then gets the built-in decoding: the raw value is the same
// there, is an error, or for a time.Duration is a number of the wrong unit.
func (b *builder) logicalDeser(kind, logical string, raw, builtin deserfn) deserfn {
	switch {
	case !b.hasMatchingCustomType(kind, logical):
		return builtin
	case slices.ContainsFunc(b.customTypes, func(ct CustomType) bool { return ct.Decode != nil && ct.matches(kind, logical) }):
		return rawIntoAny(raw, builtin)
	}
	return raw
}

func rawIntoAny(raw, builtin deserfn) deserfn {
	return func(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
		if intoAny(v) {
			return raw(src, v, sl)
		}
		return builtin(src, v, sl)
	}
}

// unionBranchDeser returns the decoder of a union's branch. A null in a union
// is no value for a CustomType, so a null branch never has one's decoder.
func unionBranchDeser(branch *schemaNode, deser deserfn) deserfn {
	if branch != nil && branch.kind == "null" {
		return deserNull
	}
	return deser
}

// intoAny reports whether a decode into v ends at an any, through any pointers,
// rather than at a Go type of its own or an interface with methods.
func intoAny(v reflect.Value) bool {
	for ptrs := 0; followsIndirect(v, &ptrs); {
		switch v.Kind() {
		case reflect.Interface:
			p := v.Elem()
			if p.Kind() != reflect.Pointer || p.IsNil() {
				return v.NumMethod() == 0
			}
			v = p
		case reflect.Pointer:
			if v.IsNil() {
				t := v.Type().Elem()
				for ; t.Kind() == reflect.Pointer; t = t.Elem() {
					if ptrs++; ptrs > maxIndirectDepth {
						return false
					}
				}
				return t.Kind() == reflect.Interface && t.NumMethod() == 0
			}
			v = v.Elem()
		default:
			return false
		}
	}
	return false
}

// hasMatchingCustomTypeWithEncode reports whether any matching CustomType
// has a non-nil Encode callback. We gate suppression of the built-in logical
// encoder on it. Per [CustomType.Encode], an Encode==nil CustomType leaves
// the built-in encoder in place, so registering only Decode keeps the
// convenient time.Time / *big.Rat / avro.Duration encoder. An Encode!=nil
// CustomType wraps the base (raw) encoder with your callback.
func (b *builder) hasMatchingCustomTypeWithEncode(kind, logical string) bool {
	return b.hasMatchingCustomTypeCond(kind, logical, true)
}

// hasMatchingCustomTypeCond is the shared body. When requireEncode is true,
// the predicate additionally requires ct.Encode != nil, for the
// encoder-suppression gate. When false, it matches any registered
// CustomType, for the decoder-suppression gate (where Decode==nil still
// bypasses the built-in per the doc).
func (b *builder) hasMatchingCustomTypeCond(kind, logical string, requireEncode bool) bool {
	for _, ct := range b.customTypes {
		// Wildcards (both empty) should not suppress built-in
		// handlers: they use ErrSkipCustomType at runtime.
		if ct.LogicalType == "" && ct.AvroType == "" {
			continue
		}
		if !ct.matches(kind, logical) {
			continue
		}
		if requireEncode && ct.Encode == nil {
			continue
		}
		return true
	}
	return false
}

func (b *builder) applyCustomTypes(node *schemaNode, props map[string]any) error {
	// Validate NewCustomType-created types with unsupported A type.
	for _, ct := range b.customTypes {
		if ct.needsAvroType && ct.AvroType == "" {
			return fmt.Errorf("avro: custom type %q: unsupported Avro native type for NewCustomType (use CustomType struct for non-primitive backing types)", ct.LogicalType)
		}
	}

	src := node
	if props != nil {
		ref := *node
		ref.props = props
		src = &ref
	}
	wiring := b.buildCustomWiring(src)
	if wiring == nil {
		return nil
	}

	if wiring.encode != nil {
		// Wrap the binary serializer. We update b.ser (which becomes the
		// Schema's ser) but not node.ser, so named types in the cache
		// keep their unwrapped ser/deser. The wrap closure is built by
		// makeCustomSer, shared with the forward-ref finalize fixups
		// (customWrappedSer) so an in-order reference and a forward reference
		// to the same custom-encoded named type apply the same wrap.
		b.ser = makeCustomSer(wiring.encode, node.ser)
	}

	if len(wiring.decoders) > 0 {
		b.deser = wrapDeserWithCustomDecoders(node.deser, wiring.decoders, wiring.sn)
	}
	// The shared node keeps the wiring of the type's own props, and a
	// wrapped reference's wiring goes only on its copy.
	if props == nil {
		b.custom[node] = wiring
	}
	b.node = b.siteNodeWith(node, wiring)
	b.meta.hasCustomType = true
	return nil
}

// refProps returns the extra keys of a wrapped reference such as
// {"type":"S","foo":1}, or nil.
func refProps(s *aschema) map[string]any {
	if s == nil || s.object == nil || len(s.object.extra) == 0 {
		return nil
	}
	return s.object.extra
}

// refWiring returns the custom wiring of a reference to node: node's own, or
// for a wrapped reference with props, wiring built with those props, which
// only that reference's custom types get.
func (b *builder) refWiring(node *schemaNode, props map[string]any) *customWiring {
	if props == nil {
		return b.custom[node]
	}
	ref := *node
	ref.props = props
	return b.buildCustomWiring(&ref)
}

// siteNodeWith returns the node a reference to node uses, where w is the
// reference's custom wiring: node, or a node with w and its custom JSON
// decoder. The JSON runtime (decodeValue) checks node.decodeJSON first and
// falls back to decodeKind otherwise. A named type's node is shared by every
// reference to it, in this parse and, through a SchemaCache, in others, so a
// reference to one gets a copy, as the binary codec wraps the reference and
// not the node. Any other node has one reference and gets the decoder itself.
func (b *builder) siteNodeWith(node *schemaNode, w *customWiring) *schemaNode {
	if w == nil {
		return node
	}
	var fn jsonDecodeFn
	switch {
	case len(w.decoders) > 0:
		fn = wrapDecodeJSONWithCustomDecoders(w.decoders, w.sn, w.suppressLogical)
	case w.suppressLogical && jsonDecodeAppliesLogical(node):
		// No Decode callback on a logical node the binary path suppresses:
		// you receive the raw Avro-native value, so the decoder has an
		// empty chain and gives the same raw value through DecodeJSON. A
		// wildcard keeps the logical transform on both paths. See
		// buildCustomWiring for the suppression contract.
		fn = wrapDecodeJSONWithCustomDecoders(nil, w.sn, w.suppressLogical)
	case node.name == (nameKey{}) || w == b.custom[node]:
		return node
	}
	if node.name == (nameKey{}) {
		node.decodeJSON = fn
		return node
	}
	site := *node
	site.decodeJSON = fn
	b.custom[&site] = w
	// A record that is still being built has only the fields declared so
	// far. buildRecord copies the record into the copy again when the fields
	// are done.
	b.sites[node] = append(b.sites[node], &site)
	return &site
}

// buildCustomWiring collects the per-node custom-type wiring from this parse's
// registrations, or nil when none matches. It is pure with respect to the
// builder and the node.
func (b *builder) buildCustomWiring(node *schemaNode) *customWiring {
	// Collect all matching encoders and decoders for this node.
	type encoder struct {
		goType reflect.Type
		fn     func(any, *SchemaNode) (any, error)
	}
	var encoders []encoder
	var decoders []func(any, *SchemaNode) (any, error)
	var goTypes, encodeTypes []reflect.Type

	for _, ct := range b.customTypes {
		if !ct.matches(node.kind, node.logical) {
			continue
		}
		if ct.Encode != nil {
			encoders = append(encoders, encoder{goType: ct.GoType, fn: ct.Encode})
			if ct.GoType != nil {
				encodeTypes = append(encodeTypes, ct.GoType)
			}
		}
		if ct.Decode != nil {
			decoders = append(decoders, ct.Decode)
			if ct.GoType != nil && !slices.Contains(goTypes, ct.GoType) {
				goTypes = append(goTypes, ct.GoType)
			}
		}
	}

	// suppressLogical mirrors the binary decoder-suppression gate: the binary
	// build replaces the logical deserializer with the raw one whenever any
	// non-wildcard CustomType matches, callbacks or not.
	suppressLogical := b.hasMatchingCustomType(node.kind, node.logical)
	// jsonAppliesLogical narrows that to nodes whose JSON decoder actually
	// transforms the raw value (a logical decodeKind would apply): only those
	// need a JSON-side suppress-wrapper to mirror the binary raw decode.
	jsonAppliesLogical := suppressLogical && jsonDecodeAppliesLogical(node)

	// Nothing to wire when there are no callbacks and the JSON path has no
	// suppression to mirror. A no-callback matcher on a logical node falls
	// through this guard (jsonAppliesLogical is true) so its JSON decode is
	// suppressed to raw, matching the binary path. Without this, DecodeJSON
	// returns the enriched logical type (time.Time / *big.Rat) while Decode
	// returns the raw Avro-native value. A wildcard, or a no-callback matcher
	// on a non-logical node, has nothing to mirror and returns here.
	if len(encoders) == 0 && len(decoders) == 0 && !jsonAppliesLogical {
		return nil
	}

	// Build the cached SchemaNode for callbacks and the wiring entry.
	sn := buildCustomSN(node)
	wiring := &customWiring{sn: sn}

	if len(encoders) > 0 {
		customEncode := func(v reflect.Value) (reflect.Value, error) {
			// A nil that a union tries on this branch has no Go type to
			// match, and the built-in serializer reports it.
			if !v.IsValid() {
				return v, nil
			}
			// Dereference pointers and interface wrappers so GoType matching
			// compares against the concrete type. Check GoType at each level so
			// pointer-valued GoTypes (e.g. *url.URL) match before the pointer
			// is stripped. Capped at maxIndirectDepth pointers so a
			// self-referential interface (var p any; p = &p) can't spin forever
			// here.
			for ptrs := 0; followsIndirect(v, &ptrs); {
				if v.Kind() != reflect.Pointer && v.Kind() != reflect.Interface {
					break
				}
				if v.IsNil() {
					return v, nil
				}
				for _, enc := range encoders {
					if enc.goType != nil && v.Type() == enc.goType {
						result, err := enc.fn(v.Interface(), sn)
						if err != nil {
							if errors.Is(err, ErrSkipCustomType) {
								// Skip this encoder, try the next
								// chain entry. Mirrors the
								// value-GoType scan below and the
								// decoder side (custom_type.go) so
								// the ErrSkipCustomType contract
								// holds regardless of GoType shape.
								continue
							}
							return reflect.Value{}, err
						}
						if result == nil {
							return reflect.Value{}, fmt.Errorf("avro: custom type encoder returned nil for %v", v.Type())
						}
						return reflect.ValueOf(result), nil
					}
				}
				v = v.Elem()
			}
			for _, enc := range encoders {
				if enc.goType != nil && v.Type() != enc.goType {
					continue
				}
				result, err := enc.fn(v.Interface(), sn)
				if err != nil {
					if errors.Is(err, ErrSkipCustomType) {
						continue
					}
					return reflect.Value{}, err
				}
				if result == nil {
					return reflect.Value{}, fmt.Errorf("avro: custom type encoder returned nil for %v", v.Type())
				}
				return reflect.ValueOf(result), nil
			}
			return v, nil // no encoder matched, pass through
		}

		// Store the customEncode in the wiring overlay (not on the
		// shared node) so it doesn't leak via the cache.
		wiring.encode = customEncode
	}

	wiring.suppressLogical = suppressLogical
	// encodeSuppresses mirrors the binary *encoder*-suppression gate
	// (hasMatchingCustomTypeWithEncode, which excludes wildcards), so the JSON
	// encode arms suppress the built-in logical coercion iff the binary build
	// did. See customWiring.encodeSuppresses.
	wiring.encodeSuppresses = b.hasMatchingCustomTypeWithEncode(node.kind, node.logical)

	if len(decoders) > 0 {
		wiring.decoders = decoders
	}
	wiring.goTypes = goTypes
	wiring.encodeTypes = encodeTypes
	return wiring
}

// overlayInheritedCustom completes this parse's custom overlay for a
// SchemaCache-inherited subtree with def, the overlay of the parse that
// defined the type. applyCustomTypes visits only newly built nodes, so a
// reference to an inherited type left its matching nodes without the overlay
// entries that Resolve and EncodeJSON read. The wraps inside the type are the
// defining parse's, so the overlay copies that parse's wiring, and keeps
// existing entries. visited is the per-parse b.overlayDone set; sharing it is
// sound because the walk is idempotent within a parse.
func (b *builder) overlayInheritedCustom(node *schemaNode, def map[*schemaNode]*customWiring, visited map[*schemaNode]bool) {
	if node == nil || visited[node] {
		return
	}
	visited[node] = true
	if b.custom[node] == nil {
		if w := def[node]; w != nil {
			b.custom[node] = w
		}
	}
	for _, f := range node.fields {
		b.overlayInheritedCustom(f.node, def, visited)
	}
	b.overlayInheritedCustom(node.items, def, visited)
	b.overlayInheritedCustom(node.values, def, visited)
	for _, br := range node.branches {
		b.overlayInheritedCustom(br, def, visited)
	}
}

func (b *builder) buildPrimitive(parentNS string, s *aschema) error {
	b.canon = aschema{primitive: s.primitive}
	b.meta = fieldMeta{avroType: s.primitive}
	fn, exists := serPrimitive[s.primitive]
	if exists {
		b.ser = fn
		b.deser = deserPrimitive[s.primitive]
		b.node = &schemaNode{
			kind:  s.primitive,
			ser:   b.ser,
			deser: b.deser,
		}
		return nil
	}
	// A named type reference (record, enum, fixed). The hit rewrites the
	// canon to the resolved name, which only the namespace-qualified retry
	// changes.
	if found, err := b.tryAssignNamedRef(s.primitive, parentNS); err != nil || found {
		return err
	}
	return &unknownPrimitiveError{s.primitive}
}

// rejectCachedRefIfCustomTypeWouldMatch errors when this Parse registered a
// CustomType that would match a node inside a cached named type's subtree.
// The cached node's handlers were baked at the original Parse, so reusing
// them would silently drop your CustomType on the cached fields.
func (b *builder) rejectCachedRefIfCustomTypeWouldMatch(ref nameKey, nt *namedType) error {
	// Only types inherited across Parses are in question. definedSet is the
	// authoritative "defined this parse" test: it holds every definition this
	// parse registered, a re-registered cached name included, and it is
	// shared across nest(), so it is populated when the guard runs while
	// building a self-referential field. cached cannot make either
	// distinction.
	if b.definedSet[nt] {
		return nil
	}
	if b.inherited(ref) == nil {
		return nil
	}
	// A cached named type and the Parse referencing it must agree on whether
	// a matching CustomType is registered, since the CustomType's effect is
	// baked onto the shared cached node with no per-Schema overlay. We reject
	// both directions with the same remediation.
	var currentMatches customMatchAt
	if len(b.customTypes) > 0 {
		currentMatches = b.customMatchInSubtree(nt.node)
	}
	switch {
	case currentMatches.n != nil && !nt.hadCustomType:
		// Forward: this Parse registers a CustomType matching the cached
		// subtree, but the cached node was built without it: reusing it would
		// silently drop this Parse's custom (you get raw/unwrapped values on
		// the cached fields). Re-parse the inner type with the CustomType.
		refName := truncForError(nt.node.fullname())
		return fmt.Errorf("avro: cached type %q contains %q which would match a CustomType on this Parse; re-parse %q with the CustomType first", refName, truncForError(currentMatches.location()), refName)
	case nt.hadCustomType && currentMatches.n == nil:
		// Reverse: the cached node was built with a CustomType (its raw
		// ser/deser, and the JSON decoders of the references inside it,
		// convert values), but this Parse registers no matching
		// CustomType. Reusing it would apply the original conversion, with
		// no error, to a Schema that never opted in, giving suppressed/raw
		// values on both wire formats. Register the same CustomType in this
		// Parse, or parse the inner type without one.
		refName := truncForError(nt.node.fullname())
		return fmt.Errorf("avro: cached type %q was parsed with a CustomType affecting its subtree, but this Parse registers no matching CustomType; reusing it would apply that conversion here: register the CustomType in this Parse, or parse %q without one", refName, refName)
	}
	return nil
}

// customMatchInSubtree is the memoized entry point over
// findCustomTypeMatchInSubtree: one walk per node per parse, shared by the
// finalize stamping loop, the cache boundary guard, and the overlay
// completion. Without the memo, finalize is quadratic on a
// backward-reference chain. Two write rules keep verdicts exact on cyclic
// graphs: a clean completion writes "" for every visited node, since each
// one's reachable set is a subset of the root's; a "" that merely bubbled up
// mid-walk is not written, since a completed child can still reach a match
// through a back-edge to a node higher on the stack. A match writes its
// location for the nodes it unwinds through.
func (b *builder) customMatchInSubtree(node *schemaNode) customMatchAt {
	if m, ok := b.customMatch[node]; ok {
		return m
	}
	visited := make(map[*schemaNode]bool)
	m := b.findCustomTypeMatchInSubtree(node, visited)
	if b.customMatch != nil && m.n == nil {
		for n := range visited {
			b.customMatch[n] = customMatchAt{}
		}
	}
	return m
}

// customMatchAt is the node where a CustomType matches, and the logical type
// it matched by, if any.
type customMatchAt struct {
	n       *schemaNode
	logical string
}

// location names where m matched in an error: the type's fullname, else its
// kind and the logical type it matched by.
func (m customMatchAt) location() string {
	switch {
	case m.n.name != (nameKey{}):
		return m.n.fullname()
	case m.logical != "":
		return m.n.kind + "." + m.logical
	}
	return m.n.kind
}

// findCustomTypeMatchInSubtree is the per-node recursion step: consult the
// per-parse memo, else walk via findCustomTypeMatchInSubtreeWalk, and record
// a found match for this node on the unwind. Every node on the walk stack
// reaches the match, so the write is exact; see customMatchInSubtree for the
// full memo contract. White-box test builders may lack the memo map: reads
// of a nil map miss and writes are guarded, degrading to the unshared walk.
func (b *builder) findCustomTypeMatchInSubtree(node *schemaNode, visited map[*schemaNode]bool) customMatchAt {
	if node == nil {
		return customMatchAt{}
	}
	if m, ok := b.customMatch[node]; ok {
		return m
	}
	m := b.findCustomTypeMatchInSubtreeWalk(node, visited)
	if m.n != nil && b.customMatch != nil {
		b.customMatch[node] = m
	}
	return m
}

// findCustomTypeMatchInSubtreeWalk walks node and its descendants,
// returning the first node whose (kind, logical) would match any of
// b.customTypes, or a zero customMatchAt if no descendant matches. The visited set handles recursive types,
// named-type recursion included; node.fields, node.items, node.values,
// node.branches cover every container shape (record, array, map, union).
func (b *builder) findCustomTypeMatchInSubtreeWalk(node *schemaNode, visited map[*schemaNode]bool) customMatchAt {
	if node == nil || visited[node] {
		return customMatchAt{}
	}
	visited[node] = true
	// A parse clears a logical type it does not know, which a CustomType
	// registered now can match, so we match the one the schema has.
	effLogical := cmp.Or(node.logical, node.rootLogical)
	for _, ct := range b.customTypes {
		if node.kind == "union" {
			break // no CustomType runs on a union, only on its branches
		}
		// A wildcard (both empty) with a callback runs on every node,
		// and its callback converts values there. A cached subtree keeps
		// those conversions, as it keeps any other custom type's. A
		// wildcard with no callback changes nothing.
		if ct.LogicalType == "" && ct.AvroType == "" {
			if ct.Decode == nil && ct.Encode == nil {
				continue
			}
			return customMatchAt{n: node}
		}
		if ct.matches(node.kind, effLogical) {
			return customMatchAt{n: node, logical: effLogical}
		}
	}
	for _, f := range node.fields {
		if m := b.findCustomTypeMatchInSubtree(f.node, visited); m.n != nil {
			return m
		}
	}
	if m := b.findCustomTypeMatchInSubtree(node.items, visited); m.n != nil {
		return m
	}
	if m := b.findCustomTypeMatchInSubtree(node.values, visited); m.n != nil {
		return m
	}
	for _, br := range node.branches {
		if m := b.findCustomTypeMatchInSubtree(br, visited); m.n != nil {
			return m
		}
	}
	return customMatchAt{}
}

// Unions may not contain multiple schemas with the same type, except for
// record, fixed, and enum (of which we ensure unique names). Unions also
// cannot contain other immediate unions.
//
// If we see types we do not understand, it is possible they are referencing
// things that are not yet declared. We fixup at the very end.
func (b *builder) buildUnion(parentNS string, s *aschema) error {
	var (
		// One table for the whole union, handed to the serializer and to the
		// node below so both wires ask the same allocation. finalizeUnionNames
		// refills it in place, so neither holder can go stale.
		tags        = &unionTags{names: b.unionNames}
		ser         = &serUnion{tags: tags}
		deser       = new(deserUnion)
		missing     = make(map[int]string)
		props       map[int]map[string]any // a wrapped forward branch's extra keys
		sawTypes    = make(map[int]bool)   // by the number of the name
		branchMetas = make([]fieldMeta, len(s.union))
		branchNodes = make([]*schemaNode, len(s.union))
		// Per-branch tag spellings, collected across the loop and turned
		// into the four tag tables in one place afterward: the collision
		// rule needs every branch's exact name, so it cannot be applied
		// branch-by-branch inside the loop.
		unionStd = make([]tagName, 0, len(s.union))
		unionLog = make([]tagName, 0, len(s.union))
	)
	// A zero-branch union appends nothing below; the canon tree still
	// needs a non-nil union so the canonical writer emits `[]` (union-ness
	// is discriminated by non-nil throughout the canon walk).
	if len(s.union) == 0 {
		b.canon.union = []aschema{}
	}

	for i, us := range s.union {
		// A union counts no depth, so we refuse a nested union before we
		// build it, rather than recurse into it.
		if us.union != nil {
			return errNestedUnion
		}
		u := b.nest()
		// The name captureFwdRef hands back comes from either the
		// bare-string form (where us.primitive is set) or the wrapped form
		// {"type":"FwdName"} (where us.object.Type is set).
		branchProps := refProps(&us) // before the build, which can rewrite us
		isFwdRef, fwdName, err := captureFwdRef(u.build(parentNS, &us), "union")
		if err != nil {
			return err
		}
		if isFwdRef {
			missing[i] = fwdName
			if p := branchProps; p != nil {
				if props == nil {
					props = make(map[int]map[string]any)
				}
				props[i] = p
			}
		}
		b.unnest(u)
		branchMetas[i] = u.meta
		branchNodes[i] = u.node

		typ, err := us.unionTypeName()
		if err != nil {
			return err
		}
		// Per the spec, named types must be defined once across a union. We
		// key by resolved fullname when available, so an inline definition
		// and a reference to the same type collide, and primitives collide on
		// kind. A forward-referenced branch is not keyed here: its as-written
		// name is not yet bound, and keying it would both miss real
		// duplicates and false-reject valid unions. finalizeUnionNames
		// re-checks over the resolved names.
		if missing[i] == "" {
			key := tagName{s: typ}
			if u.node != nil && u.node.name != (nameKey{}) {
				key = tagName{node: u.node}
			}
			k := b.unionNames.number(key.key())
			if sawTypes[k] {
				return fmt.Errorf("duplicate union type %q", truncForError(key.text()))
			}
			sawTypes[k] = true
		}

		b.canon.union = append(b.canon.union, u.canon)
		ser.fns = append(ser.fns, u.ser)
		deser.fns = append(deser.fns, unionBranchDeser(u.node, u.deser))

		// Branch names for TaggedUnions wrapping.
		// u.node is nil for a forward-referenced type; use the
		// type name from the schema entry as fallback.
		var bn, ln tagName
		if u.node != nil {
			bn, ln = unionBranchNames(u.node)
		} else {
			bn, ln = tagName{s: typ}, tagName{s: typ}
		}
		unionStd = append(unionStd, bn)
		unionLog = append(unionLog, ln)
	}
	fillUnionTagTables(tags, deser, branchNodes, b.custom, unionStd, unionLog)
	// byKind serves type-name dispatch in the encoders (see
	// unionTypeNameForValue). Primitive kinds only: named branches go through
	// tagged dispatch, and the spec guarantees primitive kinds are unique
	// within a union. finalizeUnionNames need not rebuild it, since a forward
	// reference always names a named type.
	index := make([]int, len(branchNodes)) // the one-branch lists of byKind
	for i, branch := range branchNodes {
		index[i] = i
		if branch == nil {
			continue
		}
		switch branch.kind {
		case "null", "boolean", "int", "long", "float", "double", "string", "bytes":
			if tags.byKind == nil {
				tags.byKind = make(map[string][]int, len(branchNodes))
			}
			if _, exists := tags.byKind[branch.kind]; !exists {
				tags.byKind[branch.kind] = index[i : i+1]
			}
		}
	}

	switch {
	case len(s.union) == 2 && s.union[0].isNullBranch():
		b.ser = serNullUnion(ser)
		b.deser = deserNullUnion(deser)
		b.meta = b.buildNullUnionMeta(parentNS, missing, branchMetas, 1, false)
		b.meta.iface = deserNullUnionIface(&b.meta, b.deser)
	case len(s.union) == 2 && s.union[1].isNullBranch():
		b.ser = serNullSecondUnion(ser)
		b.deser = deserNullSecondUnion(deser)
		b.meta = b.buildNullUnionMeta(parentNS, missing, branchMetas, 0, true)
		b.meta.iface = deserNullUnionIface(&b.meta, b.deser)
	default:
		b.ser = ser.ser
		b.deser = deser.deser
		b.meta = fieldMeta{avroType: "union"}
	}
	if len(missing) > 0 {
		b.missing = append(b.missing, unionMissing{
			ser:      ser,
			deser:    deser,
			branches: branchNodes,
			missing:  missing,
			parentNS: parentNS,
			props:    props,
			canon:    b.canon.union,
		})
	}
	b.node = &schemaNode{
		kind:     "union",
		branches: branchNodes,
		tags:     tags,
		ser:      b.ser,
		deser:    b.deser,
	}
	return nil
}

// unionTags is a union's parse-time name lookup, answered once and asked by
// both wires. byName is findUnionBranch's accept set, built by offering every
// branch to every unionTagTiers tier; byKind routes a value whose Go type
// names an Avro primitive kind. We allocate once per union and refill in
// place, since finalizeUnionNames rebuilds after forward references bind and
// every holder must see that rebuild. The methods tolerate a nil receiver
// for hand-assembled nodes.
type unionTags struct {
	names  *unionNames      // the parse's, which numbers the tags in byName
	byName map[int]int      // the number of the tag you write, to branch index
	byKind map[string][]int // primitive branch kind to its one branch; first wins
	emit   []tagName        // the tag each branch emits under TagLogicalTypes
	shape  unionShape       // what each branch decodes to in an any

	// records has the branches that are records, where there are several and
	// no CustomType encodes them; misfit asks them.
	records []*serRecord

	// byGo has the branches whose logical type or CustomType a Go type is for.
	// byCarrier has the bytes and fixed branches for "bytes", and the string
	// and enum branches for "string", where the union has a fixed or an enum.
	// Both are in the order that prefer returns.
	byGo      map[reflect.Type][]int
	byCarrier map[string][]int
}

func (t *unionTags) branchByName(name string) (int, bool) {
	if t == nil {
		return 0, false
	}
	n, ok := t.names.lookup(name)
	if !ok {
		return 0, false
	}
	i, ok := t.byName[n]
	return i, ok
}

// unionNames numbers the names in the union tag tables of one parse, so that a
// table keys a name by its number and adding a name to a table reads none of
// the name. Every union with a branch of a named type gets the type's
// namespace and short name as the same two strings, so during the parse we
// number a name by the addresses of its strings, and read the text of each
// string once. After the parse, a lookup of a tag reads only ids, and no
// lookup writes ids, so every goroutine can share them.
type unionNames struct {
	ids map[string]map[string]int // the number of each name, by namespace and short name
	n   int                       // the number the next name gets

	// The names of each namespace string we read, and the number of each name
	// we read; both are nil after the parse.
	spaces map[nsAddr]map[string]int
	seen   map[[2]nsAddr]int

	read int // the bytes of names we read, for tests
}

// number returns the number of name, and gives name the next number where it
// has none. Only a parse calls it.
func (u *unionNames) number(name nameKey) int {
	a := [2]nsAddr{{unsafe.StringData(name.ns), len(name.ns)}, {unsafe.StringData(name.short), len(name.short)}}
	if n, ok := u.seen[a]; ok {
		return n
	}
	names, ok := u.spaces[a[0]]
	if !ok {
		u.read += len(name.ns)
		if names = u.ids[name.ns]; names == nil {
			if u.ids == nil {
				u.ids = make(map[string]map[string]int)
			}
			names = make(map[string]int)
			u.ids[name.ns] = names
		}
		if u.spaces == nil {
			u.spaces = make(map[nsAddr]map[string]int)
		}
		u.spaces[a[0]] = names
	}
	u.read += len(name.short)
	n, ok := names[name.short]
	if !ok {
		n = u.n
		u.n++
		names[name.short] = n
	}
	if u.seen == nil {
		u.seen = make(map[[2]nsAddr]int)
	}
	u.seen[a] = n
	return n
}

// lookup returns the number of name, where a parse numbered it. splitName
// reads ".x" as "x", but no tag is spelled with a leading dot.
func (u *unionNames) lookup(name string) (int, bool) {
	if u == nil || strings.LastIndexByte(name, '.') == 0 {
		return 0, false
	}
	k := splitName(name)
	n, ok := u.ids[k.ns][k.short]
	return n, ok
}

// logicalGoType returns the Go type that is for n's logical type alone: what a
// value of it decodes to in an any. It is nil for a logical type whose value is
// a plain string.
func logicalGoType(n *schemaNode) reflect.Type {
	switch n.logical {
	case "date", "timestamp-millis", "timestamp-micros", "timestamp-nanos",
		"local-timestamp-millis", "local-timestamp-micros", "local-timestamp-nanos":
		return timeType
	case "time-millis", "time-micros":
		return durationType
	case "decimal", "big-decimal":
		return bigRatType
	case "duration":
		return avroDurationType
	case "uuid":
		if n.kind == "fixed" {
			return uuidBytesType
		}
	}
	return nil
}

// customGoTypes returns the GoTypes of the CustomTypes that w has for n, behind
// their pointers. It leaves out a type that the language declares, such as a
// string, which is for the branch of its kind.
func customGoTypes(n *schemaNode, w *customWiring) (types []reflect.Type) {
	if n == nil || w == nil {
		return nil
	}
	for _, ts := range [...][]reflect.Type{w.goTypes, w.encodeTypes} {
		for _, t := range ts {
			for i := 0; i < maxIndirectDepth && t.Kind() == reflect.Pointer; i++ {
				t = t.Elem()
			}
			if t.PkgPath() != "" && !slices.Contains(types, t) {
				types = append(types, t)
			}
		}
	}
	return types
}

// prefer returns the branches that v's Go type is for, which the encoders try
// before every other branch. A value of a logical type's own Go type is that
// logical type, as in Java, fastavro, and hamba. Otherwise v's kind names a
// primitive, or for bytes a fixed and for a string an enum's symbol.
//
// only reports that no other branch may take v: a time.Duration is no plain
// number, since its int64 is nanoseconds, which no reader of a long knows.
func (t *unionTags) prefer(v reflect.Value) (first, then []int, only bool) {
	if t == nil {
		return nil, nil, false
	}
	if t.byGo != nil {
		p := v
		for ptrs := 0; followsIndirect(p, &ptrs); {
			if k := p.Kind(); k != reflect.Pointer && k != reflect.Interface {
				break
			}
			p = p.Elem()
		}
		if p.IsValid() {
			first = t.byGo[p.Type()]
			only = first != nil && p.Type() == durationType
		}
	}
	if name := unionTypeNameForValue(v); name != "" && !only {
		if then = t.byCarrier[name]; then == nil {
			then = t.byKind[name]
		}
	}
	return first, then, only
}

func (t *unionTags) branchByKind(kind string) (int, bool) {
	if t == nil {
		return 0, false
	}
	if i := t.byKind[kind]; i != nil {
		return i[0], true
	}
	return 0, false
}

// fillUnionTagTables builds a union's four tag tables: the two the decoder
// emits, a copy of the logical one that the JSON encoder and decoder emit,
// and the one the encoders and the JSON decoder resolve a written tag
// through. An exact branch name outranks a logical qualifier, so a branch
// never emits a tag the decoder would hand to a different branch. It also
// builds the union's shape, with the custom types of this parse's overlay.
func fillUnionTagTables(tags *unionTags, deser *deserUnion, branches []*schemaNode, custom map[*schemaNode]*customWiring, standard, logical []tagName) {
	tags.shape = newUnionShape(branches, custom)
	tags.byGo, tags.byCarrier = nil, nil
	isNull := func(n *schemaNode) bool { return n != nil && n.kind == "null" }
	choice := len(branches) > 2 || len(branches) == 2 && !slices.ContainsFunc(branches, isNull)
	// A CustomType's GoType is for the branch it matches. Where one claims a
	// type that other branches are for as well, the order is the union's, since
	// we cannot say which of them loses nothing.
	var byCustom map[reflect.Type]bool
	for _, n := range branches {
		for _, t := range customGoTypes(n, custom[n]) {
			if byCustom == nil {
				byCustom = make(map[reflect.Type]bool)
			}
			byCustom[t] = true
		}
	}
	for _, coarse := range []bool{false, true} {
		for i, n := range branches {
			if !choice || n == nil {
				continue
			}
			types := customGoTypes(n, custom[n])
			// A CustomType's Encode replaces a branch's built-in one.
			if t := logicalGoType(n); t != nil && !slices.Contains(types, t) && (custom[n] == nil || !custom[n].encodeSuppresses) {
				types = append(types, t)
			}
			for _, t := range types {
				// A time.Time is a timestamp before it is a date, and a
				// time.Duration has micros before millis, so neither loses
				// the rest of its value.
				if last := !byCustom[t] && (n.logical == "date" || n.logical == "time-millis"); last != coarse {
					continue
				}
				if tags.byGo == nil {
					tags.byGo = make(map[reflect.Type][]int)
				}
				tags.byGo[t] = append(tags.byGo[t], i)
			}
		}
	}
	// Bytes are a plain bytes or fixed before they are the raw form of a
	// logical one.
	for _, c := range [...]struct{ kind, named string }{{"bytes", "fixed"}, {"string", "enum"}} {
		if !choice || !slices.ContainsFunc(branches, func(n *schemaNode) bool { return n != nil && n.kind == c.named }) {
			continue
		}
		var order []int
		for _, logical := range []bool{false, true} {
			for _, kind := range []string{c.kind, c.named} {
				for i, n := range branches {
					if n != nil && n.kind == kind && (n.logical != "") == logical {
						order = append(order, i)
					}
				}
			}
		}
		if tags.byCarrier == nil {
			tags.byCarrier = make(map[string][]int, 2)
		}
		tags.byCarrier[c.kind] = order
	}
	tags.records = nil
	var records int
	for i, n := range branches {
		if n == nil || n.serRecord == nil || custom[n] != nil && custom[n].encode != nil {
			continue
		}
		if tags.records == nil {
			tags.records = make([]*serRecord, len(branches))
		}
		tags.records[i] = n.serRecord
		records++
	}
	if records < 2 {
		tags.records = nil
	}
	deser.branchNames = append(deser.branchNames[:0], standard...)
	deser.logicalNames = deser.logicalNames[:0]
	for i, ln := range logical {
		if ln != standard[i] && unionLogicalTagOwnedElsewhere(standard, i, ln) {
			ln = standard[i]
		}
		deser.logicalNames = append(deser.logicalNames, ln)
	}
	tags.shape.names = append(slices.Clip(deser.branchNames), deser.logicalNames...)
	deser.shape = tags.shape
	tags.emit = append(tags.emit[:0], deser.logicalNames...)
	// We build the accept table by offering every branch to every tier in
	// order, so it is the same set findUnionBranch accepts: across tiers
	// first write wins, and within a guarded tier a name two branches could
	// claim is registered nowhere, on both wire formats. A nil branch node
	// is an unbound forward reference; its exact name registers from
	// standard and finalizeUnionNames rebuilds later.
	if tags.byName == nil {
		tags.byName = make(map[int]int, len(standard))
	} else {
		clear(tags.byName)
	}
	// One scratch set for the whole walk. A union can carry any number of
	// branches, so "does another branch claim this name" must answer in
	// constant time per branch; the count map is allocated on first use.
	claims := make([]int, len(branches))
	claimed := make([]bool, len(branches))
	var claimCount map[int]int
	for _, tier := range unionTagTiers {
		for i, b := range branches {
			var claim nameKey
			switch {
			case b != nil:
				claim, claimed[i] = tierClaim(tier, b)
			case i == 0 || tier.name == unionTagTiers[0].name:
				// A forward reference has no node yet; its as-written name is
				// the exact-name tier's claim until finalizeUnionNames rebuilds.
				claimed[i] = false
				if tier.name == unionTagTiers[0].name && i < len(standard) {
					claim, claimed[i] = standard[i].key(), true
				}
			default:
				claimed[i] = false
			}
			if claimed[i] {
				claims[i] = tags.names.number(claim)
			}
		}
		if tier.guarded {
			if claimCount == nil {
				claimCount = make(map[int]int, len(branches))
			} else {
				clear(claimCount)
			}
			for i := range branches {
				if claimed[i] {
					claimCount[claims[i]]++
				}
			}
		}
		for i := range branches {
			if !claimed[i] {
				continue
			}
			// A name two branches could claim is registered *nowhere*: the
			// resolver refuses it rather than picking one, and the two sides
			// have to refuse the same set.
			if tier.guarded && claimCount[claims[i]] > 1 {
				continue
			}
			if _, taken := tags.byName[claims[i]]; !taken {
				tags.byName[claims[i]] = i
			}
		}
	}
}

// finalizeUnionNames re-derives a union's name-dependent artifacts after
// every forward-referenced branch node is wired, since buildUnion captured
// the unresolved as-written name in both the duplicate-branch key and the
// branch-name tables. Duplicate detection re-keys by resolved fullname, so a
// short-name forward reference and an inline definition of the same type now
// collide, and the tag tables rebuild on the resolved full name.
func finalizeUnionNames(tags *unionTags, deser *deserUnion, branches []*schemaNode, custom map[*schemaNode]*customWiring) error {
	saw := make(map[int]bool, len(branches)) // by the number of the name
	for _, n := range branches {
		key := tagName{s: n.kind}
		if n.name != (nameKey{}) {
			key = tagName{node: n}
		}
		k := tags.names.number(key.key())
		if saw[k] {
			return fmt.Errorf("duplicate union type %q", truncForError(key.text()))
		}
		saw[k] = true
	}
	std := unionStandardNames(branches)
	log := make([]tagName, len(branches))
	for i, n := range branches {
		_, log[i] = unionBranchNames(n)
	}
	fillUnionTagTables(tags, deser, branches, custom, std, log)
	return nil
}

// buildNullUnionMeta returns the fieldMeta for the 2-branch null-union
// fast path. nonNullIdx is the index of the non-null branch (1 for
// ["null", T]; 0 for ["T", "null"]). When that branch is a forward
// reference, the inner meta is queued for finalize-time fixup;
// otherwise the inner meta is copied from branchMetas.
func (b *builder) buildNullUnionMeta(parentNS string, missing map[int]string, branchMetas []fieldMeta, nonNullIdx int, nullSecond bool) fieldMeta {
	if name, isMissing := missing[nonNullIdx]; isMissing {
		inner := &fieldMeta{}
		b.mfixups = append(b.mfixups, metaFixup{meta: inner, name: name, parentNS: parentNS})
		return fieldMeta{avroType: "nullunion", nullSecond: nullSecond, inner: inner}
	}
	inner := new(fieldMeta)
	*inner = branchMetas[nonNullIdx]
	return fieldMeta{avroType: "nullunion", nullSecond: nullSecond, inner: inner}
}

func (b *builder) buildComplex(parentNS string, s *aschema) error {
	// If this object is a primitive in the shape of a complex, we convert
	// this to a primitive.
	o := s.object

	// Save original logical type before validation clears unknown ones.
	origLogical := o.Logical
	o.rootLogical = o.Logical
	if err := o.validateLogical(); err != nil {
		return err
	}
	// Restore unknown logical types if a registered CustomType matches.
	if o.Logical == "" && origLogical != "" {
		for _, ct := range b.customTypes {
			if ct.LogicalType == origLogical {
				o.Logical = origLogical
				break
			}
		}
	}

	if ser, isPrimitive := serPrimitive[o.Type]; isPrimitive {
		return b.buildPrimitiveObject(o, ser)
	}

	// A named-type reference wrapped in an object, {"type":"Node"} with no
	// type-defining keys, which Java's parser accepts. A forward reference
	// returns unknownPrimitiveError so the caller can queue a fixup, as on
	// the bare-string path. Any type-defining key present means you are
	// defining a new type, so we fall through to the regular dispatch. An
	// object whose type is a complex kind declares that kind, as in the spec,
	// Java, and fastavro, even when a type named after the kind is in scope:
	// {"type":"array"} is an array missing its items, and only the bare
	// string "array" names that type.
	if !isComplexKind(o.Type) && o.Name == "" &&
		len(o.Fields) == 0 && len(o.Symbols) == 0 &&
		o.Items == nil && o.Values == nil && o.Size == nil {
		if found, err := b.tryAssignNamedRef(o.Type, parentNS); err != nil || found {
			return err
		}
		// Not a declared named type: treat it as a forward reference. The
		// caller (record-field build, union dispatch, etc.) catches
		// unknownPrimitiveError and queues a fixup keyed on the name in the
		// error.
		b.canon = aschema{primitive: o.Type}
		return &unknownPrimitiveError{o.Type}
	}

	// Canonical form keeps only type, name, fields, symbols, items, values,
	// and size, per the spec's STRIP rule. "error" normalizes to "record" so
	// the fingerprint matches Java and fastavro; Root().Type and String()
	// still preserve the as-written "error".
	canonType := o.Type
	if canonType == "error" {
		canonType = "record"
	}
	// The canonical object takes only the key its kind binds. Another kind's
	// key on this object ("size" on an array, say) is inert metadata, as in
	// Java (SCHEMA_RESERVED) and fastavro. Nothing below builds from a stray
	// key. Leaving the stray key off here keeps the key, and any type defined
	// inside the key, out of the canonical form and out of every walk of the
	// canonical tree. The metadata tree carries the key as written.
	canonObj := &aobject{Type: canonType}
	switch canonType {
	case "record":
		canonObj.Fields = o.Fields
	case "enum":
		canonObj.Symbols = o.Symbols
	case "array":
		canonObj.Items = o.Items
	case "map":
		canonObj.Values = o.Values
	case "fixed":
		canonObj.Size = o.Size
	}
	b.canon = aschema{object: canonObj}

	// A stray "name" or "namespace" on an unnamed kind is inert metadata, as
	// in Java (SCHEMA_RESERVED) and fastavro: it defines no type, scopes
	// nothing (the metadata walkers key naming on the kind too), and stays
	// out of the canonical form. The metadata tree carries it as written.
	if isNamedKind(o.Type) {
		if err := b.bindDefinitionName(o, parentNS, canonObj); err != nil {
			return err
		}
	}

	switch o.Type {
	case "record", "error":
		return b.buildRecord(o)
	case "enum":
		return b.buildEnum(o)
	case "array":
		return b.buildArray(parentNS, o)
	case "map":
		return b.buildMap(parentNS, o)
	case "fixed":
		return b.buildFixed(o)
	}
	return fmt.Errorf("unknown complex type %q", truncForError(o.Type))
}

// buildPrimitiveObject builds a primitive written in object form,
// {"type":"int",...}: the base ser/deser, or the logical-type pair where
// the logical is valid for the kind and no CustomType suppresses it.
func (b *builder) buildPrimitiveObject(o *aobject, ser serfn) error {
	// "bytes" is the only primitive underlying validateLogical permits for
	// decimal; fixed is built on the named-type path. The gate matters
	// because the CustomType resurrection above can restore a dropped
	// decimal onto any primitive with o.Precision still nil. A resurrected
	// logical on another primitive takes the plain path, where the
	// CustomType wraps the base ser/deser.
	if o.Logical == "decimal" && o.Type == "bytes" {
		scale := 0
		if o.Scale != nil {
			scale = *o.Scale
		}
		// Per-direction suppression, as on the timestamp/uuid path: the
		// built-in encoder stays unless you provided an Encode, while any
		// matching CustomType suppresses the built-in decoder. One gate
		// for both would break encoding *big.Rat with a Decode-only
		// CustomType.
		if b.hasMatchingCustomTypeWithEncode(o.Type, o.Logical) {
			b.ser = ser
		} else {
			b.ser = (&serBytesDecimal{precision: *o.Precision, scale: scale}).ser
		}
		b.deser = b.logicalDeser(o.Type, o.Logical, deserPrimitive[o.Type], (&deserBytesDecimal{scale: scale}).deser)
		b.canon = aschema{primitive: o.Type}
		b.meta = fieldMeta{avroType: o.Type, logical: o.Logical}
		nd := &schemaNode{
			kind:        o.Type,
			logical:     o.Logical,
			rootLogical: o.rootLogical,
			ser:         b.ser,
			deser:       b.deser,
			precision:   *o.Precision,
			scale:       scale,
		}
		b.node = nd
		return nil
	}
	if o.Logical == "big-decimal" && o.Type == "bytes" {
		if b.hasMatchingCustomTypeWithEncode(o.Type, o.Logical) {
			b.ser = ser
		} else {
			b.ser = (&serBigDecimal{}).ser
		}
		b.deser = b.logicalDeser(o.Type, o.Logical, deserPrimitive[o.Type], (&deserBigDecimal{}).deser)
		b.canon = aschema{primitive: o.Type}
		b.meta = fieldMeta{avroType: o.Type, logical: o.Logical}
		nd := &schemaNode{
			kind:        o.Type,
			logical:     o.Logical,
			rootLogical: o.rootLogical,
			ser:         b.ser,
			deser:       b.deser,
		}
		b.node = nd
		return nil
	}
	b.ser = ser
	b.deser = deserPrimitive[o.Type]
	// The logical serializer accepts a strict superset of the base one,
	// but only where the logical is valid for this kind: the CustomType
	// resurrection can restore a soft-dropped logical onto a kind it is
	// not valid for, and logicalSer keys on the name alone, so without
	// the gate binary would apply serUUID on bytes while the JSON path
	// stays raw. The deser gate on a matching CustomType is independent:
	// a CustomType naming a different AvroType resurrects the logical
	// without matching for suppression.
	if logSer := logicalSers[o.Logical]; logSer != nil && logicalUnderlyingAcceptsObject(o) {
		b.ser = logSer
	}
	if logDeser := logicalDesers[o.Logical]; logDeser != nil && logicalUnderlyingAcceptsObject(o) {
		b.deser = b.logicalDeser(o.Type, o.Logical, b.deser, logDeser)
	}
	b.canon = aschema{primitive: o.Type}
	b.meta = fieldMeta{avroType: o.Type, logical: o.Logical}
	nd := &schemaNode{
		kind:        o.Type,
		logical:     o.Logical,
		rootLogical: o.rootLogical,
		ser:         b.ser,
		deser:       b.deser,
	}
	// o.Precision/o.Scale are not copied here: the node
	// fields hold validated decimal parameters only (the bytes-decimal
	// branch above and the fixed build's decimal arm). On this path the
	// keys were never consumed (a soft-dropped/resurrected decimal on a
	// wrong carrier, or a stray placement), so their values are
	// unvalidated inert metadata, surfaced through extra as props instead.
	b.node = nd
	return nil
}

// bindDefinitionName resolves a named definition's fullname against the
// enclosing scope, validates the name and the namespace attribute, and
// refuses a primitive name or a duplicate. The resolved name sets o.key and
// canonObj.key, and the namespace attribute is consumed.
func (b *builder) bindDefinitionName(o *aobject, parentNS string, canonObj *aobject) error {
	if err := b.validFullnameErr(o.Name); err != nil {
		return fmt.Errorf("invalid %s name %q: %w", truncForError(o.Type), truncForError(o.Name), err)
	}
	// The namespace attribute is a dot-separated sequence of names and
	// owes the same grammar as the name; without this
	// {"name":"R","namespace":"bad ns"} would skip validation while the
	// identical fullname {"name":"bad ns.R"} is rejected, and the
	// canonical form would fail to re-parse. A dotted name ignores the
	// attribute per the spec, and "" is the null-namespace escape.
	if o.Namespace != nil && *o.Namespace != "" && !strings.Contains(o.Name, ".") {
		if err := b.validFullnameErr(*o.Namespace); err != nil {
			return fmt.Errorf("invalid %s namespace %q: %w", truncForError(o.Type), truncForError(*o.Namespace), err)
		}
	}
	// We do not name-validate aliases: the spec says any string is
	// accepted as an alias, so evolution can alias a valid name to a
	// writer's illegal legacy name, and fastavro validates none. Java
	// validates type aliases but not field aliases. qualifyAliases still
	// applies namespace qualification and the leading-dot escape.
	ns, hasNS := "", false
	if o.Namespace != nil {
		ns, hasNS = *o.Namespace, true
	}
	// The children build under o.key, so their enclosing namespace is
	// o.key.ns.
	o.key = scopeKey(o.Name, ns, hasNS, parentNS)
	// Per the Avro spec (Names): a primitive type name has no namespace and may
	// not name a record/enum/fixed, so we refuse a primitive short name only in
	// the null namespace (a namespaced "a.int" has fullname "a.int"). Matches
	// Java's NamedSchema "may not be named after primitives".
	if _, isPrim := serPrimitive[o.key.short]; isPrim && o.key.ns == "" {
		return fmt.Errorf("%s may not be named after the primitive type %q", truncForError(o.Type), truncForError(o.key.short))
	}
	o.Namespace = nil    // canonical form omits namespace
	canonObj.key = o.key // the canonical form writes the fullname
	// A re-parse of a string registers the names it defined before again, so
	// that they get this parse's CustomType wiring.
	if b.named.get(o.key) != nil || b.inherited(o.key) != nil {
		return fmt.Errorf("duplicate named type %q", truncForError(o.key.fullname()))
	}
	return nil
}

// buildChild builds a child schema in a nested builder, reporting a forward
// reference by name rather than as an error, and hands the nested builder
// back with its canon set to the as-written name on a forward reference.
func (b *builder) buildChild(parentNS string, s *aschema, ctxLabel string) (child *builder, isFwdRef bool, fwdName string, err error) {
	child = b.nest()
	isFwdRef, fwdName, err = captureFwdRef(child.build(parentNS, s), ctxLabel)
	if err != nil {
		return nil, false, "", err
	}
	b.unnest(child)
	if isFwdRef {
		child.canon = aschema{primitive: fwdName}
	}
	return child, isFwdRef, fwdName, nil
}

func (b *builder) buildRecord(o *aobject) error {
	// The field aliases ride on the node; the canonical fields built below
	// strip them.
	fieldAliases := make([][]string, len(o.Fields))
	for i, f := range o.Fields {
		fieldAliases[i] = f.Aliases
	}
	// The fields attribute is required (Java: "Record has no fields"),
	// while an *empty* array is the legal empty record. Same
	// missing-vs-empty discrimination as enum symbols: we materialize
	// "fields":[] as a non-nil empty slice and leave the attribute's
	// absence as nil.
	if o.Fields == nil {
		return errors.New("record is missing fields")
	}

	// We create the record ser/deser and register early so
	// self-referencing fields (e.g. array items, map values)
	// can resolve the type by name during field building.
	sr := &serRecord{fields: make([]serRecordField, 0, len(o.Fields))}
	dr := &deserRecord{fields: make([]deserRecordField, 0, len(o.Fields))}
	b.ser = sr.ser
	b.deser = dr.deser
	b.meta = fieldMeta{avroType: "record", serRecord: sr, deserRecord: dr}

	nd := &schemaNode{
		kind:        "record",
		name:        o.key,
		full:        new(atomic.Pointer[string]),
		logical:     o.Logical,
		rootLogical: o.rootLogical,
		aliases:     qualifyAliases(o.Aliases, o.key.ns),
		bareAliases: bareAliasShorts(o.Aliases),
		ser:         b.ser,
		deser:       b.deser,
		serRecord:   sr,
		deserRecord: dr,
		fields:      make([]fieldNode, 0, len(o.Fields)),
	}
	// A reference inside the record's own fields wires its custom types
	// before build sets the props, so the node has them from the start.
	if len(o.extra) > 0 {
		nd.props = o.extra
	}
	// dr.fieldSkips compiles from the node and the parse's skippers at decode
	// time, after finalize has run every field fixup.
	dr.node = nd
	dr.skippers = b.skippers
	b.registerNamed(o.key, &namedType{node: nd})
	b.node = nd

	names := make([]string, 0, len(o.Fields))
	seenFields := make(map[string]bool, len(o.Fields))
	for i, of := range o.Fields {
		if err := b.validNameErr(of.Name); err != nil {
			return fmt.Errorf("invalid field name %q: %w", truncForError(of.Name), err)
		}
		// We do not name-validate field aliases: per the Avro spec any
		// string is accepted as an alias, so a reader can alias a writer's
		// illegal/legacy field name. We match them as-is against writer
		// field names during resolution, like Java and fastavro.
		if seenFields[of.Name] {
			return fmt.Errorf("duplicate record field name %q", truncForError(of.Name))
		}
		seenFields[of.Name] = true
		// Written-ness, not non-emptiness, admits the value: "order":"" is
		// a written order and not one of the spec's three, so it fails
		// like any other non-spec spelling. The comparison is exact-case:
		// Apache Avro upper-cases before its lookup, but reserved
		// attribute values match by exact spelling here.
		if of.orderSet && of.Order != "ascending" && of.Order != "descending" && of.Order != "ignore" {
			return fmt.Errorf("invalid field order %q for field %q", truncForError(of.Order), truncForError(of.Name))
		}
		fieldProps := refProps(of.Type) // before the build, which can rewrite of.Type
		bf, isFwdRef, fwdRefName, err := b.buildChild(o.key.ns, of.Type, "record field")
		if err != nil {
			return err
		}
		*of.Type = bf.canon // a copy, so that the schema does not keep bf
		o.Fields[i] = afield{
			Name:       of.Name,
			Type:       of.Type,
			hasDefault: len(of.Default) > 0,
		}
		meta := new(fieldMeta)
		*meta = bf.meta
		fieldIdx := len(sr.fields)
		// The ser, deser, and node fields only read nameVal, so they share one.
		nameVal := reflect.ValueOf(of.Name)
		sr.fields = append(sr.fields, serRecordField{
			name:    of.Name,
			nameVal: nameVal,
			fn:      bf.ser,
			meta:    meta,
		})
		drf := deserRecordField{
			name:    of.Name,
			nameVal: nameVal,
			fn:      bf.deser,
			fnIface: ifaceFnFor(meta),
			meta:    meta,
		}
		fn := fieldNode{
			name:    of.Name,
			nameVal: nameVal,
			aliases: fieldAliases[i],
			node:    bf.node,
		}
		if isFwdRef {
			fix := recordFieldFixup{
				nd:       nd,
				idx:      fieldIdx,
				name:     fwdRefName,
				parentNS: o.key.ns, // fields build in the record's namespace
				canon:    of.Type,
				props:    fieldProps,
			}
			b.fieldFixups = append(b.fieldFixups, fix)
		}
		if len(of.Default) > 0 {
			// The default can fill a nested record from fields that this parse
			// has not read yet, so finalize resolves and encodes it.
			fn.hasDefault = true
			b.defaultFixups = append(b.defaultFixups, defaultFixup{nd, fieldIdx, unmarshalDefault(of.Default)})
		} else if bf.canon.isNullableUnion() {
			// Per the Avro spec, a union whose first branch is "null"
			// implicitly defaults to null when no explicit default is given.
			// fn.defaultVal stays nil: the JSON encoder treats a nil
			// default as the null encoding.
			fn.hasDefault = true
			sr.fields[fieldIdx].defaultBytes = []byte{0} // varint 0 = null branch
			sr.fields[fieldIdx].hasDefault = true
		}
		dr.fields = append(dr.fields, drf)
		nd.fields = append(nd.fields, fn)
		names = append(names, of.Name)
	}
	sr.names = names
	dr.names = names
	// DecodeJSON routes record keys through fieldIdx, so every alias maps
	// beside the canonical name; the binary side does the same through
	// readerFieldLookup. Aliases share one namespace with names within a
	// record, per the spec, so a later name shadowing a prior alias or a
	// later alias shadowing a prior name both reject. Checking only the
	// alias side would let [{name:"a",aliases:["x"]},{name:"x"}] parse and
	// route differently from Java's applyAliases.
	nd.fieldIdx = make(map[string]int, len(nd.fields))
	for i, f := range nd.fields {
		if _, exists := nd.fieldIdx[f.name]; exists {
			return fmt.Errorf("record field name %q collides with another field name or alias", truncForError(f.name))
		}
		nd.fieldIdx[f.name] = i
		for _, a := range f.aliases {
			if _, exists := nd.fieldIdx[a]; exists {
				return fmt.Errorf("record field alias %q collides with another field name or alias", truncForError(a))
			}
			nd.fieldIdx[a] = i
		}
	}
	for _, site := range b.sites[nd] {
		fn := site.decodeJSON
		*site = *nd
		site.decodeJSON = fn
	}
	return nil
}

func (b *builder) buildEnum(o *aobject) error {
	// The symbols attribute is required (Java: "Enum has no symbols"), but
	// an *empty* array is legal: the spec asks only for "a JSON array,
	// listing symbols", and Java, fastavro and avro-rs all accept zero.
	// Such an enum has no valid values, so every encode/decode errors, but
	// the schema parses, which matters for passing through foreign schemas
	// carrying a degenerate enum the data never uses.
	if o.Symbols == nil {
		return errors.New("enum is missing symbols")
	}
	seenSymbols := make(map[string]bool, len(o.Symbols))
	for _, e := range o.Symbols {
		if err := b.validNameErr(e); err != nil {
			return fmt.Errorf("invalid enum symbol %q: %w", truncForError(e), err)
		}
		if seenSymbols[e] {
			return fmt.Errorf("duplicate enum symbol %q", truncForError(e))
		}
		seenSymbols[e] = true
	}
	symbolIdx := enumSymbolIndex(o.Symbols)
	b.ser = newSerEnum(o.Symbols, symbolIdx).ser
	b.deser = newDeserEnum(o.Symbols).deser
	b.meta = fieldMeta{avroType: "enum"}

	nd := &schemaNode{
		kind:        "enum",
		name:        o.key,
		full:        new(atomic.Pointer[string]),
		logical:     o.Logical,
		rootLogical: o.rootLogical,
		aliases:     qualifyAliases(o.Aliases, o.key.ns),
		bareAliases: bareAliasShorts(o.Aliases),
		symbols:     o.Symbols,
		symbolIdx:   symbolIdx,
		ser:         b.ser,
		deser:       b.deser,
	}
	if len(o.Default) > 0 {
		// The default must be a JSON string token naming a symbol, decided
		// by token type before the membership check: on a non-string body
		// json.Unmarshal leaves "", which can be a member under a
		// WithLaxNames validator that accepts empty components. Neither
		// fastavro nor Java binds a non-string enum default.
		tok := bytes.TrimSpace(o.Default)
		var defStr string
		if len(tok) == 0 || tok[0] != '"' || json.Unmarshal(tok, &defStr) != nil {
			return fmt.Errorf("enum default %s is not a string", truncForError(string(tok)))
		}
		if !seenSymbols[defStr] {
			return fmt.Errorf("enum default %q is not a member of symbols", truncForError(defStr))
		}
		nd.enumDef = defStr
		nd.hasEnumDef = true
	}
	b.registerNamed(o.key, &namedType{node: nd})
	b.node = nd
	return nil
}

func (b *builder) buildArray(parentNS string, o *aobject) error {
	if o.Items == nil {
		return errors.New("array is missing items schema")
	}
	itemProps := refProps(o.Items) // before the build, which can rewrite o.Items
	af, isFwdRef, fwdRefName, err := b.buildChild(parentNS, o.Items, "array")
	if err != nil {
		return err
	}
	// In place, since b.canon has the same Items, and a copy, so that the
	// schema does not keep af.
	*o.Items = af.canon
	sa := &serArray{serItem: af.ser}
	da := &deserArray{deserItem: af.deser, items: af.node}
	// The same gate as the unsafe []*record field (tryCompileFieldDeser): a
	// forward reference is not wired yet, and a custom type wraps deserItem.
	if !isFwdRef && !af.meta.hasCustomType && af.meta.deserRecord != nil {
		da.rec = af.meta.deserRecord
	}
	// Specialized array ser/deser fast paths bypass the inner
	// schema's wrapped ser/deser functions. They are correct only
	// when no per-element conversion is needed: no custom type,
	// no logical type, and no forward reference. The inner ser/
	// deser aren't wired until finalize() resolves the fwd-ref,
	// so the fast-path closure would capture nil fns at build
	// time.
	if isFwdRef || af.meta.hasCustomType || af.meta.logical != "" {
		b.ser = sa.ser
	} else if info, ok := primFast[af.canon.primitive]; ok && af.canon.ns == "" {
		b.ser = info.serArrayFn(sa)
		da.fastLoop = info.deserArrayLoop
		da.fastElemKind = info.elemKind
		da.fastIfaceLoop = info.deserArrayIfaceLoop
		da.nativeLoop = info.deserArrayNative
	} else {
		b.ser = sa.ser
	}
	// Items with no primFast loop but an iface-direct decoder, such as a null
	// union or bytes, decode into a []any through that decoder.
	if !isFwdRef && da.fastIfaceLoop == nil {
		if fn := ifaceFnFor(&af.meta); fn != nil {
			da.fastIfaceLoop = deserArrayFnIfaceLoop(fn)
		}
	}
	b.deser = da.deser
	inner := new(fieldMeta)
	*inner = af.meta
	b.meta = fieldMeta{avroType: "array", inner: inner}
	da.itemMeta = inner
	arrayNode := &schemaNode{
		kind:        "array",
		logical:     o.Logical,
		rootLogical: o.rootLogical,
		items:       af.node,
		ser:         b.ser,
		deser:       b.deser,
	}
	b.node = arrayNode
	// The fixup below sets the item minimum wherever an array reads it. The
	// array readers, safe and unsafe, bound block counts with it, and the array
	// writers ask whether it is 0: da is the safe decoder, sa the safe encoder,
	// inner has the unsafe paths' minimum, and EncodeJSON reads arrayNode.
	b.minFixups = append(b.minFixups, minFixup{&arrayNode.items, func(items *schemaNode) bool {
		n := items.minBytes
		da.minItemBytes, inner.minBytes = n, n
		sa.zeroByteItems, arrayNode.zeroByteItems = n == 0, n == 0
		return n == 0
	}})
	if isFwdRef {
		// finalize() wires the fwd-ref's resolved node. We capture
		// pointers to every wire-side slot that depends on the
		// resolved type so the fixup can patch them once
		// b.named has fwdRefName.
		b.containerFixups = append(b.containerFixups, containerFixup{
			serItem:   &sa.serItem,
			deserItem: &da.deserItem,
			nodeChild: &arrayNode.items,
			canon:     o.Items,
			name:      fwdRefName,
			parentNS:  parentNS,
			props:     itemProps,
			ctxLabel:  "array",
		})
	}
	return nil
}

func (b *builder) buildMap(parentNS string, o *aobject) error {
	if o.Values == nil {
		return errors.New("map is missing values schema")
	}
	valueProps := refProps(o.Values) // before the build, which can rewrite o.Values
	mf, isFwdRef, fwdRefName, err := b.buildChild(parentNS, o.Values, "map")
	if err != nil {
		return err
	}
	*o.Values = mf.canon // in place and a copy, as in buildArray
	sm := &serMap{serItem: mf.ser}
	dm := &deserMap{deserItem: mf.deser}
	// The same gate as the unsafe []*record field (tryCompileFieldDeser): a
	// forward reference is not wired yet, and a custom type wraps deserItem.
	if !isFwdRef && !mf.meta.hasCustomType && mf.meta.deserRecord != nil {
		dm.rec = mf.meta.deserRecord
	}
	// Same gate as the array case above: we skip specialization when
	// values have a custom type, a logical type, or a forward
	// reference (the fast-path closure can't capture an unresolved
	// inner ser/deser).
	if isFwdRef || mf.meta.hasCustomType || mf.meta.logical != "" {
		b.ser = sm.ser
	} else if info, ok := primFast[mf.canon.primitive]; ok && mf.canon.ns == "" {
		b.ser = info.serMapFn(sm)
		dm.fastBlock = info.deserMapBlock
		dm.fastElemKind = info.elemKind
		dm.fastIfaceVal = info.deserMapIfaceVal
		dm.nativeBlock = info.deserMapNative
	} else {
		b.ser = sm.ser
	}
	// The same for values as for array items above.
	if !isFwdRef && dm.fastIfaceVal == nil {
		dm.fastIfaceVal = ifaceFnFor(&mf.meta)
	}
	b.deser = dm.deser
	b.meta = fieldMeta{avroType: "map"}
	mapNode := &schemaNode{
		kind:        "map",
		logical:     o.Logical,
		rootLogical: o.rootLogical,
		values:      mf.node,
		ser:         b.ser,
		deser:       b.deser,
	}
	b.node = mapNode
	// minEntryBytes = 1 (empty-key length varint) + values' minimum wire bytes.
	// Matches deserArray.minItemBytes in spirit; bounds block-count against
	// remaining-buffer to prevent memory amplification on hostile input.
	b.minFixups = append(b.minFixups, minFixup{&mapNode.values, func(values *schemaNode) bool {
		dm.minEntryBytes = 1 + values.minBytes
		return false
	}})
	if isFwdRef {
		b.containerFixups = append(b.containerFixups, containerFixup{
			serItem:   &sm.serItem,
			deserItem: &dm.deserItem,
			nodeChild: &mapNode.values,
			canon:     o.Values,
			name:      fwdRefName,
			parentNS:  parentNS,
			ctxLabel:  "map",
			props:     valueProps,
		})
	}
	return nil
}

func (b *builder) buildFixed(o *aobject) error {
	if o.Size == nil {
		return errors.New("fixed is missing size")
	}
	size := int(*o.Size)
	// Size 0 is legal, and the upper bound is unbounded at parse as in
	// fastavro and avro-rs; a size beyond the datum fails at encode or
	// decode. No parse-time path may allocate proportional to this size.
	if size < 0 {
		return fmt.Errorf("invalid fixed size %v", size)
	}
	// Per-direction suppression: the built-in encoder stays unless you
	// provided an Encode, while any matching CustomType suppresses the
	// built-in decoder. One gate for both would route a Decode-only
	// CustomType onto raw serSize, which cannot accept *big.Rat.
	hasEnc := b.hasMatchingCustomTypeWithEncode("fixed", o.Logical)
	switch o.Logical {
	case "duration":
		// serDuration always emits 12 bytes, and the CustomType
		// resurrection can restore a duration validateLogical dropped
		// for a wrong size, so a wrong-size fixed keeps the raw serSize,
		// matching the suppressed decoder.
		if hasEnc || !logicalUnderlyingAccept["duration"](o) {
			b.ser = (&serSize{size}).ser
		} else {
			b.ser = serDuration
		}
		// deserDuration always reads 12 bytes, so it is only correct for a
		// size-12 fixed. Mirror the ser gate: a wrong-size duration (which
		// validateLogical soft-drops and a CustomType can resurrect) keeps
		// the raw deserFixed{size}, matching the plain fixed and the kind/
		// size-checked JSON decode.
		b.deser = (&deserFixed{size}).deser
		if logicalUnderlyingAccept["duration"](o) {
			b.deser = b.logicalDeser("fixed", o.Logical, b.deser, deserDuration)
		}
	case "decimal":
		scale := 0
		if o.Scale != nil {
			scale = *o.Scale
		}
		if hasEnc {
			b.ser = (&serSize{size}).ser
		} else {
			b.ser = (&serFixedDecimal{size: size, precision: *o.Precision, scale: scale}).ser
		}
		b.deser = b.logicalDeser("fixed", o.Logical, (&deserFixed{size}).deser, (&deserFixedDecimal{size: size, scale: scale}).deser)
	case "uuid":
		// serFixedUUIDReflect always emits 16 bytes, so it is only correct for
		// a size-16 fixed. validateLogical soft-drops a uuid on a wrong
		// size, but the CustomType resurrection can restore it. Without
		// the size gate serFixedUUIDReflect would write 16 bytes into a
		// size != 16 fixed, a wire this schema's own deserFixed{size}
		// reader (and the JSON arm) cannot read. logicalUnderlyingAccept
		// is the same size predicate validateLogical uses to soft-drop.
		if hasEnc || !logicalUnderlyingAccept["uuid"](o) {
			b.ser = (&serSize{size}).ser
		} else {
			b.ser = serFixedUUIDReflect
		}
		// deserFixedUUIDReflect always reads 16 bytes; mirror the ser gate so a
		// wrong-size resurrected uuid keeps the raw deserFixed{size}.
		b.deser = (&deserFixed{size}).deser
		if logicalUnderlyingAccept["uuid"](o) {
			b.deser = b.logicalDeser("fixed", o.Logical, b.deser, deserFixedUUIDReflect)
		}
	default:
		b.ser = (&serSize{size}).ser
		b.deser = (&deserFixed{size}).deser
	}
	b.meta = fieldMeta{avroType: "fixed", logical: o.Logical}
	nd := &schemaNode{
		kind:        "fixed",
		name:        o.key,
		full:        new(atomic.Pointer[string]),
		rootLogical: o.rootLogical,
		aliases:     qualifyAliases(o.Aliases, o.key.ns),
		bareAliases: bareAliasShorts(o.Aliases),
		logical:     o.Logical,
		size:        size,
		ser:         b.ser,
		deser:       b.deser,
	}
	if o.Logical == "decimal" && o.Precision != nil {
		nd.precision = *o.Precision
		if o.Scale != nil {
			nd.scale = *o.Scale
		}
	}
	b.node = nd
	b.registerNamed(o.key, &namedType{node: nd})
	return nil
}

// bareAliasShorts collects the aliases declared without any dot, as written.
// A dotted alias is an explicit fullname and matches only exactly; a bare
// alias also short-name-matches a writer type in any namespace, fastavro's
// raw-string tier. The declared spelling is required: after qualification a
// same-namespace "a.Old" is indistinguishable from bare "Old".
func bareAliasShorts(aliases []string) []string {
	var shorts []string
	for _, a := range aliases {
		if !strings.Contains(a, ".") {
			shorts = append(shorts, a)
		}
	}
	return shorts
}

func qualifyAliases(aliases []string, ns string) []nameKey {
	if len(aliases) == 0 {
		return nil
	}
	out := make([]nameKey, len(aliases))
	for i, a := range aliases {
		switch {
		case strings.ContainsRune(a, '.'):
			// Dotted aliases follow the names' dot rule: a single leading dot
			// with a dotless remainder is the null-namespace escape, and any
			// other dotted spelling is a fullname verbatim. Java's Name
			// constructor nulls the space only when it is empty, so ".a.b"
			// keeps its space; stripping any leading dot here made alias
			// ".a.b" match writer "a.b", which neither Java nor fastavro does.
			out[i] = scopeKey(a, "", false, "")
		default:
			out[i] = nameKey{ns, a}
		}
	}
	return out
}

// logicalUnderlyingAccept maps known logical types to the predicate deciding
// whether the carrier's Avro type is permitted. A mismatch soft-drops the
// logical, per spec. "decimal" is handled inline in validateLogical, since
// its precision/scale validation does not fit a predicate.
var logicalUnderlyingAccept = map[string]func(o *aobject) bool{
	"uuid": func(o *aobject) bool {
		return o.Type == "string" || (o.Type == "fixed" && o.Size != nil && int(*o.Size) == 16)
	},
	"date":                   func(o *aobject) bool { return o.Type == "int" },
	"time-millis":            func(o *aobject) bool { return o.Type == "int" },
	"time-micros":            func(o *aobject) bool { return o.Type == "long" },
	"timestamp-millis":       func(o *aobject) bool { return o.Type == "long" },
	"timestamp-micros":       func(o *aobject) bool { return o.Type == "long" },
	"timestamp-nanos":        func(o *aobject) bool { return o.Type == "long" },
	"local-timestamp-millis": func(o *aobject) bool { return o.Type == "long" },
	"local-timestamp-micros": func(o *aobject) bool { return o.Type == "long" },
	"local-timestamp-nanos":  func(o *aobject) bool { return o.Type == "long" },
	"big-decimal":            func(o *aobject) bool { return o.Type == "bytes" },
	// Duration on non-fixed, or fixed with size != 12, soft-drops, as in
	// Java and hamba.
	"duration": func(o *aobject) bool {
		return o.Type == "fixed" && o.Size != nil && int(*o.Size) == 12
	},
}

// logicalUnderlyingAcceptsObject reports whether o.Logical is valid on o's
// Avro underlying type and size, the one predicate the primitive build's
// logical ser/deser selection gates on. It is false for decimal, which
// validateLogical handles inline, and for any logical with no name-keyed
// codec, where the gate is moot.
func logicalUnderlyingAcceptsObject(o *aobject) bool {
	accept := logicalUnderlyingAccept[o.Logical]
	return accept != nil && accept(o)
}

func (o *aobject) validateLogical() error {
	switch o.Logical {
	case "":
		// No logical type. Stray precision/scale are inert metadata;
		// see the note below the switch.

	case "decimal":
		// A wrong underlying type soft-drops, as the spec implies, but
		// precision/scale constraints are explicit rules, so violating them
		// hard-rejects, as fastavro does. Java soft-drops to bare bytes,
		// which would turn a producer-declared decimal into plain bytes.
		if o.Type != "bytes" && o.Type != "fixed" {
			o.Logical = ""
			return nil
		}
		if o.Precision == nil {
			return fmt.Errorf("decimal logical type requires precision")
		}
		if *o.Precision <= 0 {
			return fmt.Errorf("decimal precision %d must be positive", *o.Precision)
		}
		scale := 0
		if o.Scale != nil {
			scale = *o.Scale
		}
		if scale < 0 {
			return fmt.Errorf("decimal scale %d must not be negative", scale)
		}
		if scale > *o.Precision {
			return fmt.Errorf("decimal scale %d exceeds precision %d", scale, *o.Precision)
		}
		// The scale drives 10^scale allocations in bytesToRat and ratToUnscaled
		// at every decode and encode, so we bound it. The precision may name
		// every digit of the longest unscaled value that Decode reads.
		if scale > decimalScaleLimit {
			return fmt.Errorf("decimal scale %d exceeds %d limit", scale, decimalScaleLimit)
		}
		if *o.Precision > maxDecimalPrecision {
			return fmt.Errorf("decimal precision %d exceeds %d limit", *o.Precision, maxDecimalPrecision)
		}
		if o.Type == "fixed" && o.Size != nil {
			maxDigits := maxDecimalDigits(int(*o.Size))
			if *o.Precision > maxDigits {
				return fmt.Errorf("decimal precision %d exceeds fixed(%d) capacity %d", *o.Precision, *o.Size, maxDigits)
			}
		}
		return nil

	// A wrong underlying type soft-drops, per the spec: "implementations
	// should ignore the logical type and use the underlying Avro type". Java,
	// fastavro and hamba all agree.
	default:
		if accept, known := logicalUnderlyingAccept[o.Logical]; known {
			if !accept(o) {
				o.Logical = ""
			}
		} else {
			// Per the Avro spec, unknown logical types are ignored and the
			// underlying type is used as-is.
			o.Logical = ""
		}
	}

	// Leftover precision/scale anywhere but the decimal arm are inert
	// metadata, not a parse error: the spec permits undefined attributes,
	// Java never consults precision without a logicalType, and fastavro
	// accepts every placement. They ride to Props.
	return nil
}

// maxDecimalDigits returns the maximum number of decimal digits that fit in
// a two's-complement signed integer of the given byte size:
// floor(log10(2^(8*size-1) - 1)).
func maxDecimalDigits(size int) int {
	if size <= 0 {
		return 0
	}
	// Saturate before the bit multiply: a fixed size can exceed 2^60 on a
	// 64-bit build, where 8*size-1 wraps negative and falsely rejects a valid
	// precision. The verdict is unchanged, since validateLogical already
	// rejects a precision above maxDecimalPrecision.
	size = saturateSchemaMagnitude(size)
	bits := magnitudeWidestMultiplier*size - 1 // sign bit excluded
	// log10(2^bits - 1) ~ bits * log10(2)
	return int(math.Floor(float64(bits) * math.Log10(2)))
}

// logicalSer / logicalDeser look up the time-aware encoder / decoder
// for a logical type, or return nil if the logical has no specialized
// codec. Both encode and decode tables in one place so a new logical
// only needs to be wired in once.
var (
	logicalSers = map[string]serfn{
		"timestamp-millis":       serTimestampMillis,
		"timestamp-micros":       serTimestampMicros,
		"timestamp-nanos":        serTimestampNanos,
		"local-timestamp-millis": serLocalTimestampMillis,
		"local-timestamp-micros": serLocalTimestampMicros,
		"local-timestamp-nanos":  serLocalTimestampNanos,
		"date":                   serDate,
		"time-millis":            serTimeMillis,
		"time-micros":            serTimeMicros,
		"uuid":                   serUUID,
	}
	// Decode collapses local-timestamp-* with timestamp-* because both
	// resolve to the same UTC time.Time (the wire long is interpreted
	// identically; see logical.go for the encode-side rationale).
	logicalDesers = map[string]deserfn{
		"timestamp-millis":       deserTimestampMillis,
		"local-timestamp-millis": deserTimestampMillis,
		"timestamp-micros":       deserTimestampMicros,
		"local-timestamp-micros": deserTimestampMicros,
		"timestamp-nanos":        deserTimestampNanos,
		"local-timestamp-nanos":  deserTimestampNanos,
		"date":                   deserDate,
		"time-millis":            deserTimeMillis,
		"time-micros":            deserTimeMicros,
		"uuid":                   deserUUID,
	}
)

// unmarshalDefault parses a field's raw JSON default. Numeric literals stay
// json.Number rather than rounding through float64, which is what the shared
// decoder returns for every number anyway: long defaults above 2^53 would
// otherwise silently lose precision (9007199254740993 becomes ...92).
func unmarshalDefault(raw json.RawMessage) any {
	// Cannot fail: raw is preserved from the initial parse and is valid JSON.
	// Lenient rather than strict for the same reason: whatever the parse
	// accepted into these bytes is what comes back out.
	dv, _, _ := decodeSchemaAny(string(raw))
	return dv
}

// unmarshalAnyPreservePrecision parses raw JSON into the same shape as
// encoding/json's any decode, except integer-valued numbers become int64
// rather than float64, and integers past int64 stay json.Number. The
// metadata paths use it so a JSON int above 2^53 is not silently
// rounded.
func unmarshalAnyPreservePrecision(raw string) (any, error) {
	v, err := decodeSchemaAnyStrict(raw)
	if err != nil {
		return nil, err
	}
	return normalizeJSONNumbersInPlace(v), nil
}

// normalizeJSONNumbersInPlace is normalizeJSONValue for a tree that nothing
// else references, such as one we just decoded: it replaces each json.Number
// inside v's maps and slices rather than copying them.
func normalizeJSONNumbersInPlace(v any) any {
	switch t := v.(type) {
	case map[string]any:
		for k, e := range t {
			t[k] = normalizeJSONNumbersInPlace(e)
		}
	case []any:
		for i, e := range t {
			t[i] = normalizeJSONNumbersInPlace(e)
		}
	case json.Number:
		return normalizeJSONNumber(t)
	}
	return v
}

// mapTree returns a copy of a decoded JSON tree with leaf applied to every
// non-container value; every map and slice in the result is fresh.
func mapTree(node any, leaf func(any) any) any {
	switch v := node.(type) {
	case map[string]any:
		m := make(map[string]any, len(v))
		for k, val := range v {
			m[k] = mapTree(val, leaf)
		}
		return m
	case []any:
		s := make([]any, len(v))
		for i, e := range v {
			s[i] = mapTree(e, leaf)
		}
		return s
	}
	return leaf(node)
}

// normalizeJSONValue copies v with every json.Number resolved by
// normalizeJSONNumber.
func normalizeJSONValue(v any) any {
	return mapTree(v, func(leaf any) any {
		if n, ok := leaf.(json.Number); ok {
			return normalizeJSONNumber(n)
		}
		return leaf
	})
}

func deepCopyTree(node any) any {
	return mapTree(node, func(leaf any) any { return leaf })
}

// normalizeJSONNumber resolves a json.Number to the idiomatic Go type by
// value, not by literal syntax: an exact integer fitting int64 becomes
// int64 whatever its spelling, an integer past int64 stays json.Number, and
// anything else becomes float64, with +/-Inf past float64's range. Going by
// value keeps the metadata value equal to the wire value at the int64
// boundary.
func normalizeJSONNumber(n json.Number) any {
	s := string(n)
	// Integer-syntax fast path: no decimal point, no exponent, so strconv
	// alone is enough, no need to spin up a big.Rat.
	if !strings.ContainsAny(s, ".eE") {
		if i, err := n.Int64(); err == nil {
			return i
		}
		// Overflows int64; preserve as json.Number for arbitrary precision.
		return n
	}
	// Fractional or exponent syntax: parse with arbitrary precision and check
	// whether the value is an exact integer, so "1.5e1" is int64(15) here as
	// on the wire.
	if int64ExponentErr(s) != nil {
		// Too large for int64, or a fraction.
	} else if r, ok, err := boundedRatFromString(s); err == nil && ok && r.IsInt() {
		// Negative zero in float syntax ("-0.0", "-0e5") is the one exact
		// integer whose IEEE sign the int64 collapse would erase (a big.Rat
		// has no signed zero). The wire encoder parses it via ParseFloat and
		// preserves the sign, and Java's Jackson produces a DoubleNode(-0.0);
		// keep the sign by falling through to parseFloatAcceptOverflow below
		// (giving -0.0) so the metadata Default matches the wire and re-parses
		// sign-stable. Integer syntax ("-0") stays integer 0 (no sign) above.
		negZero := r.Sign() == 0 && s != "" && s[0] == '-'
		if !negZero {
			if bi := r.Num(); bi.IsInt64() {
				return bi.Int64()
			}
		}
		// Exact integer beyond int64: return float64 when the magnitude
		// fits float64's exponent, +/-Inf when it does not. Both match what an
		// encode against a float/double schema puts on the wire.
	}
	if f, err := parseFloatAcceptOverflow(s, 64); err == nil {
		return f
	}
	return n
}

// numericDefault extracts a typed integer default, the shared body of
// defaultAsInt32 and defaultAsInt64. An integer default is the json.Number
// the schema wrote. We accept whole numbers written in fractional or exponent
// form ("1.0", "4e1"), which Java and fastavro reject, matching what the
// runtime encoders already accept.
func numericDefault[T int32 | int64](val any, parse func(string) (T, error)) (T, error) {
	if v, ok := val.(json.Number); ok {
		return parse(string(v))
	}
	var z T
	return z, fmt.Errorf("expected number, got %T", val)
}

func defaultAsInt32(val any) (int32, error) {
	return numericDefault(val, parseInt32Lenient)
}

func defaultAsInt64(val any) (int64, error) {
	return numericDefault(val, parseInt64Lenient)
}

// floatMantissaLimit returns the largest integer magnitude exactly
// representable in float32 (bitSize=32) or float64 (bitSize=64): the
// mantissa bound used for the float-to-int whole-number precision-loss
// checks at [floatFitsInt32From] and [floatFitsInt64From]. The reverse
// direction, int to float, is lossy by destination per Java/fastavro
// parity; see [appendAvroFloat32] / [appendAvroFloat64].
func floatMantissaLimit(bitSize int) int64 {
	if bitSize == 32 {
		return 1 << 24
	}
	return 1 << 53
}

// intFitsFloat reports whether an int64 value of magnitude n can be
// represented exactly in the target float (float32 or float64). Used
// by decode-time arms that write a long-wire value into a Go float
// target: you explicitly chose a smaller-precision Go type, so we
// report the precision loss rather than round. Encode-time
// arms use the lossy-destination policy and silently round; see
// [appendAvroFloat32] / [appendAvroFloat64].
func intFitsFloat(n int64, bitSize int) (float64, error) {
	lim := floatMantissaLimit(bitSize)
	if n < -lim || n > lim {
		return 0, fmt.Errorf("integer %d overflows float%d exact precision", n, bitSize)
	}
	return float64(n), nil
}

// parseFloatAcceptOverflow is strconv.ParseFloat with ErrRange on +/-Inf
// counting as success, since Java and fastavro return the Inf and the wire
// permits it. Every ParseFloat on user input routes through it, so the
// length cap covers them all: a legitimate float64 literal fits well under
// 350 chars, and ParseFloat is linear in the input. bitSize is 32 only for
// the JSON decode of a "float" schema, avoiding a double rounding.
func parseFloatAcceptOverflow(s string, bitSize int) (float64, error) {
	if len(s) > maxParseFloatLen {
		return 0, fmt.Errorf("float literal exceeds %d byte length cap", maxParseFloatLen)
	}
	f, err := strconv.ParseFloat(s, bitSize)
	if err == nil {
		return f, nil
	}
	if errors.Is(err, strconv.ErrRange) && math.IsInf(f, 0) {
		return f, nil
	}
	return 0, err
}

// maxParseFloatLen caps what parseFloatAcceptOverflow forwards to
// [strconv.ParseFloat]; see there for why. The longest legitimate float64
// literal fits in ~320 chars, so this leaves comfortable headroom.
const maxParseFloatLen = 1024

// defaultAsFloat extracts a numeric default for a float or double field, of
// bitSize 32 or 64. It accepts a json.Number, and the float64 that
// resolveDefault makes of a string default. It refuses a string, since the
// spec requires a JSON number; resolveDefault applies Java's text-to-double
// carveout for outer float/double fields. Integers past the mantissa
// IEEE-round, as in Java and fastavro.
func defaultAsFloat(val any, bitSize int) (float64, error) {
	switch v := val.(type) {
	case json.Number:
		return parseJSONNumberAsFloat(v.String(), bitSize)
	case float64:
		return v, nil
	}
	return 0, fmt.Errorf("expected number, got %T", val)
}

// validateAvroByteString reports an error when s contains a code point
// > 0xFF: the Avro JSON-bytes / JSON-fixed default form maps each
// codepoint to one byte, so values outside that range are not
// representable. fieldType is "bytes" or "fixed" for the message.
func validateAvroByteString(s, fieldType string) error {
	for _, r := range s {
		if r > 255 {
			return fmt.Errorf("%s default contains code point U+%04X, max allowed is U+00FF", fieldType, r)
		}
	}
	return nil
}

// defaultObjectShape asserts val is a non-null JSON object for an Avro record
// or map default, returning the canonical "expected object for <kind> default"
// error. Shared by the parse-time validator (resolveDefault) and the wire
// encoder (encodeDefaultDepth, resolve.go), two cross-path sites for one shape
// rule, so the error you see cannot drift between them. Only the shape
// assertion is shared; each caller keeps its own post-assertion work
// (resolveDefault resolves the fields, encodeDefaultDepth emits wire bytes).
func defaultObjectShape(val any, kind string) (map[string]any, error) {
	if val == nil {
		return nil, fmt.Errorf("expected object for %s default, got null", kind)
	}
	m, ok := val.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("expected object for %s default, got %T", kind, val)
	}
	return m, nil
}

// defaultArrayShape is defaultObjectShape's array counterpart.
func defaultArrayShape(val any) ([]any, error) {
	if val == nil {
		return nil, fmt.Errorf("expected array for array default, got null")
	}
	arr, ok := val.([]any)
	if !ok {
		return nil, fmt.Errorf("expected array for array default, got %T", val)
	}
	return arr, nil
}

// unionDefault is the value of a default where its schema has a union, with the
// index of the branch that takes it. A null is nil instead, which only a null
// branch takes.
type unionDefault struct {
	branch int
	val    any
}

// pickedBranch returns the branch that resolveDefault chose for val, the value
// of a default where its schema has union, and the value in that branch.
func pickedBranch(val any, union *schemaNode) (int, any, error) {
	if u, ok := val.(unionDefault); ok {
		return u.branch, u.val, nil
	}
	if i := slices.IndexFunc(union.branches, func(b *schemaNode) bool { return b.kind == "null" }); i >= 0 && val == nil {
		return i, nil, nil
	}
	return 0, nil, fmt.Errorf("union default does not match any branch: %T(%s)", val, truncValueForError(val))
}

// resolveDefault checks a parsed JSON default against node, and returns the
// copy that every reader of a default takes: a []byte for a bytes or fixed, a
// float64 for a string that a float or double takes, and a unionDefault for a
// union.
//
// Per Avro 1.12 a default may match any branch of a union, not only the first
// (AVRO-3649), and the first that accepts it wins. We choose here and nowhere
// else, so the wire, the JSON, and Root all have the same branch.
func (r *defaultResolver) resolveDefault(val any, node *schemaNode) (any, error) {
	val, err := r.resolve(val, node, false)
	if r.steps > r.limit {
		return nil, errDefaultSteps // whatever a union made of it
	}
	return val, err
}

// defaultResolver resolves the defaults of one parse. unions counts the unions
// around the walk. Inside two, each branch of the outer one walks the same
// values again, so done keeps what an array or object there gave for a schema.
//
// steps counts each schema that a value is tried against, and each field of a
// record that is. Each item of an array meets every branch of a union, or every
// field of a record, so a MiB of schema can need billions.
type defaultResolver struct {
	unions int
	done   map[defaultSite]resolvedDefault
	steps  int
	limit  int // the most steps; see maxDefaultWork
}

type defaultSite struct {
	val  uintptr // of an array or object
	len  int
	node *schemaNode
}

type resolvedDefault struct {
	val any
	err error
}

// errDefaultBranch is the error of a branch that does not take the default,
// which nothing reports.
var errDefaultBranch = errors.New("default does not match the branch")

func (r *defaultResolver) errorf(format string, args ...any) error {
	if r.unions > 0 {
		return errDefaultBranch
	}
	return fmt.Errorf(format, args...)
}

// resolve resolves val at node. inUnion reports whether node is a branch of a
// union, where a string is never a number.
func (r *defaultResolver) resolve(val any, node *schemaNode, inUnion bool) (any, error) {
	if r.steps++; r.steps > r.limit {
		return nil, errDefaultSteps
	}
	switch node.kind {
	case "null":
		if val != nil {
			return nil, r.errorf("expected null, got %T", val)
		}
	case "boolean":
		if _, ok := val.(bool); !ok {
			return nil, r.errorf("expected boolean, got %T", val)
		}
	case "int":
		if _, err := defaultAsInt32(val); err != nil {
			return nil, r.errorf("int default: %w", err)
		}
	case "long":
		if _, err := defaultAsInt64(val); err != nil {
			return nil, r.errorf("long default: %w", err)
		}
	case "float", "double":
		// Schemas that old Java versions wrote can have a string here, as
		// Java's parseField takes one. As in Java, a string that is a direct
		// branch of a union is not a number.
		if s, ok := val.(string); ok && !inUnion {
			if f, err := parseFloatAcceptOverflow(s, 64); err == nil {
				return f, nil
			}
		}
		if _, err := defaultAsFloat(val, 64); err != nil {
			return nil, r.errorf("%s default: %w", node.kind, err)
		}
	case "string":
		if _, ok := val.(string); !ok {
			return nil, r.errorf("expected string, got %T", val)
		}
	case "bytes", "fixed":
		s, ok := val.(string)
		if !ok {
			return nil, r.errorf("expected string for %s default, got %T", node.kind, val)
		}
		if err := validateAvroByteString(s, node.kind); err != nil {
			return nil, err
		}
		b, err := avroJSONBytesToBytes(s)
		if err != nil {
			return nil, err
		}
		if node.kind == "fixed" && len(b) != node.size {
			return nil, r.errorf("fixed default length %d does not match size %d", len(b), node.size)
		}
		return b, nil
	case "enum":
		sym, ok := val.(string)
		if !ok {
			return nil, r.errorf("expected string for enum default, got %T", val)
		}
		// A non-nil enum node always carries its final symbols, so an empty
		// enum rejects every default. Java and fastavro both accept a
		// non-member field default; we fail at parse because it can never
		// encode, and so a union-default selection can skip to a later
		// branch.
		if _, ok := node.symbolIndex(sym); !ok {
			return nil, r.errorf("enum default %q is not a member of symbols", truncForError(sym))
		}
	case "union":
		return r.union(val, node)
	case "record", "array", "map":
		// Most branches of a wide union end here, so they build no error.
		_, array := val.([]any)
		_, object := val.(map[string]any)
		if r.unions > 0 && (node.kind == "array" && !array || node.kind != "array" && !object) {
			return nil, errDefaultBranch
		}
		var at defaultSite
		if v := reflect.ValueOf(val); r.unions > 1 && (v.Kind() == reflect.Map || v.Kind() == reflect.Slice) {
			at = defaultSite{v.Pointer(), v.Len(), node}
			if d, ok := r.done[at]; ok {
				return d.val, d.err
			}
		}
		out, err := r.container(val, node)
		if at.node != nil {
			if r.done == nil {
				r.done = make(map[defaultSite]resolvedDefault)
			}
			r.done[at] = resolvedDefault{out, err}
		}
		return out, err
	}
	return val, nil
}

func (r *defaultResolver) union(val any, node *schemaNode) (any, error) {
	r.unions++
	defer func() { r.unions-- }()
	for i, b := range node.branches {
		switch v, err := r.resolve(val, b, true); {
		case err != nil:
		case v == nil:
			return nil, nil
		default:
			return unionDefault{i, v}, nil
		}
	}
	if r.unions > 1 {
		return nil, errDefaultBranch
	}
	return nil, fmt.Errorf("default does not match any union branch: %T(%s)", val, truncValueForError(val))
}

func (r *defaultResolver) container(val any, node *schemaNode) (any, error) {
	if node.kind == "array" {
		arr, err := defaultArrayShape(val)
		if err != nil {
			return nil, err
		}
		out := make([]any, len(arr))
		for i, item := range arr {
			if out[i], err = r.resolve(item, node.items, false); err != nil {
				return nil, r.errorf("array element %d: %w", i, err)
			}
		}
		return out, nil
	}
	// A null is not an object: ["R","null"] with a null default is the null
	// branch, not an R of its fields' defaults.
	m, err := defaultObjectShape(val, node.kind)
	if err != nil {
		return nil, err
	}
	if node.kind == "map" {
		// We report the bad key that sorts first, so the error is the
		// same on every run without sorting a map that has no bad key.
		var badKey string
		var badErr error
		out := make(map[string]any, len(m))
		for k, v := range m {
			if out[k], err = r.resolve(v, node.values, false); err != nil && (badErr == nil || k < badKey) {
				badKey, badErr = k, err
			}
		}
		if badErr != nil {
			return nil, r.errorf("map key %q: %w", truncForError(badKey), badErr)
		}
		return out, nil
	}
	r.steps += len(node.fields)
	for _, f := range node.fields {
		if _, exists := m[f.name]; !exists && !f.hasDefault {
			return nil, r.errorf("record default missing field %q with no default", truncForError(f.name))
		}
	}
	out := maps.Clone(m)
	for _, f := range node.fields {
		if fv, exists := m[f.name]; exists {
			if out[f.name], err = r.resolve(fv, f.node, false); err != nil {
				return nil, r.errorf("field %q: %w", truncForError(f.name), err)
			}
		}
	}
	return out, nil
}
