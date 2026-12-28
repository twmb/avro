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

	node *schemaNode // full metadata tree (aliases, defaults, etc.) for schema introspection and evolution
	full string      // original schema JSON, returned by String()

	// textDefines has the names that full defines where full names a type it
	// does not define, and is nil otherwise. A SchemaCache keeps such text
	// where the text it rebuilds fails to parse or binds a reference to
	// another type. ocf refuses to write a header with such text, since no
	// reader could parse it, and the canonical form defines only these names.
	textDefines map[nameKey]bool

	// parsed reports that Parse made this schema, so full alone describes what
	// it decodes. ocf asks before it trusts a schema for a header by its text.
	parsed bool

	// soe is the single-object encoding header: the 2-byte magic and the
	// little-endian CRC-64-AVRO fingerprint of the canonical form. We hash on
	// first use, since hashing was up to a third of Parse. Read it only through
	// soeHeader; a bare read races with a concurrent first use.
	soeHashed atomic.Bool
	soeOnce   sync.Once
	soe       [10]byte

	// resolveWriter is the writer schema, set by Resolve when the writer and
	// reader differ. DecodeSingleObject uses it to accept a message with the
	// writer's fingerprint. nil means not resolved.
	resolveWriter *Schema

	// resolveReader is the reader schema, set by Resolve with resolveWriter.
	// This schema encodes what resolveReader encodes and decodes what
	// resolveWriter encodes. Resolve replaces a resolved argument with its
	// resolveReader, and DecodeSingleObject decodes a message with the
	// reader's fingerprint through it.
	resolveReader *Schema

	// resolveJSON returns the node that DecodeJSON decodes the writer's JSON
	// with on a schema from Resolve. It is nil on any other schema.
	resolveJSON func() *schemaNode

	// custom has the custom-type wiring of this schema's nodes. The wiring is
	// not on the nodes, since a SchemaCache shares them with schemas that can
	// have other custom types.
	custom map[*schemaNode]*customWiring

	// zeroByteSkip skips a value of the schema, and is nil unless the schema
	// has an array of zero-byte items. AppendEncode runs it over what it
	// wrote, to count those items as Decode counts them.
	zeroByteSkip skipfn
}

// customWiring is what the CustomTypes that match a node do there.
type customWiring struct {
	// encode runs your CustomType.Encode chain before the built-in serializer.
	// It is nil without an Encode.
	encode func(reflect.Value) (reflect.Value, error)
	// decoders is the CustomType.Decode chain, which we run on what the
	// built-in decoder returns.
	decoders []func(any, *SchemaNode) (any, error)
	// sn is the SchemaNode we pass to the callbacks. It is never nil.
	sn *SchemaNode
	// suppressLogical is hasMatchingCustomType's answer. If true, the JSON
	// decode gives the custom decoder the raw value, as the binary decode does.
	// It is false for a wildcard CustomType, with no LogicalType and no
	// AvroType, which gets the value of the logical type.
	suppressLogical bool
	// goTypes is the GoType of each matching CustomType with a Decode. A union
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
	time        *timeLogical  // logical's row in timeLogicals, or nil
	set         setter        // the decimal, uuid, or duration that logical is, or nil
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
	decodeJSON  jsonDecodeFn // what DecodeJSON decodes the node with, or nil where its kind says
	serRecord   *serRecord
	deserRecord *deserRecord

	props    map[string]any // extra schema properties (for CustomType callbacks)
	fieldIdx map[string]int // record field name or alias to index; built at parse time

	// zeroByteItems is set on an array whose items encode to no bytes. Then
	// EncodeJSON, as Encode does, refuses a huge slice of zero-size Go values.
	zeroByteItems bool

	// minBytes is the least number of bytes a value of this node encodes to. A
	// decoder bounds the count of a block of an array or a map by that of its
	// items or values. hasMinBytes is set once minBytes is, and setMinBytes
	// only reads both on a node of an earlier parse, which a SchemaCache
	// shares. noMinBytes marks a node with no finite value, whose minBytes is
	// 1.
	minBytes    int
	hasMinBytes bool
	noMinBytes  bool

	// resolved is set on a branch of a writer's union in a node of
	// Schema.resolveJSON.
	resolved *resolvedBranch

	// tags is a union's name-to-branch lookup and symbolIdx is an enum's
	// symbol-to-ordinal lookup. Both are here rather than on the serializer,
	// since the JSON codec has only the node and would otherwise scan the
	// branches or symbols per value.
	tags      *unionTags     // union: see unionTags
	symbolIdx map[string]int // enum: symbol to ordinal; nil below enumIndexMin

	// rootLogical is the logical type a CustomType callback's SchemaNode
	// reports, the one [Schema.Root] reports here, as written; logical is
	// what we encode, decode, and match CustomTypes with.
	rootLogical string

	// full keeps the fullname once fullname builds it. A node with a nil full
	// keeps none.
	full *atomic.Pointer[string]

	// copyOf is set on a reference's own copy of a named type's node, which
	// siteNodeWith makes: it is the type's node. See def.
	copyOf *schemaNode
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

// jsonDecodeFn is deserfn for JSON. A node without one decodes by its kind.
type jsonDecodeFn func(*jsonDecoder, reflect.Value, *schemaNode) error

type fieldNode struct {
	name string
	// aliases are other names of the field, which DecodeJSON and Resolve find
	// in the record's fieldIdx. Encode ignores them, as in the spec.
	aliases    []string
	node       *schemaNode
	defaultVal any
	hasDefault bool
	// dropped is set in a node of Schema.resolveJSON on a writer's field that
	// the reader lacks. We check its JSON and keep no value.
	dropped bool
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

// internalReparseNames accepts every name, for our own parses of schema text we
// produced. Your validator already accepted the names.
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
	s, err := parse(schema, newBuilder(opts))
	if err != nil {
		return nil, err
	}
	s.parsed = true
	return s, nil
}

func newBuilder(opts []SchemaOpt) *builder {
	b := &builder{
		named:       new(nameTable[*namedType]),
		sites:       make(map[*schemaNode][]*schemaNode),
		custom:      make(map[*schemaNode]*customWiring),
		customMatch: make(map[*schemaNode]customMatchAt),
		overlayDone: make(map[*schemaNode]bool),
		skippers:    new(recordSkippers),
		unionNames:  new(unionNames),
	}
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
			b.customTypes = append(b.customTypes, o)
		}
	}
	return b
}

func parse(schema string, b *builder) (*Schema, error) {
	// The bracket nesting can run deeper than the build's maxDepth, which
	// counts records, arrays, and maps.
	if err := checkSchemaNestingDepth(schema); err != nil {
		return nil, err
	}
	var err error
	if b.tree, err = parseSchemaTree(schema); err != nil {
		return nil, err
	}
	root, err := b.build("", b.tree)
	if err != nil {
		return nil, boundErrorLen(err)
	}
	if err := b.finalize(root.node); err != nil {
		return nil, boundErrorLen(err)
	}
	// Encoders and decoders on any goroutine read only ids after this. Only
	// `number`, at parse, uses `seen` and `spaces`, so we drop them.
	b.unionNames.seen, b.unionNames.spaces = nil, nil
	s := &Schema{
		ser:    root.ser,
		deser:  root.deser,
		node:   root.node,
		full:   schema,
		custom: b.custom,
	}
	// An array of zero-byte items is one this parse built, or one in a type of
	// an earlier parse that a SchemaCache shares, so we walk only where there
	// can be one.
	if (b.zeroByteArrays || b.cached != nil) && hasZeroByteArray(root.node, make(map[any]bool)) {
		b.skippers.walk = true
		s.zeroByteSkip = buildSkip(root.node, &recordSkippers{walk: true})
	}
	return s, nil
}

// def returns the node of n's type: the node that n is a reference's copy of,
// or n. A walk that remembers where it has been remembers def, since a schema
// can have a copy of a type for each reference to it. With a type of 1,000
// fields and 1,000 references to it, a walk that remembers each copy instead
// goes through 1,000,000 fields.
func (n *schemaNode) def() *schemaNode {
	if n.copyOf != nil {
		return n.copyOf
	}
	return n
}

// children yields the nodes directly inside n.
func (n *schemaNode) children(yield func(*schemaNode) bool) {
	for i := range n.fields {
		if !yield(n.fields[i].node) {
			return
		}
	}
	if n.items != nil && !yield(n.items) || n.values != nil && !yield(n.values) {
		return
	}
	for _, b := range n.branches {
		if !yield(b) {
			return
		}
	}
}

// hasZeroByteArray reports whether n reaches an array whose items encode to no
// bytes. seen ends the walk of a recursive schema. We key a record by its
// fields, which every copy that a custom type makes of the record shares.
func hasZeroByteArray(n *schemaNode, seen map[any]bool) bool {
	var key any = n
	if n.kind == "record" {
		if len(n.fields) == 0 {
			return false
		}
		key = &n.fields[0]
	}
	if seen[key] {
		return false
	}
	seen[key] = true
	if n.zeroByteItems {
		return true
	}
	for c := range n.children {
		if hasZeroByteArray(c, seen) {
			return true
		}
	}
	return false
}

// maxSchemaJSONDepth bounds the bracket nesting of a schema's text. A level of
// maxDepth takes at most four brackets: a union, a record in it, the record's
// fields, and a field. Below the deepest record, a field's union, an enum in
// it, and the enum's symbols take three more, so only a property or a default
// can nest past this where the builder accepts every type.
const maxSchemaJSONDepth = 4*maxDepth + 3

func checkSchemaNestingDepth(schema string) error {
	if nestsDeeper(schema, maxSchemaJSONDepth) {
		return fmt.Errorf("avro: schema JSON nests deeper than the supported limit (%d brackets)", maxSchemaJSONDepth)
	}
	return nil
}

// nestsDeeper reports whether the brackets of schema, outside its JSON strings,
// nest deeper than limit.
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

// Canonical returns the Parsing Canonical Form of the schema, stripping
// doc, aliases, defaults, and other non-essential attributes. The result
// is deterministic and matches Java's reference output byte-for-byte,
// so [Schema.Fingerprint] values are interoperable across implementations.
func (s *Schema) Canonical() []byte {
	return s.canonicalBytes()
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
	// We reset before and not after, so that nothing you hashed earlier reaches
	// the answer, and so that you can read the CRC-64-AVRO value off h with
	// Sum64.
	h.Reset()
	for p := range s.canonChunks() {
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
	object    *aobject
	union     []aschema
}

// isNullBranch reports whether s is the "null" type, bare or wrapped. Props and
// a logicalType on a wrapped null do not make it another branch, as for every
// other reader.
func (s *aschema) isNullBranch() bool { return s.typ() == "null" }

// typ returns the name of s's type, or "" for a union.
func (s *aschema) typ() string {
	if s.object != nil {
		return s.object.Type
	}
	return s.primitive
}

// aschema, aobject, and afield are the parse tree. parseSchemaTree
// (schema_parse.go) builds them from one generic decode.

type afield struct {
	Name    string
	Type    *aschema
	Aliases []string
	Order   string

	// The logicalType, precision, and scale of a field that has them beside
	// `type` rather than in the type. Confluent's code generator,
	// kafka-connect-avro-converter, and most Debezium sources write this form.
	// We move them into the type.
	Logical   string
	Scale     *int
	Precision *int

	// m is the field as written. flat marks a field in the flat format, whose
	// Type has the keys of m that define it.
	m    map[string]any
	flat bool
}

// takesLift reports whether a field-level logicalType applies to a type named
// typ, which object says is written as an object. A reference takes nothing,
// and a bare one to a type named after a complex kind would read as that kind
// once wrapped.
func takesLift(typ string, object bool) bool {
	_, prim := serPrimitive[typ]
	return prim || object && isComplexKind(typ)
}

// liftAt returns the schema that a field-level logicalType is for, where s is
// the field's type: s, or the first branch of the union s that is not null, and
// the index of the branch, or -1.
func (s *aschema) liftAt() (at *aschema, branch int) {
	if len(s.union) == 0 {
		return s, -1
	}
	if branch = slices.IndexFunc(s.union, func(b aschema) bool { return !b.isNullBranch() }); branch >= 0 {
		at = &s.union[branch]
	}
	return at, branch
}

// isLiftKey reports whether k, a key of a field, applies to the field's type.
func isLiftKey(k string, _ any) bool {
	return k == "logicalType" || k == "precision" || k == "scale"
}

// liftTarget returns the aschema that receives the field's logicalType, or nil
// when the field carries none or nothing can receive it.
func (f *afield) liftTarget() *aschema {
	if f.Logical == "" || f.Type == nil {
		return nil
	}
	if t, _ := f.Type.liftAt(); t != nil && takesLift(t.typ(), t.object != nil) {
		return t
	}
	return nil
}

// liftFieldLogicalIntoType moves a logicalType on a field into the field's
// type, and returns the type object it moved to, or nil. The form
//
//	{"name":"ts","type":"long","logicalType":"timestamp-millis"}
//
// is a common error (AVRO-2015, AVRO-3014), which other libraries ignore. The
// wire encoding is the same. A logicalType in the type wins, and the field then
// only completes a decimal's missing precision and scale.
func (f *afield) liftFieldLogicalIntoType() *aobject {
	t := f.liftTarget()
	if t == nil {
		return nil
	}
	if t.object == nil {
		*t = aschema{object: &aobject{Type: t.primitive}}
	}
	o := t.object
	o.lifted = true
	o.Logical = cmp.Or(o.Logical, f.Logical)
	if o.Logical == "decimal" {
		o.Scale, o.Precision = cmp.Or(o.Scale, f.Scale), cmp.Or(o.Precision, f.Precision)
	}
	return o
}

// maxParseErrorLen bounds the length of a schema-parse error, which grows with
// each nesting level. truncForError caps the values in it.
const maxParseErrorLen = 1024

// boundErrorLen returns err if its message fits maxParseErrorLen, and otherwise
// an error that wraps err, with the middle of the message cut: the innermost
// cause is at the end.
func boundErrorLen(err error) error {
	msg := err.Error()
	if len(msg) <= maxParseErrorLen {
		return err
	}
	half := maxParseErrorLen / 2
	return &boundedError{msg[:half] + " ...[truncated]... " + msg[len(msg)-half:], err}
}

// boundJSONErrorEcho truncates the input that json and strconv errors echo. It
// must run before fmt.Errorf wraps err, which formats the message.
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
	Name string
	Type string

	key nameKey // a named definition's name; bindDefinitionName sets it

	Fields  []afield // record
	Symbols []string // enum
	Items   *aschema // array
	Values  *aschema // map
	Size    *laxInt  // fixed

	Namespace *string
	Aliases   []string
	doc       string

	Logical   string
	Scale     *int // decimal logical type
	Precision *int // decimal logical type
	lifted    bool // the field's logicalType, precision, or scale applies here

	// scaleErr and precisionErr hold the shape error of a malformed scale or
	// precision that the object's own logical type did not consume. A
	// field-level decimal lifted onto the object reads them.
	scaleErr, precisionErr error

	m     map[string]any // the object as written
	extra map[string]any // the entries of m that belong in [SchemaNode.Props]

	// present records which structural and naming keys had a body of the
	// key's shape, which the fields above have; see presenceSet.
	present presenceSet

	// rootLogical is the logical type [Schema.Root] reports for this object,
	// read before validateLogical clears or a CustomType restores Logical.
	rootLogical string
}

// laxInt is an int that a JSON string can hold too, as the [INTEGERS] rule of
// the spec's canonical form has "size".
type laxInt int

// maxLaxIntDataLen caps the JSON of a laxInt, since strconv.Atoi and
// json.Unmarshal echo their input in errors. An int64 is at most 20 bytes, and
// quotes add 2.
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

// A type can be referenced before it is defined. We record what needs patching,
// and finalize patches it once all types are built.

// fwdRef is a reference to a type that the schema defines later. finalize
// binds the reference: it fills in what ser, deser, node, and meta point to.
type fwdRef struct {
	name     string
	parentNS string         // the enclosing scope
	props    map[string]any // a wrapped reference's extra keys, which only its custom types get
	elemOf   string         // "array" or "map" where this is an element's type, for the error

	ser   *serfn
	deser *deserfn
	node  **schemaNode
	meta  *fieldMeta
}

// unionFixup is a union whose tag tables finalize builds, once every branch
// has its node.
type unionFixup struct {
	tags  *unionTags
	deser *deserUnion
	refs  []*fwdRef
}

// fieldMeta carries Avro-level type info for a record field, used by the
// unsafe fast path to select specialized ser/deser routines.
type fieldMeta struct {
	avroType      string
	logical       string       // logical type (e.g. "timestamp-millis"), empty if none
	time          *timeLogical // see schemaNode
	serRecord     *serRecord
	deserRecord   *deserRecord
	inner         *fieldMeta // for a nullunion: the other branch's metadata
	nullSecond    bool       // true for ["T","null"] unions (null is index 1)
	hasCustomType bool       // true if a CustomType was applied; disables unsafe fast path
	// iface is a null union's iface-direct decoder, which a record field, an
	// array item, or a map value decodes into an any with. It is nil for
	// every other kind and for a null union whose value branch is not a plain
	// primitive. See deserNullUnionIface.
	iface deserIfaceFn
}

// container is an array or a map, whose parts that read its element's minimum
// finalize sets, once it has every node's.
type container struct {
	node  *schemaNode
	ser   *serItems
	deser *deserItems
}

// defaultFixup is a record field's parsed JSON default. finalize resolves and
// encodes it.
type defaultFixup struct {
	nd  *schemaNode // the record; its serRecord and deserRecord are the field tables
	idx int
	val any
}

// namedType is a compiled record, enum, or fixed, found by name.
type namedType struct {
	// We read ser and deser through node, since a custom-typed reference wraps
	// the encoder and leaves node.ser bare.
	node *schemaNode
	// hadCustomType is true when a CustomType of the parse that defined this
	// type matches in the type's subtree. A parse that references a cached type
	// must agree; see rejectCachedRefIfCustomTypeWouldMatch.
	hadCustomType bool
	// custom is the overlay of the parse that defined this type. A later parse
	// that references the type copies the wiring of the type's nodes from it,
	// for EncodeJSON and Resolve.
	custom map[*schemaNode]*customWiring
	// def is the type's definition, which a SchemaCache writes in place of a
	// later parse's reference. We take it from the schema's text with every
	// definition of an earlier parse written in.
	def *aobject
	// seq is the order in which a SchemaCache registered the name, from 1.
	// A parse of a string the cache parsed before compares it to
	// builder.hideFrom.
	seq int
}

// built is what a schema compiles to.
type built struct {
	ser   serfn
	deser deserfn
	meta  fieldMeta
	node  *schemaNode
}

// builder has the state of one parse.
type builder struct {
	tree  *aschema // the parse tree
	named *nameTable[*namedType]
	// sites has, for each named node, the copies that siteNodeWith made of it
	// for custom-typed references to it. Once a record's fields are built,
	// buildRecord copies the record into the copies made so far.
	sites map[*schemaNode][]*schemaNode

	// What finalize completes. The references are in the order that we report
	// one that names no type: the unions', then the fields', then the
	// elements'.
	unions        []*unionFixup
	fieldRefs     []*fwdRef
	elemRefs      []*fwdRef
	containers    []container // every array and map
	defaultFixups []defaultFixup

	// zeroByteArrays is set in finalize where this parse built an array whose
	// items encode to no bytes.
	zeroByteArrays bool

	checkName   func(string) error // nil means strict (default)
	customTypes []CustomType
	custom      map[*schemaNode]*customWiring
	// customMatch has customMatchInSubtree's answer for each node it is known
	// for.
	customMatch map[*schemaNode]customMatchAt
	// overlayDone has the inherited subtrees that overlayInheritedCustom
	// completed, so N references to one cached type overlay its nodes once.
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
	// unionNames numbers the names in the parse's union tag tables.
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

// customWrappedSer returns base, the encoder of a schema node, behind the
// Encode functions of w, the wiring of one use of the node, or base where w has
// none.
func customWrappedSer(w *customWiring, base serfn) serfn {
	if w == nil || w.encode == nil {
		return base
	}
	return func(dst []byte, v reflect.Value, depth int) ([]byte, error) {
		v, err := w.encode(v)
		if err != nil {
			return nil, err
		}
		// The wrapper is no nesting level, so we pass depth unchanged. A
		// custom type on a recursive node would otherwise reach errTooDeep at
		// half the levels that a decode allows.
		return base(dst, v, depth)
	}
}

// customWrappedDeser is customWrappedSer for w's Decode functions.
func customWrappedDeser(w *customWiring, base deserfn) deserfn {
	if w != nil && len(w.decoders) > 0 {
		return wrapDeserWithCustomDecoders(base, w.decoders, w.sn)
	}
	return base
}

// scopeKey returns the name that a named-type definition registers under. A
// dotted name has its own namespace and ignores the attribute, and ".x" is the
// fullname "x", as in Java. An undotted name takes the attribute where written,
// "" included, and otherwise the enclosing namespace. Every definition gets its
// name here, and every reference in refKeys, so the two cannot bind
// differently.
func scopeKey(name string, nsAttr *string, enclosing string) nameKey {
	if strings.Contains(name, ".") {
		return splitName(name)
	}
	if nsAttr != nil {
		return nameKey{*nsAttr, name}
	}
	return nameKey{enclosing, name}
}

// nameKey is a fullname split at its last dot: "a.b.C" is {"a.b", "C"}.
type nameKey struct{ ns, short string }

// splitName returns the nameKey of fullname.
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

// refKeys writes the names that the reference ref, written in namespace ns, can
// bind into dst, first choice first, and returns the filled prefix. A dotted
// reference names one fullname, and ".x" the fullname "x". A bare one names the
// type in ns first and then the null-namespace one, as in Java and fastavro.
func refKeys(dst *[2]nameKey, ref, ns string) []nameKey {
	// The empty name, as of an object with no "type", refers to nothing, even
	// where WithLaxNames lets a type have it. Neither does ".".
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

// nameTable maps fullnames to values, by namespace and then short name, so that
// a reference finds its type without building the fullname. We remember each
// namespace by the address and length of the string we were given, so we hash
// the text of a namespace once per string.
type nameTable[V any] struct {
	spaces map[string]*nameSpace[V]
	seen   map[nsAddr]*nameSpace[V]
	// fixed marks a SchemaCache's table, which must not grow with what a parse
	// looks up. A lookup there remembers a missing namespace as missing, so add
	// clears seen. In any other table, a lookup adds the namespace, empty.
	fixed bool
}

// nameSpace is the names that a nameTable has in one namespace. Its address
// identifies the namespace.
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
	// A shorter namespace hashes as fast as its nsAddr.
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

// resolveNamedRef returns the type that a reference in namespace parentNS
// binds, and its name. Backward and forward references both use it, so they
// bind alike.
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
// only the types the cache had before that first parse, so that a reference
// binds as it did there.
func (b *builder) inherited(k nameKey) *namedType {
	nt := b.cached.get(k)
	if nt != nil && b.hideFrom > 0 && nt.seq >= b.hideFrom {
		return nil
	}
	return nt
}

// buildRef returns what the named-type reference name, written in the
// namespace parentNS, is built from: an unknownPrimitiveError where no type
// with the name is defined yet.
func (b *builder) buildRef(name, parentNS string) (*built, error) {
	resolved, nt := b.resolveNamedRef(name, parentNS)
	if nt == nil {
		return nil, &unknownPrimitiveError{name}
	}
	if b.named.get(resolved) != nt { // inherited
		if err := b.rejectCachedRefIfCustomTypeWouldMatch(nt); err != nil {
			return nil, err
		}
		// We complete the overlay so that resolve-time custom re-application
		// sees the inherited nodes.
		if len(b.customTypes) > 0 {
			b.overlayInheritedCustom(nt.node, nt.custom, b.overlayDone)
		}
	}
	n := nt.node
	c := &built{ser: n.ser, deser: n.deser, node: n}
	if n.serRecord != nil {
		c.meta = fieldMeta{avroType: "record", serRecord: n.serRecord, deserRecord: n.deserRecord}
	}
	return c, nil
}

// bind binds r to the type it names.
func (b *builder) bind(r *fwdRef) error {
	_, nt := b.resolveNamedRef(r.name, r.parentNS)
	if nt == nil {
		if r.elemOf != "" {
			return fmt.Errorf("%s references unknown named type %q", r.elemOf, truncForError(r.name))
		}
		return fmt.Errorf("unknown type %q", truncForError(r.name))
	}
	n := nt.node
	w := b.refWiring(n, r.props)
	*r.ser, *r.deser = customWrappedSer(w, n.ser), customWrappedDeser(w, n.deser)
	*r.node = b.siteNodeWith(n, w)
	if n.serRecord != nil {
		r.meta.avroType = "record"
		r.meta.serRecord, r.meta.deserRecord = n.serRecord, n.deserRecord
	}
	// As applyCustomTypes does for an in-order reference, so that the unsafe
	// paths keep the wrap.
	r.meta.hasCustomType = w != nil
	return nil
}

func (b *builder) finalize(root *schemaNode) error {
	for _, u := range b.unions {
		for _, r := range u.refs {
			if err := b.bind(r); err != nil {
				return err
			}
		}
		// buildUnion looked for a duplicate among the other branches.
		if len(u.refs) > 0 {
			saw := make(map[int]bool, len(u.tags.branches))
			for _, n := range u.tags.branches {
				if err := u.tags.addBranchName(saw, n); err != nil {
					return err
				}
			}
		}
		fillUnionTagTables(u.tags, u.deser, u.tags.branches, b.custom)
	}
	for _, r := range slices.Concat(b.fieldRefs, b.elemRefs) {
		if err := b.bind(r); err != nil {
			return err
		}
	}
	roots := []*schemaNode{root}
	for _, c := range b.containers {
		roots = append(roots, c.node.items, c.node.values)
	}
	setMinBytes(roots)
	for _, c := range b.containers {
		if c.node.kind == "map" {
			c.deser.min = 1 + c.node.values.minBytes // the key's length has a byte
			continue
		}
		c.deser.min = c.node.items.minBytes
		zero := c.deser.min == 0
		c.ser.zeroByteItems, c.node.zeroByteItems = zero, zero
		b.zeroByteArrays = b.zeroByteArrays || zero
	}
	// Encoding a default fills an absent nested field from that field's own
	// default, so we resolve every default before we encode one.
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
		// Recorded, not returned: a schema with a default that cannot be
		// written must still parse, since a reader that drops the field never
		// writes it. The encoders report the error where the default would
		// reach the wire. A default that no bytes are for is one too; see
		// encodeDefaultCharged.
		srf.defaultErr = deferred
	}
	// We mark a named type of this parse where a CustomType matches a node in
	// it. A wildcard counts only with a callback. We ask after the build, since
	// a type can refer to itself. rejectCachedRefIfCustomTypeWouldMatch asks
	// the same question of a reference.
	if len(b.customTypes) > 0 {
		for _, nt := range b.named.all() {
			nt.hadCustomType = b.customMatchInSubtree(nt.node).n != nil
			nt.custom = b.custom
		}
	}
	return nil
}

var errNestedUnion = errors.New("unions cannot immediately contain other unions")

type unknownPrimitiveError struct{ p string }

func (e *unknownPrimitiveError) Error() string {
	return fmt.Sprintf("unknown primitive %q", truncForError(e.p))
}

func (b *builder) build(parentNS string, s *aschema) (*built, error) {
	// `[]` is a union with no branches, which Java, fastavro, and avro-rs
	// accept, so we test s.union for nil and not for its length.
	if s == nil || s.primitive == "" && s.object == nil && s.union == nil {
		return nil, errors.New("schema is not a primitive, complex, nor union")
	}
	if o := s.object; o != nil && (kindNests(o.Type) || o.Type == "error") {
		if b.depth >= maxDepth {
			return nil, fmt.Errorf("schema nests deeper than the supported limit (%d)", maxDepth)
		}
		b.depth++
		defer func() { b.depth-- }()
	}
	var (
		c   *built
		err error
	)
	switch {
	case s.primitive != "":
		c, err = b.buildPrimitive(parentNS, s.primitive)
	case s.union != nil:
		c, err = b.buildUnion(parentNS, s)
	default:
		c, err = b.buildComplex(parentNS, s)
	}
	if err != nil {
		return nil, err
	}
	// Every reference shares the named type's node, so the props of a wrapped
	// reference ({"type":"S","foo":1}) go only to its own custom types.
	props := refProps(s)
	if props != nil && (s.object.key != (nameKey{}) || !isNamedKind(c.node.kind)) {
		c.node.props, props = props, nil
	}
	// Custom types apply to a union's branches and not to the union.
	if len(b.customTypes) > 0 && c.node.kind != "union" {
		if err := b.applyCustomTypes(c, props); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// buildCustomSN builds the SchemaNode that we pass to CustomType callbacks.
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

// hasMatchingCustomType reports whether a CustomType with a LogicalType or an
// AvroType matches a node of this kind and logical type. Such a CustomType
// replaces the built-in decoder of the logical type, even without a Decode, and
// never the encoder.
func (b *builder) hasMatchingCustomType(kind, logical string) bool {
	return slices.ContainsFunc(b.customTypes, func(ct CustomType) bool {
		return (ct.LogicalType != "" || ct.AvroType != "") && ct.matches(kind, logical)
	})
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

func (b *builder) applyCustomTypes(c *built, props map[string]any) error {
	for _, ct := range b.customTypes {
		if ct.needsAvroType && ct.AvroType == "" {
			return fmt.Errorf("avro: custom type %q: unsupported Avro native type for NewCustomType (use CustomType struct for non-primitive backing types)", ct.LogicalType)
		}
	}

	// The shared node keeps the wiring of the type's own props, and a wrapped
	// reference's wiring goes only on its copy. A node from the cache keeps the
	// wiring of the parse that defined it, for the references inside the type.
	var w *customWiring
	if props != nil {
		w = b.refWiring(c.node, props)
	} else if w = b.buildCustomWiring(c.node); w != nil && !b.overlayDone[c.node] {
		b.custom[c.node] = w
	}
	node := c.node
	c.node = b.siteNodeWith(node, w)
	if w != nil {
		// We wrap c and not the node, so a named type's node in the cache
		// keeps its own ser and deser.
		c.ser, c.deser = customWrappedSer(w, node.ser), customWrappedDeser(w, node.deser)
		c.meta.hasCustomType = true
	}
	return nil
}

// props returns o.extra with its numbers as [SchemaNode.Props] has them.
func (o *aobject) props() map[string]any {
	if o.extra == nil {
		return nil
	}
	return normalizeJSONValue(o.extra).(map[string]any)
}

// refProps returns the extra keys of a wrapped reference such as
// {"type":"S","foo":1}, or nil.
func refProps(s *aschema) map[string]any {
	if s == nil || s.object == nil {
		return nil
	}
	return s.object.props()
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

// siteNodeWith returns the node that a reference to node uses, where w is the
// reference's custom wiring. Every reference to a named type shares the type's
// node, so w and its JSON decoder go on a copy. Any other node has one
// reference, and gets the JSON decoder itself.
func (b *builder) siteNodeWith(node *schemaNode, w *customWiring) *schemaNode {
	own := b.custom[node]
	if w == nil && own == nil {
		return node
	}
	var fn jsonDecodeFn
	switch {
	case w == nil: // node is from the cache, with the wiring of its own parse
	case len(w.decoders) > 0:
		fn = wrapDecodeJSONWithCustomDecoders(w.decoders, w.sn, w.suppressLogical)
	case w.suppressLogical && node.convertsLogical():
		// No Decode, but the binary path decodes the raw value here, so
		// DecodeJSON does too.
		fn = wrapDecodeJSONWithCustomDecoders(nil, w.sn, w.suppressLogical)
	case node.name == (nameKey{}) || w == own:
		return node
	}
	if node.name == (nameKey{}) {
		node.decodeJSON = fn
		return node
	}
	site := *node
	site.decodeJSON, site.copyOf = fn, node
	if w != nil {
		b.custom[&site] = w
	}
	// buildRecord fills the copy again once the record's fields are done.
	b.sites[node] = append(b.sites[node], &site)
	return &site
}

// buildCustomWiring returns the wiring of the CustomTypes that match node, or
// nil.
func (b *builder) buildCustomWiring(node *schemaNode) *customWiring {
	var encoders []CustomType
	var decoders []func(any, *SchemaNode) (any, error)
	var goTypes, encodeTypes []reflect.Type

	for _, ct := range b.customTypes {
		if !ct.matches(node.kind, node.logical) {
			continue
		}
		if ct.Encode != nil {
			encoders = append(encoders, ct)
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

	suppressLogical := b.hasMatchingCustomType(node.kind, node.logical)
	// The JSON decoder needs to know of the suppression only where it would
	// convert the raw value.
	jsonAppliesLogical := suppressLogical && node.convertsLogical()

	// A CustomType with no callbacks still has DecodeJSON give the raw value of
	// a logical type, as Decode does.
	if len(encoders) == 0 && len(decoders) == 0 && !jsonAppliesLogical {
		return nil
	}

	sn := buildCustomSN(node)
	wiring := &customWiring{sn: sn, decoders: decoders, suppressLogical: suppressLogical, goTypes: goTypes, encodeTypes: encodeTypes}

	if len(encoders) > 0 {
		wiring.encode = func(v reflect.Value) (reflect.Value, error) { return customEncode(v, encoders, node.kind, sn) }
	}

	return wiring
}

// customEncode converts v, for a node of kind, with the first of encoders that
// takes v and does not skip it. An encoder takes v where its GoType is v's
// type, or the type of a pointer or interface on the way to v. An encoder with
// no GoType takes the value behind them all. Where none does, we return that
// value.
func customEncode(v reflect.Value, encoders []CustomType, kind string, sn *SchemaNode) (reflect.Value, error) {
	// A nil that a union tries on this branch has no Go type to match, and the
	// built-in serializer reports it.
	if !v.IsValid() {
		return v, nil
	}
	for ptrs := 0; ; {
		last := !followsIndirect(v, &ptrs) || v.Kind() != reflect.Pointer && v.Kind() != reflect.Interface
		if !last && v.IsNil() {
			return v, nil
		}
		for _, ct := range encoders {
			if ct.GoType != v.Type() && (ct.GoType != nil || !last) {
				continue
			}
			result, err := ct.Encode(v.Interface(), sn)
			switch {
			case errors.Is(err, ErrSkipCustomType):
				continue
			case err != nil:
				return reflect.Value{}, err
			case result == nil:
				return reflect.Value{}, fmt.Errorf("avro: custom type encoder returned nil for %v", v.Type())
			}
			return nativeResult(result, kind), nil
		}
		if last {
			return v, nil
		}
		v = v.Elem()
	}
}

// nativeResult returns result, which an Encode returned for a node of kind, as
// its encoder takes it. A string or a byte slice for bytes or a fixed is the
// bytes, where the string that you encode a decimal from is its number, and a
// type such as net.IP encodes as its text.
func nativeResult(result any, kind string) reflect.Value {
	v := reflect.ValueOf(result)
	if kind == "bytes" || kind == "fixed" {
		switch s, err := indirect(v); {
		case err != nil:
		case s.Kind() == reflect.String && s.Type() != jsonNumberType:
			return reflect.ValueOf([]byte(s.String()))
		case s.Kind() == reflect.Slice && s.Type().Elem().Kind() == reflect.Uint8:
			return reflect.ValueOf(s.Bytes())
		}
	}
	return v
}

// overlayInheritedCustom copies the wiring of a cached type's nodes from def,
// the overlay of the parse that defined the type, into this parse's overlay,
// which Resolve and EncodeJSON read. We keep existing entries, so a second walk
// of a node changes nothing.
func (b *builder) overlayInheritedCustom(node *schemaNode, def map[*schemaNode]*customWiring, visited map[*schemaNode]bool) {
	if visited[node] {
		return
	}
	visited[node] = true
	if b.custom[node] == nil {
		if w := def[node]; w != nil {
			b.custom[node] = w
		}
	}
	if node.copyOf != nil {
		b.overlayInheritedCustom(node.copyOf, def, visited) // which has the same children
		return
	}
	for c := range node.children {
		b.overlayInheritedCustom(c, def, visited)
	}
}

func (b *builder) buildPrimitive(parentNS, name string) (*built, error) {
	ser, ok := serPrimitive[name]
	if !ok {
		return b.buildRef(name, parentNS)
	}
	n := &schemaNode{kind: name, ser: ser, deser: deserPrimitive[name]}
	return &built{n.ser, n.deser, fieldMeta{avroType: name}, n}, nil
}

// rejectCachedRefIfCustomTypeWouldMatch returns an error where a CustomType of
// this parse matches a node of the inherited nt and none of the defining
// parse's did, or the reverse: the encoders and decoders of nt have the custom
// types of the parse that defined nt.
func (b *builder) rejectCachedRefIfCustomTypeWouldMatch(nt *namedType) error {
	var currentMatches customMatchAt
	if len(b.customTypes) > 0 {
		currentMatches = b.customMatchInSubtree(nt.node)
	}
	switch {
	case currentMatches.n != nil && !nt.hadCustomType:
		// Reusing nt would silently drop this parse's CustomType on its fields.
		refName := truncForError(nt.node.fullname())
		return fmt.Errorf("avro: cached type %q contains %q which would match a CustomType on this Parse; re-parse %q with the CustomType first", refName, truncForError(currentMatches.location()), refName)
	case nt.hadCustomType && currentMatches.n == nil:
		// Reusing nt would convert values for a schema that never asked for it.
		refName := truncForError(nt.node.fullname())
		return fmt.Errorf("avro: cached type %q was parsed with a CustomType affecting its subtree, but this Parse registers no matching CustomType; reusing it would apply that conversion here: register the CustomType in this Parse, or parse %q without one", refName, refName)
	}
	return nil
}

// customMatchInSubtree returns the first node in node's subtree that one of
// b.customTypes matches, or a zero customMatchAt. We keep an answer per node,
// or finalize is quadratic on a chain of references. A walk that ends clean
// records no match for each node it visited. We record none from the middle of
// a walk, since a cycle can still reach a match above it.
func (b *builder) customMatchInSubtree(node *schemaNode) customMatchAt {
	visited := make(map[*schemaNode]bool)
	m := b.findCustomMatch(node, visited)
	if m.n == nil {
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

// findCustomMatch is customMatchInSubtree for each node of its walk. visited
// ends a cycle.
func (b *builder) findCustomMatch(node *schemaNode, visited map[*schemaNode]bool) customMatchAt {
	node = node.def()
	if m, ok := b.customMatch[node]; ok || visited[node] {
		return m
	}
	visited[node] = true
	m := b.customMatchOf(node)
	for c := range node.children {
		if m.n != nil {
			break
		}
		m = b.findCustomMatch(c, visited)
	}
	if m.n != nil {
		b.customMatch[node] = m
	}
	return m
}

// customMatchOf is customMatchInSubtree for node alone.
func (b *builder) customMatchOf(node *schemaNode) customMatchAt {
	if node.kind == "union" {
		return customMatchAt{} // no CustomType runs on a union, only on its branches
	}
	// A parse clears a logical type it does not know, which a CustomType
	// registered now can match, so we match the one the schema has.
	logical := cmp.Or(node.logical, node.rootLogical)
	for _, ct := range b.customTypes {
		// A wildcard with a callback runs on every node, and one without
		// changes nothing.
		if ct.LogicalType == "" && ct.AvroType == "" {
			if ct.Decode != nil || ct.Encode != nil {
				return customMatchAt{n: node}
			}
		} else if ct.matches(node.kind, logical) {
			return customMatchAt{n: node, logical: logical}
		}
	}
	return customMatchAt{}
}

// A union has at most one branch of each unnamed type and of each fullname, and
// no union directly in it. A branch can reference a type that is defined later,
// which finalize checks.
func (b *builder) buildUnion(parentNS string, s *aschema) (*built, error) {
	n := len(s.union)
	var (
		tags  = &unionTags{names: b.unionNames, branches: make([]*schemaNode, n)}
		ser   = &serUnion{tags: tags, fns: make([]serfn, n)}
		deser = &deserUnion{fns: make([]deserfn, n)}
		metas = make([]*fieldMeta, n)
		fix   = &unionFixup{tags: tags, deser: deser}
		saw   = make(map[int]bool) // by the number of the name
	)
	for i := range s.union {
		us := &s.union[i]
		// A union counts no depth, so we refuse a nested union before we
		// build it, rather than recurse into it.
		if us.union != nil {
			return nil, errNestedUnion
		}
		c, ref, err := b.buildChild(parentNS, us, "union")
		if err != nil {
			return nil, err
		}
		ser.fns[i], deser.fns[i] = c.ser, unionBranchDeser(c.node, c.deser)
		tags.branches[i], metas[i] = c.node, &c.meta
		if ref != nil {
			ref.ser, ref.deser, ref.node, ref.meta = &ser.fns[i], &deser.fns[i], &tags.branches[i], metas[i]
			fix.refs = append(fix.refs, ref)
		} else if err := tags.addBranchName(saw, c.node); err != nil {
			return nil, err
		}
	}
	b.unions = append(b.unions, fix)

	c := &built{ser: ser.ser, deser: deser.deser, meta: fieldMeta{avroType: "union"}}
	switch {
	case n == 2 && s.union[0].isNullBranch():
		c.ser, c.deser = serNullUnion(ser), deserNullUnion(deser)
		c.meta = fieldMeta{avroType: "nullunion", inner: metas[1]}
		c.meta.iface = deserNullUnionIface(&c.meta, c.deser)
	case n == 2 && s.union[1].isNullBranch():
		c.ser, c.deser = serNullSecondUnion(ser), deserNullSecondUnion(deser)
		c.meta = fieldMeta{avroType: "nullunion", inner: metas[0], nullSecond: true}
		c.meta.iface = deserNullUnionIface(&c.meta, c.deser)
	}
	c.node = &schemaNode{kind: "union", branches: tags.branches, tags: tags, ser: c.ser, deser: c.deser}
	return c, nil
}

// unionTags is a union's name lookup, for both wires. byName is what
// findUnionBranch accepts, and byKind routes a value whose Go type names a
// primitive kind. branchByName and branchByKind take a nil receiver, for nodes
// built by hand.
type unionTags struct {
	names  *unionNames      // the parse's, which numbers the tags in byName
	byName map[int]int      // the number of the tag you write, to branch index
	byKind map[string][]int // primitive branch kind to its one branch; first wins
	emit   []tagName        // the tag each branch emits under TagLogicalTypes
	shape  unionShape       // what each branch decodes to in an any

	// branches and custom are the union's, for pick.
	branches []*schemaNode
	custom   map[*schemaNode]*customWiring
	facts    atomic.Pointer[unionFacts] // set on the first use of write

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

// unionNames numbers the names in the union tag tables of one parse, so that
// adding a name to a table does not read the name. Every union with a branch of
// one named type gets the same two strings, so we number a name by their
// addresses. After the parse nothing writes ids, so every goroutine can share
// them.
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
	if l := timeLogicals[n.logical]; l != nil {
		return l.goType()
	}
	switch n.logical {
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
	if t.byGo != nil {
		if p, err := indirect(v); err == nil {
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

// fillUnionTagTables builds a union's tables: the tags that the decoders and
// the JSON encoder emit, the branch that each written tag names, the branches
// that a Go type is for, and the union's shape. A branch name wins over a
// logical qualifier, so a branch never emits a tag that resolves to another
// branch.
func fillUnionTagTables(tags *unionTags, deser *deserUnion, branches []*schemaNode, custom map[*schemaNode]*customWiring) {
	standard, logical := make([]tagName, len(branches)), make([]tagName, len(branches))
	index := make([]int, len(branches)) // the one-branch lists of byKind
	tags.byKind = make(map[string][]int, len(branches))
	for i, n := range branches {
		standard[i], logical[i] = unionBranchNames(n)
		// The spec guarantees that a union has one branch of a primitive kind.
		if index[i] = i; !isComplexKind(n.kind) {
			tags.byKind[n.kind] = index[i : i+1]
		}
	}
	tags.shape = newUnionShape(branches, custom)
	tags.branches, tags.custom = branches, custom
	isNull := func(n *schemaNode) bool { return n.kind == "null" }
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
			if !choice {
				continue
			}
			types := customGoTypes(n, custom[n])
			if t := logicalGoType(n); t != nil && !slices.Contains(types, t) {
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
		if !choice || !slices.ContainsFunc(branches, func(n *schemaNode) bool { return n.kind == c.named }) {
			continue
		}
		var order []int
		for _, logical := range []bool{false, true} {
			for _, kind := range []string{c.kind, c.named} {
				for i, n := range branches {
					if n.kind == kind && (n.logical != "") == logical {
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
	for i, ln := range logical {
		if ln != standard[i] && unionLogicalTagOwnedElsewhere(standard, i, ln) {
			logical[i] = standard[i]
		}
	}
	deser.branchNames, deser.logicalNames, tags.emit = standard, logical, logical
	tags.shape.names = append(slices.Clip(standard), logical...)
	deser.shape = tags.shape
	// We offer every branch to every tier in order. Across tiers the first
	// wins, and within a guarded tier a name that two branches claim goes to
	// neither.
	tags.byName = make(map[int]int, len(branches))
	claims := make([]int, len(branches)) // each branch's claim, or -1
	count := make(map[int]int, len(branches))
	for _, tier := range unionTagTiers {
		clear(count)
		for i, b := range branches {
			claims[i] = -1
			if claim, ok := tierClaim(tier, b); ok {
				claims[i] = tags.names.number(claim)
				count[claims[i]]++
			}
		}
		for i, c := range claims {
			if _, taken := tags.byName[c]; c >= 0 && !taken && (!tier.guarded || count[c] == 1) {
				tags.byName[c] = i
			}
		}
	}
}

// addBranchName adds the name of a branch to saw, and returns an error if it is
// there: a union has one branch of each primitive, array, and map, and one of
// each fullname.
func (t *unionTags) addBranchName(saw map[int]bool, n *schemaNode) error {
	key := unionBranchName(n)
	k := t.names.number(key.key())
	if saw[k] {
		return fmt.Errorf("duplicate union type %q", truncForError(key.text()))
	}
	saw[k] = true
	return nil
}

func (b *builder) buildComplex(parentNS string, s *aschema) (*built, error) {
	o := s.object

	origLogical := o.Logical
	o.rootLogical = o.Logical
	if err := o.validateLogical(); err != nil {
		return nil, err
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
		return b.buildLeaf(o, ser, deserPrimitive[o.Type]), nil
	}

	// {"type":"Node"} with no key that defines a type is a reference, as in
	// Java. {"type":"array"} is an array with no items, even where a type named
	// "array" is in scope.
	if !isComplexKind(o.Type) && o.Name == "" &&
		len(o.Fields) == 0 && len(o.Symbols) == 0 &&
		o.Items == nil && o.Values == nil && o.Size == nil {
		return b.buildRef(o.Type, parentNS)
	}

	// A key that the kind does not bind ("size" on an array, "name" on a map)
	// is inert metadata, as in Java (SCHEMA_RESERVED) and fastavro: nothing
	// below builds from it.
	if isNamedKind(o.Type) {
		if err := b.bindDefinitionName(o, parentNS); err != nil {
			return nil, err
		}
	}

	switch o.Type {
	case "record", "error":
		return b.buildRecord(o)
	case "enum":
		return b.buildEnum(o)
	case "array", "map":
		return b.buildItems(parentNS, o)
	case "fixed":
		return b.buildFixed(o)
	}
	return nil, fmt.Errorf("unknown complex type %q", truncForError(o.Type))
}

// buildLeaf builds a primitive written in object form, {"type":"int",...}, or
// a fixed, whose plain encoder and decoder are ser and deser.
//
// validateLogical drops a logical type that does not fit o, but where a
// CustomType matches it, o keeps it, and the CustomType wraps the plain codec.
func (b *builder) buildLeaf(o *aobject, ser serfn, deser deserfn) *built {
	nd := o.node(o.Type, ser, deser)
	if logicalFits(o) {
		ser, deser := nd.logicalCodec(o)
		nd.ser, nd.deser = ser, b.logicalDeser(o.Type, o.Logical, nd.deser, deser)
	}
	return &built{nd.ser, nd.deser, fieldMeta{avroType: o.Type, logical: o.Logical, time: nd.time}, nd}
}

// bindDefinitionName resolves a named definition's fullname against the
// enclosing scope, validates the name and the namespace attribute, and
// refuses a primitive name or a duplicate. The resolved name sets o.key.
func (b *builder) bindDefinitionName(o *aobject, parentNS string) error {
	if err := b.validFullnameErr(o.Name); err != nil {
		return fmt.Errorf("invalid %s name %q: %w", truncForError(o.Type), truncForError(o.Name), err)
	}
	// We validate the namespace too, or the canonical form would not re-parse.
	// A dotted name ignores the attribute, and "" is the null namespace.
	if o.Namespace != nil && *o.Namespace != "" && !strings.Contains(o.Name, ".") {
		if err := b.validFullnameErr(*o.Namespace); err != nil {
			return fmt.Errorf("invalid %s namespace %q: %w", truncForError(o.Type), truncForError(*o.Namespace), err)
		}
	}
	// We do not validate aliases: the spec takes any string, so that a reader
	// can alias a writer's illegal name, and fastavro validates none.
	o.key = scopeKey(o.Name, o.Namespace, parentNS)
	// A primitive type has no namespace, so "a.int" is legal, as in Java.
	if _, isPrim := serPrimitive[o.key.short]; isPrim && o.key.ns == "" {
		return fmt.Errorf("%s may not be named after the primitive type %q", truncForError(o.Type), truncForError(o.key.short))
	}
	// A re-parse of a string registers the names it defined before again, so
	// that they get this parse's CustomType wiring.
	if b.named.get(o.key) != nil || b.inherited(o.key) != nil {
		return fmt.Errorf("duplicate named type %q", truncForError(o.key.fullname()))
	}
	return nil
}

// node returns the node that a type object of this kind compiles to, with what
// each kind has. ser and deser are the node's encoder and decoder.
func (o *aobject) node(kind string, ser serfn, deser deserfn) *schemaNode {
	n := &schemaNode{kind: kind, logical: o.Logical, rootLogical: o.rootLogical, ser: ser, deser: deser}
	if isNamedKind(kind) {
		n.name, n.full = o.key, new(atomic.Pointer[string])
		n.aliases, n.bareAliases = qualifyAliases(o.Aliases, o.key.ns), bareAliasShorts(o.Aliases)
	}
	return n
}

// buildChild builds the schema of a union branch, a record field, or an
// element. Where s refers to a type that is not defined yet, the child is
// empty, and the caller points the fwdRef at the places that need the type.
func (b *builder) buildChild(parentNS string, s *aschema, ctxLabel string) (*built, *fwdRef, error) {
	c, err := b.build(parentNS, s)
	if err == nil {
		return c, nil, nil
	}
	if pe := (*unknownPrimitiveError)(nil); errors.As(err, &pe) {
		return new(built), &fwdRef{name: pe.p, parentNS: parentNS, props: refProps(s)}, nil
	}
	return nil, nil, fmt.Errorf("invalid %s: %s", ctxLabel, causeText(err))
}

func (b *builder) buildRecord(o *aobject) (*built, error) {
	// An empty array is the legal empty record, and a missing one is an error,
	// as in Java.
	if o.Fields == nil {
		return nil, errors.New("record is missing fields")
	}

	// We register the record before its fields, which can refer to it.
	sr := &serRecord{fields: make([]serRecordField, 0, len(o.Fields))}
	dr := &deserRecord{fields: make([]deserRecordField, 0, len(o.Fields))}
	nd := o.node("record", sr.ser, dr.deser)
	nd.serRecord, nd.deserRecord = sr, dr
	nd.fields = make([]fieldNode, 0, len(o.Fields))
	// A reference inside the record's own fields builds its custom wiring from
	// the props, so we set them first.
	nd.props = o.props()
	dr.skips.node, dr.skips.skippers = nd, b.skippers
	b.named.set(o.key, &namedType{node: nd, def: o})

	names := make([]string, 0, len(o.Fields))
	seenFields := make(map[string]bool, len(o.Fields))
	for _, of := range o.Fields {
		if err := b.validNameErr(of.Name); err != nil {
			return nil, fmt.Errorf("invalid field name %q: %w", truncForError(of.Name), err)
		}
		// We do not validate a field's aliases, as for a type's.
		if seenFields[of.Name] {
			return nil, fmt.Errorf("duplicate record field name %q", truncForError(of.Name))
		}
		seenFields[of.Name] = true
		// "order":"" is an order that the spec does not have. We compare the
		// exact case, where Apache Avro upper-cases first.
		if _, set := of.m["order"]; set && of.Order != "ascending" && of.Order != "descending" && of.Order != "ignore" {
			return nil, fmt.Errorf("invalid field order %q for field %q", truncForError(of.Order), truncForError(of.Name))
		}
		c, ref, err := b.buildChild(o.key.ns, of.Type, "record field")
		if err != nil {
			return nil, err
		}
		meta := &c.meta
		fieldIdx := len(sr.fields)
		sr.fields = append(sr.fields, serRecordField{
			name:    of.Name,
			nameVal: reflect.ValueOf(of.Name),
			fn:      c.ser,
			meta:    meta,
		})
		drf := deserRecordField{
			name:    of.Name,
			fn:      c.deser,
			fnIface: ifaceFnFor(meta),
			meta:    meta,
			idx:     fieldIdx,
		}
		fn := fieldNode{
			name:    of.Name,
			aliases: of.Aliases,
			node:    c.node,
		}
		if def, ok := of.m["default"]; ok {
			// The default can fill a nested record from fields that this parse
			// has not read yet, so finalize resolves and encodes it.
			fn.hasDefault = true
			b.defaultFixups = append(b.defaultFixups, defaultFixup{nd, fieldIdx, def})
		} else if n := c.node; n != nil && n.kind == "union" && len(n.branches) >= 2 && n.branches[0] != nil && n.branches[0].kind == "null" {
			// A union whose first branch is "null" defaults to null, where Java
			// and fastavro need the default written. A nil defaultVal is null
			// in the JSON encoder.
			fn.hasDefault = true
			sr.fields[fieldIdx].defaultBytes = []byte{0} // varint 0 = null branch
			sr.fields[fieldIdx].hasDefault = true
		}
		dr.fields = append(dr.fields, drf)
		nd.fields = append(nd.fields, fn)
		names = append(names, of.Name)
		if ref != nil {
			// The slices have the capacity for every field, so they do not
			// move.
			ref.ser, ref.deser, ref.node, ref.meta = &sr.fields[fieldIdx].fn, &dr.fields[fieldIdx].fn, &nd.fields[fieldIdx].node, meta
			b.fieldRefs = append(b.fieldRefs, ref)
		}
	}
	sr.names = names
	dr.names = names
	// Aliases share one namespace with the record's names, so an alias that is
	// another field's name or alias is an error, whichever comes first. A field
	// can repeat its own.
	nd.fieldIdx = make(map[string]int, len(nd.fields))
	for i, f := range nd.fields {
		if _, exists := nd.fieldIdx[f.name]; exists {
			return nil, fmt.Errorf("record field name %q collides with another field name or alias", truncForError(f.name))
		}
		nd.fieldIdx[f.name] = i
		for _, a := range f.aliases {
			if j, exists := nd.fieldIdx[a]; exists && j != i {
				return nil, fmt.Errorf("record field alias %q collides with another field name or alias", truncForError(a))
			}
			nd.fieldIdx[a] = i
		}
	}
	for _, site := range b.sites[nd] {
		fn := site.decodeJSON
		*site = *nd
		site.decodeJSON, site.copyOf = fn, nd
	}
	return &built{nd.ser, nd.deser, fieldMeta{avroType: "record", serRecord: sr, deserRecord: dr}, nd}, nil
}

func (b *builder) buildEnum(o *aobject) (*built, error) {
	// An empty array is legal, as in Java, fastavro, and avro-rs: the enum has
	// no values, but a schema that has it and no data for it must parse.
	if o.Symbols == nil {
		return nil, errors.New("enum is missing symbols")
	}
	seenSymbols := make(map[string]bool, len(o.Symbols))
	for _, e := range o.Symbols {
		if err := b.validNameErr(e); err != nil {
			return nil, fmt.Errorf("invalid enum symbol %q: %w", truncForError(e), err)
		}
		if seenSymbols[e] {
			return nil, fmt.Errorf("duplicate enum symbol %q", truncForError(e))
		}
		seenSymbols[e] = true
	}
	nd := o.node("enum", nil, newDeserEnum(o.Symbols).deser)
	nd.ser, nd.symbols, nd.symbolIdx = nd.serEnum, o.Symbols, enumSymbolIndex(o.Symbols)
	if def, ok := o.m["default"]; ok {
		// Neither fastavro nor Java binds a non-string enum default.
		if nd.enumDef, nd.hasEnumDef = def.(string); !nd.hasEnumDef {
			raw, _ := json.Marshal(def)
			return nil, fmt.Errorf("enum default %s is not a string", truncForError(string(raw)))
		}
		if !seenSymbols[nd.enumDef] {
			return nil, fmt.Errorf("enum default %q is not a member of symbols", truncForError(nd.enumDef))
		}
	}
	b.named.set(o.key, &namedType{node: nd, def: o})
	return &built{nd.ser, nd.deser, fieldMeta{avroType: "enum"}, nd}, nil
}

// buildItems builds the array or the map o.
func (b *builder) buildItems(parentNS string, o *aobject) (*built, error) {
	kind, s, key := o.Type, o.Items, "items"
	if kind == "map" {
		s, key = o.Values, "values"
	}
	if s == nil {
		return nil, fmt.Errorf("%s is missing %s schema", kind, key)
	}
	c, ref, err := b.buildChild(parentNS, s, kind)
	if err != nil {
		return nil, err
	}
	si := &serItems{serItem: c.ser, meta: &c.meta}
	di := &deserItems{deserItem: c.deser, meta: &c.meta, iface: ifaceFnFor(&c.meta), items: c.node}
	nd := o.node(kind, si.array, di.array)
	elem := &nd.items
	if kind == "map" {
		nd = o.node(kind, si.entries, di.entries)
		elem = &nd.values
	}
	*elem = c.node
	b.containers = append(b.containers, container{nd, si, di})
	if ref != nil { // finalize sets the element
		ref.ser, ref.deser, ref.node, ref.meta, ref.elemOf = &si.serItem, &di.deserItem, elem, &c.meta, kind
		b.elemRefs = append(b.elemRefs, ref)
	}
	return &built{nd.ser, nd.deser, fieldMeta{avroType: kind}, nd}, nil
}

func (b *builder) buildFixed(o *aobject) (*built, error) {
	if o.Size == nil {
		return nil, errors.New("fixed is missing size")
	}
	size := int(*o.Size)
	// fastavro and avro-rs have no upper bound either. Nothing at parse may
	// allocate in proportion to the size.
	if size < 0 {
		return nil, fmt.Errorf("invalid fixed size %v", size)
	}
	c := b.buildLeaf(o, serFixed(size), deserSize("fixed", size, setBytes("fixed")))
	c.node.size = size
	b.named.set(o.key, &namedType{node: c.node, def: o})
	return c, nil
}

// bareAliasShorts returns the aliases written without a dot. A dotted alias
// matches only that fullname, and a bare one also matches the short name of a
// writer's type in any namespace, as in fastavro.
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
	var out []nameKey
	for _, a := range aliases {
		out = append(out, scopeKey(a, nil, ns))
	}
	return out
}

// logicalFits reports whether we know o's logical type, and whether it can
// annotate o's type: one that cannot is ignored, per spec.
func logicalFits(o *aobject) bool {
	if l := timeLogicals[o.Logical]; l != nil {
		return o.Type == l.kind
	}
	fixed := func(size int) bool { return o.Type == "fixed" && o.Size != nil && int(*o.Size) == size }
	switch o.Logical {
	case "decimal":
		return o.Type == "bytes" || o.Type == "fixed"
	case "big-decimal":
		return o.Type == "bytes"
	case "uuid":
		return o.Type == "string" || fixed(16)
	case "duration":
		return fixed(12)
	}
	return false
}

// logicalCodec returns the encoder and decoder of o's logical type, which fits
// o, and sets what nd has of that logical type.
func (nd *schemaNode) logicalCodec(o *aobject) (ser serfn, deser deserfn) {
	if nd.time = timeLogicals[o.Logical]; nd.time != nil {
		return nd.time.ser, nd.time.deser
	}
	var size int
	if o.Type == "fixed" {
		size = int(*o.Size)
	}
	switch o.Logical {
	case "decimal":
		nd.precision, nd.scale = *o.Precision, o.scale()
		nd.set = setDecimal(o.Type, nd.scale)
		raw := serBytes
		if o.Type == "fixed" {
			raw = serFixed(size)
		}
		ser = serDecimal(o.Type, o.Logical, size, nd.precision, nd.scale, raw)
	case "big-decimal":
		ser, nd.set = serDecimal("bytes", o.Logical, 0, 0, 0, serBytes), setBigDecimal
	case "duration":
		ser, nd.set = serDuration, setDuration
	case "uuid":
		if ser, nd.set = serUUID, setUUID; o.Type == "fixed" {
			ser, nd.set = serFixedUUIDReflect, setFixedUUID
		}
	}
	switch o.Type {
	case "fixed":
		return ser, deserSize(o.Logical, size, nd.set)
	case "string":
		return ser, deserLen("string", nd.set)
	}
	return ser, deserLen(o.Logical, nd.set)
}

func (o *aobject) scale() int {
	if o.Scale == nil {
		return 0
	}
	return *o.Scale
}

func (o *aobject) validateLogical() error {
	switch o.Logical {
	case "":

	case "decimal":
		// A decimal on another type is no decimal, but a bad precision or scale
		// is an error, as in fastavro. Java ignores the logical type.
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
		scale := o.scale()
		if scale < 0 {
			return fmt.Errorf("decimal scale %d must not be negative", scale)
		}
		if scale > *o.Precision {
			return fmt.Errorf("decimal scale %d exceeds precision %d", scale, *o.Precision)
		}
		// Decode and encode allocate 10^scale. The precision may name every
		// digit of the longest unscaled value that Decode reads.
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

	// We ignore a logical type that we do not know, or that is on the wrong
	// type, per the spec.
	default:
		if !logicalFits(o) {
			o.Logical = ""
		}
	}

	// A precision or scale on anything but a decimal is inert, and goes to
	// Props.
	return nil
}

// maxDecimalDigits returns how many decimal digits fit in a two's-complement
// integer of size bytes: floor(log10(2^(8*size-1) - 1)).
func maxDecimalDigits(size int) int {
	if size <= 0 {
		return 0
	}
	// 8*size-1 wraps for a huge size, which would refuse a valid precision. The
	// cap changes no answer, since validateLogical has refused any precision
	// over maxDecimalPrecision.
	size = saturateSchemaMagnitude(size)
	bits := magnitudeWidestMultiplier*size - 1 // sign bit excluded
	return int(math.Floor(float64(bits) * math.Log10(2)))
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

// normalizeJSONNumber returns n as an int64 where its value is a whole number
// that fits, however n is spelled, so that the int64 equals the value on the
// wire. A larger integer literal stays a json.Number. Anything else is a
// float64, +/-Inf past the range, or stays a json.Number where it is too long.
func normalizeJSONNumber(n json.Number) any {
	s := string(n)
	float := strings.ContainsAny(s, ".eE")
	i, err := parseInt64Lenient(s)
	switch {
	case err == nil && !(float && i == 0 && s[0] == '-'): // -0.0 has a sign, as on the wire
		return i
	case !float:
		return n
	}
	if f, err := parseFloatAcceptOverflow(s, 64); err == nil {
		return f
	}
	return n
}

// floatMantissaLimit returns the largest n for which a float of bitSize has
// every whole number up to n.
func floatMantissaLimit(bitSize int) int64 {
	if bitSize == 32 {
		return 1 << 24
	}
	return 1 << 53
}

// intFitsFloat returns n as a float of bitSize, or an error past
// floatMantissaLimit, where the float could round n. It is for a decode of a
// whole number into your Go float. An encode rounds instead; see [avroFloat].
func intFitsFloat(n int64, bitSize int) (float64, error) {
	lim := floatMantissaLimit(bitSize)
	if n < -lim || n > lim {
		return 0, fmt.Errorf("integer %d overflows float%d exact precision", n, bitSize)
	}
	return float64(n), nil
}

// parseFloatAcceptOverflow is strconv.ParseFloat, where a number out of range
// is +/-Inf, as in Java and fastavro. Every ParseFloat on user input goes
// through here for the cap on the length, in which ParseFloat is linear.
// bitSize is 32 only for a "float" schema, which would otherwise round twice.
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

// maxParseFloatLen is far over the longest text that a float64 needs, about 330
// chars.
const maxParseFloatLen = 1024

// validateAvroByteString returns an error if s has a code point over 0xFF,
// since each code point of a bytes or fixed default is a byte.
func validateAvroByteString(s, fieldType string) error {
	for _, r := range s {
		if r > 255 {
			return fmt.Errorf("%s default contains code point U+%04X, max allowed is U+00FF", fieldType, r)
		}
	}
	return nil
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
// copy that every reader of a default takes: an int32 for an int, an int64 for
// a long, a float32 or a float64, a []byte for a bytes or fixed, and a
// unionDefault for a union. As of Avro 1.12 a default can match any branch, and
// the first that accepts it wins. Nothing else chooses the branch, so the wire,
// the JSON, and Root agree.
func (r *defaultResolver) resolveDefault(val any, node *schemaNode) (any, error) {
	val, err := r.resolve(val, node, false)
	if r.steps > r.limit {
		return nil, errDefaultSteps // whatever a union made of it
	}
	return val, err
}

// defaultResolver resolves the defaults of one parse. unions counts the unions
// around the walk. Inside two, each branch of the outer one walks the same
// values again, so done keeps what a value there gave for a schema.
//
// steps counts each schema that a value is tried against, and each field of a
// record, since a MiB of schema can need billions.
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

// errDefaultBranch is for a branch that does not take the default.
var errDefaultBranch = errors.New("default does not match the branch")

func (r *defaultResolver) errorf(format string, args ...any) error {
	if r.unions > 0 {
		return errDefaultBranch
	}
	return fmt.Errorf(format, args...)
}

// read counts the steps of reading text, which can be far longer than a value
// is to look at. Each branch of a union reads it again.
func (r *defaultResolver) read(text string) { r.steps += len(text) / 8 }

// mismatch returns the error of the default val, whose JSON type is not want,
// the one that node's kind takes. Most branches of a wide union end here, so in
// a union we format nothing.
func (r *defaultResolver) mismatch(want string, val any, node *schemaNode) error {
	switch {
	case r.unions > 0:
		return errDefaultBranch
	case val == nil:
		return fmt.Errorf("expected %s for %s default, got null", want, node.kind)
	}
	return fmt.Errorf("expected %s for %s default, got %T", want, node.kind, val)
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
			return nil, r.mismatch("null", val, node)
		}
	case "boolean":
		if _, ok := val.(bool); !ok {
			return nil, r.mismatch("boolean", val, node)
		}
	case "int", "long":
		num, ok := val.(json.Number)
		if !ok {
			return nil, r.mismatch("number", val, node)
		}
		r.read(string(num))
		// We accept whole numbers written in fractional or exponent form
		// ("1.0", "4e1"), which Java and fastavro reject, since the encoders
		// accept them.
		bits := 64
		if node.kind == "int" {
			bits = 32
		}
		n, err := parseIntLenient(string(num), bits)
		if err != nil {
			return nil, r.errorf("%s default: %w", node.kind, err)
		}
		if bits == 32 {
			return int32(n), nil
		}
		return n, nil
	case "float", "double":
		// Schemas that old Java versions wrote can have a string here, as
		// Java's parseField takes one. As in Java, a string that is a direct
		// branch of a union is not a number.
		bits := 64
		if node.kind == "float" {
			bits = 32
		}
		var f float64
		var err error
		if num, ok := val.(json.Number); ok {
			r.read(string(num))
			f, err = parseJSONNumberAsFloat(string(num), bits)
		} else {
			text, ok := val.(string)
			r.read(text)
			if f, err = parseFloatAcceptOverflow(text, bits); !ok || inUnion || err != nil {
				return nil, r.mismatch("number", val, node)
			}
		}
		if err != nil {
			return nil, r.errorf("%s default: %w", node.kind, err)
		}
		if bits == 32 {
			return float32(f), nil
		}
		return f, nil
	case "string":
		if _, ok := val.(string); !ok {
			return nil, r.mismatch("string", val, node)
		}
	case "bytes", "fixed":
		s, ok := val.(string)
		if !ok {
			return nil, r.mismatch("string", val, node)
		}
		r.read(s)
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
			return nil, r.mismatch("string", val, node)
		}
		r.read(sym)
		// Java and fastavro accept a default that is no symbol. We refuse it,
		// since it can never encode, and a union can then try a later branch.
		if _, ok := node.symbolIndex(sym); !ok {
			return nil, r.errorf("enum default %q is not a member of symbols", truncForError(sym))
		}
	case "union":
		return r.union(val, node)
	case "record", "array", "map":
		_, array := val.([]any)
		_, object := val.(map[string]any)
		if node.kind == "array" && !array {
			return nil, r.mismatch("array", val, node)
		} else if node.kind != "array" && !object {
			return nil, r.mismatch("object", val, node)
		}
		var at defaultSite
		if v := reflect.ValueOf(val); r.unions > 1 {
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

func (r *defaultResolver) container(val any, node *schemaNode) (_ any, err error) {
	if node.kind == "array" {
		arr := val.([]any)
		out := make([]any, len(arr))
		for i, item := range arr {
			if out[i], err = r.resolve(item, node.items, false); err != nil {
				return nil, r.errorf("array element %d: %w", i, err)
			}
		}
		return out, nil
	}
	m := val.(map[string]any)
	if node.kind == "map" {
		out := make(map[string]any, len(m))
		for k, v := range inOrder(m) {
			if out[k], err = r.resolve(v, node.values, false); err != nil {
				return nil, r.errorf("map key %q: %w", truncForError(k), err)
			}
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
