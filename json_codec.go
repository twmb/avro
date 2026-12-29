package avro

import (
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Opt configures encoding and decoding. Each option's doc says which functions
// it affects; we ignore an option that does not apply.
type Opt interface{ opt() }

type taggedUnions struct{}

func (taggedUnions) opt() {}

// TaggedUnions wraps non-null union values as {"type_name": value}, overriding
// the default of bare values.
//
// [Schema.EncodeJSON] emits the tagged form. [Schema.Decode] and
// [Schema.DecodeJSON] wrap union values as map[string]any{branchName: value},
// but only when the value decodes into an any, such as your *any target, an
// any field, element, or map value, or an any that a pointer points at. A
// typed target (a struct field of a concrete type, a pointer to a concrete
// type, or a non-empty interface) cannot hold the wrapper, so a typed target
// gets the bare branch value.
//
// [Schema.DecodeJSON] and [Schema.Encode] take both tagged and bare union
// input either way.
//
// The tagged form is what the Avro spec defines for JSON. Java's JsonDecoder
// and fastavro's JSON decoder reject our bare default on the first non-null
// union field, so pass TaggedUnions if Java, fastavro, or avro-tools fromjson
// reads your output. The bare default is for goavro's bare-JSON codecs
// (NewCodecForStandardJSON and NewCodecForStandardJSONFull) and for plain
// map[string]any consumers. See AVRO-2899 for the upstream discussion.
//
// Note that a bare union value does not name its branch, so
// [Schema.DecodeJSON] cannot tell which branch the writer used when several
// share a JSON token class: a bare 7 matches int, long, float, and double, and
// a bare "x" matches string, bytes, fixed, and enum. We use the *first* such
// branch in declaration order. The first branch can differ from the writer's
// branch, and we skip a [CustomType] registered on a later branch of the same
// class: the CustomType's Decode never runs, and a typed target is filled by
// plain coercion from the first branch. Binary [Schema.Decode] is unaffected,
// since the wire carries the branch index. If branch identity or a
// branch-bound CustomType matters to you, encode and decode with TaggedUnions.
func TaggedUnions() Opt { return taggedUnions{} }

type tagLogicalTypes struct{}

func (tagLogicalTypes) opt() {}

// TagLogicalTypes qualifies union branch names with their logical type,
// "long.timestamp-millis" rather than the spec's "long", which is the
// linkedin/goavro convention. TagLogicalTypes applies to [Schema.EncodeJSON],
// [Schema.Decode], [Schema.DecodeJSON], and [Schema.DecodeSingleObject], and
// only alongside [TaggedUnions]; without TaggedUnions, TagLogicalTypes does
// nothing.
func TagLogicalTypes() Opt { return tagLogicalTypes{} }

type skipUnknown struct{}

func (skipUnknown) opt() {}

// SkipUnknown allows decoding into a struct that maps only some of a record's
// fields, skipping the fields your struct lacks rather than erroring as we do
// by default. Nested records follow the same rule. SkipUnknown applies to
// [Schema.Decode], [Schema.DecodeJSON], and [Schema.DecodeSingleObject]. It is
// decode only: encoding from a struct that does not cover the record still
// errors, since the missing fields would go out as zero values.
//
// DecodeJSON checks only that a field it skips is valid JSON, and not that the
// value decodes as the field's type.
//
// Note that an ambiguous field name (two fields at the same depth with that
// name) still errors. Your type has fields for the name, so there is nothing
// to skip.
func SkipUnknown() Opt { return skipUnknown{} }

type rejectUnknownKeys struct{}

func (rejectUnknownKeys) opt() {}

// RejectUnknownKeys makes [Schema.DecodeJSON] return an error for a JSON
// object key that names no field of its record, where by default we skip the
// key. A key matches a field by the field's name or one of its aliases. Map
// keys are data, not field names, so maps are unaffected.
func RejectUnknownKeys() Opt { return rejectUnknownKeys{} }

type aliasInput struct{}

func (aliasInput) opt() {}

// AvroOptAliasesInput marks this option for [optmark.AliasesInput], so a host
// decoding from a buffer it reuses can drop it without introspecting the type.
func (aliasInput) AvroOptAliasesInput() {}

// AliasInput makes decoded strings and byte slices point into the bytes they
// were read from, rather than copying them as we do by default. AliasInput
// applies to [Schema.Decode] and [Schema.DecodeSingleObject].
// [Schema.DecodeJSON] ignores it, because a JSON string with an escape cannot
// alias.
//
// You must not modify src after the decode, and you must not modify anything
// the decode returns. An aliased value *is* the memory it was read from: if
// you write to src, every string and byte slice decoded from it changes too,
// even though Go otherwise guarantees strings are immutable. Usually that
// memory is your src, but a field filled from a schema default aliases the
// parsed [Schema] itself, which every decode of that schema shares.
//
// One aliased field keeps the whole buffer alive for as long as you keep the
// field. Do not use this option if you reuse the buffer, or if you keep one
// small field of a large message around.
//
// We alias string and []byte targets of the string, bytes, and fixed kinds,
// including inside an any, under a uuid logical type, and as map keys. We
// still copy for [N]byte, [encoding.TextUnmarshaler], and any logical type
// that builds a new Go value (decimal, the timestamps, and the hex-dash uuid
// form).
//
// AliasInput is an [Opt] rather than a [SchemaOpt] on purpose:
// ocf.WithSchemaOpts forwards SchemaOpts into an OCF reader, and a reader must
// not alias its block buffer. ocf.WithDecodeOpts drops this option for the
// same reason.
func AliasInput() Opt { return aliasInput{} }

type linkedinFloats struct{}

func (linkedinFloats) opt() {}

// LinkedinFloats encodes NaN as JSON null and +/-Infinity as +/-1e999 in
// [Schema.EncodeJSON], the linkedin/goavro convention, overriding our default
// of the JSON strings "NaN", "Infinity", and "-Infinity" (the Java
// convention).
//
// [Schema.DecodeJSON] accepts both conventions for a float or double decoded
// directly or as a tagged union branch ({"float":null} decodes to NaN). Note
// that a NaN inside a *bare* union does not round-trip: the NaN encodes as a
// bare null, and on decode the union's null branch takes that null (or the
// union rejects the null if the union has no null branch) before we try the
// float branch. Use [TaggedUnions] if you need NaN to round-trip through a
// union. +/-Infinity is a number token and round-trips in a bare union
// regardless.
func LinkedinFloats() Opt { return linkedinFloats{} }

type optConfig struct {
	tagged      bool
	tagLogical  bool
	linkedin    bool
	skipUnknown bool
	rejectKeys  bool
	alias       bool
	// inDefault is above zero while we write a field's default, for
	// appendAvroJSONUnion.
	inDefault int
	// zeroByteItems counts the array items that take no bytes in binary, for
	// AppendEncodeJSON.
	zeroByteItems int
}

func parseOpts(opts []Opt) optConfig {
	var cfg optConfig
	for _, o := range opts {
		switch o.(type) {
		case taggedUnions:
			cfg.tagged = true
		case tagLogicalTypes:
			cfg.tagLogical = true
		case linkedinFloats:
			cfg.linkedin = true
		case skipUnknown:
			cfg.skipUnknown = true
		case rejectUnknownKeys:
			cfg.rejectKeys = true
		case aliasInput:
			cfg.alias = true
		}
	}
	return cfg
}

// EncodeJSON encodes v as JSON, using the schema for type-aware encoding. By
// default we write union values bare and escape non-ASCII bytes/fixed bytes as
// \uXXXX; see [Opt] for the options that change the output.
//
// We encode NaN and Infinity as the JSON strings "NaN", "Infinity", and
// "-Infinity" (the Java convention), or as null and +/-1e999 with
// [LinkedinFloats]. A generic JSON encoder rejects non-finite floats outright;
// these forms keep the output valid JSON for any strict parser.
//
// We replace each invalid byte of non-UTF-8 string content with U+FFFD, for
// string values and map keys at any depth. A JSON string cannot carry
// arbitrary bytes, so JSON is lossy for such content where [Schema.Encode]
// preserves it verbatim. Java behaves the same.
//
// EncodeJSON accepts the same Go types as [Schema.Encode]. We do not sort map
// keys, so their output order is non-deterministic.
//
// Note that Java's JsonDecoder, fastavro's JSON decoder, and avro-tools
// fromjson all require the {"type_name": value} envelope and reject bare union
// values. Pass [TaggedUnions] for those tools; see its doc and AVRO-2899.
func (s *Schema) EncodeJSON(v any, opts ...Opt) ([]byte, error) {
	return s.AppendEncodeJSON(nil, v, opts...)
}

// AppendEncodeJSON is like [Schema.EncodeJSON] but appends to dst.
func (s *Schema) AppendEncodeJSON(dst []byte, v any, opts ...Opt) ([]byte, error) {
	cfg := parseOpts(opts)
	out, err := appendAvroJSON(dst, reflect.ValueOf(v), s.node, &cfg, s.custom, 0)
	if err == nil && cfg.zeroByteItems > maxZeroByteItems {
		return nil, errZeroByteItems
	}
	return out, err
}

// DecodeJSON decodes Avro JSON from src into v. We unwrap union wrappers,
// convert bytes/fixed strings, and coerce numeric types to match the schema.
// When v is *any, you get the natural Go value directly.
//
// Decoding into v follows the rules of [Schema.Decode].
//
// A bare number for a decimal decodes to its exact value, even if the schema
// cannot carry it, such as 1.255 for a scale of 2. Note that [Schema.Encode]
// never rounds, so it refuses that value. A []byte gets the bytes that Encode
// writes for the number.
//
// We accept every input format: tagged and bare unions, the Java and goavro
// NaN/Infinity conventions, and the linkedin/goavro union branch naming
// ("long.timestamp-millis" instead of "long"). Pass [TaggedUnions] to wrap
// decoded union values when the target is *any.
//
// A bare union value whose JSON token class matches several branches (a bare
// number against ["long","int"], say) decodes via the first matching branch
// in declaration order, since the bare form does not name the writer's
// branch. See [TaggedUnions] for the consequences.
//
// A bare record or map whose only key is the name of a union branch can decode
// as the tagged form of that branch: the decode fails, or returns a value other
// than the one encoded. If a record field or a map key can have a branch's
// name, pass [TaggedUnions] to [Schema.EncodeJSON]; the tagged form has one
// reading.
//
// On a schema returned by [Resolve], src is JSON in the writer's shape, as a
// producer using the writer schema would emit it. We apply full
// writer-to-reader resolution: promotion, enum-symbol remapping to the reader
// default, field add and drop, and aliases, matching Java's ResolvingDecoder
// over a JsonDecoder.
func (s *Schema) DecodeJSON(src []byte, v any, opts ...Opt) error {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return errNonPointerTarget
	}
	node := s.node
	if s.resolveJSON != nil {
		node = s.resolveJSON()
	}
	cfg := parseOpts(opts)
	sl := slabPool.Get().(*slab)
	// A field's default decodes through the binary decoder, which reads the
	// options from the slab.
	sl.taggedUnions = cfg.tagged
	sl.tagLogicalTypes = cfg.tagLogical
	sl.skipUnknown = cfg.skipUnknown
	ctx := &jsonDecoder{
		scanner:    jsonScanner{data: src},
		slab:       sl,
		rejectKeys: cfg.rejectKeys,
	}
	err := ctx.decodeValue(rv.Elem(), node)
	if err == nil {
		// Decode returns the rest of src. We cannot, so anything after the
		// value is an error, as in encoding/json.
		ctx.scanner.skipWhitespace()
		if ctx.scanner.pos < len(ctx.scanner.data) {
			err = fmt.Errorf("avro json: unexpected trailing content at offset %d", ctx.scanner.pos)
		}
	}
	sl.put()
	return err
}

// kindNests reports whether a node of this kind counts a level against
// maxDepth: a record, an array, or a map, the kinds that can recurse. The JSON
// union decoders commit to the first such branch, since trying a later one on
// the same value is 2^depth for a union that recurses.
func kindNests(kind string) bool {
	return kind == "record" || kind == "array" || kind == "map"
}

// appendAvroJSON walks v and the schema together, and appends the JSON of v.
func appendAvroJSON(buf []byte, v reflect.Value, node *schemaNode, cfg *optConfig, custom map[*schemaNode]*customWiring, depth int) ([]byte, error) {
	if tooDeep(depth) && kindNests(node.kind) {
		return nil, errTooDeep
	}
	if !v.IsValid() {
		// Without a null branch, a nil is an error, as in AppendEncode.
		if node.kind == "null" || unionBranchOfKind(node, "null") != nil {
			return append(buf, "null"...), nil
		}
		return nil, nilEncodeError(node.kind)
	}
	// A union's branch, and a custom type with a pointer GoType below, must get
	// v before we follow its pointers, as in the binary encoder.
	if node.kind == "union" {
		return appendAvroJSONUnion(buf, v, node, cfg, custom, depth)
	}
	// If no encoder takes v, w.encode returns what v's pointers lead to.
	if w := custom[node]; w != nil && w.encode != nil {
		var err error
		v, err = w.encode(v)
		if err != nil {
			return nil, err
		}
	}
	if node.kind == "null" {
		if !isNilValue(v) {
			return nil, errNonNil
		}
		return append(buf, "null"...), nil
	}
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, node.kind)
	}

	switch node.kind {
	case "boolean":
		b, err := avroBool(v)
		if err != nil {
			return nil, err
		}
		return strconv.AppendBool(buf, b), nil
	case "int", "long":
		var n int64
		if node.time != nil {
			n, err = node.time.integer(v)
		} else {
			n, err = avroInteger(v, node.kind)
		}
		if err != nil {
			return nil, err
		}
		return strconv.AppendInt(buf, n, 10), nil
	case "float", "double":
		bits := 64
		if node.kind == "float" {
			bits = 32
		}
		f, err := avroFloat(v, node.kind, bits)
		if err != nil {
			return nil, err
		}
		return appendJSONFloat(buf, f, bits, cfg.linkedin), nil
	case "enum":
		i, err := node.enumIndex(buf, v)
		if err != nil {
			return nil, err
		}
		return appendJSONString(buf, node.symbols[i]), nil
	case "bytes", "fixed":
		return appendJSONContent(buf, v, node)
	case "string":
		return appendAvroJSONStringValue(buf, v, node)
	case "array":
		return appendAvroJSONArray(buf, v, node, cfg, custom, depth)
	case "map":
		return appendAvroJSONMap(buf, v, node, cfg, custom, depth)
	case "record":
		return appendAvroJSONRecord(buf, v, node, cfg, custom, depth)

	default:
		return nil, fmt.Errorf("avro json: unsupported schema kind %q", node.kind)
	}
}

// appendJSONContent appends v as the string of a bytes or a fixed. We write it
// with the binary encoder, and then in its place the string of what the binary
// encoder wrote.
func appendJSONContent(buf []byte, v reflect.Value, node *schemaNode) ([]byte, error) {
	n := len(buf)
	out, err := node.ser(buf, v, 0)
	if err != nil {
		return nil, err
	}
	b := out[n:]
	if node.kind == "bytes" {
		if _, b, err = readLength(b, "bytes"); err != nil {
			return nil, err
		}
	}
	// The string is no shorter than b, so we cannot write it over b.
	end := len(out)
	out = appendAvroJSONBytes(out, b)
	return append(out[:n], out[end:]...), nil
}

// In the string, array, map, and record functions below, v is no pointer and is
// past the custom types.

func appendAvroJSONStringValue(buf []byte, v reflect.Value, node *schemaNode) ([]byte, error) {
	// As in serUUID, a [16]byte is written as text.
	if node.logical == "uuid" {
		if u, ok := uuidBytes(v); ok {
			return appendJSONString(buf, uuidToString(u)), nil
		}
	}
	return appendAvroString(buf, v, appendJSONString)
}

func appendAvroJSONArray(buf []byte, v reflect.Value, node *schemaNode, cfg *optConfig, custom map[*schemaNode]*customWiring, depth int) ([]byte, error) {
	if (v.Kind() != reflect.Slice && v.Kind() != reflect.Array) || v.Type() == arrayRecordType {
		return nil, semErr(v, "array")
	}
	// We refuse too many items that take no bytes before we write any, since a
	// slice of zero-size Go values takes no memory.
	if err := arrayZeroByteEncodeCompliance(node.zeroByteItems, v.Len()); err != nil {
		return nil, err
	}
	if node.zeroByteItems {
		cfg.zeroByteItems += v.Len()
	}
	if node.items.logical == "" && custom[node.items] == nil && v.Kind() == reflect.Slice {
		if n := nativeFor(node.items.kind, v.Type().Elem()); n != nil {
			return append(n.jsonItems(append(buf, '['), v.UnsafePointer(), v.Len(), cfg.linkedin), ']'), nil
		}
	}
	buf = append(buf, '[')
	for i := range v.Len() {
		if i > 0 {
			buf = append(buf, ',')
		}
		var err error
		buf, err = appendAvroJSON(buf, v.Index(i), node.items, cfg, custom, depth+1)
		if err != nil {
			return nil, err
		}
	}
	return append(buf, ']'), nil
}

func appendAvroJSONMap(buf []byte, v reflect.Value, node *schemaNode, cfg *optConfig, custom map[*schemaNode]*customWiring, depth int) ([]byte, error) {
	if v.Kind() != reflect.Map || v.Type().Key().Kind() != reflect.String {
		// keyV.String() of another kind would be "<int Value>".
		return nil, semErr(v, "map")
	}
	if node.values.logical == "" && custom[node.values] == nil {
		if n := nativeFor(node.values.kind, v.Type().Elem()); n != nil && n.mapTyp == v.Type() {
			return append(n.jsonMap(append(buf, '{'), v, cfg.linkedin), '}'), nil
		}
	}
	if v.Len() == 0 {
		return append(buf, '{', '}'), nil // no entry needs the scratch below
	}
	buf = append(buf, '{')
	first := true
	keyType := v.Type().Key()
	// We copy each entry into the same key and value, as serMap does.
	keyV := reflect.New(keyType).Elem()
	valV := reflect.New(v.Type().Elem()).Elem()
	iter := v.MapRange()
	for iter.Next() {
		keyV.SetIterKey(iter)
		key := keyV.String()
		if err := validateJSONNumberMapKey(key, keyType, "map"); err != nil {
			return nil, err
		}
		if !first {
			buf = append(buf, ',')
		}
		first = false
		buf = appendJSONString(buf, key)
		buf = append(buf, ':')
		valV.SetIterValue(iter)
		var err error
		buf, err = appendAvroJSON(buf, valV, node.values, cfg, custom, depth+1)
		if err != nil {
			return nil, err
		}
	}
	return append(buf, '}'), nil
}

// appendJSONFieldDefault appends the default of field i, or the error for one
// that Encode refuses. A default is Avro-native, so no CustomType runs, as in
// encodeDefaultDepth. A union inside picks the branch that the binary default
// has; see appendJSONDefaultUnion.
func appendJSONFieldDefault(buf []byte, node *schemaNode, i int, cfg *optConfig, depth int) ([]byte, error) {
	if err := node.serRecord.fields[i].defaultErr; err != nil {
		return nil, err
	}
	f := node.fields[i]
	if f.defaultVal == nil {
		return append(buf, "null"...), nil
	}
	cfg.inDefault++
	buf, err := appendAvroJSON(buf, reflect.ValueOf(f.defaultVal), f.node, cfg, nil, depth+1)
	cfg.inDefault--
	return buf, err
}

// appendJSONDefaultUnion appends a union's value in a default as the branch
// that the binary default has. By its Go type alone, the "A" of an [enum,
// string] would be a string.
func appendJSONDefaultUnion(buf []byte, v reflect.Value, node *schemaNode, cfg *optConfig, depth int) ([]byte, error) {
	branch, val, err := pickedBranch(v.Interface(), node)
	if err != nil {
		return nil, fmt.Errorf("avro json: %w", err)
	}
	return appendUnionBranch(buf, reflect.ValueOf(val), node, node.branches[branch], cfg, nil, depth)
}

func appendAvroJSONRecord(buf []byte, v reflect.Value, node *schemaNode, cfg *optConfig, custom map[*schemaNode]*customWiring, depth int) ([]byte, error) {
	r, err := node.serRecord.open(v)
	if err != nil {
		return nil, err
	}
	buf = append(buf, '{')
	for i := range node.fields {
		f := &node.fields[i]
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = appendJSONString(buf, f.name)
		buf = append(buf, ':')
		fv, err := r.at(i)
		if err != nil {
			return nil, err
		}
		switch {
		case fv.IsValid():
			buf, err = appendAvroJSON(buf, fv, f.node, cfg, custom, depth+1)
		case f.hasDefault:
			buf, err = appendJSONFieldDefault(buf, node, i, cfg, depth)
		default:
			buf = append(buf, "null"...)
		}
		if err != nil {
			return nil, recordFieldError(v.Type(), f.name, err)
		}
	}
	return append(buf, '}'), nil
}

// appendUnionBranch appends v as branch, in {name: value} with cfg.tagged. A
// null is always bare, as in the spec. On an error you can try the next branch
// on your buf.
func appendUnionBranch(buf []byte, v reflect.Value, union, branch *schemaNode, cfg *optConfig, custom map[*schemaNode]*customWiring, depth int) ([]byte, error) {
	tagged := cfg.tagged && branch.kind != "null"
	if tagged {
		buf = append(buf, '{')
		buf = appendJSONString(buf, unionEmitTag(union, branch, cfg.tagLogical).text())
		buf = append(buf, ':')
	}
	items := cfg.zeroByteItems
	out, err := appendAvroJSON(buf, v, branch, cfg, custom, depth)
	if err != nil {
		// The caller can try another branch, which writes its own items.
		cfg.zeroByteItems = items
		return nil, err
	}
	if tagged {
		out = append(out, '}')
	}
	return out, nil
}

func appendAvroJSONUnion(buf []byte, v reflect.Value, node *schemaNode, cfg *optConfig, custom map[*schemaNode]*customWiring, depth int) ([]byte, error) {
	if cfg.inDefault > 0 {
		return appendJSONDefaultUnion(buf, v, node, cfg, depth)
	}
	// A nil takes the null branch however many branches there are, so a nil
	// []byte is not empty bytes, as in the binary encoder.
	if isNilValue(v) {
		if branch := unionBranchOfKind(node, "null"); branch != nil {
			return append(buf, "null"...), nil
		}
	}

	return node.tags.encode(buf, v, node.branches, depth, func(i int, v reflect.Value, depth int) ([]byte, error) {
		return appendUnionBranch(buf, v, node, node.branches[i], cfg, custom, depth)
	})
}

// tagName is a union tag: a branch's name or its logical qualifier. A named
// branch's tag is its fullname, which we build when we first write it.
type tagName struct {
	s    string      // the tag, where node is nil
	node *schemaNode // the named branch whose fullname is the tag
}

func (t tagName) text() string {
	if t.node != nil {
		return t.node.fullname()
	}
	return t.s
}

func (t tagName) key() nameKey {
	if t.node != nil {
		return t.node.name
	}
	return splitName(t.s)
}

// is reports whether s spells t.
func (t tagName) is(s string) bool {
	if t.node != nil {
		return t.node.name.is(s)
	}
	return s == t.s
}

func isTag(names []tagName, s string) bool {
	for _, t := range names {
		if t.is(s) {
			return true
		}
	}
	return false
}

// unionBranchName returns the tag of a branch: a named type's name, or the
// kind.
func unionBranchName(node *schemaNode) tagName {
	if isNamedKind(node.kind) {
		return tagName{node: node}
	}
	return tagName{s: node.kind}
}

// unionBranchNames returns a branch's name and its logical name,
// "<kind>.<logicalType>". A named fixed has its own name for both, as in goavro
// and Java.
func unionBranchNames(node *schemaNode) (standard, logical tagName) {
	standard = unionBranchName(node)
	// A standard with a node is a named type's.
	if node.logical != "" && standard.node == nil && !isComplexKind(node.kind) {
		logical = tagName{s: node.kind + "." + node.logical}
	} else {
		logical = standard
	}
	return standard, logical
}

// unionLogicalTagOwnedElsewhere reports whether ln, the logical name of branch
// i, is another branch's name, as the fullname "bytes.decimal" of a fixed can
// be. A decoder would take ln as that branch, so branch i writes its plain
// name.
func unionLogicalTagOwnedElsewhere(standard []tagName, i int, ln tagName) bool {
	for j, bn := range standard {
		if j != i && bn.key() == ln.key() {
			return true
		}
	}
	return false
}

// unionEmitTag returns the tag that we write for branch. The parse builds the
// logical ones, so that no value has to.
func unionEmitTag(union, branch *schemaNode, tagLogical bool) tagName {
	bn := unionBranchName(branch)
	if !tagLogical || branch.logical == "" || bn.node != nil {
		return bn // no primitive logical qualifier to look up
	}
	for i, b := range union.branches {
		if b == branch {
			return union.tags.emit[i]
		}
	}
	return bn
}

// unionTagTier is one rule by which a tag names a branch. fillUnionTagTables
// puts the names of every rule in the table that both encoders and the JSON
// decoder look a tag up in.
type unionTagTier struct {
	name string
	// guarded has a name that two branches could claim name neither.
	guarded bool
	// sep joins head and tail into the name.
	sep string
	// claim returns the name of b under this rule, as head+sep+tail, and
	// whether it has one. An empty name is a valid one with [WithLaxNames].
	claim func(b *schemaNode) (head, tail string, ok bool)
}

// tierClaim builds b's claim under tier. Parse-time only. A claim of head
// alone is head's own string, which unionNames numbers by its address.
func tierClaim(tier unionTagTier, b *schemaNode) (nameKey, bool) {
	if tier.name == unionTagTiers[0].name && isNamedKind(b.kind) {
		return b.name, true // the fullname, unbuilt
	}
	head, tail, ok := tier.claim(b)
	if !ok {
		return nameKey{}, false
	}
	if tier.sep == "" && tail == "" {
		return splitName(head), true
	}
	return splitName(head + tier.sep + tail), true
}

// unionTagTiers is the tag namespace, most specific first.
var unionTagTiers = []unionTagTier{
	{
		// This is a named type's fullname, or the kind. The parse refuses two
		// branches with the same one.
		name: "exact name",
		claim: func(b *schemaNode) (string, string, bool) {
			return unionBranchName(b).text(), "", true
		},
	},
	{
		// TagLogicalTypes writes this, and we take it for a named fixed too.
		// The kind and the logical type must both match, or a [long, {long,
		// timestamp-millis}] would take the wrong branch.
		name:    "logical qualifier",
		guarded: true,
		sep:     ".",
		claim: func(b *schemaNode) (string, string, bool) {
			if b.logical == "" {
				return "", "", false
			}
			switch b.kind {
			case "null", "boolean", "int", "long", "float", "double", "string", "bytes", "fixed":
				return b.kind, b.logical, true
			}
			return "", "", false
		},
	},
	{
		// This is a named type's name without its namespace, for JSON written
		// by hand. No other implementation writes or reads it.
		name:    "unqualified short name",
		guarded: true,
		claim: func(b *schemaNode) (string, string, bool) {
			if !isNamedKind(b.kind) {
				return "", "", false
			}
			return b.name.short, "", true
		},
	},
}

// findUnionBranch returns the branch that name names by the first of
// unionTagTiers that matches.
func findUnionBranch(union *schemaNode, name string) *schemaNode {
	if i, ok := union.tags.branchByName(name); ok {
		return union.branches[i]
	}
	return nil
}

// unionBranchOfKind returns the union's first branch of the given Avro kind, or
// nil. A node that is no union has none.
func unionBranchOfKind(union *schemaNode, kind string) *schemaNode {
	if union.tags != nil {
		if i, ok := union.tags.branchByKind(kind); ok {
			return union.branches[i]
		}
	}
	return nil
}

// parseSpecialFloat parses what Java takes, "NaN", "Infinity", "INF",
// "-Infinity", and "-INF", and Go's "Inf" and "-Inf". A lowercase one is an
// error everywhere, and an 'n' would start a null. decodeJSONFloat has goavro's
// null and +/-1e999.
func parseSpecialFloat(s string) (float64, error) {
	switch s {
	case "NaN":
		return math.NaN(), nil
	case "Infinity", "INF", "Inf":
		return math.Inf(1), nil
	case "-Infinity", "-INF", "-Inf":
		return math.Inf(-1), nil
	}
	return 0, fmt.Errorf("avro json: unknown float value %q", truncForError(s))
}

// jsonEscapeShort returns the byte after the backslash in the short escape of
// c, or 0 if c has none.
func jsonEscapeShort(c byte) byte {
	switch c {
	case '"', '\\':
		return c
	case '\b':
		return 'b'
	case '\t':
		return 't'
	case '\n':
		return 'n'
	case '\f':
		return 'f'
	case '\r':
		return 'r'
	}
	return 0
}

// appendAvroJSONBytes appends b as a string with one character for each byte,
// as in Java. A byte that is not printable ASCII is escaped.
func appendAvroJSONBytes(buf []byte, b []byte) []byte {
	buf = append(buf, '"')
	for _, c := range b {
		if esc := jsonEscapeShort(c); esc != 0 {
			buf = append(buf, '\\', esc)
		} else if c >= 0x20 && c <= 0x7E {
			buf = append(buf, c)
		} else {
			buf = append(buf, '\\', 'u', '0', '0', jsonHex[c>>4], jsonHex[c&0xf])
		}
	}
	return append(buf, '"')
}

const jsonHex = "0123456789abcdef"

// appendJSONString appends s as a JSON string.
func appendJSONString(buf []byte, s string) []byte {
	buf = append(buf, '"')
	for i := 0; i < len(s); {
		c := s[i]
		if c < utf8.RuneSelf {
			if esc := jsonEscapeShort(c); esc != 0 {
				buf = append(buf, '\\', esc)
			} else if c < 0x20 {
				buf = append(buf, '\\', 'u', '0', '0', jsonHex[c>>4], jsonHex[c&0xf])
			} else {
				buf = append(buf, c)
			}
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			// We write U+FFFD raw, since its escape would decode and then
			// encode as the raw one.
			buf = utf8.AppendRune(buf, utf8.RuneError)
			i++
			continue
		}
		// Escape U+2028 and U+2029 for JavaScript safety.
		if r == '\u2028' || r == '\u2029' {
			buf = append(buf, '\\', 'u', '2', '0', '2', jsonHex[byte(r)&0xf])
			i += size
			continue
		}
		buf = append(buf, s[i:i+size]...)
		i += size
	}
	return append(buf, '"')
}

// avroJSONBytesToBytes is the inverse of bytesToAvroJSONString.
func avroJSONBytesToBytes(s string) ([]byte, error) {
	// The JSON decoder has resolved the escapes, so each character is one byte.
	b := make([]byte, 0, len(s))
	for _, r := range s {
		if r > 255 {
			return nil, fmt.Errorf("avro json: bytes string contains code point U+%04X, max U+00FF", r)
		}
		b = append(b, byte(r))
	}
	return b, nil
}

// bytesToAvroJSONString returns b with one character for each byte. We write a
// []byte in Props and in a default this way, since the base64 of encoding/json
// would parse as other bytes.
func bytesToAvroJSONString(b []byte) string {
	var sb strings.Builder
	sb.Grow(len(b))
	for _, v := range b {
		sb.WriteRune(rune(v))
	}
	return sb.String()
}

// appendJSONFloat appends f, as "NaN" or an infinity's name, or as null or
// +/-1e999 with LinkedinFloats. A float64 past float32's range is an infinity
// when bits is 32, as in Java.
func appendJSONFloat(buf []byte, f float64, bits int, linkedin bool) []byte {
	if bits == 32 {
		f = float64(float32(f))
	}
	if math.IsNaN(f) {
		if linkedin {
			return append(buf, "null"...)
		}
		return append(buf, `"NaN"`...)
	}
	if math.IsInf(f, 1) {
		if linkedin {
			return append(buf, "1e999"...)
		}
		return append(buf, `"Infinity"`...)
	}
	if math.IsInf(f, -1) {
		if linkedin {
			return append(buf, "-1e999"...)
		}
		return append(buf, `"-Infinity"`...)
	}
	return strconv.AppendFloat(buf, f, 'g', -1, bits)
}
