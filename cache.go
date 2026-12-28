package avro

import (
	"crypto/sha256"
	"encoding/json"
	"maps"
	"slices"
	"sync"

	"github.com/twmb/avro/internal/headertext"
)

func init() {
	headertext.Dangles = func(s any) bool { return s.(*Schema).textDefines != nil }
	headertext.Parsed = func(s any) bool { return s.(*Schema).parsed }
	headertext.Describes = func(text, s any) bool {
		return sameCompiledTypes(text.(*Schema).node, s.(*Schema).node, sameHeaderLogical, make(map[[2]*schemaNode]bool))
	}
}

// SchemaCache accumulates named types across multiple [SchemaCache.Parse]
// calls, so that a schema can reference types defined in previously parsed
// schemas, as a schema registry's inter-schema references require.
//
// Parse schemas in dependency order: a referenced type must be parsed before
// the schemas that reference it.
//
// You can parse the same schema string more than once; we return the previously
// parsed result, so diamond dependencies (A->B->D, A->C->D) need no tracking on
// your side. Options that change what the string compiles to, custom types or
// [WithLaxNames], skip this deduplication and re-parse, since the string alone
// no longer identifies the result. A re-parse binds each reference as the
// string's first parse did. We normalize JSON whitespace and key order when
// deduplicating, but not the Avro canonical form: schemas differing only in
// formatting dedupe, while differences in non-canonical fields like doc or
// aliases return a duplicate type error.
//
// Each returned [*Schema] is fully resolved and independent of the cache. A
// sub-schema is independent too: a node extracted from [Schema.Root] converts
// via [SchemaNode.Schema] with every cross-parse reference resolved, so you
// never need the cache again once Parse returns. Where a schema repeats a
// null-namespace type inside a namespace that has already defined its own type
// of that short name, [Schema.String] writes a leading dot before the short
// name, as ".T" for a type T. [Parse] and Java 1.11 read a leading dot, and
// Java 1.12 and fastavro do not.
//
// Note that if a type is defined with [WithLaxNames], you must pass
// WithLaxNames to every later Parse that references that type. A schema
// containing a lax name does not parse without WithLaxNames, with or without a
// cache, so re-parsing the referencing schema's [Schema.String] or
// [Schema.Canonical] output also needs WithLaxNames. [Schema.Encode] and
// [Schema.Decode] are unaffected.
//
// Note that a cached type keeps the custom types of the Parse that defined
// it: inside the type, values encode and decode with those custom types,
// even when a later Parse that references the type registers others.
// Parse returns an error when only one of the two Parses registers a custom
// type that matches inside the type. Register the same custom types on every
// Parse that shares types.
//
// Note that a name has one definition in a cache. A schema registry has many
// versions of one type, so use a cache for a schema and the schemas it
// references, and not one for the whole registry.
//
// The zero value is ready to use. A SchemaCache is safe for concurrent use.
type SchemaCache struct {
	mu    sync.Mutex
	named *nameTable[*namedType]
	dedup map[[32]byte]*Schema
	// registered counts the names registered, for namedType.seq.
	registered int
	// hideFrom has, for each schema string this cache has parsed, the seq of
	// the first name registered by or after the string's first parse.
	hideFrom map[[32]byte]int
}

// cacheNormalizeSchema returns schema with its whitespace and key order
// normalized, for the dedup key. A schema that does not decode comes back as it
// is, for the parse to refuse.
func cacheNormalizeSchema(schema string) string {
	v, err := decodeSchemaAny(schema)
	if err != nil {
		return schema
	}
	normalized, err := json.Marshal(v)
	if err != nil {
		return schema
	}
	return string(normalized)
}

// Parse parses a schema string, registering any named types (records, enums,
// fixed) in the cache. Named types from previous Parse calls are available
// for reference resolution. On failure we do not modify the cache.
func (c *SchemaCache) Parse(schema string, opts ...SchemaOpt) (*Schema, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.named == nil {
		c.named = &nameTable[*namedType]{fixed: true}
		c.dedup = make(map[[32]byte]*Schema)
		c.hideFrom = make(map[[32]byte]int)
	}
	// c.named.seen is for this parse alone.
	defer func() { c.named.seen = nil }()

	schema = cacheNormalizeSchema(schema)
	// b has names of its own until the parse succeeds.
	b := newBuilder(opts)
	b.cached = c.named
	hasCustomTypes := len(b.customTypes) > 0
	// WithLaxNames changes what a string compiles to, as a custom type does. A
	// strict parse must not get the lax schema, nor a lax one the strict.
	hasLaxNames := b.checkName != nil
	skipDedup := hasCustomTypes || hasLaxNames

	h := sha256.Sum256([]byte(schema))
	if !skipDedup {
		if s, ok := c.dedup[h]; ok {
			return s, nil
		}
	}

	b.hideFrom = c.hideFrom[h]

	s, err := parse(schema, b)
	if err != nil {
		return nil, err
	}

	// Where the text references types of earlier parses, we write their
	// definitions into it, so that s.full parses alone. We ask whether the
	// splice wrote one, and not whether the text parses alone, since a
	// reference could then bind a type that the text defines later. If the new
	// text does not parse, or binds another type, the original stays.
	defs := b.named // of the text that s keeps
	if !c.named.empty() {
		sp := &cacheSplice{b: b, seen: new(nameTable[bool])}
		tree := sp.spliceSchema(b.tree, s.node, "")
		if sp.spliced {
			s.textDefines = make(map[nameKey]bool) // until we adopt the rebuild below
			for k := range b.named.all() {
				s.textDefines[k] = true
			}
			if text, err := json.Marshal(normalizeJSONValue(tree)); err == nil {
				rb := newBuilder(opts)
				s2, err := parse(string(text), rb)
				if err != nil {
					// An earlier parse with WithLaxNames can have defined names
					// that opts refuse. Every name here is checked already, so
					// we take them all.
					rb = newBuilder(append(slices.Clip(opts), internalReparseNames))
					s2, err = parse(string(text), rb)
				}
				if err == nil && sameCompiledTypes(s.node, s2.node, sameLogical, make(map[[2]*schemaNode]bool)) {
					s.full, s.textDefines = s2.full, nil
					defs = rb.named
				}
			}
		}
	}

	// applyCustomTypes wraps a type's functions and does not change the node,
	// so the cache has them without custom types. A name defined again by the
	// same string keeps its first definition.
	if _, ok := c.hideFrom[h]; !ok {
		c.hideFrom[h] = c.registered + 1
	}
	for k, nt := range b.named.all() {
		if old := c.named.get(k); old != nil {
			nt.seq, nt.def = old.seq, old.def
		} else {
			c.registered++
			nt.seq, nt.def = c.registered, defs.get(k).def
		}
		c.named.set(k, nt)
	}
	if !skipDedup {
		c.dedup[h] = s
	}
	return s, nil
}

// cacheSplice writes the schema of one Parse as JSON, with each earlier type's
// definition at its first reference. It writes the parse tree, since the
// compiled types lack docs, orders, and properties, and walks the compiled
// types beside it, since they know what a reference binds.
type cacheSplice struct {
	b *builder // the parse's
	// seen has the names that a parse of our text would have registered so far.
	seen    *nameTable[bool]
	spliced bool
}

// spliceSchema returns the JSON of s, in namespace ns, which the parse compiled
// to node. A second definition of a type, which two earlier types can both
// have, becomes a reference, as in Java's toString.
func (sp *cacheSplice) spliceSchema(s *aschema, node *schemaNode, ns string) any {
	if s.union != nil {
		list := make([]any, len(s.union))
		for i := range s.union {
			list[i] = sp.spliceSchema(&s.union[i], node.branches[i], ns)
		}
		return list
	}
	o := s.object
	named := o != nil && isNamedKind(o.Type)
	switch {
	case isNamedKind(node.kind) && !named:
		return sp.ref(s, node, ns)
	case o == nil:
		return s.primitive
	case o.m == nil:
		return o.Type // a primitive that a field's logicalType lifted onto
	case named:
		// The parser registers a name before it reads the type's children.
		// Nothing can refer to the "" fullname, so a second one stays, and
		// the rebuild Parse fails.
		if o.key != (nameKey{}) && sp.seen.get(o.key) {
			return sp.name(node.fullname(), node, ns)
		}
		sp.seen.set(o.key, true)
		ns = o.key.ns
	}
	m := maps.Clone(o.m)
	switch {
	case isRecordKind(o.Type):
		fields := make([]any, len(o.Fields))
		for i := range o.Fields {
			fields[i] = sp.spliceField(&o.Fields[i], node.fields[i].node, ns)
		}
		m["fields"] = fields
	case o.Type == "array":
		m["items"] = sp.spliceSchema(o.Items, node.items, ns)
	case o.Type == "map":
		m["values"] = sp.spliceSchema(o.Values, node.values, ns)
	}
	return m
}

// spliceField returns the JSON of the field f, whose type compiled to node.
func (sp *cacheSplice) spliceField(f *afield, node *schemaNode, ns string) any {
	m := maps.Clone(f.m)
	if f.Logical != "" && f.liftTarget() == nil {
		// A parse would lift the field's logicalType onto a definition that we
		// write in place of a reference, and the reference took nothing.
		at := node
		if _, branch := f.Type.liftAt(); branch >= 0 {
			at = node.branches[branch]
		}
		if sp.def(at) != nil {
			maps.DeleteFunc(m, isLiftKey)
		}
	}
	t := sp.spliceSchema(f.Type, node, ns)
	if def, ok := t.(map[string]any); ok && f.flat {
		maps.Copy(m, def)
		return m
	}
	if f.flat { // a second definition: the keys that define the type go
		for k := range f.Type.object.m {
			if k != "name" {
				delete(m, k)
			}
		}
	}
	m["type"] = t
	return m
}

// def returns the definition that we write in place of a reference to node, or
// nil where the reference stays.
func (sp *cacheSplice) def(node *schemaNode) *aobject {
	if nt := sp.b.inherited(node.name); nt != nil && isNamedKind(node.kind) && !sp.seen.get(node.name) {
		return nt.def
	}
	return nil
}

// ref returns the JSON of the reference s, in namespace ns, to node: "X", or
// {"type":"X"} with properties, or node's definition. The definition takes the
// properties of s that it lacks, but not its doc or aliases, as in Java.
func (sp *cacheSplice) ref(s *aschema, node *schemaNode, ns string) any {
	ref, props := s.primitive, map[string]any(nil)
	if s.object != nil {
		ref, props = s.object.Type, s.object.m
	}
	def := sp.def(node)
	if def == nil {
		if ref = sp.name(ref, node, ns); len(props) <= 1 {
			return ref
		}
		m := maps.Clone(props)
		m["type"] = ref
		return m
	}
	sp.spliced = true
	m := sp.spliceSchema(&aschema{object: def}, node, ns).(map[string]any)
	// We always write the namespace, "" too, or the definition would take ns.
	m["name"], m["namespace"] = def.key.short, def.key.ns
	if def.lifted {
		// The logical type is that of the field around def, which is not here.
		m["logicalType"] = def.rootLogical
		if def.Precision != nil {
			m["precision"] = *def.Precision
		}
		if def.Scale != nil {
			m["scale"] = *def.Scale
		}
	}
	for k, v := range props {
		if _, has := m[k]; !has && !schemaReservedKeyForObject(k, v, def.Type, def.rootLogical, strayPresence(k, normalizeJSONValue(v))) {
			m[k] = v
		}
	}
	return m
}

// name returns ref if a parse of our text, in namespace ns, would bind it to
// node, and else node's fullname. For a node with no namespace, that starts
// with a dot, which Parse reads. Java 1.12 does not, but nothing else can
// reference such a type from a namespace that has one of the same short name.
//
// A parse binds the first name that it has read, or else the first that the
// text defines anywhere, which can be any name of sp.b after here.
func (sp *cacheSplice) name(ref string, node *schemaNode, ns string) string {
	k, _, ok := sp.seen.lookupKey(ref, ns)
	if !ok {
		k, _ = sp.b.resolveNamedRef(ref, ns)
	}
	switch {
	case sp.seen.same(k, node.name):
		return ref
	case node.name.ns != "":
		return node.fullname()
	}
	return "." + node.name.short
}

// sameCompiledTypes reports whether a and b are the same types: their kinds,
// names, sizes, symbols, field names, and children are equal, and logical
// accepts their logical types. seen has the pairs so far, so that a cycle ends.
func sameCompiledTypes(a, b *schemaNode, logical func(a, b *schemaNode) bool, seen map[[2]*schemaNode]bool) bool {
	if a == nil || b == nil {
		return a == b
	}
	a, b = a.def(), b.def()
	pair := [2]*schemaNode{a, b}
	if seen[pair] {
		return true
	}
	seen[pair] = true
	if a.kind != b.kind || a.name != b.name || a.size != b.size || !logical(a, b) || !slices.Equal(a.symbols, b.symbols) ||
		len(a.fields) != len(b.fields) || len(a.branches) != len(b.branches) {
		return false
	}
	for i := range a.fields {
		if a.fields[i].name != b.fields[i].name || !sameCompiledTypes(a.fields[i].node, b.fields[i].node, logical, seen) {
			return false
		}
	}
	for i := range a.branches {
		if !sameCompiledTypes(a.branches[i], b.branches[i], logical, seen) {
			return false
		}
	}
	return sameCompiledTypes(a.items, b.items, logical, seen) && sameCompiledTypes(a.values, b.values, logical, seen)
}

func sameLogical(a, b *schemaNode) bool {
	return a.logical == b.logical && a.precision == b.precision && a.scale == b.scale
}

// sameHeaderLogical reports whether a header with a's logical type describes
// b. The header may leave the logical type out, as the canonical form does.
func sameHeaderLogical(a, b *schemaNode) bool {
	return a.logical == "" || sameLogical(a, b)
}
