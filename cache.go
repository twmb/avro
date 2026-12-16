package avro

import (
	"crypto/sha256"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/twmb/avro/internal/headertext"
)

func init() {
	headertext.Dangles = func(s any) bool { return s.(*Schema).danglingText }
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
// You can parse the same schema string more than once; we return the
// previously parsed result, so diamond dependencies (A->B->D, A->C->D) need
// no tracking on your side. Options that change what the string compiles to,
// custom types or [WithLaxNames], skip this deduplication and re-parse, since
// the string alone no longer identifies the result. We normalize JSON
// whitespace and key order when deduplicating, but not the Avro canonical
// form: schemas differing only in formatting dedupe, while differences in
// non-canonical fields like doc or aliases return a duplicate type error.
//
// Each returned [*Schema] is fully resolved and independent of the cache. A
// sub-schema is independent too: a node extracted from [Schema.Root] converts
// via [SchemaNode.Schema] with every cross-parse reference resolved, so you
// never need the cache again once Parse returns. The one exception is a schema
// that repeats a null-namespace type inside a namespace that has already
// defined its own type of that short name, since no schema text can name the
// null-namespace type there. Its [Schema.String] is the text you passed, which
// parses only through this cache, and SchemaNode.Schema of its Root tree
// returns an error. Encode, Decode, and Resolve work.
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
// The zero value is ready to use. A SchemaCache is safe for concurrent use.
type SchemaCache struct {
	mu    sync.Mutex
	named map[string]*namedType
	dedup map[[32]byte]*Schema
	// skipDedupParsed holds the schema strings this cache has parsed under
	// options that skip dedup: custom types or WithLaxNames. It answers one
	// question: may this string re-define a name the cache already holds? A
	// string the cache has compiled before under any option may; a new
	// string may not. We do not record which option, since nothing asks.
	skipDedupParsed map[[32]byte]bool
	// defs holds each registered named type's self-contained JSON
	// definition, all attributes included, keyed by fullname. A later Parse
	// referencing an earlier type splices the definition back in at the
	// first dangling reference; see inlineTreeDefs.
	defs map[string]any
}

// cacheNormalizeSchema re-marshals a schema string so two spellings of one
// schema, differing in whitespace or key order, share a dedup key. Only a
// schema that is exactly one JSON value normalizes: a decode that stopped at
// the first value would accept trailing content that Parse rejects, so
// anything with trailing content comes back untouched for parse to refuse.
func cacheNormalizeSchema(schema string) string {
	v, err := decodeSchemaAnyStrict(schema)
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
		c.named = make(map[string]*namedType)
		c.dedup = make(map[[32]byte]*Schema)
		c.skipDedupParsed = make(map[[32]byte]bool)
		c.defs = make(map[string]any)
	}

	schema = cacheNormalizeSchema(schema)
	// Clone the cache's map so a failed parse doesn't corrupt the cache.
	cloned := maps.Clone(c.named)
	b := &builder{
		named:      cloned,
		building:   make(map[*schemaNode]struct{}),
		sites:      make(map[*schemaNode][]*schemaNode),
		definedSet: make(map[*namedType]bool),
		minBytes:   newMinBytesWalk(),
	}
	applySchemaOpts(b, opts)
	hasCustomTypes := len(b.customTypes) > 0
	// WithLaxNames changes what a schema string compiles to, so a lax parse
	// skips dedup the way a custom-type parse does. Otherwise a lax-then-strict
	// sequence would hand the strict caller the cached lax schema, and a
	// strict-then-lax sequence would ignore the option.
	hasLaxNames := b.checkName != nil
	skipDedup := hasCustomTypes || hasLaxNames

	h := sha256.Sum256([]byte(schema))
	if !skipDedup {
		if s, ok := c.dedup[h]; ok {
			return s, nil
		}
	}

	// cachedNames marks every name inherited from the cache. It cannot by
	// itself tell an inherited reference from a name this parse re-defines,
	// since a re-registered name is in both, so
	// rejectCachedRefIfCustomTypeWouldMatch keys "defined this parse" on
	// definedSet and reads cachedNames only to recognize a cross-parse
	// reference. We populate it for every parse with inherited names: the
	// cross-parse custom-boundary guard must fire even for a plain parse that
	// references a custom-built cached type.
	if len(cloned) > 0 {
		b.cachedNames = make(map[string]bool, len(cloned))
		for name := range cloned {
			b.cachedNames[name] = true
		}
	}
	// allowReRegister lets a parse re-define an inherited name, granted only
	// when the cache has already seen this exact schema string: such a
	// re-parse re-registers the names it defined itself, which is not a
	// conflict. A new string re-defining an inherited name still errors,
	// custom mode included.
	b.allowReRegister = c.dedup[h] != nil || c.skipDedupParsed[h]

	s, err := parse(schema, b)
	if err != nil {
		return nil, err
	}

	// A parse referencing a type from a prior cache Parse resolves it in the
	// node tree but leaves a bare reference in the JSON forms, so
	// Canonical/Fingerprint/Root/String would not be self-contained. We
	// splice the inherited definitions into the original JSON, preserving
	// attributes the node tree never stored (doc, order, field props), and
	// rebuild the metadata forms from that cache-lessly. The encode/decode
	// path is untouched.
	//
	// The trigger is "inlineTreeDefs spliced something", not "s.full does not
	// re-parse cache-lessly": a bare reference to an inherited type can
	// re-parse cleanly by forward-binding to a same-named type defined later
	// in this schema. Binding is eager, so the wire codec holds the inherited
	// type, and the metadata would then describe a different schema.
	//
	// We adopt the rebuild only when it compiles to the codec's types. A
	// reference with no spelling that binds its type, or a rebuild that
	// binds any reference elsewhere, keeps the original text, whose
	// references dangle.
	selfContained := s.full
	if len(cloned) > 0 {
		if tree, terr := unmarshalAnyPreservePrecision(s.full); terr == nil {
			sp := &cacheSplice{defs: c.defs, named: b.named, seen: make(map[string]bool)}
			tree = sp.inlineTreeDefs(tree, s.node, "")
			if sp.spliced {
				s.danglingText = true // until we adopt the rebuild below
				if marshaled, merr := json.Marshal(tree); merr == nil {
					s2, rerr := Parse(string(marshaled), opts...)
					if rerr != nil {
						// The spliced form may carry a name an inherited type
						// was defined with under WithLaxNames, which this
						// call's opts reject. Retry with the accept-everything
						// validator, appended last so it wins over any user
						// fn. Every spliced name was validated by the parse
						// that defined it, and names pass through verbatim.
						laxOpts := make([]SchemaOpt, len(opts)+1)
						copy(laxOpts, opts)
						laxOpts[len(opts)] = internalReparseNames
						s2, rerr = Parse(string(marshaled), laxOpts...)
					}
					if rerr == nil && sameCompiledTypes(s.node, s2.node, sameLogical, make(map[[2]*schemaNode]bool)) {
						selfContained = s2.full
						// Adopting s2's canonical form also adopts its SOE
						// header: it is hashed from c on first use, and
						// nothing has used this schema yet.
						s.c = s2.c
						s.full = s2.full
						s.danglingText = false
					}
				}
			}
		}
	}

	// Record this parse's named-type definitions (from the self-contained form,
	// so each captured definition has its own transitive references spliced in)
	// for future cross-parse references.
	if tree, terr := unmarshalAnyPreservePrecision(selfContained); terr == nil {
		collectTreeDefs(tree, "", func(fn string, def any) {
			if _, ok := c.defs[fn]; !ok {
				// Store with the namespace made explicit so the definition
				// resolves to the same fullname wherever it is later spliced,
				// regardless of the enclosing namespace at the reference site.
				c.defs[fn] = defWithExplicitNamespace(def, fn)
			}
		})
	}

	// Named types are safe to cache unconditionally: applyCustomTypes
	// wraps b.ser/b.deser without mutating the node's ser/deser, so
	// cached named type nodes keep their unwrapped functions.
	c.named = b.named
	// The condition that decided whether to consult dedup decides which side
	// to record on.
	if skipDedup {
		c.skipDedupParsed[h] = true
	} else {
		c.dedup[h] = s
	}
	return s, nil
}

// --- cross-parse self-containment (SchemaCache.defs) ---
//
// The helpers below splice each cache-inherited definition back into the
// schema JSON at its first reference, so Canonical/Fingerprint/Root/String
// stay self-contained with every original attribute. They work on the
// generic JSON tree, a lossless round-trip via
// unmarshalAnyPreservePrecision + json.Marshal, tracking namespace scope.
// The splice walks the parse's compiled types alongside the tree, so each
// reference names the type the parse bound it to.

// avroNamedRef reports whether typ, the "type" value of an object, names a
// type rather than a kind: {"type":"Node"} references Node, and
// {"type":"array"} declares an array. No object declares a union, so
// {"type":"union"} references a type named "union", as in Java.
func avroNamedRef(typ string) bool {
	return !isComplexKind(typ) && avroBareRef(typ)
}

// avroBareRef reports whether typ, a bare string schema, names a type. Every
// string but a primitive's name does, a complex kind's name included, as the
// parser reads it.
func avroBareRef(typ string) bool {
	_, prim := serPrimitive[typ]
	return typ != "" && !prim
}

// treeScope resolves a raw named-type object's fullname and the namespace
// in scope inside it, by resolveScope over the "name" and "namespace" keys
// read by exact name, as the parser reads them.
func treeScope(obj map[string]any, enclosingNS string) (fullname, ns string) {
	name, _ := obj["name"].(string)
	nsAttr, hasNS := obj["namespace"].(string)
	return resolveScope(name, nsAttr, hasNS, enclosingNS)
}

func nodeFullnameTree(obj map[string]any, enclosingNS string) string {
	fullname, _ := treeScope(obj, enclosingNS)
	return fullname
}

// collectTreeDefs calls visit for every named-type definition in the tree
// with its resolved fullname, tracking namespace scope through
// walkNodeChildren so every definition is collected where the parser
// registers it. We fire for every named kind, "name" key or not: the parser
// registers a fullname even with no name key (fullname "ns.") and scopes
// children by the namespace attribute regardless. Gating on the name key
// would misfile nested defs, and a later reference would splice a stale def
// over its own. The "" fullname is collected but inert, since no reference
// can spell it.
func collectTreeDefs(node any, ns string, visit func(fullname string, def any)) {
	switch v := node.(type) {
	case []any:
		for _, b := range v {
			collectTreeDefs(b, ns, visit)
		}
	case map[string]any:
		if typ, _ := v["type"].(string); isNamedKind(typ) {
			visit(nodeFullnameTree(v, ns), v)
		}
		walkNodeChildren(v, nodeChildScope(v, ns), nodeChildVisitor{
			field: func(_ int, fo map[string]any, typeKey, scope string) {
				collectTreeDefs(liftFieldLogicalOntoDef(fo, fo[typeKey]), scope, visit)
			},
			flatField: func(_ int, fo map[string]any, kind, scope string) {
				collectTreeDefs(flatLiftTypeMap(fo, kind), scope, visit)
			},
			items:  func(key, scope string) { collectTreeDefs(v[key], scope, visit) },
			values: func(key, scope string) { collectTreeDefs(v[key], scope, visit) },
		})
	}
}

// liftFieldLogicalOntoDef returns tv, the type of the record field fo, with
// a copy of the named-type definition that the field-level lift targets in
// place of that definition, the lifted logicalType, precision, and scale
// written on the copy. A later Parse splices a stored definition in place of
// a reference, where nothing lifts, so the definition must carry the logical
// type we encode and decode it with. When the field lifts nothing onto a
// definition, we return tv as is.
func liftFieldLogicalOntoDef(fo map[string]any, tv any) any {
	branch, target, ok := fieldLogicalLift(fo, tv)
	if !ok {
		return tv
	}
	def, _ := tv.(map[string]any)
	union, isUnion := tv.([]any)
	if isUnion {
		def, _ = union[branch].(map[string]any)
	}
	if typ, _ := def["type"].(string); !isNamedKind(typ) {
		return tv
	}
	def = maps.Clone(def)
	def["logicalType"] = target.Logical
	if target.Precision != nil {
		def["precision"] = *target.Precision
	}
	if target.Scale != nil {
		def["scale"] = *target.Scale
	}
	if !isUnion {
		return def
	}
	union = slices.Clone(union)
	union[branch] = def
	return union
}

// cacheSplice is one SchemaCache.Parse's splice of cache-inherited
// definitions into the schema text, which the parse rebuilds its metadata
// from.
type cacheSplice struct {
	defs map[string]any // the cache's definitions, by fullname
	// named holds every type the parse knows. A definition in the text, as
	// written or spliced, has one of these fullnames.
	named map[string]*namedType
	// seen holds the fullnames the rebuild Parse has registered when it
	// reaches the walk's position.
	seen map[string]bool
	// spliced is set once we write a definition in place of a reference.
	spliced bool
	// inDef counts the cached definitions we are inside. There, we copy each
	// map and slice as we enter it, so that we never write to defs, and we
	// copy no subtree that the walk replaces with a reference.
	inDef int
}

// inlineTreeDefs splices cache-inherited definitions into v, the schema text
// at a position in namespace ns, and returns the result. node is the type the
// parse compiled at that position, and we walk the two in step. At each
// reference, node is the type the parse bound it to, and ref decides what we
// write there.
//
// The walk also dedupes definitions: two inherited references sharing a
// transitive type would each carry that type's definition, which the
// rebuild Parse rejects as a duplicate, so a second definition is rewritten
// to a reference to the first.
func (sp *cacheSplice) inlineTreeDefs(v any, node *schemaNode, ns string) any {
	switch t := v.(type) {
	case string:
		if !avroBareRef(t) {
			return t
		}
		return sp.ref(t, node, ns)
	case []any:
		if sp.inDef > 0 {
			t = slices.Clone(t)
		}
		for i := range t {
			t[i] = sp.inlineTreeDefs(t[i], wireBranch(node, i), ns)
		}
		return t
	case map[string]any:
		if sp.inDef > 0 {
			t = maps.Clone(t)
		}
		// A wrapped name reference, {"type":"X"} plus optional non-structural
		// keys, is the bare "X" plus its props. Recursing into the "type"
		// value would emit {"type":{X-def}} when X splices, which the rebuild
		// Parse rejects. So when X splices, the definition replaces the
		// wrapper and the wrapper's props ride on it, the definition winning
		// collisions; reserved usage-site attributes do not survive, as in
		// Java. When X stays a reference, a sole-key wrapper collapses to the
		// bare spelling so String() matches its bare-spelled twin, and a
		// props-carrying wrapper keeps its shape.
		if ref, ok := t["type"].(string); ok && avroNamedRef(ref) {
			resolved := sp.ref(ref, node, ns)
			if def, isMap := resolved.(map[string]any); isMap {
				defTyp, _ := def["type"].(string)
				defLogical, _ := def["logicalType"].(string)
				for k, wv := range t {
					if schemaReservedKeyForObject(k, wv, defTyp, defLogical, strayPresence(k, wv)) {
						continue
					}
					if _, has := def[k]; has {
						continue
					}
					def[k] = wv
				}
				return def
			}
			if len(t) == 1 {
				return resolved
			}
			t["type"] = resolved
			return t
		}
		// Register this node's own name before walking its children, as the
		// parser does, so a later sibling or descendant sees it. A name
		// already defined here is a second definition inside another spliced
		// subtree (the diamond A->{B,C}->D, or a nested type referenced
		// before its container); the JSON keeps the first definition and
		// references it thereafter, as Java's toString does.
		if typ, _ := t["type"].(string); isNamedKind(typ) {
			fullname := nodeFullnameTree(t, ns)
			if ref, ok := dupDefRef(fullname, ns, sp.seen); ok {
				return ref
			}
			sp.seen[fullname] = true
		}
		sp.inlineNodeChildren(t, node, ns)
		return t
	}
	return v
}

// ref returns what we write for the reference spelled ref, at a position in
// namespace ns, that the parse bound to node. When the cache holds node's
// definition and the text does not define node yet, we write the definition.
// Otherwise we keep ref where the rebuild Parse binds it to node, and write
// node's fullname when node has a namespace. A null-namespace type whose
// short name binds another type here has no spelling, so we keep ref, and the
// rebuild does not compile to the parse's types.
func (sp *cacheSplice) ref(ref string, node *schemaNode, ns string) any {
	// With no compiled named type here, we cannot tell what the parse bound.
	if node == nil || !isNamedKind(node.kind) {
		return ref
	}
	fullname := node.name
	if !sp.seen[fullname] {
		if def, ok := sp.defs[fullname]; ok {
			sp.spliced = true
			sp.inDef++
			defer func() { sp.inDef-- }()
			return sp.inlineTreeDefs(def, node, ns)
		}
	}
	if sp.binds(ref, fullname, ns) {
		return ref
	}
	if strings.Contains(fullname, ".") {
		return fullname
	}
	return ref
}

// binds reports whether the rebuild Parse binds ref, at a position in
// namespace ns, to fullname. The parser binds the first of ref's keys that it
// has read by then. With none read, it binds the first key that the text
// defines anywhere. The text may define any key in sp.named after this
// position, so when such a key comes before fullname, binds returns false.
func (sp *cacheSplice) binds(ref, fullname, ns string) bool {
	var keys [2]string
	refKeys := scopedRefKeys(&keys, ref, ns)
	for _, k := range refKeys {
		if sp.seen[k] {
			return k == fullname
		}
	}
	for _, k := range refKeys {
		if k == fullname {
			return true
		}
		if sp.named[k] != nil {
			return false
		}
	}
	return false
}

// inlineNodeChildren splices inherited references at each child position of v
// that walkNodeChildren visits (a record field's type, array items, and map
// values), with node's compiled child there. A flat-form field recurses in
// place, since the field object carries the lifted type's structural keys. A
// flat named field opens its own namespace scope and, when it re-defines an
// already-seen name, is rewritten to the normal-form reference field, since a
// field object cannot be replaced by a bare string.
func (sp *cacheSplice) inlineNodeChildren(v map[string]any, node *schemaNode, ns string) {
	if fs, ok := v["fields"].([]any); ok && sp.inDef > 0 {
		fs = slices.Clone(fs)
		for i, f := range fs {
			if fo, ok := f.(map[string]any); ok {
				fs[i] = maps.Clone(fo)
			}
		}
		v["fields"] = fs
	}
	walkNodeChildren(v, nodeChildScope(v, ns), nodeChildVisitor{
		field: func(i int, fo map[string]any, typeKey, scope string) {
			_, _, lifted := fieldLogicalLift(fo, fo[typeKey])
			fo[typeKey] = sp.inlineTreeDefs(fo[typeKey], wireFieldNode(node, i), scope)
			// A definition written in place of a reference, bare or wrapped,
			// would take the field's logicalType, precision, and scale on
			// parse, where the reference took nothing, so they go, as in
			// unliftFieldType.
			if _, _, ok := fieldLogicalLift(fo, fo[typeKey]); ok && !lifted {
				delete(fo, "logicalType")
				delete(fo, "precision")
				delete(fo, "scale")
			}
		},
		flatField: func(i int, fo map[string]any, kind, scope string) {
			if isNamedKind(kind) {
				fullname := nodeFullnameTree(fo, scope)
				if ref, ok := dupDefRef(fullname, scope, sp.seen); ok {
					rewriteFlatFieldToRef(fo, ref)
					return
				}
				sp.seen[fullname] = true
			}
			sp.inlineNodeChildren(fo, wireFieldNode(node, i), scope)
		},
		items: func(key, scope string) {
			v[key] = sp.inlineTreeDefs(v[key], wireItems(node), scope)
		},
		values: func(key, scope string) {
			v[key] = sp.inlineTreeDefs(v[key], wireValues(node), scope)
		},
	})
}

// sameCompiledTypes reports whether a and b, two compiled schemas, describe
// the same types: each pair of nodes has the same kind, fullname, size,
// symbols, and field names in the same order, logical accepts their logical
// types, and their children pair up alike. seen holds the pairs compared so
// far, so a cycle ends.
func sameCompiledTypes(a, b *schemaNode, logical func(a, b *schemaNode) bool, seen map[[2]*schemaNode]bool) bool {
	if a == nil || b == nil {
		return a == b
	}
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

// dupDefRef returns the reference spelling that replaces a second definition
// of fullname at a position whose enclosing namespace is ns, or ("", false)
// to leave the duplicate in place, in which case the rebuild Parse fails and
// the metadata falls back to the dangling original rather than describing a
// different schema than the wire codec.
//
// A dotted fullname is an exact lookup on re-parse. A null-namespace name
// has only its bare short name, which the parser binds
// enclosing-namespace-first, so it is safe unless an earlier definition of
// the same short name qualified by the enclosing namespace would capture it.
// Avro has no absolute-reference syntax for that case, and Java's toString
// shares the limitation.
func dupDefRef(fullname, ns string, seen map[string]bool) (string, bool) {
	// The "" fullname (a keyless definition with no namespace in scope) has
	// no reference spelling, since avroBareRef rejects the empty string.
	if fullname == "" || !seen[fullname] {
		return "", false
	}
	if strings.Contains(fullname, ".") {
		return fullname, true
	}
	if ns == "" || !seen[ns+"."+fullname] {
		return fullname, true
	}
	return "", false
}

// rewriteFlatFieldToRef converts a flat-form field that re-defines an
// already-defined named type into the normal-form field whose "type" is a
// name reference. We keep exactly the keys liftFlatFieldType treats as
// field-only: name, default, order, aliases. Everything else belongs to the
// type and rides on its first definition.
func rewriteFlatFieldToRef(fo map[string]any, ref string) {
	for k := range fo {
		switch k {
		case "name", "default", "order", "aliases", "type":
		default:
			delete(fo, k)
		}
	}
	fo["type"] = ref
}

// defWithExplicitNamespace copies a named-type definition and makes its
// namespace explicit from the resolved fullname: "name" becomes the short
// name and "namespace" the resolved namespace, "" for the null namespace.
// Otherwise a definition relying on an inherited namespace would re-inherit
// whatever schema it is later spliced into (a.b.Inner becoming c.d.Inner).
// Only the top level is rewritten, so nested types resolve against this
// namespace or keep their own. The copy shares everything below the top level
// with def, since a full copy per definition would grow with the square of
// how deep definitions nest, and a splice copies the definition before it
// writes.
func defWithExplicitNamespace(def any, fullname string) any {
	obj, ok := def.(map[string]any)
	if !ok {
		return def
	}
	obj = maps.Clone(obj)
	obj["name"] = unqualified(fullname)
	obj["namespace"] = namespaceOf(fullname)
	return obj
}
