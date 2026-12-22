package avro

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"reflect"
	"slices"
	"strings"
)

// SchemaOpt configures schema construction via [Parse], [SchemaCache.Parse],
// or [SchemaFor]. We ignore an option that does not apply.
type SchemaOpt interface{ schemaOpt() }

type schemaOpts struct {
	namespace string
	name      string
	lax       bool // WithLaxNames may allow the name of a generic Go type

	// inherited is the namespace that a type with no namespace attribute
	// takes in the record we are inferring: that of the record's dotted name,
	// or else namespace, or else what the record itself inherits.
	inherited string

	// top is whether we are inferring T, or the type that a pointer T points
	// to: the type that WithName names and that SchemaFor's own errors
	// describe.
	top bool

	// inRecord is whether a record is around the type we are inferring.
	// fixedNamespace reads it to pick a fixed's namespace.
	inRecord bool

	// standIns holds nodes of CustomType Schemas that SchemaFor writes as
	// stand-ins, for dedupNamedTypes to put back.
	standIns *standIns
}

// standIns are the nodes that renderCustomSchemaTree writes as a stand-in: a
// union node with Props and no Branches, which names a type where another
// CustomType defines one, and otherwise drops its Props, as Schema does. The
// stand-in is an object with the key key, whose value indexes nodes. Inside a
// definition that stays out of home, the node's Type is behind nameMark, so
// that it follows a type named union that moves to home.
type standIns struct {
	key   string
	nodes []*SchemaNode
	home  string // the namespace that null-namespace types take; see deduper.home

	// kept has the short names that a CustomType's Schema defines in home
	// itself. resolve reads it, since no null-namespace type moves to these.
	kept map[string]bool

	// pending are copies of a named type in a CustomType's Schema that we
	// found equal while such a union node in them was an empty union. We
	// compare them again once we know every name the whole tree defines.
	pending []pendingRepeat
}

// pendingRepeat is a compareRepeat call to make again: prev, with the lift
// on it, and the repeat r of it.
type pendingRepeat struct {
	prev     *SchemaNode
	prevLift map[string]any
	r        repeat
}

func newStandIns() *standIns {
	s := new(standIns)
	s.key = fmt.Sprintf("\x00avro stand-in %p", s) // no caller's key can be this one
	return s
}

// put replaces each stand-in in n's tree, which nodeFromJSON built, with the
// node it stands for.
func (s *standIns) put(n *SchemaNode) {
	if s == nil || len(s.nodes) == 0 || n == nil {
		return
	}
	if i, ok := n.Props[s.key].(json.Number); ok && len(n.Props) == 1 {
		if j, err := i.Int64(); err == nil && j >= 0 && j < int64(len(s.nodes)) {
			*n = *s.nodes[j]
			return
		}
	}
	s.put(n.Items)
	s.put(n.Values)
	for i := range n.Fields {
		s.put(&n.Fields[i].Type)
	}
	for i := range n.Branches {
		s.put(&n.Branches[i])
	}
}

type withNamespace string

func (withNamespace) schemaOpt() {}

// WithNamespace sets the Avro namespace of the records that [SchemaFor] infers
// and of a fixed with no record around it. A record that a dotted [WithName]
// names has the namespace in that name instead. [Parse] ignores WithNamespace.
func WithNamespace(ns string) SchemaOpt { return withNamespace(ns) }

type withName string

func (withName) schemaOpt() {}

// WithName overrides the Avro record name in [SchemaFor], which otherwise uses
// the Go struct name. [Parse] ignores WithName, and so does SchemaFor for a T
// that it makes no record of, such as a slice, an int, time.Time, or a struct
// with a CustomType.
func WithName(name string) SchemaOpt { return withName(name) }

// SchemaFor infers an Avro schema from the Go type T: the schema that a struct
// field of type T has, as listed below. If T is a pointer and no CustomType
// is for T, SchemaFor returns the schema of the type T points to, rather than
// a union of null and that schema. SchemaFor returns an error for a type with
// no schema as an untagged field, such as a chan or *big.Rat.
//
// For a struct, we take field names from the avro struct tag, falling back to
// the Go field name. The following tag options are supported:
//
//   - avro:"-" excludes the field
//   - avro:",inline" flattens a nested struct's fields into the parent
//   - avro:",omitzero" is recorded but does not affect the schema
//   - avro:",alias=old_name" adds a field alias (repeatable)
//   - avro:",type-alias=old_name" adds an alias to the field's named type
//     (record, enum, fixed; repeatable)
//   - avro:",default=value" sets the field's default value (must be last
//     option; scalars only)
//   - avro:",timestamp-millis" overrides the logical type (also:
//     timestamp-micros, timestamp-nanos, date, time-millis, time-micros)
//   - avro:",decimal(precision,scale)" sets the decimal logical type
//   - avro:",uuid" sets the uuid logical type
//
// Type inference:
//   - bool -> boolean
//   - int8, int16, int32 -> int
//   - int, int64, uint, uint32, uint64 -> long
//   - uint8, uint16 -> int
//   - float32 -> float
//   - float64 -> double
//   - string -> string
//   - []byte -> bytes
//   - [N]byte -> fixed (size N, name from Go type name or "fixed_N")
//   - *T -> ["null", T] union with default null (a chain of up to five
//     pointers, such as **T or ***T, collapses to the same single nullable
//     union, and a longer chain is an error)
//   - []T -> array
//   - map[string]T -> map
//   - a type implementing [encoding.TextMarshaler], [encoding.TextAppender],
//     or [encoding.TextUnmarshaler] -> string, whatever its kind, except
//     time.Time, big.Rat, *big.Rat, and an integer type with a logical-type
//     tag; Encode needs one of the first two and Decode needs the third,
//     unless the type is a string or a []byte
//   - struct -> record (recursive); a struct with no exported field, its own
//     or promoted, such as sync.Mutex or time.Location, is a record with no
//     fields, and Encode writes nothing for it
//   - time.Time -> long with timestamp-millis (override with tag)
//   - time.Duration -> int with time-millis (override with time-micros; a
//     Duration is a span of time, so date and timestamp-* make no sense for
//     it, and a large Duration overflows the narrower wire type)
//   - avro.Duration -> fixed(12) with the duration logical type (recognized
//     by type; it takes no tag and does not accept one)
//   - *big.Rat -> requires explicit decimal(p,s) tag
//   - [16]byte with uuid tag -> fixed(16) with uuid logical type
//   - string or a type with a text method, with uuid tag -> string with
//     uuid logical type
func SchemaFor[T any](opts ...SchemaOpt) (*Schema, error) {
	return schemaFor(reflect.TypeFor[T](), opts...)
}

func schemaFor(t reflect.Type, opts ...SchemaOpt) (*Schema, error) {
	var o schemaOpts
	var customTypes []CustomType
	for _, opt := range opts {
		switch v := opt.(type) {
		case withNamespace:
			o.namespace = string(v)
		case withName:
			o.name = string(v)
		case parseOptLax:
			o.lax = true
		case CustomType:
			customTypes = append(customTypes, v)
		}
	}
	// A pointer T counts toward the maxIndirectDepth pointers that Encode
	// follows.
	ptrChain := 0
	if t.Kind() == reflect.Pointer && !slices.ContainsFunc(customTypes, func(ct CustomType) bool { return ct.GoType == t }) {
		t, ptrChain = t.Elem(), 1
	}
	seen := make(map[reflect.Type]seenForm)
	// applied is threaded globally alongside seen: type-alias dedup keys on
	// a named type's fullname, and seen guarantees one definition per type
	// across the whole inference, so a per-record map made identical
	// aliases on a shared type spuriously reject from a second record.
	applied := make(appliedTypeAliases)
	o.standIns = newStandIns()
	o.top = true
	s, err := inferType(t, "", [2]int{}, o, seen, customTypes, applied, nil, 0, ptrChain)
	if err != nil {
		return nil, err
	}
	s, err = dedupNamedTypes(s, o.standIns)
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal(s)
	if err != nil {
		return nil, fmt.Errorf("avro: marshaling inferred schema: %w", err)
	}
	return Parse(string(b), opts...)
}

// dedupNamedTypes returns the schema tree v with each named type defined once
// and repeated by name, as SchemaNode.Schema converts a tree, so v may define
// one type on many fields. It returns an error for two different definitions
// of one name, and for a reference to a null-namespace type that a parse would
// bind to another type. We put back the nodes that standIns has, and write the
// references that markNull marked.
func dedupNamedTypes(v any, standIns *standIns) (any, error) {
	v, err := asParsed(v)
	if err != nil {
		return nil, fmt.Errorf("avro: marshaling inferred schema: %w", err)
	}
	n := nodeFromJSON(v, "", make(strayShapeMemo), nil)
	standIns.put(&n)
	budget := newWalkBudget()
	d := &deduper{defined: new(nameTable[*SchemaNode]), visited: make(map[*SchemaNode]int), inferred: true, ns: &namespaces{b: &budget}}
	standIns.resolve(&n, d.ns)
	tree := n.toJSONDedup(d, &budget)
	if d.err == nil && standIns != nil {
		// The copies name a type that moved to home by its short name.
		names := d.allNames
		if standIns.home != "" && len(standIns.pending) > 0 {
			names = names.clone()
			for k, def := range d.allNames.all() {
				if k.ns == standIns.home {
					names.set(nameKey{"", k.short}, def)
				}
			}
		}
		for _, p := range standIns.pending {
			again := &deduper{localNames: d.localNames, allNames: names, shadowed: d.shadowed, ns: d.ns, lifts: map[*SchemaNode]map[string]any{p.prev: p.prevLift}}
			if again.compareRepeat(p.prev, p.r, &budget); again.err != nil {
				return nil, &causeError{"avro: SchemaFor: CustomType.Schema", again.err}
			}
		}
	}
	if conflict, ok := d.err.(conflictError); ok {
		return nil, fmt.Errorf("avro: SchemaFor: the Avro name %q is produced by two different "+
			"definitions (two Go types, or a logical and a plain form of one type, mapping to one "+
			"fixed/record/enum fullname); each Avro named type must be unique; rename a Go type so the "+
			"names are distinct", truncForError(string(conflict)))
	}
	return tree, d.err
}

// asParsed returns the schema tree v as a parse reads it: marshaled, and
// decoded again.
func asParsed(v any) (any, error) {
	b, err := marshalSchemaTree(v)
	if err != nil {
		return nil, err
	}
	v, _, err = decodeSchemaAny(string(b))
	return v, err
}

// pinCustomSchemaScope pins the namespace scope of a CustomType.Schema
// subtree about to be embedded inside a namespaced SchemaFor tree. The
// subtree renders relative to the null namespace, so a named node with
// neither a dotted name nor a namespace attribute would be captured into the
// surrounding namespace, renaming your type. We inject the "namespace":""
// escape on each such node and stop at the first named node on every path,
// since everything below it renders relative to that node.
func pinCustomSchemaScope(v any) {
	switch v := v.(type) {
	case map[string]any:
		typ, _ := v["type"].(string)
		if isNamedKind(typ) {
			name, _ := v["name"].(string)
			if !strings.Contains(name, ".") {
				// Only the exact "namespace" key is the namespace
				// attribute (a case-variant spelling is an ordinary
				// custom property Parse never reads), so the node pins
				// its scope exactly when the exact key is present.
				if _, has := v["namespace"]; !has {
					v["namespace"] = ""
				}
			}
			return
		}
		// Unnamed containers pass the enclosing scope through; we descend only
		// through the key the kind binds, since on any other kind the key is
		// inert metadata Parse never name-binds.
		if typ == "array" {
			if items, ok := v["items"]; ok {
				pinCustomSchemaScope(items)
			}
		}
		if typ == "map" {
			if values, ok := v["values"]; ok {
				pinCustomSchemaScope(values)
			}
		}
	case []any: // union branches
		for _, b := range v {
			pinCustomSchemaScope(b)
		}
	}
}

// renderCustomSchemaTree renders a CustomType.Schema subtree for embedding
// into a SchemaFor tree. It uses the error-reporting walk so an over-budget
// or unnamed-cyclic subtree fails the build by name rather than truncating
// to a null prop. It returns the tree as its JSON decodes, since the
// composition walkers write into the tree they are given, and a caller-typed
// map would pass every walker type switch untouched while Parse binds its
// marshal as structure.
func renderCustomSchemaTree(n *SchemaNode, standIns *standIns) (any, error) {
	d := &deduper{
		defined:  new(nameTable[*SchemaNode]),
		visited:  make(map[*SchemaNode]int),
		qualify:  true,
		standIns: standIns,
	}
	if standIns != nil {
		d.home = standIns.home
	}
	b := newWalkBudget()
	tree := n.toJSONDedup(d, &b)
	if d.err != nil {
		return nil, &causeError{"avro: SchemaFor: CustomType.Schema", d.err}
	}
	if d.home != "" {
		if standIns.kept == nil {
			standIns.kept = make(map[string]bool)
		}
		for k := range d.allNames.all() {
			if k.ns == d.home {
				standIns.kept[k.short] = true
			}
		}
	}
	tree, err := asParsed(tree)
	if err != nil {
		return nil, &causeError{"avro: SchemaFor: CustomType.Schema", err}
	}
	return tree, nil
}

// MustSchemaFor is like [SchemaFor] but panics on error.
func MustSchemaFor[T any](opts ...SchemaOpt) *Schema {
	s, err := SchemaFor[T](opts...)
	if err != nil {
		panic(err)
	}
	return s
}

// avroFullName is the single identity a named type is registered under and
// referenced by, so registration and references cannot drift once a
// namespace is configured. A dotted name is a fullname already, and Parse
// ignores the namespace beside it.
func avroFullName(namespace, name string) string {
	if namespace == "" || strings.Contains(name, ".") {
		return name
	}
	return namespace + "." + name
}

// seenForm records, per visited type, the Avro name a type was registered
// under and, for a [16]byte fixed, which form emitted it. The form bit lets
// a [16]byte type whose name equals the uuid logical name ("uuid") be caught
// as a name collision when used as both a ,uuid logical and a plain fixed,
// rather than silently merged.
type seenForm struct {
	name     string
	uuidForm bool // registered as the uuid-logical fixed form
}

// inferRecord builds a schema map for a struct type. The seen map tracks
// visited types, so a repeat reference (recursive or shared) emits a named
// reference instead of a duplicate definition. typeAlias holds the
// type-alias values of the field that defines the record.
func inferRecord(t reflect.Type, name string, o schemaOpts, seen map[reflect.Type]seenForm, customTypes []CustomType, applied appliedTypeAliases, typeAlias []string) (any, error) {
	if sf, ok := seen[t]; ok {
		return sf.name, nil
	}

	fullName := avroFullName(cmp.Or(o.namespace, o.inherited), name)
	// Register the name before processing fields so that recursive
	// references resolve to a name reference rather than re-entering here.
	// A recursive reference with the same type-alias checks against the
	// aliases we record here, since inferField adds them to the record only
	// after we return.
	seen[t] = seenForm{name: fullName}
	if len(typeAlias) > 0 {
		applied[fullName] = typeAlias
	}

	fields, err := collectFields(t, make(map[reflect.Type]bool))
	if err != nil {
		return nil, err
	}

	o.inherited, o.inRecord = namespaceOf(fullName), true
	avroFields := make([]map[string]any, 0, len(fields))
	for _, f := range fields {
		af, err := inferField(f, o, seen, customTypes, applied)
		if err != nil {
			return nil, &causeError{fmt.Sprintf("avro: field %q", f.name), err}
		}
		avroFields = append(avroFields, af)
	}

	record := map[string]any{
		"type":   "record",
		"name":   name,
		"fields": avroFields,
	}
	if o.namespace != "" {
		record["namespace"] = o.namespace
	}
	return record, nil
}

// fixedNamespace returns the namespace of def, a fixed's definition. Inside a
// record, def takes the record's namespace. With no record, we put
// WithNamespace's namespace on def, as we do on a record.
func (o schemaOpts) fixedNamespace(def map[string]any) string {
	if o.inRecord || o.namespace == "" {
		return o.inherited
	}
	def["namespace"] = o.namespace
	return o.namespace
}

type schemaField struct {
	name      string
	index     []int
	goType    reflect.Type
	tagged    bool
	aliases   []string
	typeAlias []string // aliases for the field's named type (record, enum, fixed)
	dflt      *string  // nil = no default; pointer to raw value string
	logical   string   // e.g. "timestamp-millis", "date", "uuid"
	decimal   [2]int   // [precision, scale]; zero if not decimal
}

// collectFields returns root's Avro fields: the promoted set from
// walkPromotedFields, resolved by resolvePromotedFields, with every tag
// parsed. A name still ambiguous after the full walk rejects here, since
// SchemaFor must emit every field; the runtime mapper instead defers that
// error to a lookup of the name.
func collectFields(root reflect.Type, visited map[reflect.Type]bool) ([]schemaField, error) {
	var raw []promotedField
	var parsed []schemaField
	err := walkPromotedFields(root, nil, visited, true, func(f promotedField) error {
		sf, err := parseSchemaTag(f.sf, f.parts, f.index)
		if err != nil {
			return fmt.Errorf("avro: field %s: %w", f.sf.Name, err)
		}
		raw = append(raw, f)
		parsed = append(parsed, sf)
		return nil
	})
	if err != nil {
		return nil, err
	}
	winners, ambiguous := resolvePromotedFields(root, raw)
	// Report deterministically, by encounter order.
	for i := range raw {
		if names, amb := ambiguous[raw[i].name()]; amb {
			return nil, fmt.Errorf("avro: %w", ambiguousFieldError(root, raw[i].name(), names))
		}
	}
	out := make([]schemaField, 0, len(winners))
	for _, w := range winners {
		out = append(out, parsed[w])
	}
	return out, nil
}

// checkSkipDirectiveExact rejects an avro tag that begins with "-" without
// being exactly "-", such as "-,omitzero": you meant to skip but left
// options attached, or you mean a field literally named "-", which a lax
// validator would let through. walkPromotedFields asks it after its exact
// "-" skip.
func checkSkipDirectiveExact(fieldName, tag string) error {
	if !strings.HasPrefix(tag, "-") {
		return nil
	}
	return fmt.Errorf("avro: field %s has tag %q: the skip directive %q is exact-match only; remove the suffix or rename the field",
		fieldName, truncForError(tag), "-")
}

// splitTag splits a struct tag value on commas, respecting parentheses and
// brackets: "name,decimal(10,2),alias=[a,b]" splits into ["name",
// "decimal(10,2)", "alias=[a,b]"].
func splitTag(tag string) ([]string, error) {
	var parts []string
	var stack []rune
	start := 0
	for i, c := range tag {
		switch c {
		case '(', '[':
			stack = append(stack, c)
		case ')':
			if len(stack) == 0 || stack[len(stack)-1] != '(' {
				return nil, fmt.Errorf("unexpected %q in avro tag %q", c, tag)
			}
			stack = stack[:len(stack)-1]
		case ']':
			if len(stack) == 0 || stack[len(stack)-1] != '[' {
				return nil, fmt.Errorf("unexpected %q in avro tag %q", c, tag)
			}
			stack = stack[:len(stack)-1]
		case ',':
			if len(stack) == 0 {
				parts = append(parts, tag[start:i])
				start = i + 1
				// default= consumes the rest of the tag verbatim, so its
				// value may contain unbalanced brackets or commas; we stop
				// splitting and bracket-checking here.
				if strings.HasPrefix(tag[start:], "default=") {
					parts = append(parts, tag[start:])
					return parts, nil
				}
			}
		}
	}
	if len(stack) > 0 {
		return nil, fmt.Errorf("unclosed %q in avro tag %q", string(stack[len(stack)-1]), tag)
	}
	parts = append(parts, tag[start:])
	return parts, nil
}

// parseBracketedValues parses a tag value that is either a single value or a
// bracket-delimited list: "foo" gives ["foo"], "[foo,bar]" gives ["foo",
// "bar"]. An empty value or empty brackets is an error.
func parseBracketedValues(s string) ([]string, error) {
	if strings.HasPrefix(s, "[") && strings.HasSuffix(s, "]") {
		inner := s[1 : len(s)-1]
		if inner == "" {
			return nil, fmt.Errorf("empty brackets in %q", s)
		}
		// Simple comma split is safe: Avro names are [A-Za-z_][A-Za-z0-9_]*
		// and cannot contain commas or brackets.
		vals := strings.Split(inner, ",")
		if slices.Contains(vals, "") {
			return nil, fmt.Errorf("empty element in %q", s)
		}
		return vals, nil
	}
	if s == "" {
		return nil, fmt.Errorf("empty value")
	}
	return []string{s}, nil
}

func parseSchemaTag(sf reflect.StructField, parts []string, index []int) (schemaField, error) {
	f := schemaField{
		name:   parts[0],
		index:  index,
		goType: sf.Type,
		tagged: parts[0] != "",
	}
	if f.name == "" {
		f.name = sf.Name
	}

	for i, opt := range parts[1:] {
		switch {
		case opt == "inline" || opt == "omitzero":
			// Already handled or recorded elsewhere.
			continue
		case strings.HasPrefix(opt, "alias="):
			vals, err := parseBracketedValues(opt[len("alias="):])
			if err != nil {
				return f, fmt.Errorf("alias: %w", err)
			}
			f.aliases = append(f.aliases, vals...)
		case strings.HasPrefix(opt, "type-alias="):
			vals, err := parseBracketedValues(opt[len("type-alias="):])
			if err != nil {
				return f, fmt.Errorf("type-alias: %w", err)
			}
			f.typeAlias = append(f.typeAlias, vals...)
		case strings.HasPrefix(opt, "default="):
			// default= must be the last option; take the rest of the tag.
			rest := strings.Join(append([]string{opt[len("default="):]}, parts[i+2:]...), ",")
			f.dflt = &rest
			return f, nil
		case strings.HasPrefix(opt, "decimal(") && strings.HasSuffix(opt, ")"):
			inner := opt[len("decimal(") : len(opt)-1]
			var p, s int
			// The trailing %s captures any content after the two integers so
			// decimal(9,2,3) / decimal(9,2x) / decimal(9,2e1) are rejected
			// rather than silently truncated to decimal(9,2): "%d,%d" alone
			// stops as soon as two integers match and ignores the rest.
			var extra string
			if n, _ := fmt.Sscanf(inner, "%d,%d%s", &p, &s, &extra); n < 2 || extra != "" {
				return f, fmt.Errorf("invalid decimal tag %q: want decimal(precision,scale)", opt)
			}
			f.decimal = [2]int{p, s}
			f.logical = "decimal"
		case opt == "uuid":
			f.logical = "uuid"
		case opt == "timestamp-millis" || opt == "timestamp-micros" || opt == "timestamp-nanos" ||
			opt == "date" ||
			opt == "time-millis" || opt == "time-micros" ||
			opt == "local-timestamp-millis" || opt == "local-timestamp-micros" || opt == "local-timestamp-nanos":
			f.logical = opt
		default:
			return f, fmt.Errorf("unknown avro tag option %q", opt)
		}
	}
	return f, nil
}

var (
	bigRatPtrType   = reflect.TypeFor[*big.Rat]()
	bigRatValueType = reflect.TypeFor[big.Rat]()
)

// appliedTypeAliases tracks type-alias values applied to each named type,
// keyed by fullname, and holds nil for a type a field without type-alias
// defined. We accept identical aliases on later fields referencing the same
// type, and reject contradictory ones.
type appliedTypeAliases map[string][]string

// tagDefaultValue reads a default= struct tag's raw text as a JSON value,
// falling back to the text verbatim as a string. The fallback takes the whole
// text, so "42 oops" is a string rather than the number 42 with the rest
// dropped. Text nested past maxJSONValueNesting is JSON we refuse, not a
// string, so we return the error. Numbers come back as their literal, so a
// large long default does not round-trip through float64.
func tagDefaultValue(raw string) (any, error) {
	v, n, err := decodeSchemaAny(raw)
	if errors.Is(err, errJSONValueTooDeep) {
		return nil, err
	}
	if err != nil {
		return raw, nil
	}
	for ; n < len(raw); n++ {
		switch raw[n] {
		case ' ', '\t', '\n', '\r':
		default:
			return raw, nil
		}
	}
	return v, nil
}

func inferField(f schemaField, o schemaOpts, seen map[reflect.Type]seenForm, customTypes []CustomType, applied appliedTypeAliases) (map[string]any, error) {
	fieldDef := map[string]any{
		"name": f.name,
	}

	schema, err := inferType(f.goType, f.logical, f.decimal, o, seen, customTypes, applied, f.typeAlias, 0, 0)
	if err != nil {
		return nil, err
	}
	def, full := typeAliasTarget(schema, o.inherited)
	prev, ok := applied[full]
	switch {
	case len(f.typeAlias) == 0:
		// An avro.Duration, a CustomType's Schema, or a Go type sharing an
		// earlier type's name defines its type again on every field. Each
		// copy takes the aliases an earlier field gave the type, so the
		// copies compare equal.
		if def != nil && len(prev) > 0 {
			appendTypeAliasValues(def, prev)
		} else if def != nil && !ok {
			applied[full] = nil
		}
	case def == nil && full == "":
		return nil, fmt.Errorf("type-alias on field %q: type is not a named type (record, enum, or fixed)", f.name)
	case ok && len(prev) == 0:
		return nil, fmt.Errorf("type-alias on field %q has no effect: type %q was already defined on an earlier field without type-alias (move the type-alias there)", f.name, full)
	case !ok && def == nil:
		// We have no entry for a record whose defining field has not
		// finished, which holds this field, or for the top record, which no
		// field defines.
		return nil, fmt.Errorf("type-alias on field %q has no effect: the field references type %q; put the type-alias on the field that defines the type (the top record takes no type-alias from a field)", f.name, full)
	case ok && !slices.Equal(prev, f.typeAlias):
		return nil, fmt.Errorf("type-alias on field %q conflicts with type-alias already applied to type %q on an earlier field", f.name, full)
	case def != nil:
		appendTypeAliasValues(def, f.typeAlias)
		applied[full] = f.typeAlias
	}
	fieldDef["type"] = schema

	if len(f.aliases) > 0 {
		fieldDef["aliases"] = f.aliases
	}
	if f.dflt != nil {
		v, err := tagDefaultValue(*f.dflt)
		if err != nil {
			return nil, fmt.Errorf("default: %w", err)
		}
		fieldDef["default"] = v
		// A narrow Go integer kind maps to a wider Avro type, so a default
		// that is a valid Avro int but exceeds the Go field's range could
		// never be filled back into the field; reject it here rather than
		// at decode time.
		if err := checkIntDefaultFitsGoKind(v, f.goType); err != nil {
			return nil, fmt.Errorf("default: %w", err)
		}
	} else if union, ok := schema.([]any); ok && len(union) > 0 && isNullBranchTree(union[0]) {
		// Null-first unions (from *T or CustomType) default to null so
		// the field is backward-compatible (readers can read data written
		// before this field existed). Explicit default= overrides this.
		fieldDef["default"] = nil
	}
	return fieldDef, nil
}

// checkIntDefaultFitsGoKind verifies a numeric default fits the Go field's
// integer kind. It reads the default through defaultAsInt64, the same
// lenient parser the wire fill uses, so "4e3" is caught here as the wire
// would catch it. A value that parser cannot read is left to Parse.
func checkIntDefaultFitsGoKind(v any, t reflect.Type) error {
	// Bound the peel so a cyclic pointer type (`type P *P`, whose Elem is
	// itself) terminates instead of looping forever. This is reached only
	// when a CustomType matched the field, so inferType returned before its
	// own (now-bounded) recursion, and a default is present. Past the cap the
	// type is still a pointer, so the switch below treats it as non-integer
	// and defers to Parse. Mirrors indirect/indirectAlloc's maxIndirectDepth.
	for i := 0; i < maxIndirectDepth && t.Kind() == reflect.Pointer; i++ {
		t = t.Elem()
	}
	switch t.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := defaultAsInt64(v)
		if err != nil {
			return nil
		}
		if reflect.New(t).Elem().OverflowInt(n) {
			return fmt.Errorf("value %d overflows %s", n, t)
		}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := defaultAsInt64(v)
		if err != nil {
			return nil
		}
		if n < 0 {
			return fmt.Errorf("value %d cannot be stored in unsigned %s", n, t)
		}
		if reflect.New(t).Elem().OverflowUint(uint64(n)) {
			return fmt.Errorf("value %d overflows %s", n, t)
		}
	}
	return nil
}

var avroPrimitives = map[string]bool{
	"null": true, "boolean": true, "int": true, "long": true,
	"float": true, "double": true, "string": true, "bytes": true,
}

// isNullBranchTree reports whether a union branch in a pre-Parse schema tree
// is the "null" type in either spelling, bare "null" or an object whose
// "type" is "null"; Props and a logicalType on a wrapped null are inert. It
// is the any-tree mirror of aschema.isNullBranch, and the two must agree,
// since this tree is handed straight to that parser.
func isNullBranchTree(v any) bool {
	switch v := v.(type) {
	case string:
		return v == "null"
	case map[string]any:
		typ, _ := v["type"].(string)
		return typ == "null"
	}
	return false
}

// typeAliasTarget returns the named type a type-alias struct tag applies to:
// it walks through unions, arrays, and maps to the innermost named type, and
// in a union the first branch that defines a named type wins, or else the
// last reference. def is the definition, or nil for a reference, and full is
// the type's fullname, or "" when the schema has no named type. A definition
// with no namespace attribute inherits the namespace inherited. Reserved keys
// are read by exact name, as Parse binds them.
func typeAliasTarget(schema any, inherited string) (def map[string]any, full string) {
	switch s := schema.(type) {
	case map[string]any:
		typ, _ := s["type"].(string)
		switch {
		case isNamedKind(typ):
			// full is the same identity inferRecord registers and a later
			// reference resolves to.
			name, _ := s["name"].(string)
			ns, ok := s["namespace"].(string)
			if !ok {
				ns = inherited
			}
			return s, avroFullName(ns, name)
		case typ == "array":
			if items, ok := s["items"]; ok {
				return typeAliasTarget(items, inherited)
			}
		case typ == "map":
			if values, ok := s["values"]; ok {
				return typeAliasTarget(values, inherited)
			}
		}
	case []any: // union
		for _, branch := range s {
			bdef, bfull := typeAliasTarget(branch, inherited)
			if bdef != nil {
				return bdef, bfull
			}
			if bfull != "" {
				full = bfull
			}
		}
		return nil, full
	case string:
		// A string is either a primitive type name ("int", "long", ...)
		// or a named type reference ("Inner"). Named references mean the
		// type was already defined on an earlier field.
		if !avroPrimitives[s] {
			return nil, s
		}
	}
	return nil, ""
}

// appendTypeAliasValues merges the tag's aliases into the type's "aliases"
// attribute. The existing value is []string or []any on every route, since
// the render boundary canonicalizes every caller-typed array into a fresh
// copy, so the appends never write into a caller-owned array. A
// marshal-opaque value is left for Parse to read from its marshal.
func appendTypeAliasValues(s map[string]any, aliases []string) {
	v, ok := s["aliases"]
	if !ok {
		s["aliases"] = append([]string(nil), aliases...)
		return
	}
	switch existing := v.(type) {
	case []string:
		s["aliases"] = append(existing, aliases...)
	case []any:
		merged := make([]any, 0, len(existing)+len(aliases))
		merged = append(merged, existing...)
		for _, a := range aliases {
			merged = append(merged, a)
		}
		s["aliases"] = merged
	}
}

// baseTypeForLogical returns the underlying Avro type required by the given
// logical type per the Avro 1.12 spec. SchemaFor's inferType uses it to
// produce schemas that validateLogical (schema.go) will accept regardless of
// the Go source type's natural Avro mapping: time-millis must annotate int
// even when the Go field is time.Time, whose default mapping is long.
func baseTypeForLogical(logical, fallback string) string {
	switch logical {
	case "date", "time-millis":
		return "int"
	case "time-micros",
		"timestamp-millis", "timestamp-micros", "timestamp-nanos",
		"local-timestamp-millis", "local-timestamp-micros", "local-timestamp-nanos":
		return "long"
	}
	return fallback
}

// inferType returns the Avro schema for a Go type. ptrChain is the number
// of consecutive pointer levels already unwrapped to reach t, reset at every
// field, item, and value boundary. The pointer arm caps it at
// maxIndirectDepth, the codec's own limit, so we refuse a deeper chain at
// build time rather than emit a schema the codec then rejects; this also
// terminates a cyclic pointer type. typeAlias holds the type-alias values of
// the field, for the record it defines.
func inferType(t reflect.Type, logical string, decimal [2]int, o schemaOpts, seen map[reflect.Type]seenForm, customTypes []CustomType, applied appliedTypeAliases, typeAlias []string, depth, ptrChain int) (any, error) {
	top := o.top
	o.top = false
	// Check custom types before anything else (including pointer unwrapping).
	for _, ct := range customTypes {
		if ct.GoType != nil && ct.GoType == t {
			// The custom supplies the field's schema, so a logical-type tag
			// on the field has nothing to apply to. Accepting it would
			// silently drop your tag, the lying-schema outcome the
			// logical-tag strictness rejects everywhere else (the
			// avro.Duration and uuid/decimal wrong-kind arms), so reject
			// with the remedy: the logical type belongs on the CustomType.
			if logical != "" {
				return nil, fmt.Errorf("avro: a CustomType is registered for %s and supplies the schema; the field's logical-type tag %q has no effect; remove the tag, or set LogicalType/Schema on the CustomType", t, logical)
			}
			if ct.Schema != nil {
				if o.namespace == "" && o.standIns != nil {
					o.standIns.home = o.inherited
				}
				tree, err := renderCustomSchemaTree(ct.Schema, o.standIns)
				if err != nil {
					return nil, err
				}
				// The subtree is rendered relative to the null namespace;
				// embedding it inside a namespaced tree must not let
				// namespace inheritance capture its null-namespace types
				// (see pinCustomSchemaScope). Under a dotted WithName, its
				// null-namespace types inherit the name's namespace instead.
				if o.namespace != "" {
					pinCustomSchemaScope(tree)
				}
				return tree, nil
			}
			if ct.AvroType == "" {
				return nil, fmt.Errorf("avro: CustomType for %s has no AvroType or Schema; cannot infer schema (set AvroType or Schema for SchemaFor)", t)
			}
			if isComplexKind(ct.AvroType) || ct.AvroType == "union" {
				return nil, fmt.Errorf("avro: CustomType for %s has the AvroType %q and no Schema; cannot infer schema (set Schema for SchemaFor)", t, ct.AvroType)
			}
			schema := map[string]any{"type": ct.AvroType}
			if ct.LogicalType != "" {
				schema["logicalType"] = ct.LogicalType
			}
			return schema, nil
		}
	}

	// A pointer becomes a nullable union, and the codecs treat a pointer
	// chain as a single nullable level. We recurse one level, so an
	// intermediate pointer type can still match a CustomType, then collapse
	// an inner null-first union rather than nest it, since Avro forbids a
	// union directly inside a union.
	if t.Kind() == reflect.Pointer {
		// The codec unwraps at most maxIndirectDepth consecutive pointer levels
		// (indirect/indirectAlloc both accept a chain bottoming at a non-pointer
		// base within that cap). A deeper chain would build a valid ["null",T]
		// here but fail Encode of a non-nil value with errIndirectDeep, so refuse
		// it at build time. Mirrors checkIntDefaultFitsGoKind's maxIndirectDepth
		// pointer-peel bound.
		if ptrChain >= maxIndirectDepth {
			return nil, fmt.Errorf("avro: %s: pointer chain nests deeper than the codec supports (it unwraps at most %d consecutive pointer levels); flatten the indirection, register a CustomType, or define the schema explicitly", t, maxIndirectDepth)
		}
		inner, err := inferType(t.Elem(), logical, decimal, o, seen, customTypes, applied, typeAlias, depth, ptrChain+1)
		if err != nil {
			return nil, err
		}
		if u, ok := inner.([]any); ok && len(u) > 0 && isNullBranchTree(u[0]) {
			return u, nil
		}
		return []any{"null", inner}, nil
	}

	// Logical types for known Go types. The base type is the logical's
	// required underlying Avro type, not the Go type, so time.Time tagged
	// time-millis emits int. Non-time logicals on time types reject rather
	// than emit a schema Parse would soft-drop.
	inferTimeLike := func(defaultLogical string) (any, error) {
		lt := logical
		if lt == "" {
			lt = defaultLogical
		}
		switch lt {
		case "date", "time-millis", "time-micros",
			"timestamp-millis", "timestamp-micros", "timestamp-nanos",
			"local-timestamp-millis", "local-timestamp-micros", "local-timestamp-nanos":
			// time-related logical, OK.
		default:
			return nil, fmt.Errorf("avro: %s does not support logical type %q; use a time or date logical type", t, lt)
		}
		return map[string]any{"type": baseTypeForLogical(lt, "long"), "logicalType": lt}, nil
	}
	switch t {
	case timeType:
		return inferTimeLike("timestamp-millis")
	case durationType:
		return inferTimeLike("time-millis")

	case avroDurationType:
		// avro.Duration is recognized by type, before the struct-to-record
		// path would decompose it. The logical carries no parameters, so
		// there is no tag; a non-empty logical here is a mis-attached tag and
		// rejects. dedupNamedTypes rejects any other definition claiming the
		// name "duration".
		if logical != "" {
			return nil, fmt.Errorf("avro: avro.Duration maps to the duration logical type (a fixed(12)); it does not support logical type %q; remove the tag", logical)
		}
		def := map[string]any{
			"type":        "fixed",
			"name":        "duration",
			"size":        12,
			"logicalType": "duration",
		}
		o.fixedNamespace(def)
		return def, nil

	case jsonNumberType:
		// The Kind switch below would emit "string", the one type the codec
		// rejects for json.Number, so reject up front. A registered
		// CustomType still works, since that loop runs first.
		return nil, fmt.Errorf("avro: json.Number has no single Avro type for SchemaFor; use a concrete Go numeric type (int32/int64/float64), string, or a CustomType")

	case bigRatValueType:
		if logical == "" || (logical == "decimal" && decimal == [2]int{}) {
			return nil, fmt.Errorf("avro: big.Rat and *big.Rat have a schema only as a struct field with a decimal(precision,scale) tag")
		}
		if logical != "decimal" {
			return nil, fmt.Errorf("avro: *big.Rat / big.Rat does not support logical type %q; use decimal(precision,scale)", logical)
		}
		return map[string]any{
			"type":        "bytes",
			"logicalType": "decimal",
			"precision":   decimal[0],
			"scale":       decimal[1],
		}, nil
	}

	// decimal logical type requires *big.Rat or big.Rat (handled above). Any
	// other Go type carrying ",decimal(p,s)" produces a schema that would not
	// reflect your intent, the encoder for decimal-on-bytes expecting *big.Rat
	// input rather than raw bytes / int / string, so reject at SchemaFor time
	// rather than dropping the tag.
	if logical == "decimal" {
		return nil, fmt.Errorf("avro: decimal logical type requires *big.Rat or big.Rat; got %s", t)
	}

	// UUID: spec wire form is either string or fixed(16). Accept Go string
	// kind and text-marshaler types as string; [16]byte goes through the Array
	// case below for fixed(16). Reject other Go types: they would produce a
	// schema that lies about the field's Go type and cause Encode to fail at
	// runtime far from here.
	if logical == "uuid" {
		isArr16 := t.Kind() == reflect.Array && t.Elem().Kind() == reflect.Uint8 && t.Len() == 16
		if !isArr16 {
			if t.Kind() == reflect.String || implementsTextMarshaler(t) || implementsTextUnmarshaler(t) {
				return map[string]any{"type": "string", "logicalType": "uuid"}, nil
			}
			return nil, fmt.Errorf("avro: uuid logical type requires Go string, [16]byte, or a type with a text method; got %s", t)
		}
	}

	// An integer-wire logical on a plain Go integer field: the Go field's
	// natural wire type must match the logical's required wire, or the
	// encoder would silently widen or narrow.
	if logical != "" {
		wire := baseTypeForLogical(logical, "")
		if wire != "" {
			compat := false
			switch wire {
			case "int":
				switch t.Kind() {
				case reflect.Int8, reflect.Int16, reflect.Int32, reflect.Uint8, reflect.Uint16:
					compat = true
				}
			case "long":
				switch t.Kind() {
				case reflect.Int, reflect.Int64, reflect.Uint32, reflect.Uint64, reflect.Uint:
					compat = true
				}
			}
			if !compat {
				return nil, fmt.Errorf("avro: logical type %q requires a Go integer field whose natural Avro wire type is %q; got %s", logical, wire, t)
			}
			return map[string]any{"type": wire, "logicalType": logical}, nil
		}
	}

	// A type with a text method is a string. A uuid-tagged [16]byte is a
	// fixed(16) handled by the Array case, since the codec never consults a
	// text method for it.
	uuidArr16 := logical == "uuid" && t.Kind() == reflect.Array &&
		t.Elem().Kind() == reflect.Uint8 && t.Len() == 16
	if !uuidArr16 && (implementsTextMarshaler(t) || implementsTextUnmarshaler(t)) {
		return "string", nil
	}

	// inferArray emits the array schema for a non-byte slice/array element
	// type. Shared by the Slice and Array arms below so the items-recursion
	// + wrapping shape stays in one place.
	inferArray := func(elem reflect.Type) (any, error) {
		// Array/slice element: the codec encodes each element with a fresh
		// indirect call, so the pointer chain resets (ptrChain=0).
		items, err := inferType(elem, "", [2]int{}, o, seen, customTypes, applied, typeAlias, depth+1, 0)
		if err != nil {
			return nil, err
		}
		return map[string]any{"type": "array", "items": items}, nil
	}

	// A recursive non-struct Go type (type S []S) has a cyclic type graph
	// that registers no name in seen, so the recursion would overflow the
	// stack. We bound the arrays and maps it nests at maxDepth, the levels
	// Parse counts; depth resets at each field boundary, so only an unbroken
	// non-struct chain accrues it.
	k := t.Kind()
	if depth >= maxDepth && ((k == reflect.Slice || k == reflect.Array) && t.Elem().Kind() != reflect.Uint8 || k == reflect.Map) {
		return nil, fmt.Errorf("avro: type %s nests too deeply or is recursive (exceeds depth %d); a recursive non-struct type such as `type T []T`, `*T`, or `map[string]T` has no Avro schema representation", t, maxDepth)
	}

	switch k {
	case reflect.Bool:
		return "boolean", nil
	case reflect.Int8, reflect.Int16, reflect.Int32:
		return "int", nil
	case reflect.Uint8, reflect.Uint16:
		return "int", nil
	case reflect.Int, reflect.Int64, reflect.Uint32, reflect.Uint64, reflect.Uint:
		return "long", nil
	case reflect.Float32:
		return "float", nil
	case reflect.Float64:
		return "double", nil
	case reflect.String:
		return "string", nil

	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return "bytes", nil
		}
		return inferArray(t.Elem())

	case reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			// The Avro name a byte array gets depends on the uuid tag, so
			// one Go type can appear under two Avro names. seen[t] records
			// the name and the form an earlier occurrence emitted; we emit a
			// reference only for the same form, and the other form defines
			// its own fixed.
			isUUIDForm := logical == "uuid" && t.Len() == 16
			var name string
			var def map[string]any
			if isUUIDForm {
				name = "uuid"
				def = map[string]any{
					"type":        "fixed",
					"name":        "uuid",
					"size":        16,
					"logicalType": "uuid",
				}
			} else {
				name = t.Name()
				if name == "" {
					name = fmt.Sprintf("fixed_%d", t.Len())
				}
				if isGenericName(name) && !o.lax {
					return nil, genericTypeError(t)
				}
				def = map[string]any{
					"type": "fixed",
					"name": name,
					"size": t.Len(),
				}
			}
			// Reference an earlier definition only for the same type in the same
			// form (same Avro name and same logical-vs-plain form). When the form
			// differs but the name coincides (a [16]byte named exactly "uuid" used
			// both ,uuid and plain), emit this form's own definition;
			// dedupNamedTypes then catches the name collision uniformly, rejecting
			// any Avro name claimed by two different definitions.
			if prev, ok := seen[t]; ok && prev.uuidForm == isUUIDForm {
				return prev.name, nil
			}
			seen[t] = seenForm{name: avroFullName(o.fixedNamespace(def), name), uuidForm: isUUIDForm}
			return def, nil
		}
		return inferArray(t.Elem())

	case reflect.Map:
		if t.Key().Kind() != reflect.String {
			return nil, fmt.Errorf("avro: map key must be string, got %s", t.Key())
		}
		// Map value: encoded with a fresh indirect call per entry, so the
		// pointer chain resets (ptrChain=0).
		values, err := inferType(t.Elem(), "", [2]int{}, o, seen, customTypes, applied, typeAlias, depth+1, 0)
		if err != nil {
			return nil, err
		}
		return map[string]any{"type": "map", "values": values}, nil

	case reflect.Struct:
		if top && o.name != "" {
			return inferRecord(t, o.name, o, seen, customTypes, applied, typeAlias)
		}
		name := t.Name()
		if name == "" && top {
			return nil, fmt.Errorf("avro: SchemaFor: %s has no Avro name; name the record with WithName", t)
		}
		if name == "" {
			return nil, fmt.Errorf("avro: anonymous struct types are not supported; use a named type")
		}
		// A recursive generic top type is in seen under the name WithName
		// gave it.
		if _, ok := seen[t]; !ok && isGenericName(name) && !o.lax {
			if top {
				return nil, fmt.Errorf("avro: SchemaFor: the generic type %s has no valid Avro name; name the record with WithName", t)
			}
			return nil, genericTypeError(t)
		}
		return inferRecord(t, name, o, seen, customTypes, applied, typeAlias)

	default:
		return nil, fmt.Errorf("avro: unsupported Go type %s", t)
	}
}

// isGenericName reports whether name, from reflect.Type.Name, is the name of
// an instantiated generic type, such as "Box[int32]". The brackets and the
// package paths of the type arguments make no valid Avro name without
// [WithLaxNames].
func isGenericName(name string) bool { return strings.Contains(name, "[") }

func genericTypeError(t reflect.Type) error {
	return fmt.Errorf("avro: the generic type %s has no valid Avro name; register a CustomType with a Schema for it", t)
}
