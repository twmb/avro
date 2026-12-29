package avro

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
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

	// inherited is the namespace of the record around the type, which a type
	// with no namespace of its own takes.
	inherited string

	// top is whether the type is T, or what a pointer T points to: WithName
	// names it.
	top bool

	// inRecord is whether a record is around the type. See fixedNamespace.
	inRecord bool

	// treeNames is what the CustomType Schemas read of the whole tree.
	treeNames *treeNames
}

// treeNames has the types of the whole tree. A CustomType's Schema can name a
// type that another one defines, so where a node needs names, SchemaFor infers
// the tree a second time.
type treeNames struct {
	around string // the namespace around the CustomType's Schema we write
	again  bool   // whether a CustomType's Schema has a node that needs names

	// compare is whether an N moves in one place and stays in another, whose
	// definitions findSame compares.
	compare bool

	// refProps is whether a definition has a refProp.
	refProps bool

	applied appliedTypeAliases // the type-alias values of each type

	// defined has each type that the CustomTypes' Schemas define.
	defined map[string]bool

	home string // the namespace that null-namespace types take; see deduper.home

	// kept has the short names that a CustomType's Schema defines in home
	// itself, for homeRef.
	kept map[string]bool

	// moved has the short names of the null-namespace types that move to home,
	// and stay of those that do not.
	moved, stay map[string]bool

	// same maps an N that moved and the null-namespace N to each other, unless
	// an N that stays differs. References to the two are equal.
	same map[nameKey]nameKey

	// stays has deduper.stays for each CustomType's Schema that we wrote.
	stays map[*SchemaNode]map[string]bool

	// names has the types that the first inference defined, or is nil while we
	// run it.
	names *nameTable[*SchemaNode]
}

// defines reports whether the tree defines ref, a name in namespace ns of a
// CustomType's Schema. It is false during the first inference.
func (s *treeNames) defines(ref, ns string) bool {
	return s.names != nil && (s.names.lookup(ref, ns) != nil || s.home != "" && s.names.get(nameKey{s.home, ref}) != nil)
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
//     timestamp-micros, timestamp-nanos, the same three with a local- prefix,
//     date, time-millis, time-micros)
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
	o.treeNames = new(treeNames)
	o.top = true
	tree, err := dedupNamedTypes(o.treeNames, func() (any, error) {
		// applied is for the whole tree, as seen is, since a type is defined
		// once.
		o.treeNames.applied, o.treeNames.defined = make(appliedTypeAliases), nil
		return inferType(t, "", [2]int{}, o, make(map[reflect.Type]seenForm), customTypes, o.treeNames.applied, nil, 0, ptrChain)
	})
	if err != nil {
		return nil, err
	}
	return parseTree(tree, "inferred schema", opts...)
}

// inferredNode returns the inferred schema tree v as the SchemaNode that a
// parse of it has.
func (s *treeNames) inferredNode(v any, err error) (*SchemaNode, error) {
	if err != nil {
		return nil, err
	}
	if v, err = asParsed(v, s.refProps); err != nil {
		return nil, fmt.Errorf("avro: marshaling inferred schema: %w", err)
	}
	return nodeFromJSON(v, nil), nil
}

// dedupNamedTypes returns the tree that infer returns with each named type
// defined once and then referenced, so infer may define a type again on each
// field. Two different definitions of a name are an error.
func dedupNamedTypes(treeNames *treeNames, infer func() (any, error)) (any, error) {
	n, err := treeNames.inferredNode(infer())
	if err == nil && (treeNames.again || treeNames.compare) {
		b := newWalkBudget()
		collect := func() {
			treeNames.names = new(nameTable[*SchemaNode])
			collectLocalNames(n, &namespaces{b: &b}, treeNames.names.set, nil, 0, nil)
		}
		if collect(); treeNames.again {
			if n, err = treeNames.inferredNode(infer()); err == nil {
				collect()
			}
		}
		if err == nil {
			treeNames.findSame(&b)
		}
	}
	if err != nil {
		return nil, err
	}
	d, budget := &deduper{inferred: true, same: treeNames.same}, newWalkBudget()
	collectLocalNames(n, &namespaces{b: &budget}, func(k nameKey, def *SchemaNode) {
		if a := treeNames.applied[k.fullname()]; len(a) > 0 && def.Props["aliases"] == nil {
			def.Aliases = append(slices.Clip(def.Aliases), a...)
		}
	}, nil, 0, nil)
	tree := n.toJSONDedup(d, &budget)
	if conflict, ok := d.err.(conflictError); ok {
		return nil, fmt.Errorf("avro: SchemaFor: the Avro name %q is produced by two different "+
			"definitions (two Go types, or a logical and a plain form of one type, mapping to one "+
			"fixed/record/enum fullname); each Avro named type must be unique; rename a Go type so the "+
			"names are distinct", truncForError(string(conflict)))
	}
	return tree, d.err
}

// findSame sets s.same from s.names.
func (s *treeNames) findSame(b *walkBudget) {
	s.same = make(map[nameKey]nameKey)
	for short := range s.moved {
		if home, null := (nameKey{s.home, short}), (nameKey{"", short}); s.names.get(home) != nil {
			s.same[home], s.same[null] = null, home
		}
	}
	var differ []nameKey
	users := make(map[nameKey][]nameKey) // of a null-namespace type, those whose definitions are equal if it is
	for home, null := range s.same {
		moved, stays := s.names.get(home), s.names.get(null)
		if null.ns != "" || stays == nil {
			continue
		}
		text := func(n *SchemaNode) (string, []nameKey) {
			var wrote []nameKey
			d := &deduper{allNames: s.names, ns: &namespaces{b: b}, same: s.same, wrote: &wrote}
			j, _ := json.Marshal(repeat{n: n}.toJSONShared(d, b, nil))
			if d.err != nil {
				return "", nil
			}
			return string(j), wrote
		}
		x, xs := text(moved)
		y, ys := text(stays)
		// An array with no items reads as a type named array, but names no
		// type.
		if x == "" || x != y || len(xs) != len(ys) {
			differ = append(differ, null)
			continue
		}
		for i := range xs {
			if xs[i] != ys[i] {
				k := nameKey{"", xs[i].short}
				users[k] = append(users[k], null)
			}
		}
	}
	for ; len(differ) > 0; differ = differ[1:] {
		null := differ[0]
		if home, ok := s.same[null]; ok {
			delete(s.same, home)
			delete(s.same, null)
			differ = append(differ, users[null]...)
		}
	}
}

// asParsed returns v as a parse reads it. Each nanText and refProp stays.
// refProps is whether v can have a refProp.
func asParsed(v any, refProps bool) (any, error) {
	b, err := marshalSchemaTree(v)
	if err != nil {
		return nil, err
	}
	parsed, err := decodeSchemaAny(string(b))
	if refProps || writesNaN(b) {
		parsed = keepNaNs(v, parsed)
	}
	return parsed, err
}

// keepNaNs returns parsed, the JSON of v decoded, with a nanText or a refProp
// where v has one.
func keepNaNs(v, parsed any) any {
	switch v := v.(type) {
	case nanText:
		return v
	case refProp:
		return refProp{keepNaNs(v.v, parsed)}
	case map[string]any:
		p, _ := parsed.(map[string]any)
		for k := range p {
			p[k] = keepNaNs(v[k], p[k])
		}
	case []any:
		p, _ := parsed.([]any)
		for i := range p {
			p[i] = keepNaNs(v[i], p[i])
		}
	case []map[string]any:
		p, _ := parsed.([]any)
		for i := range p {
			p[i] = keepNaNs(v[i], p[i])
		}
	}
	return parsed
}

// pinCustomSchemaScope gives each named node of a CustomType's Schema that has
// no namespace the "namespace":"" of the null one, or it would take that of the
// tree around it. We stop at the first named node on every path, since what is
// inside takes its namespace from there.
func pinCustomSchemaScope(v any) {
	switch v := v.(type) {
	case map[string]any:
		// On another kind, items or values is only a property.
		switch typ, _ := v["type"].(string); {
		case typ == "array":
			pinCustomSchemaScope(v["items"])
		case typ == "map":
			pinCustomSchemaScope(v["values"])
		case isNamedKind(typ):
			name, _ := v["name"].(string)
			if _, has := v["namespace"]; !has && !strings.Contains(name, ".") {
				v["namespace"] = ""
			}
		}
	case []any: // union branches
		for _, b := range v {
			pinCustomSchemaScope(b)
		}
	}
}

// renderCustomSchemaTree returns a CustomType's Schema as its JSON decodes, or
// pinCustomSchemaScope would skip a map of your own Go type in Props, which
// Parse reads as a schema. A Schema over the budgets, or with an unnamed cycle,
// is an error.
func renderCustomSchemaTree(n *SchemaNode, treeNames *treeNames) (any, error) {
	write := func(stays map[string]bool) (*deduper, any) {
		d, b := &deduper{qualify: true, treeNames: treeNames, home: treeNames.home, stays: stays}, newWalkBudget()
		return d, n.toJSONDedup(d, &b)
	}
	d, tree := write(treeNames.stays[n])
	if d.early && d.err == nil {
		d, tree = write(d.stays)
		treeNames.again = treeNames.again || d.early
	}
	if d.err != nil {
		return nil, &causeError{"avro: SchemaFor: CustomType.Schema", d.err}
	}
	tree, err := asParsed(tree, treeNames.refProps)
	if err != nil {
		return nil, &causeError{"avro: SchemaFor: CustomType.Schema", err}
	}
	if treeNames.defined == nil {
		treeNames.defined = make(map[string]bool)
	}
	if d.home != "" && treeNames.stays == nil {
		treeNames.kept, treeNames.moved, treeNames.stay = make(map[string]bool), make(map[string]bool), make(map[string]bool)
		treeNames.stays = make(map[*SchemaNode]map[string]bool)
	}
	for k := range d.allNames.all() {
		switch {
		case d.home == "":
		case k.ns == d.home:
			treeNames.kept[k.short] = true
		case k.ns == "" && d.stays[k.short]:
			treeNames.stay[k.short] = true
		case k.ns == "":
			treeNames.moved[k.short] = true
			k.ns = d.home
		}
		if treeNames.moved[k.short] && treeNames.stay[k.short] {
			treeNames.compare = true
		}
		treeNames.defined[k.fullname()] = true
	}
	if d.home != "" {
		treeNames.stays[n] = d.stays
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

// avroFullName returns the fullname of a type. A dotted name has its namespace
// in it, and Parse ignores the one beside it.
func avroFullName(namespace, name string) string {
	if namespace == "" || strings.Contains(name, ".") {
		return name
	}
	return namespace + "." + name
}

// seenForm is the name that we gave a Go type, and whether a [16]byte was a
// uuid there. A [16]byte type named "uuid" can be both a uuid and a plain
// fixed, which is a conflict and not one type.
type seenForm struct {
	name     string
	uuidForm bool // registered as the uuid-logical fixed form
}

// inferRecord returns the record of a struct, or its name where seen has it.
// typeAlias is that of the field that defines the record.
func inferRecord(t reflect.Type, name string, o schemaOpts, seen map[reflect.Type]seenForm, customTypes []CustomType, applied appliedTypeAliases, typeAlias []string) (any, error) {
	if sf, ok := seen[t]; ok {
		return sf.name, nil
	}

	fullName := avroFullName(cmp.Or(o.namespace, o.inherited), name)
	// We set the name and the aliases first, for a field that refers to t and
	// can repeat the type-alias. inferField sets the aliases only after we
	// return.
	seen[t] = seenForm{name: fullName}
	if len(typeAlias) > 0 {
		applied[fullName] = typeAlias
	}

	fields, err := collectFields(t, make(map[reflect.Type]bool))
	if err != nil {
		return nil, err
	}

	o.inherited, o.inRecord = splitName(fullName).ns, true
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

// fixedNamespace returns the namespace that def, a fixed, takes from its
// record, or puts WithNamespace's on a fixed with no record around it.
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

// collectFields returns root's Avro fields with their tags parsed. An ambiguous
// name is an error here, since a schema needs every field. The runtime mapper
// returns that error only when a schema asks for the name.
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

// checkSkipDirectiveExact returns an error for a tag that starts with "-", such
// as "-,omitzero" or "-name". The caller has skipped the tag "-" itself.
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
func splitTag(tag string, list bool) ([]string, error) {
	var parts []string
	var stack []rune
	start := 0
	for i, c := range tag {
		switch c {
		case '(', '[':
			stack = append(stack, c)
		case ')', ']':
			if len(stack) == 0 || (stack[len(stack)-1] == '(') != (c == ')') {
				return nil, fmt.Errorf("unexpected %q in avro tag %q", c, tag)
			}
			stack = stack[:len(stack)-1]
		case ',':
			if len(stack) == 0 {
				parts = append(parts, tag[start:i])
				start = i + 1
				// The rest is the default, which can have any commas and
				// brackets.
				if !list && strings.HasPrefix(tag[start:], "default=") {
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

// parseBracketedValues parses "foo" as ["foo"] and "[foo,bar]" as ["foo",
// "bar"]. An empty value or list is an error.
func parseBracketedValues(s string) ([]string, error) {
	if strings.HasPrefix(s, "[") && strings.HasSuffix(s, "]") {
		inner := s[1 : len(s)-1]
		if inner == "" {
			return nil, fmt.Errorf("empty brackets in %q", s)
		}
		vals, err := splitTag(inner, true) // a generic type's name can have commas in its brackets
		if err != nil {
			return nil, err
		}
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
			rest := strings.Join(append([]string{opt[len("default="):]}, parts[i+2:]...), ",")
			f.dflt = &rest
			return f, nil
		case strings.HasPrefix(opt, "decimal(") && strings.HasSuffix(opt, ")"):
			inner := opt[len("decimal(") : len(opt)-1]
			var p, s int
			// The %s finds what follows the integers, which Sscanf ignores
			// without it: "decimal(9,2,3)" and "decimal(9,2x)" are errors, not
			// decimal(9,2).
			var extra string
			if n, _ := fmt.Sscanf(inner, "%d,%d%s", &p, &s, &extra); n < 2 || extra != "" {
				return f, fmt.Errorf("invalid decimal tag %q: want decimal(precision,scale)", opt)
			}
			f.decimal = [2]int{p, s}
			f.logical = "decimal"
		case opt == "uuid" || baseTypeForLogical(opt) != "":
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

// appliedTypeAliases has the type-alias values of each fullname, and nil for a
// type whose field had none. A later field can repeat them, but not change
// them.
type appliedTypeAliases map[string][]string

// tagDefaultValue parses a default= as JSON, or returns the whole text as a
// string if it is not JSON, so "42 oops" is a string. JSON nested past
// maxJSONValueNesting is an error. A number stays its literal, so a large long
// keeps its digits.
func tagDefaultValue(raw string) (any, error) {
	v, err := decodeSchemaAny(raw)
	if err != nil && !errors.Is(err, errJSONValueTooDeep) {
		return raw, nil
	}
	return v, err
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
	if def == nil && len(f.typeAlias) > 0 {
		// A CustomType's Schema can name the type by its short name, which
		// binds the namespace around the field first, or by ".N" for a
		// null-namespace N.
		short, dot := strings.CutPrefix(full, ".")
		names := []string{avroFullName(o.inherited, short), short}
		if dot {
			names = names[1:]
		}
		for _, name := range names {
			prev, ok = applied[name]
			if !ok && o.treeNames.defined[name] {
				break // the reference names a type that has no entry
			}
			// A record around this field has no entry yet.
			if ok || slices.ContainsFunc(slices.Collect(maps.Values(seen)), func(sf seenForm) bool { return sf.name == name }) {
				full = name
				break
			}
		}
	}
	switch {
	case o.treeNames.again && o.treeNames.names == nil:
		// A reference may not have its final name yet. The second inference
		// applies the aliases, or returns the error.
	case len(f.typeAlias) == 0:
		// The nil makes a type-alias on a later field an error. Where an
		// earlier field gave aliases, dedupNamedTypes adds them to def.
		if def != nil && !ok {
			applied[full] = nil
		}
	case def == nil && full == "":
		return nil, fmt.Errorf("type-alias on field %q: type is not a named type (record, enum, or fixed)", f.name)
	case ok && len(prev) == 0:
		return nil, fmt.Errorf("type-alias on field %q has no effect: type %q was already defined on an earlier field without type-alias (move the type-alias there)", f.name, full)
	case !ok && def == nil:
		// applied lacks a record that we are still inside, and the top record.
		return nil, fmt.Errorf("type-alias on field %q has no effect: the field references type %q; put the type-alias on the field that defines the type (the top record takes no type-alias from a field)", f.name, full)
	case ok && !slices.Equal(prev, f.typeAlias):
		return nil, fmt.Errorf("type-alias on field %q conflicts with type-alias already applied to type %q on an earlier field", f.name, full)
	case def != nil:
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
		// A decode could never store a default that overflows the Go field.
		if err := checkIntDefaultFitsGoKind(v, f.goType); err != nil {
			return nil, fmt.Errorf("default: %w", err)
		}
	} else if union, ok := schema.([]any); ok && len(union) > 0 && isNullBranchTree(union[0]) {
		// A null-first union defaults to null, so that a reader can read data
		// written before the field existed.
		fieldDef["default"] = nil
	}
	return fieldDef, nil
}

// checkIntDefaultFitsGoKind returns an error for a default that does not fit t,
// an integer kind. It parses v as resolveDefault does, and leaves what does not
// parse to Parse.
func checkIntDefaultFitsGoKind(v any, t reflect.Type) error {
	// A pointer type can contain itself (type P *P). At the bound, t is still a
	// pointer, which is no integer.
	for i := 0; i < maxIndirectDepth && t.Kind() == reflect.Pointer; i++ {
		t = t.Elem()
	}
	z := reflect.Zero(t)
	if t.Kind() == reflect.Uintptr || !z.CanInt() && !z.CanUint() {
		return nil
	}
	num, _ := v.(json.Number)
	n, err := parseIntLenient(string(num), 64)
	switch {
	case err != nil:
		return nil
	case z.CanUint() && n < 0:
		return fmt.Errorf("value %d cannot be stored in unsigned %s", n, t)
	case z.CanUint() && z.OverflowUint(uint64(n)) || z.CanInt() && z.OverflowInt(n):
		return fmt.Errorf("value %d overflows %s", n, t)
	}
	return nil
}

// isNullBranchTree is aschema.isNullBranch for a tree that is not parsed yet,
// and must agree with it: "null", or an object whose type is "null", with any
// properties.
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

// typeAliasTarget returns the named type that a type-alias on a field with this
// schema is for: the innermost one inside its arrays, maps, and unions. In a
// union, the first definition wins, or else the last reference. def is the
// definition, or nil for a reference. full is the fullname, or "" if there is
// no named type.
func typeAliasTarget(schema any, inherited string) (def map[string]any, full string) {
	switch s := schema.(type) {
	case map[string]any:
		typ, _ := s["type"].(string)
		switch {
		case isNamedKind(typ):
			name, _ := s["name"].(string)
			ns, ok := s["namespace"].(string)
			if !ok {
				ns = inherited
			}
			return s, avroFullName(ns, name)
		case typ == "array":
			return typeAliasTarget(s["items"], inherited)
		case typ == "map":
			return typeAliasTarget(s["values"], inherited)
		}
		return typeAliasTarget(s["type"], inherited) // a reference with attributes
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
		if _, prim := serPrimitive[s]; !prim {
			return nil, s
		}
	}
	return nil, ""
}

// baseTypeForLogical returns the Avro type, int or long, that a time logical
// type needs, whatever the Go type, or "" for any other logical type.
func baseTypeForLogical(logical string) string {
	if l := timeLogicals[logical]; l != nil {
		return l.kind
	}
	return ""
}

// primitiveOf returns the primitive Avro type of the Go type t, or "" if t has
// none.
func primitiveOf(t reflect.Type) string {
	switch t.Kind() {
	case reflect.Bool:
		return "boolean"
	case reflect.Int8, reflect.Int16, reflect.Int32, reflect.Uint8, reflect.Uint16:
		return "int"
	case reflect.Int, reflect.Int64, reflect.Uint, reflect.Uint32, reflect.Uint64:
		return "long"
	case reflect.Float32:
		return "float"
	case reflect.Float64:
		return "double"
	case reflect.String:
		return "string"
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return "bytes"
		}
	}
	return ""
}

// inferType returns the schema of t. ptrChain counts the pointers directly
// around t. We refuse more than the codec follows, which also ends a cyclic
// pointer type. typeAlias is that of the field, for a record that t defines.
func inferType(t reflect.Type, logical string, decimal [2]int, o schemaOpts, seen map[reflect.Type]seenForm, customTypes []CustomType, applied appliedTypeAliases, typeAlias []string, depth, ptrChain int) (any, error) {
	top := o.top
	o.top = false
	// Check custom types before anything else (including pointer unwrapping).
	for _, ct := range customTypes {
		if ct.GoType != nil && ct.GoType == t {
			// The CustomType has the whole schema, so your tag would do
			// nothing. The logical type goes on the CustomType.
			if logical != "" {
				return nil, fmt.Errorf("avro: a CustomType is registered for %s and supplies the schema; the field's logical-type tag %q has no effect; remove the tag, or set LogicalType/Schema on the CustomType", t, logical)
			}
			if ct.Schema != nil {
				if o.namespace == "" {
					o.treeNames.home = o.inherited
				}
				o.treeNames.around = o.inherited
				tree, err := renderCustomSchemaTree(ct.Schema, o.treeNames)
				// Under a dotted WithName, the null-namespace types inherit the
				// name's namespace. With WithNamespace, they stay as they are.
				if o.namespace != "" {
					pinCustomSchemaScope(tree)
				}
				return tree, err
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

	// A pointer chain is one nullable union. We go in one pointer at a time,
	// since a CustomType can match any of them, and return an inner null-first
	// union as it is, since Avro allows no union in a union.
	if t.Kind() == reflect.Pointer {
		// Encode would fail with errIndirectDeep for a non-nil value.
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

	// A time logical type decides the Avro type: a time.Time tagged time-millis
	// is an int. Any other logical type is an error, since Parse would drop it.
	inferTimeLike := func(defaultLogical string) (any, error) {
		lt := logical
		if lt == "" {
			lt = defaultLogical
		}
		wire := baseTypeForLogical(lt)
		if wire == "" {
			return nil, fmt.Errorf("avro: %s does not support logical type %q; use a time or date logical type", t, lt)
		}
		return map[string]any{"type": wire, "logicalType": lt}, nil
	}
	switch t {
	case timeType:
		return inferTimeLike("timestamp-millis")
	case durationType:
		return inferTimeLike("time-millis")

	case avroDurationType:
		// We find avro.Duration by its type, or it would be a record. It takes
		// no tag.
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
		// A json.Number would be a string by its kind, and Encode refuses one
		// there.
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

	// Encode returns an error for an integer as a decimal, and writes a []byte
	// as the unscaled value, so we refuse the tag on any other type.
	if logical == "decimal" {
		return nil, fmt.Errorf("avro: decimal logical type requires *big.Rat or big.Rat; got %s", t)
	}

	// A uuid is a string or a fixed(16). Encode would fail for another Go type,
	// such as an int.
	isText := implementsTextMarshaler(t) || implementsTextUnmarshaler(t)
	uuidArr16 := logical == "uuid" && t.Kind() == reflect.Array && t.Elem().Kind() == reflect.Uint8 && t.Len() == 16
	if logical == "uuid" && !uuidArr16 {
		if t.Kind() == reflect.String || isText {
			return map[string]any{"type": "string", "logicalType": "uuid"}, nil
		}
		return nil, fmt.Errorf("avro: uuid logical type requires Go string, [16]byte, or a type with a text method; got %s", t)
	}

	// A logical type on a plain integer must have the integer's own Avro type,
	// or Encode would widen or narrow it.
	if wire := baseTypeForLogical(logical); wire != "" {
		if primitiveOf(t) != wire {
			return nil, fmt.Errorf("avro: logical type %q requires a Go integer field whose natural Avro wire type is %q; got %s", logical, wire, t)
		}
		return map[string]any{"type": wire, "logicalType": logical}, nil
	}

	// A [16]byte tagged uuid is a fixed even with a text method, which the
	// codec does not use for it.
	if !uuidArr16 && isText {
		return "string", nil
	}

	// inferArray returns the array schema of a slice or an array with elements
	// of type elem.
	inferArray := func(elem reflect.Type) (any, error) {
		// The codec counts each element's pointers from 0.
		items, err := inferType(elem, "", [2]int{}, o, seen, customTypes, applied, typeAlias, depth+1, 0)
		if err != nil {
			return nil, err
		}
		return map[string]any{"type": "array", "items": items}, nil
	}

	// A Go type can contain itself with no struct (type S []S). seen has no
	// such type, so we would overflow the stack. depth starts again at each
	// field.
	k := t.Kind()
	if depth >= maxDepth && ((k == reflect.Slice || k == reflect.Array) && t.Elem().Kind() != reflect.Uint8 || k == reflect.Map) {
		return nil, fmt.Errorf("avro: type %s nests too deeply or is recursive (exceeds depth %d); a recursive non-struct type such as `type T []T`, `*T`, or `map[string]T` has no Avro schema representation", t, maxDepth)
	}

	if typ := primitiveOf(t); typ != "" {
		return typ, nil
	}
	switch k {
	case reflect.Slice:
		return inferArray(t.Elem())

	case reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			// The uuid tag changes the name and the form of a [16]byte, so one
			// Go type can be two Avro types.
			name := t.Name()
			if name == "" {
				name = fmt.Sprintf("fixed_%d", t.Len())
			}
			if uuidArr16 {
				name = "uuid"
			} else if isGenericName(name) && !o.lax {
				return nil, genericTypeError(t)
			}
			def := map[string]any{"type": "fixed", "name": name, "size": t.Len()}
			if uuidArr16 {
				def["logicalType"] = "uuid"
			}
			// A [16]byte type named "uuid" can have one name in both forms. We
			// define the second form too, and dedupNamedTypes returns the
			// error.
			if prev, ok := seen[t]; ok && prev.uuidForm == uuidArr16 {
				return prev.name, nil
			}
			seen[t] = seenForm{name: avroFullName(o.fixedNamespace(def), name), uuidForm: uuidArr16}
			return def, nil
		}
		return inferArray(t.Elem())

	case reflect.Map:
		if t.Key().Kind() != reflect.String {
			return nil, fmt.Errorf("avro: map key must be string, got %s", t.Key())
		}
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
		// A generic T that refers to itself is in seen, as WithName named it.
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

// isGenericName reports whether name is that of an instantiated generic type,
// such as "Box[int32]", which is only a valid name with [WithLaxNames].
func isGenericName(name string) bool { return strings.Contains(name, "[") }

func genericTypeError(t reflect.Type) error {
	return fmt.Errorf("avro: the generic type %s has no valid Avro name; register a CustomType with a Schema for it", t)
}
