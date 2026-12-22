package avro

import (
	"fmt"
	"math"
	"reflect"
	"sync"
)

// Resolve returns a schema that decodes data written with the writer schema
// and produces values matching the reader schema's layout. The writer schema
// is what the data was encoded with (typically from an OCF file header or a
// schema registry); the reader schema is what your application expects now.
//
// Decoding with the returned schema handles field addition (defaults), field
// removal (skip), renaming (aliases), reordering, and type promotion. Encoding
// with the returned schema uses the reader's format.
//
// Either argument can be a schema returned by an earlier Resolve. Such a
// schema encodes with its reader schema, so we use that reader schema in its
// place, as the writer or as the reader.
//
// We run [CheckCompatibility] first and return any incompatibility as a
// [*CompatibilityError]. If the check passes and the two canonical forms are
// identical, you get the reader back as-is. The check runs first because the
// parsing canonical form strips logicalType, precision, and scale, so two
// schemas with equal canonical forms can still be incompatible (a decimal
// precision/scale mismatch, for example), and such a pair would otherwise
// silently rescale the decoded value.
//
// Note that the argument order is (writer, reader), matching the
// source-then-destination convention and Java's GenericDatumReader. The Avro
// spec text and hamba/avro put reader first.
func Resolve(writer, reader *Schema) (*Schema, error) {
	if writer.resolveReader != nil {
		writer = writer.resolveReader
	}
	if reader.resolveReader != nil {
		reader = reader.resolveReader
	}
	if err := CheckCompatibility(writer, reader); err != nil {
		return nil, err
	}
	// A text that names a type it does not define can have the canonical form
	// of a schema that names another type there.
	if writer == reader || canonEqual(reader.c, writer.c) && !writer.danglingText && !reader.danglingText {
		return reader, nil
	}
	ctx := &resolveCtx{
		seen:     make(map[nodePair]*schemaNode),
		custom:   reader.custom,
		skippers: &recordSkippers{walk: writer.zeroByteSkip != nil},
	}
	resolved, err := resolveNode(reader.node, writer.node, nil, ctx)
	if err != nil {
		return nil, err
	}
	s := &Schema{
		ser:          reader.ser,
		deser:        resolved.deser,
		c:            reader.c,
		node:         reader.node,
		full:         reader.full,
		custom:       reader.custom,
		customBaked:  reader.customBaked,
		zeroByteSkip: reader.zeroByteSkip,
	}
	s.danglingText = reader.danglingText
	s.resolveWriter = writer
	s.resolveReader = reader
	// decodeJSONResolved turns writer-shaped JSON into writer binary before
	// the resolving decode. A writer carrying its own CustomType decoders
	// would run them during that transform and then fail to re-encode the
	// Go-domain value, so we re-parse the writer custom-free for that round
	// trip; the reader's custom types still apply in the final decode. We key
	// on customBaked rather than len(writer.custom): a cache-parsed writer
	// whose customs match only inherited subtrees has an empty overlay while
	// the inherited ser/deser still carry the conversions. We parse it on
	// first use, since a SchemaCache writer's text may not parse on its own,
	// and a binary decode never needs the view.
	if writer.customBaked {
		s.resolveWriterRaw = sync.OnceValues(func() (*Schema, error) {
			raw, err := Parse(writer.full, internalReparseNames)
			if err != nil {
				return nil, &causeError{"avro: building custom-free writer view for resolved JSON decode", err}
			}
			return raw, nil
		})
	}
	// s.soe needs no assignment: the header is a function of the canonical
	// form, which is the reader's, so s hashes the reader's header on first
	// use. DecodeSingleObject decodes a message with that header through
	// s.resolveReader, and a message with the writer's header through s.
	return s, nil
}

type resolvedRecord struct {
	readerNames    []string
	readerNameVals []reflect.Value // pre-computed reflect.ValueOf(name); avoids alloc per SetMapIndex
	wireOps        []wireOp
	defaults       []defaultOp
	cache          sync.Map
	// skippers has the resolution's record skippers. wireSkips compiles
	// with it, as resolveRecord does for a dropped writer field.
	skippers *recordSkippers
	skipOnce sync.Once
	skips    []skipfn
}

// wireSkips compiles a skipper per matched wire op, once. Only a decode into a
// struct that omits a reader field ever asks, so we compile here rather than in
// Resolve, where every resolution would run the compile.
func (rr *resolvedRecord) wireSkips() []skipfn {
	rr.skipOnce.Do(func() {
		rr.skips = make([]skipfn, len(rr.wireOps))
		for i, op := range rr.wireOps {
			if op.readerIdx >= 0 {
				rr.skips[i] = buildSkip(op.wnode, rr.skippers)
			}
		}
	})
	return rr.skips
}

type wireOp struct {
	readerIdx int         // index in the reader's field list; -1 means skip
	read      deserfn     // non-nil when readerIdx >= 0
	skip      skipfn      // non-nil when readerIdx == -1
	wnode     *schemaNode // writer node behind read; wireSkips compiles from it
}

// defaultOp fills in a reader field that is absent from the writer.
type defaultOp struct {
	readerIdx int
	// encodedDefault is handed to deser as its src, uncopied, by all three
	// fill loops. No deserfn writes through its src, and under [AliasInput] a
	// decoded value may point into this buffer, which that option already
	// tells the caller not to write to.
	encodedDefault []byte
	deser          deserfn
}

type resolveCtx struct {
	seen   map[nodePair]*schemaNode
	custom map[*schemaNode]*customWiring
	// skippers has the record skippers of the dropped writer fields this
	// resolution compiles, and of the ones [SkipUnknown] compiles later.
	skippers *recordSkippers
}

func (ctx *resolveCtx) customDecodersFor(r *schemaNode) []func(any, *SchemaNode) (any, error) {
	if w := ctx.custom[r]; w != nil {
		return w.decoders
	}
	return nil
}

// maybeWrapResolvedNode re-applies the reader schema's custom decoders to a
// resolved node that uses the reader node directly.
func maybeWrapResolvedNode(r *schemaNode, ctx *resolveCtx) *schemaNode {
	if len(ctx.customDecodersFor(r)) == 0 {
		return r
	}
	nd := &schemaNode{
		kind:  r.kind,
		name:  r.name,
		full:  r.full,
		ser:   r.ser,
		deser: r.deser,
	}
	ctx.applyCustomToNode(nd, r)
	return nd
}

// applyCustomToNode wraps nd.deser + nd.decodeJSON with the custom decoders
// registered against r, and is a no-op when no CT is registered. The
// resolveArray/resolveMap/resolveEnum/promote sites in doResolve all share
// it, so all four agree on the wrap pair.
func (ctx *resolveCtx) applyCustomToNode(nd, r *schemaNode) {
	w := ctx.custom[r]
	if w == nil || len(w.decoders) == 0 {
		return
	}
	nd.deser = wrapDeserWithCustomDecoders(nd.deser, w.decoders, w.sn)
	nd.decodeJSON = wrapDecodeJSONWithCustomDecoders(w.decoders, w.sn, w.suppressLogical)
}

// resolveNode resolves a (reader, writer) schema pair, handling cycles from
// self-referencing records (e.g. a linked list node). The three states in
// the seen map are:
//   - absent: not yet visited; proceed with resolution
//   - nil:    in-progress, a recursive call hit this pair and made a cycle
//   - *node:  resolved; reuse the result
//
// On a cycle we create a placeholder node whose deser is a trampoline
// closure (calls n.deser through the pointer). After the real resolution
// completes we copy the resolved node's contents into the placeholder, so
// every holder of the placeholder pointer gets the real implementation.
func resolveNode(r, w *schemaNode, path *schemaPath, ctx *resolveCtx) (*schemaNode, error) {
	pair := nodePair{r, w}
	if n, ok := ctx.seen[pair]; ok {
		if n == nil {
			n = &schemaNode{}
			n.deser = func(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
				return n.deser(src, v, sl)
			}
			ctx.seen[pair] = n
		}
		return n, nil
	}
	ctx.seen[pair] = nil // mark as in-progress

	resolved, err := doResolve(r, w, path, ctx)
	if err != nil {
		return nil, err
	}

	if placeholder := ctx.seen[pair]; placeholder != nil && placeholder != resolved {
		*placeholder = *resolved
		resolved = placeholder
	}
	ctx.seen[pair] = resolved
	return resolved, nil
}

func doResolve(r, w *schemaNode, path *schemaPath, ctx *resolveCtx) (*schemaNode, error) {
	if w.kind == "union" && r.kind != "union" {
		return resolveWriterUnion(r, w, path, ctx)
	}
	if r.kind == "union" && w.kind != "union" {
		return resolveReaderUnion(r, w, path, ctx)
	}
	if r.kind == "union" && w.kind == "union" {
		return resolveUnionUnion(r, w, path, ctx)
	}

	if r.kind == w.kind {
		switch r.kind {
		case "record":
			return resolveRecord(r, w, path, ctx)
		case "enum":
			return resolveEnum(r, w, ctx)
		case "array":
			return resolveArray(r, w, path, ctx)
		case "map":
			return resolveMap(r, w, path, ctx)
		default:
			// Primitives and fixed resolve to the reader node itself.
			// CheckCompatibility already required fixed names and sizes to
			// match, so fixed needs no arm of its own.
			return maybeWrapResolvedNode(r, ctx), nil
		}
	}

	pd := promotionDeser(w.kind, r.kind)
	if pd != nil {
		deser := deserfn(pd)
		// The bare promotion deser drops the reader's logical type, so a
		// writer int against a reader long with timestamp-millis would give
		// int64 instead of time.Time; Java applies the conversion after the
		// widening the same way. A CustomType that replaces the reader's
		// logical type replaces it on a promoted wire as on a direct one; see
		// builder.logicalDeser.
		if pdLogical := promotionDeserForLogical(w.kind, r); pdLogical != nil {
			switch cw := ctx.custom[r]; {
			case cw == nil || !cw.suppressLogical:
				deser = pdLogical
			case len(cw.decoders) > 0:
				deser = rawIntoAny(deser, pdLogical)
			}
		}
		nd := &schemaNode{
			kind:  r.kind,
			ser:   r.ser,
			deser: deser,
		}
		ctx.applyCustomToNode(nd, r)
		return nd, nil
	}

	return nil, &CompatibilityError{
		Path:       path.String(),
		ReaderType: r.kind,
		WriterType: w.kind,
		Detail:     "incompatible types",
	}
}

func resolveRecord(r, w *schemaNode, path *schemaPath, ctx *resolveCtx) (*schemaNode, error) {
	// One lookup for the whole record, asked once per writer field below.
	readerByName := newReaderFieldLookup(r)

	rr := &resolvedRecord{
		readerNames:    make([]string, len(r.fields)),
		readerNameVals: make([]reflect.Value, len(r.fields)),
		skippers:       ctx.skippers,
	}
	for i, rf := range r.fields {
		rr.readerNames[i] = rf.name
		rr.readerNameVals[i] = reflect.ValueOf(rf.name)
	}

	// We track which reader fields are matched and which writer field
	// claimed each, so a second writer field resolving to the same reader
	// field errors usefully rather than silently winning.
	readerMatched := make([]bool, len(r.fields))
	matchedByWriterName := make([]string, len(r.fields))

	for _, wf := range w.fields {
		ri := readerByName.index(wf.name)
		if ri < 0 {
			rr.wireOps = append(rr.wireOps, wireOp{
				readerIdx: -1,
				skip:      buildSkip(wf.node, ctx.skippers),
			})
			continue
		}
		// A previous writer field already resolved to this reader field, one
		// by name and one by alias, or both by aliases. Java rejects the
		// duplicate after applyAliases renames the writer field; fastavro
		// silently skips the second. We fail at Resolve time rather than
		// lose data on every decode.
		if readerMatched[ri] {
			return nil, &CompatibilityError{
				Path:       path.String(),
				ReaderType: "record",
				WriterType: "record",
				Detail: fmt.Sprintf("writer fields %q and %q both resolve to reader field %q (via name + alias collision); rename the writer or drop the alias to disambiguate",
					truncForError(matchedByWriterName[ri]), truncForError(wf.name), truncForError(r.fields[ri].name)),
			}
		}
		readerMatched[ri] = true
		matchedByWriterName[ri] = wf.name
		rf := &r.fields[ri]
		resolved, err := resolveNode(rf.node, wf.node, path.to(rf.name), ctx)
		if err != nil {
			return nil, err
		}
		rr.wireOps = append(rr.wireOps, wireOp{
			readerIdx: ri,
			read:      resolved.deser,
			wnode:     wf.node,
		})
	}

	for i, rf := range r.fields {
		if readerMatched[i] {
			continue
		}
		encoded, err := r.serRecord.fields[i].readDefault()
		if err != nil {
			return nil, fmt.Errorf("field %s: %w", truncForError(path.to(rf.name).String()), err)
		}
		deser := rf.node.deser
		if w := ctx.custom[rf.node]; w != nil && len(w.decoders) > 0 {
			deser = wrapDeserWithCustomDecoders(deser, w.decoders, w.sn)
		}
		rr.defaults = append(rr.defaults, defaultOp{
			readerIdx:      i,
			encodedDefault: encoded,
			deser:          deser,
		})
	}

	nd := &schemaNode{
		kind:        "record",
		name:        r.name,
		full:        r.full,
		aliases:     r.aliases,
		bareAliases: r.bareAliases,
		fields:      r.fields,
		ser:         r.ser,
		deser:       rr.buildDeser(),
		serRecord:   r.serRecord,
		deserRecord: r.deserRecord,
	}
	// Re-apply a record-level CustomType to the resolved node, as every
	// other resolve arm does. Without it, any real evolution (which bypasses
	// the canonical-equality fast path) would return the raw map[string]any
	// instead of the callback's value. The resolved DecodeJSON funnels
	// through this same deser.
	ctx.applyCustomToNode(nd, r)
	return nd, nil
}

// readerFieldLookup answers "which reader field does this writer field
// name?" in constant time for one reader record. The two maps are separate
// and consulted in that order because every field name outranks every field
// alias, not only on the same field: one merged map would resolve a writer
// name that is one reader field's alias and a later field's name to
// whichever was written last. Within each map the first field wins.
type readerFieldLookup struct {
	byName  map[string]int
	byAlias map[string]int
}

func newReaderFieldLookup(r *schemaNode) readerFieldLookup {
	lk := readerFieldLookup{byName: make(map[string]int, len(r.fields))}
	for i := range r.fields {
		if _, taken := lk.byName[r.fields[i].name]; !taken {
			lk.byName[r.fields[i].name] = i
		}
	}
	for i := range r.fields {
		for _, alias := range r.fields[i].aliases {
			if lk.byAlias == nil {
				lk.byAlias = make(map[string]int, len(r.fields))
			}
			if _, taken := lk.byAlias[alias]; !taken {
				lk.byAlias[alias] = i
			}
		}
	}
	return lk
}

func (lk readerFieldLookup) index(writerFieldName string) int {
	if i, ok := lk.byName[writerFieldName]; ok {
		return i
	}
	if i, ok := lk.byAlias[writerFieldName]; ok {
		return i
	}
	return -1
}

func (rr *resolvedRecord) buildDeser() deserfn {
	return func(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
		if sl.depth >= maxDepth {
			return nil, errTooDeep
		}
		sl.depth++
		defer func() { sl.depth-- }()
		v = indirectAlloc(v)
		k := v.Kind()

		if k == reflect.Interface {
			// A map or slice that v has is a typed target, as in
			// deserRecord.deser.
			m, typed, err := anyMap(v, "record")
			if err != nil {
				return nil, err
			}
			switch {
			case !typed.IsValid():
				return rr.deserInterface(src, v, m, sl)
			case typed.Kind() != reflect.Map:
				row := reuseOrMakeArrayRecord(typed.Interface().(ArrayRecord), len(rr.readerNames))
				if src, err = rr.deserArrayRecord(src, row, sl); err != nil {
					return nil, err
				}
				v.Set(reflect.ValueOf(row))
				return src, nil
			}
			v, k = typed, reflect.Map
		}
		t := v.Type()
		if t == arrayRecordType && v.CanAddr() {
			target := (*ArrayRecord)(v.Addr().UnsafePointer())
			row := reuseOrMakeArrayRecord(*target, len(rr.readerNames))
			src, err := rr.deserArrayRecord(src, row, sl)
			if err != nil {
				return nil, err
			}
			*target = row
			return src, nil
		}
		if k == reflect.Map && t.Key().Kind() == reflect.String {
			return rr.deserMap(src, v, t, sl)
		}
		if k == reflect.Struct {
			return rr.deserStruct(src, v, t, sl)
		}
		return nil, semErr(v, "record")
	}
}

// deserArrayRecord decodes into row by the reader schema's field positions:
// the writer's fields in wire order, then the reader's defaults for the fields
// the writer lacks. row has one slot per reader field, and a field decodes
// into the value its slot has.
func (rr *resolvedRecord) deserArrayRecord(src []byte, row ArrayRecord, sl *slab) ([]byte, error) {
	var err error
	for _, op := range rr.wireOps {
		if op.readerIdx < 0 {
			if src, err = op.skip(src, sl); err != nil {
				return nil, err
			}
			continue
		}
		if src, err = op.read(src, reflect.ValueOf(&row[op.readerIdx]).Elem(), sl); err != nil {
			return nil, recordFieldError(arrayRecordType, rr.readerNames[op.readerIdx], err)
		}
	}
	for _, d := range rr.defaults {
		if _, err = d.deser(d.encodedDefault, reflect.ValueOf(&row[d.readerIdx]).Elem(), sl); err != nil {
			return nil, recordFieldError(arrayRecordType, rr.readerNames[d.readerIdx], err)
		}
	}
	return src, nil
}

// deserInterface decodes into m, the map[string]any that the interface v has,
// or into a new map when m is nil. As in deserRecord.deser, m keeps the keys
// the schema does not name, and a field decodes into the value m has for it.
func (rr *resolvedRecord) deserInterface(src []byte, v reflect.Value, m map[string]any, sl *slab) ([]byte, error) {
	if m == nil {
		m = make(map[string]any, len(rr.readerNames))
	}
	look := len(m) > 0
	var err error
	elem := reflect.New(anyType).Elem()

	for _, op := range rr.wireOps {
		if op.readerIdx < 0 {
			if src, err = op.skip(src, sl); err != nil {
				return nil, err
			}
			continue
		}
		name := rr.readerNames[op.readerIdx]
		if look {
			if x := m[name]; isTarget(x) {
				setAny(elem, x)
			}
		}
		if src, err = op.read(src, elem, sl); err != nil {
			return nil, recordFieldError(nil, name, err)
		}
		m[name] = elem.Interface()
		elem.SetZero()
	}

	for _, d := range rr.defaults {
		name := rr.readerNames[d.readerIdx]
		if look {
			if x := m[name]; isTarget(x) {
				setAny(elem, x)
			}
		}
		if _, err = d.deser(d.encodedDefault, elem, sl); err != nil {
			return nil, recordFieldError(nil, name, err)
		}
		m[name] = elem.Interface()
		elem.SetZero()
	}

	return src, setIface(v, reflect.ValueOf(m), "record")
}

func (rr *resolvedRecord) deserMap(src []byte, target reflect.Value, t reflect.Type, sl *slab) ([]byte, error) {
	// A nil map target gets a new map only from a decode that worked.
	v := target
	if target.IsNil() {
		v = reflect.MakeMapWithSize(t, len(rr.readerNames))
	}
	look := v.Len() > 0 && reusesMapValue(t.Elem())
	var err error
	elem := reflect.New(t.Elem()).Elem()
	keyType := t.Key()

	for _, op := range rr.wireOps {
		if op.readerIdx < 0 {
			if src, err = op.skip(src, sl); err != nil {
				return nil, err
			}
			continue
		}
		name := rr.readerNames[op.readerIdx]
		if err := validateJSONNumberMapKey(name, keyType, "record"); err != nil {
			return nil, err
		}
		key := mapKeyAs(t, rr.readerNameVals[op.readerIdx])
		if look {
			mapValueInto(v, key, elem)
		}
		if src, err = op.read(src, elem, sl); err != nil {
			return nil, recordFieldError(nil, name, err)
		}
		v.SetMapIndex(key, elem)
		elem.SetZero()
	}

	for _, d := range rr.defaults {
		name := rr.readerNames[d.readerIdx]
		if err := validateJSONNumberMapKey(name, keyType, "record"); err != nil {
			return nil, err
		}
		key := mapKeyAs(t, rr.readerNameVals[d.readerIdx])
		if look {
			mapValueInto(v, key, elem)
		}
		if _, err = d.deser(d.encodedDefault, elem, sl); err != nil {
			return nil, recordFieldError(nil, name, err)
		}
		v.SetMapIndex(key, elem)
		elem.SetZero()
	}
	if target.IsNil() {
		target.Set(v)
	}
	return src, nil
}

func (rr *resolvedRecord) deserStruct(src []byte, v reflect.Value, t reflect.Type, sl *slab) ([]byte, error) {
	mapping, err := typeFieldMappingSkip(rr.readerNames, &rr.cache, t, sl.skipUnknown)
	if err != nil {
		return nil, err
	}

	var skips []skipfn
	for i, op := range rr.wireOps {
		if op.readerIdx < 0 {
			if src, err = op.skip(src, sl); err != nil {
				return nil, err
			}
			continue
		}
		if mapping.unmapped(op.readerIdx) {
			if skips == nil {
				skips = rr.wireSkips()
			}
			if src, err = skips[i](src, sl); err != nil {
				return nil, recordFieldError(t, rr.readerNames[op.readerIdx], err)
			}
			continue
		}
		fv, ferr := fieldByIndex(v, mapping.indices[op.readerIdx])
		if ferr != nil {
			return nil, recordFieldError(t, rr.readerNames[op.readerIdx], ferr)
		}
		// A nil pointer field whose value fails stays nil.
		fresh := nilPointerOnPath(fv)
		if src, err = op.read(src, fv, sl); err != nil {
			if fresh.IsValid() {
				fresh.SetZero()
			}
			return nil, recordFieldError(t, rr.readerNames[op.readerIdx], err)
		}
	}

	for _, d := range rr.defaults {
		// A reader field with no Go field has nothing to fill.
		if mapping.unmapped(d.readerIdx) {
			continue
		}
		fv, ferr := fieldByIndex(v, mapping.indices[d.readerIdx])
		if ferr != nil {
			return nil, recordFieldError(t, rr.readerNames[d.readerIdx], ferr)
		}
		fresh := nilPointerOnPath(fv)
		if _, err = d.deser(d.encodedDefault, fv, sl); err != nil {
			if fresh.IsValid() {
				fresh.SetZero()
			}
			return nil, recordFieldError(t, rr.readerNames[d.readerIdx], err)
		}
	}

	return src, nil
}

func resolveEnum(r, w *schemaNode, ctx *resolveCtx) (*schemaNode, error) {
	readerIdx := make(map[string]int, len(r.symbols))
	for i, s := range r.symbols {
		readerIdx[s] = i
	}

	identity := len(r.symbols) == len(w.symbols)
	mapping := make([]int, len(w.symbols))
	for i, ws := range w.symbols {
		if ri, ok := readerIdx[ws]; ok {
			mapping[i] = ri
			if ri != i {
				identity = false
			}
		} else {
			identity = false
			if !r.hasEnumDef {
				return nil, &CompatibilityError{
					Path:       r.fullname(),
					ReaderType: r.fullname(),
					WriterType: w.fullname(),
					Detail:     fmt.Sprintf("writer symbol %q not in reader and no default", truncForError(ws)),
				}
			}
			defIdx, ok := readerIdx[r.enumDef]
			if !ok {
				return nil, fmt.Errorf("enum default %q not found in reader symbols", truncForError(r.enumDef))
			}
			mapping[i] = defIdx
		}
	}

	if identity {
		return maybeWrapResolvedNode(r, ctx), nil
	}

	readerSymbols := r.symbols
	deser := deserfn(func(src []byte, v reflect.Value, _ *slab) ([]byte, error) {
		idx, src, err := readVarint(src)
		if err != nil {
			return nil, err
		}
		if idx < 0 || int(idx) >= len(mapping) {
			return nil, fmt.Errorf("enum index %d out of range [0, %d)", idx, len(mapping))
		}
		ri := mapping[idx]
		return src, setEnumTarget(indirectAlloc(v), ri, readerSymbols[ri])
	})
	nd := &schemaNode{
		kind:        "enum",
		name:        r.name,
		full:        r.full,
		aliases:     r.aliases,
		bareAliases: r.bareAliases,
		symbols:     r.symbols,
		// The symbol slice is the reader's, so its lookup is too. A
		// resolved node that carries the siblings without the table sends
		// every consumer back to scanning them.
		symbolIdx: r.symbolIdx,
		ser:       r.ser,
		deser:     deser,
	}
	ctx.applyCustomToNode(nd, r)
	return nd, nil
}

func resolveArray(r, w *schemaNode, path *schemaPath, ctx *resolveCtx) (*schemaNode, error) {
	resolved, err := resolveNode(r.items, w.items, path.to(".items"), ctx)
	if err != nil {
		return nil, err
	}
	if resolved == r.items {
		return maybeWrapResolvedNode(r, ctx), nil
	}
	nd := &schemaNode{
		kind:  "array",
		items: resolved,
		ser:   r.ser,
		// minItemBytes: bound against the writer's wire format, not the
		// reader's resolved schema. Per the spec, items are encoded with the
		// writer's type: an int-on-wire promoted to a double reader is still
		// 1 byte minimum on the wire. Mirrors the resolveMap site below.
		deser: (&deserArray{deserItem: resolved.deser, minItemBytes: w.items.minBytes}).deser,
	}
	ctx.applyCustomToNode(nd, r)
	return nd, nil
}

func resolveMap(r, w *schemaNode, path *schemaPath, ctx *resolveCtx) (*schemaNode, error) {
	resolved, err := resolveNode(r.values, w.values, path.to(".values"), ctx)
	if err != nil {
		return nil, err
	}
	if resolved == r.values {
		return maybeWrapResolvedNode(r, ctx), nil
	}
	nd := &schemaNode{
		kind:   "map",
		values: resolved,
		ser:    r.ser,
		// minEntryBytes: bound against the writer's wire format, not the
		// reader's resolved schema (a long-on-wire promoted to a double
		// reader is still 1 byte minimum on the wire).
		deser: (&deserMap{deserItem: resolved.deser, minEntryBytes: 1 + w.values.minBytes}).deser,
	}
	ctx.applyCustomToNode(nd, r)
	return nd, nil
}

// resolveWriterUnion: writer is a union, reader is not. Every writer branch
// must resolve against the reader, and we return the first failure. Java
// reads the spec's "selected writer's schema" as license to defer per-branch
// failures to decode time; we require every branch compatible at resolve
// time, so a producer that narrowed during evolution must update its schema
// and you see the mismatch at config time rather than mid-stream.
func resolveWriterUnion(r, w *schemaNode, path *schemaPath, ctx *resolveCtx) (*schemaNode, error) {
	branchDesers := make([]deserfn, len(w.branches))
	bnames := make([]tagName, len(w.branches))
	lnames := make([]tagName, len(w.branches))
	for i, wb := range w.branches {
		resolved, err := resolveNode(r, wb, path, ctx)
		if err != nil {
			return nil, err
		}
		branchDesers[i] = resolved.deser
		bnames[i], lnames[i] = unionBranchNames(wb)
	}
	// noWrap: reader is non-union, so the TaggedUnions wrap on du.deser would
	// leak the *writer's* branch name onto a target that has no union to
	// dispatch through. Sibling resolveReaderUnion handles its own wrap (with
	// the reader's branch name) when the reader is a union; resolveUnionUnion
	// (both union) keeps wrap on.
	du := &deserUnion{fns: branchDesers, branchNames: bnames, logicalNames: lnames, noWrap: true}
	return &schemaNode{
		kind:  r.kind,
		name:  r.name,
		full:  r.full,
		ser:   r.ser,
		deser: du.deser,
	}, nil
}

// resolveReaderUnion: reader is union, writer is not. Matching is two-pass
// like Java's Resolver.firstMatchingBranch, exact match first and numeric
// promotion only if no exact match exists; single-pass would give float64
// for an int writer against ["double","int"].
func resolveReaderUnion(r, w *schemaNode, path *schemaPath, ctx *resolveCtx) (*schemaNode, error) {
	rb := newReaderBranchLookup(r).match(w)
	if rb == nil {
		return nil, &CompatibilityError{
			Path:       path.String(),
			ReaderType: "union",
			WriterType: w.kind,
			Detail:     detailWriterTypeNoReaderBranch,
		}
	}
	resolved, err := resolveNode(rb, w, path, ctx)
	if err != nil {
		return nil, err
	}
	// The wire carries no union index, so we cannot use deserUnion.deser.
	// We wrap the resolved deser with deserUnion.maybeWrap on a
	// single-branch name table, the same code the natural union path runs,
	// so both share one TaggedUnions contract. The tag goes through
	// unionEmitTag, resolved against the reader union, whose other branches
	// may own the logical spelling.
	bn, _ := unionBranchNames(rb)
	wrap := &deserUnion{branchNames: []tagName{bn}, logicalNames: []tagName{unionEmitTag(r, rb, true)}, shape: readerShape(r, ctx.custom, rb)}
	inner := unionBranchDeser(rb, resolved.deser)
	deser := func(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
		return wrap.branch(src, v, sl, 0, inner)
	}
	return &schemaNode{
		kind:     "union",
		branches: r.branches,
		// Same slice, same table: the indexes in tags address r.branches,
		// which is what this node carries.
		tags:  r.tags,
		ser:   r.ser,
		deser: deser,
	}, nil
}

// resolveUnionUnion: both reader and writer are unions. We map each writer
// branch to its best matching reader branch.
func resolveUnionUnion(r, w *schemaNode, path *schemaPath, ctx *resolveCtx) (*schemaNode, error) {
	branchDesers := make([]deserfn, len(w.branches))
	bnames := make([]tagName, len(w.branches))
	lnames := make([]tagName, len(w.branches))
	// Built once for the whole loop: this asks per writer branch, and the
	// answer is a property of the reader union.
	readerBranches := newReaderBranchLookup(r)
	matched := make([]*schemaNode, len(w.branches))
	for i, wb := range w.branches {
		rb := readerBranches.match(wb)
		matched[i] = rb
		if rb == nil {
			return nil, &CompatibilityError{
				Path:       path.String(),
				ReaderType: "union",
				WriterType: fmt.Sprintf("union[%d]:%s", i, wb.kind),
				Detail:     detailWriterBranchNoReaderBranch,
			}
		}
		resolved, err := resolveNode(rb, wb, path, ctx)
		if err != nil {
			return nil, err
		}
		branchDesers[i] = unionBranchDeser(rb, resolved.deser)
		// Tag name comes from the reader branch, what the consumer's schema
		// declares, not the writer's. Otherwise a promoted int-to-long branch
		// decoded with TaggedUnions would emit {"int": ...} against a reader
		// that knows the field as "long". The logical spelling goes through
		// unionEmitTag so it degrades to the unqualified name when another
		// reader branch owns it.
		bnames[i], _ = unionBranchNames(rb)
		lnames[i] = unionEmitTag(r, rb, true)
	}
	du := &deserUnion{fns: branchDesers, branchNames: bnames, logicalNames: lnames, shape: readerShape(r, ctx.custom, matched...)}
	deser := du.deser
	if len(w.branches) == 2 && w.branches[0].kind == "null" {
		deser = deserNullUnion(du)
	}
	return &schemaNode{
		kind:     "union",
		branches: r.branches,
		// Same slice, same table: the indexes in tags address r.branches,
		// which is what this node carries.
		tags:  r.tags,
		ser:   r.ser,
		deser: deser,
	}, nil
}

// defaultChargeSink collects producer-compliance verdicts raised while a
// field default is pre-encoded, without failing the walk. A default that
// cannot be written is still a schema that must parse, since a reader
// dropping the field never writes it. The encode-side consumers of the
// pre-encoded bytes report the verdict.
type defaultChargeSink struct {
	err error
	// nest is how many levels of nesting a decoder charges to read the
	// default back: its deepest record, array, or map, counting the default's
	// own node as level one. Zero for a default with none of them.
	nest int
	// union is whether the default has a value in a union.
	union bool
	// room is how many more values and bytes the defaults of this parse may
	// take; see maxDefaultWork.
	room int
}

// maxDefaultWork, plus the size of the defaults, bounds the bytes that a
// schema's defaults encode to, with each value inside them counting as one
// more. A default of {} takes every field from its own default, so each
// record that has two fields of the record before it doubles what it encodes,
// and a few KiB of schema encode to GiBs. It bounds the steps of finding the
// branches of those defaults too; see defaultResolver.
const maxDefaultWork = 16 << 20

var (
	errDefaultsTooLarge = fmt.Errorf("the schema's defaults encode to more than %d bytes plus %d for each value and key in them and the bytes of their strings and keys, counting each value as one more byte", maxDefaultWork, defaultValueSize)
	errDefaultSteps     = fmt.Errorf("the schema's defaults take more than %d steps plus %d for each value and key in them and the bytes of their strings and keys to check", maxDefaultWork, defaultValueSize)
)

// defaultValueSize is what defaultsSize counts for each value and object key of
// a default, beyond the bytes of a string or key. A value costs at most 23
// beyond its string's bytes: the charge for it and for a union around it, at
// most 10 bytes for the union's index, at most 10 for a number or for a
// string's length or a container's count, and an array's or map's terminator. A
// key adds a length of at most 10 bytes. So a default that fills nothing from
// another default always fits its own size.
const defaultValueSize = 32

// defaultsSize returns the size of the defaults of one parse:
// defaultValueSize for each value and object key in them, plus the bytes of
// each string and key. The spacing of a schema's text and how it writes a
// number do not change it, so every way to parse one schema gets the same
// bound.
func defaultsSize(fixups []defaultFixup) int {
	n := 0
	for _, m := range fixups {
		n += defaultSize(m.val)
	}
	return n
}

func defaultSize(v any) int {
	n := defaultValueSize
	switch t := v.(type) {
	case string:
		n += len(t)
	case []any:
		for _, e := range t {
			n += defaultSize(e)
		}
	case map[string]any:
		for k, e := range t {
			n += defaultValueSize + len(k) + defaultSize(e)
		}
	}
	return n
}

func (s *defaultChargeSink) record(err error) {
	if s != nil && err != nil && s.err == nil {
		s.err = err
	}
}

// nests notes a node that a decoder charges a level for, depth levels below
// the default's own node.
func (s *defaultChargeSink) nests(depth int) {
	if s != nil && depth >= s.nest {
		s.nest = depth + 1
	}
}

// encodeDefaultCharged encodes a default that resolveDefault returned. It
// additionally reports how deep the payload nests and the producer-compliance
// verdict for it. It takes what the default uses off room.
//
// A default with no end that goes through a union is a verdict too. It leaves
// a record's field out, and the field can still have a value in the data, so a
// reader must parse the schema.
func encodeDefaultCharged(val any, node *schemaNode, room *int) ([]byte, int, error, error) {
	sink := defaultChargeSink{room: *room}
	b, err := encodeDefaultDepth(nil, val, node, 0, &sink, false)
	if err != nil && err != errDefaultsTooLarge || sink.err != nil {
		// Which key of a map fails first, or gets the verdict, depends on
		// map order, so we encode again in key order and report what that
		// order meets.
		sink = defaultChargeSink{room: *room}
		b, err = encodeDefaultDepth(nil, val, node, 0, &sink, true)
	}
	if *room = sink.room - len(b); *room < 0 && err == nil {
		err = errDefaultsTooLarge
	}
	if err == errTooDeep && sink.union {
		return nil, 0, err, nil
	}
	return b, sink.nest, sink.err, err
}

// encodeDefaultDepth bounds the recursion of encoding a default, which fills
// absent nested record fields from their own defaults. A default
// with no finite encoding, because a required field recurses into its own
// type (record R{ R self = {} }), would otherwise recurse forever; the wire
// codec's maxDepth turns that into an errTooDeep parse error, and a finite
// default nests far below it. `sorted` has a map encode in key order.
func encodeDefaultDepth(dst []byte, val any, node *schemaNode, depth int, sink *defaultChargeSink, sorted bool) ([]byte, error) {
	if depth >= maxDepth && kindNests(node.kind) {
		return nil, errTooDeep
	}
	if sink != nil {
		if sink.room--; sink.room < len(dst) {
			return nil, errDefaultsTooLarge
		}
	}
	switch node.kind {
	case "null":
		if val != nil {
			return nil, fmt.Errorf("expected nil for null default, got %T", val)
		}
		return dst, nil
	case "boolean":
		b, ok := val.(bool)
		if !ok {
			return nil, fmt.Errorf("expected bool for boolean default, got %T", val)
		}
		if b {
			return append(dst, 1), nil
		}
		return append(dst, 0), nil
	case "int":
		n, err := defaultAsInt32(val)
		if err != nil {
			return nil, fmt.Errorf("int default: %w", err)
		}
		return appendVarint(dst, n), nil
	case "long":
		n, err := defaultAsInt64(val)
		if err != nil {
			return nil, fmt.Errorf("long default: %w", err)
		}
		return appendVarlong(dst, n), nil
	case "float":
		f, err := defaultAsFloat(val, 32)
		if err != nil {
			return nil, fmt.Errorf("float default: %w", err)
		}
		// Lossy-destination policy: float64-to-float32 narrowing to +/-Inf is
		// accepted at encode (matches appendAvroFloat32 / Java).
		return appendUint32(dst, math.Float32bits(float32(f))), nil
	case "double":
		f, err := defaultAsFloat(val, 64)
		if err != nil {
			return nil, fmt.Errorf("double default: %w", err)
		}
		return appendUint64(dst, math.Float64bits(f)), nil
	case "string":
		s, ok := val.(string)
		if !ok {
			return nil, fmt.Errorf("expected string for string default, got %T", val)
		}
		dst = appendVarlong(dst, int64(len(s)))
		return append(dst, s...), nil
	case "bytes":
		b, ok := val.([]byte)
		if !ok {
			return nil, fmt.Errorf("expected []byte for bytes default, got %T", val)
		}
		sink.record(chargeDecimalLeaf(b, node.logical))
		dst = appendVarlong(dst, int64(len(b)))
		return append(dst, b...), nil
	case "enum":
		s, ok := val.(string)
		if !ok {
			return nil, fmt.Errorf("expected string for enum default, got %T", val)
		}
		if i, ok := node.symbolIndex(s); ok {
			return appendVarint(dst, int32(i)), nil
		}
		return nil, fmt.Errorf("unknown enum symbol %q in default", truncForError(s))
	case "fixed":
		b, ok := val.([]byte)
		if !ok {
			return nil, fmt.Errorf("expected []byte for fixed default, got %T", val)
		}
		if len(b) != node.size {
			return nil, fmt.Errorf("fixed default length %d != size %d", len(b), node.size)
		}
		sink.record(chargeDecimalLeaf(b, node.logical))
		return append(dst, b...), nil
	case "array":
		// null is not an array: a [Array,null] union with default null
		// would otherwise match the Array branch as an empty array. Mirrors
		// resolveDefault.
		arr, err := defaultArrayShape(val)
		if err != nil {
			return nil, err
		}
		sink.nests(depth)
		if len(arr) == 0 {
			return appendVarlong(dst, 0), nil
		}
		dst = appendVarlong(dst, int64(len(arr)))
		bodyStart := len(dst)
		for _, item := range arr {
			dst, err = encodeDefaultDepth(dst, item, node.items, depth+1, sink, sorted)
			if err != nil {
				return nil, err
			}
		}
		// Every array encoder routes through the shared compliance helper, this
		// default walk included.
		sink.record(arrayZeroByteEncodeCompliance(len(dst) == bodyStart, len(arr)))
		return append(dst, 0), nil
	case "map":
		m, err := defaultObjectShape(val, "map")
		if err != nil {
			return nil, err
		}
		sink.nests(depth)
		if len(m) == 0 {
			return appendVarlong(dst, 0), nil
		}
		dst = appendVarlong(dst, int64(len(m)))
		for k, v := range mapEntries(m, sorted) {
			dst = appendVarlong(dst, int64(len(k)))
			dst = append(dst, k...)
			dst, err = encodeDefaultDepth(dst, v, node.values, depth+1, sink, sorted)
			if err != nil {
				return nil, err
			}
		}
		return append(dst, 0), nil
	case "record":
		m, err := defaultObjectShape(val, "record")
		if err != nil {
			return nil, err
		}
		sink.nests(depth)
		for _, f := range node.fields {
			fval, exists := m[f.name]
			if !exists {
				if !f.hasDefault {
					return nil, fmt.Errorf("record default missing field %q with no default", truncForError(f.name))
				}
				fval = f.defaultVal
			}
			dst, err = encodeDefaultDepth(dst, fval, f.node, depth+1, sink, sorted)
			if err != nil {
				return nil, err
			}
		}
		return dst, nil
	case "union":
		branch, val, err := pickedBranch(val, node)
		if err != nil {
			return nil, err
		}
		if sink != nil {
			sink.union = true
		}
		return encodeDefaultDepth(appendVarlong(dst, int64(branch)), val, node.branches[branch], depth, sink, sorted)
	default:
		return nil, fmt.Errorf("unsupported default encoding for type %q", node.kind)
	}
}
