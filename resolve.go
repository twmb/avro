package avro

import (
	"fmt"
	"math"
	"reflect"
	"slices"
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
// A decimal and a big-decimal are incompatible, since only a big-decimal has
// its scale in its bytes.
//
// We do not convert between units of time: a long that the writer wrote as
// timestamp-millis is a count of microseconds to a timestamp-micros reader.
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
	m, err := matchSchemas(reader.node, writer.node)
	if err != nil {
		return nil, err
	}
	// The canonical form does not tell which type a reference names where the
	// text does not define the type.
	if writer == reader || canonEqual(reader, writer) && writer.textDefines == nil && reader.textDefines == nil {
		return reader, nil
	}
	if m.badDefault != nil {
		return nil, m.badDefault
	}
	newCtx := func() *resolveCtx {
		return &resolveCtx{
			parts:    m.parts,
			seen:     make(map[nodePair]*resolved),
			custom:   reader.custom,
			skippers: &recordSkippers{walk: writer.zeroByteSkip != nil},
		}
	}
	return &Schema{
		ser:           reader.ser,
		deser:         newCtx().decoder(reader.node, writer.node).deser,
		node:          reader.node,
		full:          reader.full,
		custom:        reader.custom,
		zeroByteSkip:  reader.zeroByteSkip,
		textDefines:   reader.textDefines,
		resolveWriter: writer,
		resolveReader: reader,
		// We build this on first use, since a binary decode never needs it.
		resolveJSON: sync.OnceValue(func() *schemaNode {
			ctx := newCtx()
			ctx.json = make(map[nodePair]*schemaNode)
			return ctx.jsonNode(reader.node, writer.node)
		}),
		// The canonical form is the reader's, and so is the single-object
		// header. DecodeSingleObject takes the writer's header as well.
	}, nil
}

type resolveCtx struct {
	parts  map[nodePair][]int // schemaMatch.parts
	seen   map[nodePair]*resolved
	json   map[nodePair]*schemaNode // see jsonRecord
	custom map[*schemaNode]*customWiring
	// skippers has the skippers of dropped fields, and those of [SkipUnknown].
	skippers *recordSkippers
}

// resolved is the decoder of a writer's node that is read as a reader's.
type resolved struct {
	deser deserfn
	// same is whether deser is the reader node's own, so that a container can
	// use its own too.
	same bool
}

// decoder returns the decoder of w read as r.
func (ctx *resolveCtx) decoder(r, w *schemaNode) *resolved {
	d := ctx.plain(r.def(), w.def())
	if cw := ctx.custom[r]; cw != nil && len(cw.decoders) > 0 {
		return &resolved{deser: customWrappedDeser(cw, d.deser)}
	}
	return d
}

// plain is decoder without the custom types of r, which can differ for each
// reference to one type. A pair can be inside itself, as a linked list's node
// is. We return a decoder there that calls the pair's own, which is not built
// yet.
func (ctx *resolveCtx) plain(r, w *schemaNode) *resolved {
	pair := nodePair{r, w}
	d := ctx.seen[pair]
	switch {
	case d == nil:
		d = new(resolved)
		ctx.seen[pair] = d
		if d.deser = ctx.build(r, w); d.deser == nil {
			d.deser, d.same = r.deser, true
		}
	case d.deser == nil:
		return &resolved{deser: func(src []byte, v reflect.Value, sl *slab) ([]byte, error) { return d.deser(src, v, sl) }}
	}
	return d
}

// build returns the decoder of w read as r, without r's custom types, or nil
// where r's own decoder reads what w writes.
func (ctx *resolveCtx) build(r, w *schemaNode) deserfn {
	to := ctx.parts[nodePair{r, w}]
	switch {
	case r.kind == "union" && w.kind != "union":
		// The wire has no union index, so we cannot use deserUnion.deser.
		// branch runs the same code, so both share one TaggedUnions contract.
		rb := r.branches[to[0]]
		u, inner := ctx.unionOf(r, rb), unionBranchDeser(rb, ctx.decoder(rb, w).deser)
		return func(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
			return u.branch(src, v, sl, 0, inner)
		}
	case r.kind == "union":
		branches := make([]*schemaNode, len(to))
		for i := range to {
			branches[i] = r.branches[to[i]]
		}
		u := ctx.unionOf(r, branches...)
		for i, rb := range branches {
			u.fns = append(u.fns, unionBranchDeser(rb, ctx.decoder(rb, w.branches[i]).deser))
		}
		if len(branches) == 2 && w.branches[0].kind == "null" {
			return deserNullUnion(u)
		}
		return u.deser
	case w.kind == "union":
		// The reader is no union, so a TaggedUnions tag would be the name of
		// the writer's branch on a value that you know no union for.
		u := &deserUnion{noWrap: true}
		for _, wb := range w.branches {
			u.fns = append(u.fns, ctx.plain(r, wb.def()).deser)
		}
		return u.deser
	case r.kind != w.kind:
		return promotions[w.kind+">"+r.kind].deser(r.deser)
	}
	switch r.kind {
	case "record":
		return ctx.record(r, w, to)
	case "enum":
		if slices.Equal(r.symbols, w.symbols) {
			return nil
		}
		symbols := r.symbols
		return func(src []byte, v reflect.Value, _ *slab) ([]byte, error) {
			idx, src, err := readVarint(src)
			if err != nil {
				return nil, err
			}
			if idx < 0 || int(idx) >= len(to) {
				return nil, fmt.Errorf("enum index %d out of range [0, %d)", idx, len(to))
			}
			return src, setEnumTarget(indirectAlloc(v), to[idx], symbols[to[idx]])
		}
	// The least size of an item is the writer's: an int read as a double can
	// take one byte.
	case "array":
		if d := ctx.decoder(r.items, w.items); !d.same {
			return (&deserItems{deserItem: d.deser, min: w.items.minBytes}).array
		}
	case "map":
		if d := ctx.decoder(r.values, w.values); !d.same {
			return (&deserItems{deserItem: d.deser, min: 1 + w.values.minBytes}).entries
		}
	}
	return nil // a primitive or a fixed, or a container of the same
}

// unionOf returns the reader's union r, without fns, for values that decode as
// branches. The tags are the reader's: an int read as a long is tagged long.
func (ctx *resolveCtx) unionOf(r *schemaNode, branches ...*schemaNode) *deserUnion {
	u := &deserUnion{shape: readerShape(r, ctx.custom, branches...)}
	for _, rb := range branches {
		name, _ := unionBranchNames(rb)
		u.branchNames = append(u.branchNames, name)
		u.logicalNames = append(u.logicalNames, unionEmitTag(r, rb, true))
	}
	return u
}

// noWire is the wire type of a field that the writer lacks: it takes no bytes.
var noWire = &schemaNode{kind: "null"}

// record returns the decoder of the writer's fields in wire order, and then of
// the reader's fields that the writer lacks. to has the reader's field for each
// of the writer's.
func (ctx *resolveCtx) record(r, w *schemaNode, to []int) deserfn {
	most := max(len(w.fields), len(r.fields)) // unless each has a field that the other lacks
	dr := &deserRecord{
		fields: make([]deserRecordField, 0, most),
		names:  make([]string, len(r.fields)),
	}
	dr.skips.node, dr.skips.skippers = &schemaNode{fields: make([]fieldNode, 0, most)}, ctx.skippers
	added := make([]bool, len(r.fields))
	add := func(i int, wire *schemaNode, fn deserfn) {
		f := &r.fields[i]
		dr.names[i], added[i] = f.name, true
		dr.fields = append(dr.fields, deserRecordField{name: f.name, idx: i, fn: fn})
		dr.skips.node.fields = append(dr.skips.node.fields, fieldNode{node: wire})
	}
	for i, wf := range w.fields {
		if to[i] >= 0 {
			add(to[i], wf.node, ctx.decoder(r.fields[to[i]].node, wf.node).deser)
			continue
		}
		skip := buildSkip(wf.node, ctx.skippers)
		dr.fields = append(dr.fields, deserRecordField{idx: -1, fn: func(src []byte, _ reflect.Value, sl *slab) ([]byte, error) { return skip(src, sl) }})
		dr.skips.node.fields = append(dr.skips.node.fields, fieldNode{node: wf.node})
	}
	for i := range r.fields {
		if added[i] {
			continue
		}
		encoded, _ := r.serRecord.fields[i].readDefault() // schemaMatch has checked it
		deser := customWrappedDeser(ctx.custom[r.fields[i].node], r.fields[i].node.deser)
		// Decoding never writes to its src, so we do not copy encoded. With
		// [AliasInput], a value that you must not write to can point into it.
		add(i, noWire, func(src []byte, v reflect.Value, sl *slab) ([]byte, error) {
			_, err := deser(encoded, v, sl)
			return src, err
		})
	}
	return dr.deser
}

// defaultChargeSink has the error of a default that cannot be written. The
// schema still parses, since a reader that drops the field never writes it, and
// an encoder that needs the default returns err.
type defaultChargeSink struct {
	err error
	// nest is how many levels the default nests, itself included, or 0 for a
	// scalar.
	nest int
	// union is whether the default has a value in a union.
	union bool
	// room is what is left of maxDefaultWork.
	room int
}

// maxDefaultWork, plus the size of the defaults, bounds the bytes that a
// schema's defaults encode to, plus one for each value inside. A default of {}
// takes each field's own default, so a few KiB of records that each have two of
// the one before encode to GiBs. It also bounds the steps of defaultResolver.
const maxDefaultWork = 16 << 20

var (
	errDefaultsTooLarge = fmt.Errorf("the schema's defaults encode to more than %d bytes plus %d for each value and key in them and the bytes of their strings and keys, counting each value as one more byte", maxDefaultWork, defaultValueSize)
	errDefaultSteps     = fmt.Errorf("the schema's defaults take more than %d steps plus %d for each value and key in them and the bytes of their strings and keys to check", maxDefaultWork, defaultValueSize)
)

// defaultValueSize is what a value or a key of a default counts, beyond its
// string. It is more than they encode to, at most 23 bytes beyond the string
// (a charge for the value and its union, a union's index, a number or a length,
// and a terminator), so a default that takes nothing from another always fits.
const defaultValueSize = 32

// defaultsSize returns the size of a parse's defaults: defaultValueSize for
// each value and key, plus their strings. It counts values and not text, so
// that every way to parse a schema has one bound.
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
	if err != nil && s.err == nil {
		s.err = err
	}
}

// encodeDefaultCharged encodes what resolveDefault returned, and returns how
// deep that nests and why it cannot be written, if so. It takes what it uses
// off room. A default with no end that goes through a union is only such an
// error, since the data can still have the field.
func encodeDefaultCharged(val any, node *schemaNode, room *int) ([]byte, int, error, error) {
	sink := defaultChargeSink{room: *room}
	b, err := encodeDefaultDepth(nil, val, node, 0, &sink)
	if *room = sink.room - len(b); *room < 0 && err == nil {
		err = errDefaultsTooLarge
	}
	if err == errTooDeep && sink.union {
		return nil, 0, err, nil
	}
	return b, sink.nest, sink.err, err
}

// encodeDefaultDepth appends the encoding of val, which resolveDefault made for
// node, so its type and its branches are known to fit. An absent nested record
// field is filled from its own default. A default with no finite encoding,
// because a required field recurses into its own type (record R{ R self = {}
// }), would otherwise recurse forever; the wire codec's maxDepth turns that
// into an errTooDeep parse error, and a finite default nests far below it.
func encodeDefaultDepth(dst []byte, val any, node *schemaNode, depth int, sink *defaultChargeSink) ([]byte, error) {
	if depth >= maxDepth && kindNests(node.kind) {
		return nil, errTooDeep
	}
	if sink.room--; sink.room < len(dst) {
		return nil, errDefaultsTooLarge
	}
	switch node.kind {
	case "null":
		return dst, nil
	case "boolean":
		return appendBool(dst, val.(bool)), nil
	case "int":
		return appendVarint(dst, val.(int32)), nil
	case "long":
		return appendVarlong(dst, val.(int64)), nil
	case "float":
		return appendUint32(dst, math.Float32bits(val.(float32))), nil
	case "double":
		return appendUint64(dst, math.Float64bits(val.(float64))), nil
	case "string":
		return doSerString(dst, val.(string)), nil
	case "bytes", "fixed":
		b := val.([]byte)
		sink.record(chargeDecimalLeaf(b, node.logical))
		if node.kind == "fixed" {
			return append(dst, b...), nil
		}
		return appendBytes(dst, b), nil
	case "enum":
		i, _ := node.symbolIndex(val.(string))
		return appendVarint(dst, int32(i)), nil
	case "union":
		branch, val, err := pickedBranch(val, node)
		if err != nil {
			return nil, err
		}
		sink.union = true
		return encodeDefaultDepth(appendVarlong(dst, int64(branch)), val, node.branches[branch], depth, sink)
	}
	if sink.nest <= depth {
		sink.nest = depth + 1
	}
	var err error
	switch node.kind {
	case "array":
		arr := val.([]any)
		dst = appendVarlong(dst, int64(len(arr)))
		if len(arr) == 0 {
			return dst, nil
		}
		bodyStart := len(dst)
		for _, item := range arr {
			if dst, err = encodeDefaultDepth(dst, item, node.items, depth+1, sink); err != nil {
				return nil, err
			}
		}
		sink.record(arrayZeroByteEncodeCompliance(len(dst) == bodyStart, len(arr)))
		return append(dst, 0), nil
	case "map":
		m := val.(map[string]any)
		dst = appendVarlong(dst, int64(len(m)))
		if len(m) == 0 {
			return dst, nil
		}
		for k, v := range inOrder(m) {
			if dst, err = encodeDefaultDepth(doSerString(dst, k), v, node.values, depth+1, sink); err != nil {
				return nil, err
			}
		}
		return append(dst, 0), nil
	case "record":
		m := val.(map[string]any)
		for _, f := range node.fields {
			fval, ok := m[f.name]
			if !ok {
				fval = f.defaultVal
			}
			if dst, err = encodeDefaultDepth(dst, fval, f.node, depth+1, sink); err != nil {
				return nil, err
			}
		}
	}
	return dst, nil
}
