package avro

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"slices"
	"unsafe"
)

// convertsLogical reports whether we decode n's logical type into a Go type
// other than the one that its kind has. Only applyCustomTypes asks, at parse. A
// uuid on a string is one, since a [16]byte gets the UUID.
func (n *schemaNode) convertsLogical() bool { return n.time != nil || n.set != nil }

// consumeText returns the text of a JSON string, good until the next call.
func (ctx *jsonDecoder) consumeText() ([]byte, error) {
	start, end, hasEscapes, err := ctx.scanner.consumeStringRaw()
	if err != nil {
		return nil, err
	}
	text := ctx.scanner.data[start:end]
	if hasEscapes {
		ctx.slab.text, err = appendUnescaped(ctx.slab.text[:0], text)
		text = ctx.slab.text
	}
	return text, err
}

// jsonDecoder is the state for schema-guided JSON decoding.
type jsonDecoder struct {
	scanner jsonScanner
	// slab also has the decode options, which a default needs: it decodes
	// through the binary decoder.
	slab *slab
	// suppressLogical makes the next decodeKind, and it alone, decode the raw
	// Avro value and not the logical type's.
	suppressLogical bool
	// ends finds where an object closes, for decodeUnionObject. It is nil
	// until a document needs it.
	ends *objectEnds
	// rejectKeys makes decodeRecord return an error for a key that names no
	// field, rather than skip the key. See [RejectUnknownKeys].
	rejectKeys bool

	// dropping is set while we check the value of a dropped field, for which
	// no custom type runs, and no logical type's Go value is made.
	dropping bool
}

// decodeValue decodes the next JSON value into v as node, through its custom
// types.
func (ctx *jsonDecoder) decodeValue(v reflect.Value, node *schemaNode) error {
	if kindNests(node.kind) {
		if ctx.slab.depth >= maxDepth {
			return errTooDeep
		}
		ctx.slab.depth++
		defer func() { ctx.slab.depth-- }()
	}
	custom := node.decodeJSON != nil && !ctx.dropping
	if node.kind == "union" && !custom {
		return ctx.decodeKind(v, node) // whose branches come here
	}
	fresh := nilPointerOnPath(v)
	var err error
	if custom {
		err = node.decodeJSON(ctx, v, node)
	} else {
		err = ctx.decodeKind(v, node)
	}
	if err != nil && fresh.IsValid() {
		fresh.SetZero()
	}
	return err
}

// decodeKind is decodeValue without the depth check and the custom types.
func (ctx *jsonDecoder) decodeKind(v reflect.Value, node *schemaNode) error {
	// suppressLogical applies to this node's leaf only, never to children.
	raw := ctx.suppressLogical || ctx.dropping
	ctx.suppressLogical = false

	// A union looks at v's pointers before anything allocates one.
	if node.kind == "union" {
		return ctx.decodeUnion(v, node)
	}

	if node.kind == "null" {
		// A null sets the target itself to its zero value, a pointer and
		// an any that has one included, as the binary decoder does.
		return ctx.decodeNull(v)
	}

	to := v
	v = indirectAlloc(v)

	switch node.kind {
	case "boolean":
		b, err := ctx.scanner.consumeBool()
		if err != nil {
			return err
		}
		return setBool(v, b)
	case "int":
		return decodeInteger[int32](ctx, v, node, raw)
	case "long":
		return decodeInteger[int64](ctx, v, node, raw)
	case "float", "double":
		bits := 64
		if node.kind == "float" {
			bits = 32
		}
		f, err := ctx.decodeJSONFloat(bits, node.kind)
		if err != nil {
			return err
		}
		return setFloatValue(v, f, node.kind, bits, ctx.slab)
	case "enum":
		return ctx.decodeEnum(v, node)
	case "string", "bytes", "fixed":
		return ctx.decodeContent(to, node, raw)
	case "array":
		return ctx.decodeArray(v, node)
	case "map":
		return ctx.decodeMap(v, node)
	case "record":
		return ctx.decodeRecord(v, node)
	default:
		return fmt.Errorf("avro json: unsupported schema kind %q", node.kind)
	}
}

// wrapDecodeJSONWithCustomDecoders is wrapDeserWithCustomDecoders for JSON.
func wrapDecodeJSONWithCustomDecoders(decoders []func(any, *SchemaNode) (any, error), sn *SchemaNode, suppressLogical bool) jsonDecodeFn {
	return func(ctx *jsonDecoder, v reflect.Value, node *schemaNode) error {
		if len(decoders) == 0 {
			// With no Decode callback, we decode the raw value.
			ctx.suppressLogical = suppressLogical
			return ctx.decodeKind(v, node)
		}
		start := ctx.scanner.pos
		return decodeCustom(v, decoders, sn, ctx.slab, func(v reflect.Value) error {
			ctx.scanner.pos = start
			ctx.suppressLogical = suppressLogical && intoAny(v) // as rawIntoAny does
			return ctx.decodeKind(v, node)
		})
	}
}

func (ctx *jsonDecoder) decodeNull(v reflect.Value) error {
	if err := ctx.scanner.consumeNull(); err != nil {
		return err
	}
	v.SetZero()
	return nil
}

func decodeInteger[W int32 | int64](ctx *jsonDecoder, v reflect.Value, node *schemaNode, raw bool) error {
	n, err := jsonReadInteger[W](ctx)
	if err != nil {
		return err
	}
	if node.time != nil && !raw {
		return node.time.set(v, int64(n), ctx.slab)
	}
	return setIntegerWire(v, n, node.kind, ctx.slab)
}

// isJSONNullStart reports whether the next token is null. A bare "nan" starts
// with an 'n' as well, so we look at two bytes.
func isJSONNullStart(s *jsonScanner, p byte) bool {
	return p == 'n' && s.peekAt(1) == 'u'
}

// isBareSpecialFloatStart reports whether the next token can be a bare NaN or
// infinity, which parseSpecialFloat then checks. A lowercase one is an error,
// as in Java, fastavro, and goavro.
func isBareSpecialFloatStart(s *jsonScanner, p byte) bool {
	switch p {
	case 'N', 'I':
		return true
	case '-':
		return s.peekAt(1) == 'I'
	}
	return false
}

// decodeJSONFloat decodes a float or a double: a number, +/-Inf for one that
// overflows (goavro writes 1e999), a quoted "NaN" or "Infinity" (Java and we
// write them), a bare one (fastavro before 1.14), or null for NaN (goavro).
func (ctx *jsonDecoder) decodeJSONFloat(bitSize int, typ string) (float64, error) {
	p := ctx.scanner.peek()
	switch {
	case p == '"':
		s, err := ctx.scanner.consumeStringZeroCopy()
		if err != nil {
			return 0, err
		}
		return parseSpecialFloat(s)
	case isJSONNullStart(&ctx.scanner, p):
		if err := ctx.scanner.consumeNull(); err != nil {
			return 0, err
		}
		return math.NaN(), nil
	case isBareSpecialFloatStart(&ctx.scanner, p):
		return parseSpecialFloat(ctx.scanner.consumeBareSpecialFloat())
	default:
		nb, err := ctx.scanner.consumeNumberBytes()
		if err != nil {
			return 0, err
		}
		// This refuses "5.", which ParseFloat takes, and rounds a "float" once.
		f, err := parseJSONNumberAsFloat(unsafe.String(unsafe.SliceData(nb), len(nb)), bitSize)
		if err != nil {
			return 0, fmt.Errorf("avro json: %s: %w", typ, err)
		}
		return f, nil
	}
}

// decodeContent decodes a string, a bytes, or a fixed. A decimal can also be a
// number, which you can write by hand, but not where a CustomType wants its
// bytes. A dropped decimal can be any number.
func (ctx *jsonDecoder) decodeContent(v reflect.Value, node *schemaNode, raw bool) error {
	set := node.set
	if set == nil || raw {
		set = setString
		if node.kind != "string" {
			set = setBytes(node.kind)
		}
	}
	if node.kind == "string" {
		b, err := ctx.consumeText()
		if err != nil {
			return err
		}
		return set(v, b, ctx.slab)
	}
	if c := ctx.scanner.peek(); c != '"' && c != 0 && (!raw || ctx.dropping) && hasDecimalBareNumberArm(node) {
		return ctx.decodeBareDecimal(indirectAlloc(v), node)
	}
	start, end, _, err := ctx.scanner.consumeStringRaw()
	if err != nil {
		return err
	}
	b, err := scanAvroJSONBytes(ctx.scanner.data[start:end])
	if err != nil {
		return err
	}
	// Java enforces this too.
	if node.kind == "fixed" && len(b) != node.size {
		return fmt.Errorf("avro json: fixed value has %d bytes, schema declares %d", len(b), node.size)
	}
	return set(v, b, ctx.slab)
}

func (ctx *jsonDecoder) decodeEnum(v reflect.Value, node *schemaNode) error {
	b, err := ctx.consumeText()
	if err != nil {
		return err
	}
	idx, ok := node.symbolIndex(unsafe.String(unsafe.SliceData(b), len(b)))
	if !ok {
		return fmt.Errorf("avro json: unknown enum symbol %q", truncForError(string(b)))
	}
	return setEnumTarget(v, idx, node.symbols[idx])
}

// hasDecimalBareNumberArm reports whether node also takes a JSON number.
func hasDecimalBareNumberArm(node *schemaNode) bool {
	switch node.logical {
	case "decimal":
		return node.kind == "bytes" || node.kind == "fixed"
	case "big-decimal":
		return node.kind == "bytes"
	}
	return false
}

// decodeBareDecimal decodes a decimal that is a JSON number. We take one that
// does not fit the schema, since JSON from other tools often has such a number,
// as 0.30000000000000004. A target gets it exactly, or an error if it takes the
// decimal's bytes.
func (ctx *jsonDecoder) decodeBareDecimal(v reflect.Value, node *schemaNode) error {
	num, scale, err := ctx.consumeDecimalNumber(node)
	if err != nil || ctx.dropping {
		return err
	}
	r, _ := new(big.Rat).SetString(num)
	if applied, err := setDecimalRat(v, r, max(scale, node.scale), node.kind); applied {
		return err
	}
	b, err := decimalNumberBytes(num, scale, node)
	if err == nil {
		err = chargeDecimalLeaf(b, node.logical)
	}
	if err != nil {
		return err
	}
	return setBytesValue(v, b, node.kind, ctx.slab)
}

// consumeDecimalNumber reads the next JSON number, for the decimal node, and
// returns its text for big.Rat and the smallest scale that can write it.
func (ctx *jsonDecoder) consumeDecimalNumber(node *schemaNode) (num string, scale int, err error) {
	nb, err := ctx.scanner.consumeNumberBytes()
	if err != nil {
		return "", 0, err
	}
	// Neither function below writes the string, and num is not used after src.
	lit := unsafe.String(unsafe.SliceData(nb), len(nb))
	num, scale, ok, err := boundedNumber(lit)
	if err != nil {
		return "", 0, fmt.Errorf("avro json: %s %q: %w", node.logical, truncBytesForError(nb), err)
	}
	if !ok {
		return "", 0, fmt.Errorf("avro json: invalid %s number %q", node.logical, truncBytesForError(nb))
	}
	return num, scale, nil
}

// decimalNumberBytes returns what Encode writes for num, which needs scale, as
// the decimal node, or an error where num does not fit.
func decimalNumberBytes(num string, scale int, node *schemaNode) ([]byte, error) {
	if node.logical != "big-decimal" {
		// We compute no power of ten for a number that does not fit.
		if scale > node.scale {
			return nil, fmt.Errorf("avro json: decimal value %s cannot be represented at scale %d without rounding", truncForError(num), node.scale)
		}
		scale = node.scale
	}
	r, _ := new(big.Rat).SetString(num)
	// A number over the precision decodes, as the bytes of one do.
	b, err := decimalUnscaledBytes(nil, r, scale, 0)
	switch {
	case err != nil:
	case node.logical == "big-decimal":
		b = bigDecimalPayload(b, scale)
	case node.kind == "fixed":
		b, err = appendDecimalFixed(nil, b, node.size)
	}
	if err != nil {
		return nil, fmt.Errorf("avro json: %w", err)
	}
	return b, nil
}

func (ctx *jsonDecoder) decodeArray(v reflect.Value, node *schemaNode) error {
	if err := ctx.scanner.expect('['); err != nil {
		return err
	}
	// An array takes exactly its length, as in Decode.
	if v.Kind() == reflect.Array {
		arrLen := v.Len()
		for i := 0; ; i++ {
			more, err := ctx.scanner.next(i, ']')
			switch {
			case err != nil:
				return err
			case !more && i == arrLen:
				return nil
			case !more:
				return &SemanticError{GoType: v.Type(), AvroType: "array", Err: fmt.Errorf("expected %d elements, got %d", arrLen, i)}
			case i == arrLen:
				return &SemanticError{GoType: v.Type(), AvroType: "array", Err: fmt.Errorf("expected %d elements, got more", arrLen)}
			}
			if err := ctx.chargeZeroByteItem(node); err != nil {
				return err
			}
			if err := ctx.decodeValue(v.Index(i), node.items); err != nil {
				return err
			}
		}
	}
	to, t, err := sliceTarget(v)
	if err != nil {
		return err
	}
	if err := ctx.decodeItems(reflect.NewAt(t, unsafe.Pointer(to)).Elem(), node); err != nil {
		return err
	}
	if v.Kind() == reflect.Interface {
		setBoxed(v, to, t)
	}
	return nil
}

// chargeZeroByteItem counts an item of node toward maxZeroByteItems if it takes
// no bytes on the wire.
func (ctx *jsonDecoder) chargeZeroByteItem(node *schemaNode) error {
	if !node.zeroByteItems {
		return nil
	}
	return ctx.slab.chargeZeroByteItems(1)
}

// decodeItems decodes each element in place, as Decode does. v has its whole
// capacity meanwhile. If an item fails or panics, the deferred call restores
// v's header, and the nil of a pointer that the item was decoding into.
func (ctx *jsonDecoder) decodeItems(v reflect.Value, node *schemaNode) error {
	if node.items.logical == "" && node.items.decodeJSON == nil {
		if n := nativeFor(node.items.kind, v.Type().Elem()); n != nil {
			return n.decodeSlice(ctx, v)
		}
	}
	at := (*sliceHeader)(unsafe.Pointer(v.UnsafeAddr()))
	saved := *at
	var nilElem reflect.Value
	defer func() {
		if nilElem.IsValid() {
			nilElem.SetZero()
		}
		if at != nil {
			*at = saved
		}
	}()
	pointers := v.Type().Elem().Kind() == reflect.Pointer
	v.SetLen(v.Cap())
	n := 0
	for ; ; n++ {
		if more, err := ctx.scanner.next(n, ']'); err != nil {
			return err
		} else if !more {
			break
		}
		if err := ctx.chargeZeroByteItem(node); err != nil {
			return err
		}
		if n == v.Len() {
			v.Grow(1)
			v.SetLen(v.Cap())
		}
		elem := v.Index(n)
		if pointers && elem.IsNil() {
			nilElem = elem
		}
		if err := ctx.decodeValue(elem, node.items); err != nil {
			return err
		}
		nilElem = reflect.Value{}
	}
	at = nil
	// An empty array decodes to a non-nil empty slice.
	if v.IsNil() {
		v.Set(reflect.MakeSlice(v.Type(), 0, 0))
	}
	v.SetLen(n)
	return nil
}

func (ctx *jsonDecoder) decodeMap(v reflect.Value, node *schemaNode) error {
	if err := ctx.scanner.expect('{'); err != nil {
		return err
	}
	var to mapTarget
	if err := to.initMap(v, ctx.slab); err != nil {
		return err
	}
	to.grow(0)
	if typ := to.in.Type(); node.values.logical == "" && node.values.decodeJSON == nil {
		if n := nativeFor(node.values.kind, typ.Elem()); n != nil && n.mapTyp == typ {
			if err := n.decodeEntries(ctx, to.in); err != nil {
				return err
			}
			to.done()
			return nil
		}
	}
	decode := func(v reflect.Value) error { return ctx.decodeValue(v, node.values) }
	for i := 0; ; i++ {
		key, more, err := ctx.nextKey(i)
		if err != nil {
			return err
		}
		if !more {
			to.done()
			return nil
		}
		if err := to.entry(key, decode); err != nil {
			return err
		}
	}
}

// nextKey reads key i of an object and its colon. It returns false at the end.
func (ctx *jsonDecoder) nextKey(i int) (key string, more bool, err error) {
	if more, err = ctx.scanner.next(i, '}'); !more {
		return "", false, err
	}
	if key, err = jsonReadString(ctx); err == nil {
		err = ctx.scanner.expect(':')
	}
	return key, err == nil, err
}

// The jsonRead functions decode a plain primitive without a reflect.Value.
func jsonReadString(c *jsonDecoder) (string, error) {
	b, err := c.consumeText()
	if err != nil {
		return "", err
	}
	return c.slab.string(b, len(b)), nil
}

func jsonReadBool(c *jsonDecoder) (bool, error) { return c.scanner.consumeBool() }

func jsonReadInteger[W int32 | int64](c *jsonDecoder) (W, error) {
	nb, err := c.scanner.consumeNumberBytes()
	if err != nil {
		return 0, err
	}
	n, err := parseJSONInt(nb, int(unsafe.Sizeof(W(0))*8))
	return W(n), err
}

func jsonReadFloat32(c *jsonDecoder) (float32, error) {
	f, err := c.decodeJSONFloat(32, "float")
	return float32(f), err
}
func jsonReadFloat64(c *jsonDecoder) (float64, error) { return c.decodeJSONFloat(64, "double") }

// decodeRecord decodes the object's fields and then the default of each one
// that is absent.
func (ctx *jsonDecoder) decodeRecord(v reflect.Value, node *schemaNode) error {
	if err := ctx.scanner.expect('{'); err != nil {
		return err
	}
	var to recordTarget
	err := node.deserRecord.target(&to, v, ctx.slab)
	if err != nil {
		return err
	}
	seen := make([]bool, len(node.fields))
	// A field that two keys name, its name and an alias, is an error. seenKey
	// has the key of each field once one key is no field name, and until then
	// each field's key is its name.
	var seenKey []string
	for n := 0; ; n++ {
		if more, err := ctx.scanner.next(n, '}'); err != nil {
			return err
		} else if !more {
			break
		}
		key, err := ctx.scanner.consumeStringZeroCopy()
		if err != nil {
			return err
		}
		if err := ctx.scanner.expect(':'); err != nil {
			return err
		}
		idx, ok := node.fieldIdx[key]
		if !ok {
			if ctx.rejectKeys {
				return fmt.Errorf("avro json: record %q has no field %q", truncForError(node.fullname()), truncForError(key))
			}
			if err := ctx.scanner.skipValue(); err != nil {
				return err
			}
			continue
		}
		// A repeated key decodes again, into what the first one stored, so a
		// map or a record can get the keys of both.
		if seen[idx] {
			prev := node.fields[idx].name
			if seenKey != nil {
				prev = seenKey[idx]
			}
			if prev != key {
				return fmt.Errorf("avro json: record %q field %q resolved from both %q and %q in the same JSON object",
					truncForError(node.fullname()), truncForError(node.fields[idx].name), truncForError(prev), truncForError(key))
			}
		}
		seen[idx] = true
		if seenKey == nil && key != node.fields[idx].name {
			seenKey = make([]string, len(node.fields))
			for i, s := range seen {
				if s {
					seenKey[i] = node.fields[i].name
				}
			}
		}
		if seenKey != nil {
			seenKey[idx] = key
		}
		if f := &node.fields[idx]; f.dropped {
			if err := ctx.dropValue(f.node); err != nil {
				return recordFieldError(nil, f.name, err)
			}
		} else if err := ctx.decodeField(&to, node, idx, false); err != nil {
			return err
		}
	}
	for i := range node.fields {
		f := &node.fields[i]
		if seen[i] {
			continue
		}
		if !f.hasDefault {
			return fmt.Errorf("avro json: record %q missing required field %q", truncForError(node.fullname()), truncForError(f.name))
		}
		if !f.dropped && !ctx.dropping {
			if err := ctx.decodeField(&to, node, i, true); err != nil {
				return err
			}
		}
	}
	to.done()
	return nil
}

// decodeField decodes the next JSON value into field idx of the target, or with
// fill, the field's default.
func (ctx *jsonDecoder) decodeField(to *recordTarget, node *schemaNode, idx int, fill bool) (err error) {
	f := &node.fields[idx]
	decode := func(v reflect.Value) error {
		if fill {
			return ctx.applyFieldDefault(v, node, idx)
		}
		return ctx.decodeValue(v, f.node)
	}
	switch {
	case to.mapping == nil:
		err = to.field(idx, f.name, decode)
	case !to.mapping.unmapped(idx):
		var v, fresh reflect.Value
		if v, fresh, err = fieldByIndex(to.in, to.mapping.indices[idx]); err == nil {
			err = decode(v)
		}
		if err != nil && fresh.IsValid() {
			fresh.SetZero()
		}
	case !fill:
		// Its JSON must be valid. We do not check it as f's type, as the
		// binary decoder cannot for a field it skips.
		err = ctx.scanner.skipValue()
	}
	if err != nil && fill {
		return defaultFieldError(to.typ, f.name, err)
	} else if err != nil {
		return recordFieldError(to.typ, f.name, err)
	}
	return nil
}

// dropValue checks the next JSON value as one of the writer's node.
func (ctx *jsonDecoder) dropValue(node *schemaNode) error {
	outer := ctx.dropping
	ctx.dropping = true
	var x any
	err := ctx.decodeValue(reflect.ValueOf(&x).Elem(), node)
	ctx.dropping = outer
	return err
}

// applyFieldDefault decodes the default's binary into target as a present field
// decodes, custom types included. A default can be zero bytes long.
func (ctx *jsonDecoder) applyFieldDefault(target reflect.Value, node *schemaNode, idx int) error {
	// The schema's own buffer is the src, uncopied. DecodeJSON ignores
	// [AliasInput], so nothing aliases it.
	enc, err := node.serRecord.fields[idx].readDefault()
	if err != nil {
		return err
	}
	_, err = node.deserRecord.fields[idx].fn.into(enc, target, ctx.slab)
	return err
}

func (ctx *jsonDecoder) decodeUnion(v reflect.Value, node *schemaNode) error {
	p := ctx.scanner.peek()

	// A null takes the null branch before we allocate for a *T, or is an error
	// where there is none, as in Java and fastavro.
	if isJSONNullStart(&ctx.scanner, p) {
		if unionBranchOfKind(node, "null") == nil {
			return fmt.Errorf("avro json: union has no null branch but value is null at offset %d", ctx.scanner.pos)
		}
		return ctx.decodeNull(v)
	}

	// Each branch follows v's pointers itself, so that a CustomType can return
	// a pointer, as in deserUnion.deser.

	// An object is a tagged value, or a bare record or map.
	if p == '{' {
		return ctx.decodeUnionObject(v, node)
	}

	return ctx.decodeUnionBare(v, node, p)
}

func (ctx *jsonDecoder) decodeUnionObject(v reflect.Value, node *schemaNode) error {
	// We may read the object twice, but count its zero-byte items once.
	savedPos, savedItems := ctx.scanner.pos, ctx.slab.zeroByteItems
	// If the bare form fails too, we return the tagged form's error.
	var taggedErr error
	var tagKey string // a first key that names a branch
	tagPos := -1      // where its value starts

	ctx.scanner.pos++ // consume '{'
	ctx.scanner.skipWhitespace()
	if ctx.scanner.peek() != '}' {
		key, err := ctx.scanner.consumeStringZeroCopy()
		if err == nil {
			if branch := findUnionBranch(node, key); branch != nil {
				// The object is the tagged form if it closes after this value.
				// We look for that before we decode, so that we never decode a
				// bare value into the target as the branch, or again at each
				// level above. A key that names a container branch must also
				// have a value that can start the branch, since a map can have
				// a key "map".
				colonErr := ctx.scanner.expect(':')
				fits := colonErr == nil && jsonTokenMatchesBranch(ctx.scanner.peek(), branch)
				container := kindNests(branch.kind)
				if colonErr == nil {
					tagKey, tagPos = key, ctx.scanner.pos
				}
				if colonErr == nil && (fits || !container) && (container || !fits || !ctx.writtenBare(node, branch, key)) && ctx.closesAfterValue() {
					err := ctx.decodeBranchInto(v, node, branch)
					if err == nil {
						return ctx.scanner.expect('}')
					}
					// A container's error is final, since reading the object
					// again would be 2^depth. So is a scalar's error if the
					// object is its tagged form, as in Decode.
					if container || errors.Is(err, errTooDeep) || fits && ctx.isTaggedForm(branch, tagPos) {
						return err
					}
					taggedErr = err
				}
			}
		}
	}

	if tagPos >= 0 && ctx.onlyTagged(node, tagKey, tagPos) {
		if taggedErr == nil {
			taggedErr = fmt.Errorf("avro json: no union branch matched at offset %d", savedPos)
		}
		return taggedErr
	}
	ctx.scanner.pos, ctx.slab.zeroByteItems = savedPos, savedItems
	if err := ctx.decodeUnionBare(v, node, '{'); err != nil {
		// A single key that names a branch is the tagged form, so the error is
		// the branch's, as in Decode.
		if taggedErr != nil {
			return taggedErr
		}
		return err
	}
	return nil
}

// onlyTagged reports whether the object with key, whose value is at pos,
// has no other key and is no bare value of the union: its bare form would be
// a record without a field of that name, which would drop the value.
func (ctx *jsonDecoder) onlyTagged(union *schemaNode, key string, pos int) bool {
	i := slices.IndexFunc(union.branches, func(b *schemaNode) bool { return kindNests(b.kind) && b.kind != "array" })
	if i < 0 || union.branches[i].kind == "map" {
		return false
	}
	if _, ok := union.branches[i].fieldIdx[key]; ok {
		return false
	}
	ctx.scanner.pos = pos
	return ctx.closesAfterValue() && ctx.scanner.skipValue() == nil && ctx.scanner.peek() == '}'
}

// closesAfterValue reports whether the object closes after the next value. It
// is true for a value that does not end, whose decode then returns the error.
func (ctx *jsonDecoder) closesAfterValue() bool {
	if p := ctx.scanner.peek(); p == '{' || p == '[' {
		if ctx.ends == nil {
			ctx.ends = new(objectEnds)
		}
		return ctx.ends.closesAfter(ctx.scanner.data, ctx.scanner.pos)
	}
	saved := ctx.scanner.pos
	err := ctx.scanner.skipValue()
	closes := err != nil || ctx.scanner.peek() == '}'
	ctx.scanner.pos = saved
	return closes
}

// objectEnds finds the arrays and objects that an object closes right after. It
// looks only at brackets and strings, and reads each part of the document once,
// however deep the objects nest.
type objectEnds struct {
	from, to int      // the part we have read
	closes   []uint64 // a bit for each byte from `from`, set where such a value starts
	open     []int    // where each array or object we are in starts
}

func (e *objectEnds) closesAfter(data []byte, pos int) bool {
	if pos < e.from || pos >= e.to {
		e.read(data, pos)
	}
	at := pos - e.from
	return e.closes[at/64]&(1<<(at%64)) != 0
}

// read reads the array or object at pos.
func (e *objectEnds) read(data []byte, pos int) {
	e.from, e.closes, e.open = pos, e.closes[:0], e.open[:0]
	set := func(start int) {
		at := start - pos
		for len(e.closes) <= at/64 {
			e.closes = append(e.closes, 0)
		}
		e.closes[at/64] |= 1 << (at % 64)
	}
	// A value deeper than this is past maxDepth: a level is at most two
	// brackets, with its tag. So we only count it.
	const most = 2*maxDepth + 2
	deeper := 0
	i := pos
	for ; i < len(data); i++ {
		switch data[i] {
		case '{', '[':
			if len(e.open) == most {
				deeper++
			} else {
				e.open = append(e.open, i)
			}
			continue
		case '"':
			for i++; i < len(data) && data[i] != '"'; i++ {
				if data[i] == '\\' {
					i++
				}
			}
			continue
		case '}', ']':
		default:
			continue
		}
		if deeper > 0 {
			deeper--
			continue
		}
		start := e.open[len(e.open)-1]
		e.open = e.open[:len(e.open)-1]
		next := i + 1
		for next < len(data) && (data[next] == ' ' || data[next] == '\t' || data[next] == '\n' || data[next] == '\r') {
			next++
		}
		if next < len(data) && data[next] == '}' {
			set(start)
		}
		if len(e.open) == 0 {
			break
		}
	}
	for _, start := range e.open {
		set(start)
	}
	e.to = min(i+1, len(data))
	for len(e.closes) <= (e.to-pos)/64 {
		e.closes = append(e.closes, 0)
	}
}

// isTaggedForm reports whether the object is the tagged form of branch: its
// value at pos decodes as branch into a new any with no custom types, and the
// object closes after it. We ask only after a decode failed, which was then for
// the target, a custom type, or the reader, as it would be in Decode.
func (ctx *jsonDecoder) isTaggedForm(branch *schemaNode, pos int) bool {
	savedPos, bypass := ctx.scanner.pos, ctx.slab.bypassCustom
	ctx.scanner.pos, ctx.slab.bypassCustom = pos, true
	var x any
	v := reflect.ValueOf(&x).Elem()
	var err error
	if branch.resolved != nil {
		err = ctx.decodeKind(v, branch) // as the writer reads it
	} else {
		err = ctx.decodeValue(v, branch)
	}
	closes := err == nil && ctx.scanner.peek() == '}'
	ctx.scanner.pos, ctx.slab.bypassCustom = savedPos, bypass
	return closes
}

// decodeBranchInto decodes the next value into v as branch. A scalar that fails
// leaves v as it was, for the next branch.
func (ctx *jsonDecoder) decodeBranchInto(v reflect.Value, union, branch *schemaNode) error {
	as := branch // the branch whose rules v follows
	if branch.resolved != nil {
		union, as = branch.resolved.union, branch.resolved.branch
	}
	var t unionTarget
	if unionShapeOf(union).target(&t, v, unionClass(as), ctx.slab.taggedUnions && as != nil) {
		if err := ctx.decodeValue(t.dst(v), branch); err != nil {
			return err
		}
	} else {
		cell := t.cell()
		if err := ctx.decodeValue(cell, branch); err != nil {
			return err
		}
		t.store(cell)
	}
	if as != nil {
		ctx.wrapBranch(v, union, as)
	}
	return nil
}

// wrapBranch wraps the value at v in the TaggedUnions envelope of branch.
// unionEmitTag keeps the key byte-identical to the encode side's.
func (ctx *jsonDecoder) wrapBranch(v reflect.Value, union, branch *schemaNode) {
	if ctx.slab.taggedUnions {
		wrapEnvelope(v, unionEmitTag(union, branch, ctx.slab.tagLogicalTypes).text())
	}
}

// derefNoAlloc follows the non-nil pointers at v and returns the first value
// that is not one.
func derefNoAlloc(v reflect.Value) reflect.Value {
	for range maxIndirectDepth {
		if v.Kind() != reflect.Pointer || v.IsNil() {
			break
		}
		v = v.Elem()
	}
	return v
}

func (ctx *jsonDecoder) decodeUnionBare(v reflect.Value, node *schemaNode, p byte) error {
	if branch := ctx.writerBranch(node, p); branch != nil {
		return ctx.decodeBranchInto(v, node, branch)
	}
	// lastErr is the error that branchErr keeps, and oneErr is that of the last
	// branch that the value can be.
	var lastErr, oneErr error
	var tried int
	for _, branch := range node.branches {
		// decodeUnion took any null, so an 'n' is not one here.
		if branch.kind == "null" {
			continue
		}
		if !jsonTokenMatchesBranch(p, branch) {
			continue
		}
		savedPos := ctx.scanner.pos
		if err := ctx.decodeBranchInto(v, node, branch); err == nil {
			return nil
		} else if errors.Is(err, errTooDeep) {
			return err
		} else {
			tried++
			lastErr = branchErr(lastErr, err)
			// We try only the first container that fits, or we would do 2^depth
			// work in a recursive union. Use the tagged form for a later one.
			// After a scalar we try the next: a long after an int that
			// overflows.
			if kindNests(branch.kind) {
				oneErr = err
				break
			}
			if ctx.scanner.pos = savedPos; ctx.canStart(p, branch) {
				oneErr = err
			}
		}
	}
	if lastErr != nil {
		// A value that only one branch can be is that branch's value, so the
		// error is the branch's, as Decode returns. A value that no branch can
		// be gets the error of the branch we tried only when we tried one.
		switch ctx.unionBranchesFor(node, p) {
		case 0:
			if tried == 1 {
				return lastErr
			}
		case 1:
			return oneErr
		}
		return &causeError{fmt.Sprintf("avro json: no union branch matched at offset %d", ctx.scanner.pos), lastErr}
	}
	return fmt.Errorf("avro json: no union branch matched at offset %d", ctx.scanner.pos)
}

// writerBranch returns the branch of a writer's union that the bare value is,
// by the writer's logical types, since by the reader's it could be an earlier
// branch. It returns nil for a union that is no writer's, and where the token
// leaves no choice.
func (ctx *jsonDecoder) writerBranch(union *schemaNode, p byte) *schemaNode {
	var n int
	for _, branch := range union.branches {
		if branch.resolved != nil && jsonTokenMatchesBranch(p, branch) {
			n++
		}
	}
	if n < 2 || p == '{' || p == '[' {
		return nil
	}
	for _, branch := range union.branches {
		if !jsonTokenMatchesBranch(p, branch) {
			continue
		}
		if ctx.writes(branch) {
			return branch
		}
	}
	return nil
}

// writtenBare reports whether the object of the value at the scanner, whose key
// names branch, a scalar, is a map or a record of a writer's union: the logical
// type of the branch refuses the value, which the reader can take.
func (ctx *jsonDecoder) writtenBare(union, branch *schemaNode, key string) bool {
	if branch.resolved == nil || branch.logical == "" || ctx.writes(branch) || !slices.ContainsFunc(union.branches, func(b *schemaNode) bool { return b.kind == "map" || b.kind == "record" }) {
		return false
	}
	pos := ctx.scanner.pos
	defer func() { ctx.scanner.pos = pos }()
	return !ctx.onlyTagged(union, key, pos)
}

// writes reports whether the JSON value at the scanner is a value of branch, a
// scalar branch of a writer's union, by the writer's own logical type.
func (ctx *jsonDecoder) writes(branch *schemaNode) bool {
	pos := ctx.scanner.pos
	var x any
	var err error
	if hasDecimalBareNumberArm(branch) && ctx.scanner.peek() != '"' {
		_, _, err = ctx.consumeDecimalNumber(branch) // which computes no power of ten
	} else {
		err = ctx.decodeKind(reflect.ValueOf(&x).Elem(), branch)
	}
	ctx.scanner.pos = pos
	return err == nil
}

// unionBranchesFor returns how many branches of the union, other than null, the
// bare JSON value at the scanner, which starts with p, can be.
func (ctx *jsonDecoder) unionBranchesFor(union *schemaNode, p byte) int {
	var n int
	for _, branch := range union.branches {
		if branch.kind == "null" {
			continue
		}
		if ctx.canStart(p, branch) {
			n++
		}
	}
	return n
}

// canStart reports whether the value can be one of branch. A string is a float
// only as NaN or an infinity, and an enum only as a symbol.
func (ctx *jsonDecoder) canStart(p byte, branch *schemaNode) bool {
	if !jsonTokenMatchesBranch(p, branch) {
		return false
	}
	if p != '"' || branch.kind != "float" && branch.kind != "double" && branch.kind != "enum" {
		return true
	}
	pos := ctx.scanner.pos
	s, err := ctx.scanner.consumeStringZeroCopy()
	ctx.scanner.pos = pos
	switch {
	case err != nil:
		return true // the decode returns the error
	case branch.kind == "enum":
		_, ok := branch.symbolIndex(s)
		return ok
	}
	_, err = parseSpecialFloat(s)
	return err == nil
}

func jsonTokenMatchesBranch(p byte, branch *schemaNode) bool {
	switch p {
	case '"':
		switch branch.kind {
		case "string", "enum", "bytes", "fixed":
			return true
		case "float", "double":
			return true // NaN/Infinity strings
		}
	case 't', 'f':
		return branch.kind == "boolean"
	case '[':
		return branch.kind == "array"
	case '{':
		return branch.kind == "record" || branch.kind == "map"
	default: // digit or '-'
		switch branch.kind {
		case "int", "long", "float", "double":
			return true
		case "bytes", "fixed":
			// A decimal can also be a number; see decodeContent.
			return hasDecimalBareNumberArm(branch)
		}
	}
	return false
}
