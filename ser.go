package avro

import (
	"cmp"
	"encoding"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

type serfn func([]byte, reflect.Value, int) ([]byte, error)

// maxDepth bounds how deeply a schema or a value nests, since a stack overflow
// is fatal in Go: cyclic Go input on encode, or wire data for a recursive
// schema on decode, would recurse without limit. A record, an array, and a map
// each count one level. A union, a pointer, and a leaf count none, since a
// union's branch is never a union.
const maxDepth = 1000

// trying and picked are bits of a value's depth. trying is set inside a branch
// that unionTags.write tries. A union there that needs a look at everything
// below it returns errUndecided. picked is set inside the branch that write
// picks after a try fails. A union there picks as well, and tries nothing.
const (
	trying = 1 << 30
	picked = 1 << 29
)

var errUndecided = errors.New("avro: undecided union branch")

// tooDeep reports whether depth is past maxDepth.
func tooDeep(depth int) bool { return depth&^(trying|picked) >= maxDepth }

var errTooDeep = errors.New("avro: recursion limit exceeded (cyclic or pathologically deep input)")

// AppendEncode appends the Avro binary encoding of v to dst. See
// [Schema.Decode] for the Go-to-Avro type mapping. On top of the types listed
// there, we also accept:
//   - [encoding/json.Number] for any numeric Avro type (int, long, float,
//     double)
//   - RFC 3339 strings for timestamp and date logical types
//   - [*big.Rat], [big.Rat], float32, float64, [encoding/json.Number], and
//     numeric strings for decimal logical types
//   - [encoding.TextAppender], [encoding.TextMarshaler], and []byte for
//     string types (and vice versa for [encoding.TextUnmarshaler])
//   - string (hex-dash UUID format) for fixed(16) UUID logical types
//   - Tagged union maps (map[string]any{"typeName": value}) for union types,
//     as produced by [Schema.Decode] with [TaggedUnions]
//
// In a union, we try these branches in order, and write the first that takes v:
//
//   - the branch that a tagged union map names; a map of another Go type, such
//     as a map[string]string, is first a value of a map branch, or of a record
//     that has its key
//   - the null branch, if v is nil
//   - the branch whose logical type is for v's Go type, such as a decimal for a
//     [*big.Rat], or whose [CustomType] has v's type as its GoType
//   - the branch that v's Go type names, such as "long" for an int or an int64,
//     "int" for an int32, and "bytes" for a []byte
//   - every branch, in the schema's order
//
// A [time.Time] is a timestamp before it is a date, and a [time.Duration] is
// time-micros before it is time-millis. Note that a time.Duration is never a
// plain number in a union with either of those two, so a duration too large for
// time-millis is an error, even if the union has a long.
func (s *Schema) AppendEncode(dst []byte, v any, opts ...Opt) ([]byte, error) {
	rv := reflect.ValueOf(v)
	if !rv.IsValid() {
		// nil is valid for null schemas and unions with a null branch.
		switch s.node.kind {
		case "null":
			return dst, nil
		case "union":
			if _, ok := s.node.tags.branchByKind("null"); ok {
				return s.encode(dst, rv)
			}
		}
		return nil, nilEncodeError(s.node.kind)
	}
	return s.encode(dst, rv)
}

// encode appends the encoding of v to dst. Where the schema has an array of
// zero-byte items, zeroByteSkip then counts those items in what we wrote, as
// Decode does, so that we never write a value that Decode refuses. We count
// once the value is written, as AppendEncodeJSON does, so that a union picks
// its branch the same way on both encoders.
func (s *Schema) encode(dst []byte, v reflect.Value) ([]byte, error) {
	out, err := s.ser(dst, v, 0)
	if err != nil || s.zeroByteSkip == nil {
		return out, err
	}
	sl := slabPool.Get().(*slab)
	_, err = s.zeroByteSkip(out[len(dst):], sl)
	sl.put()
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Encode encodes v as Avro binary. It is shorthand for AppendEncode(nil, v).
func (s *Schema) Encode(v any, opts ...Opt) ([]byte, error) {
	return s.AppendEncode(nil, v, opts...)
}

///////////
// UNION //
///////////

type serUnion struct {
	fns []serfn
	// tags is the union's name lookup, shared with its schemaNode, so that both
	// encoders and the JSON decoder resolve a tag, or a Go type's name, through
	// one table.
	tags *unionTags
}

// tagged reports whether v, behind its pointers and interfaces, is a single-key
// map whose key names a branch, and returns the branch index, the key, and the
// value.
func (t *unionTags) tagged(v reflect.Value) (i int, key string, inner reflect.Value, ok bool) {
	v, err := indirect(v)
	if err != nil || v.Kind() != reflect.Map || v.Type().Key().Kind() != reflect.String || v.Len() != 1 {
		return 0, "", v, false
	}
	if v.Type() == mapStringAnyType {
		for k, x := range v.Interface().(map[string]any) {
			if i, ok = t.branchByName(k); ok && x == nil {
				return i, k, reflect.Zero(anyType), true
			}
			return i, k, reflect.ValueOf(x), ok
		}
	}
	iter := v.MapRange()
	iter.Next()
	key = iter.Key().String()
	i, ok = t.branchByName(key)
	return i, key, iter.Value(), ok
}

// pick returns the branch that a union writes v as, for a v that nests, with v
// or the value inside its tagged form. If no branch takes v, i is -1 and err
// says why, or is nil for a union with no branches.
//
// If v's kind, keys, and scalars do not decide, we look at everything inside v,
// so write first tries the branches that nextBranch returns.
func (t *unionTags) pick(v reflect.Value, depth int) (i int, inner reflect.Value, err error) {
	if i, inner, ok := t.pickByShape(v, depth); ok {
		return i, inner, nil
	}
	if depth&trying != 0 {
		return -1, v, errUndecided
	}
	c := bareCheck{custom: t.custom}
	return c.branch(t, v, wrote{}, depth)
}

// pickByShape is pick where the kind of v, its keys, and then its scalars leave
// one branch, which is most values, so that we do not look at all of v.
func (t *unionTags) pickByShape(v reflect.Value, depth int) (i int, inner reflect.Value, ok bool) {
	p, err := indirect(v)
	if err != nil {
		return 0, v, false
	}
	if tag, tagged, isTagged, ok := t.pickTagged(p); isTagged {
		return tag, tagged, ok
	}
	if null, ok := t.branchByKind("null"); ok && len(t.branches) == 2 {
		return 1 - null, v, true
	}
	for _, scalars := range [...]bool{false, true} {
		i = -1
		for j, n := range t.branches {
			if !t.encodes(n) && !shapeFits(n, p, scalars, depth) {
				continue
			}
			if ok = i < 0; !ok {
				break
			}
			i = j
		}
		if ok || i < 0 {
			break
		}
	}
	return i, v, ok
}

// write writes v, which nests, with encode, as the branch that pick returns. If
// no branch takes v, out is nil and err is what pick returns. p is the value
// behind v's pointers, and first is what prefer returns. nextBranch uses the
// spare capacity of dst.
//
// We write a branch that can take v without a look at all of v, and go on to
// the next if it refuses v. Where such a branch has a union to pick from
// inside, each try would encode everything inside v again, and so would the
// unions there: 2^depth times. So we try one such branch and then pick. A union
// inside that branch that would have to pick returns errUndecided. The unions
// inside the branch that we pick then try nothing.
func (t *unionTags) write(dst []byte, v, p reflect.Value, first []int, depth int, encode func(i int, v reflect.Value, depth int) ([]byte, error)) (out []byte, err error) {
	isTagged := false
	if p.Kind() == reflect.Map && (p.Len() == 1 || p.Type() != mapStringAnyType) {
		var i int
		var inner reflect.Value
		var ok bool
		if i, inner, isTagged, ok = t.pickTagged(p); ok {
			return encode(i, inner, depth)
		}
	}
	f := t.facts.Load()
	if f == nil {
		f = t.newFacts()
		t.facts.Store(f)
	}
	if f.only >= 0 && !isTagged {
		return encode(f.only, v, depth)
	}
	var refused error
	tried := -1
	for at := 0; !isTagged && tried < 0 && depth&picked == 0; { // only pick knows if a tagged v is a bare value
		var i int
		var flat bool
		if i, flat, at = t.nextBranch(f.branches, dst, p, first, at, depth); i < 0 {
			break
		}
		d := depth
		if !flat {
			d |= trying
		}
		if out, err = encode(i, v, d); err == nil {
			return out, nil
		}
		if !flat && depth&trying != 0 {
			return nil, errUndecided
		} else if errors.Is(err, errUndecided) || errors.Is(err, errTooDeep) {
			break
		} else if !flat {
			tried, refused = i, err
		}
	}
	if err != nil {
		depth |= picked
	}
	i, inner, err := t.pick(v, depth)
	switch {
	case i < 0:
		return nil, err
	case i == tried:
		return nil, refused
	}
	return encode(i, inner, depth)
}

// nextBranch returns the first branch from at on that p, which nests, does not
// rule out by its kind, its keys, or one scalar, or -1. first is what prefer
// returns. flat is branchFacts.flat, or false for a branch in first, and next
// is the at to go on from.
func (t *unionTags) nextBranch(facts []branchFacts, dst []byte, p reflect.Value, first []int, at, depth int) (i int, flat bool, next int) {
	for ; at < len(first); at++ {
		if n := t.branches[first[at]]; kindNests(n.kind) && (t.encodes(n) || shapeFits(n, p, false, depth)) {
			return first[at], false, at + 1
		}
	}
	var typ *byte // the type of a struct
	var m map[string]any
	shape := takesArray
	switch k, t := p.Kind(), p.Type(); {
	case t == mapStringAnyType:
		m, shape = p.Interface().(map[string]any), takesMap
	case k == reflect.Map:
		shape = takesMap
	case k == reflect.Struct:
		typ, shape = (*byte)((*eface)(unsafe.Pointer(&t)).data), takesRecord
	case t == arrayRecordType:
		shape = takesRecord
	}
	for ; at < len(first)+len(facts); at++ {
		i := at - len(first)
		b := &facts[i]
		if b.takes&shape == 0 {
			continue
		}
		if n := t.branches[i]; b.leaf {
			if !shapeFits(n, p, false, depth) {
				continue
			}
		} else if n.serRecord != nil && !b.sure {
			if m == nil && !b.alone {
				fits := b.fits.Load()
				if typ == nil || typ != fits {
					if n.serRecord.misfits(p, false, depth) {
						continue
					} else if typ != nil && fits == nil {
						b.fits.Store(typ)
					}
				}
			} else if m != nil && b.tell >= 0 {
				f := &n.serRecord.fields[b.tell]
				if _, ok := m[f.name]; !ok && !f.hasDefault {
					continue
				}
			}
			if b.look {
				if r, err := n.serRecord.open(p); err != nil {
					continue
				} else if _, err := r.scalar(dst[len(dst):], b.tell, depth); err != nil {
					continue
				}
			}
		}
		return i, b.flat, at + 1
	}
	return -1, false, at
}

// unionFacts is what write and nextBranch know of a union.
type unionFacts struct {
	only     int // the other branch of a union of null and one other, or -1
	branches []branchFacts
}

// takesMap, takesRecord, and takesArray are bits for the Go values that nest: a
// map, a struct or an ArrayRecord, and another slice or array.
const (
	takesMap = 1 << iota
	takesRecord
	takesArray
)

type branchFacts struct {
	takes int  // what the branch can take, by its kind
	sure  bool // a CustomType encodes the branch, and may take any value
	leaf  bool // the branch does not nest
	alone bool // the branch is the union's one record, and needs no look
	// flat is whether the branch has no union to pick from inside.
	flat bool
	// tell is the index of the record's field that the fewest other branches
	// can have, or -1. With look, that is by the field's type too, and so we
	// look at its value. We do not for a record that has only scalars.
	tell int
	look bool
	// fits is the first struct type that we found to have the record's fields.
	// Finding it out takes a sync.Map lookup, and most unions meet few types.
	fits atomic.Pointer[byte]
}

func (t *unionTags) newFacts() *unionFacts {
	null, nullable := t.branchByKind("null")
	if nullable && len(t.branches) == 2 {
		return &unionFacts{only: 1 - null}
	}
	type key struct {
		field, kind string
		name        nameKey
	}
	// fields calls fn with each field of n that a value must have or, with
	// typed, each scalar by its type too. A union of many wide records costs
	// too much to compare in full, so we look at 1024 fields or so. A worse
	// first try is all that we lose.
	most := 1 + 1024/(1+len(t.branches))
	fields := func(n *schemaNode, typed bool, fn func(i int, k key)) {
		for i := range min(len(n.fields), most) {
			f := &n.serRecord.fields[i]
			if !typed && !f.hasDefault {
				fn(i, key{field: f.name})
			} else if typed && f.meta.quick() {
				typ := n.fields[i].node
				if typ.kind == "union" {
					null, _ := typ.tags.branchByKind("null")
					typ = typ.branches[1-null]
				}
				fn(i, key{f.name, typ.kind, typ.name})
			}
		}
	}
	var records, maps int
	need := make(map[key]int)
	for _, n := range t.branches {
		switch n.kind {
		case "map":
			maps++
		case "record":
			records++
			fields(n, false, func(_ int, k key) { need[k]++ })
			fields(n, true, func(_ int, k key) { need[k]++ })
		}
	}
	facts := &unionFacts{only: -1, branches: make([]branchFacts, len(t.branches))}
	for i, n := range t.branches {
		b, room := &facts.branches[i], most
		b.sure, b.flat, b.tell = t.encodes(n), flat(n, make(map[*schemaNode]bool), &room), -1
		switch {
		case b.sure:
			b.takes = takesMap | takesRecord | takesArray
		case nullable && i == null:
		case n.kind == "array":
			b.takes = takesArray
		case n.kind == "map":
			b.takes = takesMap
		case n.kind == "record":
			b.takes = takesMap | takesRecord
		default:
			b.takes, b.leaf = takesRecord|takesArray, true
		}
		if n.kind != "record" {
			continue
		}
		least := records + maps // a field that every branch can have tells none apart
		scalars := !slices.ContainsFunc(n.serRecord.fields, func(f serRecordField) bool { return !f.meta.quick() })
		for _, look := range [...]bool{false, true} {
			if look && scalars {
				break // a try costs no more than a look
			}
			fields(n, look, func(i int, k key) {
				if need[k] < least {
					b.tell, b.look, least = i, look, need[k]
				}
			})
		}
		b.alone = records == 1 && !b.look
	}
	return facts
}

// canHaveKey reports whether a value of n, bare, can have the key.
func (n *schemaNode) canHaveKey(key string) bool {
	return n.kind == "map" || n.kind == "record" && slices.Contains(n.serRecord.names, key)
}

// pickTagged is pickByShape for a map that can be the tagged form of a value,
// or a string or a symbol, and otherwise returns false for isTagged.
func (t *unionTags) pickTagged(p reflect.Value) (i int, inner reflect.Value, isTagged, ok bool) {
	if p.Kind() == reflect.Map && p.Type() != mapStringAnyType && implementsTextMarshaler(p.Type()) {
		return 0, p, true, false
	}
	i, key, inner, isTagged := t.tagged(p)
	if !isTagged || len(t.branches) > 16 {
		return 0, p, isTagged, false // looking at the one branch it names costs less
	}
	for _, n := range t.branches {
		if t.encodes(n) || n.canHaveKey(key) {
			return 0, p, true, false // it can be bare too
		}
	}
	return i, inner, true, true
}

// flat reports whether n has no union inside, at any depth, with two or more
// branches besides null of which one nests. It takes each node that it looks at
// off room, also one that it has seen, and returns false when there is no more.
func flat(n *schemaNode, seen map[*schemaNode]bool, room *int) bool {
	if *room--; *room < 0 {
		return false
	}
	if seen[n] {
		return true
	}
	seen[n] = true
	switch n.kind {
	case "array":
		return flat(n.items, seen, room)
	case "map":
		return flat(n.values, seen, room)
	case "record":
		for i := range n.fields {
			if !flat(n.fields[i].node, seen, room) {
				return false
			}
		}
	case "union":
		_, nullable := n.tags.branchByKind("null")
		for _, b := range n.branches {
			if kindNests(b.kind) && (len(n.branches) > 2 || !nullable) || !flat(b, seen, room) {
				return false
			}
		}
	}
	return true
}

// encodes reports whether a CustomType encodes n.
func (t *unionTags) encodes(n *schemaNode) bool {
	w := t.custom[n]
	return w != nil && w.encode != nil
}

// shapeFits reports whether n can take p, which nests, going by p's kind, and
// for a record by the keys that p has and, with scalars, by its scalars.
func shapeFits(n *schemaNode, p reflect.Value, scalars bool, depth int) bool {
	if kindNests(n.kind) {
		return kindFits(n, p) && (n.kind != "record" || !n.serRecord.misfits(p, scalars, depth))
	}
	if p.Kind() == reflect.Map {
		return false
	}
	_, err := n.ser(nil, p, depth) // a leaf, whose encoder ends here
	return err == nil
}

// kindFits reports whether n, an array, a map, or a record, can take a value of
// p's type.
func kindFits(n *schemaNode, p reflect.Value) bool {
	switch k := p.Kind(); n.kind {
	case "array":
		return (k == reflect.Slice || k == reflect.Array) && p.Type() != arrayRecordType
	case "map":
		return k == reflect.Map
	default:
		return k == reflect.Map || k == reflect.Struct || p.Type() == arrayRecordType
	}
}

// valueNests reports whether v is a value that can have values inside it.
func valueNests(v reflect.Value) bool {
	_, ok := nested(v)
	return ok
}

// nested returns the value behind v's pointers and interfaces, and whether it
// can have values inside it.
func nested(v reflect.Value) (p reflect.Value, ok bool) {
	p, err := indirect(v)
	if err != nil {
		return p, false
	}
	switch p.Kind() {
	case reflect.Map:
		return p, !p.IsNil()
	case reflect.Struct:
		return p, true
	case reflect.Slice:
		return p, !p.IsNil() && p.Type().Elem().Kind() != reflect.Uint8
	case reflect.Array:
		return p, p.Type().Elem().Kind() != reflect.Uint8
	}
	return p, false
}

// bareCheck finds whether a schema's encoder takes a value without encoding
// the value. We look at each value once per schema: encoding it instead would try
// the maps inside it as both forms again, which is 2^depth.
type bareCheck struct {
	custom map[*schemaNode]*customWiring
	keys   recordKeys
	seen   map[bareSeen]error
}

// recordKeys is which keys of a map a record must have a field for. A record
// ignores the others as it encodes, so where the map can be the tagged form of
// a value that the branch refused, we would drop what you wrote.
type recordKeys uint8

const (
	noKeys recordKeys = iota
	someKey
	everyKey
)

// keysFor returns the keys that a bare record must have for a one-key map
// whose key names n, and whose value v is refused by n. The map reads as the
// tagged form if v is a value of n but for a value inside v.
func keysFor(n *schemaNode, v reflect.Value) recordKeys {
	if fitsTag(n, v) {
		return everyKey
	}
	return someKey
}

type bareSeen struct {
	n    *schemaNode
	keys recordKeys
	v, w valueID
}

// valueID says where a value is, which is the same each time we get to it. It
// is zero for a value that has no place, such as nil.
type valueID struct {
	t reflect.Type
	p unsafe.Pointer
}

func valueIDOf(v reflect.Value) valueID {
	v, err := indirect(v)
	switch {
	case err != nil:
		return valueID{}
	case v.Kind() == reflect.Map:
		return valueID{v.Type(), v.UnsafePointer()}
	case v.CanAddr():
		return valueID{v.Type(), v.Addr().UnsafePointer()}
	case v.CanInterface():
		// A value in an interface: Interface gives the pointer that the
		// interface has, rather than one to a copy.
		x := v.Interface()
		return valueID{v.Type(), (*eface)(unsafe.Pointer(&x)).data}
	}
	return valueID{}
}

// wrote is what you wrote where a CustomType made the value that we look at,
// which can have keys that you did not write.
type wrote struct {
	made bool
	v    reflect.Value // invalid if you wrote nothing here
}

// has reports whether you wrote key k of a map.
func (w wrote) has(k reflect.Value) bool { return !w.made || w.key(k.String()).v.IsValid() }

// key returns what you wrote at key k of a map.
func (w wrote) key(k string) wrote {
	p, err := indirect(w.v)
	if w.v = (reflect.Value{}); w.made && err == nil && p.Kind() == reflect.Map && p.Type().Key().Kind() == reflect.String {
		w.v = p.MapIndex(reflect.ValueOf(k).Convert(p.Type().Key()))
	}
	return w
}

// index returns what you wrote at index i of an array.
func (w wrote) index(i int) wrote {
	p, err := indirect(w.v)
	if w.v = (reflect.Value{}); w.made && err == nil && (p.Kind() == reflect.Slice || p.Kind() == reflect.Array) && i < p.Len() {
		w.v = p.Index(i)
	}
	return w
}

// fitsTag reports whether v can be a value of n but for a value inside it, by
// the kind of v. A map is a map, or a record with a field for one of its keys.
func fitsTag(n *schemaNode, v reflect.Value) bool {
	p, err := indirect(v)
	if err != nil {
		return true
	}
	switch p.Kind() {
	case reflect.Struct:
		return n.kind == "record"
	case reflect.Slice, reflect.Array:
		if p.Type() == arrayRecordType {
			return n.kind == "record"
		}
		return n.kind == "array" || p.Type().Elem().Kind() == reflect.Uint8
	case reflect.Map:
		if n.kind != "record" || p.Type().Key().Kind() != reflect.String || p.Len() == 0 {
			return n.kind == "map" || n.kind == "record"
		}
		for it := p.MapRange(); it.Next(); {
			if slices.Contains(n.serRecord.names, it.Key().String()) {
				return true
			}
		}
		return false
	}
	return true
}

// errDropsKey is the error of a record that has no field for a key it must have.
var errDropsKey = errors.New("a key of the map is not a field of the record")

// branch is pick for a union inside the value too, where c.keys can say that
// the branch must have the keys of v.
func (c *bareCheck) branch(t *unionTags, v reflect.Value, w wrote, depth int) (i int, inner reflect.Value, err error) {
	outer := c.keys
	defer func() { c.keys = outer }()
	// take returns branch i, which the union writes v as. The union knows
	// nothing of the maps around it, nor of what you wrote, so neither changes
	// which branch it takes, but the branch can still drop a key.
	take := func(i int, v reflect.Value, w wrote) (int, reflect.Value, error) {
		if outer > c.keys || w.made {
			c.keys = max(outer, c.keys)
			if err := c.refuses(t.branches[i], v, w, depth); err != nil {
				return -1, v, err
			}
		}
		return i, v, nil
	}
	c.keys = noKeys
	tag, key, tagged, isTagged := t.tagged(v)
	var tagErr error
	if isTagged {
		// We document the tagged form as a map[string]any, so a map whose
		// values have one type is a map's or a record's value where it can be.
		if p, _ := indirect(v); p.Type().Elem().Kind() != reflect.Interface {
			for i, n := range t.branches {
				if n.canHaveKey(key) && c.refuses(n, v, wrote{}, depth) == nil {
					return take(i, v, w)
				}
			}
		}
		if tagErr = c.refuses(t.branches[tag], tagged, wrote{}, depth); tagErr == nil {
			return take(tag, tagged, w.key(key))
		}
		c.keys = keysFor(t.branches[tag], tagged)
	}
	null, hasNull := t.branchByKind("null")
	first, then, _ := t.prefer(v)
	for _, i := range slices.Concat(first, then) {
		if c.refuses(t.branches[i], v, wrote{}, depth) == nil {
			return take(i, v, w)
		}
	}
	for i, n := range t.branches {
		if hasNull && i == null && len(t.branches) == 2 {
			continue // v is not nil
		}
		e := c.refuses(n, v, wrote{}, depth)
		if e == nil {
			return take(i, v, w)
		}
		err = branchErr(err, e)
	}
	return -1, v, cmp.Or(tagErr, err)
}

// refuses returns the error that n's encoder gives for v, or an error if v has
// a map whose keys n's records would drop; see recordKeys. w is what you wrote
// for v, where v is not that.
func (c *bareCheck) refuses(n *schemaNode, v reflect.Value, w wrote, depth int) (refused error) {
	if tooDeep(depth) && kindNests(n.kind) {
		return nil // n's encoder gives errTooDeep, which no other branch avoids
	}
	if c.keys == noKeys {
		w = wrote{}
	}
	if key := (bareSeen{n, c.keys, valueIDOf(v), valueIDOf(w.v)}); key.v.p != nil && valueNests(v) {
		if refused, ok := c.seen[key]; ok {
			return refused
		}
		if c.seen == nil {
			c.seen = make(map[bareSeen]error)
		}
		c.seen[key] = nil // for a value that contains itself
		defer func() { c.seen[key] = refused }()
	}
	if custom := c.custom[n]; custom != nil && custom.encode != nil {
		out, err := custom.encode(v)
		if err != nil {
			return err
		}
		if !w.made && c.keys != noKeys {
			w = wrote{true, v}
		}
		v = out
	}
	if !valueNests(v) {
		_, err := n.ser(nil, v, depth)
		return err
	}
	p, _ := indirect(v)
	isMap := p.Kind() == reflect.Map && p.Type().Key().Kind() == reflect.String
	switch {
	case n.kind == "union":
		i, _, err := c.branch(n.tags, v, w, depth)
		if i >= 0 || len(n.branches) == 2 && unionBranchOfKind(n, "null") != nil {
			return err
		}
		return unionNoMatch(v, err)
	case n.kind == "array" && (p.Kind() == reflect.Slice || p.Kind() == reflect.Array) && p.Type() != arrayRecordType:
		if err := arrayZeroByteEncodeCompliance(n.zeroByteItems, p.Len()); err != nil {
			return err
		}
		for i := range p.Len() {
			if err := c.refuses(n.items, p.Index(i), w.index(i), depth+1); err != nil {
				return err
			}
		}
		return nil
	case n.kind == "map" && isMap:
		for it := p.MapRange(); it.Next(); {
			k := it.Key().String()
			if err := validateJSONNumberMapKey(k, p.Type().Key(), "map"); err != nil {
				return err
			}
			if err := c.refuses(n.values, it.Value(), w.key(k), depth+1); err != nil {
				return err
			}
		}
		return nil
	case n.kind == "record":
		r, err := n.serRecord.open(p)
		if err != nil {
			return err
		}
		known := 0
		for i := range n.serRecord.fields {
			f := &n.serRecord.fields[i]
			value, err := r.at(i)
			if err != nil {
				return err
			}
			if err = f.defaultErr; value.IsValid() {
				known++
				err = c.refuses(n.fields[i].node, value, w.key(f.name), depth+1)
			}
			if err != nil {
				return recordFieldError(p.Type(), f.name, err)
			}
		}
		if !isMap || known == p.Len() || c.keys == noKeys {
			return nil
		} else if known == 0 {
			return errDropsKey
		} else if c.keys == someKey {
			return nil
		}
		for it := p.MapRange(); it.Next(); {
			if !slices.Contains(n.serRecord.names, it.Key().String()) && w.has(it.Key()) {
				return errDropsKey
			}
		}
		return nil
	}
	// A value of the wrong kind, whose encoder ends here.
	_, err := n.ser(nil, v, depth)
	return err
}

// quick reports whether misfits can encode a field to see if it fits: it is a
// scalar, or a scalar or null, that no CustomType encodes.
func (m *fieldMeta) quick() bool {
	if m == nil || m.hasCustomType {
		return false
	}
	switch m.avroType {
	case "boolean", "int", "long", "float", "double", "string", "bytes", "enum", "fixed":
		return true
	case "nullunion":
		return m.inner.quick()
	}
	return false
}

// recordValue is a value that s encodes: an ArrayRecord, a map with string
// keys, or a struct.
type recordValue struct {
	s       *serRecord
	v       reflect.Value
	m       map[string]any // v, where it is one
	row     ArrayRecord    // v, where it is one
	mapping *cachedMapping // of v's type, where it is a struct
}

// open returns v as a recordValue, or an error if v is no value of a record, or
// lacks a field for any value of its type.
func (s *serRecord) open(v reflect.Value) (recordValue, error) {
	r, ok := s.fit(v)
	switch {
	case ok:
		return r, nil
	case r.mapping != nil:
		err := *r.mapping.err // the caller can add a field path to it
		return r, &err
	case v.Type() == arrayRecordType:
		return r, &SemanticError{GoType: arrayRecordType, AvroType: "record", Err: fmt.Errorf("record has %d fields, value has %d", len(s.fields), len(r.row))}
	}
	return r, semErr(v, "record")
}

// fit is open for a caller that needs no error, which would allocate.
func (s *serRecord) fit(v reflect.Value) (r recordValue, ok bool) {
	r = recordValue{s: s, v: v}
	switch t := v.Type(); {
	case t == mapStringAnyType:
		r.m = v.Interface().(map[string]any)
		return r, true
	case t == arrayRecordType:
		r.row = *(*ArrayRecord)(addressOf(v))
		return r, len(r.row) == len(s.fields)
	case v.Kind() == reflect.Struct:
		r.mapping = loadFieldMapping(s.names, &s.mapped, t, false)
		return r, r.mapping.err == nil
	default:
		return r, v.Kind() == reflect.Map && t.Key().Kind() == reflect.String
	}
}

// at returns the value of field i. It returns the zero Value for a field that
// the map lacks or that omitzero omits, which we write as its default or, if it
// has none, as null.
//
// A map's keys match the schema's names. An alias means nothing on encode.
func (r *recordValue) at(i int) (reflect.Value, error) {
	f := &r.s.fields[i]
	var value any
	switch {
	case r.mapping != nil:
		fv := fieldByIndexZero(r.v, r.mapping.indices[i])
		if r.mapping.omitzero[i] && valueIsZero(fv) && f.omitsZero() {
			return reflect.Value{}, nil
		}
		return fv, nil
	case r.row != nil:
		value = r.row[i]
	default:
		var ok bool
		if r.m != nil {
			// MapIndex would allocate a copy of the value.
			value, ok = r.m[f.name]
		} else {
			t := r.v.Type()
			if err := validateJSONNumberMapKey(f.name, t.Key(), "record"); err != nil {
				return reflect.Value{}, err
			}
			key := f.nameVal
			if t.Key() != key.Type() {
				key = key.Convert(t.Key())
			}
			if fv := r.v.MapIndex(key); fv.IsValid() {
				return fv, nil
			}
		}
		if !ok {
			if !f.hasDefault {
				return reflect.Value{}, missingKeyError(r.v.Type(), f.name)
			}
			return reflect.Value{}, nil
		}
	}
	// A nil is a zero any. reflect.ValueOf(nil) would be the zero Value, which
	// says that the field is absent.
	if value == nil {
		return reflect.Zero(anyType), nil
	}
	return reflect.ValueOf(value), nil
}

// ser encodes a union value. A value that nests, which includes every tagged
// one, goes to unionTags.write. Any other nests nothing unless a CustomType
// makes it a value that does. For it we try the branches that v's Go type is
// for, as Java, fastavro, and hamba do, and then every branch.
func (s *serUnion) ser(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	// A nil goes to the null branch, so that a nil []byte is not empty bytes.
	if isNilValue(v) {
		if nullIdx, ok := s.tags.branchByKind("null"); ok {
			return appendVarint(dst, int32(nullIdx)), nil
		}
	}
	return s.tags.encode(dst, v, s.tags.branches, depth, func(i int, v reflect.Value, depth int) ([]byte, error) {
		return s.fns[i](appendVarint(dst, int32(i)), v, depth)
	})
}

// encode encodes v, which is not nil, as the branch that takes it. branch
// appends v to dst as branch i.
func (t *unionTags) encode(dst []byte, v reflect.Value, branches []*schemaNode, depth int, branch func(i int, v reflect.Value, depth int) ([]byte, error)) ([]byte, error) {
	var lastErr error
	first, then, only := t.prefer(v)
	for _, list := range [...][]int{first, then} {
		for _, i := range list {
			if kindNests(branches[i].kind) {
				continue
			}
			out, err := branch(i, v, depth)
			if err == nil {
				return out, nil
			}
			lastErr = branchErr(lastErr, err)
		}
	}
	if only {
		return nil, unionNoMatch(v, lastErr)
	}
	return t.tryAll(dst, v, branches, first, depth, branch)
}

// tryAll encodes v, which no branch of prefer took, as the first branch in
// order that takes it, so a whole float or a json.Number can be an int, as we
// document. branch encodes a value as the branch at an index.
//
// A 2-branch null union, which only EncodeJSON sends here, never tries null for
// a value that is not nil, so that a CustomType is called as often as in
// Encode, and it returns its value branch's own error.
func (t *unionTags) tryAll(dst []byte, v reflect.Value, branches []*schemaNode, first []int, depth int, branch func(i int, v reflect.Value, depth int) ([]byte, error)) ([]byte, error) {
	null := -1 // the null branch of a 2-branch null union
	if len(branches) == 2 {
		if i, ok := t.branchByKind("null"); ok {
			null = i
		}
	}
	var lastErr error
	if p, ok := nested(v); ok {
		out, err := t.write(dst, v, p, first, depth, branch)
		if err == nil && out != nil || errors.Is(err, errTooDeep) {
			return out, err
		}
		lastErr = err
	} else {
		// This tries the branches of prefer again, so we do not take the
		// caller's error.
		for i := range branches {
			if i == null {
				continue
			}
			out, err := branch(i, v, depth)
			if err == nil || errors.Is(err, errTooDeep) || errors.Is(err, errUndecided) {
				return out, err
			}
			lastErr = branchErr(lastErr, err)
		}
	}
	if null >= 0 && lastErr != nil {
		return nil, lastErr
	}
	return nil, unionNoMatch(v, lastErr)
}

// unionNoMatch is the error for v in a union that no branch takes, where
// lastErr is the error that branchErr kept from the branches, or nil. An
// untyped nil gets the error that Encode returns for nil at the top level.
func unionNoMatch(v reflect.Value, lastErr error) error {
	if _, err := indirect(v); err == errEncodeNil {
		return nilEncodeError("union")
	}
	const text = "no matching branch"
	e := &SemanticError{AvroType: "union"}
	if v.IsValid() {
		e.GoType = v.Type()
	}
	if lastErr != nil {
		e.Err = &causeError{text, lastErr}
	} else {
		e.Err = errors.New(text)
	}
	return e
}

// misfits reports whether s does not take v, a map, a struct, or an
// ArrayRecord, going by the fields that v lacks and, with scalars, by the
// fields that do not nest.
func (s *serRecord) misfits(v reflect.Value, scalars bool, depth int) bool {
	isMap := v.Kind() == reflect.Map
	if isMap && v.Type() != mapStringAnyType {
		return false // we look at another map type in full
	}
	r, ok := s.fit(v)
	if !ok || !isMap && !scalars {
		return !ok
	}
	var buf []byte
	var err error
	for i := range s.fields {
		if !scalars {
			if _, ok := r.m[s.fields[i].name]; !ok && !s.fields[i].hasDefault {
				return true
			}
		} else if buf, err = r.scalar(buf[:0], i, depth); err != nil {
			return true
		}
	}
	return false
}

// scalar writes field i to dst, or nothing for a field that is no scalar, a
// field that the value lacks but has a default, and a nil.
func (r *recordValue) scalar(dst []byte, i, depth int) ([]byte, error) {
	value, err := r.at(i)
	if err != nil {
		return nil, err
	}
	if f := &r.s.fields[i]; f.meta.quick() && value.IsValid() && (value.Kind() != reflect.Interface || !value.IsNil()) {
		return f.fn(dst, value, depth&^trying+1)
	}
	return dst, nil
}

// unionTypeNameForValue returns the Avro primitive kind that v's Go type names
// directly, "null" for a nil, or "" for a value that a union tries each branch
// for. A json.Number is one: it can be an int, a long, a float, or a double.
func unionTypeNameForValue(v reflect.Value) string {
	v, err := indirect(v)
	switch {
	case !v.IsValid() || err == errIndirectDeep || err == nil && v.Type() == jsonNumberType:
		return ""
	case err != nil:
		return "null"
	case v.Kind() == reflect.Array && v.Type().Elem().Kind() == reflect.Uint8:
		return "bytes"
	}
	return primitiveOf(v.Type())
}

// A branch index is a varint, so index 0 is byte 0 and index 1 is byte 2.

// serNullUnion encodes ["null", T].
func serNullUnion(u *serUnion) serfn { return serNullUnionAt(u, 1, 0, 2) }

// serNullSecondUnion encodes [T, "null"].
func serNullSecondUnion(u *serUnion) serfn { return serNullUnionAt(u, 0, 2, 0) }

// valIdx is T's index in the union.
func serNullUnionAt(u *serUnion, valIdx int, nullByte, valByte byte) serfn {
	return func(dst []byte, v reflect.Value, depth int) ([]byte, error) {
		// Only a value of a nilable kind can be nil or, behind its pointers and
		// interfaces, a tagged union map.
		if k := v.Kind(); k == reflect.Invalid || isNilableKind(k) {
			if isNilValue(v) {
				return append(dst, nullByte), nil
			}
			// For any value but a map with one key, pick returns valIdx.
			if p, err := indirect(v); err == nil && p.Kind() == reflect.Map && p.Len() == 1 {
				i, inner, err := u.tags.pick(v, depth)
				if i < 0 {
					return nil, err
				}
				tag := valByte
				if i != valIdx {
					tag = nullByte
				}
				return u.fns[i](append(dst, tag), inner, depth)
			}
		}
		return u.fns[valIdx](append(dst, valByte), v, depth)
	}
}

// isNilValue reports whether v is a nil to a union with a null branch: no value,
// or a nil pointer, map, slice, chan, or func behind any pointers and
// interfaces. The unsafe path tests only the outer pointer, so it leaves a type
// that isNilableKind names to the reflect path. A value past maxIndirectDepth
// pointers is not nil, and errors where we encode it.
func isNilValue(v reflect.Value) bool {
	v, _ = indirect(v)
	return !v.IsValid() || isNilableKind(v.Kind()) && v.IsNil()
}

// isNilableKind reports whether a value of kind k can be a nil to isNilValue.
func isNilableKind(k reflect.Kind) bool {
	switch k {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func:
		return true
	}
	return false
}

////////////////
// PRIMITIVES //
////////////////

var serPrimitive = map[string]serfn{
	"null":    serNull,
	"boolean": serBoolean,
	"int":     serInt,
	"long":    serLong,
	"float":   serFloat,
	"double":  serDouble,
	"bytes":   serBytes,
	"string":  serString,
}

// A var, since a union that tries "null" first would allocate one each time.
var errNonNil = errors.New("cannot encode non-nil value as null")

func serNull(dst []byte, v reflect.Value, _ int) ([]byte, error) {
	if !isNilValue(v) {
		return dst, errNonNil
	}
	return dst, nil
}

func avroBool(v reflect.Value) (bool, error) {
	if v.Kind() != reflect.Bool {
		return false, semErr(v, "boolean")
	}
	return v.Bool(), nil
}

// serValue returns the encoder of kind. get returns what v, which is no
// pointer, is on the wire, and write appends that. EncodeJSON calls get too,
// and writes JSON.
func serValue[W any](kind string, get func(reflect.Value) (W, error), write func([]byte, W) []byte) serfn {
	return func(dst []byte, v reflect.Value, _ int) ([]byte, error) {
		v, err := indirect(v)
		if err != nil {
			return nil, nilAs(err, kind)
		}
		w, err := get(v)
		if err != nil {
			return nil, err
		}
		return write(dst, w), nil
	}
}

var (
	serBoolean = serValue("boolean", avroBool, appendBool)
	serInt     = serValue("int", func(v reflect.Value) (int64, error) { return avroInteger(v, "int") }, appendVarlong)
	serLong    = serValue("long", func(v reflect.Value) (int64, error) { return avroInteger(v, "long") }, appendVarlong)
	serFloat   = serValue("float", avroFloat32Bits, appendUint32)
	serDouble  = serValue("double", func(v reflect.Value) (float64, error) { return avroFloat(v, "double", 64) },
		func(dst []byte, f float64) []byte { return appendUint64(dst, math.Float64bits(f)) })
	serBytes = serValue("bytes", func(v reflect.Value) ([]byte, error) { return bytesOf(v, "bytes") }, appendBytes)
)

// jsonNumberType is compared by type, never by Kind. A json.Number has the Kind
// of a string but is a number, so every string-kind gate on either wire must
// exclude it first.
var jsonNumberType = reflect.TypeFor[json.Number]()
var (
	mapStringAnyType = reflect.TypeFor[map[string]any]()
	anySliceType     = reflect.TypeFor[[]any]()
)

var intType = reflect.TypeFor[int]()

// stringType is compared before we look for a text method, which it cannot
// have, since it is by far the most common type for a string or an enum.
var stringType = reflect.TypeFor[string]()

// floatFitsInt returns f, a float of size from, as an integer of size to, or an
// error if f is not a whole number, overflows the integer, or is past the
// integers that a float of its size has exactly.
func floatFitsInt(f float64, from, to int) (int64, error) {
	if f != math.Trunc(f) {
		return 0, fmt.Errorf("value %v is not a whole number", f)
	}
	// The limit is a power of two, which a float64 has exactly, and the largest
	// int64 is not.
	if lim := math.Ldexp(1, to-1); f < -lim || f >= lim {
		return 0, fmt.Errorf("value %v overflows int%d", f, to)
	}
	n := int64(f)
	if lim := floatMantissaLimit(from); n < -lim || n > lim {
		return 0, fmt.Errorf("value %v exceeds float%d exact-precision range", f, from)
	}
	return n, nil
}

// parseJSONNumberAsFloat returns a json.Number as a float64. bitSize is 32 for
// a "float" schema, which would otherwise round twice.
func parseJSONNumberAsFloat(s string, bitSize int) (float64, error) {
	if !isJSONNumber(s) {
		return 0, fmt.Errorf("invalid JSON number %q", truncForError(s))
	}
	f, err := parseFloatAcceptOverflow(s, bitSize)
	if err != nil {
		return 0, fmt.Errorf("invalid JSON number %q: %w", truncForError(s), err)
	}
	return f, nil
}

// truncForError caps s at 80 chars for an error message.
func truncForError(s string) string {
	const max = 80
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}

// truncRatForError renders r for an error message. RatString would build every
// digit of a huge one, so we report its size instead.
func truncRatForError(r *big.Rat) string {
	if r.Num().BitLen() <= 512 && r.Denom().BitLen() <= 512 {
		return truncForError(r.RatString())
	}
	return fmt.Sprintf("(num %d bits / denom %d bits)", r.Num().BitLen(), r.Denom().BitLen())
}

// truncBytesForError caps b at 40 chars for an error message, which fits a
// MaxInt64 and a hex-dash UUID.
func truncBytesForError(b []byte) string {
	const max = 40
	if len(b) <= max {
		return string(b)
	}
	return string(b[:max]) + "..."
}

// truncValueForError renders v for an error message, capped by truncForError.
func truncValueForError(v any) string {
	switch tv := v.(type) {
	case string:
		return truncForError(tv)
	case json.Number:
		return truncForError(string(tv))
	}
	return truncForError(fmt.Sprintf("%v", v))
}

// parseDigits parses an int64 that is written as JSON writes an integer, in
// digits alone. ok is false for any other text.
func parseDigits(s string) (n int64, ok bool) {
	digits := strings.TrimPrefix(s, "-")
	// Every integer of 19 digits fits in a uint64, and none of 20 fits in an
	// int64.
	if len(digits) == 0 || len(digits) > 19 || digits[0] == '0' && len(digits) > 1 {
		return 0, false
	}
	var u uint64
	for i := range len(digits) {
		d := digits[i] - '0'
		if d > 9 {
			return 0, false
		}
		u = u*10 + uint64(d)
	}
	if len(digits) < len(s) {
		return -int64(u), u <= 1<<63
	}
	return int64(u), u <= math.MaxInt64
}

// parseInt64Lenient parses s as a decimal integer, taking pure-integer,
// exponent ("1e3"), and zero-fractional ("1.0") forms. We reject invalid
// grammar, out-of-int64 values, and non-zero fractions. We read digits rather
// than a float64, which cannot tell int64.Min from int64.Min-1024.
func parseInt64Lenient(s string) (int64, error) {
	if n, ok := parseDigits(s); ok {
		return n, nil
	}
	// The cap bounds the walks below.
	if len(s) > maxInt64LenientLen {
		return 0, fmt.Errorf("integer literal exceeds %d-byte length cap", maxInt64LenientLen)
	}
	if !isJSONNumber(s) {
		return 0, fmt.Errorf("invalid JSON number %q", truncForError(s))
	}
	if !strings.ContainsAny(s, ".eE") {
		return 0, fmt.Errorf("integer literal overflows int64: %q", truncForError(s))
	}
	digits, exp, err := numberExponent(s)
	if err != nil {
		return 0, err
	}
	if digits, exp = cancelZeros(digits, exp); exp < 0 {
		return 0, fmt.Errorf("value %s is not a whole number", truncForError(s))
	}
	if digits == "0" {
		return 0, nil
	}
	if exp <= 18 { // the digits of an int64 after its first
		digits, negative := strings.CutPrefix(digits, "-")
		digits = strings.TrimLeft(strings.Replace(digits, ".", "", 1), "0") + strings.Repeat("0", int(exp))
		if negative {
			digits = "-" + digits
		}
		if n, ok := parseDigits(digits); ok {
			return n, nil
		}
	}
	return 0, fmt.Errorf("value %s overflows int64", truncForError(s))
}

// maxInt64LenientLen caps what parseInt64Lenient reads.
const maxInt64LenientLen = maxParseFloatLen

// parseIntLenient is parseInt64Lenient for an integer of size bits.
func parseIntLenient(s string, bits int) (int64, error) {
	n, err := parseInt64Lenient(s)
	if err == nil && bits == 32 && int64(int32(n)) != n {
		return 0, fmt.Errorf("value %s overflows int32", truncForError(s))
	}
	return n, err
}

// avroInteger returns the integer that we write for v, a Go number, as an Avro
// int or long, which kind says.
func avroInteger(v reflect.Value, kind string) (n int64, err error) {
	bits := 64
	if kind == "int" {
		bits = 32
	}
	switch {
	case v.CanInt():
		if n = v.Int(); bits == 32 && int64(int32(n)) != n {
			err = fmt.Errorf("value %d overflows int32", n)
		}
	case v.CanUint():
		u := v.Uint()
		if n = int64(u); u >= 1<<(bits-1) {
			err = fmt.Errorf("value %d overflows int%d", u, bits)
		}
	case v.CanFloat():
		n, err = floatFitsInt(v.Float(), v.Type().Bits(), bits)
	case v.Type() == jsonNumberType:
		n, err = parseIntLenient(v.String(), bits)
	default:
		return 0, semErr(v, kind)
	}
	if err != nil {
		return 0, semErrW(v, kind, err)
	}
	return n, nil
}

// finiteFloat32Overflows reports whether f is finite but +/-Inf as a float32.
// Decode refuses such an f for your float32, and an encode writes the +/-Inf.
func finiteFloat32Overflows(f float64) bool {
	return !math.IsInf(f, 0) && !math.IsNaN(f) && math.IsInf(float64(float32(f)), 0)
}

// float32WireBits returns the bits of the float32 v, as Java's
// floatToRawIntBits does. reflect gives a float64, and a signaling NaN does not
// survive one.
func float32WireBits(v reflect.Value) uint32 {
	f := float32(v.Float())
	if f != f {
		return *(*uint32)(addressOf(v))
	}
	return math.Float32bits(f)
}

// avroFloat returns the float of size bits that we write for v, a Go number.
// The result is lossy where the value is not a float of that size: an integer
// past the mantissa rounds, and a float64 past float32's range becomes +/-Inf,
// as in Java and fastavro.
func avroFloat(v reflect.Value, avroType string, bits int) (float64, error) {
	switch {
	case v.CanFloat():
		return v.Float(), nil
	case v.CanInt() && bits == 32: // one rounding, not two
		return float64(float32(v.Int())), nil
	case v.CanInt():
		return float64(v.Int()), nil
	case v.CanUint() && bits == 32:
		return float64(float32(v.Uint())), nil
	case v.CanUint():
		return float64(v.Uint()), nil
	case v.Type() == jsonNumberType:
		f, err := parseJSONNumberAsFloat(v.String(), bits)
		if err != nil {
			return 0, semErrW(v, avroType, err)
		}
		return f, nil
	}
	return 0, semErr(v, avroType)
}

func avroFloat32Bits(v reflect.Value) (uint32, error) {
	if v.Kind() == reflect.Float32 {
		return float32WireBits(v), nil
	}
	f, err := avroFloat(v, "float", 32)
	return math.Float32bits(float32(f)), err
}

// bytesOf returns the bytes of v for a bytes or a fixed, which kind says. They
// can share v's memory. We take a string, since JSON has one for an Avro bytes,
// but not a json.Number, which is a number.
func bytesOf(v reflect.Value, kind string) ([]byte, error) {
	switch t := v.Type(); t.Kind() {
	case reflect.String:
		if t != jsonNumberType {
			s := v.String()
			return unsafe.Slice(unsafe.StringData(s), len(s)), nil
		}
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return v.Bytes(), nil
		}
	case reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			return arrayBytes(v), nil
		}
	}
	return nil, semErr(v, kind)
}

// fixedOf is bytesOf for a fixed of size bytes.
func fixedOf(v reflect.Value, size int) ([]byte, error) {
	b, err := bytesOf(v, "fixed")
	if err == nil && len(b) != size {
		return nil, fixedSizeError(v.Type(), len(b), size)
	}
	return b, err
}

// serFixed returns the encoder of a fixed of size bytes, which has no length on
// the wire.
func serFixed(size int) serfn {
	return serValue("fixed", func(v reflect.Value) ([]byte, error) { return fixedOf(v, size) },
		func(dst, b []byte) []byte { return append(dst, b...) })
}

// appendAvroString appends v, for a string schema, with put, which appends a
// string in the binary or the JSON encoding. We take a type's text method before
// its string kind, as encoding/json does.
func appendAvroString(dst []byte, v reflect.Value, put func([]byte, string) []byte) ([]byte, error) {
	s, a, err := stringText(v)
	if err != nil {
		return nil, err
	}
	if a == nil {
		return put(dst, s), nil
	}
	n := len(dst)
	if dst, err = appendText(dst, a); err != nil {
		return nil, semErrW(v, "string", err)
	}
	// The encoding of the text at dst[n:] is no shorter than the text, so we
	// put it after the text and then move it down.
	raw := dst[n:]
	dst = put(dst, unsafe.String(unsafe.SliceData(raw), len(raw)))
	return dst[:n+copy(dst[n:], dst[n+len(raw):])], nil
}

func serString(dst []byte, v reflect.Value, _ int) ([]byte, error) {
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "string")
	}
	return appendAvroString(dst, v, doSerString)
}

// stringText returns the text of v for a string schema, or what appends the
// text to a buffer. The text can share v's memory.
func stringText(v reflect.Value) (string, encoding.TextAppender, error) {
	t := v.Type()
	switch t {
	case stringType: // the most common, with no text method
		return v.String(), nil, nil
	case jsonNumberType:
		return "", nil, semErr(v, "string")
	}
	a, m := textOutFor(v)
	switch {
	case a != nil:
		return "", a, nil
	case m != nil:
		text, err := m.MarshalText()
		if err != nil {
			return "", nil, semErrW(v, "string", err)
		}
		return unsafe.String(unsafe.SliceData(text), len(text)), nil, nil
	case t.Kind() == reflect.String:
		return v.String(), nil, nil
	case t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8:
		b := v.Bytes()
		return unsafe.String(unsafe.SliceData(b), len(b)), nil, nil
	}
	return "", nil, semErrText(v, "string", false)
}

////////////////////
// STRING & BYTES //
////////////////////

func appendBytes(dst, b []byte) []byte {
	return append(appendVarlong(dst, int64(len(b))), b...)
}

func doSerString(dst []byte, s string) []byte {
	dst = appendVarlong(dst, int64(len(s)))
	return append(dst, s...)
}

/////////////
// COMPLEX //
/////////////

type serRecordField struct {
	name         string
	nameVal      reflect.Value // pre-computed reflect.ValueOf(name); avoids alloc per map lookup
	fn           serfn
	meta         *fieldMeta
	defaultBytes []byte // pre-encoded Avro binary for the field's default value
	hasDefault   bool
	// defaultErr is why defaultBytes cannot be written. The schema still
	// parses, since a reader that drops the field never writes the default, and
	// an encoder that needs the default returns the error.
	defaultErr error
	// defaultNest is how many levels of nesting a decoder charges to read
	// defaultBytes back. appendOmitted charges the same, so we never write
	// a default at a depth where our own decoder refuses it.
	defaultNest int
}

// appendOmitted appends what we write for a field that the value omits: the
// field's default, or null. It returns the verdict that we recorded when we
// encoded the default, so that no caller can write the bytes without it. depth
// is the record's own.
func (f *serRecordField) appendOmitted(dst []byte, depth int) ([]byte, error) {
	switch {
	case !f.hasDefault:
		nullByte, _ := nullUnionBytes(f.meta.nullSecond)
		return append(dst, nullByte), nil
	case f.defaultErr != nil:
		return nil, f.defaultErr
	case f.defaultNest > 0 && tooDeep(depth+f.defaultNest):
		return nil, errTooDeep
	}
	return append(dst, f.defaultBytes...), nil
}

// readDefault returns the bytes that a decoder fills the field from. A decoder
// takes a default that we cannot write, unless the default has no end, and so
// no bytes.
func (f *serRecordField) readDefault() ([]byte, error) {
	if f.defaultErr == errTooDeep {
		return nil, errTooDeep
	}
	return f.defaultBytes, nil
}

// omitsZero reports whether omitzero writes something else for a zero value of
// the field: the field's default, or else the null of a nullable union. That is
// what a map without the key gets, except that a map errors for a nullable
// field with no default.
func (f *serRecordField) omitsZero() bool {
	return f.hasDefault || f.meta != nil && f.meta.avroType == "nullunion"
}

type serRecord struct {
	fields  []serRecordField
	names   []string
	mapped  byType[*cachedMapping]
	structs byType[*structSer]
}

// ArrayRecord is a record's field values as a []any. The slice index
// corresponds to the field index in the schema. You can pass an ArrayRecord
// to [Schema.Encode] and [Schema.EncodeJSON], and you can decode into an
// ArrayRecord with [Schema.Decode] and [Schema.DecodeJSON]. The value for a
// nested record can be an ArrayRecord as well.
//
// Encode does not support schema defaults for an ArrayRecord, and instead
// returns an error if a value is nil (unless the field is a union with
// null). Encode also returns an error if the slice length is not the number
// of fields.
//
// For a union of null and a record, a nil ArrayRecord is the null and a
// non-nil ArrayRecord is the record, on encode and on decode.
//
// Encode and Decode return an error for an ArrayRecord where the schema has
// an array.
type ArrayRecord []any

var arrayRecordType = reflect.TypeFor[ArrayRecord]()

func (s *serRecord) ser(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	if tooDeep(depth) {
		return nil, errTooDeep
	}
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "record")
	}
	if v.Kind() == reflect.Struct && v.CanAddr() {
		if c := s.structFor(v.Type()); c != nil {
			return serStruct(dst, c, unsafe.Pointer(v.UnsafeAddr()), depth)
		}
	}
	r, err := s.open(v)
	if err != nil {
		return nil, err
	}
	for i := range s.fields {
		f := &s.fields[i]
		fv, err := r.at(i)
		if err != nil {
			return nil, err
		}
		if fv.IsValid() {
			dst, err = f.fn(dst, fv, depth+1)
		} else {
			dst, err = f.appendOmitted(dst, depth)
		}
		if err != nil {
			return nil, recordFieldError(v.Type(), f.name, err)
		}
	}
	return dst, nil
}

// enumIndexMin is the symbol count above which an enum has a lookup map. For
// fewer, a scan is faster.
const enumIndexMin = 8

// enumSymbolIndex returns the index of each symbol, or nil for an enum that is
// small enough to scan.
func enumSymbolIndex(symbols []string) map[string]int {
	if len(symbols) <= enumIndexMin {
		return nil
	}
	idx := make(map[string]int, len(symbols))
	for i, sym := range symbols {
		if _, dup := idx[sym]; !dup {
			idx[sym] = i
		}
	}
	return idx
}

// symbolIndex returns the index of the symbol needle. symbolIdx is nil for an
// enum of a few symbols, where the loop is faster.
func (n *schemaNode) symbolIndex(needle string) (int, bool) {
	if n.symbolIdx != nil {
		i, ok := n.symbolIdx[needle]
		return i, ok
	}
	i := slices.Index(n.symbols, needle)
	return i, i >= 0
}

// enumOrdinalIndex returns the integer v as an index of a symbol. We check the
// range before we narrow v, which on a 32-bit build could wrap to the index of
// another symbol.
func enumOrdinalIndex(v reflect.Value, nSymbols int) (int, error) {
	if v.CanInt() {
		n := v.Int()
		if n < 0 || n >= int64(nSymbols) {
			return 0, fmt.Errorf("index %d out of range [0, %d)", n, nSymbols)
		}
		return int(n), nil
	}
	n := v.Uint()
	if n >= uint64(nSymbols) {
		return 0, fmt.Errorf("index %d out of range [0, %d)", n, nSymbols)
	}
	return int(n), nil
}

// enumIndex returns the index of the symbol that v is. A text method gives the
// symbol first, then a string is the symbol, and an integer is the index. We
// append the text of a text method to scratch.
func (n *schemaNode) enumIndex(scratch []byte, v reflect.Value) (int, error) {
	var symbol string
	if t := v.Type(); t == stringType { // the most common, with no text method
		symbol = v.String()
	} else {
		text, ok, err := appendTextValue(scratch, v, "enum")
		switch {
		case err != nil:
			return 0, err
		case ok:
			text = text[len(scratch):]
			symbol = unsafe.String(unsafe.SliceData(text), len(text))
		case v.CanInt() || v.CanUint():
			i, err := enumOrdinalIndex(v, len(n.symbols))
			if err != nil {
				return 0, semErrW(v, "enum", err)
			}
			return i, nil
		case t == jsonNumberType:
			return 0, semErr(v, "enum")
		case t.Kind() == reflect.String:
			symbol = v.String()
		default:
			return 0, semErrText(v, "enum", false)
		}
	}
	i, ok := n.symbolIndex(symbol)
	if !ok {
		return 0, unknownSymbolError(v.Type(), symbol)
	}
	return i, nil
}

func (n *schemaNode) serEnum(dst []byte, v reflect.Value, _ int) ([]byte, error) {
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "enum")
	}
	i, err := n.enumIndex(dst, v)
	if err != nil {
		return nil, err
	}
	return appendVarint(dst, int32(i)), nil
}

// arrayZeroByteEncodeCompliance refuses an array of more than maxZeroByteItems
// items that encode to no bytes, before we loop over it: a huge slice of
// zero-size Go values takes no memory. It checks one array alone.
func arrayZeroByteEncodeCompliance(emptyBody bool, n int) error {
	if emptyBody && n > maxZeroByteItems {
		return &SemanticError{AvroType: "array", Err: errZeroByteItems}
	}
	return nil
}

// serItems encodes the items of an array, or the values of a map.
type serItems struct {
	serItem serfn
	meta    *fieldMeta
	elems   byType[*elemSer]
	// zeroByteItems is whether every item of an array encodes to no bytes.
	zeroByteItems bool
}

// elemSer encodes an element of one Go type.
type elemSer struct {
	ser    userfn
	size   uintptr
	native *native // the loops for the type, if it has them
}

func (s *serItems) elem(t reflect.Type) *elemSer {
	if e := s.elems.get(t); e != nil {
		return e.val
	}
	return s.elems.put(t, &elemSer{compileSer(s.meta, &s.serItem, t), t.Size(), s.meta.nativeFor(t)})
}

func (s *serItems) array(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	if tooDeep(depth) {
		return nil, errTooDeep
	}
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "array")
	}
	k := v.Kind()
	if k != reflect.Array && k != reflect.Slice || v.Type() == arrayRecordType {
		return nil, semErr(v, "array")
	}
	l := v.Len()
	dst = appendVarlong(dst, int64(l))
	if l == 0 {
		return dst, nil
	}
	if err := arrayZeroByteEncodeCompliance(s.zeroByteItems, l); err != nil {
		return nil, err
	}
	e := s.elem(v.Type().Elem())
	var data unsafe.Pointer
	switch {
	case k == reflect.Slice:
		data = v.UnsafePointer()
	case v.CanAddr() || e.native != nil:
		data = addressOf(v)
	default: // An item can have a method that writes to it, so we copy your array.
		at := reflect.New(v.Type())
		at.Elem().Set(v)
		data = at.UnsafePointer()
	}
	if e.native != nil {
		return append(e.native.serItems(dst, data, l), 0), nil
	}
	for i := range l {
		if dst, err = e.ser(dst, unsafe.Add(data, uintptr(i)*e.size), depth+1); err != nil {
			return nil, err
		}
	}
	return append(dst, 0), nil
}

func (s *serItems) entries(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	if tooDeep(depth) {
		return nil, errTooDeep
	}
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "map")
	}
	t := v.Type()
	if t.Kind() != reflect.Map || t.Key().Kind() != reflect.String {
		return nil, semErr(v, "map")
	}
	l := v.Len()
	dst = appendVarlong(dst, int64(l))
	if l == 0 {
		return dst, nil
	}
	keyType, valType := t.Key(), t.Elem()
	e := s.elem(valType)
	if e.native != nil && e.native.mapTyp == t {
		return append(e.native.serMap(dst, v), 0), nil
	}
	// We copy each entry into the same key and value, rather than allocate both
	// for each entry as iter.Key and iter.Value do.
	keyV := reflect.New(keyType).Elem()
	valV := reflect.New(valType).Elem()
	valP := unsafe.Pointer(valV.UnsafeAddr())
	iter := v.MapRange()
	for iter.Next() {
		keyV.SetIterKey(iter)
		key := keyV.String()
		if err := validateJSONNumberMapKey(key, keyType, "map"); err != nil {
			return nil, err
		}
		valV.SetIterValue(iter)
		if dst, err = e.ser(doSerString(dst, key), valP, depth+1); err != nil {
			return nil, err
		}
	}
	return append(dst, 0), nil
}

/////////////////////////////
// LOGICAL TYPE SERIALIZERS //
/////////////////////////////

var (
	timeType         = reflect.TypeFor[time.Time]()
	durationType     = reflect.TypeFor[time.Duration]()
	avroDurationType = reflect.TypeFor[Duration]()
	bigRatType       = reflect.TypeFor[big.Rat]()
	uuidBytesType    = reflect.TypeFor[[16]byte]()
)

// Duration is the Avro duration logical type: a 12-byte fixed value of three
// little-endian uint32s (months, days, and milliseconds).
type Duration struct {
	Months       uint32
	Days         uint32
	Milliseconds uint32
}

// Bytes encodes the Duration as a 12-byte little-endian fixed value,
// matching the Avro duration wire format.
func (d Duration) Bytes() [12]byte {
	var b [12]byte
	binary.LittleEndian.PutUint32(b[0:4], d.Months)
	binary.LittleEndian.PutUint32(b[4:8], d.Days)
	binary.LittleEndian.PutUint32(b[8:12], d.Milliseconds)
	return b
}

// DurationFromBytes decodes a 12-byte little-endian fixed value into a
// Duration, returning the zero Duration if b is shorter than 12 bytes. Use it
// in a [CustomType] Decode callback, which receives the raw []byte, to read
// the value before you convert it to your own type.
func DurationFromBytes(b []byte) Duration {
	if len(b) < 12 {
		return Duration{}
	}
	return Duration{
		Months:       binary.LittleEndian.Uint32(b[0:4]),
		Days:         binary.LittleEndian.Uint32(b[4:8]),
		Milliseconds: binary.LittleEndian.Uint32(b[8:12]),
	}
}

// String returns an ISO 8601 duration string. Zero components are omitted.
// Examples: "P1Y3M15DT1H30M0.500S", "P30D", "PT1H".
func (d Duration) String() string {
	if d.Months == 0 && d.Days == 0 && d.Milliseconds == 0 {
		return "P0D"
	}
	buf := []byte{'P'}
	if y := d.Months / 12; y > 0 {
		buf = append(buf, fmt.Sprintf("%dY", y)...)
	}
	if m := d.Months % 12; m > 0 {
		buf = append(buf, fmt.Sprintf("%dM", m)...)
	}
	if d.Days > 0 {
		buf = append(buf, fmt.Sprintf("%dD", d.Days)...)
	}
	if d.Milliseconds > 0 {
		ms := d.Milliseconds
		h := ms / 3600000
		ms %= 3600000
		m := ms / 60000
		ms %= 60000
		s := ms / 1000
		frac := ms % 1000
		buf = append(buf, 'T')
		if h > 0 {
			buf = append(buf, fmt.Sprintf("%dH", h)...)
		}
		if m > 0 {
			buf = append(buf, fmt.Sprintf("%dM", m)...)
		}
		if frac > 0 {
			buf = append(buf, fmt.Sprintf("%d.%03dS", s, frac)...)
		} else if s > 0 {
			buf = append(buf, fmt.Sprintf("%dS", s)...)
		}
	}
	return string(buf)
}

func serDuration(dst []byte, v reflect.Value, _ int) ([]byte, error) {
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "fixed")
	}
	if v.Type() == avroDurationType {
		b := (*(*Duration)(addressOf(v))).Bytes()
		return append(dst, b[:]...), nil
	}
	b, err := fixedOf(v, 12)
	if err != nil {
		return nil, err
	}
	return append(dst, b...), nil
}

// decimalRatFor returns v as a *big.Rat for a decimal, or false where v is no
// number, such as a []byte, which is a decimal's raw bytes. An error is for a
// number that we refuse.
func decimalRatFor(v reflect.Value) (*big.Rat, bool, error) {
	if v.Type() == bigRatType {
		return (*big.Rat)(addressOf(v)), true, nil // we only read it
	}
	return tryCoerceToRat(v)
}

// tryCoerceToRat returns a float, a json.Number, or a numeric string as a
// *big.Rat. A float goes through its shortest decimal form, as in Java's
// BigDecimal.valueOf, since the exact value of a float64 such as 0.33 has 54
// decimals, which few schemas have the scale for.
func tryCoerceToRat(v reflect.Value) (*big.Rat, bool, error) {
	if v.CanFloat() {
		f := v.Float()
		// NaN and +/-Inf are no decimals, as in Java and fastavro.
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, false, nil
		}
		// float32(0.33) as a float64 is 0.33000001311302185, so we format at
		// the float's own size.
		if r, ok := new(big.Rat).SetString(strconv.FormatFloat(f, 'f', -1, v.Type().Bits())); ok {
			return r, true, nil
		}
		return nil, false, nil
	}
	if v.Type() == jsonNumberType {
		s := v.Interface().(json.Number).String()
		r, ok, err := boundedRatFromString(s)
		if err != nil {
			return nil, false, fmt.Errorf("json.Number %q: %w", truncForError(s), err)
		}
		if ok {
			return r, true, nil
		}
		// You meant a number, so this is an error.
		return nil, false, fmt.Errorf("invalid decimal number %q", truncForError(s))
	}
	if v.Kind() == reflect.String {
		s := v.String()
		r, ok, err := boundedRatFromString(s)
		if err != nil {
			return nil, false, fmt.Errorf("decimal string %q: %w", truncForError(s), err)
		}
		if ok {
			return r, true, nil
		}
		// serDecimal refuses a string that is no number.
	}
	return nil, false, nil
}

// decimalStackBytes holds an unscaled value of 153 digits. A wider one
// allocates.
const decimalStackBytes = 64

// decimalInts has the big.Ints that we compute an unscaled value and a remainder
// in, so that an Encode allocates none.
var decimalInts = sync.Pool{New: func() any { return new([2]big.Int) }}

// decimalUnscaledBytes appends r * 10^scale to buf, as big-endian two's
// complement. It returns an error if that is not a whole number, or has more
// digits than precision, as in Java and fastavro. A precision of 0 is no limit,
// and you check the size.
func decimalUnscaledBytes(buf []byte, r *big.Rat, scale, precision int) ([]byte, error) {
	ints := decimalInts.Get().(*[2]big.Int)
	unscaled, rem := &ints[0], &ints[1]
	defer func() {
		// The pool must not keep the memory of a huge value. rem has at most a
		// few words more than unscaled.
		if cap(unscaled.Bits()) <= 1<<10 {
			decimalInts.Put(ints)
		}
	}()
	unscaled.Mul(r.Num(), pow10(scale))
	// We do not ask IsInt, which ignores a sign that you set through Denom. A
	// Rat that you wrote through Num or Denom may not be in lowest terms.
	if denom := r.Denom(); !denom.IsInt64() || denom.Int64() != 1 {
		if unscaled.QuoRem(unscaled, denom, rem); rem.Sign() != 0 {
			return nil, fmt.Errorf("decimal value %s cannot be represented at scale %d without rounding", truncRatForError(r), scale)
		}
	}
	mag, neg := unscaled.Bits(), unscaled.Sign() < 0
	// A value of at most 3 bits a digit fits, since 8 is less than 10, and we do
	// not compute the power.
	if precision > 0 && unscaled.BitLen() > 3*precision && unscaled.CmpAbs(pow10(precision)) >= 0 {
		// Counting the digits takes quadratic time.
		if err := checkDecimalUnscaledSize(twosComplementLen(mag, neg)); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("decimal value has %d digits, exceeds schema precision %d", len(unscaled.Abs(unscaled).String()), precision)
	}
	return appendTwosComplement(buf, mag, neg), nil
}

// appendDecimalFixed appends b to dst, sign-extended to size bytes. It returns an
// error where b is longer than size.
func appendDecimalFixed(dst, b []byte, size int) ([]byte, error) {
	if len(b) > size {
		return nil, fmt.Errorf("decimal value requires %d bytes, exceeds fixed size %d", len(b), size)
	}
	// A schema can have any size, and we would pad until we run out of memory.
	if size > math.MaxInt32 {
		return nil, fmt.Errorf("fixed size %d is larger than a decimal can have", size)
	}
	pad := byte(0)
	if len(b) > 0 && b[0]&0x80 != 0 {
		pad = 0xff
	}
	for i := len(b); i < size; i++ {
		dst = append(dst, pad)
	}
	return append(dst, b...), nil
}

// decimalChargeLen returns the length of the unscaled value in payload: all of
// it for a "decimal", and the value inside for a "big-decimal". ok is false
// where the length is unreadable.
func decimalChargeLen(payload []byte, logical string) (int, bool) {
	if logical != "big-decimal" {
		return decimalSignificantLen(payload), true
	}
	uLen, rest, err := readVarlong(payload)
	if err != nil || uLen < 0 {
		return 0, false
	}
	if uLen > int64(len(rest)) {
		// We clamp, since the length can overflow an int on a 32-bit build.
		return int(min(uLen, int64(maxDecimalUnscaledBytes)+1)), true
	}
	return decimalSignificantLen(rest[:uLen]), true
}

// chargeDecimalLeaf returns an error if a decoder would refuse the length of
// payload, the raw bytes of a decimal or a big-decimal, as logical says.
func chargeDecimalLeaf(payload []byte, logical string) error {
	if logical != "decimal" && logical != "big-decimal" {
		return nil
	}
	n, ok := decimalChargeLen(payload, logical)
	if !ok {
		return nil
	}
	return checkDecimalUnscaledSize(n)
}

// serDecimal returns the encoder of a decimal or a big-decimal, as logical says,
// that is a bytes or, with a size, a fixed. raw encodes the bytes of a decimal
// that you encoded yourself.
func serDecimal(kind, logical string, size, precision, scale int, raw serfn) serfn {
	return func(dst []byte, v reflect.Value, depth int) ([]byte, error) {
		v, err := indirect(v)
		if err != nil {
			return nil, nilAs(err, kind)
		}
		r, ok, err := decimalRatFor(v)
		if err == nil && !ok {
			if v.Kind() == reflect.String {
				// The string target of a decode has a number's digits, so we
				// take no other string.
				err = fmt.Errorf("invalid %s string %q", logical, truncForError(v.String()))
			} else if b, noBytes := bytesOf(v, kind); noBytes == nil {
				err = chargeDecimalLeaf(b, logical)
			}
			if err == nil {
				return raw(dst, v, depth)
			}
		}
		var scratch [decimalStackBytes]byte
		var b []byte
		switch {
		case err != nil:
		case logical == "big-decimal":
			b, err = buildBigDecimalPayload(scratch[:0], r)
		default:
			b, err = decimalUnscaledBytes(scratch[:0], r, scale, precision)
		}
		if err == nil {
			if kind != "fixed" {
				return append(appendVarlong(dst, int64(len(b))), b...), nil
			}
			dst, err = appendDecimalFixed(dst, b, size)
		}
		if err != nil {
			return nil, semErrW(v, kind, err)
		}
		return dst, nil
	}
}

// buildBigDecimalPayload returns the big-decimal inner payload bytes
// (length-prefixed unscaled || zigzag scale). It errors on a rational with no
// finite decimal expansion.
func buildBigDecimalPayload(buf []byte, r *big.Rat) ([]byte, error) {
	scale, ok := finiteScale(r)
	if !ok {
		return nil, fmt.Errorf("big.Rat %s has no finite decimal expansion within %d places; big-decimal cannot encode this value", truncRatForError(r), decimalScaleLimit)
	}
	// A big-decimal has no precision.
	b, err := decimalUnscaledBytes(buf, r, scale, 0)
	if err == nil {
		err = checkDecimalUnscaledLen(b)
	}
	if err != nil {
		return nil, err
	}
	return bigDecimalPayload(b, scale), nil
}

// bigDecimalPayload returns the framing of the unscaled value u, in the storage
// after u.
func bigDecimalPayload(u []byte, scale int) []byte {
	b := append(appendVarlong(u, int64(len(u))), u...)
	return appendVarlong(b, int64(scale))[len(u):]
}

// finiteScale returns the smallest s >= 0 such that r * 10^s is an integer, or
// false if r has no finite decimal expansion, or needs a scale past
// decimalScaleLimit.
func finiteScale(r *big.Rat) (int, bool) {
	// The denominator divides 10^s, which has at most 10s/3+1 bits. FloatPrec
	// takes a second where the denominator has 1,000,000 digits.
	if r.Denom().BitLen() > 10*decimalScaleLimit/3+1 {
		return 0, false
	}
	n, exact := r.FloatPrec()
	return n, exact && n <= decimalScaleLimit
}

// pow10Cache has 10^n at index n, computed on first use. All of it takes under
// 300 KiB. One up to maxDecimalPrecision would let hostile schemas pin over a
// gigabyte.
var pow10Cache [1025]atomic.Pointer[big.Int]

// cachedPow10 returns 10^n, which you must not modify, or false when n is past
// the cache.
func cachedPow10(n int) (*big.Int, bool) {
	if n < 0 || n >= len(pow10Cache) {
		return nil, false
	}
	p := pow10Cache[n].Load()
	if p == nil {
		// Two goroutines may both compute and store; the values are equal.
		p = new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil)
		pow10Cache[n].Store(p)
	}
	return p, true
}

// pow10 returns 10^n, which you must not modify. n must not be negative.
func pow10(n int) *big.Int {
	if p, ok := cachedPow10(n); ok {
		return p
	}
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil)
}

// appendTwosComplement is appendBigIntBytes for the words of big.Int.Bits:
// least significant first, with no leading zero word.
func appendTwosComplement(dst []byte, mag []big.Word, neg bool) []byte {
	n := twosComplementLen(mag, neg)
	// The magnitude, most significant byte first. A byte past the last word
	// is zero.
	const wordBytes = bits.UintSize / 8
	start := len(dst)
	for k := n - 1; k >= 0; k-- {
		var c byte
		if w := k / wordBytes; w < len(mag) {
			c = byte(mag[w] >> (8 * (k % wordBytes)))
		}
		dst = append(dst, c)
	}
	b := dst[start:]
	if neg {
		// -m is ^m + 1.
		carry := true
		for j := n - 1; j >= 0; j-- {
			b[j] = ^b[j]
			if carry {
				b[j]++
				carry = b[j] == 0
			}
		}
	}
	return dst
}

// twosComplementLen returns how many bytes appendTwosComplement writes.
func twosComplementLen(mag []big.Word, neg bool) int {
	// The magnitude needs its bit length and the sign one more bit. The
	// exception is -2^k, whose two's complement is the sign bit over k zeros.
	bitLen, pow2 := 0, false
	if top := len(mag) - 1; top >= 0 {
		bitLen = top*bits.UintSize + bits.Len(uint(mag[top]))
		pow2 = mag[top]&(mag[top]-1) == 0
		for _, w := range mag[:top] {
			pow2 = pow2 && w == 0
		}
	}
	if neg && pow2 {
		bitLen--
	}
	return bitLen/8 + 1
}

// serFixedUUIDReflect serializes a fixed(16) UUID. We take a [16]byte, whose
// bytes are the UUID even where its type has a text method, the text of a type
// with a text method or of a string, or a []byte of length 16.
func serFixedUUIDReflect(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "fixed")
	}
	if u, ok := uuidBytes(v); ok {
		return append(dst, u[:]...), nil
	}
	n := len(dst)
	out, isText, err := appendTextValue(dst, v, "fixed")
	if err != nil {
		return nil, err
	}
	if !isText && v.Kind() == reflect.String && v.Type() != jsonNumberType {
		out, isText = append(dst, v.String()...), true
	}
	if isText {
		u, err := parseUUIDBytes(out[n:])
		if err != nil {
			return nil, err
		}
		return append(out[:n], u[:]...), nil
	}
	b, err := fixedOf(v, 16)
	if err != nil {
		return nil, err
	}
	return append(dst, b...), nil
}

// isUUIDType reports whether t is an array of 16 uint8s: [16]byte, or any type
// whose underlying type is [16]byte.
func isUUIDType(t reflect.Type) bool {
	return t.Kind() == reflect.Array && t.Len() == 16 && t.Elem().Kind() == reflect.Uint8
}

// uuidBytes copies v's [16]byte payload into a stack array when v is a
// UUID-typed array, returning (u, true), and (zero, false) otherwise.
func uuidBytes(v reflect.Value) ([16]byte, bool) {
	if !isUUIDType(v.Type()) {
		return [16]byte{}, false
	}
	return *(*[16]byte)(addressOf(v)), true
}

// uuidToString formats a [16]byte as the RFC 4122 hex-dash string
// xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx.
func uuidToString(u [16]byte) string {
	var buf [36]byte
	hex.Encode(buf[0:8], u[0:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], u[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], u[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], u[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:36], u[10:16])
	return string(buf[:])
}

func serUUID(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "string")
	}
	if u, ok := uuidBytes(v); ok {
		return doSerString(dst, uuidToString(u)), nil
	}
	return serString(dst, v, depth)
}
