package avro

import (
	"cmp"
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

// maxDepth bounds how deeply a schema or a value nests. A record, an array,
// and a map each count one level. A union, a pointer, and a leaf count none:
// a union's branch is never another union, so a union adds no recursion of
// its own. On encode it guards cyclic Go input against a recursive schema,
// since a stack overflow is fatal in Go. On decode it guards against wire
// data driving unbounded recursion through a recursive schema, a linked-list
// "Node" whose "next" is never null. 1000 sits well below Go's stack growth
// limit and far above any legitimate Avro depth.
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
// zero-byte items, we skip what we wrote as Decode reads it, which counts the
// zero-byte items of all the value's arrays against maxZeroByteItems, so that
// we never write a value that Decode refuses. We count the total only once the
// value is written, as AppendEncodeJSON does, so that a union picks its branch
// the same way on both encoders.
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
	// tags is the union's name lookup, shared with the union's schemaNode
	// (schema.go) so the binary and JSON encoders and the JSON decoder all
	// resolve a tag you wrote and a Go-type name through one table. byName
	// unwraps a tagged union map. byKind prefers a type-name match over
	// try-each, mirroring Java's GenericData.resolveUnion and hamba/fastavro's
	// name-based dispatch, and routes nil to null.
	tags *unionTags
}

// tagged reports whether v is a single-key map whose key names a branch,
// returning that branch index, the key, and the unwrapped value. We route
// pointer and interface chains through indirect so &m reaches the tagged check;
// an indirect failure reads as "no match".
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
// We write a branch that can take v without a look at all of v, and go on to the
// next if it refuses v. That is safe where the branch has no union to pick from
// inside. Where it has one, each such try would encode everything inside v
// again, whose unions would do the same, and so 2^depth times. So we try one
// such branch and then pick. If a union inside that branch would have to pick,
// it returns errUndecided, and we pick. The unions inside the branch that we
// pick then try nothing, or each one would start over for all of those below.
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
// rule out by its kind, by its keys, or by one scalar, or -1 if there is none.
// first is what prefer returns. flat is whether the branch has no union to pick
// from inside, and next is the at of the branch after it.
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
				if _, err := n.serRecord.scalar(dst[len(dst):], p, b.tell, depth); err != nil {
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
		b := &facts.branches[i]
		b.sure, b.flat, b.tell = t.encodes(n), flat(n, make(map[*schemaNode]bool), most), -1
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
		if t.encodes(n) || n.kind == "map" || n.kind == "record" && slices.Contains(n.serRecord.names, key) {
			return 0, p, true, false // it can be bare too
		}
	}
	return i, inner, true, true
}

// flat reports whether n has no union inside, at any depth, with two or more
// branches besides null of which one nests. It returns false for a schema of
// more than limit nodes.
func flat(n *schemaNode, seen map[*schemaNode]bool, limit int) bool {
	if seen[n] {
		return true
	}
	if seen[n] = true; len(seen) > limit {
		return false
	}
	switch n.kind {
	case "array":
		return flat(n.items, seen, limit)
	case "map":
		return flat(n.values, seen, limit)
	case "record":
		for i := range n.fields {
			if !flat(n.fields[i].node, seen, limit) {
				return false
			}
		}
	case "union":
		_, nullable := n.tags.branchByKind("null")
		for _, b := range n.branches {
			if kindNests(b.kind) && (len(n.branches) > 2 || !nullable) || !flat(b, seen, limit) {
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
				if (n.kind == "map" || n.kind == "record" && slices.Contains(n.serRecord.names, key)) && c.refuses(n, v, wrote{}, depth) == nil {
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
	case n.kind == "record" && isMap:
		known := 0
		for i := range n.serRecord.fields {
			f := &n.serRecord.fields[i]
			if err := validateJSONNumberMapKey(f.name, p.Type().Key(), "record"); err != nil {
				return err
			}
			value := p.MapIndex(mapKeyAs(p.Type(), f.nameVal))
			switch {
			case value.IsValid():
				known++
				if p.Type() == mapStringAnyType && !value.IsNil() {
					value = value.Elem() // as ser passes it, for the error
				}
				if err := c.refuses(n.fields[i].node, value, w.key(f.name), depth+1); err != nil {
					return recordFieldError(p.Type(), f.name, err)
				}
			case !f.hasDefault:
				return missingKeyError(p.Type(), f.name)
			case f.defaultErr != nil:
				return recordFieldError(p.Type(), f.name, f.defaultErr)
			}
		}
		if known == p.Len() || c.keys == noKeys {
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
	case n.kind == "record":
		if values := n.serRecord.values([]reflect.Value{}, p); values != nil {
			for i, value := range values {
				f := &n.serRecord.fields[i]
				err := f.defaultErr
				if value.IsValid() {
					err = c.refuses(n.fields[i].node, value, w.key(f.name), depth+1)
				}
				if err != nil {
					return recordFieldError(p.Type(), f.name, err)
				}
			}
			return nil
		}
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

// values appends to buf the value of each field that the struct or ArrayRecord
// v has for s, or returns nil if v is neither or does not fit s. A field that
// omitzero leaves to its default is the zero Value.
func (s *serRecord) values(buf []reflect.Value, v reflect.Value) []reflect.Value {
	var mapping *cachedMapping
	if v.Type() == arrayRecordType {
		if v.Len() != len(s.fields) {
			return nil
		}
	} else if v.Kind() != reflect.Struct {
		return nil
	} else if mapping = loadFieldMapping(s.names, &s.cache, v.Type(), false); mapping.err != nil {
		return nil
	}
	for i := range s.fields {
		buf = append(buf, s.value(v, mapping, i))
	}
	return buf
}

// value returns the value of field i in v, an ArrayRecord, or a struct with
// mapping, or the zero Value if we omit the field.
func (s *serRecord) value(v reflect.Value, mapping *cachedMapping, i int) reflect.Value {
	if mapping == nil {
		if value := arrayRecordOf(v)[i]; value != nil {
			return reflect.ValueOf(value)
		}
		return reflect.Zero(anyType)
	}
	fv := fieldByIndexZero(v, mapping.indices[i])
	if mapping.omitzero[i] && valueIsZero(fv) && s.fields[i].omitzeroAction() != ozNoop {
		return reflect.Value{}
	}
	return fv
}

// ser encodes a union value. A value that nests, which includes every tagged
// one, goes to unionTags.write. For any other we try the branches, since it
// nests nothing unless a CustomType makes it a value that does: first the
// branches that v's Go type is for, as Java, fastavro, and hamba do; see
// unionTags.prefer. If v's type is for none, or none takes v, we try every
// branch in order, which keeps the documented whole-number-float and
// json.Number-into-int promotions.
func (s *serUnion) ser(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	// Nil-first dispatch: a nil-equivalent v takes the null branch whatever
	// the arity, as the 2-branch serNullUnionAt does, so a nil []byte
	// against ["null","int","bytes"] routes to null rather than "bytes".
	if isNilValue(v) {
		if nullIdx, ok := s.tags.branchByKind("null"); ok {
			return appendVarint(dst, int32(nullIdx)), nil
		}
	}

	first, then, only := s.tags.prefer(v)
	var lastErr error
	for _, branches := range [...][]int{first, then} {
		for _, idx := range branches {
			if kindNests(s.tags.branches[idx].kind) {
				continue
			}
			result, err := s.fns[idx](appendVarint(dst, int32(idx)), v, depth)
			if err == nil {
				return result, nil
			}
			lastErr = branchErr(lastErr, err)
		}
	}
	if only {
		return nil, unionNoMatch(v, lastErr)
	}
	if p, ok := nested(v); ok {
		out, err := s.tags.write(dst, v, p, first, depth, func(i int, v reflect.Value, depth int) ([]byte, error) {
			return s.fns[i](appendVarint(dst, int32(i)), v, depth)
		})
		if (err != nil || out == nil) && !errors.Is(err, errTooDeep) {
			return nil, unionNoMatch(v, err)
		}
		return out, err
	}

	// Try every branch, keeping an error as branchErr does, so you see why a
	// branch refused v instead of a bare "no matching branch". The loop tries
	// the preferred branches again, so we keep only its errors, as
	// appendAvroJSONUnion does.
	lastErr = nil
	for i, fn := range s.fns {
		out, err := fn(appendVarint(dst, int32(i)), v, depth)
		if err == nil || errors.Is(err, errTooDeep) || errors.Is(err, errUndecided) {
			return out, err
		}
		lastErr = branchErr(lastErr, err)
	}
	return nil, unionNoMatch(v, lastErr)
}

// unionNoMatch is the error for v in a union that no branch takes, where
// lastErr is the error that branchErr kept from the branches, or nil. An
// untyped nil gets the error that Encode returns for nil at the top level.
func unionNoMatch(v reflect.Value, lastErr error) error {
	if untypedNil(v) {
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
	var m map[string]any
	switch t := v.Type(); {
	case t == mapStringAnyType:
		m = v.Interface().(map[string]any)
		for i := range s.fields {
			if _, ok := m[s.fields[i].name]; !ok && !s.fields[i].hasDefault {
				return true
			}
		}
	case t == arrayRecordType:
		if v.Len() != len(s.fields) {
			return true
		}
	case v.Kind() == reflect.Struct:
		if fast := s.fastFor(t); fast == nil && loadFieldMapping(s.names, &s.cache, t, false).err != nil {
			return true
		}
	default:
		return false // another map type, which we look at in full
	}
	var buf []byte
	for i := range s.fields {
		if !scalars {
			break
		}
		var err error
		if buf, err = s.scalar(buf[:0], v, i, depth); err != nil {
			return true
		}
	}
	return false
}

// scalar writes field i of v to dst, or nothing for a field that is no scalar, a
// field that v lacks, and a nil. v fits s but for its values.
func (s *serRecord) scalar(dst []byte, v reflect.Value, i, depth int) ([]byte, error) {
	f := &s.fields[i]
	if !f.meta.quick() {
		return dst, nil
	}
	var value reflect.Value
	switch t := v.Type(); {
	case t == mapStringAnyType:
		value = reflect.ValueOf(v.Interface().(map[string]any)[f.name])
	case t == arrayRecordType:
		value = s.value(v, nil, i)
	case v.Kind() == reflect.Struct:
		value = s.value(v, loadFieldMapping(s.names, &s.cache, t, false), i)
	}
	if !value.IsValid() || value.Kind() == reflect.Interface && value.IsNil() {
		return dst, nil
	}
	return f.fn(dst, value, depth&^trying+1)
}

// unionTypeNameForValue returns the Avro primitive kind name matching v's Go
// type directly, or "" when v should fall through to try-each. Both union
// encoders use it, so first-pass branch selection agrees. Pointer and interface
// chains unwrap up to maxIndirectDepth pointers, so a cyclic input cannot loop
// forever.
func unionTypeNameForValue(v reflect.Value) string {
	for ptrs := 0; followsIndirect(v, &ptrs); {
		if !v.IsValid() {
			return ""
		}
		if v.Type() == jsonNumberType {
			// A json.Number coerces into any of int/long/float/double, so
			// we let try-each find the branch rather than lock it to one.
			// See jsonNumberType.
			return ""
		}
		switch v.Kind() {
		case reflect.Pointer, reflect.Interface:
			if v.IsNil() {
				return "null"
			}
			v = v.Elem()
			continue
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
		case reflect.Slice, reflect.Array:
			if v.Type().Elem().Kind() == reflect.Uint8 {
				return "bytes"
			}
		}
		return ""
	}
	return ""
}

// Avro encodes the union branch index as a varint before the value. Varint 0
// encodes to byte 0x00, varint 1 to byte 0x02 (zigzag: 1 << 1 = 2). These
// two-branch null-union helpers inline those single-byte varints.

// serNullUnion handles ["null", T] unions: null is index 0 (byte 0),
// T is index 1 (byte 2).
func serNullUnion(u *serUnion) serfn { return serNullUnionAt(u, 1, 0, 2) }

// serNullSecondUnion handles ["T", "null"] unions: T is index 0 (byte 0),
// null is index 1 (byte 2).
func serNullSecondUnion(u *serUnion) serfn { return serNullUnionAt(u, 0, 2, 0) }

// serNullUnionAt is the shared body. valIdx is T's index in the union, and
// nullByte and valByte are the wire bytes for the null and value branches.
func serNullUnionAt(u *serUnion, valIdx int, nullByte, valByte byte) serfn {
	return func(dst []byte, v reflect.Value, depth int) ([]byte, error) {
		// Only a value of a nilable kind can be nil or, behind its pointers
		// and interfaces, a tagged union map. An int, a string, or a struct
		// is neither, so it goes to its branch with neither check.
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

// untypedNil reports whether v is an untyped nil: no value, or a nil interface
// behind at most maxIndirectDepth pointers. A nil pointer is a typed nil.
func untypedNil(v reflect.Value) bool {
	for ptrs := 0; followsIndirect(v, &ptrs); v = v.Elem() {
		switch v.Kind() {
		case reflect.Invalid:
			return true
		case reflect.Pointer, reflect.Interface:
			if v.IsNil() {
				return v.Kind() == reflect.Interface
			}
		default:
			return false
		}
	}
	return false
}

// isNilValue reports whether v is nil-equivalent for the 2-branch [null,T]
// union. We peel pointer and interface layers and count a nil map, slice,
// chan or func as nil, the same accept set as serNull and the JSON null arm.
// The unsafe site holds an unsafe.Pointer and tests only the outer pointer,
// which agrees with this exactly when the inner kind is not nilable, so its
// gate declines every isNilableKind inner to the reflect path. We cap at
// maxIndirectDepth pointers so a self-referential interface terminates; an
// over-deep value reports not-nil and errors downstream.
func isNilValue(v reflect.Value) bool {
	if !v.IsValid() {
		return true
	}
	// We peel Pointer/Interface in one loop, then inspect the final kind in a
	// separate switch, matching serNull's shape so a depth-cap chain
	// bottoming at a nil Map/Slice/Chan/Func is still recognized. Folding the
	// Map/Slice/Chan/Func nil check into the peel loop loses that bottom check
	// at exactly the depth-cap boundary: the loop peels the last Pointer to a
	// Map, then ends before any iteration can inspect Map.IsNil.
	for ptrs := 0; followsIndirect(v, &ptrs); {
		if v.Kind() != reflect.Pointer && v.Kind() != reflect.Interface {
			break
		}
		if v.IsNil() {
			return true
		}
		v = v.Elem()
	}
	// The unsafe fast-path gate shares this bottom kind set through
	// isNilableKind, so the two cannot drift on which kinds count as nil.
	if isNilableKind(v.Kind()) {
		return v.IsNil()
	}
	return false
}

// isNilableKind reports whether k is one of the kinds isNilValue treats as
// nil-equivalent at the bottom of its peel. The unsafe null-union fast paths
// test only the outer pointer, so they decline such inner kinds to the
// reflect path. It mirrors isNilValue's bottom switch.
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

// For unions we try every branch until one works, and we often hit "null"
// first with an error. We save that error to avoid the alloc.
var errNonNil = errors.New("cannot encode non-nil value as null")

func serNull(dst []byte, v reflect.Value, _ int) ([]byte, error) {
	if !v.IsValid() {
		return dst, nil
	}
	// We peel pointer and interface layers so a typed nil inside an any, or
	// a **T with a nil inner, reads as nil; both look non-nil to IsNil on the
	// outer value. maxIndirectDepth bounds the pointers we peel.
	for ptrs := 0; followsIndirect(v, &ptrs); {
		if v.Kind() != reflect.Interface && v.Kind() != reflect.Pointer {
			break
		}
		if v.IsNil() {
			return dst, nil
		}
		v = v.Elem()
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func:
		if v.IsNil() {
			return dst, nil
		}
	}
	return dst, errNonNil
}

func appendAvroBool(dst []byte, v reflect.Value) ([]byte, error) {
	if v.Kind() != reflect.Bool {
		return nil, semErr(v, "boolean")
	}
	if v.Bool() {
		return append(dst, 1), nil
	}
	return append(dst, 0), nil
}

// serPrim wraps a primitive serializer: indirect, then dispatch to appendFn.
// It wires the six primitives (serBoolean/Int/Long/Float/Double/String) to
// their appendAvro* helpers, keeping the indirect+nil-check shape in one place.
func serPrim(kind string, appendFn func([]byte, reflect.Value) ([]byte, error)) serfn {
	return func(dst []byte, v reflect.Value, _ int) ([]byte, error) {
		v, err := indirect(v)
		if err != nil {
			return nil, nilAs(err, kind)
		}
		return appendFn(dst, v)
	}
}

var serBoolean = serPrim("boolean", appendAvroBool)

// jsonNumberType is compared by type, never by Kind. json.Number's Kind is
// reflect.String, but its contract is a number literal, so we treat it as a
// numeric carrier and accept it only for the numeric Avro types. Every
// string-kind gate on either wire must exclude it before reading the Kind.
var jsonNumberType = reflect.TypeFor[json.Number]()
var mapStringAnyType = reflect.TypeFor[map[string]any]()

// These unnamed numeric and bool types are the natural Go form of their Avro
// primitive. When an array's element type is exactly one of them, the encode
// is a read and an emit with no coercion, so we hoist the per-element
// dispatch out of the loop. Named or other-width types take the general
// path.
var (
	boolType    = reflect.TypeFor[bool]()
	int32Type   = reflect.TypeFor[int32]()
	int64Type   = reflect.TypeFor[int64]()
	intType     = reflect.TypeFor[int]()
	float32Type = reflect.TypeFor[float32]()
	float64Type = reflect.TypeFor[float64]()
)

// stringType is the builtin (unnamed) string type, by far the most common Go
// type at string and enum encode sites. Being unnamed it carries no methods, so
// it cannot implement a text-out interface. A `v.Type() == stringType` pointer
// comparison is the zero-reflection fast path that skips the text-method probe
// (textOutFor) entirely, now that we try text-out before the reflect.String and
// enum-ordinal arms. Named string types fall through to the text-aware path.
var stringType = reflect.TypeFor[string]()

// floatFitsInt32 returns f truncated to int32 and a nil error iff f is a whole
// number within [MinInt32, MaxInt32]. You wrap the error in your own context.
func floatFitsInt32(f float64) (int32, error) {
	n := math.Trunc(f)
	if f != n {
		return 0, fmt.Errorf("value %v is not a whole number", f)
	}
	if n < math.MinInt32 || n > math.MaxInt32 {
		return 0, fmt.Errorf("value %v overflows int32", f)
	}
	return int32(n), nil
}

// floatFitsInt64 returns f truncated to int64 and a nil error iff f is a whole
// number in int64 range. We use an inclusive MinInt64 and an exclusive 1<<63,
// since the next representable float64 above MaxInt64 is 1<<63.
func floatFitsInt64(f float64) (int64, error) {
	n := math.Trunc(f)
	if f != n {
		return 0, fmt.Errorf("value %v is not a whole number", f)
	}
	if n < -(1<<63) || n >= 1<<63 {
		return 0, fmt.Errorf("value %v overflows int64", f)
	}
	return int64(n), nil
}

// floatFitsInt32From is floatFitsInt32 plus a source-float mantissa check: a
// float32 source rejects values past 1<<24, since the decoder's float32
// target arm rejects them and accepting them on encode would break the
// round trip. A float64 source needs no extra bound.
func floatFitsInt32From(f float64, bits int) (int32, error) {
	n, err := floatFitsInt32(f)
	if err != nil {
		return 0, err
	}
	// Only a float32 source can lose precision inside the int32 range (the
	// 1<<24 mantissa bound). A float64 has mantissa enough for every int32.
	if bits == 32 {
		lim := int32(floatMantissaLimit(32))
		if n < -lim || n > lim {
			return 0, fmt.Errorf("value %v exceeds float32 exact-precision range", f)
		}
	}
	return n, nil
}

// floatFitsInt64From is floatFitsInt64 plus a source-float mantissa check,
// mirroring setLongValue's float-target limit: 1<<24 for a float32 source,
// 1<<53 for float64. Encode-side int-to-float coercion is lossy by
// destination and does not consult this bound.
func floatFitsInt64From(f float64, bits int) (int64, error) {
	n, err := floatFitsInt64(f)
	if err != nil {
		return 0, err
	}
	bound := floatMantissaLimit(bits)
	if n < -bound || n > bound {
		return 0, fmt.Errorf("value %v exceeds float%d exact-precision range", f, bits)
	}
	return n, nil
}

// jsonNumberToFloat converts a json.Number reflect.Value into a float64
// reflect.Value for the float encode arms. Returns:
//   - (float64 Value, true, nil): accepted via parseJSONNumberAsFloat. We take
//     +/-Inf from overflow, matching Java, fastavro, and our own decode.
//   - (v, false, nil): not a json.Number, so you fall through.
//   - (v, true, err): a json.Number, but JSON-grammar-invalid (hex float,
//     underscore, past the length cap). Java and fastavro reject these.
func jsonNumberToFloat(v reflect.Value, bitSize int) (reflect.Value, bool, error) {
	if v.Type() != jsonNumberType {
		return v, false, nil
	}
	f, err := parseJSONNumberAsFloat(string(v.Interface().(json.Number)), bitSize)
	if err != nil {
		return v, true, err
	}
	return reflect.ValueOf(f), true, nil
}

// parseJSONNumberAsFloat is the shared json.Number to float64 pipeline: gate
// through isJSONNumber, then parse through parseFloatAcceptOverflow. Every
// site turning a JSON number string into a float64 uses it. bitSize is 32 for
// a "float" schema, avoiding a double rounding. Input routes through
// truncForError so a hostile literal cannot produce a huge error string.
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

// truncForError caps a caller-controlled string at 80 chars for an error
// message, so a 1 MiB hostile input cannot produce a 1 MiB error string. It
// mirrors the maxParseFloatLen DoS posture at the message layer.
func truncForError(s string) string {
	const max = 80
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}

// truncRatForError renders r for an error message without materializing a
// huge decimal string: big.Rat.RatString on a megabit rational builds a
// multi-megabyte string before truncForError could trim it. When either
// component is too large to format cheaply we report bit sizes instead.
func truncRatForError(r *big.Rat) string {
	if r.Num().BitLen() <= 512 && r.Denom().BitLen() <= 512 {
		return truncForError(r.RatString())
	}
	return fmt.Sprintf("(num %d bits / denom %d bits)", r.Num().BitLen(), r.Denom().BitLen())
}

// truncBytesForError caps a caller-controlled byte slice at 40 chars before
// it reaches an error message. 40 fits a MaxInt64 and a hex-dash UUID; every
// caller holds a fixed-format value whose useful prefix fits.
func truncBytesForError(b []byte) string {
	const max = 40
	if len(b) <= max {
		return string(b)
	}
	return string(b[:max]) + "..."
}

// truncValueForError returns a %v rendering of v bounded by truncForError.
// For string and json.Number we truncate without first allocating the
// unbounded rendering; other types go through fmt.Sprintf and then truncate.
func truncValueForError(v any) string {
	switch tv := v.(type) {
	case string:
		return truncForError(tv)
	case json.Number:
		return truncForError(string(tv))
	}
	return truncForError(fmt.Sprintf("%v", v))
}

// parseInt64Lenient parses s as a decimal integer, taking pure-integer,
// exponent ("1e3"), and zero-fractional ("1.0") forms. We reject invalid
// grammar, out-of-int64 values, non-zero fractions, and exponents past
// decimalScaleLimit. The slow path uses boundedRatFromString rather than
// ParseFloat, since float64 cannot tell int64.Min from int64.Min-1024; Java
// and fastavro are arbitrary-precision here too.
func parseInt64Lenient(s string) (int64, error) {
	// Length cap at the entry. It bounds every downstream walk (isJSONNumber,
	// strconv.ParseInt, boundedRatFromString) before any per-byte work.
	if len(s) > maxInt64LenientLen {
		return 0, fmt.Errorf("integer literal exceeds %d-byte length cap", maxInt64LenientLen)
	}
	// strconv.ParseInt takes forms the JSON grammar rejects, a leading '+'
	// and a leading zero, so we validate first; Java and fastavro reject
	// both at JSON parse.
	if !isJSONNumber(s) {
		return 0, fmt.Errorf("invalid JSON number %q", truncForError(s))
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err == nil {
		return n, nil
	}
	// ParseInt failed. On pure-integer-form overflow (ErrRange, no .eE) we
	// reject directly: the value is by definition outside int64 range, and the
	// boundedRatFromString fallback would only confirm what ErrRange proved.
	// ErrSyntax (anything else: exponent, fractional, non-numeric) falls
	// through to the arbitrary-precision path for a precise IsInt+IsInt64
	// check and an accurate error message.
	if errors.Is(err, strconv.ErrRange) && !strings.ContainsAny(s, ".eE") {
		return 0, fmt.Errorf("integer literal overflows int64: %q", truncForError(s))
	}
	if err := int64ExponentErr(s); err != nil {
		return 0, err
	}
	r, ok, perr := boundedRatFromString(s)
	if perr != nil {
		return 0, perr
	}
	if !ok {
		return 0, fmt.Errorf("invalid number %s", truncForError(s))
	}
	if !r.IsInt() {
		return 0, fmt.Errorf("value %s is not a whole number", truncForError(s))
	}
	bi := r.Num()
	if !bi.IsInt64() {
		return 0, fmt.Errorf("value %s overflows int64", truncForError(s))
	}
	return bi.Int64(), nil
}

// maxInt64LenientLen caps the input length parseInt64Lenient accepts, as
// maxParseFloatLen caps a float's. A whole number may be written with
// zeros after its decimal point.
const maxInt64LenientLen = maxParseFloatLen

// parseInt32Lenient is parseInt64Lenient narrowed to int32, sharing the
// arbitrary-precision parse so "1.0000000000000001" is rejected as non-whole
// rather than truncated to 1.
func parseInt32Lenient(s string) (int32, error) {
	n, err := parseInt64Lenient(s)
	if err != nil {
		return 0, err
	}
	if n < math.MinInt32 || n > math.MaxInt32 {
		return 0, fmt.Errorf("value %s overflows int32", truncForError(s))
	}
	return int32(n), nil
}

// jsonNumberToInt64 converts a json.Number reflect.Value to a validated int64,
// checking that the value is a whole number in int64 range. It routes through
// [parseInt64Lenient] for precision-preserving parsing. The error comes back
// bare; you wrap it in your own SemanticError.
func jsonNumberToInt64(v reflect.Value) (int64, bool, error) {
	if v.Type() != jsonNumberType {
		return 0, false, nil
	}
	n, err := parseInt64Lenient(string(v.Interface().(json.Number)))
	if err != nil {
		return 0, true, err
	}
	return n, true, nil
}

// appendAvroInt appends v as an Avro int (zigzag varint, narrowed to int32).
// We take reflect.Int*/Uint*/Float*/json.Number, with the overflow and
// precision checks each needs. Keep it a direct call: the compiler inlines it.
func appendAvroInt(dst []byte, v reflect.Value) ([]byte, error) {
	if v.CanInt() {
		n := v.Int()
		if n < math.MinInt32 || n > math.MaxInt32 {
			return nil, &SemanticError{GoType: v.Type(), AvroType: "int", Err: fmt.Errorf("value %d overflows int32", n)}
		}
		return appendVarint(dst, int32(n)), nil
	}
	if v.CanUint() {
		n := v.Uint()
		if n > math.MaxInt32 {
			return nil, &SemanticError{GoType: v.Type(), AvroType: "int", Err: fmt.Errorf("value %d overflows int32", n)}
		}
		return appendVarint(dst, int32(n)), nil
	}
	if v.CanFloat() {
		n, err := floatFitsInt32From(v.Float(), v.Type().Bits())
		if err != nil {
			return nil, semErrW(v, "int", err)
		}
		return appendVarint(dst, n), nil
	}
	if v.Type() == jsonNumberType {
		n, err := parseInt32Lenient(string(v.Interface().(json.Number)))
		if err != nil {
			return nil, semErrW(v, "int", err)
		}
		return appendVarint(dst, n), nil
	}
	return nil, semErr(v, "int")
}

// appendAvroLong is appendAvroInt with the int64 bound + varlong emit.
func appendAvroLong(dst []byte, v reflect.Value) ([]byte, error) {
	if v.CanInt() {
		return appendVarlong(dst, v.Int()), nil
	}
	if v.CanUint() {
		n := v.Uint()
		if n > math.MaxInt64 {
			return nil, &SemanticError{GoType: v.Type(), AvroType: "long", Err: fmt.Errorf("value %d overflows int64", n)}
		}
		return appendVarlong(dst, int64(n)), nil
	}
	if v.CanFloat() {
		n, err := floatFitsInt64From(v.Float(), v.Type().Bits())
		if err != nil {
			return nil, semErrW(v, "long", err)
		}
		return appendVarlong(dst, n), nil
	}
	if n, ok, err := jsonNumberToInt64(v); ok {
		if err != nil {
			return nil, semErrW(v, "long", err)
		}
		return appendVarlong(dst, n), nil
	}
	return nil, semErr(v, "long")
}

var (
	serInt    = serPrim("int", appendAvroInt)
	serLong   = serPrim("long", appendAvroLong)
	serFloat  = serPrim("float", appendAvroFloat32)
	serDouble = serPrim("double", appendAvroFloat64)
)

// finiteFloat32Overflows reports whether f is a finite float64 whose float32(f)
// narrowing is +/-Inf. +/-Inf and NaN return false: they have valid float32 forms,
// so a finite-only caller must not reject them. Encode-side narrowing takes
// +/-Inf silently, per the lossy-destination policy. Only decode uses this, to
// report precision loss when you picked a smaller Go target (deserDouble
// setFloatValue with a Float32 target, udDouble with a Float32 target).
func finiteFloat32Overflows(f float64) bool {
	return !math.IsInf(f, 0) && !math.IsNaN(f) && math.IsInf(float64(float32(f)), 0)
}

// float32WireBits returns f's exact 32-bit pattern, matching Java's
// Float.floatToRawIntBits and the unsafe path (usFloat). reflect.Value.Float()
// would widen to float64 and narrow back, quieting a signaling-NaN payload. We
// skip that detour so float32 encodes identically on every path. v must be
// Kind Float32.
func float32WireBits(v reflect.Value) uint32 {
	// float32 to float64 and back is bit-exact for every non-NaN value, so
	// only a NaN needs the raw read to keep a signaling payload, as Java's
	// floatToRawIntBits does.
	f := float32(v.Float())
	if f == f { // not NaN
		return math.Float32bits(f)
	}
	if v.CanAddr() {
		return *(*uint32)(unsafe.Pointer(v.UnsafeAddr()))
	}
	if v.Type() == float32Type {
		// Non-addressable builtin float32 (e.g. Encode(f32)): Interface()
		// preserves the bits and is alloc-free here (the box is unpacked
		// immediately, so it stays on the stack).
		return math.Float32bits(v.Interface().(float32))
	}
	// Named float32, non-addressable: bit-copy into an addressable temp via
	// Set (a typedmemmove, not a numeric conversion), then read raw.
	tmp := reflect.New(v.Type()).Elem()
	tmp.Set(v)
	return *(*uint32)(unsafe.Pointer(tmp.UnsafeAddr()))
}

// appendAvroFloat32 appends v's 4-byte float encoding to dst. Encoding into a
// float schema is lossy by destination: an integer past the 24-bit mantissa
// IEEE-rounds and a float64 past float32's range narrows to +/-Inf, as in
// Java and fastavro. Use "long" if you want large integers to round-trip.
// Every reflect-typed float encode goes through here.
func appendAvroFloat32(dst []byte, v reflect.Value) ([]byte, error) {
	if v.Kind() == reflect.Float32 {
		// Same-width: emit exact bits (preserve sNaN), matching Java + unsafe.
		return appendUint32(dst, float32WireBits(v)), nil
	}
	if v.CanFloat() {
		// A float64 source is a genuine narrowing to float32, lossy by design.
		return appendUint32(dst, math.Float32bits(float32(v.Float()))), nil
	}
	if v.CanInt() {
		return appendUint32(dst, math.Float32bits(float32(v.Int()))), nil
	}
	if v.CanUint() {
		return appendUint32(dst, math.Float32bits(float32(v.Uint()))), nil
	}
	if fv, ok, err := jsonNumberToFloat(v, 32); ok {
		if err != nil {
			return nil, semErrW(v, "float", err)
		}
		return appendAvroFloat32(dst, fv)
	}
	return nil, semErr(v, "float")
}

// appendAvroFloat64 is the same helper for Avro double, under the same
// lossy-destination policy: an int or uint past float64's 53-bit mantissa
// silently IEEE-rounds.
func appendAvroFloat64(dst []byte, v reflect.Value) ([]byte, error) {
	if v.CanFloat() {
		return appendUint64(dst, math.Float64bits(v.Float())), nil
	}
	if v.CanInt() {
		return appendUint64(dst, math.Float64bits(float64(v.Int()))), nil
	}
	if v.CanUint() {
		return appendUint64(dst, math.Float64bits(float64(v.Uint()))), nil
	}
	if fv, ok, err := jsonNumberToFloat(v, 64); ok {
		if err != nil {
			return nil, semErrW(v, "double", err)
		}
		return appendAvroFloat64(dst, fv)
	}
	return nil, semErr(v, "double")
}

// rejectJSONNumberRawTarget returns a SemanticError when v is a json.Number
// encoding against bytes, fixed, or enum: json.Number is a numeric carrier
// and is valid only for the numeric Avro types. A plain string is still
// accepted at these sites. Call it inside a string-kind branch.
func rejectJSONNumberRawTarget(v reflect.Value, avroType string) error {
	if v.Type() == jsonNumberType {
		return semErr(v, avroType)
	}
	return nil
}

func serBytes(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "bytes")
	}
	// We take a plain string for json.Unmarshal pipelines, where a JSON string
	// may stand for an Avro bytes field, but reject json.Number. It is a
	// numeric carrier, valid only for the numeric Avro types, so a bytes
	// target is a type mismatch. Symmetric with the decoder, which rejects a
	// json.Number bytes target. See rejectJSONNumberRawTarget.
	if v.Kind() == reflect.String {
		if err := rejectJSONNumberRawTarget(v, "bytes"); err != nil {
			return nil, err
		}
		return doSerString(dst, v.String()), nil
	}
	if (v.Kind() != reflect.Array && v.Kind() != reflect.Slice) || v.Type().Elem().Kind() != reflect.Uint8 {
		return nil, semErr(v, "bytes")
	}
	return doSerBytes(dst, v, depth), nil
}

var serString = serPrim("string", appendAvroString)

// appendAvroString appends v as an Avro string. This resolution order is the
// contract for every Avro-string-typed encode site:
//
//  1. json.Number is rejected (Kind==String, numeric semantics; we let union
//     dispatch route it to a numeric branch).
//  2. encoding.TextAppender (preferred over TextMarshaler when a type has
//     both; it appends into dst, saving one alloc).
//  3. encoding.TextMarshaler: MarshalText, then write.
//  4. reflect.String: write the underlying string.
//  5. []byte slice: write the bytes.
//  6. Anything else: SemanticError.
//
// The text interfaces come before the string kind, so your string-kind type
// implementing TextMarshaler encodes its marshaled form, as in
// encoding/json. appendAvroStringJSON keeps the same precedence for JSON.
func appendAvroString(dst []byte, v reflect.Value) ([]byte, error) {
	// One Type() read serves both discriminators: we reject json.Number, and
	// we send the builtin (unnamed) string, the common case and one that can
	// carry no text-out method, straight past the textOutFor probe. Named
	// string types fall through to the text-aware arms below.
	t := v.Type()
	if t == jsonNumberType {
		return nil, semErr(v, "string")
	}
	if t == stringType {
		return doSerString(dst, v.String()), nil
	}
	if a, m := textOutFor(v); a != nil {
		// We prefer AppendText for the alloc-free inline write: reserve a
		// single-byte length placeholder, let appendText write the text after
		// it, then backfill the real header, shifting the text iff the header
		// grew past 1 byte.
		mark := len(dst)
		dst = appendVarlong(dst, 0)
		hdrLen := len(dst) - mark
		var err error
		dst, err = appendText(dst, a)
		if err != nil {
			return nil, &SemanticError{GoType: v.Type(), AvroType: "string", Err: err}
		}
		textLen := len(dst) - mark - hdrLen
		var buf [10]byte
		hdr := appendVarlong(buf[:0], int64(textLen))
		if len(hdr) == hdrLen {
			copy(dst[mark:], hdr)
		} else {
			dst = append(dst, make([]byte, len(hdr)-hdrLen)...)
			copy(dst[mark+len(hdr):], dst[mark+hdrLen:mark+hdrLen+textLen])
			copy(dst[mark:], hdr)
		}
		return dst, nil
	} else if m != nil {
		text, err := m.MarshalText()
		if err != nil {
			return nil, &SemanticError{GoType: v.Type(), AvroType: "string", Err: err}
		}
		return doSerString(dst, string(text)), nil
	}
	if v.Kind() == reflect.String {
		return doSerString(dst, v.String()), nil
	}
	if v.Kind() == reflect.Slice && v.Type().Elem().Kind() == reflect.Uint8 {
		// doSerString does `append(dst, s...)` and does not retain s, so we
		// alias v.Bytes() rather than copy.
		b := v.Bytes()
		return doSerString(dst, unsafe.String(unsafe.SliceData(b), len(b))), nil
	}
	return nil, semErrText(v, "string", false)
}

// appendAvroStringJSON appends v as a JSON string, with appendAvroString's
// precedence.
func appendAvroStringJSON(buf []byte, v reflect.Value) ([]byte, error) {
	// One Type() read for both discriminators (see appendAvroString).
	t := v.Type()
	if t == jsonNumberType {
		return nil, semErr(v, "string")
	}
	if t == stringType {
		return appendJSONString(buf, v.String()), nil
	}
	n := len(buf)
	buf, ok, err := appendTextValue(buf, v, "string")
	if err != nil {
		return nil, err
	} else if ok {
		// The raw text is at buf[n:]. Escaping can grow it, so we append the
		// quoted form after the raw text and then move it down over the raw
		// text.
		raw := buf[n:]
		buf = appendJSONString(buf, unsafe.String(unsafe.SliceData(raw), len(raw)))
		return buf[:n+copy(buf[n:], buf[n+len(raw):])], nil
	}
	if v.Kind() == reflect.String {
		return appendJSONString(buf, v.String()), nil
	}
	if v.Kind() == reflect.Slice && v.Type().Elem().Kind() == reflect.Uint8 {
		b := v.Bytes()
		return appendJSONString(buf, unsafe.String(unsafe.SliceData(b), len(b))), nil
	}
	return nil, semErrText(v, "string", false)
}

////////////////////
// STRING & BYTES //
////////////////////

func doSerBytes(dst []byte, v reflect.Value, _ int) []byte {
	l := v.Len()
	dst = appendVarlong(dst, int64(l))
	if l == 0 {
		return dst
	}
	// Bytes reads a slice whether or not it is addressable, and a slice in
	// an any is not.
	if v.Kind() == reflect.Slice {
		return append(dst, v.Bytes()...)
	}
	return appendByteArray(dst, v)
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
	// defaultErr defers a verdict about defaultBytes from parse to encode. A
	// schema whose default cannot be written is still a schema a reader must
	// parse, since a reader that drops the field never writes it, so the
	// parse records the reason and every consumer of defaultBytes reports
	// it when the default would reach the wire.
	defaultErr error
	// defaultNest is how many levels of nesting a decoder charges to read
	// defaultBytes back. appendDefault charges the same, so we never write
	// a default at a depth where our own decoder refuses it.
	defaultNest int
}

// avroType names the field's Avro type, or "" when the field has no
// metadata. We ask the metadata rather than keep a copy beside it; a field
// whose meta is missing, which only a hand-assembled field can be, matches
// no arm and declines to reflect.
func (f *serRecordField) avroType() string {
	if f.meta == nil {
		return ""
	}
	return f.meta.avroType
}

// appendDefault appends the field's pre-encoded default, or returns the verdict
// we recorded when we built it. One accessor rather than a check beside each
// append, so a later consumer cannot pick up the bytes without the verdict that
// governs them. depth is the record's own.
func (f *serRecordField) appendDefault(dst []byte, depth int) ([]byte, error) {
	if f.defaultErr != nil {
		return nil, f.defaultErr
	}
	if fillTooDeep(depth, f.defaultNest) {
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

// fillTooDeep reports whether a value that nests nest levels, written for a
// field of a record at depth, passes the limit. We ask before we write a
// default, whose bytes no serializer walked.
func fillTooDeep(depth, nest int) bool {
	return nest > 0 && tooDeep(depth+nest)
}

// ozAction is what an omitzero-tagged field does when its Go value is zero (or
// IsZero() reports true). It is the one authority for the omitzero contract.
// The binary, JSON, and unsafe encode paths all read it, so they cannot drift
// apart, which is the doc-vs-impl divergence this consolidates. See doc.go's
// "# Struct tags".
type ozAction uint8

const (
	ozNoop    ozAction = iota // no-op: encode the zero value normally
	ozDefault                 // emit the field's schema default (== map default-fill)
	ozNull                    // emit the null branch (a nullable field with no default)
)

// omitzeroAction reports what omitzero does for a zero value of this field:
// fill the schema default if it has one, else null if the field is a nullable
// union, else nothing. That mirrors map[string]any default-fill, except a
// nullable field with no default yields null here rather than the "missing key"
// error map-fill raises. A zero value of a nullable field maps naturally to its
// null branch.
func (f *serRecordField) omitzeroAction() ozAction {
	switch {
	case f.hasDefault:
		return ozDefault
	case f.avroType() == "nullunion":
		return ozNull
	default:
		return ozNoop
	}
}

type serRecord struct {
	fields []serRecordField
	names  []string
	cache  sync.Map // map[reflect.Type]*cachedMapping
	fast   sync.Map // map[reflect.Type]*fastRecordSer, compiled unsafe path
}

// fastFor returns the compiled unsafe fast path for t, or nil if we have not
// compiled one yet. Read-only, for nested-record sites that do not trigger the
// compile themselves; the outer record's slow-path entry does that.
func (s *serRecord) fastFor(t reflect.Type) *fastRecordSer {
	if v, ok := s.fast.Load(t); ok {
		return v.(*fastRecordSer)
	}
	return nil
}

// loadOrCompileFast returns the compiled fast path for t, compiling and storing
// it on the first call. It returns nil when the compile fails (typeFieldMapping
// rejects t), and you fall back to reflect. Two goroutines compiling the same
// type each build their own *fastRecordSer; LoadOrStore picks one winner, so
// everyone ends up with the same pointer.
func (s *serRecord) loadOrCompileFast(t reflect.Type) *fastRecordSer {
	if fast := s.fastFor(t); fast != nil {
		return fast
	}
	fast := compileFastSer(s.fields, s.names, &s.cache, t)
	if fast == nil {
		return nil
	}
	actual, _ := s.fast.LoadOrStore(t, fast)
	return actual.(*fastRecordSer)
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

// arrayRecordOf returns v as an ArrayRecord. We read an addressable v in
// place, because v.Interface would copy the slice header to the heap.
func arrayRecordOf(v reflect.Value) ArrayRecord {
	if v.CanAddr() {
		return *(*ArrayRecord)(unsafe.Pointer(v.UnsafeAddr()))
	}
	return v.Interface().(ArrayRecord)
}

func (s *serRecord) ser(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	if tooDeep(depth) {
		return nil, errTooDeep
	}
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "record")
	}
	k := v.Kind()
	t := v.Type()
	if t == arrayRecordType {
		row := arrayRecordOf(v)
		if len(row) != len(s.fields) {
			return nil, &SemanticError{GoType: t, AvroType: "record", Err: fmt.Errorf("record has %d fields, value has %d", len(s.fields), len(row))}
		}
		for i := range s.fields {
			f := &s.fields[i]
			// A nil value is a zero any, as in the map arm below.
			var rv reflect.Value
			if value := row[i]; value != nil {
				rv = reflect.ValueOf(value)
			} else {
				rv = reflect.Zero(anyType)
			}
			if dst, err = f.fn(dst, rv, depth+1); err != nil {
				return nil, recordFieldError(t, f.name, err)
			}
		}
		return dst, nil
	}
	if k != reflect.Struct && (k != reflect.Map || t.Key().Kind() != reflect.String) {
		return nil, &SemanticError{GoType: t, AvroType: "record"}
	}
	if k == reflect.Map {
		// map[string]any fast path: reflect.Value.MapIndex copies the value
		// through reflect.copyVal, which allocates per field for an
		// interface{} element map. Direct map access skips that. Your keys
		// must match the schema's canonical field names. Aliases are a
		// reader-side decode concept and mean nothing on encode: we are the
		// writer, and our output uses our schema's canonical names.
		if t == mapStringAnyType {
			m := v.Interface().(map[string]any)
			for _, f := range s.fields {
				value, exists := m[f.name]
				if !exists {
					if !f.hasDefault {
						return nil, missingKeyError(t, f.name)
					}
					if dst, err = f.appendDefault(dst, depth); err != nil {
						return nil, recordFieldError(t, f.name, err)
					}
					continue
				}
				// reflect.Zero(any) gives a valid zero any that flows through
				// indirect and serUnion's nil checks; reflect.ValueOf(nil)
				// would be the invalid Value.
				var rv reflect.Value
				if value != nil {
					rv = reflect.ValueOf(value)
				} else {
					rv = reflect.Zero(anyType)
				}
				if dst, err = f.fn(dst, rv, depth+1); err != nil {
					return nil, recordFieldError(t, f.name, err)
				}
			}
			return dst, nil
		}
		keyType := t.Key()
		for _, f := range s.fields {
			if err := validateJSONNumberMapKey(f.name, keyType, "record"); err != nil {
				return nil, err
			}
			value := v.MapIndex(mapKeyAs(t, f.nameVal))
			if !value.IsValid() {
				if !f.hasDefault {
					return nil, missingKeyError(t, f.name)
				}
				if dst, err = f.appendDefault(dst, depth); err != nil {
					return nil, recordFieldError(t, f.name, err)
				}
				continue
			}
			if dst, err = f.fn(dst, value, depth+1); err != nil {
				return nil, recordFieldError(t, f.name, err)
			}
		}
		return dst, nil
	}
	// Struct: try the precompiled unsafe fast path, which needs an
	// addressable value. We dispatch at the same depth: serRecordFast is
	// the fast body for this record node and passes its fields at depth+1
	// as the reflect path does.
	if v.CanAddr() {
		if fast := s.loadOrCompileFast(t); fast != nil {
			return serRecordFast(dst, fast, v, depth)
		}
	}
	// Slow path: reflect field access.
	mapping, err := typeFieldMapping(s.names, &s.cache, t)
	if err != nil {
		return nil, err
	}
	for i, f := range s.fields {
		fv := fieldByIndexZero(v, mapping.indices[i])
		// omitzero: a zero (or IsZero) value encodes as if the field were
		// absent, so the schema default, else null for a nullable field,
		// else the zero itself. omitzeroAction makes that call for all of
		// us, so binary, JSON, and unsafe agree. The null byte depends on
		// the union: ["null",T] is 0x00 (index 0), ["T","null"] is 0x02
		// (zigzag index 1), from nullUnionBytes.
		if mapping.omitzero[i] && valueIsZero(fv) {
			switch f.omitzeroAction() {
			case ozDefault:
				if dst, err = f.appendDefault(dst, depth); err != nil {
					return nil, recordFieldError(t, f.name, err)
				}
				continue
			case ozNull:
				nullByte, _ := nullUnionBytes(f.meta != nil && f.meta.nullSecond)
				dst = append(dst, nullByte)
				continue
			}
			// ozNoop: fall through to the normal field encoder.
		}
		if dst, err = f.fn(dst, fv, depth+1); err != nil {
			return nil, recordFieldError(t, f.name, err)
		}
	}
	return dst, nil
}

type serEnum struct {
	symbols []string
	// symbolIdx is the shared symbol-to-ordinal lookup; see enumSymbolIndex
	// for when it is nil. The enum's schemaNode holds the same map, so the
	// JSON arms resolve a symbol through this table too instead of scanning
	// the symbol slice once per value.
	symbolIdx map[string]int
}

// enumIndexMin is the symbol count above which an enum gets a lookup map.
// Below it the linear scan beats a map lookup, and the constant itself caps the
// scan, so both wires stay O(1) in the symbol count either way. One threshold,
// read by every consumer: a second spelling of it is how the two wires would
// come to disagree about which enums are cheap to search.
const enumIndexMin = 8

// enumSymbolIndex builds the symbol-to-ordinal lookup an enum's consumers
// share, or nil when the enum is small enough to scan. We build it once at
// schema-build time so the hot path faces no lock-or-race choice.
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

func newSerEnum(symbols []string, idx map[string]int) *serEnum {
	return &serEnum{symbols: symbols, symbolIdx: idx}
}

func (s *serEnum) indexOfSymbol(needle string) (int, bool) {
	return lookupEnumSymbol(s.symbols, s.symbolIdx, needle)
}

// lookupEnumSymbol resolves a symbol name to its ordinal against an enum's
// symbols and its (possibly nil) index. Both wires ask here, so the binary
// encoder cannot be answering from a table while a JSON arm scans.
func lookupEnumSymbol(symbols []string, idx map[string]int, needle string) (int, bool) {
	if idx != nil {
		i, ok := idx[needle]
		return i, ok
	}
	for i, symbol := range symbols {
		if symbol == needle {
			return i, true
		}
	}
	return 0, false
}

func (n *schemaNode) symbolIndex(needle string) (int, bool) {
	return lookupEnumSymbol(n.symbols, n.symbolIdx, needle)
}

// enumOrdinalIndex validates an integer-kind enum carrier as an ordinal and
// returns it as an int. We range-check in the carrier's own width before
// narrowing, since narrowing first truncates a value at or above 2^32 on a
// 32-bit build and would encode the wrong symbol. Both encoders share it.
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

func (s *serEnum) ser(dst []byte, v reflect.Value, _ int) ([]byte, error) {
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "enum")
	}
	// Builtin string fast path: an unnamed string can carry no text-out
	// method, so it *is* the symbol and we skip the appendTextValue probe.
	// This is a shortcut for the provably text-less builtin only. Named
	// string types fall through to appendTextValue below, so a named string
	// with MarshalText still uses it.
	if v.Type() == stringType {
		needle := v.String()
		if i, ok := s.indexOfSymbol(needle); ok {
			return appendVarint(dst, int32(i)), nil
		}
		return nil, unknownSymbolError(v.Type(), needle)
	}
	// Text-out methods first: a carrier's MarshalText or AppendText, if it has
	// one, names its symbol, which survives a Go int whose value does not
	// match the Avro symbol order (Java's getEnumOrdinal(datum.toString())).
	// Named string types without a text method, and plain ints, fall through.
	n := len(dst)
	if out, ok, err := appendTextValue(dst, v, "enum"); err != nil {
		return nil, err
	} else if ok {
		needle := unsafe.String(unsafe.SliceData(out[n:]), len(out)-n)
		if i, idxOk := s.indexOfSymbol(needle); idxOk {
			return appendVarint(out[:n], int32(i)), nil
		}
		return nil, unknownSymbolError(v.Type(), needle)
	}
	if v.Kind() == reflect.String {
		// The jsonNumberType exclusion, at the enum gate. Without it we look
		// the number's content up as a symbol name and silently encode an
		// ordinal the decoder (setEnumTarget, then setStringTarget, then
		// rejectJSONNumberStringTarget) can never read back.
		if err := rejectJSONNumberRawTarget(v, "enum"); err != nil {
			return nil, err
		}
		needle := v.String()
		if i, ok := s.indexOfSymbol(needle); ok {
			return appendVarint(dst, int32(i)), nil
		}
		return nil, unknownSymbolError(v.Type(), needle)
	}
	if v.CanInt() || v.CanUint() {
		n, err := enumOrdinalIndex(v, len(s.symbols))
		if err != nil {
			return nil, &SemanticError{GoType: v.Type(), AvroType: "enum", Err: err}
		}
		return appendVarint(dst, int32(n)), nil
	}
	return nil, semErrText(v, "enum", false)
}

type serArray struct {
	serItem serfn
	// zeroByteItems is whether the item schema's minimum is 0 bytes, which
	// means every item encodes to zero bytes. ser reads it to reject an
	// array over maxZeroByteItems before it encodes any item.
	zeroByteItems bool
}

// arrayZeroByteEncodeCompliance refuses an array of n zero-byte items past
// maxZeroByteItems, where emptyBody says that its items encode to no bytes.
// Every array encoder whose items have a minimum of 0 bytes calls it before its
// item loop, so a huge slice of zero-size Go values, which takes no memory, is
// refused before we loop over it. It checks one array alone.
func arrayZeroByteEncodeCompliance(emptyBody bool, n int) error {
	if emptyBody && n > maxZeroByteItems {
		return &SemanticError{AvroType: "array", Err: errZeroByteItems}
	}
	return nil
}

func (s *serArray) ser(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	if tooDeep(depth) {
		return nil, errTooDeep
	}
	dst, v, l, err := serArrayPreamble(dst, v)
	if err != nil || l == 0 {
		return dst, err
	}
	if err := arrayZeroByteEncodeCompliance(s.zeroByteItems, l); err != nil {
		return nil, err
	}
	for i := range l {
		if dst, err = s.serItem(dst, v.Index(i), depth+1); err != nil {
			return nil, err
		}
	}
	return append(dst, 0), nil
}

// unwrapElemPtr unwraps a pointer or interface element for the serArray and
// serMap primitive specializations, one level inline and deeper chains
// through indirect. We hand indirect the original element, not the peeled
// one, so a container element accepts exactly maxIndirectDepth levels like
// every other context; a fresh budget after one peel would accept a chain
// the wire's own reader cannot decode.
func unwrapElemPtr(v reflect.Value) (reflect.Value, error) {
	if v.IsNil() {
		if v.Kind() == reflect.Interface {
			return v, errEncodeNil
		}
		return v, errIndirectNil
	}
	if e := v.Elem(); e.Kind() != reflect.Interface && e.Kind() != reflect.Pointer {
		return e, nil
	}
	return indirect(v)
}

// peelElem unwraps one Pointer/Interface layer from an array or map element. A
// nil returns the bare unwrap error, which the caller passes through nilAs, so
// the record around the element names itself and the field. Keep it a direct
// call.
func peelElem(v reflect.Value) (reflect.Value, error) {
	if v.Kind() != reflect.Interface && v.Kind() != reflect.Pointer {
		return v, nil
	}
	return unwrapElemPtr(v)
}

// appendArrayPrimitive runs the shared sequence for the primitive serArray
// specializations: preamble, per-element peel, appendFn, terminator. appendFn
// is a typed function-pointer parameter, *not* a closure capture, so the
// compiler emits one indirect call per element, matching the inlined
// direct-call shape.
func appendArrayPrimitive(
	dst []byte, v reflect.Value, depth int, avroType string,
	appendFn func([]byte, reflect.Value) ([]byte, error),
) ([]byte, error) {
	if tooDeep(depth) {
		return nil, errTooDeep
	}
	dst, v, l, err := serArrayPreamble(dst, v)
	if err != nil || l == 0 {
		return dst, err
	}
	// We hoist the per-element type dispatch out of the loop when the
	// element type is the natural Go type for this Avro primitive: each fast
	// loop is a read and an emit with no coercion. Named, other-width,
	// pointer, text, and json.Number elements fall to the general loop. Each
	// case first asserts the unnamed []V; the hoist loop under it handles
	// [N]T arrays and non-interfaceable slices. float32 emits raw bits, which
	// equal float32WireBits for every value.
	switch et := v.Type().Elem(); {
	case avroType == "string" && et == stringType:
		if s, ok := sliceOf[string](v); ok {
			for _, x := range s {
				dst = doSerString(dst, x)
			}
			return append(dst, 0), nil
		}
		for i := range l {
			dst = doSerString(dst, v.Index(i).String())
		}
		return append(dst, 0), nil
	case avroType == "boolean" && et == boolType:
		if s, ok := sliceOf[bool](v); ok {
			for _, x := range s {
				if x {
					dst = append(dst, 1)
				} else {
					dst = append(dst, 0)
				}
			}
			return append(dst, 0), nil
		}
		for i := range l {
			if v.Index(i).Bool() {
				dst = append(dst, 1)
			} else {
				dst = append(dst, 0)
			}
		}
		return append(dst, 0), nil
	case avroType == "int" && et == int32Type:
		if s, ok := sliceOf[int32](v); ok {
			for _, x := range s {
				dst = appendVarint(dst, x)
			}
			return append(dst, 0), nil
		}
		for i := range l {
			dst = appendVarint(dst, int32(v.Index(i).Int()))
		}
		return append(dst, 0), nil
	case avroType == "long" && (et == int64Type || et == intType):
		if s, ok := sliceOf[int64](v); ok {
			for _, x := range s {
				dst = appendVarlong(dst, x)
			}
			return append(dst, 0), nil
		}
		if s, ok := sliceOf[int](v); ok {
			for _, x := range s {
				dst = appendVarlong(dst, int64(x))
			}
			return append(dst, 0), nil
		}
		for i := range l {
			dst = appendVarlong(dst, v.Index(i).Int())
		}
		return append(dst, 0), nil
	case avroType == "float" && et == float32Type:
		if s, ok := sliceOf[float32](v); ok {
			for _, x := range s {
				dst = appendUint32(dst, math.Float32bits(x))
			}
			return append(dst, 0), nil
		}
		for i := range l {
			dst = appendUint32(dst, float32WireBits(v.Index(i)))
		}
		return append(dst, 0), nil
	case avroType == "double" && et == float64Type:
		if s, ok := sliceOf[float64](v); ok {
			for _, x := range s {
				dst = appendUint64(dst, math.Float64bits(x))
			}
			return append(dst, 0), nil
		}
		for i := range l {
			dst = appendUint64(dst, math.Float64bits(v.Index(i).Float()))
		}
		return append(dst, 0), nil
	}
	for i := range l {
		elem, err := peelElem(v.Index(i))
		if err != nil {
			return nil, nilAs(err, avroType)
		}
		if dst, err = appendFn(dst, elem); err != nil {
			return nil, err
		}
	}
	return append(dst, 0), nil
}

// appendMapPrimitive encodes a map whose values are an Avro primitive. An
// exactly-string key plus an exactly-natural value type makes the map a
// known concrete type we range natively. The reflect fallback covers
// everything else, reusing two addressable Values through SetIterKey and
// SetIterValue rather than allocating per entry.
func appendMapPrimitive(
	dst []byte, v reflect.Value, depth int, avroType string,
	appendFn func([]byte, reflect.Value) ([]byte, error),
) ([]byte, error) {
	if tooDeep(depth) {
		return nil, errTooDeep
	}
	dst, v, l, err := serMapPreamble(dst, v)
	if err != nil || l == 0 {
		return dst, err
	}
	keyType := v.Type().Key()
	// The comma-ok assertion also turns away a named map type, which takes
	// the reflect path. A string key never needs json.Number validation.
	if keyType == stringType && v.CanInterface() {
		switch et := v.Type().Elem(); {
		case avroType == "string" && et == stringType:
			if m, ok := v.Interface().(map[string]string); ok {
				for k, val := range m {
					dst = doSerString(dst, k)
					dst = doSerString(dst, val)
				}
				return append(dst, 0), nil
			}
		case avroType == "int" && et == int32Type:
			if m, ok := v.Interface().(map[string]int32); ok {
				for k, val := range m {
					dst = doSerString(dst, k)
					dst = appendVarint(dst, val)
				}
				return append(dst, 0), nil
			}
		case avroType == "long" && et == int64Type:
			if m, ok := v.Interface().(map[string]int64); ok {
				for k, val := range m {
					dst = doSerString(dst, k)
					dst = appendVarlong(dst, val)
				}
				return append(dst, 0), nil
			}
		case avroType == "long" && et == intType:
			if m, ok := v.Interface().(map[string]int); ok {
				for k, val := range m {
					dst = doSerString(dst, k)
					dst = appendVarlong(dst, int64(val))
				}
				return append(dst, 0), nil
			}
		case avroType == "float" && et == float32Type:
			if m, ok := v.Interface().(map[string]float32); ok {
				for k, val := range m {
					dst = doSerString(dst, k)
					// Native float32: we emit exact bits, preserving sNaN, to
					// match Java floatToRawIntBits, the unsafe path, and the
					// reflect path via float32WireBits.
					dst = appendUint32(dst, math.Float32bits(val))
				}
				return append(dst, 0), nil
			}
		case avroType == "double" && et == float64Type:
			if m, ok := v.Interface().(map[string]float64); ok {
				for k, val := range m {
					dst = doSerString(dst, k)
					dst = appendUint64(dst, math.Float64bits(val))
				}
				return append(dst, 0), nil
			}
		case avroType == "boolean" && et == boolType:
			if m, ok := v.Interface().(map[string]bool); ok {
				for k, val := range m {
					dst = doSerString(dst, k)
					if val {
						dst = append(dst, 1)
					} else {
						dst = append(dst, 0)
					}
				}
				return append(dst, 0), nil
			}
		}
	}
	// Reflect fallback: non-string keys, named / other-width / pointer / text
	// value types, named map types, and non-interfaceable maps. SetIterKey and
	// SetIterValue reuse two addressable Values, so iteration costs 2 heap
	// allocs per encode, not 2 per entry (iter.Key(), iter.Value()).
	keyNeedsJSONNumberCheck := keyType == jsonNumberType
	keyV := reflect.New(keyType).Elem()
	valV := reflect.New(v.Type().Elem()).Elem()
	iter := v.MapRange()
	for iter.Next() {
		keyV.SetIterKey(iter)
		key := keyV.String()
		if keyNeedsJSONNumberCheck {
			if err := validateJSONNumberMapKey(key, keyType, "map"); err != nil {
				return nil, err
			}
		}
		dst = doSerString(dst, key)
		valV.SetIterValue(iter)
		elem, err := peelElem(valV)
		if err != nil {
			return nil, nilAs(err, avroType)
		}
		if dst, err = appendFn(dst, elem); err != nil {
			return nil, err
		}
	}
	return append(dst, 0), nil
}

// serArrayPreamble is the shared preamble for every serArray method: indirect,
// kind check, length encode, empty return. It runs once per encode, so it costs
// nothing measurable.
func serArrayPreamble(dst []byte, v reflect.Value) ([]byte, reflect.Value, int, error) {
	v, err := indirect(v)
	if err != nil {
		return nil, v, 0, nilAs(err, "array")
	}
	if (v.Kind() != reflect.Array && v.Kind() != reflect.Slice) || v.Type() == arrayRecordType {
		return nil, v, 0, semErr(v, "array")
	}
	l := v.Len()
	dst = appendVarlong(dst, int64(l))
	return dst, v, l, nil
}

// The serArray methods below encode primitive items straight from v.Index(i),
// which keeps reflect.Values from escaping through serfn pointers. Each
// passes a direct symbol to appendArrayPrimitive: a closure factory forces
// the element to escape (~25% slower), and a generic with an empty-struct
// GCShape adds a dictionary lookup (+34-62%).

func (s *serArray) serString(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return appendArrayPrimitive(dst, v, depth, "string", appendAvroString)
}
func (s *serArray) serBoolean(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return appendArrayPrimitive(dst, v, depth, "boolean", appendAvroBool)
}
func (s *serArray) serInt(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return appendArrayPrimitive(dst, v, depth, "int", appendAvroInt)
}
func (s *serArray) serLong(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return appendArrayPrimitive(dst, v, depth, "long", appendAvroLong)
}
func (s *serArray) serFloat(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return appendArrayPrimitive(dst, v, depth, "float", appendAvroFloat32)
}
func (s *serArray) serDouble(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return appendArrayPrimitive(dst, v, depth, "double", appendAvroFloat64)
}

type serMap struct {
	serItem serfn
}

func (s *serMap) ser(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	if tooDeep(depth) {
		return nil, errTooDeep
	}
	dst, v, l, err := serMapPreamble(dst, v)
	if err != nil || l == 0 {
		return dst, err
	}
	keyType := v.Type().Key()
	// Reused addressable Values; see appendMapPrimitive. valV is addressable
	// where iter.Value() is not, so a struct-valued map takes serRecord's
	// unsafe fast path.
	keyV := reflect.New(keyType).Elem()
	valV := reflect.New(v.Type().Elem()).Elem()
	iter := v.MapRange()
	for iter.Next() {
		keyV.SetIterKey(iter)
		key := keyV.String()
		if err := validateJSONNumberMapKey(key, keyType, "map"); err != nil {
			return nil, err
		}
		dst = doSerString(dst, key)
		valV.SetIterValue(iter)
		if dst, err = s.serItem(dst, valV, depth+1); err != nil {
			return nil, err
		}
	}
	return append(dst, 0), nil
}

// serMapPreamble is the shared preamble for every serMap method: indirect, map
// and key check, length encode, empty return. It runs once per encode, so it
// costs nothing measurable.
func serMapPreamble(dst []byte, v reflect.Value) ([]byte, reflect.Value, int, error) {
	v, err := indirect(v)
	if err != nil {
		return nil, v, 0, nilAs(err, "map")
	}
	t := v.Type()
	if t.Kind() != reflect.Map || t.Key().Kind() != reflect.String {
		return nil, v, 0, &SemanticError{GoType: t, AvroType: "map"}
	}
	l := v.Len()
	dst = appendVarlong(dst, int64(l))
	return dst, v, l, nil
}

// The serMap methods below encode primitive values straight from iter.Value(),
// which keeps reflect.Values from escaping through serfn function pointers. We
// pick one at schema-build time from the map's value type. See serArray.serString
// for the factoring history.

func (s *serMap) serString(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return appendMapPrimitive(dst, v, depth, "string", appendAvroString)
}
func (s *serMap) serBoolean(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return appendMapPrimitive(dst, v, depth, "boolean", appendAvroBool)
}
func (s *serMap) serInt(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return appendMapPrimitive(dst, v, depth, "int", appendAvroInt)
}
func (s *serMap) serLong(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return appendMapPrimitive(dst, v, depth, "long", appendAvroLong)
}
func (s *serMap) serFloat(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return appendMapPrimitive(dst, v, depth, "float", appendAvroFloat32)
}
func (s *serMap) serDouble(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return appendMapPrimitive(dst, v, depth, "double", appendAvroFloat64)
}

type serSize struct {
	n int
}

func (s *serSize) ser(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "fixed")
	}
	t := v.Type()
	// We take [N]byte arrays, []byte slices, and plain strings of the right
	// length (json.Unmarshal pipelines). We reject json.Number
	// (Kind=reflect.String): it is a numeric carrier, valid only for the
	// numeric Avro types, symmetric with the decoder, which rejects a
	// json.Number fixed target.
	switch t.Kind() {
	case reflect.Array:
		if t.Elem().Kind() != reflect.Uint8 {
			return nil, &SemanticError{GoType: t, AvroType: "fixed"}
		}
		if t.Len() != s.n {
			return nil, fixedSizeError(t, t.Len(), s.n)
		}
	case reflect.Slice:
		if t.Elem().Kind() != reflect.Uint8 {
			return nil, &SemanticError{GoType: t, AvroType: "fixed"}
		}
		if v.Len() != s.n {
			return nil, fixedSizeError(t, v.Len(), s.n)
		}
		return append(dst, v.Bytes()...), nil
	case reflect.String:
		if err := rejectJSONNumberRawTarget(v, "fixed"); err != nil {
			return nil, err
		}
		str := v.String()
		if len(str) != s.n {
			return nil, fixedSizeError(t, len(str), s.n)
		}
		return append(dst, str...), nil
	default:
		return nil, &SemanticError{GoType: t, AvroType: "fixed"}
	}
	// We write fixed as raw bytes, with no length prefix.
	return appendByteArray(dst, v), nil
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

// timeOf returns v as a time.Time. v.Interface would copy an addressable
// value to the heap first, and a value behind a pointer is addressable.
func timeOf(v reflect.Value) time.Time {
	if v.CanAddr() {
		return *(*time.Time)(unsafe.Pointer(v.UnsafeAddr()))
	}
	return v.Interface().(time.Time)
}

// durationOf is timeOf for a Duration.
func durationOf(v reflect.Value) Duration {
	if v.CanAddr() {
		return *(*Duration)(unsafe.Pointer(v.UnsafeAddr()))
	}
	return v.Interface().(Duration)
}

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

// tryParseTimeString tries to parse a string value as RFC 3339.
//
// The jsonNumberType exclusion, at the timestamp probe: a json.Number must fall
// through to the numeric encode arm (serLong, jsonCoerceToInt64), which
// validates its content as a number, rather than be reread here as a timestamp
// string. Mirrors the decode side (formatToStringKindTarget).
func tryParseTimeString(v reflect.Value) (time.Time, bool) {
	if v.Kind() != reflect.String || v.Type() == jsonNumberType {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, v.String())
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

// extractTime returns v's time.Time content when v is a time.Time or a string
// that parses as RFC 3339. It is the timeType-arm/tryParseTimeString-arm shape
// every time-logical encode site uses, binary and JSON, so a change to the
// accepted-input set lives in one place.
func extractTime(v reflect.Value) (time.Time, bool) {
	if v.Type() == timeType {
		return timeOf(v), true
	}
	return tryParseTimeString(v)
}

// tryParseDateString tries to parse a string value as RFC 3339 or as ISO 8601
// date-only ("2006-01-02"). We exclude json.Number for the same reason as
// [tryParseTimeString]: a numeric carrier must fall through to the numeric
// encode arm, not be reread as a date string.
func tryParseDateString(v reflect.Value) (time.Time, bool) {
	if v.Kind() != reflect.String || v.Type() == jsonNumberType {
		return time.Time{}, false
	}
	s := v.String()
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t, err = time.Parse(time.DateOnly, s)
	}
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

// serTimeAsLong is the shared body of the six time-logical "long" serializers
// (timestamp and local-timestamp at millis, micros, nanos). Each wrapper passes
// its own timeTo<Logical> converter, mirroring deserTimeAsLong on decode.
func serTimeAsLong(dst []byte, v reflect.Value, depth int, conv func(time.Time) (int64, error)) ([]byte, error) {
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "long")
	}
	if t, ok := extractTime(v); ok {
		n, err := conv(t)
		if err != nil {
			return nil, semErrW(v, "long", err)
		}
		return appendVarlong(dst, n), nil
	}
	return serLong(dst, v, depth)
}

func serTimestampMillis(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return serTimeAsLong(dst, v, depth, timeToTimestampMillis)
}

func serTimestampMicros(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return serTimeAsLong(dst, v, depth, timeToTimestampMicros)
}

func serTimestampNanos(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return serTimeAsLong(dst, v, depth, timeToTimestampNanos)
}

// The local-timestamp serializers encode wall-clock fields as if UTC, matching
// fastavro and Java's TimeConversions.LocalTimestampMillisConversion, which
// uses toInstant(ZoneOffset.UTC). See timeToLocalTimestampMillis in logical.go
// for why.

func serLocalTimestampMillis(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return serTimeAsLong(dst, v, depth, timeToLocalTimestampMillis)
}

func serLocalTimestampMicros(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return serTimeAsLong(dst, v, depth, timeToLocalTimestampMicros)
}

func serLocalTimestampNanos(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	return serTimeAsLong(dst, v, depth, timeToLocalTimestampNanos)
}

func serDate(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "int")
	}
	if v.Type() == timeType {
		d, err := timeToDate(timeOf(v))
		if err != nil {
			return nil, &SemanticError{GoType: timeType, AvroType: "date", Err: err}
		}
		return appendVarint(dst, d), nil
	}
	if t, ok := tryParseDateString(v); ok {
		d, err := timeToDate(t)
		if err != nil {
			return nil, semErrW(v, "date", err)
		}
		return appendVarint(dst, d), nil
	}
	return serInt(dst, v, depth)
}

// serTimeMillis encodes a time-millis value from time.Duration, the
// canonical carrier, or time.Time, whose date and zone the wire cannot
// hold. Sub-millisecond nanoseconds truncate toward zero.
func serTimeMillis(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "int")
	}
	if v.Type() == durationType {
		ms, err := durationToTimeMillis(time.Duration(v.Int()))
		if err != nil {
			return nil, &SemanticError{GoType: durationType, AvroType: "time-millis", Err: err}
		}
		return appendVarint(dst, ms), nil
	}
	if v.Type() == timeType {
		// Time-of-day ms (< 86.4M) never overflows int32.
		return appendVarint(dst, int32(timeOfDay(timeOf(v)).Milliseconds())), nil
	}
	return serInt(dst, v, depth)
}

// serTimeMicros mirrors serTimeMillis at microsecond resolution. See that
// function's doc for the time.Time escape hatch's lossiness.
func serTimeMicros(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "long")
	}
	if v.Type() == durationType {
		return appendVarlong(dst, time.Duration(v.Int()).Microseconds()), nil
	}
	if v.Type() == timeType {
		return appendVarlong(dst, timeOfDay(timeOf(v)).Microseconds()), nil
	}
	return serLong(dst, v, depth)
}

func serDuration(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "fixed")
	}
	if v.Type() == avroDurationType {
		b := durationOf(v).Bytes()
		return append(dst, b[:]...), nil
	}
	return (&serSize{12}).ser(dst, v, depth)
}

// coerceDecimalRat is decimalRatFor with the indirect and SemanticError
// preamble factored out, returning the peeled v, the rat, ok, and err: a
// non-nil err is surfaced, ok means call your serRat helper, and neither
// means fall through to the opaque-bytes path. The three decimal encoders
// share it.
func coerceDecimalRat(v reflect.Value, avroType string) (reflect.Value, *big.Rat, bool, error) {
	v, err := indirect(v)
	if err != nil {
		return v, nil, false, nilAs(err, avroType)
	}
	r, ok, err := decimalRatFor(v)
	if err != nil {
		return v, nil, false, &SemanticError{GoType: v.Type(), AvroType: avroType, Err: err}
	}
	return v, r, ok, nil
}

// decimalRatFor pulls a *big.Rat out of v for a decimal logical type,
// trying big.Rat first and then tryCoerceToRat for float, json.Number, and
// numeric strings. It returns (rat, true, nil) on success, (nil, false, nil)
// when v is no number form so you may fall back to raw bytes, and
// (nil, false, err) when v is a number form we rejected, which you must
// propagate rather than re-encode as raw bytes.
func decimalRatFor(v reflect.Value) (*big.Rat, bool, error) {
	if v.Type() == bigRatType {
		// We only read the Rat, so we use an addressable one in place rather
		// than copy it. A *big.Rat peels to an addressable Rat.
		if v.CanAddr() {
			return (*big.Rat)(unsafe.Pointer(v.UnsafeAddr())), true, nil
		}
		tmp := v.Interface().(big.Rat)
		return &tmp, true, nil
	}
	return tryCoerceToRat(v)
}

// tryCoerceToRat converts float64, json.Number, or a numeric string to a
// *big.Rat for a decimal logical type. Floats go through shortest-decimal
// formatting rather than SetFloat64, which exposes the exact binary mantissa
// and would make every non-power-of-2 float fail any finite schema scale;
// Java's BigDecimal.valueOf takes the same route. The float arm skips the
// isJSONNumber and magnitude gates, since FormatFloat's output passes both.
func tryCoerceToRat(v reflect.Value) (*big.Rat, bool, error) {
	if v.CanFloat() {
		f := v.Float()
		// We reject non-finite values: NaN and +/-Inf are not in the decimal
		// value set. Java's BigDecimal.valueOf(double) throws
		// NumberFormatException, and fastavro's prepare_bytes_decimal errors
		// too (observed 1.12.2: a TypeError from Decimal("nan")'s
		// non-integer as_tuple exponent).
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, false, nil
		}
		// Format at the source's own precision: float32(0.33) widens to
		// 0.33000001311302185, whose fraction would not terminate at the
		// schema scale. Mirrors Java's new BigDecimal(Float.toString(f)).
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
		// The json.Number type says you meant a number, so a parse failure
		// (a malformed exponent) is fatal too.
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
		// A plain reflect.String that does not parse as a number may be
		// headed for the raw-bytes fallback (a non-numeric string field),
		// so we stay silent here.
	}
	return nil, false, nil
}

// decimalStackBytes sizes the buffer the binary decimal encoders hand
// decimalUnscaledBytes. 64 bytes hold an unscaled value of 153 digits; a wider
// one allocates.
const decimalStackBytes = 64

// decimalUnscaledBytes runs the shared pipeline: r to unscaled, validate
// precision, then big-endian two's-complement bytes, appended to buf. avroType
// labels the SemanticError ("bytes" or "fixed") and goType names the source
// type. One pipeline for the four decimal-emit sites (binary serBytesDecimal
// and serFixedDecimal, JSON appendAvroJSONBytesValue and appendAvroJSONFixed),
// so precision and scale handling cannot drift across them.
func decimalUnscaledBytes(buf []byte, r *big.Rat, scale, precision int, avroType string, goType reflect.Type) ([]byte, error) {
	if b, ok := appendDecimalWords(buf, r, scale, precision); ok {
		return b, nil
	}
	unscaled, err := ratToUnscaled(r, scale)
	if err != nil {
		return nil, &SemanticError{GoType: goType, AvroType: avroType, Err: err}
	}
	if err := checkDecimalPrecision(unscaled, precision); err != nil {
		return nil, &SemanticError{GoType: goType, AvroType: avroType, Err: err}
	}
	b := appendBigIntBytes(buf, unscaled)
	// We charge the emitted payload against the bound the *decoder* applies to
	// these same bytes. Declared precision already keeps a parse-valid decimal
	// well inside it, so this arm cannot fire today. It is here because the
	// bound belongs to the format, not to whichever gate happens to imply it,
	// and a later precision change must not silently reopen an unreadable emit.
	if err := checkDecimalUnscaledLen(b[len(buf):]); err != nil {
		return nil, &SemanticError{GoType: goType, AvroType: avroType, Err: err}
	}
	return b, nil
}

// appendDecimalFixed pads or sign-extends b to exactly size bytes and appends
// that to dst. It returns a SemanticError when b is longer than size, a decimal
// value too wide for the fixed schema. serFixedDecimal.serRat (binary) and the
// JSON fixed+decimal arm share it, so both agree on the high-bit-pad rule and
// the oversize-reject shape.
func appendDecimalFixed(dst, b []byte, size int, goType reflect.Type) ([]byte, error) {
	if len(b) > size {
		return nil, &SemanticError{GoType: goType, AvroType: "fixed",
			Err: fmt.Errorf("decimal value requires %d bytes, exceeds fixed size %d", len(b), size)}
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

// rejectNonNumericStructuredString turns away a string carrier reaching a
// decimal or big-decimal opaque fall-through. decimalRatFor consumes numeric
// strings first, so anything arriving here is non-numeric, while the string
// decode target reads the wire as numeric text whenever it can, so encoding
// it opaquely would break the round trip. []byte remains the opaque escape
// hatch. Neither Java nor fastavro takes a native string here, so there is
// no interop cost.
func rejectNonNumericStructuredString(v reflect.Value, avroType, logical string) error {
	if v.Kind() == reflect.String {
		return &SemanticError{GoType: v.Type(), AvroType: avroType, Err: fmt.Errorf("invalid %s string %q", logical, truncForError(v.String()))}
	}
	return nil
}

// chargeOpaqueDecimalBytes charges the opaque []byte escape hatch against
// the bound the decoder applies to those same bytes. logical decides which
// bytes: for "decimal" the payload is the unscaled value, for "big-decimal"
// it is a framing whose length-prefixed inner value is charged. A framing we
// cannot read is left alone, so the decoder fails on the framing itself.
func chargeOpaqueDecimalBytes(v reflect.Value, avroType, logical string) error {
	// The base serializer names its own error for a value that is not a byte
	// carrier. We do not check a wireBytes; see its doc.
	if k := v.Kind(); k != reflect.Slice && k != reflect.Array || v.Type() == wireBytesType {
		return nil
	}
	if v.Type().Elem().Kind() != reflect.Uint8 {
		return nil
	}
	var payload []byte
	if v.Kind() == reflect.Slice || v.CanAddr() {
		payload = v.Bytes()
	} else {
		// A payload within the bound passes unless a big-decimal's length
		// prefix, a varlong of at most 10 bytes, says otherwise, so we copy
		// only that much of it.
		n := v.Len()
		if n <= maxDecimalUnscaledBytes {
			n = min(n, 10)
		}
		payload = make([]byte, n)
		for i := range payload {
			payload[i] = byte(v.Index(i).Uint())
		}
	}
	n, ok := decimalChargeLen(payload, logical)
	if !ok {
		return nil
	}
	if err := checkDecimalUnscaledSize(n); err != nil {
		return &SemanticError{GoType: v.Type(), AvroType: avroType, Err: err}
	}
	return nil
}

// decimalChargeLen answers how many bytes checkDecimalUnscaledLen counts in
// payload when the decoder hands it over. On "decimal" that is the payload;
// on "big-decimal" it is the length-prefixed inner value. ok is false when
// the length is unreadable.
func decimalChargeLen(payload []byte, logical string) (int, bool) {
	if logical != "big-decimal" {
		return decimalSignificantLen(payload), true
	}
	uLen, rest, err := readVarlong(payload)
	if err != nil || uLen < 0 {
		return 0, false
	}
	if uLen > int64(len(rest)) {
		// We clamp so the int conversion cannot overflow on a 32-bit build.
		// Anything at or past the bound rejects identically.
		return int(min(uLen, int64(maxDecimalUnscaledBytes)+1)), true
	}
	return decimalSignificantLen(rest[:uLen]), true
}

// chargeDecimalLeaf is the producer-compliance charge for a decimal payload
// the default walk emits, asked at the bytes/fixed leaf because that is the
// only place the carrier's kind and logical are known. It asks the same
// authority the serializers ask.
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

// decimalStackWords is how many words appendDecimalWords computes in: 512
// bits on a 64-bit build.
const decimalStackWords = 8

// appendDecimalWords is decimalUnscaledBytes for a value small enough to
// compute in a stack array, which a big.Int cannot do: its words are always on
// the heap. We take a value when numerator * 10^scale fits decimalStackWords
// words and the denominator fits one. We report false for every other value,
// and for every value that does not fit the scale or the precision, so the
// big.Int path words each error.
func appendDecimalWords(buf []byte, r *big.Rat, scale, precision int) ([]byte, bool) {
	pow, ok := cachedPow10(scale)
	if !ok {
		return nil, false
	}
	limit, ok := cachedPow10(precision)
	if !ok {
		return nil, false
	}
	num, denom := r.Num(), r.Denom()
	x, y, d := num.Bits(), pow.Bits(), denom.Bits()
	if len(x)+len(y) > decimalStackWords || len(d) != 1 || denom.Sign() < 0 {
		return nil, false
	}

	// z = x * y, schoolbook. The sum under each Add fits two words: the
	// largest product is (2^W-1)^2, which leaves room for two more words.
	var stack [decimalStackWords]big.Word
	z := stack[:len(x)+len(y)]
	for i, xi := range x {
		var carry uint
		for j, yj := range y {
			hi, lo := bits.Mul(uint(xi), uint(yj))
			lo, c := bits.Add(lo, uint(z[i+j]), 0)
			hi += c
			lo, c = bits.Add(lo, carry, 0)
			hi += c
			z[i+j], carry = big.Word(lo), hi
		}
		z[i+len(y)] = big.Word(carry)
	}
	// z /= d, from the top word down. rem stays below d, which Div requires.
	if d[0] != 1 {
		var rem uint
		for i := len(z) - 1; i >= 0; i-- {
			var q uint
			q, rem = bits.Div(rem, uint(z[i]), uint(d[0]))
			z[i] = big.Word(q)
		}
		if rem != 0 {
			return nil, false
		}
	}
	for len(z) > 0 && z[len(z)-1] == 0 {
		z = z[:len(z)-1]
	}
	// The value fits the precision when its magnitude is below 10^precision.
	// Neither slice has a leading zero word, so a longer slice is larger.
	if l := limit.Bits(); len(z) > len(l) {
		return nil, false
	} else if len(z) == len(l) {
		i := len(z) - 1
		for i > 0 && z[i] == l[i] {
			i--
		}
		if z[i] >= l[i] {
			return nil, false
		}
	}
	// At most decimalStackWords words, far inside the decoder's bound on an
	// unscaled value, which decimalUnscaledBytes charges on the other path.
	return appendTwosComplement(buf, z, num.Sign() < 0), true
}

type serBytesDecimal struct {
	precision int
	scale     int
}

func (s *serBytesDecimal) serRat(dst []byte, r *big.Rat, goType reflect.Type) ([]byte, error) {
	var scratch [decimalStackBytes]byte
	b, err := decimalUnscaledBytes(scratch[:0], r, s.scale, s.precision, "bytes", goType)
	if err != nil {
		return nil, err
	}
	dst = appendVarlong(dst, int64(len(b)))
	return append(dst, b...), nil
}

func (s *serBytesDecimal) ser(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	v, r, ok, err := coerceDecimalRat(v, "bytes")
	if err != nil {
		return nil, err
	}
	if ok {
		return s.serRat(dst, r, v.Type())
	}
	if err := rejectNonNumericStructuredString(v, "bytes", "decimal"); err != nil {
		return nil, err
	}
	if err := chargeOpaqueDecimalBytes(v, "bytes", "decimal"); err != nil {
		return nil, err
	}
	return serBytes(dst, v, depth)
}

type serFixedDecimal struct {
	size      int
	precision int
	scale     int
}

func (s *serFixedDecimal) serRat(dst []byte, r *big.Rat, goType reflect.Type) ([]byte, error) {
	var scratch [decimalStackBytes]byte
	b, err := decimalUnscaledBytes(scratch[:0], r, s.scale, s.precision, "fixed", goType)
	if err != nil {
		return nil, err
	}
	return appendDecimalFixed(dst, b, s.size, goType)
}

func (s *serFixedDecimal) ser(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	v, r, ok, err := coerceDecimalRat(v, "fixed")
	if err != nil {
		return nil, err
	}
	if ok {
		return s.serRat(dst, r, v.Type())
	}
	if err := rejectNonNumericStructuredString(v, "fixed", "decimal"); err != nil {
		return nil, err
	}
	if err := chargeOpaqueDecimalBytes(v, "fixed", "decimal"); err != nil {
		return nil, err
	}
	return (&serSize{s.size}).ser(dst, v, depth)
}

type serBigDecimal struct{}

func (s *serBigDecimal) ser(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	v, r, ok, err := coerceDecimalRat(v, "bytes")
	if err != nil {
		return nil, err
	}
	if ok {
		return s.serRat(dst, r, v.Type())
	}
	// A non-numeric string carrier is not a valid big-decimal, so we reject
	// it rather than fall through to the opaque path, as serBytesDecimal
	// does.
	if err := rejectNonNumericStructuredString(v, "bytes", "big-decimal"); err != nil {
		return nil, err
	}
	if err := chargeOpaqueDecimalBytes(v, "bytes", "big-decimal"); err != nil {
		return nil, err
	}
	// We fall back to plain bytes for a []byte carrier, which keeps the
	// opaque pass-through for when you build the wire payload yourself. A
	// []byte decode target reads raw bytes unconditionally, so it is symmetric.
	return serBytes(dst, v, depth)
}

func (s *serBigDecimal) serRat(dst []byte, r *big.Rat, srcType reflect.Type) ([]byte, error) {
	inner, err := buildBigDecimalPayload(r)
	if err != nil {
		return nil, &SemanticError{GoType: srcType, AvroType: "bytes", Err: err}
	}
	// Outer bytes framing: zigzag-len(inner) || inner.
	dst = appendVarlong(dst, int64(len(inner)))
	return append(dst, inner...), nil
}

// buildBigDecimalPayload returns the big-decimal inner payload bytes
// (length-prefixed unscaled || zigzag scale). It errors on a rational with no
// finite decimal expansion.
func buildBigDecimalPayload(r *big.Rat) ([]byte, error) {
	scale, ok := finiteScale(r)
	if !ok {
		return nil, fmt.Errorf("big.Rat %s has no finite decimal expansion within %d places; big-decimal cannot encode this value", truncRatForError(r), decimalScaleLimit)
	}
	num := new(big.Int).Mul(r.Num(), pow10(scale))
	unscaled, _ := new(big.Int).QuoRem(num, r.Denom(), new(big.Int))
	// The remainder is provably 0: finiteScale chose s to make 10^s / Denom
	// an integer.
	uBytes := appendBigIntBytes(nil, unscaled)
	// big-decimal carries no precision attribute, so nothing upstream bounds
	// the magnitude. This is the one numeric-carrier arm where an ordinary
	// *big.Rat reaches the wire unbounded, so we charge the inner unscaled
	// bytes, the exact slice parseBigDecimalPayload hands the same function.
	if err := checkDecimalUnscaledLen(uBytes); err != nil {
		return nil, err
	}
	// Inner payload: zigzag-len(uBytes) || uBytes || zigzag(scale).
	inner := appendVarlong(nil, int64(len(uBytes)))
	inner = append(inner, uBytes...)
	inner = appendVarlong(inner, int64(scale))
	return inner, nil
}

// log2of5 is log2(5). We use it to estimate a denominator's factor-of-5 count
// from its bit length, with no O(scale) division loop.
const log2of5 = 2.321928094887362

// finiteScale returns the smallest s >= 0 such that r * 10^s is an integer,
// or (0, false) if r has no finite decimal expansion or would need a scale
// past decimalScaleLimit. For a reduced denominator d = 2^a * 5^b it
// returns max(a, b). Dividing the odd part by 5 one factor at a time is
// quadratic in the scale, so we estimate b from the bit length and verify
// with one 5^b == d comparison plus a one-step climb; 5^b strictly
// increases, so a miss means d has a prime factor other than 5.
func finiteScale(r *big.Rat) (int, bool) {
	d := new(big.Int).Set(r.Denom())
	a := int(d.TrailingZeroBits())
	if a > decimalScaleLimit {
		return 0, false
	}
	if a > 0 {
		d.Rsh(d, uint(a))
	}
	b := 0
	one := big.NewInt(1)
	if d.Cmp(one) != 0 {
		// We reject a denominator too large to be a permitted power of 5
		// before materializing 5^b, comparing in float64 *before* the int()
		// conversion so a multi-gigabit denominator cannot overflow int on a
		// 32-bit build. 5^b == d implies b < BitLen(d)/log2 5, and the +1
		// margin leaves the exact b == cap case for the final check below.
		bEstF := float64(d.BitLen()-1) / log2of5
		if bEstF > float64(decimalScaleLimit)+1 {
			return 0, false
		}
		five := big.NewInt(5)
		b = int(bEstF)
		pow := new(big.Int).Exp(five, big.NewInt(int64(b)), nil)
		for pow.Cmp(d) < 0 { // estimate low: climb (≤ ~2 steps)
			pow.Mul(pow, five)
			b++
		}
		for pow.Cmp(d) > 0 && b > 0 { // estimate high: descend
			pow.Quo(pow, five)
			b--
		}
		if pow.Cmp(d) != 0 {
			return 0, false // not a pure power of 5, so non-terminating
		}
	}
	if b > decimalScaleLimit {
		return 0, false
	}
	if a > b {
		return a, true
	}
	return b, true
}

// pow10Cache is 10^n at index n, each computed on first use. The length
// covers the precisions and scales schemas declare in practice and bounds the
// cache's size: all 1025 entries together are under 300 KiB.
// decimalScaleLimit is far higher, and caching up to decimalScaleLimit would
// let a hostile set of schemas pin close to a gigabyte.
var pow10Cache [1025]atomic.Pointer[big.Int]

// cachedPow10 returns 10^n from pow10Cache, or false when n is past the
// cache's length. You must not modify the result: every caller shares the
// result.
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

// pow10 returns 10^n as a *big.Int. n must be non-negative. You must not
// modify the result, which is shared when cachedPow10 has it. Every decimal
// encode and decode site that materializes a power of ten goes through here, so
// a future DoS tightening tied to decimalScaleLimit lives in one place.
func pow10(n int) *big.Int {
	if p, ok := cachedPow10(n); ok {
		return p
	}
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil)
}

// scaledRat returns unscaled * 10^(-scale) as a fresh *big.Rat. A positive
// scale divides, the standard Avro decimal reading: schema scale=2 of
// unscaled=33 is 0.33. A negative scale multiplies, the Avro big-decimal form
// where the wire holds a left-shifted integer: scale=-3 of unscaled=42 is 42000.
func scaledRat(unscaled *big.Int, scale int) *big.Rat {
	if scale < 0 {
		num := new(big.Int).Mul(unscaled, pow10(-scale))
		return new(big.Rat).SetFrac(num, big.NewInt(1))
	}
	return new(big.Rat).SetFrac(unscaled, pow10(scale))
}

// ratToUnscaled returns the unscaled big.Int when the value is exactly
// representable at the requested scale, and an error when the conversion
// would need rounding, as Java's RoundingMode.UNNECESSARY and fastavro's
// prepare_bytes_decimal do.
func ratToUnscaled(r *big.Rat, scale int) (*big.Int, error) {
	num := new(big.Int).Mul(r.Num(), pow10(scale))
	// Dividing by 1 changes nothing. We read the denominator rather than ask
	// IsInt, which ignores a sign you set through Denom.
	denom := r.Denom()
	if denom.IsInt64() && denom.Int64() == 1 {
		return num, nil
	}
	// A Rat you wrote through Num or Denom need not be in lowest terms, so
	// we divide the product rather than test whether the denominator divides
	// 10^scale.
	unscaled, rem := new(big.Int).QuoRem(num, denom, new(big.Int))
	if rem.Sign() != 0 {
		return nil, fmt.Errorf("decimal value %s cannot be represented at scale %d without rounding", truncRatForError(r), scale)
	}
	return unscaled, nil
}

// checkDecimalPrecision rejects an unscaled value with more decimal digits than
// precision. The Avro 1.12 spec calls precision "the (maximum) precision of
// decimals stored in this type", and Java's Conversions.DecimalConversion,
// fastavro, and hamba/avro all enforce it on encode.
func checkDecimalPrecision(unscaled *big.Int, precision int) error {
	// A value fits precision digits when its magnitude is below 10^precision.
	// Counting digits formats the whole value, so we do that only for a
	// precision past the cache and to word the error.
	if limit, ok := cachedPow10(precision); ok && unscaled.CmpAbs(limit) < 0 {
		return nil
	}
	digits := decimalDigitCount(unscaled)
	if digits > precision {
		return fmt.Errorf("decimal value has %d digits, exceeds schema precision %d", digits, precision)
	}
	return nil
}

// decimalDigitCount returns the number of decimal digits in |i|.
func decimalDigitCount(i *big.Int) int {
	if i.Sign() == 0 {
		return 1
	}
	abs := new(big.Int).Abs(i)
	return len(abs.String())
}

// appendBigIntBytes appends i to dst as big-endian two's complement in the
// fewest bytes that still carry the right sign.
func appendBigIntBytes(dst []byte, i *big.Int) []byte {
	return appendTwosComplement(dst, i.Bits(), i.Sign() < 0)
}

// appendTwosComplement is appendBigIntBytes for a magnitude given as words,
// least significant first with no leading zero word, as big.Int.Bits returns
// it.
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

// twosComplementLen returns how many bytes appendTwosComplement writes for
// the same arguments.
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

// serFixedUUIDReflect serializes a fixed(16) UUID. We take a [16]byte (raw), a
// string (hex-dash UUID we parse to bytes), or a []byte of length 16.
func serFixedUUIDReflect(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	v, err := indirect(v)
	if err != nil {
		return nil, nilAs(err, "fixed")
	}
	// We trust a [16]byte: those raw 16 bytes *are* the UUID wire form, so we
	// write them directly rather than round-trip through
	// MarshalText-then-parseUUID, which is redundant for a canonical type and
	// could spuriously fail parseUUID on an otherwise-valid [16]byte. This is
	// the uuidBytes-first rule the JSON encoder mirrors.
	if u, ok := uuidBytes(v); ok {
		return append(dst, u[:]...), nil
	}
	// TextMarshaler and AppendText come before the reflect.String arm, for
	// parity with the string encoders: your struct or string-kind type with a
	// text method derives its UUID text that way. The text must be a parseable
	// UUID; parseUUID validates it and yields the 16 wire bytes.
	n := len(dst)
	if out, ok, err := appendTextValue(dst, v, "fixed"); err != nil {
		return nil, err
	} else if ok {
		u, err := parseUUIDBytes(out[n:])
		if err != nil {
			return nil, err
		}
		return append(out[:n], u[:]...), nil
	}
	if v.Kind() == reflect.String {
		// We take a plain string with UUID-shaped content and parse it to the
		// 16 wire bytes. We reject json.Number up front: it is a numeric
		// carrier, valid only for the numeric Avro types, symmetric with the
		// decoder, which rejects a json.Number fixed target. It would fail
		// parseUUID anyway, but the explicit reject gives a clear error.
		if err := rejectJSONNumberRawTarget(v, "fixed"); err != nil {
			return nil, err
		}
		u, err := parseUUID(v.String())
		if err != nil {
			return nil, err
		}
		return append(dst, u[:]...), nil
	}
	return (&serSize{16}).ser(dst, v, depth)
}

// isUUIDType reports whether t is an array of 16 uint8s: [16]byte, or any type
// whose underlying type is [16]byte.
func isUUIDType(t reflect.Type) bool {
	return t.Kind() == reflect.Array && t.Len() == 16 && t.Elem().Kind() == reflect.Uint8
}

// uuidBytes copies v's [16]byte payload into a stack array when v is a
// UUID-typed array, returning (u, true), and (zero, false) otherwise. The four
// encode sites that must materialize a [16]byte from a reflect.Value share it:
// serFixedUUIDReflect, serUUID, and the JSON string+uuid and fixed+uuid arms.
func uuidBytes(v reflect.Value) ([16]byte, bool) {
	if !isUUIDType(v.Type()) {
		return [16]byte{}, false
	}
	var u [16]byte
	// An exact-uint8 element gets reflect.Copy's memmove, zero-alloc. A named
	// byte element ([16]B, type B byte) is Kind Uint8 but not exactly uint8, so
	// reflect.Copy panics; we read it out element-wise instead. Same shape as
	// byteArrayToSlice and copyBytesToArray, inline here to stay zero-alloc.
	if v.Type().Elem() == byteType {
		reflect.Copy(reflect.ValueOf(&u).Elem(), v)
	} else {
		for i := range u {
			u[i] = byte(v.Index(i).Uint())
		}
	}
	return u, true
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
