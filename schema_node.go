package avro

import (
	"bytes"
	"cmp"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
	"unsafe"
)

// SchemaNode is a read-write representation of an Avro schema. You get one
// from a parsed schema via [Schema.Root], or you build one directly and
// convert it with [SchemaNode.Schema].
//
// The Type field determines which other fields are relevant:
//
//   - Primitives (null, boolean, int, long, float, double, string, bytes):
//     LogicalType, Precision, Scale, Props optional; other fields ignored.
//   - record/error: Name, Fields required; Namespace, Doc, Props optional.
//   - enum: Name, Symbols required; Namespace, Doc, Props optional.
//   - array: Items required.
//   - map: Values required.
//   - fixed: Name, Size required; LogicalType, Precision, Scale, Namespace,
//     Props optional.
//   - union: Branches lists the member schemas. An empty union has an
//     empty, non-nil Branches. When the tree defines a type named "union", a
//     node with Type "union" and nil Branches is a reference to that type.
//
// To reference a named type (record, enum, fixed) defined elsewhere in the
// schema, set Type to its full name (e.g. com.example.Address) and nothing
// else. In a [Schema.Root] tree, references also resolve outward. Converting
// *any* node with [SchemaNode.Schema] resolves names against the schema the
// tree came from, so a field type, union branch, or deeper node converts even
// when the definition lives outside the extracted node. A hand-built tree has
// no enclosing schema, so there you must define every referenced name within
// the tree you convert, or Schema returns an error.
type SchemaNode struct {
	Type string // Avro type or named type reference

	// LogicalType is the node's logical type as written, such as date,
	// timestamp-millis, etc. We encode and decode the node with it only when
	// OkLogicalType reports true; otherwise we use the plain type.
	LogicalType string

	Name string // name for record, enum, fixed; on any other kind, an inert attribute as written

	// Namespace is the named type's resolved namespace. [Schema.Root]
	// fills it for every named type whose Name has no dot, and a child that
	// inherits its enclosing namespace shows that namespace here. A dotted
	// Name has its own namespace, and Namespace is then what the schema text
	// has beside it. "" means the null namespace, never "inherit", unless the
	// node's own Props hold a string "namespace", which is then the namespace.
	// A child's "" is the null namespace whether its parent's namespace comes
	// from this field or from Props. [SchemaNode.Schema] emits a
	// "namespace":"" escape when a null-namespace type is inside a namespaced
	// scope, so a round trip keeps the distinction. A dotted Name takes
	// precedence over this field.
	Namespace string

	Aliases []string // alternate names for named types (record, enum, fixed)
	Doc     string   // documentation string

	Fields   []SchemaField // record fields
	Items    *SchemaNode   // array element schema
	Values   *SchemaNode   // map value schema
	Branches []SchemaNode  // union member schemas
	Symbols  []string      // enum symbols
	Size     int           // fixed byte size

	EnumDefault    string // default symbol for enum schema evolution
	HasEnumDefault bool   // true if an enum default is defined

	// Precision and Scale are the decimal logical type's parameters, set only
	// for a decimal on bytes or fixed.
	Precision int // decimal precision
	Scale     int // decimal scale

	// Props holds, as written, logicalType, precision, and scale, which we
	// also parse into the fields above, and every other attribute that no
	// field above holds, such as a custom "com.example.tag". We drop a doc
	// that is not a string. A reserved structural key on a kind that does
	// not use it ("items" on an "int") also appears here when its body does
	// not parse as a schema (a stray "items":3), and the matching structural
	// field stays zero. A schema-shaped stray body instead appears as written
	// on Items, Values, or Fields. [SchemaNode.Schema] ignores a key here
	// that it writes from a field above, such as "type", or "size" on a
	// fixed, so the field decides. It also ignores "namespace" on a named
	// type whose Namespace is set, even where it omits that namespace as
	// inherited.
	//
	// Values use the natural Go types from JSON: string, bool, nil, []any,
	// map[string]any, int64 for whole numbers, float64 for fractional. A
	// number stays json.Number when neither fits: an integer literal too large
	// for int64, or a fractional literal over 1024 bytes, whose digits are
	// kept verbatim rather than rounded. Whole-valued exponents collapse to
	// int64 (1e3 reads as int64(1000)); exponents overflowing float64 give
	// +/-Inf. math.NaN() re-reads as the string "NaN" after Schema()/Root(),
	// because JSON has no NaN literal; +/-Inf round-trips as float64(+/-Inf).
	//
	// When you build a node by hand, a map key with a MarshalText method
	// renders as that text whatever the key's kind, a float-kind key is an
	// error, and invalid UTF-8 in a string or key becomes U+FFFD. No part
	// of this handling depends on the Go version: encoding/json changed
	// all three behaviors between Go 1.26 and Go 1.27, so we name keys and
	// replace bytes ourselves before encoding/json runs. A struct, and a
	// value with a marshal method, is what encoding/json writes for it.
	Props map[string]any

	// refTarget is the definition that a name-reference node names, inside the
	// same tree. Only [Schema.Root] sets it. Schema emits it where the
	// converted tree does not define the name, so a node extracted at any depth
	// converts.
	refTarget *SchemaNode

	// present records which attributes were written, since a doc written as ""
	// reads like one nobody wrote. Apache Avro keeps an empty doc and drops an
	// empty aliases. A structural key on a kind that does not use it stays as
	// written.
	present presenceSet

	// refNS is the namespace scope that refTarget was resolved in, which an
	// extracted node loses. We set and read it only with refTarget
	// (namespaces.agrees).
	refNS string
}

// SchemaField represents a field in an Avro record schema.
type SchemaField struct {
	Name string     // field name
	Type SchemaNode // field schema

	// Default is the field's default value, present when HasDefault is
	// true. The Go type matches the schema:
	//
	//   - int schemas give int32, long schemas give int64. We reject
	//     out-of-range defaults at parse.
	//   - float schemas give float32, double float64. Overflows narrow to
	//     +/-Inf; NaN, +/-Inf, and -0.0 round-trip. An integer-syntax "-0"
	//     reads as -0.0, the value the wire encoder writes for it.
	//   - string and enum schemas give string.
	//   - bytes and fixed give []byte, already decoded from the JSON spec's
	//     codepoint-per-byte form.
	//   - record, array, and map give map[string]any or []any, each leaf
	//     following these same rules.
	//
	// Union defaults pick the first branch that accepts the value, and the
	// Go type tells you which branch: ["float","int"] with default 42
	// gives float32(42).
	//
	// Unlike Props, a numeric Default is never json.Number: we reject defaults
	// that do not fit the declared type.
	Default any

	HasDefault bool     // true if a default value is defined in the schema
	Aliases    []string // field aliases for schema evolution
	Order      string   // sort order: "ascending" (default), "descending", or "ignore"
	Doc        string   // documentation string

	// docSet is whether the field's doc was written, since we keep one written
	// as "".
	docSet bool

	// Props holds custom (non-reserved) field properties; numbers decode as
	// in [SchemaNode.Props].
	Props map[string]any
}

// Schema parses the SchemaNode into a [*Schema] you can encode and decode
// with. We return an error if the node is invalid.
//
// We write a logical type from LogicalType, Precision, and Scale when they
// are set, and otherwise from Props. [Schema.Root] fills both, so to change
// or remove a logical type in a tree from Root, change or delete its keys in
// Props too. For a logicalType written on a field, those keys are in the
// field's Props.
//
// Named types appearing multiple times are deduplicated by fullname: the first
// occurrence emits the definition, later ones emit the fullname as a
// reference. Two occurrences that differ are an error. One occurrence may
// define a nested type that another names, whichever comes first. A
// logicalType on a record field is part of the definition in that field, so
// two occurrences that end up with different logical types differ. Two types
// sharing a short name across namespaces are distinct, and both emit
// definitions.
//
// Where a parse would bind the short name of a null-namespace type N to a type
// in the namespace around the reference, we write the reference as ".N".
// [Parse] and Java 1.11 read a leading dot, and Java 1.12 and fastavro do not.
//
// A node extracted from a [Schema.Root] tree may reference definitions living
// elsewhere in the enclosing schema: an earlier field, a prior [SchemaCache]
// parse, or the enclosing type itself for a recursive schema. We resolve such
// a reference automatically. We emit the definition at the reference's first
// occurrence, so the result needs neither the enclosing schema nor any cache.
// A name the tree defines itself wins over the enclosing schema's definition.
// References from two Root calls to definitions of one fullname outside the
// tree are two occurrences, which we compare as above. Custom properties on a
// wrapped reference move onto the emitted definition, while reserved
// usage-site attributes (doc, namespace) are dropped. Hand-built nodes have no
// enclosing schema, so there a reference the tree does not define is an error.
//
// opts pass through to the internal [Parse]. If you parsed the original schema
// with [SchemaOpt]s that change what Parse accepts or builds ([WithLaxNames],
// [CustomType] registrations), pass the same opts here. Otherwise the rebuilt
// schema fails to parse or silently lacks your custom types.
func (n *SchemaNode) Schema(opts ...SchemaOpt) (*Schema, error) {
	d, budget := new(deduper), newWalkBudget()
	tree := n.toJSONDedup(d, &budget)
	if d.err != nil {
		return nil, d.err
	}
	return parseTree(tree, "schema node", opts...)
}

// parseTree returns the schema of tree, which toJSONDedup returned. what names
// the tree in an error.
func parseTree(tree any, what string, opts ...SchemaOpt) (*Schema, error) {
	b, err := marshalSchemaTree(tree)
	if err != nil {
		return nil, fmt.Errorf("avro: marshaling %s: %w", what, err)
	}
	s, err := Parse(string(b), opts...)
	if err == nil && writesNaN(b) {
		err = checkNaNs(tree, s.node)
	}
	if err != nil {
		return nil, err
	}
	return s, nil
}

// ExpandReferences returns a copy of n's tree with every name reference
// replaced by the definition it names, so each occurrence of a repeated named
// type carries the full body rather than only the first. n is not modified.
// This is not a deep copy; Props values and field defaults are shared with n.
//
// Note that the occurrences of one named type share their Fields, Symbols,
// Aliases, and Props, and everything below them. If you change a field of one
// occurrence, or set a key in its Props, you change every occurrence. To change
// one alone, first give that occurrence its own copy of what you change.
//
// A reference resolves the way [SchemaNode.Schema] resolves it, so a subtree
// extracted from a [Schema.Root] tree expands even when the definition lives
// outside it.
//
// Some references stay as they are. A name that closes a cycle never expands,
// since expanding a recursive definition does not terminate. A reference that
// carries attributes of its own ({"type":"Inner","doc":"x"}) stays, because a
// definition cannot hold a second doc.
//
// Nothing expands if one of these is true of n's tree together with the
// definitions outside the tree that it references:
//
//   - the expanded tree would hold more than 262,144 nodes, counting each
//     occurrence of a body, or nest deeper than 4,003 levels
//   - a node holds itself
//   - one short name is defined in the null namespace and in another namespace
//   - references from two Root calls bring in two definitions of one fullname
//   - the namespaces in Props that are not strings take more than 1,048,576
//     values or 64 MiB of JSON together
//
// We then return an unexpanded copy rather than a partial expansion. A cycle
// stays a cycle in that copy, and the copy shares no node with n.
//
// A logicalType written on a field beside a reference does nothing, so where
// we expand that reference, we delete the field's logicalType, precision, and
// scale from its Props rather than let them apply to the definition. A
// logicalType on a field beside a named type's definition applies to that
// type everywhere, so each copy of the definition that replaces a reference
// has the LogicalType, Precision, and Scale that the field gives it.
//
// [SchemaNode.Schema] collapses repeats back to references on emit, so
// n.ExpandReferences().Schema() and n.Schema() have the same canonical form
// and decode the same way; the expanded one lacks the deleted field keys.
// SchemaNode.Schema spells a collapsed repeat by fullname, so a reference you
// wrote as an in-scope short name comes back qualified.
func (n *SchemaNode) ExpandReferences() *SchemaNode {
	if n == nil {
		return nil
	}
	return newExpander(n, newWalkBudget()).clone(n)
}

// newExpander runs the passes that decide what clone writes for n, and skips
// them where nothing can expand. Namespaces from Props marshal within b.
func newExpander(n *SchemaNode, b walkBudget) *expander {
	x := &expander{seen: map[*SchemaNode]bool{}, ns: &namespaces{b: &b}}
	_, names, twice := collectTreeNames(n, x.ns, x.seen)
	x.table = names
	if twice || names.shadowed() || !mayReference(x.seen) {
		return x
	}
	x.cyclic, x.onPath, x.done, x.sizes = map[*SchemaNode]bool{}, map[*SchemaNode]bool{}, map[*SchemaNode]bool{}, map[*SchemaNode]int{}
	x.markCycles(n)
	// Where b ran out, a namespace we could not marshal reads as "", and a
	// name in it binds where it should not, so nothing expands.
	x.expand = !x.cut && x.sizeOf(n, "", 0) <= maxExpandedNodes && !x.cut && !x.ns.spent
	return x
}

// mayReference reports whether resolve could bind a node of nodes in some
// scope: a node that carries only its Type, which names no primitive, and
// names a kind only in the shape of a reference to a type of that name.
func mayReference(nodes map[*SchemaNode]bool) bool {
	for m := range nodes {
		if maybeNameRef(m) && nodeCarriesOnlyType(m) {
			return true
		}
	}
	return false
}

// maxExpandedNodes bounds the nodes of a fully expanded tree. It is well below
// [maxSchemaJSONNodes], since a SchemaNode is a few hundred bytes where a JSON
// node is one map entry. Real schemas expand to hundreds of nodes.
const maxExpandedNodes = 1 << 18

// expander carries one ExpandReferences run. markCycles, sizeOf, and clone each
// walk the whole tree and need the answer of the one before: the cycles decide
// which references we follow, that decides the expanded size, and the size
// decides whether anything expands. Each remembers what it finished per scope,
// so a node on many paths costs one walk.
//
// We know a name by its definition in table, which resolve returns for every
// reference to the name.
type expander struct {
	table  *nameTable[*SchemaNode] // the first definition of each name
	cyclic map[*SchemaNode]bool    // names that reach themselves; never expanded
	onPath map[*SchemaNode]bool    // markCycles, sizeOf: names open on the path
	done   map[*SchemaNode]bool    // markCycles: names already walked
	sizes  map[*SchemaNode]int     // a name's expanded node count, saturating
	expand bool                    // whether clone expands; newExpander decides

	seen map[*SchemaNode]bool // every node the first pass walked
	ns   *namespaces          // the namespaces the passes marshal from Props

	// items lists the references in the tree in the order a walk meets them,
	// and frames the part of items in the subtree of each node per scope, which
	// frameOf finds. Both are markCycles', as is walks, its stack.
	items   []cycleItem
	frames  []cycleFrame
	frameOf map[expandKey]int32
	walks   []cycleWalk

	// path holds the nodes on sizeOf's current path, each with the count of
	// onPath when the walk entered it.
	path map[*SchemaNode]int

	// nodeSizes holds sizeOf's count and height for each node it finished.
	// cut records that the tree is over the ceiling, or that the copy would
	// nest past the depth bound or hold a cycle that no name cuts. The passes
	// then leave part of the tree out, and nothing expands.
	nodeSizes map[expandKey]expandSize
	cut       bool

	calls int // list and sizeOfFollow calls and markCycles steps, for tests

	// nodes and the two slice maps hold what clone has copied, work the slots
	// it has yet to place, copies the struct copies it makes last, and lifts
	// what liftFields records.
	nodes    map[expandKey]*SchemaNode
	fields   map[cloneSliceKey[SchemaField]][]SchemaField
	branches map[cloneSliceKey[SchemaNode]][]SchemaNode
	work     []cloneTask
	copies   []cloneCopy
	lifts    map[*SchemaNode]nodeLogical // by the definition
}

// expandKey is a node as one pass of an expander meets it: the scope its names
// resolve in, as the space that table has for it, and whether clone follows
// its references.
type expandKey struct {
	n      *SchemaNode
	ns     *nameSpace[*SchemaNode]
	follow bool
}

func (x *expander) key(n *SchemaNode, ns string, follow bool) expandKey {
	return expandKey{n, x.table.space(ns), follow}
}

// resolve returns the definition n names, or nil when n is not a bare reference
// to anything. A [Schema.Root] stamp wins (namespaces.stampedRef), and the
// tree's own definition of the target's fullname replaces the target. Otherwise
// the name binds in the table. [SchemaNode.Schema] binds in the same order, so
// the two cannot bind one reference to different definitions.
func (x *expander) resolve(n *SchemaNode, ns string) *SchemaNode {
	if !nodeCarriesOnlyType(n) {
		return nil
	}
	var t *SchemaNode
	if x.ns.stampedRef(n) {
		t = n.refTarget
		if def := x.table.get(x.ns.nameOf(t)); def != nil {
			t = def
		}
	} else if t = lookupNameRef(n, x.table, ns); t == nil {
		return nil
	}
	if x.ns.nameOf(t) == (nameKey{}) {
		return nil
	}
	return t
}

// markCycles fills x.cyclic with a name from every reference cycle, so that the
// expanded tree is finite without those names. We drop a reference from items
// once its name is marked or its walk has ended, so we meet each about twice.
// We set cut where a node holds itself, or where the tree is over the ceiling
// or the depth bound before anything expands.
func (x *expander) markCycles(n *SchemaNode) {
	x.frameOf = make(map[expandKey]int32, len(x.seen))
	x.frames = make([]cycleFrame, 0, len(x.seen))
	if x.list(n, "", 0) > maxExpandedNodes {
		x.cut = true
	}
	x.walks = append(x.walks, cycleWalk{end: int32(len(x.items)), from: -1})
	for len(x.walks) > 0 && !x.cut {
		x.calls++
		w := &x.walks[len(x.walks)-1]
		i := x.undropped(w.at)
		if i >= w.end {
			if w.from >= 0 {
				if def := x.items[w.from].def; def != nil {
					delete(x.onPath, def)
					x.done[def] = true
				}
				x.drop(w.from)
			}
			x.walks = x.walks[:len(x.walks)-1]
			continue
		}
		w.at = i + 1
		switch it := x.items[i]; {
		case it.def == nil:
			f := x.frames[it.frame]
			x.walks = append(x.walks, cycleWalk{at: f.lo, end: f.hi, from: i})
		case x.onPath[it.def]:
			x.cyclic[it.def] = true
			x.drop(i)
		case x.done[it.def]:
			x.drop(i)
		default:
			x.onPath[it.def] = true
			k := x.key(it.def, x.ns.scopeIn(it.def, ""), false)
			if _, ok := x.frameOf[k]; !ok { // a definition from outside the tree
				x.list(it.def, "", 0)
			}
			f := x.frames[x.frameOf[k]]
			x.walks = append(x.walks, cycleWalk{at: f.lo, end: f.hi, from: i})
		}
	}
}

// cycleItem is a reference, or a second place that holds a node with
// references in its subtree.
type cycleItem struct {
	def   *SchemaNode // the definition a reference names, or nil for a second place
	frame int32       // the node at a second place
	next  int32       // this item, or once it is dropped, a later one
}

// cycleFrame is the part of items, from lo up to hi, in the subtree of one
// node in one scope. nodes counts the subtree's nodes once per path, up to one
// past the ceiling. hi is -1 while we list the subtree.
type cycleFrame struct {
	lo, hi int32
	nodes  int
}

// cycleWalk is a walk of items from `at` up to `end`. `from` is the item that
// started it, or -1 for markCycles' walk of the whole tree.
type cycleWalk struct{ at, end, from int32 }

// list appends the references in the subtree of n to items, and returns the
// count of nodes in the subtree, as cycleFrame's nodes.
func (x *expander) list(n *SchemaNode, ns string, depth int) int {
	x.calls++
	if n == nil || x.cut {
		return 0
	}
	if depth > maxSchemaJSONDepth {
		x.cut = true
		return 0
	}
	at := int32(len(x.items))
	if t := x.resolve(n, ns); t != nil {
		x.items = append(x.items, cycleItem{def: t, next: at})
		return 1
	}
	// A named type's children resolve in its own scope wherever it is
	// written, so the scope of n's children tells its frames apart.
	child := x.ns.scopeIn(n, ns)
	k := x.key(n, child, false)
	i, ok := x.frameOf[k]
	if ok {
		f := x.frames[i]
		if f.hi < 0 {
			x.cut = true // n holds itself
		} else if f.lo < f.hi {
			x.items = append(x.items, cycleItem{frame: i, next: at})
		}
		return f.nodes
	}
	if len(x.frames) > maxExpandedNodes {
		x.cut = true // each frame is at least one node of the copy
		return 0
	}
	i = int32(len(x.frames))
	x.frameOf[k] = i
	x.frames = append(x.frames, cycleFrame{lo: at, hi: -1})
	nodes := 1
	for i, c := 1, n.child(0); c != nil; i, c = i+1, n.child(i) {
		nodes = min(nodes+x.list(c, child, depth+1), maxExpandedNodes+1)
	}
	x.frames[i].hi, x.frames[i].nodes = int32(len(x.items)), nodes
	return nodes
}

// undropped returns the first item at or after i that is not dropped, or a
// position past every item listed when the last one was dropped.
func (x *expander) undropped(i int32) int32 {
	for int(i) < len(x.items) && x.items[i].next != i {
		if j := x.items[i].next; int(j) < len(x.items) {
			x.items[i].next = x.items[j].next // halve the path
		}
		i = x.items[i].next
	}
	return i
}

// drop takes item i out of every later walk.
func (x *expander) drop(i int32) {
	if x.items[i].next == i {
		x.items[i].next = i + 1
	}
}

// enter puts n on the path of sizeOf. again reports that n was on it already,
// and opened is the count of onPath when the walk last entered n: if that is
// the count now, no name was opened since.
func (x *expander) enter(n *SchemaNode) (opened int, again bool) {
	opened, again = x.path[n]
	if again && opened == len(x.onPath) {
		return opened, again
	}
	if x.path == nil {
		x.path = map[*SchemaNode]int{}
	}
	x.path[n] = len(x.onPath)
	return opened, again
}

func (x *expander) leave(n *SchemaNode, opened int, again bool) {
	if again {
		x.path[n] = opened
	} else {
		delete(x.path, n)
	}
}

// sizeOf reports how many nodes n expands to, saturating at one past the
// ceiling, so a doubling chain cannot overflow the sum. A reference to a cyclic
// name counts as one node.
func (x *expander) sizeOf(n *SchemaNode, ns string, depth int) int {
	return x.sizeOfFollow(n, ns, depth, true).nodes
}

// expandSize is sizeOf's answer for a node: how many nodes the copy of the
// node holds, and how many levels sizeOf walks down to the deepest one, the
// node's own level included. A reference and its definition are two levels.
type expandSize struct{ nodes, height int }

// sizeOfFollow is sizeOf for a node that clone reaches with follow. It walks a
// node once per scope and counts it once per path. It sets cut where the copy
// would nest past the depth bound, or where a node is on its own path with no
// name opened since.
func (x *expander) sizeOfFollow(n *SchemaNode, ns string, depth int, follow bool) expandSize {
	x.calls++
	if n == nil || x.cut {
		return expandSize{}
	}
	if depth > maxSchemaJSONDepth {
		x.cut = true
		return expandSize{}
	}
	if follow {
		if t := x.resolve(n, ns); t != nil {
			if x.cyclic[t] {
				return expandSize{1, 1}
			}
			// The non-cyclic names form a DAG, so one memo per name is exact.
			// The definition's own memo has its height.
			if nodes, ok := x.sizes[t]; ok {
				v := expandSize{nodes, x.nodeSizes[x.key(t, "", true)].height + 1}
				if depth+v.height-1 > maxSchemaJSONDepth {
					x.cut = true
				}
				return v
			}
			x.onPath[t] = true
			v := x.sizeOfFollow(t, "", depth+1, true)
			delete(x.onPath, t)
			v.height++
			x.sizes[t] = v.nodes
			return v
		}
	}
	if !follow {
		ns = "" // nothing below resolves, so every scope sizes the same
	}
	if len(x.nodeSizes) > maxExpandedNodes {
		x.cut = true // each entry is at least one node of the copy
		return expandSize{}
	}
	k := x.key(n, ns, follow)
	if v, ok := x.nodeSizes[k]; ok {
		if depth+v.height-1 > maxSchemaJSONDepth {
			x.cut = true
		}
		return v
	}
	opened, again := x.enter(n)
	if again && opened == len(x.onPath) {
		x.cut = true
		return expandSize{}
	}
	total := expandSize{1, 1}
	child := x.ns.scopeIn(n, ns)
	add := func(v expandSize) {
		total.nodes = min(total.nodes+v.nodes, maxExpandedNodes+1)
		total.height = max(total.height, v.height+1)
	}
	add(x.sizeOfFollow(n.Items, child, depth+1, follow && n.Type == "array"))
	add(x.sizeOfFollow(n.Values, child, depth+1, follow && n.Type == "map"))
	for i := range n.Fields {
		add(x.sizeOfFollow(&n.Fields[i].Type, child, depth+1, follow && isRecordKind(n.Type)))
	}
	for i := range n.Branches {
		add(x.sizeOfFollow(&n.Branches[i], child, depth+1, follow && n.Type == "union"))
	}
	x.leave(n, opened, again)
	if x.nodeSizes == nil {
		x.nodeSizes = map[expandKey]expandSize{}
	}
	x.nodeSizes[k] = total
	return total
}

// follows returns the definition that clone writes in place of n, or nil when
// clone copies n.
func (x *expander) follows(n *SchemaNode, ns string, follow bool) *SchemaNode {
	if !follow || !x.expand {
		return nil
	}
	if t := x.resolve(n, ns); t != nil && !x.cyclic[t] {
		return t
	}
	return nil
}

// cloneTask is a slot of the copy: dst is where the copy of src goes, ns is
// the scope src's names resolve in, and follow is whether clone follows its
// references.
type cloneTask struct {
	dst, src *SchemaNode
	ns       string
	follow   bool
}

// cloneCopy is a struct copy that clone makes once every node is written. def
// is the definition that dst holds in place of a reference, or nil where dst
// is a second slot of a node.
type cloneCopy struct {
	dst, src *SchemaNode
	def      *SchemaNode
}

// cloneSliceKey is a Fields or Branches slice as clone meets it: its first
// element, its length, and the scope, as expandKey has it, and follow that its
// elements are copied with.
type cloneSliceKey[T any] struct {
	first  *T
	n      int
	ns     *nameSpace[*SchemaNode]
	follow bool
}

// clone copies n's tree, and writes a definition in place of each reference
// that follows has one for. We copy each node once per cloneKey, and each
// Fields or Branches slice once per cloneSliceKey, so two owners of one slice
// share its copy. We work from a list rather than recursing, so no tree deepens
// the stack.
//
// We clear follow for a definition-shaped body at a stray key, since the parser
// binds no names there.
func (x *expander) clone(n *SchemaNode) *SchemaNode {
	// The larger count is close to the number of copies.
	hint := max(len(x.nodeSizes), len(x.seen))
	x.nodes = make(map[expandKey]*SchemaNode, hint)
	x.fields = make(map[cloneSliceKey[SchemaField]][]SchemaField)
	x.branches = make(map[cloneSliceKey[SchemaNode]][]SchemaNode)
	x.work = make([]cloneTask, 0, min(hint, 64))
	root := x.pointer(n, "", true)
	for len(x.work) > 0 {
		t := x.work[len(x.work)-1]
		x.work = x.work[:len(x.work)-1]
		x.place(t)
	}
	// A struct copy whose source is another struct copy must run after that
	// one. x.copies is in that order, since we queue a node's own copy when the
	// node gets its key.
	for _, c := range x.copies {
		*c.dst = *c.src
		if l, ok := x.lifts[c.def]; ok {
			l.set(c.dst)
		}
	}
	return root
}

// scope returns the scope and follow that key a copy. Without expansion, or
// below a node that follows nothing, a copy is the same in every scope.
func (x *expander) scope(ns string, follow bool) (string, bool) {
	if !x.expand || !follow {
		return "", false
	}
	return ns, true
}

// cloneKey returns the key of n's copy, and the scope and follow that it is
// copied with. A definition's copy is the same in every scope, so its key has
// scope "", with which a reference asks for it. Elsewhere, one node under
// records in two namespaces can bind differently under each.
func (x *expander) cloneKey(n *SchemaNode, ns string, follow bool) (expandKey, string, bool) {
	ns, follow = x.scope(ns, follow)
	if isNamedKind(n.Type) && (n.Name != "" || !nodeCarriesOnlyType(n)) {
		ns = ""
	}
	return x.key(n, ns, follow), ns, follow
}

// pointer returns the copy of n for a pointer. When n has no copy yet, we make
// one and queue it to be written.
func (x *expander) pointer(n *SchemaNode, ns string, follow bool) *SchemaNode {
	k, ns, follow := x.cloneKey(n, ns, follow)
	if home := x.nodes[k]; home != nil {
		return home
	}
	dst := new(SchemaNode)
	x.nodes[k] = dst
	if t := x.follows(n, ns, follow); t != nil {
		def := x.pointer(t, "", true)
		x.copies = append(x.copies, cloneCopy{dst, def, t})
	} else {
		x.work = append(x.work, cloneTask{dst, n, ns, follow})
	}
	return dst
}

// place writes the copy of t.src at t.dst, or queues a struct copy of the copy
// t.src has already. We place slots in the order a parse defines nodes, so a
// definition gets its copy before a reference asks for one.
func (x *expander) place(t cloneTask) {
	k, ns, follow := x.cloneKey(t.src, t.ns, t.follow)
	switch home := x.nodes[k]; {
	case home == t.dst: // pointer queued t, and t.src follows nothing
	case home != nil:
		x.copies = append(x.copies, cloneCopy{dst: t.dst, src: home})
		return
	default:
		x.nodes[k] = t.dst
		if d := x.follows(t.src, ns, follow); d != nil {
			def := x.pointer(d, "", true)
			x.copies = append(x.copies, cloneCopy{t.dst, def, d})
			return
		}
	}
	n, dst := t.src, t.dst
	*dst = *n
	// We clip each clone, since every struct copy of dst shares it, and an
	// append to one occurrence must not write into another's slice.
	dst.Aliases = slices.Clip(slices.Clone(n.Aliases))
	dst.Symbols = slices.Clip(slices.Clone(n.Symbols))
	dst.Props = maps.Clone(n.Props)
	child := x.ns.scopeIn(n, ns)
	if n.Items != nil {
		dst.Items = x.pointer(n.Items, child, follow && n.Type == "array")
	}
	if n.Values != nil {
		dst.Values = x.pointer(n.Values, child, follow && n.Type == "map")
	}
	dst.Fields = cloneSlice(x, x.fields, n.Fields, child, follow && isRecordKind(n.Type), x.cloneField)
	dst.Branches = cloneSlice(x, x.branches, n.Branches, child, follow && n.Type == "union", x.cloneBranch)
}

// cloneSlice returns the copy of `in`, a Fields or Branches slice, which done
// has by its key, and queues its nodes, which we copy in scope ns with follow.
// elem writes what a copied element has beside its node, and returns the task
// for the node.
func cloneSlice[T any](x *expander, done map[cloneSliceKey[T]][]T, in []T, ns string, follow bool, elem func(out, in *T, ns string, follow bool) cloneTask) []T {
	if len(in) == 0 {
		return in[:0:0]
	}
	ns, follow = x.scope(ns, follow)
	k := cloneSliceKey[T]{&in[0], len(in), x.table.space(ns), follow}
	if out, ok := done[k]; ok {
		return out
	}
	out := slices.Clip(slices.Clone(in))
	done[k] = out
	for i := len(out) - 1; i >= 0; i-- {
		x.work = append(x.work, elem(&out[i], &in[i], ns, follow))
	}
	return out
}

func (x *expander) cloneField(out, in *SchemaField, ns string, follow bool) cloneTask {
	out.Aliases = slices.Clip(slices.Clone(in.Aliases))
	out.Props = maps.Clone(in.Props)
	x.liftFields(out, &in.Type, ns, follow)
	return cloneTask{&out.Type, &in.Type, ns, follow}
}

func (x *expander) cloneBranch(out, in *SchemaNode, ns string, follow bool) cloneTask {
	return cloneTask{out, in, ns, follow}
}

// liftFields applies the logicalType of the field f, whose type is `in`, where
// clone writes a definition in place of a reference. A logicalType for such a
// reference did nothing, so we delete its keys from f's Props, or a parse would
// lift them onto the definition. For the definition that references expand to,
// we record the lift, and clone writes it on each copy that replaces a
// reference.
func (x *expander) liftFields(f *SchemaField, in *SchemaNode, ns string, follow bool) {
	at := in.liftAt(f.Props)
	if at == nil {
		return
	}
	if t := x.follows(at, ns, follow); t != nil {
		if takesLift(t.Type, true) {
			maps.DeleteFunc(f.Props, isLiftKey)
		}
	} else if follow && isNamedKind(at.Type) && x.table.get(x.ns.nameOf(at)) == at {
		if x.lifts == nil {
			x.lifts = make(map[*SchemaNode]nodeLogical)
		}
		x.lifts[at] = at.lifted(f.Props)
	}
}

// liftAt returns the node that the logicalType of a record field with Props fm
// is for, where n is the field's type, as [aschema.liftAt] does, or nil where
// the field has no logicalType.
func (n *SchemaNode) liftAt(fm map[string]any) *SchemaNode {
	switch {
	case propString(fm["logicalType"]) == "":
		return nil
	case n.Type != "union" || len(n.Branches) == 0:
		return n
	}
	if i := slices.IndexFunc(n.Branches, func(b SchemaNode) bool { return b.Type != "null" }); i >= 0 {
		return &n.Branches[i]
	}
	return nil
}

// lift returns what a parse reads of n's logical type, once the logicalType of
// a record field with Props fm applies to n, which the object's lifted reports.
// nil fm lifts nothing. We read each key as Schema writes it: from n's field
// where it is set, and otherwise from n.Props.
func (n *SchemaNode) lift(fm map[string]any) *aobject {
	size := laxInt(n.Size)
	o := &aobject{Type: n.Type, Logical: n.LogicalType, Size: &size}
	if o.Logical == "" {
		o.Logical = propString(n.Props["logicalType"])
	}
	f := afield{Logical: propString(fm["logicalType"]), Type: &aschema{object: o}}
	if cmp.Or(o.Logical, f.Logical) == "decimal" {
		if o.Precision = &n.Precision; n.Precision == 0 {
			o.Precision, o.precisionErr = intPtrFrom(n.Props, "precision")
		}
		if o.Scale = &n.Scale; n.Scale == 0 {
			o.Scale, o.scaleErr = intPtrFrom(n.Props, "scale")
		}
		f.Precision, _ = intPtrFrom(fm, "precision")
		f.Scale, _ = intPtrFrom(fm, "scale")
	}
	f.liftFieldLogicalIntoType()
	return o
}

// nodeLogical is the LogicalType, Precision, and Scale of a node.
type nodeLogical struct {
	logical          string
	precision, scale int
}

// lifted returns what [Schema.Root] reports on n once the logicalType of a
// record field with Props fm applies to n. What n sets stays, on a type that is
// no decimal as well.
func (n *SchemaNode) lifted(fm map[string]any) nodeLogical {
	l, p, s := reportedLogical(n.lift(fm))
	return nodeLogical{l, cmp.Or(n.Precision, p), cmp.Or(n.Scale, s)}
}

func (l nodeLogical) set(n *SchemaNode) {
	n.LogicalType, n.Precision, n.Scale = l.logical, l.precision, l.scale
}

// deduper tracks the named types that toJSONDedup has written, and finds
// conflicting redefinitions and cycles.
type deduper struct {
	same  map[nameKey]nameKey // treeNames.same; a snapshot writes both as N
	wrote *[]nameKey          // if set, each name that a snapshot writes; see findSame

	// ownProps has a snapshot read each refProp as a property of its
	// definition.
	ownProps bool

	defined *nameTable[*SchemaNode] // the first definition of each name
	err     error                   // first conflict or cycle encountered
	ns      *namespaces             // the namespaces the walk marshals from Props

	// named counts the named types on the walk's current path, and toJSONWalk's
	// visited has each node on that path with the count when the walk entered
	// it. An unnamed node met again on its own path closes a cycle, and the
	// cycle has a name to close on only if the count has grown since.
	named int

	// localNames holds every named type that the tree defines
	// (collectLocalNames). A reference to one stays a reference. Only a
	// reference to a name that the tree nowhere defines becomes the stamped
	// target.
	localNames *nameTable[*SchemaNode]

	// allNames is localNames and every named type that the walk writes from
	// outside the tree (collectTreeNames), each name with its first definition.
	// bindRef and a snapshot bind a reference against it.
	allNames *nameTable[*SchemaNode]

	// shadowed records that allNames holds a short name in the null
	// namespace and in another, so bindRef asks which definitions the walk
	// has written.
	shadowed bool

	// within has, for each definition the walk wrote inside another, the
	// definition around it. open is the definition the walk is inside now.
	// inItself reads both.
	within map[*SchemaNode]*SchemaNode
	open   *SchemaNode

	// qualify has the walk write every reference to a namespaced type by its
	// fullname, so the reference keeps its target where SchemaFor writes the
	// tree inside another.
	qualify bool

	// inferred marks the whole tree that SchemaFor infers, where the walk
	// chooses the spelling of each reference.
	inferred bool

	// snapshot marks the walk behind toJSONShared. It reads localNames, so a
	// node renders as a reference to a kind-named type wherever the dedup walk
	// renders one, and it registers, splices, and compares no named type.
	snapshot bool

	// lift is of the record field the walk is in. The conflict check reads it,
	// since a parse applies the field's logicalType to that definition only.
	// lifts has the Props of the field that lifts onto each first definition.
	lift  fieldLift
	lifts map[*SchemaNode]map[string]any

	// nested is set on the snapshot of a repeated definition, and collects the
	// named types inside it. repeats holds them until checkRepeats compares
	// each with the definition of its fullname. checked holds the repeated
	// definitions whose named types are in repeats already.
	nested  *[]repeat
	in      *repeat // the repeat that a snapshot renders, set with nested
	repeats []repeat
	checked map[*SchemaNode]bool

	// orphans holds, by fullname, a definition that only repeated
	// definitions hold, which the walk writes at the first reference to its
	// name.
	orphans *nameTable[*SchemaNode]

	// home is the namespace that SchemaFor writes the tree in, when the tree's
	// null-namespace types take it. staying counts the definitions around the
	// walk that do not: one in a namespace, and any null-namespace type inside
	// one. homeRef reads it.
	home    string
	staying int

	// stays has the short name of each null-namespace type that we wrote, and
	// whether it keeps the null namespace rather than take home. homeRef reads
	// it. In the second inference it is complete from the start.
	stays map[string]bool

	// early is whether we wrote a reference to a null-namespace type before the
	// type, and so before we knew if it stays.
	early bool

	// treeNames is set where SchemaFor renders a CustomType's Schema.
	treeNames *treeNames
}

// fieldLift is a record field's logicalType as toJSONWalk writes the field's
// type.
type fieldLift struct {
	at    *SchemaNode    // the node that the logicalType is for; see SchemaNode.liftAt
	props map[string]any // the field's Props
	depth int            // at's: a pointer can reach at again, deeper, where nothing lifts
	// written is whether the logicalType, precision, and scale in props and in
	// at's Props give at the ones it has set, so that the field keeps its form.
	written bool
	// drop is whether we write a definition in place of the reference `at`. The
	// three did nothing beside it, and would lift onto the definition.
	drop bool
	// named is whether at is a named type in a snapshot. Two copies of the
	// field are then the same whatever the three are, but a value that json
	// cannot write is still an error.
	named bool
}

// repeat is a definition of a fullname that the walk writes as a reference,
// and the Props of the record field that lifts onto it, if one does. `in` is
// the repeat this one is inside, or nil.
type repeat struct {
	n    *SchemaNode
	lift map[string]any
	in   *repeat
}

// inItself reports whether r nests in def, the first definition of its
// fullname. A repeat around r is written as a reference to the definition of
// its name, so r is also in each definition that the walk wrote that one
// inside.
func (d *deduper) inItself(r repeat, def *SchemaNode) bool {
	if def == nil {
		return false
	}
	for in := r.in; in != nil; in = in.in {
		for at := d.defined.get(d.ns.nameOf(in.n)); at != nil; at = d.within[at] {
			if at == def {
				return true
			}
		}
	}
	return false
}

// Root returns a SchemaNode tree describing the parsed schema. We preserve all
// metadata: doc strings, namespaces, custom properties, numeric defaults. See
// [SchemaNode.Props] and [SchemaField.Default] for how values decode.
//
// Reserved Avro attribute names ("type", "name", "namespace", "doc",
// "aliases", ...) match only by their exact lowercase spelling, as in the Avro
// reference implementations. A case variant such as "Aliases" is an ordinary
// custom property: it never binds the attribute, and we report it verbatim in
// [SchemaNode.Props]. Parsing applies the same rule, so a schema whose only
// spelling of a structural key is a case variant ("ITEMS" on an array) fails
// Parse, because the structural attribute is absent.
//
// A field written in the flat goavro-style format (a bare complex type name
// with the kind's defining key, such as "symbols" or "items", alongside the
// field's own keys) appears as it parses: the field's type is the nested
// definition we lifted out (named after the field for record, error, enum,
// and fixed), and the keys we moved into the type appear on the type node
// rather than in [SchemaField.Props]. [SchemaNode.Schema] rebuilds the nested
// form, which parses identically.
//
// We encode and decode a field's type, or its first non-null union branch,
// with a logicalType written on the field rather than on its type, so that
// node's LogicalType reports it. A logicalType written on the type itself
// wins over the field's, and a reference to a named type takes nothing from
// the field.
//
// Every node outside a stray body converts back to a usable [*Schema] via
// [SchemaNode.Schema], name-reference nodes included: the tree carries the
// schema's named-type definitions, so any subtree you extract is
// self-contained.
//
// Root re-parses the JSON on each call. Cache the result if you access it
// repeatedly (e.g. in a per-message loop).
func (s *Schema) Root() *SchemaNode {
	raw, err := unmarshalAnyPreservePrecision(s.full)
	if err != nil {
		panic("avro: Schema.Root: invalid stored JSON: " + err.Error())
	}
	return nodeFromJSON(raw, s.node)
}

// toJSONDedup renders n with named types deduplicated, charging b: the first
// occurrence of a record, enum, or fixed emits the full definition, later
// ones emit the name as a reference. When checkRepeats finds a name that only
// repeated definitions define, we walk again, charging the same budget.
func (n *SchemaNode) toJSONDedup(d *deduper, b *walkBudget) any {
	d.ns = &namespaces{b: b}
	d.localNames, d.allNames, _ = collectTreeNames(n, d.ns, make(map[*SchemaNode]bool))
	d.shadowed = d.allNames.shadowed()
	for fresh := *d; ; {
		d.defined, d.within, d.checked = new(nameTable[*SchemaNode]), make(map[*SchemaNode]*SchemaNode), make(map[*SchemaNode]bool)
		d.lifts = make(map[*SchemaNode]map[string]any)
		tree := n.toJSONWalk(make(map[*SchemaNode]int), d, "", 0, b, false)
		if !d.checkRepeats(b) {
			return tree
		}
		orphans := d.orphans
		*d = fresh
		d.orphans = orphans
	}
}

// fixFloat returns the float rv as takeReflect writes it, and whether that
// differs from rv. A NaN of a float type of your own keeps json.Marshal's
// unsupported-value error, rather than change to a string.
func fixFloat(rv reflect.Value) (any, bool) {
	f, exact := rv.Float(), float64(1<<53)
	if rv.Kind() == reflect.Float32 {
		exact = 1 << 24
	}
	switch a := math.Abs(f); {
	case a >= exact && a <= 1<<63:
		// json shortens these to a nearby whole number: float32(1<<31) is
		// 2147483600, which an int default would take. We write every digit.
		return json.Number(strconv.FormatFloat(f, 'f', 0, 64)), true
	case math.IsInf(f, 1):
		return json.Number("1e1000"), true
	case math.IsInf(f, -1):
		return json.Number("-1e1000"), true
	case math.IsNaN(f) && rv.Type().PkgPath() == "":
		return nanText("NaN"), true
	case f == 0 && math.Signbit(f):
		return json.Number("-0.0"), true
	}
	return nil, false
}

// validUTF8 replaces each invalid byte of s with U+FFFD, as Parse does. Every
// string and map key we write goes through it, since the two encoding/json
// implementations spell the replacement differently.
func validUTF8(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	return string([]rune(s))
}

var jsonMarshalerType = reflect.TypeFor[json.Marshaler]()

// canonicalByteSliceKind reports whether json writes t as a byte string: a
// uint8-kind slice whose element has no marshal method, a pointer method
// included, since slice elements are addressable.
func canonicalByteSliceKind(t reflect.Type) bool {
	if t.Kind() != reflect.Slice || t.Elem().Kind() != reflect.Uint8 {
		return false
	}
	p := reflect.PointerTo(t.Elem())
	return !p.Implements(jsonMarshalerType) && !p.Implements(textMarshalerType)
}

// marshalPositionDependent reports whether json marshals a value of type t
// differently in an interface than in a slice, in an array, or behind a
// pointer. There the value is addressable, so json calls a method of *t that t
// lacks. We leave a container of such values as it is rather than convert it to
// a []any.
func marshalPositionDependent(t reflect.Type) bool {
	// json takes the first of these that the value has.
	p := reflect.PointerTo(t)
	switch {
	case t.Implements(jsonMarshalerType):
		return false
	case p.Implements(jsonMarshalerType):
		return true
	case t.Implements(textMarshalerType):
		return false
	case p.Implements(textMarshalerType):
		return true
	}
	switch t.Kind() {
	case reflect.Array:
		return marshalPositionDependent(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if marshalPositionDependent(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

// errBadMapKey is mapKeyName's error for a key with no JSON object name.
var errBadMapKey = errors.New("avro: SchemaNode default/property value contains a map whose key type has no JSON object-key form (not a string kind, an integer kind, or a usable encoding.TextMarshaler)")

// mapKeyName returns the JSON object name of map key k. We name keys ourselves,
// since encoding/json in Go 1.26 and Go 1.27 disagree on some. A key with a
// MarshalText method has that text as its name whatever its kind, a nil pointer
// key has "", a string kind its raw string, and an integer kind its decimal.
// Any other key is an error, a float included, which has no single text form,
// and so is a key whose method panics. The copy that takeMap writes replaces
// invalid UTF-8 in the name.
func mapKeyName(k reflect.Value) (string, error) {
	if k.CanInterface() {
		if tm, ok := k.Interface().(encoding.TextMarshaler); ok {
			if k.Kind() == reflect.Pointer && k.IsNil() {
				return "", nil
			}
			out, err := marshalOutput(tm.MarshalText)
			if err != nil {
				return "", fmt.Errorf("avro: SchemaNode default/property value map key MarshalText: %w", err)
			}
			return string(out), nil
		}
	}
	switch k.Kind() {
	case reflect.String:
		return k.String(), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(k.Int(), 10), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return strconv.FormatUint(k.Uint(), 10), nil
	}
	return "", errBadMapKey
}

// maxSchemaJSONNodes bounds the JSON nodes that one walk emits, far above any
// real schema's; see walkBudget.
const maxSchemaJSONNodes = 1 << 20

// maxSchemaJSONBytes bounds the total size of scalar payload one walk emits;
// see walkBudget. Far above any real schema's serialized size.
const maxSchemaJSONBytes = 1 << 26

// walkBudget bounds what one walk of a SchemaNode tree emits, Props and
// Defaults included. The depth bound is not enough: a DAG of shared nodes is
// tiny in memory and fans out exponentially in the JSON, and K nodes that share
// one string of L bytes write K*L bytes.
type walkBudget struct {
	nodes int
	bytes int
}

func newWalkBudget() walkBudget {
	return walkBudget{nodes: maxSchemaJSONNodes, bytes: maxSchemaJSONBytes}
}

// takeNodes charges n emitted nodes, and reports whether b had them. If not, b
// has none from then on.
func (b *walkBudget) takeNodes(n int) bool {
	if n > b.nodes {
		b.nodes = 0
		return false
	}
	b.nodes -= n
	return true
}

// takeBytes charges n emitted bytes, and reports whether b had them. If not,
// b.bytes stays negative, which toJSONWalk and takeValue check.
func (b *walkBudget) takeBytes(n int) bool {
	if n > b.bytes {
		b.bytes = -1
		return false
	}
	b.bytes -= n
	return true
}

// emitString charges the escaped bytes of s and returns s with any invalid
// UTF-8 replaced, or records the error and returns "" where b is spent.
func (b *walkBudget) emitString(d *deduper, s string) string {
	if b.takeBytes(jsonEscapedLen(s, b.bytes)) {
		return validUTF8(s)
	}
	d.fail(errSchemaTreeBytes())
	return ""
}

// emitStrings charges the elements of ss as nodes and as strings, and returns
// them for emission, never as nil: an enum with no symbols has [].
func (b *walkBudget) emitStrings(d *deduper, ss []string) []string {
	if !b.takeNodes(len(ss)) {
		d.fail(errSchemaTreeNodes())
		return []string{}
	}
	out := make([]string, len(ss))
	for i, s := range ss {
		out[i] = b.emitString(d, s)
	}
	return out
}

// fail records err if it is the deduper's first.
func (d *deduper) fail(err error) {
	if d.err == nil {
		d.err = err
	}
}

func errSchemaTreeNodes() error {
	return fmt.Errorf("avro: SchemaNode tree expands to more than the supported %d nodes, enum symbols, aliases, and default and property values together", maxSchemaJSONNodes)
}

func errSchemaTreeBytes() error {
	return fmt.Errorf("avro: SchemaNode tree expands to more than the supported %d bytes", maxSchemaJSONBytes)
}

// The limits that takeValue reports for a value.
var (
	errValueTooDeep  = fmt.Errorf("avro: SchemaNode default/property value nests deeper than the supported limit (%d)", maxSchemaJSONDepth)
	errValueTooWide  = fmt.Errorf("avro: SchemaNode default/property value expands to more than the supported %d nodes, enum symbols, aliases, and default and property values together in its tree", maxSchemaJSONNodes)
	errValueTooLarge = fmt.Errorf("avro: SchemaNode default/property value expands to more than the supported %d bytes", maxSchemaJSONBytes)
)

// jsonWrites reports whether takeReflect leaves a value of type t for
// json.Marshal to write: a struct, a value with a marshal method, or a
// container of a value whose method json.Marshal calls only in place.
func jsonWrites(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Struct:
		return true
	case reflect.Pointer, reflect.Slice, reflect.Array:
		if marshalPositionDependent(t.Elem()) {
			return true
		}
	}
	return t.Implements(jsonMarshalerType) || t.Implements(textMarshalerType)
}

// takeMarshaled charges what json.Marshal writes for rv. We ask json.Marshal,
// since only it knows which fields and methods it reads. A value that it
// refuses costs nothing: Schema returns the same error where it writes rv.
func (b *walkBudget) takeMarshaled(rv reflect.Value, depthLeft int) error {
	bound := *b
	if err := bound.boundMarshal(rv, 10*maxSchemaJSONDepth, make(map[openValue]bool)); err != nil {
		return err
	}
	out, err := marshalOutput(func() ([]byte, error) { return json.Marshal(rv.Interface()) })
	switch {
	case err != nil:
		return nil
	case nestsDeeper(out, depthLeft):
		return errValueTooDeep
	case !b.takeBytes(len(out)):
		return errValueTooLarge
	}
	return nil
}

// openValue is a pointer, map, or slice that boundMarshal is inside.
type openValue struct {
	t reflect.Type
	p unsafe.Pointer
	n int
}

// boundMarshal returns an error if rv has more nodes or bytes than b, before
// json.Marshal writes all of them. It takes a value with a marshal method for
// one node, and a value inside itself for none, since json.Marshal refuses
// that. It counts an embedded struct's field that another field hides, which
// json.Marshal does not write.
//
// depthLeft only keeps this walk and json.Marshal from overflowing the stack. A
// pointer, an interface, and an embedded struct each take a level here and none
// in the JSON, so takeMarshaled checks the depth of what json.Marshal wrote.
func (b *walkBudget) boundMarshal(rv reflect.Value, depthLeft int, open map[openValue]bool) error {
	if depthLeft < 0 {
		return errValueTooDeep
	}
	if !b.takeNodes(1) {
		return errValueTooWide
	}
	if !rv.IsValid() {
		return nil
	}
	t := rv.Type()
	if rv.CanAddr() {
		t = reflect.PointerTo(t) // which has the methods of both
	}
	if t.Implements(jsonMarshalerType) || t.Implements(textMarshalerType) {
		if rv.Type() == reflect.TypeFor[json.RawMessage]() && !b.takeBytes(rv.Len()) {
			return errValueTooLarge
		}
		return nil
	}
	switch k := rv.Kind(); k {
	case reflect.Pointer, reflect.Map, reflect.Slice:
		at := openValue{rv.Type(), rv.UnsafePointer(), 0}
		if k == reflect.Slice {
			at.n = rv.Len()
		}
		if rv.IsNil() || open[at] {
			return nil
		}
		open[at] = true
		defer delete(open, at)
		if k == reflect.Pointer {
			return b.boundMarshal(rv.Elem(), depthLeft-1, open)
		}
	case reflect.Interface:
		return b.boundMarshal(rv.Elem(), depthLeft-1, open)
	}
	switch rv.Kind() {
	case reflect.String:
		if !b.takeBytes(rv.Len()) {
			return errValueTooLarge
		}
	case reflect.Map:
		for it := rv.MapRange(); it.Next(); {
			if k := it.Key(); k.Kind() == reflect.String && !b.takeBytes(k.Len()) {
				return errValueTooLarge
			}
			if err := b.boundMarshal(it.Value(), depthLeft-1, open); err != nil {
				return err
			}
		}
	case reflect.Slice, reflect.Array:
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			if !b.takeBytes(rv.Len()) {
				return errValueTooLarge
			}
			return nil
		}
		for i := range rv.Len() {
			if err := b.boundMarshal(rv.Index(i), depthLeft-1, open); err != nil {
				return err
			}
		}
	case reflect.Struct:
		for i := range rv.NumField() {
			if f := rv.Type().Field(i); (f.IsExported() || f.Anonymous) && f.Tag.Get("json") != "-" {
				if err := b.boundMarshal(rv.Field(i), depthLeft-1, open); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// marshalOutput returns what the marshal method returns, or an error if it
// panics. Where json.Marshal calls the method to write the value, it panics
// itself.
func marshalOutput(method func() ([]byte, error)) (out []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return method()
}

// jsonInvalidUTF8EmitLen is what marshalSchemaTree writes for an invalid UTF-8
// byte that we do not replace, as in text that a marshaler returned. We measure
// it, since it is six bytes in Go 1.26 and three in Go 1.27.
var jsonInvalidUTF8EmitLen = func() int {
	out, err := marshalSchemaTree(string([]byte{0x80}))
	if err != nil || len(out) < 2 {
		return 6 // the larger spelling, should an emitter ever refuse the byte
	}
	return len(out) - 2 // minus the quotes
}()

// marshalSchemaTree is our one call that writes a schema tree. The walk budget
// charges exactly this emitter's escaping, so a change here needs one in
// jsonEscapedLen.
func marshalSchemaTree(tree any) ([]byte, error) { return json.Marshal(tree) }

// asciiEscapedLens is the emitted length of each byte below utf8.RuneSelf,
// which never depends on the byte's neighbors. It has 256 entries so that
// indexing by any byte needs no bounds check.
var asciiEscapedLens = func() (t [256]uint8) {
	for b := range utf8.RuneSelf {
		switch {
		case strings.IndexByte("\\\"\b\f\n\r\t", byte(b)) >= 0:
			t[b] = 2 // two-character escape
		case b < 0x20 || b == '<' || b == '>' || b == '&':
			t[b] = 6 // \u00XX: the emitter escapes HTML
		default:
			t[b] = 1
		}
	}
	return t
}()

// jsonEscapedLen reports how many bytes the emitter writes between the quotes
// of s, stopping once past limit. We count rather than emit, since the budget
// exists to prevent that allocation.
func jsonEscapedLen(s string, limit int) int {
	n := 0
	for i := 0; i < len(s); {
		if s[i] < utf8.RuneSelf {
			// An ASCII byte costs at most 6, so a run this long passes limit by
			// at most one byte's cost.
			end := min(len(s), i+max(0, limit-n)/6+1)
			for ; i < end && s[i] < utf8.RuneSelf; i++ {
				n += int(asciiEscapedLens[s[i]])
			}
		} else {
			c, size := utf8.DecodeRuneInString(s[i:])
			switch {
			case c == utf8.RuneError && size == 1:
				n += jsonInvalidUTF8EmitLen
			case c == ' ' || c == ' ':
				n += 6 // escaped unconditionally, JSONP safety
			default:
				n += size // emitted verbatim
			}
			i += size
		}
		if n > limit {
			return n
		}
	}
	return n
}

// takeValue charges what json.Marshal writes for v, a Props value or a
// [SchemaField.Default], and returns v as we give it to json.Marshal. It
// returns an error where v is over a limit: its depth, since this walk or
// json.Marshal would overflow the stack, its nodes, which also ends the walk of
// a cyclic Go value, or its bytes. We mirror what json.Marshal recurses into,
// since a hand-built node can store any Go value.
//
// We convert the values that encoding/json cannot round-trip, wherever they are
// in v:
//
//   - +/-Inf becomes the number 1e1000 or -1e1000, which re-parses to Inf.
//   - NaN becomes the string "NaN", which a parse reads as a NaN only in the
//     Default of a float or a double, outside a union.
//   - -0.0 becomes the number -0.0. Marshal writes -0, which in Props re-parses
//     as the int64 0.
//   - []byte becomes a codepoint-per-byte string. Marshal writes base64.
//   - Invalid UTF-8 is replaced; see validUTF8.
//
// We copy a container only when something in it changes, and we never write to
// your SchemaNode storage.
func (b *walkBudget) takeValue(v any, depthLeft int) (any, error) {
	if out, changed, err := b.takeReflect(reflect.ValueOf(v), depthLeft); changed || err != nil {
		return out, err
	}
	return v, nil
}

// takeReflect is takeValue for rv. It returns what we write for rv only where
// that is not rv itself. We go by reflect kind, so a named []byte or named
// float converts as its unnamed twin does, and leave alone a value that defines
// its own JSON form.
func (b *walkBudget) takeReflect(rv reflect.Value, depthLeft int) (out any, changed bool, err error) {
	if depthLeft < 0 {
		return nil, false, errValueTooDeep
	}
	if b.bytes < 0 {
		return nil, false, errValueTooLarge
	}
	if !b.takeNodes(1) {
		return nil, false, errValueTooWide
	}
	if !rv.IsValid() {
		return nil, false, nil
	}
	if jsonWrites(rv.Type()) {
		return nil, false, b.takeMarshaled(rv, depthLeft)
	}
	switch rv.Kind() {
	case reflect.Interface, reflect.Pointer:
		// JSON writes neither as a bracket, so the value inside charges what
		// it writes. We count the pointers of one chain, so that a cycle of
		// them ends.
		for ptrs := 0; (rv.Kind() == reflect.Interface || rv.Kind() == reflect.Pointer) && !jsonWrites(rv.Type()); rv = rv.Elem() {
			if rv.IsNil() {
				return nil, false, nil
			}
			if rv.Kind() == reflect.Pointer {
				ptrs++
			}
			if ptrs > depthLeft {
				return nil, false, errValueTooDeep
			}
		}
		return b.takeReflect(rv, depthLeft)
	case reflect.Map:
		return b.takeMap(rv, depthLeft)
	case reflect.Slice, reflect.Array:
		if canonicalByteSliceKind(rv.Type()) || rv.Kind() == reflect.Array && rv.Type().Elem().Kind() == reflect.Uint8 {
			// We charge an array as the string that a slice becomes, and
			// json.Marshal writes it as a list. A slice whose element type has
			// a marshal method, which json writes as a list too, goes to the
			// walk below.
			if rv.Len() > b.bytes {
				b.takeBytes(rv.Len())
				return nil, false, errValueTooLarge
			}
			raw := make([]byte, rv.Len())
			for i := range raw {
				raw[i] = byte(rv.Index(i).Uint())
			}
			s := bytesToAvroJSONString(raw)
			if !b.takeBytes(jsonEscapedLen(s, b.bytes)) {
				return nil, false, errValueTooLarge
			}
			return s, rv.Kind() == reflect.Slice, nil
		}
		var list []any // once an element changes
		for i := range rv.Len() {
			e, fix, err := b.takeReflect(rv.Index(i), depthLeft-1)
			if err != nil {
				return nil, false, err
			}
			if fix && list == nil {
				list = make([]any, rv.Len())
				for j := range i {
					list[j] = rv.Index(j).Interface()
				}
			}
			if list != nil {
				if !fix {
					e = rv.Index(i).Interface()
				}
				list[i] = e
			}
		}
		return list, list != nil, nil
	case reflect.String:
		// string and json.Number: we charge the escaped form.
		s := rv.String()
		if !b.takeBytes(jsonEscapedLen(s, b.bytes)) {
			return nil, false, errValueTooLarge
		}
		if rv.Type() != jsonNumberType && !utf8.ValidString(s) {
			return validUTF8(s), true, nil
		}
	case reflect.Float32, reflect.Float64:
		out, changed = fixFloat(rv)
	}
	return out, changed, nil
}

// takeMap is takeReflect for the map rv.
//
// We name every key ourselves (mapKeyName), so a key we cannot name is
// refused here rather than forwarded to encoding/json, and two keys that would
// share one object name are refused rather than collapsed. Distinct Go keys
// can share a name only through MarshalText, an interface key's dynamic types,
// or invalid UTF-8 becoming U+FFFD.
//
// We convert a map only where its key is of a string kind. The JSON name of any
// other key comes from its MarshalText or its integer formatting under both
// encoding/json implementations. Left to json.Marshal, the name of a string
// kind with a MarshalText would depend on the toolchain, so we always convert
// that map.
func (b *walkBudget) takeMap(rv reflect.Value, depthLeft int) (out any, changed bool, err error) {
	type entry struct {
		name string
		v    reflect.Value
	}
	entries := make([]entry, 0, rv.Len())
	changed = rv.Type().Key().Implements(textMarshalerType)
	// Which failure we return does not depend on the map's order: the least of
	// the keys' errors, or else the first failure in the order of the names.
	for it := rv.MapRange(); it.Next(); {
		key, keyErr := mapKeyName(it.Key())
		if keyErr != nil {
			if err == nil || keyErr.Error() < err.Error() {
				err = keyErr
			}
			continue
		}
		if !b.takeBytes(jsonEscapedLen(key, b.bytes)) {
			return nil, false, errValueTooLarge
		}
		name := validUTF8(key)
		changed = changed || name != key
		entries = append(entries, entry{name, it.Value()})
	}
	if err != nil {
		return nil, false, err
	}
	slices.SortFunc(entries, func(a, b entry) int { return strings.Compare(a.name, b.name) })
	m := make(map[string]any, len(entries))
	for i, e := range entries {
		if i+1 < len(entries) && e.name == entries[i+1].name {
			return nil, false, fmt.Errorf("avro: SchemaNode default/property value contains a map with two keys that share the JSON object name %q", e.name)
		}
		v, fix, err := b.takeReflect(e.v, depthLeft-1)
		if err != nil {
			return nil, false, err
		}
		if !fix {
			v = e.v.Interface()
		}
		m[e.name] = v
		changed = changed || fix
	}
	return m, changed && rv.Type().Key().Kind() == reflect.String && !rv.IsNil(), nil
}

// boundedSerializableValue is takeValue for a value at depth in toJSONWalk's
// tree. Over a limit, it records the error on d and returns nil.
func boundedSerializableValue(d *deduper, depth int, b *walkBudget, v any) any {
	pv, err := b.takeValue(v, maxSchemaJSONDepth-depth)
	if err != nil {
		d.fail(err)
	}
	return pv
}

// boundedProp is boundedSerializableValue for the Props value v at key k, which
// we charge as well. ok is false where the bytes of k are over budget.
func boundedProp(d *deduper, depth int, b *walkBudget, k string, v any) (pv any, ok bool) {
	if !b.takeBytes(len(k)) {
		d.fail(errSchemaTreeBytes())
		return nil, false
	}
	pv = boundedSerializableValue(d, depth, b, v)
	if k == "logicalType" {
		// What we write is compared and read as a tree, so a string type of
		// your own is written as the string that it marshals as.
		if s := propString(pv); s != "" {
			pv = s
		}
	}
	return pv, true
}

// toJSONShared renders r.n, a named type's definition, for compareRepeat. A
// named type inside r.n renders as its fullname, and a reference as the
// fullname it binds, so we charge only r.n's own attributes. With nested
// non-nil, we append to it each named type inside r.n, and each definition
// outside the tree that a reference in r.n names. Where b runs out, the caller
// reports that, since two truncated bodies can differ where the definitions do
// not.
func (r repeat) toJSONShared(d *deduper, b *walkBudget, nested *[]repeat) any {
	snap := &deduper{localNames: d.localNames, allNames: d.allNames, shadowed: d.shadowed, snapshot: true, nested: nested, in: &r, treeNames: d.treeNames, ns: d.ns, same: d.same, wrote: d.wrote, ownProps: d.ownProps}
	out := r.n.toJSONWalk(make(map[*SchemaNode]int), snap, "", 0, b, false)
	if snap.err != nil {
		d.fail(snap.err)
	}
	return out
}

// compareRepeat compares r.n with prev, the first definition of its fullname,
// and records the first conflict on d. What r.n nests, or names outside the
// tree, goes on d.repeats for checkRepeats. We queue a node's named types once,
// so copies that share subtrees cost what they hold. A field's logicalType
// applies only to the definition we emit, so two copies also differ when their
// fields lift different logical types onto them.
func (d *deduper) compareRepeat(prev *SchemaNode, r repeat, b *walkBudget) {
	prevLift := d.lifts[prev]
	if r.lift == nil && prevLift == nil && (prev == r.n || d.checked[r.n] || sameStorage(prev, r.n)) {
		return
	}
	var nested *[]repeat
	if prev != r.n && !d.checked[r.n] {
		d.checked[r.n] = true
		nested = &d.repeats
	}
	differ := func(nested *[]repeat) bool {
		curJ := r.toJSONShared(d, b, nested)
		prevJ := curJ
		if prev != r.n {
			prevJ = repeat{n: prev}.toJSONShared(d, b, nil)
		}
		return definitionText(r.n, r.lift, curJ) != definitionText(prev, prevLift, prevJ)
	}
	conflict := differ(nested)
	if conflict && d.inferred {
		// A copy that has gone through Schema has the property as its own.
		d.ownProps = true
		conflict = differ(nil)
		d.ownProps = false
	}
	switch {
	case b.nodes <= 0:
		d.fail(errSchemaTreeNodes())
	case b.bytes < 0:
		d.fail(errSchemaTreeBytes())
	case conflict:
		if s := d.treeNames; s != nil && s.names == nil {
			// The two can name a type of another CustomType, one by its short
			// name, which the second inference binds.
			s.again = true
		} else {
			d.fail(conflictError(d.ns.fullnameOf(prev)))
		}
	}
}

// sameStorage reports whether a and b are struct copies of one node, so that
// compareRepeat need not render them. ExpandReferences writes each occurrence
// of a definition as such a copy.
func sameStorage(a, b *SchemaNode) bool {
	va, vb := reflect.ValueOf(a).Elem(), reflect.ValueOf(b).Elem()
	for i := range va.NumField() {
		fa, fb := va.Field(i), vb.Field(i)
		switch fa.Kind() {
		case reflect.Slice:
			if fa.Len() != fb.Len() || fa.Pointer() != fb.Pointer() {
				return false
			}
		case reflect.Map, reflect.Pointer:
			if fa.Pointer() != fb.Pointer() {
				return false
			}
		default:
			if !fa.Comparable() || !fa.Equal(fb) {
				return false
			}
		}
	}
	return true
}

// definitionText returns what compareRepeat compares of the definition n: its
// snapshot j, without the logicalType that LogicalType sets and the precision
// and scale that a decimal takes, and the three as Root reports them once lift
// applies. A lift can give one copy the logical type that another copy sets,
// and the JSON can differ for one decimal, as in an explicit "scale":0. A
// logicalType in Props stays in the JSON, and so does a precision or scale that
// no decimal takes, since Root does not report it.
func definitionText(n *SchemaNode, lift map[string]any, j any) string {
	m, _ := j.(map[string]any)
	typ, _ := m["type"].(string)
	o := (&SchemaNode{Type: typ, Props: m}).lift(lift)
	logical, precision, scale := reportedLogical(o)
	if out := maps.Clone(m); out != nil {
		if written, ok := n.Props["logicalType"]; !ok {
			delete(out, "logicalType")
		} else if n.LogicalType != "" {
			out["logicalType"] = written
		}
		if decimalConsumesPrecisionScale(o.Type, o.Logical) {
			if o.precisionErr == nil {
				delete(out, "precision")
			}
			if o.scaleErr == nil {
				delete(out, "scale")
			}
		}
		j = out
	}
	text, _ := json.Marshal(j)
	return fmt.Sprintf("%s %q/%d/%d", text, validUTF8(logical), precision, scale) // as Schema writes logical
}

// nameRef returns how we write a reference to the type named k inside namespace
// ns. A parse looks up a short name among the types defined before it, and then
// among all types, and each time takes ns's own type before the null-namespace
// one. Where N would bind ns's own type, we write ".N", which Parse reads as
// the null-namespace N. A CustomType's Schema always takes ".N", since the
// namespace that SchemaFor puts it in can have its own N, and the walk of the
// whole tree then writes the short name where it can.
func (d *deduper) nameRef(k nameKey, ns string) string {
	if k.ns != "" {
		return k.fullname()
	}
	own := nameKey{ns, k.short}
	if d.qualify || ns != "" && (d.defined.get(own) != nil || d.defined.get(k) == nil && d.allNames.get(own) != nil) {
		return d.homeRef("."+k.short, ns)
	}
	return d.homeRef(k.short, ns)
}

// homeRef returns how we write the reference ref in namespace ns where the
// tree's null-namespace types move to d.home. A reference to a type N that
// moved names home.N. If this tree does not define N, N moved if the whole tree
// defines home.N and no N, and the home.N is one that moved: moved has N, or no
// CustomType's Schema defines home.N itself. Outside every definition that
// stays, a short name needs no change, since it is in home too.
func (d *deduper) homeRef(ref, ns string) string {
	if d.home == "" {
		return ref
	}
	short, dot := strings.CutPrefix(ref, ".") // ".N" names the null-namespace N from any namespace
	if strings.Contains(short, ".") || !dot && d.staying == 0 {
		return ref
	}
	stays, ours := d.stays[short]
	if stays {
		return ref
	}
	if !ours {
		names := d.treeNames.names
		if names == nil {
			if d.allNames.get(nameKey{"", short}) != nil {
				d.early = true
			} else {
				d.treeNames.again = true // another CustomType can define N
			}
			return ref
		}
		if !dot && names.get(nameKey{ns, short}) != nil || names.get(nameKey{"", short}) != nil ||
			names.get(nameKey{d.home, short}) == nil || d.treeNames.kept[short] && !d.treeNames.moved[short] {
			return ref
		}
	}
	return nameKey{d.home, short}.fullname()
}

// conflictError is the fullname of two definitions that differ.
type conflictError string

func (fn conflictError) Error() string {
	return fmt.Sprintf("avro: conflicting definitions for named type %q", truncForError(string(fn)))
}

// bindRef returns the name that a reference written as ref binds in namespace
// ns where the walk writes it, and whether it binds one. A parse binds a short
// name against the definitions written before it, ns's own first, and against
// every definition only when none of those matches. The parse's binding differs
// from a lookup in allNames only when allNames shadows a name.
func (d *deduper) bindRef(ref, ns string) (nameKey, bool) {
	if d.shadowed {
		if k, _, ok := d.defined.lookupKey(ref, ns); ok {
			return k, true
		}
	}
	k, _, ok := d.allNames.lookupKey(ref, ns)
	return k, ok
}

// checkRepeats compares each named type on d.repeats with the definition of its
// fullname, once the walk has registered every definition. A name that only
// repeated definitions define goes in d.orphans, and the walk must run again.
// If the name still has no definition then, we record an error on d, since no
// bare reference was left to write the definition at.
func (d *deduper) checkRepeats(b *walkBudget) (again bool) {
	var missing *SchemaNode
	for d.err == nil && len(d.repeats) > 0 {
		r := d.repeats[len(d.repeats)-1]
		d.repeats = d.repeats[:len(d.repeats)-1]
		k := d.ns.nameOf(r.n)
		prev := d.defined.get(k)
		if prev == nil && d.orphans.get(k) != nil {
			prev = d.defined.get(d.same[k]) // no reference wrote the orphan
		}
		// A type inside its own definition is a reference to it, and a field's
		// logicalType does nothing beside a reference.
		cycle := (r.lift != nil || d.lifts[prev] != nil) && d.inItself(r, prev)
		if cycle {
			r.lift = d.lifts[prev]
		}
		switch {
		case prev != nil && prev == r.n && (r.lift == nil || cycle):
			// r.n is the definition itself, and no field's logicalType lifts
			// onto it here, so we compare nothing.
		case prev != nil:
			d.compareRepeat(prev, r, b)
		case d.orphans.get(k) == nil:
			if d.orphans == nil {
				d.orphans = new(nameTable[*SchemaNode])
			}
			// The reference where we write the definition takes nothing from
			// its field, so the definition carries what its own field lifts
			// onto it.
			def := r.n
			if r.lift != nil {
				c := *def
				def.lifted(r.lift).set(&c)
				def = &c
			}
			d.orphans.set(k, def)
			again = true
			// The next walk writes def, so what def repeats can hold another
			// such definition. We walk def here to find those now, and leave a
			// failure to the next walk.
			def.toJSONWalk(make(map[*SchemaNode]int), d, "", 0, b, false)
			if d.err != nil {
				return true
			}
		case missing == nil:
			missing = r.n
		}
	}
	if d.err == nil && !again && missing != nil {
		d.err = fmt.Errorf("avro: named type %q is defined only inside a repeated definition, which becomes a reference", truncForError(d.ns.fullnameOf(missing)))
	}
	return again && d.err == nil
}

// toJSONWalk returns the JSON tree of n at a position in namespace enclosingNS.
// visited ends a cycle of pointers, or of a slice that holds its owner, unless
// we entered a named type since. depth bounds a chain of distinct nodes, which
// visited cannot see. stray is true under a key that its parent's kind does not
// bind: a parse binds no names there, so we write the node as it is.
func (n *SchemaNode) toJSONWalk(visited map[*SchemaNode]int, d *deduper, enclosingNS string, depth int, b *walkBudget, stray bool) any {
	if depth > maxSchemaJSONDepth {
		d.fail(fmt.Errorf("avro: SchemaNode tree nests deeper than the supported limit (%d)", maxSchemaJSONDepth))
		return nil
	}
	// Once b is spent, every further node returns here.
	if b.bytes < 0 {
		d.fail(errSchemaTreeBytes())
		return nil
	}
	if !b.takeNodes(1) {
		d.fail(errSchemaTreeNodes())
		return nil
	}
	// We charge the three before we hash, scan, or write them, so a huge shared
	// name cannot cost per occurrence. This covers every use of them below.
	if !b.takeBytes(len(n.Type) + len(n.Name) + len(d.ns.nsOf(n))) {
		d.fail(errSchemaTreeBytes())
		return nil
	}
	// A named type on the path counts toward d.named when its fullname can be
	// written: "ns." is a valid reference target, while "" has no spelling.
	var nk nameKey // n's name, where n is a named type
	if isNamedKind(n.Type) {
		nk = d.ns.nameOf(n)
	}
	isName := nk != (nameKey{}) && !stray
	var lift map[string]any // the Props of the field that lifts onto n
	liftWritten := false
	if n == d.lift.at {
		lift, liftWritten = d.lift.props, d.lift.written && depth == d.lift.depth
	}
	if isName && d.snapshot && depth > 0 {
		// A snapshot renders a named type nested in the definition being
		// compared as its fullname, and checkRepeats compares the named type
		// with the first definition of that fullname.
		if d.nested != nil {
			*d.nested = append(*d.nested, repeat{n, lift, d.in})
		}
		d.lift.named = d.lift.named || n == d.lift.at
		return d.refWithProps(d.snapshotName(nk), n)
	}
	named, cycle := visited[n]

	// Dedup: an already-emitted named type becomes a name reference, and a
	// redefinition with a different body is a conflict. We key by fullname,
	// as the spec defines name equality. Where the fullname we emit would bind
	// another type at this position, nameRef writes another spelling.
	if !d.snapshot && isName {
		if prev := d.defined.get(nk); prev != nil {
			// The same node again is equal by definition, and comparing only on
			// a collision keeps the common case O(n). Where n is inside prev, n
			// is a reference to prev, so no field lifts onto n, and we give it
			// prev's lift.
			if _, inside := visited[prev]; inside && prev != n {
				lift = d.lifts[prev]
			}
			if d.err == nil && !cycle {
				d.compareRepeat(prev, repeat{n: n, lift: lift}, b)
			}
			return d.refWithProps(d.nameRef(nk, enclosingNS), n)
		}
	}
	// An unnamed node in a cycle closes it on a named type entered since we
	// last entered the node, if there is one: we walk the node again, and
	// meeting that type again emits its reference. With none, the cycle is
	// unnamed, which is an error.
	if cycle && named == d.named {
		d.fail(fmt.Errorf("avro: cyclic SchemaNode detected"))
		return nil
	}
	if isName {
		d.named++
	}
	visited[n] = d.named
	defer func() {
		if isName {
			d.named--
		}
		if cycle {
			visited[n] = named
		} else {
			delete(visited, n)
		}
	}()

	// The namespace scope inside this node: a named type opens its own.
	childNS := d.ns.scopeIn(n, enclosingNS)
	if d.home != "" && isNamedKind(n.Type) && !stray {
		if d.staying > 0 || childNS != "" || strings.Contains(n.Name, ".") {
			d.staying++
			defer func() { d.staying-- }()
		}
	}

	// We write the stamped definition in place of the first reference to a name
	// that this tree does not define, so an extracted subtree is
	// self-contained.
	var def *SchemaNode // the definition that we write in place of the reference n
	stampedRef := false // the stamp, not the written name, binds n here
	var to nameKey      // the type n names
	if !stray && d.ns.stampedRef(n) {
		// The stamp's target has a name, or stampedRef would refuse it.
		tk := d.ns.nameOf(n.refTarget)
		if d.localNames.get(tk) == nil {
			// In n's place, we write either the target's fullname or its
			// definition under that name.
			//
			// A target that names no type, as where you changed the Type of a
			// definition in a Root tree, is never registered, so each
			// reference emits it, in a snapshot too.
			if d.defined.get(tk) == nil && (!d.snapshot || !isNamedKind(n.refTarget.Type)) {
				def = n.refTarget
			} else {
				// We wrote the definition already, so we reference it by a name
				// that binds it at any position. A stamp from another Root tree
				// can name a different definition of that name, so we compare
				// the two as copies. Inside a repeated definition, that waits
				// for checkRepeats.
				if d.nested != nil {
					*d.nested = append(*d.nested, repeat{n: n.refTarget, in: d.in})
				} else if prev := d.defined.get(tk); prev != nil && d.err == nil {
					d.compareRepeat(prev, repeat{n: n.refTarget}, b)
				}
				stampedRef = true
			}
		} else if k, ok := d.bindRef(n.Type, enclosingNS); !ok || !d.allNames.same(k, tk) {
			// The tree defines the target, but the written name binds another
			// type or none here, as in an extracted subtree, which converts in
			// the null namespace. We write the target's name, as in Java and
			// fastavro.
			stampedRef = true
		}
		if stampedRef || tk.ns == "" {
			to = tk
		}
	}

	// A node whose Type is a complex kind or "union" is a reference where the
	// tree defines a type of that name in scope, or the stamp binds the node.
	// For SchemaFor, another CustomType can define the type, so such a node is
	// always a reference, except that a "union" with Props is one only once the
	// second inference knows that the whole tree defines the name.
	kindRef := false
	if !stray && def == nil && reusedKindName(n.Type) && kindRefShape(n) {
		ok := d.allNames.lookup(n.Type, enclosingNS) != nil
		kindRef = ok || stampedRef || d.qualify
		if !ok && !stampedRef && d.treeNames != nil && n.Type == "union" {
			d.treeNames.again = true
			if d.snapshot || len(n.Props) > 0 {
				ns := enclosingNS
				if !d.snapshot && d.open == nil {
					ns = d.treeNames.around
				}
				kindRef = d.treeNames.defines(n.Type, ns)
			}
		}
	}
	_, prim := serPrimitive[n.Type]
	isRef := !stray && !prim && (kindRef || !reusedKindName(n.Type))
	bare := nodeCarriesOnlyType(n) // the bare name of n's type loses nothing
	// We choose the spelling of a stamped reference, and of each reference in a
	// tree for SchemaFor, so it binds the same wherever SchemaFor puts the
	// tree.
	spell := to != (nameKey{}) || d.qualify || d.inferred
	if isRef && to == (nameKey{}) {
		// A short name binds as a parse of the whole tree binds it.
		var ok bool
		to, ok = d.bindRef(n.Type, enclosingNS)
		if tn := d.treeNames; !ok && d.snapshot && tn != nil && tn.names != nil {
			to, _, _ = tn.names.lookupKey(n.Type, enclosingNS) // another CustomType's type
		}
	}
	// A bare reference to a name that only repeated definitions define emits
	// the definition, at the first reference, as a stamp does above.
	if def == nil && d.orphans != nil && !d.snapshot && isRef && bare && d.defined.get(to) == nil {
		def = d.orphans.get(to)
	}
	if def != nil {
		d.lift.drop = d.lift.drop || n == d.lift.at && takesLift(def.Type, true)
		// A fresh visited map: a recursive definition reaches back through this
		// point, which the shared map would read as an unnamed cycle. d.defined
		// and the budget end the walk.
		out := def.toJSONWalk(make(map[*SchemaNode]int), d, enclosingNS, depth, b, false)
		// The reference's custom properties move onto the definition, whose own
		// win.
		if m, ok := out.(map[string]any); ok && len(n.Props) > 0 {
			typ, _ := m["type"].(string)
			logical, _ := m["logicalType"].(string)
			props := make(map[string]any)
			d.writeProps(props, n.Props, depth, b, func(k string, _ any) bool { _, has := m[k]; return has })
			for k, v := range props {
				// The JSON that we write decides, not the Go type: a string
				// type of your own under "items" is a schema too.
				read := v
				if _, stray := strayKeyBit(k); stray {
					if j, err := marshalSchemaTree(v); err == nil {
						read, _ = decodeSchemaAny(string(j))
					}
				}
				if schemaReservedKeyForObject(k, read, typ, logical, strayPresence(k, read)) {
					continue
				}
				if d.treeNames != nil {
					v, d.treeNames.refProps = refProp{v}, true
				}
				m[k] = v
			}
		}
		return out
	}
	var typ any = n.Type
	d.lift.named = d.lift.named || d.snapshot && isRef && n == d.lift.at
	switch {
	case !isRef:
	case to == (nameKey{}) || !d.snapshot && !spell:
		typ = d.homeRef(n.Type, enclosingNS)
	case d.snapshot:
		// A snapshot writes a reference as the fullname it binds, so a
		// reference compares equal to a definition of that name. A short name
		// that both enclosingNS and the null namespace define binds by where a
		// parse reads it, which a repeat does not have. Unless a stamp binds
		// that name, we write it as an object no type renders as, equal only to
		// the same name written in the same scope.
		typ = d.snapshotName(to)
		if d.shadowed && to.fullname() != n.Type && d.allNames.has(n.Type) && !d.ns.stampedRef(n) {
			typ = map[string]any{"ref": n.Type, "in": enclosingNS}
		}
	default:
		if same := d.same[to]; d.defined.get(to) == nil && d.defined.get(same) != nil {
			to = same // Java reads no reference to a type that is defined later
		}
		ref := d.nameRef(to, enclosingNS)
		if !bare && isComplexKind(ref) {
			ref = "." + ref // {"type":"array","w":1} is an array, with no items
		}
		typ = ref
	}
	// Only a node with nothing but its Type can be a bare string.
	if bare && (kindRef || !reusedKindName(n.Type)) {
		return typ
	}
	if n.Type == "union" && !kindRef {
		branches := make([]any, len(n.Branches))
		for i := range n.Branches {
			branches[i] = n.Branches[i].toJSONWalk(visited, d, childNS, depth+1, b, stray)
		}
		return branches
	}

	// We keep the node rather than its JSON, which we need only if a duplicate
	// appears. Fullname "" has no spelling as a reference, and a parse binds no
	// stray name, so we register neither.
	if !d.snapshot && isName {
		d.defined.set(nk, n)
		if d.home != "" && nk.ns == "" && d.treeNames.names == nil {
			if d.stays == nil {
				d.stays = make(map[string]bool)
			}
			d.stays[nk.short] = d.staying > 0
		}
		if d.open != nil {
			d.within[n] = d.open
		}
		defer func(open *SchemaNode) { d.open = open }(d.open)
		d.open = n
		if lift != nil {
			d.lifts[n] = lift
		}
	}

	m := map[string]any{"type": typ}
	// We write a named kind's name even if it is "", which a WithLaxNames fn
	// can accept. A name on any other kind stays as written.
	if n.Name != "" || isNamedKind(n.Type) || n.present.has(presName) {
		m["name"] = n.Name
	}
	if d.snapshot && isName {
		m["name"] = d.snapshotName(nk) // however the copy spells its namespace
	} else if isNamedKind(n.Type) && !strings.Contains(n.Name, ".") {
		// The namespace is relative to the enclosing scope, as Java writes it:
		// none when equal, "" for a null-namespace type in a namespaced scope,
		// and the value otherwise. A dotted Name has its own.
		switch eff := d.ns.nsOf(n); {
		case d.inferred && n.present.has(presNamespace):
			m["namespace"] = eff // as SchemaFor wrote it
		case eff == enclosingNS:
			// inherited (or both null): omit
		case eff == "":
			// A namespace in Props that nsOf skips, as it is not a string,
			// goes out as written for the parse to judge, so the escape
			// would hide it.
			if _, ok := n.Props["namespace"]; !ok {
				m["namespace"] = ""
			}
		default:
			m["namespace"] = eff
		}
	} else if (n.Namespace != "" || n.present.has(presNamespace)) && !isNamedKind(n.Type) {
		// The parser ignores a namespace here, so we write it as it was, ""
		// included.
		m["namespace"] = n.Namespace
	}
	// Apache Avro writes only a non-empty list where a kind binds aliases.
	// Elsewhere, we write what was written.
	if len(n.Aliases) > 0 || (n.present.has(presAliases) && !strayKeyBinds(n.Type, "aliases")) {
		m["aliases"] = b.emitStrings(d, n.Aliases)
	}
	// An empty doc is a doc, and Apache Avro writes it.
	if n.Doc != "" || n.present.has(presDoc) {
		m["doc"] = b.emitString(d, n.Doc)
	}
	if n.HasEnumDefault {
		m["default"] = b.emitString(d, n.EnumDefault)
	}
	// These win over the same keys in Props, which in a parsed tree hold what
	// was written, valid or not.
	//
	// Where the field that n is the type of has the three, n's Props say what n
	// itself was written with.
	if liftWritten = liftWritten && !isRef; !liftWritten {
		if n.LogicalType != "" {
			m["logicalType"] = b.emitString(d, n.LogicalType)
		}
		if n.Precision != 0 {
			m["precision"] = n.Precision
		}
		if n.Scale != 0 {
			m["scale"] = n.Scale
		}
	}
	// A fixed must have a size, and 0 is legal. On any other kind, a size is
	// stray, and stays as written.
	if n.Type == "fixed" || n.Size != 0 || n.present.has(presSize) {
		m["size"] = n.Size
	}
	// An enum must have symbols, and null does not parse.
	if n.Type == "enum" || len(n.Symbols) > 0 || n.present.has(presSymbols) {
		m["symbols"] = b.emitStrings(d, n.Symbols)
	}
	if n.Items != nil {
		m["items"] = n.Items.toJSONWalk(visited, d, childNS, depth+1, b, stray || n.Type != "array")
	}
	if n.Values != nil {
		m["values"] = n.Values.toJSONWalk(visited, d, childNS, depth+1, b, stray || n.Type != "map")
	}
	// A record must have "fields", which can be empty.
	if isRecordKind(n.Type) || len(n.Fields) > 0 || n.present.has(presFields) {
		fieldStray := stray || !isRecordKind(n.Type)
		fields := make([]map[string]any, len(n.Fields))
		for i := range n.Fields {
			// We walk the field in place: a copy's Type has its own address,
			// which visited and d.defined would not match against an Items or
			// Values pointer back to the field's Type.
			f := &n.Fields[i]
			name := b.emitString(d, f.Name)
			outer := d.lift
			d.lift = fieldLift{at: f.Type.liftAt(f.Props), props: f.Props, depth: depth + 1}
			if at := d.lift.at; at != nil {
				if at != &f.Type {
					d.lift.depth++ // a branch
				}
				o := (&SchemaNode{Type: at.Type, Props: at.Props}).lift(f.Props)
				l, p, s := reportedLogical(o)
				d.lift.written = o.lifted && l == at.LogicalType && p == at.Precision && s == at.Scale
			}
			fd := map[string]any{"name": name, "type": f.Type.toJSONWalk(visited, d, childNS, depth+1, b, fieldStray)}
			lift := d.lift
			d.lift = outer
			if f.HasDefault || f.Default != nil {
				// Root reads "default":1e1000 as +Inf, which takeValue writes
				// back.
				fd["default"] = boundedSerializableValue(d, depth, b, f.Default)
			}
			if len(f.Aliases) > 0 {
				fd["aliases"] = b.emitStrings(d, f.Aliases)
			}
			if f.Order != "" {
				fd["order"] = b.emitString(d, f.Order)
			}
			if f.Doc != "" || f.docSet {
				fd["doc"] = b.emitString(d, f.Doc)
			}
			d.writeProps(fd, f.Props, depth, b, func(k string, v any) bool { return lift.drop && isLiftKey(k, v) })
			if lift.named {
				maps.DeleteFunc(fd, isLiftKey)
			}
			fields[i] = fd
		}
		m["fields"] = fields
	}
	d.writeProps(m, n.Props, depth, b, func(k string, v any) bool {
		if _, ref := v.(refProp); ref && d.snapshot && !d.ownProps {
			return true // not of the definition
		}
		// A named type's set Namespace wins too where we omit it as inherited.
		// A snapshot has the namespace in the name, so it leaves out a
		// namespace in Props that nsOf reads as a string, "" included. In
		// SchemaFor's tree, the key is in Props only where it is not a string,
		// which the parse must refuse.
		return k == "namespace" && isNamedKind(n.Type) && !d.inferred && (n.Namespace != "" || d.snapshot && d.ns.propsString(n))
	})
	if liftWritten && prim && len(m) == 1 {
		return typ // a primitive with nothing but its type is bare, as it was written
	}
	return m
}

// writeProps writes to m each of props that m does not have and that skip does
// not leave out, so Props cannot change what the node or field sets. We ask
// skip before we read the value, which json may not be able to write.
func (d *deduper) writeProps(m, props map[string]any, depth int, b *walkBudget, skip func(k string, v any) bool) {
	for k, v := range inOrder(props) {
		if _, wrote := m[k]; wrote || skip(k, v) {
			continue
		}
		if r, ok := v.(refProp); ok {
			v = r.v
		}
		if pv, ok := boundedProp(d, depth, b, k, v); ok {
			m[k] = pv
		}
	}
}

// refProp is a property that a definition has only because we wrote the
// definition in place of a reference with the property. SchemaFor compares two
// definitions without it, and writes it on the reference where the definition
// is a repeat.
type refProp struct{ v any }

func (r refProp) MarshalJSON() ([]byte, error) { return json.Marshal(r.v) }

// snapshotName returns the name of k in a snapshot.
func (d *deduper) snapshotName(k nameKey) string {
	if d.wrote != nil {
		*d.wrote = append(*d.wrote, k)
	}
	if null, ok := d.same[k]; ok && null.ns == "" {
		k = null
	}
	return k.fullname()
}

// refWithProps returns the reference ref to the type that n defines, with each
// refProp of n.
func (d *deduper) refWithProps(ref string, n *SchemaNode) any {
	var m map[string]any
	for k, v := range n.Props {
		if r, ok := v.(refProp); ok && !d.ownProps {
			if m == nil {
				m = make(map[string]any)
			}
			m[k] = r.v
		}
	}
	if m == nil {
		return ref
	}
	if !d.snapshot && isComplexKind(ref) {
		ref = "." + ref // {"type":"array","w":1} is an array, with no items
	}
	m["type"] = ref
	return m
}

// nanText is a NaN as we write it, which a parse reads as a NaN only for a
// float or a double outside a union.
type nanText string

// writesNaN reports whether b, the JSON of a schema tree, can have a nanText.
func writesNaN(b []byte) bool { return bytes.Contains(b, []byte(`"NaN"`)) }

// checkNaNs returns an error if a default in tree, which Schema wrote and node
// is the parse of, has a NaN that the parse read as a string.
func checkNaNs(tree any, node *schemaNode) (err error) {
	switch t := tree.(type) {
	case []any:
		for i := range t {
			err = cmp.Or(err, checkNaNs(t[i], wireBranch(node, i)))
		}
	case map[string]any:
		err = cmp.Or(checkNaNs(t["items"], wireItems(node)), checkNaNs(t["values"], wireValues(node)))
		fields, _ := t["fields"].([]map[string]any)
		for i, fd := range fields {
			if wf := wireField(node, i); wf != nil {
				if lostNaN(fd["default"], wf.defaultVal) {
					return fmt.Errorf("avro: field %q: there is no JSON default for NaN here", wf.name)
				}
				err = cmp.Or(err, checkNaNs(fd["type"], wf.node))
			}
		}
	}
	return err
}

// lostNaN reports whether v, a default as we wrote it, has a NaN where got, the
// default as the parse resolved it, has none.
func lostNaN(v, got any) (lost bool) {
	if u, ok := got.(unionDefault); ok {
		got = u.val
	}
	switch v := v.(type) {
	case nanText:
		switch got.(type) {
		case float32, float64:
			return false
		}
		return true
	case []any:
		g, _ := got.([]any)
		for i := range min(len(v), len(g)) {
			lost = lost || lostNaN(v[i], g[i])
		}
	case map[string]any:
		g, _ := got.(map[string]any)
		for k := range v {
			if e, ok := g[k]; ok {
				lost = lost || lostNaN(v[k], e)
			}
		}
	}
	return lost
}

// inOrder yields m's entries in key order, so that a walk that stops at its
// first failure stops at the same one on every run.
func inOrder[V any](m map[string]V) iter.Seq2[string, V] {
	return func(yield func(string, V) bool) {
		for _, k := range slices.Sorted(maps.Keys(m)) {
			if !yield(k, m[k]) {
				return
			}
		}
	}
}

// nodeFromJSON returns the SchemaNode of v, a schema's JSON value. Where a
// key's value has the wrong shape, the node has what is in the right shape.
// wire is the schema's compiled node, or nil, and gives each reference the
// definition it bound.
func nodeFromJSON(v any, wire *schemaNode) *SchemaNode {
	var s aschema
	_ = aschemaFromAny(v, &s)
	n := new(SchemaNode)
	r := rootWalk{defs: new(nameTable[*SchemaNode])}
	r.rootNode(n, &s, "", wire)
	var parsed *namespaces // of a tree that a parse accepted
	for _, ref := range r.refs {
		t := r.defs.get(ref.to)
		if t == nil {
			continue // the text does not define it
		}
		ref.n.refTarget, ref.n.refNS = t, ref.ns
		// Where the short name binds a type in namespace ns, we keep the
		// type's own string for ns. namespaces.agrees then compares the two
		// by address, without reading them.
		if k := parsed.nameOf(t); k.ns != "" && strings.LastIndexByte(ref.n.Type, '.') < 0 {
			ref.n.refNS = k.ns
		}
	}
	return n
}

// rootWalk writes the SchemaNode tree of a parse tree. It walks the compiled
// nodes in step, which say what each reference bound and what each default
// decodes to. The compiled node is nil where the parse built none, as in a
// stray body.
type rootWalk struct {
	defs *nameTable[*SchemaNode] // each named type that the parse tree defines
	refs []rootRef
}

// rootRef is a reference n, written in namespace ns, to the type named to.
type rootRef struct {
	n  *SchemaNode
	ns string
	to nameKey
}

// rootNode writes s to n. ns is the enclosing namespace scope; named types
// without an explicit "namespace" attribute resolve into it (see
// [SchemaNode].Namespace).
func (r *rootWalk) rootNode(n *SchemaNode, s *aschema, ns string, wire *schemaNode) {
	if s.union != nil {
		n.Type, n.Branches = "union", make([]SchemaNode, len(s.union))
		for i := range s.union {
			r.rootNode(&n.Branches[i], &s.union[i], ns, wireBranch(wire, i))
		}
		return
	}
	o := s.object
	named := o != nil && isNamedKind(o.Type)
	if wire != nil && isNamedKind(wire.kind) {
		if named {
			r.defs.set(wire.name, n)
		} else {
			r.refs = append(r.refs, rootRef{n, ns, wire.name})
		}
	}
	if o == nil {
		n.Type = s.primitive
		return
	}
	n.Type, n.Name, n.Doc, n.Aliases, n.Symbols, n.Props, n.present = o.Type, o.Name, o.doc, o.Aliases, o.Symbols, o.extra, o.present
	if o.Namespace != nil {
		n.Namespace = *o.Namespace
	}
	// A dotted name has its own namespace. We keep the attribute beside it, and
	// one on an unnamed kind, as written.
	if named {
		k := scopeKey(o.Name, o.Namespace, ns)
		if ns = k.ns; !strings.Contains(o.Name, ".") {
			n.Namespace = ns
		}
	}
	n.LogicalType, n.Precision, n.Scale = reportedLogical(o)
	if o.Size != nil {
		n.Size = int(*o.Size)
	}
	if n.Type == "enum" {
		n.EnumDefault, n.HasEnumDefault = o.m["default"].(string)
	}
	if o.Fields != nil {
		n.Fields = make([]SchemaField, len(o.Fields))
		for i := range o.Fields {
			r.rootField(&n.Fields[i], &o.Fields[i], ns, wireField(wire, i))
		}
	}
	if o.Items != nil {
		n.Items = new(SchemaNode)
		r.rootNode(n.Items, o.Items, ns, wireItems(wire))
	}
	if o.Values != nil {
		n.Values = new(SchemaNode)
		r.rootNode(n.Values, o.Values, ns, wireValues(wire))
	}
}

// rootField writes f to sf. wire is the compiled field, whose default the parse
// validated and coerced; a field inside a stray body has none and carries its
// default as written. A flat field's type has the keys that define it, so they
// stay out of the field's Props, and the doc is the type's.
func (r *rootWalk) rootField(sf *SchemaField, f *afield, ns string, wire *fieldNode) {
	sf.Name, sf.Aliases, sf.Order = f.Name, f.Aliases, f.Order
	sf.Default, sf.HasDefault = f.m["default"]
	var node *schemaNode
	if wire != nil {
		if node = wire.node; sf.HasDefault {
			sf.Default = metadataDefault(wire.defaultVal)
		}
	}
	if f.Type != nil { // which only a field inside a stray "fields" can lack
		r.rootNode(&sf.Type, f.Type, ns, node)
	}
	if !f.flat {
		sf.Doc, sf.docSet = f.m["doc"].(string)
	}
	// We keep every key that no attribute above holds, a case variant of a
	// reserved key included, as we do for a type object
	// (schemaReservedKeyForObject). No parse accepts an empty order, so one in
	// a stray body stays here.
	for k, v := range f.m {
		if fieldReservedKeys[k] && (k != "aliases" || sf.Aliases != nil) && (k != "order" || sf.Order != "") {
			continue
		}
		if f.flat {
			if _, moved := f.Type.object.m[k]; moved {
				continue
			}
		}
		if sf.Props == nil {
			sf.Props = make(map[string]any)
		}
		sf.Props[k] = v
	}
}

// wireField and the three below return the compiled node at a child position of
// n, or nil in a stray body, which has none.
func wireField(n *schemaNode, i int) *fieldNode {
	if n == nil || !isRecordKind(n.kind) || i >= len(n.fields) {
		return nil
	}
	return &n.fields[i]
}

func wireItems(n *schemaNode) *schemaNode {
	if n == nil || n.kind != "array" {
		return nil
	}
	return n.items
}

func wireValues(n *schemaNode) *schemaNode {
	if n == nil || n.kind != "map" {
		return nil
	}
	return n.values
}

func wireBranch(n *schemaNode, i int) *schemaNode {
	if n == nil || n.kind != "union" || i >= len(n.branches) {
		return nil
	}
	return n.branches[i]
}

// Known schema keys that are *not* custom properties.
var schemaReservedKeys = map[string]bool{
	"type": true, "name": true, "namespace": true, "doc": true,
	"fields": true, "symbols": true, "items": true, "values": true,
	"size": true, "logicalType": true, "precision": true, "scale": true,
	"aliases": true, "default": true, "order": true,
}

// Known field keys that are *not* custom properties.
var fieldReservedKeys = map[string]bool{
	"name": true, "type": true, "default": true, "doc": true,
	"aliases": true, "order": true,
}

// isRecordKind reports whether typ is a record. "error" is another name for
// one, which SchemaNode.Type keeps as written.
func isRecordKind(typ string) bool {
	return typ == "record" || typ == "error"
}

// isNamedKind reports whether typ is a kind that has a name and can be
// referenced.
func isNamedKind(typ string) bool {
	return typ == "record" || typ == "error" || typ == "enum" || typ == "fixed"
}

// isComplexKind reports whether typ is a kind that an object declares with
// keys of its own: a named kind, an array, or a map.
func isComplexKind(typ string) bool {
	return isNamedKind(typ) || typ == "array" || typ == "map"
}

// reusedKindName reports whether typ names a kind that the spec lets a named
// type reuse as its name: a complex kind or "union".
func reusedKindName(typ string) bool {
	return isComplexKind(typ) || typ == "union"
}

// kindRefShape reports whether n, whose Type is a reusedKindName, has the shape
// of a reference to a type of that name: the bare string "array", which is a
// node with only a Type. No object declares a union, so
// {"type":"union","doc":"x"} is a reference as well.
func kindRefShape(n *SchemaNode) bool {
	if n.Type == "union" {
		return nodeIsNameRefShape(n)
	}
	return nodeCarriesOnlyType(n)
}

// namespaces remembers, for one call, the namespace of each hand-built named
// type that has it in Props and not as a Go string. We marshal each once,
// charging b. A nil namespaces is for a tree that Parse built, whose namespaces
// are strings.
type namespaces struct {
	props map[*SchemaNode]propsNS
	b     *walkBudget
	spent bool // b ran out while we marshaled
}

// propsNS is the string that a "namespace" in Props marshals as, and whether
// it marshals as a string at all.
type propsNS struct {
	ns  string
	str bool
}

func (m *namespaces) fullnameOf(n *SchemaNode) string {
	return m.nameOf(n).fullname()
}

func (m *namespaces) nameOf(n *SchemaNode) nameKey {
	if strings.LastIndexByte(n.Name, '.') >= 0 {
		return splitName(n.Name)
	}
	return nameKey{m.nsOf(n), n.Name}
}

// nsOf returns the namespace Schema writes for n: Namespace, or on a hand-built
// named type with Namespace "", a "namespace" in Props that marshals as a
// string.
func (m *namespaces) nsOf(n *SchemaNode) string {
	if n.Namespace != "" || !isNamedKind(n.Type) {
		return n.Namespace
	}
	switch v := n.Props["namespace"].(type) {
	case nil:
		return ""
	case string:
		return v
	default:
		p, ok := m.props[n]
		if !ok {
			var spent bool
			p.ns, p.str, spent = marshaledString(v, m.b)
			m.spent = m.spent || spent
			if m.props == nil {
				m.props = make(map[*SchemaNode]propsNS)
			}
			m.props[n] = p
		}
		return p.ns
	}
}

// propsString reports whether nsOf reads the "namespace" in the Props of n, a
// named type with Namespace "", as a string, "" included, which a parse takes
// as n's namespace.
func (m *namespaces) propsString(n *SchemaNode) bool {
	switch n.Props["namespace"].(type) {
	case nil:
		return false
	case string:
		return true
	}
	m.nsOf(n)
	return m.props[n].str
}

// marshaledString returns the string that Schema writes for v, a Props value
// that is not a Go string, and whether v marshals as one, as a []byte, a NaN,
// or a type of your own can. We walk v first, charging b, and spent reports
// that b ran out.
func marshaledString(v any, b *walkBudget) (s string, ok, spent bool) {
	v, err := b.takeValue(v, maxSchemaJSONDepth)
	if err != nil {
		return "", false, err == errValueTooWide || err == errValueTooLarge
	}
	out, err := json.Marshal(v)
	if err != nil || jsonNullBody(out) || json.Unmarshal(out, &s) != nil {
		return "", false, false
	}
	return s, true, false
}

// propString returns the string that Schema writes for the Props value v, or ""
// where it writes anything else.
func propString(v any) string {
	switch v := v.(type) {
	case nil:
		return ""
	case string:
		return v
	}
	b := newWalkBudget()
	s, _, _ := marshaledString(v, &b)
	return s
}

func (m *namespaces) scopeIn(n *SchemaNode, enclosing string) string {
	// A named kind opens its own scope, even with the empty name that a
	// WithLaxNames fn can accept. No other kind does.
	if n != nil && isNamedKind(n.Type) {
		return m.nameOf(n).ns
	}
	return enclosing
}

// lookupNameRef returns the definition in table that t references from
// namespace ns, in refKeys order, as on the wire, or nil.
func lookupNameRef(t *SchemaNode, table *nameTable[*SchemaNode], ns string) *SchemaNode {
	if !maybeNameRef(t) {
		return nil
	}
	return table.lookup(t.Type, ns)
}

// maybeNameRef reports whether t.Type can name a type: it is no primitive, and
// is a kind only in the shape of a reference to a type named after it.
func maybeNameRef(t *SchemaNode) bool {
	_, prim := serPrimitive[t.Type]
	return !prim && (!reusedKindName(t.Type) || kindRefShape(t))
}

// collectTreeNames returns, as local, the named types that n's tree defines,
// and as all, those and the ones that toJSONWalk writes from outside the tree
// in place of stamped references. Each has the first definition of each name,
// the tree's own first. twice reports that stamps bring in two definitions of
// one fullname. We add each node we walk to seen.
func collectTreeNames(n *SchemaNode, m *namespaces, seen map[*SchemaNode]bool) (local, all *nameTable[*SchemaNode], twice bool) {
	local = new(nameTable[*SchemaNode])
	var stamps []*SchemaNode
	collectLocalNames(n, m, func(k nameKey, def *SchemaNode) {
		if local.get(k) == nil {
			local.set(k, def)
		}
	}, seen, 0, &stamps)
	var outside *nameTable[*SchemaNode]
	bring := func(k nameKey, def *SchemaNode) {
		prev := outside.get(k)
		twice = twice || prev != nil && prev != def
		outside.set(k, def)
	}
	for i := 0; i < len(stamps); i++ {
		s := stamps[i]
		k := m.nameOf(s.refTarget)
		if k == (nameKey{}) || local.get(k) != nil || !m.stampedRef(s) {
			continue
		}
		if all == nil {
			all, outside = local.clone(), new(nameTable[*SchemaNode])
		}
		if !isNamedKind(s.refTarget.Type) {
			// Where you changed the Type of a definition in a Root tree, the
			// target defines no type, so the walk below does not see its
			// name, and the target can be in n's tree.
			bring(k, s.refTarget)
		}
		collectLocalNames(s.refTarget, m, func(k nameKey, def *SchemaNode) {
			bring(k, def)
			if all.get(k) == nil {
				all.set(k, def)
			}
		}, seen, 0, &stamps)
	}
	if all == nil {
		all = local
	}
	return local, all, twice
}

// collectLocalNames calls define for every named type in n's tree outside stray
// bodies. It runs before the walk's own guards, so it has its own: depth, and
// seen, the nodes walked. seen and stamps are nil for a tree that we built,
// which has no cycle and no stamps. Otherwise we append to stamps each node
// with a stamp whose target we have not walked yet, or whose target defines no
// type, since you changed it.
func collectLocalNames(n *SchemaNode, m *namespaces, define func(k nameKey, def *SchemaNode), seen map[*SchemaNode]bool, depth int, stamps *[]*SchemaNode) {
	if n == nil || depth > maxSchemaJSONDepth || seen[n] {
		return
	}
	if seen != nil {
		seen[n] = true
	}
	if t := n.refTarget; t != nil && stamps != nil && (!seen[t] || !isNamedKind(t.Type)) {
		*stamps = append(*stamps, n)
	}
	if isNamedKind(n.Type) {
		if k := m.nameOf(n); k != (nameKey{}) {
			define(k, n)
		}
	}
	for i, c := 1, n.child(0); c != nil; i, c = i+1, n.child(i) {
		collectLocalNames(c, m, define, seen, depth+1, stamps)
	}
}

// child returns the i'th node that n has directly inside it by n's type, or nil
// past the last one.
func (n *SchemaNode) child(i int) *SchemaNode {
	switch {
	case n.Type == "array" && i == 0:
		return n.Items
	case n.Type == "map" && i == 0:
		return n.Values
	case n.Type == "union" && i < len(n.Branches):
		return &n.Branches[i]
	case isRecordKind(n.Type) && i < len(n.Fields):
		return &n.Fields[i].Type
	}
	return nil
}

// presenceSet has a bit per attribute that a body of the right shape set. On a
// SchemaNode it tells a written zero, such as a doc of "", from an unwritten
// one. A structural key that the kind does not bind stays out of Props if its
// bit is set.
type presenceSet uint16

const (
	presDoc presenceSet = 1 << iota
	presName
	presNamespace
	presAliases
	presSymbols
	presSize
	presFields
	presItems
	presValues
)

func (p presenceSet) has(b presenceSet) bool { return p&b != 0 }

func (p *presenceSet) setIf(cond bool, b presenceSet) {
	if cond {
		*p |= b
	}
}

// strayKeyBit returns the presence bit of k, a structural or naming key, and
// false for any other key.
func strayKeyBit(k string) (presenceSet, bool) {
	switch k {
	case "name":
		return presName, true
	case "namespace":
		return presNamespace, true
	case "aliases":
		return presAliases, true
	case "symbols":
		return presSymbols, true
	case "size":
		return presSize, true
	case "fields":
		return presFields, true
	case "items":
		return presItems, true
	case "values":
		return presValues, true
	}
	return 0, false
}

// nodeCarriesOnlyType reports whether n holds no information beyond its
// Type, so collapsing it to the bare type name (`"int"` rather than
// `{"type":"int"}`) loses nothing. Branches has no JSON key outside a union,
// and EnumDefault is no default without HasEnumDefault, so neither counts.
func nodeCarriesOnlyType(n *SchemaNode) bool {
	return n.present == 0 && n.LogicalType == "" && n.Name == "" && n.Namespace == "" && n.Doc == "" &&
		n.Aliases == nil && n.Symbols == nil && n.Fields == nil && n.Items == nil && n.Values == nil &&
		(n.Branches == nil || n.Type != "union") && n.Size == 0 && !n.HasEnumDefault &&
		n.Precision == 0 && n.Scale == 0 && n.Props == nil
}

// nodeIsNameRefShape reports whether n can be written as a reference, bare or
// with custom properties. We write any other stamped node as it is. Doc,
// Aliases, Namespace, and LogicalType do not count, since we drop them where a
// definition replaces the reference: a definition cannot have a second doc.
func nodeIsNameRefShape(n *SchemaNode) bool {
	return n.Name == "" && len(n.Symbols) == 0 && len(n.Fields) == 0 && n.Items == nil && n.Values == nil &&
		n.Branches == nil && n.Size == 0 && n.EnumDefault == "" && !n.HasEnumDefault &&
		n.Precision == 0 && n.Scale == 0 && !n.present.has(presSize|presItems|presValues)
}

// stampedRef reports whether n is a reference whose stamped definition
// toJSONWalk may write in n's place: the stamp still binds n's Type, and n
// carries nothing beyond what a reference may carry.
func (m *namespaces) stampedRef(n *SchemaNode) bool {
	return m.agrees(n) && nodeIsNameRefShape(n)
}

// agrees reports whether n's refTarget is still the type that n.Type names. The
// stamp survives a struct copy, so where you then edit Type, or edit the
// definition so that it has no fullname, the stamp is stale and we ignore it.
// We look the name up in the stamp's own scope, since an extracted node is in
// the null namespace.
func (m *namespaces) agrees(n *SchemaNode) bool {
	t := n.refTarget
	if t == nil || !maybeNameRef(n) {
		return false
	}
	tk := m.nameOf(t)
	if tk == (nameKey{}) {
		return false
	}
	var keys [2]nameKey
	return slices.Contains(refKeys(&keys, n.Type, n.refNS), tk)
}

// metadataDefault returns a copy of a default that resolveDefault made, as
// [SchemaField.Default] documents it: without the union branches.
func metadataDefault(val any) any {
	return mapTree(val, func(leaf any) any {
		switch leaf := leaf.(type) {
		case json.Number: // of a key that a record does not have
			return normalizeJSONNumber(leaf)
		case []byte:
			return bytes.Clone(leaf)
		case unionDefault:
			return metadataDefault(leaf.val)
		}
		return leaf
	})
}

// decimalConsumesPrecisionScale reports whether the type object is a decimal,
// the one place where "precision" and "scale" are not inert metadata.
func decimalConsumesPrecisionScale(typ, logical string) bool {
	return logical == "decimal" && (typ == "bytes" || typ == "fixed")
}

// reportedLogical returns the LogicalType, Precision, and Scale that
// [Schema.Root] reports for the type object o: the logicalType as written,
// and the precision and scale of a decimal on bytes or fixed.
func reportedLogical(o *aobject) (logical string, precision, scale int) {
	if decimalConsumesPrecisionScale(o.Type, o.Logical) {
		if o.Precision != nil {
			precision = *o.Precision
		}
		if o.Scale != nil {
			scale = *o.Scale
		}
	}
	return o.Logical, precision, scale
}

// OkLogicalType reports whether we encode and decode the node with its
// LogicalType: a logical type the Avro spec defines, on a type the spec
// allows. It is false for an unknown name like Iceberg's "map" and for a
// misplaced one like a "uuid" on fixed[4].
func (n *SchemaNode) OkLogicalType() bool {
	// We ask the parser's own checks, so the answer is the codec's.
	o := n.lift(nil)
	return o.validateLogical() == nil && o.scaleErr == nil && o.Logical != ""
}

// schemaKeyBinds reports whether a type object of the given kind and logical
// type binds reserved key k with value v.
func schemaKeyBinds(k string, v any, typ, logical string) bool {
	switch k {
	case "precision", "scale":
		return decimalConsumesPrecisionScale(typ, logical)
	case "logicalType":
		// A value that is no string can never name a logical type, so it is a
		// custom property, as in Java.
		_, isString := v.(string)
		return isString || propString(v) != ""
	}
	return strayKeyBinds(typ, k)
}

// schemaReservedKeyForObject reports whether key k with value v stays out of
// Props on a type object of kind typ: the kind binds k, or a field carries k as
// written, which needs a body of k's shape. A "default" on any type but an
// enum, and an "order", go to Props, as in Java and fastavro. present has the
// keys that parsed as their shape.
func schemaReservedKeyForObject(k string, v any, typ, logical string, present presenceSet) bool {
	if !schemaReservedKeys[k] {
		return false
	}
	if schemaKeyBinds(k, v, typ, logical) {
		return true
	}
	bit, stray := strayKeyBit(k)
	return stray && present.has(bit)
}
