package avro

import (
	"bytes"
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
	// has beside it. "" means the null
	// namespace, never "inherit", unless the node's own Props hold a string
	// "namespace", which is then the namespace. A child's "" is the null
	// namespace whether its parent's namespace comes from this field or from
	// Props. [SchemaNode.Schema] emits a "namespace":"" escape when a
	// null-namespace type is inside a namespaced scope, so a round trip
	// keeps the distinction. A dotted Name takes precedence over this field.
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
	// number stays json.Number when neither fits: a whole number too large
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
	// replace bytes ourselves before encoding/json runs.
	Props map[string]any

	// refTarget is set only by [Schema.Root], on name-reference nodes, and
	// points at the referenced definition inside the same tree. Schema emits
	// that definition when the converted tree does not define the name
	// itself, which is what lets a node extracted at any depth convert.
	// Hand-built nodes leave it nil, copies carry it, and a node rebuilt
	// field-by-field drops it.
	refTarget *SchemaNode

	// present records which attributes were written, which the fields alone
	// cannot: a doc written as "" or an aliases written as [] is
	// indistinguishable from one nobody wrote. It is unexported because a
	// hand-built node has no empty doc to express. We consult it per
	// attribute, since the authority differs: Apache Avro emits doc when
	// non-null, so an empty doc survives, and aliases when non-empty, so an
	// empty list is dropped. A structural key on a kind that does not bind it
	// survives as written, since nothing else carries it.
	present presenceSet

	// refNS is the namespace scope refTarget was resolved in. We record it
	// alongside the stamp because the two are only meaningful together.
	// Whether Type still names the target is a question about the scope you
	// wrote the reference in, and an extracted node is re-rooted at the null
	// namespace, losing it. Set and read only with refTarget
	// (namespaces.agrees); a nil stamp means the value is unused.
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

	// docSet is the field-level twin of SchemaNode's present: a field's
	// "doc" written as the empty string is a written doc, and Apache Avro
	// emits it.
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
// We return an error for a reference to a type in the null namespace where a
// parse would bind its short name to a type in the namespace around the
// reference. Avro has no other way to name the null-namespace type there.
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
	d := &deduper{
		defined: new(nameTable[*SchemaNode]),
		visited: make(map[*SchemaNode]int),
	}
	budget := newWalkBudget()
	tree := n.toJSONDedup(d, &budget)
	if d.err != nil {
		return nil, d.err
	}
	b, err := marshalSchemaTree(tree)
	if err != nil {
		return nil, fmt.Errorf("avro: marshaling schema node: %w", err)
	}
	return Parse(string(b), opts...)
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

// newExpander runs the passes that decide what clone writes for n, marshaling
// namespaces from Props within b. Where a tree has no node that resolve could
// bind, or two definitions that one name could mean, nothing expands, so we
// skip the passes that decide what does.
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
		if _, prim := serPrimitive[m.Type]; !prim && (!reusedKindName(m.Type) || kindRefShape(m)) && nodeCarriesOnlyType(m) {
			return true
		}
	}
	return false
}

// maxExpandedNodes bounds the node count a fully expanded tree may reach. It
// sits well below [maxSchemaJSONNodes] for two reasons. The unit is heavier: a
// SchemaNode is a few hundred bytes of Go struct where a JSON node is one map
// entry. And the ceiling has to leave a result you can actually hold. It is
// still far above any real schema, whose expanded node count is in the
// hundreds.
const maxExpandedNodes = 1 << 18

// expander carries one ExpandReferences run. markCycles, sizeOf, and clone
// run after the first pass, each over the whole tree, because each needs the
// answer of the one before it: cycles decide which references may be
// followed, that set decides a name's expanded size, and that total decides
// whether anything expands. markCycles and sizeOf remember each node they
// finish, per scope, so a tree that holds one node on many paths costs them
// what it holds, not what it unfolds to. sizeOf walks a node met again on its
// own path only under a name opened since. clone then writes each node once
// per scope as well, so the occurrences of one definition share one copy of
// its body.
//
// We know a name by its definition in table, which is the one that resolve
// returns for every reference to the name.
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

	// nodes and the two slice maps hold what clone has copied, and work holds
	// the slots clone has yet to place. copies holds the struct copies that
	// clone makes once every node is written. lifts holds what liftOnto
	// records.
	nodes    map[expandKey]*SchemaNode
	fields   map[cloneSliceKey[SchemaField]][]SchemaField
	branches map[cloneSliceKey[SchemaNode]][]SchemaNode
	work     []cloneTask
	copies   []cloneCopy
	lifts    map[*SchemaNode]cloneLift // by the definition
}

// cloneLift is the LogicalType, Precision, and Scale that a record field's
// logicalType lifts onto a named type's definition.
type cloneLift struct {
	logical   string
	precision int
	scale     int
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
// to anything. Where toJSONWalk writes the target of n's [Schema.Root] stamp
// (namespaces.stampedRef), the stamp wins, since the target is the type the
// name bound where the name was written, as in Java and fastavro. The tree's
// own definition of the target's fullname, where the tree has one, replaces the
// target. Otherwise the name binds in the table, which collectTreeNames fills
// with the tree's definitions and those that stamps bring in.
// [SchemaNode.Schema] binds in the same order, so the two paths cannot bind one
// reference to different definitions.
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

// markCycles fills x.cyclic with a name from every reference cycle, by DFS
// over the name graph: a reference to a name already open on the path is a
// back edge, and its head goes in the set. Cutting the heads cuts every
// cycle, so the expanded tree is finite.
//
// Opening a name walks the references in its definition's subtree. Definitions
// nest, so one reference is in the subtree of every definition around it, and
// walking each subtree in full costs the nodes times the nesting. But a
// reference has nothing left to do once its name is marked or its walk has
// ended, and we drop it from items then, so each reference is met about twice
// however deep the nesting.
//
// Where a node holds itself, no name cuts the cycle, and we set cut. We set it
// too when the tree is over the ceiling or the depth bound before anything
// expands.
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
	add := func(c *SchemaNode) { nodes = min(nodes+x.list(c, child, depth+1), maxExpandedNodes+1) }
	switch {
	case n.Type == "array":
		add(n.Items)
	case n.Type == "map":
		add(n.Values)
	case isRecordKind(n.Type):
		for j := range n.Fields {
			add(&n.Fields[j].Type)
		}
	case n.Type == "union":
		for j := range n.Branches {
			add(&n.Branches[j])
		}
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
// and opened is the count of onPath when the walk last entered n. When opened
// is the count of onPath now, no name was opened since, and the path stays as
// it was.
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

// leave takes n off the path, back to what enter returned.
func (x *expander) leave(n *SchemaNode, opened int, again bool) {
	if again {
		x.path[n] = opened
	} else {
		delete(x.path, n)
	}
}

// sizeOf reports how many nodes n expands to, counting each occurrence of a
// body, saturating at one past the ceiling so a doubling chain cannot
// overflow the sum. A reference to a cyclic name counts as the one node it
// stays.
func (x *expander) sizeOf(n *SchemaNode, ns string, depth int) int {
	return x.sizeOfFollow(n, ns, depth, true).nodes
}

// expandSize is sizeOf's answer for a node: how many nodes the copy of the
// node holds, and how many levels sizeOf walks down to the deepest one, the
// node's own level included. A reference and its definition are two levels.
type expandSize struct{ nodes, height int }

// sizeOfFollow is sizeOf for a node that clone reaches with follow. We count
// every node clone copies, a body at a stray key included, and read references
// only where clone follows them. A node reached along several paths counts
// once per path, but we walk it once per scope, so where we meet it again, its
// height tells whether the copy nests past the depth bound there. A node met
// again on its own path with no name opened since closes a cycle that no name
// cuts. Both set cut.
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
			// The non-cyclic names form a DAG, so one memo per name is exact
			// and the walk stays linear however many references reach it.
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

// clone copies n's tree. Where follows returns a definition for a reference,
// we write the definition in place of the reference. We write each node once
// per key that cloneKey gives it, and each Fields or Branches slice once per
// cloneSliceKey, so two owners of one slice share its copy. A reference gets a
// struct copy of its definition's copy, and a second slot holding a node gets
// a struct copy of the node's copy. We work from a list rather than recursing,
// so no tree deepens the stack. We carry the hidden Root stamps, as an
// extraction does.
//
// We clear follow for a definition-shaped body sitting at a stray key,
// matching stampNameRefs: the parser binds no names there, so nothing in it is
// a reference. We still copy such a body, we just do not read it for names.
func (x *expander) clone(n *SchemaNode) *SchemaNode {
	// sizeOf met each node once per key, and the first pass met each node
	// once, so the larger count is close to the number of copies, and one
	// allocation holds the list for most trees.
	hint := max(len(x.nodeSizes), len(x.seen))
	x.nodes = make(map[expandKey]*SchemaNode, hint)
	x.work = make([]cloneTask, 0, min(hint, 64))
	root := x.pointer(n, "", true)
	for len(x.work) > 0 {
		t := x.work[len(x.work)-1]
		x.work = x.work[:len(x.work)-1]
		x.place(t)
	}
	// A struct copy whose source is filled by another struct copy must run
	// after that one. A node's own struct copy is queued when the node gets
	// its key, before any struct copy reads from it, so running x.copies in
	// order reads only written sources.
	for _, c := range x.copies {
		*c.dst = *c.src
		if l, ok := x.lifts[c.def]; ok {
			c.dst.LogicalType, c.dst.Precision, c.dst.Scale = l.logical, l.precision, l.scale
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
// copied with. A named type's children read only its own namespace, so a
// definition's copy is the same in every scope, and every reference reaches it
// with scope "" and follow set. Elsewhere the scope matters: an unstamped bare
// name binds against it, so one node under records in two namespaces can bind
// differently under each.
func (x *expander) cloneKey(n *SchemaNode, ns string, follow bool) (expandKey, string, bool) {
	ns, follow = x.scope(ns, follow)
	if isNamedKind(n.Type) && (n.Name != "" || !nodeCarriesOnlyType(n)) {
		ns = ""
	}
	return x.key(n, ns, follow), ns, follow
}

// pointer returns the copy of n for a pointer: Items, Values, the root, or the
// definition a reference follows. When n has no copy yet, we make one and
// queue it to be written.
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

// place writes the copy of t.src at t.dst, or queues a struct copy there of
// the copy t.src has already. We place a slot when we take it from the list,
// so we meet nodes in the order a parse defines them, and a definition gets
// its copy before a reference to it asks for one.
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
	dst.Fields = x.cloneFields(n.Fields, child, follow && isRecordKind(n.Type))
	dst.Branches = x.cloneBranches(n.Branches, child, follow && n.Type == "union")
}

// cloneFields returns the copy of `in` and queues its types, which we copy in
// scope ns with follow.
func (x *expander) cloneFields(in []SchemaField, ns string, follow bool) []SchemaField {
	if len(in) == 0 {
		return in[:0:0]
	}
	ns, follow = x.scope(ns, follow)
	k := cloneSliceKey[SchemaField]{&in[0], len(in), x.table.space(ns), follow}
	if out, ok := x.fields[k]; ok {
		return out
	}
	out := slices.Clip(slices.Clone(in))
	if x.fields == nil {
		x.fields = map[cloneSliceKey[SchemaField]][]SchemaField{}
	}
	x.fields[k] = out
	for i := len(out) - 1; i >= 0; i-- {
		f := &out[i]
		f.Aliases = slices.Clip(slices.Clone(f.Aliases))
		f.Props = maps.Clone(f.Props)
		x.dropFieldLift(f, &in[i].Type, ns, follow)
		if follow {
			x.liftOnto(&in[i])
		}
		x.work = append(x.work, cloneTask{&f.Type, &in[i].Type, ns, follow})
	}
	return out
}

// cloneBranches returns the copy of `in` and queues its nodes, which we copy in
// scope ns with follow.
func (x *expander) cloneBranches(in []SchemaNode, ns string, follow bool) []SchemaNode {
	if len(in) == 0 {
		return in[:0:0]
	}
	ns, follow = x.scope(ns, follow)
	k := cloneSliceKey[SchemaNode]{&in[0], len(in), x.table.space(ns), follow}
	if out, ok := x.branches[k]; ok {
		return out
	}
	out := make([]SchemaNode, len(in))
	if x.branches == nil {
		x.branches = map[cloneSliceKey[SchemaNode]][]SchemaNode{}
	}
	x.branches[k] = out
	for i := len(out) - 1; i >= 0; i-- {
		x.work = append(x.work, cloneTask{&out[i], &in[i], ns, follow})
	}
	return out
}

// dropFieldLift deletes the field-level logicalType, precision, and scale from
// f's Props when the lift targets a definition that clone writes in place of a
// reference. The lift targets the field's type, or its first non-null union
// branch, and never a reference, so the keys did nothing beside the reference,
// and a parse would lift them onto the definition. `in` is f's type in n's
// tree, and ns and follow are what clone copies it with. The copy is not
// written yet, so we read the types it will have from `in`.
func (x *expander) dropFieldLift(f *SchemaField, in *SchemaNode, ns string, follow bool) {
	if l, _ := f.Props["logicalType"].(string); l == "" {
		return
	}
	typeOf := func(n *SchemaNode) string {
		if t := x.follows(n, ns, follow); t != nil {
			return t.Type
		}
		return n.Type
	}
	view := SchemaField{Props: f.Props, Type: SchemaNode{Type: typeOf(in)}}
	if view.Type.Type == "union" && in.Branches != nil {
		view.Type.Branches = make([]SchemaNode, len(in.Branches))
		for i := range in.Branches {
			view.Type.Branches[i].Type = typeOf(&in.Branches[i])
		}
	}
	branch, ok := fieldLiftBranch(&view)
	if !ok || branch >= len(in.Branches) {
		return
	}
	at := in
	if branch >= 0 {
		at = &in.Branches[branch]
	}
	if x.follows(at, ns, follow) != nil {
		delete(f.Props, "logicalType")
		delete(f.Props, "precision")
		delete(f.Props, "scale")
	}
}

// liftOnto records the LogicalType, Precision, and Scale that f's logicalType
// lifts onto a named type's definition in f's type, where that is the
// definition references expand to. clone writes them on each copy of the
// definition that replaces a reference, which has no such field beside it.
func (x *expander) liftOnto(f *SchemaField) {
	branch, ok := fieldLiftBranch(f)
	if !ok || branch >= len(f.Type.Branches) {
		return
	}
	at := &f.Type
	if branch >= 0 {
		at = &f.Type.Branches[branch]
	}
	if !isNamedKind(at.Type) || x.table.get(x.ns.nameOf(at)) != at {
		return
	}
	if l, p, s, ok := liftOnNode(f.Props, at); ok {
		if x.lifts == nil {
			x.lifts = make(map[*SchemaNode]cloneLift)
		}
		x.lifts[at] = cloneLift{l, p, s}
	}
}

// liftOnNode returns the LogicalType, Precision, and Scale that a record field
// with Props fm lifts onto n, the definition in its type. ok is false when it
// lifts nothing.
func liftOnNode(fm map[string]any, n *SchemaNode) (logical string, precision, scale int, ok bool) {
	// The type's top level as Schema writes it, which is all the lift reads.
	view := map[string]any{"type": n.Type, "size": n.Size}
	for k, v := range map[string]any{"logicalType": n.LogicalType, "precision": n.Precision, "scale": n.Scale} {
		if logicalFieldWins(n, k) {
			view[k] = v
		} else if pv, ok := n.Props[k]; ok {
			view[k] = pv
		}
	}
	_, o, ok := fieldLogicalLift(fm, view)
	if !ok {
		return "", 0, 0, false
	}
	logical, precision, scale = reportedLogical(o)
	return logical, precision, scale, true
}

// fieldLiftBranch returns the union branch of f's type that f's logicalType
// lifts onto, or -1 for the type itself; ok is false when f lifts nothing.
func fieldLiftBranch(f *SchemaField) (branch int, ok bool) {
	if l, _ := f.Props["logicalType"].(string); l == "" {
		return 0, false
	}
	// fieldLogicalLift picks the target from the type at each position, so
	// we pass it only the types.
	var view any = map[string]any{"type": f.Type.Type}
	if f.Type.Type == "union" && f.Type.Branches != nil {
		branches := make([]any, len(f.Type.Branches))
		for i := range f.Type.Branches {
			branches[i] = map[string]any{"type": f.Type.Branches[i].Type}
		}
		view = branches
	}
	branch, _, ok = fieldLogicalLift(f.Props, view)
	return branch, ok
}

// liftedLogical returns, as one string, the LogicalType, Precision, and Scale
// that Root reports on def, the JSON of a named-type definition, once the
// record field with attributes fm lifts onto it; nil fm lifts nothing. We
// compare what Root reports rather than the lifted JSON, which can differ for
// the same decimal: an explicit "scale":0, or a precision on a record.
func liftedLogical(fm map[string]any, def any) string {
	m, _ := def.(map[string]any)
	o := logicalCarrier(m)
	if _, t, ok := fieldLogicalLift(fm, def); ok {
		o = t
	}
	l, p, s := reportedLogical(o)
	return fmt.Sprintf("%q/%d/%d", validUTF8(l), p, s) // as Schema writes l
}

// deduper tracks named type definitions during toJSONDedup and records
// conflicting redefinitions. It also detects cycles, which a SchemaNode tree
// can have through Items and Values pointers or through a Fields or Branches
// slice that holds its own owner.
type deduper struct {
	defined *nameTable[*SchemaNode] // the first definition of each name
	err     error                   // first conflict or cycle encountered
	ns      *namespaces             // the namespaces the walk marshals from Props

	// visited holds the nodes on the walk's current path, each with the value
	// of `named` when the walk entered it. `named` counts the named types on
	// that path. An unnamed node met again on its own path closes a cycle,
	// and the cycle has a name to close on only if `named` has grown since.
	visited map[*SchemaNode]int
	named   int

	// localNames holds every named type defined anywhere in the tree, by
	// name, collected up front (collectLocalNames). The refTarget splice
	// consults it so a reference whose definition is present, before or after
	// the reference and forward references included, stays as-written and
	// binds locally on re-parse. Only a reference to a name the tree nowhere
	// defines splices the stamped target in.
	localNames *nameTable[*SchemaNode]

	// allNames holds localNames and every named type that the walk writes
	// from outside the tree in a stamped reference's place
	// (collectTreeNames), each name with its first definition. bindRef and a
	// snapshot bind a reference against it, as a parse of what the walk
	// writes would.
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

	// inferred marks a tree that SchemaFor infers. SchemaFor writes every
	// reference to a namespaced type by its fullname, so a short name inside a
	// namespace names the null-namespace type. The walk returns an error where
	// a parse would bind that name to the namespace's own type, and, as
	// SchemaFor always has, where the tree repeats a null-namespace type there.
	inferred bool

	// snapshot marks the walk behind toJSONShared. It reads localNames, so a
	// node renders as a reference to a kind-named type wherever the dedup walk
	// renders one, and it registers, splices, and compares no named type.
	snapshot bool

	// liftAt is the node that the record field the walk is in lifts its
	// logicalType onto, and liftProps is that field's Props. The conflict check
	// reads both, since a parse applies the lift to that definition only. lifts
	// has the liftProps of each first definition.
	liftAt    *SchemaNode
	liftProps map[string]any
	lifts     map[*SchemaNode]map[string]any

	// nested is set on the snapshot of a repeated definition, and collects
	// the named types inside it. repeats holds them, each with the Props of
	// the field that lifts onto it, until checkRepeats compares each with the
	// definition of its fullname after the walk. checked holds the repeated
	// definitions whose named types are in repeats already.
	nested  *[]repeat
	in      *repeat // the repeat that a snapshot renders, set with nested
	repeats []repeat
	checked map[*SchemaNode]bool

	// orphans holds, by fullname, a definition that only repeated
	// definitions hold, which the walk writes at the first reference to its
	// name. spliced holds each reference the walk replaced with an orphan's
	// definition, and unliftFieldType reads it.
	orphans *nameTable[*SchemaNode]
	spliced map[*SchemaNode]bool

	// home is the namespace that SchemaFor writes the tree in, when the tree's
	// null-namespace types take it. moved holds those that do, and staying
	// counts the definitions around the walk that do not: one in a namespace,
	// and any null-namespace type inside one. Another CustomType's Schema can
	// define a type that this tree names, so whether that type moves is known
	// only once SchemaFor has the whole tree. Inside a definition that stays,
	// we write a reference by short name behind nullMark or nameMark, and
	// standIns.resolve writes it then.
	home    string
	moved   map[string]bool
	staying int

	// nullRefs holds each reference that noteNullRef leaves for
	// checkNullRefs, as its fullname and the namespace around it.
	nullRefs [][2]string

	// standIns has the nodes that SchemaFor puts back after its walk of the
	// whole tree; see standIns.
	standIns *standIns

	// nullErrs holds every null-namespace error the walk meets, so that
	// toJSONDedup defers them all before it walks again.
	nullErrs []nullRefError

	// undecided reports that a snapshot under standIns rendered a union node
	// with no Branches as an empty union, which a type named union that
	// another CustomType defines would make a reference.
	undecided bool

	// deferred holds each null-namespace name from outside the tree whose
	// definition the walk writes where the definition occurs, and not at the
	// first stamped reference to it. The value is the error that writing it
	// at the first reference gave.
	deferred map[string]error
	// behind holds the stamped definition of each reference that the walk
	// writes before the definition that deferred leaves for later.
	behind []repeat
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
// self-contained. The exception is a subtree that needs a reference to a
// null-namespace type inside a namespace where that short name binds the
// namespace's own type, which Schema refuses.
//
// Root re-parses the JSON on each call. Cache the result if you access it
// repeatedly (e.g. in a per-message loop).
func (s *Schema) Root() *SchemaNode {
	raw, err := unmarshalAnyPreservePrecision(s.full)
	if err != nil {
		panic("avro: Schema.Root: invalid stored JSON: " + err.Error())
	}
	// One shape memo for the whole walk: stray bodies nest, so re-validating
	// each subtree once per enclosing level would be O(depth^2). The wire
	// node tree rides alongside so each field default is read from the node
	// the parse validated it against.
	n := nodeFromJSON(raw, "", make(strayShapeMemo), s.node)
	// We stamp each name-reference node with its resolved target so an
	// extracted subtree converts even when the definition lives outside it.
	table := new(nameTable[*SchemaNode])
	collectLocalNames(&n, nil, table.set, nil, 0, nil)
	if !table.empty() {
		var before *nameTable[*SchemaNode]
		if table.shadowed() {
			before = new(nameTable[*SchemaNode])
		}
		stampNameRefs(&n, table, before, "")
	}
	return &n
}

// toJSONDedup renders n with named types deduplicated, charging b: the first
// occurrence of a record, enum, or fixed emits the full definition, later
// ones emit the name as a reference. When checkRepeats finds a name that only
// repeated definitions define, we walk again, charging the same budget. The
// walk reads each map in map order, so where it fails, we walk again with the
// budget restored, in key order, and report the failure that order meets.
func (n *SchemaNode) toJSONDedup(d *deduper, b *walkBudget) any {
	if d.ns == nil {
		d.ns = &namespaces{b: b}
	}
	d.localNames, d.allNames, _ = collectTreeNames(n, d.ns, make(map[*SchemaNode]bool))
	d.shadowed = d.allNames.shadowed()
	saved, fresh := *b, *d
	for {
		tree := n.toJSONWalk(d.visited, d, "", 0, b, false)
		for _, r := range d.behind {
			if d.defined.get(d.ns.nameOf(r.n)) != nil {
				d.repeats = append(d.repeats, r)
			}
		}
		if !d.checkRepeats(b) {
			d.checkNullRefs()
			for _, fn := range slices.Sorted(maps.Keys(d.deferred)) {
				if d.defined.get(splitName(fn)) == nil {
					d.fail(d.deferred[fn])
				}
			}
			// A stamp's definition written at its first reference can leave a
			// later reference to it with no spelling, where the definition it
			// came from is inside another namespace's type. Then we walk again
			// and write it where it occurs, behind a forward reference. If we
			// already do, we write the definition that shadows it where that
			// occurs. We defer every such name a walk meets before we walk
			// again, and each walk charges the same budget.
			var nullRef nullRefError
			if errors.As(d.err, &nullRef) && !b.sortMapKeys {
				deferred := maps.Clone(d.deferred)
				if deferred == nil {
					deferred = make(map[string]error)
				}
				grew := false
				for _, e := range d.nullErrs {
					for _, fn := range []string{e.fn, e.shadow} {
						if d.localNames.get(splitName(fn)) == nil && deferred[fn] == nil {
							deferred[fn], grew = e, true
							break
						}
					}
				}
				if grew {
					*d = fresh
					d.defined, d.visited, d.deferred = new(nameTable[*SchemaNode]), map[*SchemaNode]int{}, deferred
					continue
				}
			}
			if d.err == nil || b.sortMapKeys {
				return tree
			}
			deferred := d.deferred
			*b, *d = saved, fresh
			d.defined, d.visited, d.deferred = new(nameTable[*SchemaNode]), map[*SchemaNode]int{}, deferred
			b.sortMapKeys = true
			continue
		}
		orphans, deferred := d.orphans, d.deferred
		*d = fresh
		d.defined, d.visited, d.orphans, d.deferred = new(nameTable[*SchemaNode]), map[*SchemaNode]int{}, orphans, deferred
	}
}

// jsonSerializableValue returns v with the Avro-JSON shape fixups applied,
// directly or under map[string]any / []any layers; applyJSONFixup documents
// what they are. We deep-copy a container only when a descendant needs
// converting, so the common case allocates nothing and we never mutate your
// SchemaNode storage.
func jsonSerializableValue(v any) any {
	if !needsJSONFixup(v) {
		return v
	}
	return applyJSONFixup(v)
}

func isNegativeZero(f float64) bool {
	return f == 0 && math.Signbit(f)
}

// shortensIntoInt reports whether json writes f, which no int or long can
// have, as a number that one can: float32(1<<31) is 2147483600, so a union
// default of it would move to the int branch. We write the exact value.
func shortensIntoInt(f float32) bool { return f == 1<<31 || f == 1<<63 }

func needsJSONFixup(v any) bool {
	switch tv := v.(type) {
	case float64:
		return math.IsInf(tv, 0) || math.IsNaN(tv) || isNegativeZero(tv)
	case float32:
		return math.IsInf(float64(tv), 0) || math.IsNaN(float64(tv)) || isNegativeZero(float64(tv)) || shortensIntoInt(tv)
	case []byte:
		return true
	case string:
		return !utf8.ValidString(tv)
	case map[string]any:
		for k, val := range tv {
			if !utf8.ValidString(k) || needsJSONFixup(val) {
				return true
			}
		}
	case []any:
		return slices.ContainsFunc(tv, needsJSONFixup)
	case nil, bool, json.Number, int, int32, int64:
	default:
		return needsJSONFixupKind(v)
	}
	return false
}

// validUTF8 replaces each invalid byte of s with U+FFFD. Every string and
// map key we canonicalize goes through it, so the emitter never sees an
// invalid byte and the two encoding/json implementations, which spell the
// replacement differently (v1 as a six-byte escape, v2 as the three raw
// bytes), have nothing left to disagree on. Parse applies the same
// replacement on the way in, so a Root tree never carries one either.
func validUTF8(s string) string {
	return strings.ToValidUTF8(s, string(utf8.RuneError))
}

var jsonMarshalerType = reflect.TypeFor[json.Marshaler]()

// treeValueMarshalOpaque reports whether v defines its own JSON form: a
// MarshalJSON or MarshalText method, or json.Number. The fixups and the
// canonicalizing copies leave such values alone. The assertions use the
// value's own method set, as encoding/json does for an interface-carried
// value.
func treeValueMarshalOpaque(v any) bool {
	switch v.(type) {
	case json.Number, json.Marshaler, encoding.TextMarshaler:
		return true
	}
	return false
}

// canonicalByteSliceKind reports whether t marshals as a raw byte string: a
// uint8-kind slice whose element supplies no marshal of its own. Mirrors
// encoding/json's byte-slice rule, which consults the element's *pointer*
// method set because slice elements are addressable.
func canonicalByteSliceKind(t reflect.Type) bool {
	if t.Kind() != reflect.Slice || t.Elem().Kind() != reflect.Uint8 {
		return false
	}
	p := reflect.PointerTo(t.Elem())
	return !p.Implements(jsonMarshalerType) && !p.Implements(textMarshalerType)
}

// marshalPositionDependent reports whether json marshals a value of type t
// differently in an interface than in place in a slice, in an array, or
// behind a pointer. In place the value is addressable, and json calls a
// method of *t that t lacks only on an addressable value. A struct's fields
// and an array's elements are addressable where the struct or the array is.
// Containers of such values stay opaque rather than canonicalizing into a
// different []any.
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

// canonicalStringKeyMap reports whether t's keys canonicalize to plain strings:
// every string-kind key does, named as mapKeyName names it. A non-string-kind
// key's JSON name comes from its MarshalText or its integer formatting under
// both encoding/json implementations, so those maps stay marshal-opaque
// image-owners and are never rewritten.
func canonicalStringKeyMap(t reflect.Type) bool {
	return t.Key().Kind() == reflect.String
}

// errBadMapKey is mapKeyName's verdict for a key kind with no JSON object
// name: float, bool, complex, array, a struct with no text method, or a nil
// interface.
var errBadMapKey = errors.New("avro: SchemaNode default/property value contains a map whose key type has no JSON object-key form (not a string kind, an integer kind, or a usable encoding.TextMarshaler)")

// mapKeyName returns the JSON object name we give map key k. The budget walk
// charges it and both canonicalizing copies emit it, so the name cannot
// depend on which encoding/json implementation the toolchain ships; v1 (Go
// 1.26) and v2 (Go 1.27) disagree on two arms. A key with a MarshalText
// method is named by that text whatever its kind (v2's rule; v1 skipped the
// method for string kinds). A nil pointer key is named "" without calling
// the method. A string kind is its raw string and an integer kind its
// decimal. Everything else has no name: a float has no single text form, so
// we keep v1's refusal where v2 formats one, and a nil interface key errors
// where encoding/json panics. The name comes back as written; the copies
// replace invalid UTF-8 in it.
func mapKeyName(k reflect.Value) (string, error) {
	if k.CanInterface() {
		if tm, ok := k.Interface().(encoding.TextMarshaler); ok {
			if k.Kind() == reflect.Pointer && k.IsNil() {
				return "", nil
			}
			out, err := tm.MarshalText()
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

// needsJSONFixupKind extends fixup detection to caller-typed values by
// reflect kind, so a named []byte or named float behaves like its canonical
// twin. Marshal-opaque values are exempt. The value-preserving fixups
// (+/-Inf, -0.0) apply to named float kinds, but the type-changing NaN to
// "NaN" stays canonical-only, so a named float NaN keeps json.Marshal's
// unsupported-value error.
func needsJSONFixupKind(v any) bool {
	if treeValueMarshalOpaque(v) {
		return false
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Float64, reflect.Float32:
		f := rv.Float()
		return math.IsInf(f, 0) || isNegativeZero(f)
	case reflect.String:
		return !utf8.ValidString(rv.String())
	case reflect.Slice:
		if canonicalByteSliceKind(rv.Type()) {
			return true
		}
		fallthrough
	case reflect.Array:
		if marshalPositionDependent(rv.Type().Elem()) {
			return false
		}
		for i := range rv.Len() {
			if needsJSONFixup(rv.Index(i).Interface()) {
				return true
			}
		}
	case reflect.Map:
		if !canonicalStringKeyMap(rv.Type()) {
			return false
		}
		// Only the copy honors a MarshalText on the key type, so such a map
		// always rebuilds. Left to json.Marshal, the name would depend on
		// the toolchain.
		if rv.Type().Key().Implements(textMarshalerType) {
			return true
		}
		for it := rv.MapRange(); it.Next(); {
			if !utf8.ValidString(it.Key().String()) || needsJSONFixup(it.Value().Interface()) {
				return true
			}
		}
	case reflect.Pointer, reflect.Interface:
		if rv.IsNil() || rv.Kind() == reflect.Pointer && marshalPositionDependent(rv.Type().Elem()) {
			return false
		}
		return needsJSONFixup(rv.Elem().Interface())
	}
	return false
}

// applyJSONFixup converts the four values encoding/json cannot round-trip
// through an Avro schema:
//
//   - +/-Inf becomes json.Number("1e1000") or "-1e1000", which re-parses to
//     Inf through parseFloatAcceptOverflow; Go's encoder rejects Inf outright.
//   - NaN becomes the string "NaN", since JSON has no NaN literal. Re-parse
//     restores NaN only for a float/double Default; in Props the string stays
//     a string.
//   - -0.0 becomes json.Number("-0.0"). Marshal renders "-0", integer syntax
//     that re-parses as +0 and flips the rebuilt default's sign.
//   - []byte becomes a codepoint-per-byte string. Marshal would base64 it and
//     the Avro parser would read the base64 text back as raw bytes.
func applyJSONFixup(v any) any {
	switch tv := v.(type) {
	case float64:
		if math.IsInf(tv, 1) {
			return json.Number("1e1000")
		}
		if math.IsInf(tv, -1) {
			return json.Number("-1e1000")
		}
		if math.IsNaN(tv) {
			return "NaN"
		}
		if isNegativeZero(tv) {
			return json.Number("-0.0")
		}
		return tv
	case float32:
		if math.IsInf(float64(tv), 1) {
			return json.Number("1e1000")
		}
		if math.IsInf(float64(tv), -1) {
			return json.Number("-1e1000")
		}
		if math.IsNaN(float64(tv)) {
			return "NaN"
		}
		if isNegativeZero(float64(tv)) {
			return json.Number("-0.0")
		}
		if shortensIntoInt(tv) {
			return float64(tv)
		}
		return tv
	case []byte:
		return bytesToAvroJSONString(tv)
	case string:
		return validUTF8(tv)
	case map[string]any:
		out := make(map[string]any, len(tv))
		for k, val := range tv {
			out[validUTF8(k)] = applyJSONFixup(val)
		}
		return out
	case []any:
		out := make([]any, len(tv))
		for i, val := range tv {
			out[i] = applyJSONFixup(val)
		}
		return out
	}
	return applyJSONFixupKind(v)
}

// applyJSONFixupKind is needsJSONFixupKind's conversion twin: it rebuilds the
// caller-typed value in canonical shape with the same fixups the exact-type
// arms apply, and leaves marshal-opaque values and the no-canonical-twin
// residuals untouched. A named float NaN falls through un-fixed
// (needsJSONFixupKind never selects it) so the marshal error stays loud.
func applyJSONFixupKind(v any) any {
	if v == nil || treeValueMarshalOpaque(v) {
		return v
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Float64, reflect.Float32:
		f := rv.Float()
		switch {
		case math.IsInf(f, 1):
			return json.Number("1e1000")
		case math.IsInf(f, -1):
			return json.Number("-1e1000")
		case isNegativeZero(f):
			return json.Number("-0.0")
		}
		return v
	case reflect.String:
		return validUTF8(rv.String())
	case reflect.Slice:
		if canonicalByteSliceKind(rv.Type()) {
			b := make([]byte, rv.Len())
			for i := range b {
				b[i] = byte(rv.Index(i).Uint())
			}
			return bytesToAvroJSONString(b)
		}
		fallthrough
	case reflect.Array:
		if marshalPositionDependent(rv.Type().Elem()) {
			return v
		}
		out := make([]any, rv.Len())
		for i := range out {
			out[i] = applyJSONFixup(rv.Index(i).Interface())
		}
		return out
	case reflect.Map:
		if !canonicalStringKeyMap(rv.Type()) {
			return v
		}
		out := make(map[string]any, rv.Len())
		for it := rv.MapRange(); it.Next(); {
			name, err := mapKeyName(it.Key())
			if err != nil {
				// valueWalkLimit runs first and refuses every key it
				// cannot name, so an error here comes from a MarshalText
				// that failed on this later call. We keep the map as it is.
				return v
			}
			out[validUTF8(name)] = applyJSONFixup(it.Value().Interface())
		}
		return out
	case reflect.Pointer, reflect.Interface:
		if rv.IsNil() {
			return nil
		}
		if rv.Kind() == reflect.Pointer && marshalPositionDependent(rv.Type().Elem()) {
			return v
		}
		return applyJSONFixup(rv.Elem().Interface())
	}
	return v
}

// maxSchemaJSONNodes bounds the count of JSON nodes one SchemaNode-to-JSON
// walk emits; walkBudget explains why counting is necessary. Far above any
// real schema's node count, so a usable tree is never rejected.
const maxSchemaJSONNodes = 1 << 20

// maxSchemaJSONBytes bounds the total size of scalar payload one walk emits;
// see walkBudget. Far above any real schema's serialized size.
const maxSchemaJSONBytes = 1 << 26

// walkBudget is the per-walk resource budget threaded through toJSONWalk and
// valueWalkLimit. Both axes decrement across the whole walk, structural
// nodes and Props values and Defaults alike. Neither is redundant with the
// depth bound: nodes counts emitted JSON nodes, since a shared-reference
// DAG is tiny in memory yet fans out exponentially when serialized; bytes
// counts emitted scalar payload, since K nodes sharing one L-byte string are
// O(K+L) in memory and K*L in the output. An over-budget walk stops with a
// clean error rather than hanging.
type walkBudget struct {
	nodes int
	bytes int
	// keyErr carries the map-key error behind a valueWalkBadMapKey verdict:
	// a key kind with no JSON name, a MarshalText that failed, or two keys
	// of one map that would share a name.
	keyErr error

	// sortMapKeys has valueWalkLimit and toJSONWalk read each map in key order
	// rather than in map order. toJSONDedup sets it to walk again where a walk
	// fails, so the failure does not depend on map order, except between keys
	// that print alike.
	sortMapKeys bool
}

func newWalkBudget() walkBudget {
	return walkBudget{nodes: maxSchemaJSONNodes, bytes: maxSchemaJSONBytes}
}

// takeNode charges one emitted node, reporting false when the node budget is
// already exhausted (this path never drives it below zero).
func (b *walkBudget) takeNode() bool {
	if b.nodes <= 0 {
		return false
	}
	b.nodes--
	return true
}

// takeNodes charges n emitted nodes (a slice's elements). When n exceeds the
// remainder the budget is driven to zero and false is reported, so the caller
// truncates rather than handing json.Marshal a giant array.
func (b *walkBudget) takeNodes(n int) bool {
	if n > b.nodes {
		b.nodes = 0
		return false
	}
	b.nodes -= n
	return true
}

// takeBytes charges n emitted payload bytes. Over-budget drives it negative,
// so toJSONWalk's top-of-call check and valueWalkLimit both observe
// exhaustion, and reports false, keeping the payload away from json.Marshal.
func (b *walkBudget) takeBytes(n int) bool {
	if n > b.bytes {
		b.bytes = -1
		return false
	}
	b.bytes -= n
	return true
}

// emitString charges a structural scalar string's escaped bytes, the same
// charge the value walk makes for a string, and returns it for emission with
// any invalid UTF-8 replaced (validUTF8), or "" (recording the over-budget
// error) when the byte budget is exhausted, so json.Marshal never copies a
// payload past the bound.
func (b *walkBudget) emitString(d *deduper, s string) string {
	if b.takeBytes(jsonEscapedLen(s, b.bytes)) {
		return validUTF8(s)
	}
	d.fail(errSchemaTreeBytes())
	return ""
}

// emitStrings charges a structural []string payload against both budgets and
// returns it, or an empty slice, recording the over-budget error, when
// either is exhausted. The truncation is deterministic so the dedup conflict
// comparison stays meaningful.
func (b *walkBudget) emitStrings(d *deduper, ss []string) []string {
	if !b.takeNodes(len(ss)) {
		d.fail(errSchemaTreeNodes())
		return []string{}
	}
	total := 0
	for _, s := range ss {
		total += jsonEscapedLen(s, b.bytes)
		if total > b.bytes {
			break
		}
	}
	if !b.takeBytes(total) {
		d.fail(errSchemaTreeBytes())
		return []string{}
	}
	// Your slice comes back as is unless an element carries invalid UTF-8,
	// in which case we hand back a replaced copy rather than write into it.
	for i, s := range ss {
		if utf8.ValidString(s) {
			continue
		}
		out := make([]string, len(ss))
		copy(out, ss[:i])
		for j := i; j < len(ss); j++ {
			out[j] = validUTF8(ss[j])
		}
		return out
	}
	return ss
}

// fail records err as the deduper's first error, and never overwrites an
// earlier error.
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

// valueWalkLimit result codes.
const (
	valueWalkOK        = iota // safe to hand to jsonSerializableValue / json.Marshal
	valueWalkTooDeep          // nests past the depth budget (stack-overflow risk)
	valueWalkTooWide          // expands to too many nodes (fan-out / json.Marshal cost)
	valueWalkTooLarge         // expands to too many payload bytes (json.Marshal output size)
	valueWalkBadMapKey        // a map key json.Marshal's key resolver cannot name
)

// marshalEmitLen reports how many bytes json.Marshal will emit for a value
// that defines its own JSON form, checking json.Marshaler then
// encoding.TextMarshaler in json.Marshal's order. json.Number is not here:
// the String arm charges it by content. Measuring costs one call to the
// caller's method, charged and dropped. A method returning an error is left
// uncharged, since json.Marshal will return that same error.
func marshalEmitLen(rv reflect.Value, limit int) (int, bool) {
	if !rv.IsValid() || !rv.CanInterface() {
		return 0, false
	}
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface:
		if rv.IsNil() {
			return 0, false // json.Marshal emits "null" without calling the method
		}
	}
	switch m := rv.Interface().(type) {
	case json.Marshaler:
		out, err := m.MarshalJSON()
		if err != nil {
			return 0, false
		}
		return compactedEmitLen(out, limit), true
	case encoding.TextMarshaler:
		out, err := m.MarshalText()
		if err != nil {
			return 0, false
		}
		// Emitted as a quoted JSON string, through the same escaper.
		return jsonEscapedLenBytes(out, limit) + 2, true
	}
	return 0, false
}

// jsonInvalidUTF8EmitLen is what marshalSchemaTree writes for one invalid
// UTF-8 byte in a string it receives uncanonicalized: a struct field, or text
// a marshaler returned. v1 encoding/json writes a six-byte escape; v2, the
// default from Go 1.27, writes the three raw bytes of U+FFFD. We measure it
// once so a toolchain that changes the spelling moves the charge with it.
var jsonInvalidUTF8EmitLen = func() int {
	out, err := marshalSchemaTree(string([]byte{0x80}))
	if err != nil || len(out) < 2 {
		return 6 // the larger spelling, should an emitter ever refuse the byte
	}
	return len(out) - 2 // minus the quotes
}()

// marshalSchemaTree is our one call that turns a rendered schema tree into
// bytes. The walk budget charges against exactly this emitter's escaping, and
// the census differential derives its expectation from it. A change here (an
// Encoder with SetEscapeHTML(false), say) therefore moves the charge and the
// check that proves the charge together, instead of silently parting them.
func marshalSchemaTree(tree any) ([]byte, error) { return json.Marshal(tree) }

// asciiEscapedLen is the emitted length of one byte below utf8.RuneSelf.
// Escaping is byte-local there, since a byte's cost never depends on its
// neighbours. This table plus the multi-byte arms below is therefore a complete
// description of the emitter's string output, and checking all 256 values is a
// domain proof rather than a sample.
func asciiEscapedLen(b byte) int {
	switch b {
	case '\\', '"', '\b', '\f', '\n', '\r', '\t':
		return 2 // two-character escape
	case '<', '>', '&':
		return 6 // < and friends: the emitter escapes HTML
	}
	if b < 0x20 {
		return 6 // \u00XX
	}
	return 1
}

// asciiEscapedLens is asciiEscapedLen as a table. It has 256 entries so that
// indexing by any byte needs no bounds check.
var asciiEscapedLens = func() (t [256]uint8) {
	for b := range utf8.RuneSelf {
		t[b] = uint8(asciiEscapedLen(byte(b)))
	}
	return t
}()

// jsonEscapedLen reports how many bytes the emitter writes for s's content
// between the quotes, stopping once the running total passes limit. We
// count rather than emit, since emitting would allocate the image the budget
// exists to prevent, which is why the escape rules are restated here. The
// early exit bounds the scan by the budget rather than the input.
func jsonEscapedLen(s string, limit int) int {
	n := 0
	for i := 0; i < len(s); {
		if s[i] < utf8.RuneSelf {
			// An ASCII byte costs at most 6, so a run this long passes limit
			// by at most one byte's cost, and we check limit once per run
			// rather than once per byte.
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

// jsonEscapedLenBytes is jsonEscapedLen over a byte slice, for text a
// TextMarshaler returned (the emitter runs it through the same escaper).
// The count only reads, so a string view of the bytes is safe.
func jsonEscapedLenBytes(s []byte, limit int) int {
	return jsonEscapedLen(unsafe.String(unsafe.SliceData(s), len(s)), limit)
}

// avroCodepointEscapedLen is the emitted length of a byte slice that the JSON
// fixup renders as the Avro codepoint string. Byte v becomes U+00v, so a byte
// at or above 0x80 costs the two bytes of its UTF-8 form and everything below
// costs what the ASCII table says. We charge the value's json-facing image
// rather than its Go shape: a []byte never reaches the emitter as a byte slice.
func avroCodepointEscapedLen(rv reflect.Value, limit int) int {
	n := 0
	for i := range rv.Len() {
		if b := byte(rv.Index(i).Uint()); b < utf8.RuneSelf {
			n += asciiEscapedLen(b)
		} else {
			n += 2
		}
		if n > limit {
			return n
		}
	}
	return n
}

// compactedEmitLen upper-bounds what the emitter writes for JSON a
// json.Marshaler returned. That output is re-scanned by encoding/json's
// compactor, which escapes <, > and & (one byte becoming six) and U+2028 /
// U+2029 (three becoming six), and drops insignificant whitespace. We count
// only the growth: ignoring the shrinkage over-charges slightly, which is
// the safe direction for a cap, and it avoids re-running a JSON scanner.
func compactedEmitLen(out []byte, limit int) int {
	n := len(out)
	for i := 0; i < len(out); i++ {
		switch c := out[i]; {
		case c == '<' || c == '>' || c == '&':
			n += 5
		case c == 0xE2 && i+2 < len(out) && out[i+1] == 0x80 && out[i+2]&^1 == 0xA8:
			n += 3
		}
		if n > limit {
			return n
		}
	}
	return n
}

// valueWalkLimit walks an arbitrary Props value or SchemaField.Default the
// way json.Marshal will, returning a non-OK code when it is unsafe to
// serialize. Three limits apply: depth, since nested far enough the fixup
// walk or json.Marshal overflows the stack uncatchably; expansion (b.nodes),
// since a value sharing a sub-value across sibling paths fans out into a
// 2^depth tree, and decrementing per node also terminates the walk on a
// cyclic Go type; and payload size (b.bytes), since huge or widely shared
// leaves are small in memory yet expand in the output. We mirror what
// json.Marshal recurses into, not only the shapes Root produces, since a
// hand-built node can store any Go value.
func valueWalkLimit(rv reflect.Value, depthLeft int, b *walkBudget) int {
	if depthLeft < 0 {
		return valueWalkTooDeep
	}
	if b.bytes < 0 {
		return valueWalkTooLarge
	}
	if !b.takeNode() {
		return valueWalkTooWide
	}
	// json.Marshal never walks a value carrying its own MarshalJSON /
	// MarshalText: the method's return is the emission. Recursing here would
	// charge the Go shape while json emits something else entirely (an empty
	// struct whose MarshalJSON returns a megabyte charges one node, no bytes).
	// Charge what the method emits and stop, mirroring json's own dispatch.
	// Charging reads the output and discards it, so rendering is unchanged.
	if n, ok := marshalEmitLen(rv, b.bytes); ok {
		if !b.takeBytes(n) {
			return valueWalkTooLarge
		}
		return valueWalkOK
	}
	switch rv.Kind() {
	case reflect.Interface, reflect.Pointer:
		if rv.IsNil() {
			return valueWalkOK
		}
		// JSON writes neither as a bracket. A pointer charges a level so that
		// a cycle of pointers ends, and an interface holds no interface, so
		// the value inside charges what it writes.
		if rv.Kind() == reflect.Interface {
			return valueWalkLimit(rv.Elem(), depthLeft, b)
		}
		return valueWalkLimit(rv.Elem(), depthLeft-1, b)
	case reflect.Map:
		var keys []reflect.Value // nil walks the map in map order
		if b.sortMapKeys {
			// We sort keys by how they print. Keys that print alike, such
			// as two NaNs, keep map order, and pointers print as their
			// address, which can differ between runs.
			keys = rv.MapKeys()
			type printedKey struct {
				print string
				key   reflect.Value
			}
			printed := make([]printedKey, len(keys))
			for i, k := range keys {
				printed[i] = printedKey{fmt.Sprintf("%T:%#v", k.Interface(), k.Interface()), k}
			}
			slices.SortFunc(printed, func(x, y printedKey) int { return strings.Compare(x.print, y.print) })
			for i, p := range printed {
				keys[i] = p.key
			}
		}
		return valueWalkMap(rv, keys, depthLeft, b)
	case reflect.Slice, reflect.Array:
		if canonicalByteSliceKind(rv.Type()) || (rv.Kind() == reflect.Array && rv.Type().Elem().Kind() == reflect.Uint8) {
			// The JSON fixup renders these as the Avro codepoint string, so
			// that is the image we charge, not the Go length. The gate is the
			// fixup's own predicate. A byte slice whose element type carries
			// a marshaler (which the fixup declines to rewrite, and json
			// emits as an array) falls through to the walk below instead of
			// being charged as a scalar it never becomes.
			if !b.takeBytes(avroCodepointEscapedLen(rv, b.bytes)) {
				return valueWalkTooLarge
			}
			return valueWalkOK
		}
		for i := 0; i < rv.Len(); i++ {
			if r := valueWalkLimit(rv.Index(i), depthLeft-1, b); r != valueWalkOK {
				return r
			}
		}
	case reflect.Struct:
		t := rv.Type()
		for i := 0; i < rv.NumField(); i++ {
			if !t.Field(i).IsExported() {
				continue // json.Marshal skips unexported fields
			}
			// json.Marshal emits the field name (or json tag) as an object key.
			if !b.takeBytes(len(t.Field(i).Name)) {
				return valueWalkTooLarge
			}
			if r := valueWalkLimit(rv.Field(i), depthLeft-1, b); r != valueWalkOK {
				return r
			}
		}
	case reflect.String:
		// string and json.Number (type Number string): charge what the
		// emitter writes, which is the escaped form. A control byte costs
		// six output bytes, and the emitter escapes HTML.
		if !b.takeBytes(jsonEscapedLen(rv.String(), b.bytes)) {
			return valueWalkTooLarge
		}
	}
	return valueWalkOK
}

// valueWalkMap is valueWalkLimit for the map rv, in the order of keys, or in
// map order when keys is nil.
//
// We name every key ourselves (mapKeyName), so a key we cannot name is
// refused here rather than forwarded to encoding/json, and two keys that would
// share one object name are refused rather than collapsed. Distinct Go keys
// can share a name only through MarshalText, an interface key's dynamic types,
// or invalid UTF-8 becoming U+FFFD, so in map order we track names for the
// first two shapes only and check the third in a second pass only when a key
// was invalid. With keys, we track every name, so that we report a shared name
// where the order meets it.
func valueWalkMap(rv reflect.Value, keys []reflect.Value, depthLeft int, b *walkBudget) int {
	keyT := rv.Type().Key()
	track := rv.Len() > 1 && (keys != nil || keyT.Kind() == reflect.Interface || keyT.Implements(textMarshalerType))
	var seen map[string]struct{}
	invalid := false
	iter := rv.MapRange()
	for i := 0; ; i++ {
		var k, v reflect.Value
		if keys == nil {
			if !iter.Next() {
				break
			}
			k, v = iter.Key(), iter.Value()
		} else {
			if i == len(keys) {
				break
			}
			k, v = keys[i], rv.MapIndex(keys[i])
		}
		name, err := mapKeyName(k)
		if err != nil {
			b.keyErr = err
			return valueWalkBadMapKey
		}
		if !b.takeBytes(jsonEscapedLen(name, b.bytes)) {
			return valueWalkTooLarge
		}
		if track {
			if seen == nil {
				seen = make(map[string]struct{}, rv.Len())
			}
			if r := b.noteMapKeyName(seen, validUTF8(name)); r != valueWalkOK {
				return r
			}
		} else if !utf8.ValidString(name) {
			invalid = true
		}
		if r := valueWalkLimit(v, depthLeft-1, b); r != valueWalkOK {
			return r
		}
	}
	if invalid && rv.Len() > 1 {
		// Only a string-kind key can be invalid, and without a method its
		// name is the key itself.
		seen = make(map[string]struct{}, rv.Len())
		for _, k := range rv.MapKeys() {
			if r := b.noteMapKeyName(seen, validUTF8(k.String())); r != valueWalkOK {
				return r
			}
		}
	}
	return valueWalkOK
}

// noteMapKeyName records one emitted map key name in seen, refusing a repeat.
func (b *walkBudget) noteMapKeyName(seen map[string]struct{}, name string) int {
	if _, dup := seen[name]; dup {
		b.keyErr = fmt.Errorf("avro: SchemaNode default/property value contains a map with two keys that share the JSON object name %q", name)
		return valueWalkBadMapKey
	}
	seen[name] = struct{}{}
	return valueWalkOK
}

// boundedSerializableValue applies jsonSerializableValue to a Props value or
// SchemaField.Default after bounding it through valueWalkLimit. depth is the
// structural nesting toJSONWalk has already accrued, so the value may add at
// most maxSchemaJSONDepth-depth further levels. Exceeding any bound records the
// error on d, so [SchemaNode.Schema] returns it, and truncates the value to
// nil, matching toJSONWalk's own over-limit handling.
func boundedSerializableValue(d *deduper, depth int, b *walkBudget, v any) any {
	r := valueWalkLimit(reflect.ValueOf(v), maxSchemaJSONDepth-depth, b)
	switch r {
	case valueWalkTooDeep:
		d.fail(fmt.Errorf("avro: SchemaNode default/property value nests deeper than the supported limit (%d)", maxSchemaJSONDepth))
		return nil
	case valueWalkTooWide:
		d.fail(fmt.Errorf("avro: SchemaNode default/property value expands to more than the supported %d nodes, enum symbols, aliases, and default and property values together in its tree", maxSchemaJSONNodes))
		return nil
	case valueWalkTooLarge:
		d.fail(fmt.Errorf("avro: SchemaNode default/property value expands to more than the supported %d bytes", maxSchemaJSONBytes))
		return nil
	case valueWalkBadMapKey:
		err := b.keyErr
		if err == nil {
			err = errBadMapKey
		}
		b.keyErr = nil
		d.fail(err)
		return nil
	}
	return jsonSerializableValue(v)
}

// toJSONShared renders r.n, a named type's definition, for compareRepeat,
// charging the shared budget. A named type inside r.n renders as its fullname,
// and a reference as the fullname it binds, so the rendering holds r.n's own
// attributes and costs what they hold. With nested non-nil, we append to it
// each named type inside r.n, and each definition outside the tree that a
// reference in r.n names. On exhaustion the caller reports over-budget rather
// than a spurious conflict, since asymmetric truncation could make identical
// bodies compare unequal.
func (r repeat) toJSONShared(d *deduper, b *walkBudget, nested *[]repeat) (any, bool) {
	snap := &deduper{localNames: d.localNames, allNames: d.allNames, shadowed: d.shadowed, snapshot: true, nested: nested, in: &r, standIns: d.standIns, ns: d.ns}
	out := r.n.toJSONWalk(make(map[*SchemaNode]int), snap, "", 0, b, false)
	if snap.err != nil {
		d.fail(snap.err)
	}
	return out, snap.undecided
}

// compareRepeat compares r.n, a definition of a fullname that prev defined
// first, with prev, and records the first conflict on d. The named types
// inside r.n, and the definitions outside the tree that its references name,
// go on d.repeats, and checkRepeats compares each with the definition we
// write. We queue a node's named types once, so value copies that share
// their subtrees cost what they hold. A field's logicalType applies only to
// the definition we emit, so two copies also differ when their fields' lifts
// leave different logical types on them.
func (d *deduper) compareRepeat(prev *SchemaNode, r repeat, b *walkBudget) {
	prevLift := d.lifts[prev]
	if r.lift == nil && prevLift == nil && (prev == r.n || d.checked[r.n] || sameStorage(prev, r.n)) {
		return
	}
	var nested *[]repeat
	if prev != r.n && !d.checked[r.n] {
		if d.checked == nil {
			d.checked = make(map[*SchemaNode]bool)
		}
		d.checked[r.n] = true
		nested = &d.repeats
	}
	curJ, undecided := r.toJSONShared(d, b, nested)
	prevJ := curJ
	if prev != r.n {
		var prevUndecided bool
		prevJ, prevUndecided = repeat{n: prev}.toJSONShared(d, b, nil)
		undecided = undecided || prevUndecided
	}
	cur, _ := json.Marshal(d.withoutSetLogical(r.n, curJ, b))
	prevB, _ := json.Marshal(d.withoutSetLogical(prev, prevJ, b))
	switch {
	case b.nodes <= 0:
		d.fail(errSchemaTreeNodes())
	case b.bytes < 0:
		d.fail(errSchemaTreeBytes())
	case string(cur) != string(prevB) || liftedLogical(r.lift, curJ) != liftedLogical(prevLift, prevJ):
		d.fail(conflictError(d.ns.fullnameOf(prev)))
	case undecided:
		d.standIns.pending = append(d.standIns.pending, pendingRepeat{prev, prevLift, r})
	}
}

// sameStorage reports whether a and b hold the same slices, maps, and
// pointers, and equal values in every other field, as struct copies of one
// node do, so they render alike and compareRepeat need not render them.
// ExpandReferences writes each occurrence of a definition as such a copy.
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

// withoutSetLogical returns j, the snapshot of n, without its logicalType key,
// and the precision and scale keys a decimal consumes, where n's Props does
// not hold the key. compareRepeat compares those through liftedLogical, since
// a field's lift can give one copy the logical type that another copy sets,
// as ExpandReferences' copy of a lifted definition does. A precision or scale
// that no decimal consumes stays, since liftedLogical does not compare it.
// Where Props does hold the key and a field of n won over it, the copy has the
// value in Props, unless json cannot write that value. Then the copy has the
// field's value, which is what Schema writes.
func (d *deduper) withoutSetLogical(n *SchemaNode, j any, b *walkBudget) any {
	m, ok := j.(map[string]any)
	if !ok {
		return j
	}
	typ, _ := m["type"].(string)
	logical, _ := m["logicalType"].(string)
	var out map[string]any
	for _, k := range [...]string{"logicalType", "precision", "scale"} {
		if _, set := m[k]; !set || k != "logicalType" && !decimalConsumesPrecisionScale(typ, logical) {
			continue
		}
		written, ok := n.Props[k]
		if !ok || logicalFieldWins(n, k) {
			if out == nil {
				out = maps.Clone(m)
			}
			delete(out, k)
			if ok {
				// A scratch deduper takes the value's error, since we never
				// write a value that a field wins over.
				var scratch deduper
				out[k] = boundedSerializableValue(&scratch, 0, b, written)
				if scratch.err != nil {
					out[k] = m[k]
				}
			}
		}
	}
	if out == nil {
		return j
	}
	return out
}

// noteNullRef checks a reference to fn written as ref inside namespace ns, when
// fn is in the null namespace and ref is a short name. Avro has no way to name
// the null namespace from inside another. A parse binds ref to ns's own type of
// that name if the walk wrote one before the reference, and we return an error
// for that reference. A reference written before fn's definition binds once the
// parse has read every definition, so checkNullRefs checks it after the walk.
func (d *deduper) noteNullRef(fn, ref, ns string) {
	if ns == "" || strings.Contains(fn, ".") || strings.Contains(ref, ".") {
		return
	}
	shadowed := d.defined.get(nameKey{ns, fn}) != nil
	if shadowed && d.home == "" {
		d.failNullRef(fn, ns, nameKey{ns, fn}.fullname())
	} else if shadowed || d.defined.get(nameKey{"", fn}) == nil {
		d.nullRefs = append(d.nullRefs, [2]string{fn, ns})
	}
}

// nullMark starts a reference by short name to a null-namespace type that the
// tree defines; see deduper.home. nameMark starts one to a name the tree does
// not define, which binds as a parse of the whole tree binds it. dotMark
// starts a reference written ".N", which names the null-namespace N from any
// namespace. standIns.resolve writes the fullname that N moves to, or the
// reference as written. No name starts with a mark, since a parse accepts no
// NUL there, and markNull marks a reference that starts with NUL, so that
// resolve writes it back as it was.
const (
	nullMark = "\x00null:"
	nameMark = "\x00name:"
	dotMark  = "\x00.null:"
)

// markNull returns how we write the reference ref where the walk is.
func (d *deduper) markNull(ref string) string {
	switch {
	case d.home == "":
		return ref
	case strings.LastIndexByte(ref, '.') == 0:
		return dotMark + ref[1:]
	case d.staying > 0 && !strings.Contains(ref, "."), strings.HasPrefix(ref, "\x00"):
		if d.allNames.get(nameKey{"", ref}) != nil {
			return nullMark + ref
		}
		return nameMark + ref
	}
	return ref
}

// resolve writes each reference in n's tree that markNull marked, once n is
// the whole tree that SchemaFor infers. A null-namespace type N moved to home
// if the tree defines home.N and no CustomType's Schema defines home.N itself,
// and then a reference to N names home.N.
func (s *standIns) resolve(n *SchemaNode, m *namespaces) {
	if s == nil || s.home == "" {
		return
	}
	names := new(nameTable[*SchemaNode])
	collectLocalNames(n, m, names.set, nil, 0, nil)
	var walk func(n *SchemaNode, ns string)
	walk = func(n *SchemaNode, ns string) {
		if n == nil {
			return
		}
		mark, name := "", ""
		for _, k := range []string{nullMark, nameMark, dotMark} {
			if rest, ok := strings.CutPrefix(n.Type, k); ok {
				mark, name = k, rest
				break
			}
		}
		switch {
		case mark == "":
		case mark == nameMark && names.get(nameKey{ns, name}) != nil:
			n.Type = name
		case names.get(nameKey{s.home, name}) != nil && !s.kept[name]:
			n.Type = nameKey{s.home, name}.fullname()
		case mark == dotMark:
			n.Type = "." + name
		default:
			n.Type = name
		}
		ns = m.scopeIn(n, ns)
		switch {
		case n.Type == "array":
			walk(n.Items, ns)
		case n.Type == "map":
			walk(n.Values, ns)
		case n.Type == "union":
			for i := range n.Branches {
				walk(&n.Branches[i], ns)
			}
		case isRecordKind(n.Type):
			for i := range n.Fields {
				walk(&n.Fields[i].Type, ns)
			}
		}
	}
	walk(n, "")
}

// checkNullRefs sets d.err for the first reference on d.nullRefs whose short
// name binds a type in the namespace around the reference.
func (d *deduper) checkNullRefs() {
	for _, r := range d.nullRefs {
		if d.moved[r[0]] {
			continue // its fullname names it anywhere
		}
		if d.defined.get(nameKey{r[1], r[0]}) != nil {
			d.failNullRef(r[0], r[1], nameKey{r[1], r[0]}.fullname())
		}
	}
}

// conflictError is the fullname of two definitions that differ.
type conflictError string

func (fn conflictError) Error() string {
	return fmt.Sprintf("avro: conflicting definitions for named type %q", truncForError(string(fn)))
}

// nullRefError is a reference to the null-namespace type fn inside namespace
// ns, where its short name binds shadow.
type nullRefError struct{ fn, ns, shadow string }

func (e nullRefError) Error() string {
	return fmt.Sprintf("avro: the null-namespace type %q recurs inside namespace %q, where a reference to it binds %q; give the type a namespace so a dotted reference can name it",
		truncForError(e.fn), truncForError(e.ns), truncForError(e.shadow))
}

func errNullRef(fn, ns, shadow string) error { return nullRefError{fn, ns, shadow} }

func (d *deduper) failNullRef(fn, ns, shadow string) {
	d.nullErrs = append(d.nullErrs, nullRefError{fn, ns, shadow})
	d.fail(errNullRef(fn, ns, shadow))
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

// checkRepeats compares each named type on d.repeats with the definition of
// its fullname. It runs once the walk has registered every definition, since
// a repeat can hold a named type before we emit that type's definition. A
// name that only repeated definitions define has no definition in what we
// emit, so we add it to d.orphans and report that the walk must run again. A
// name added on an earlier walk that still has no definition is an error,
// since no bare reference was left to write it at.
func (d *deduper) checkRepeats(b *walkBudget) (again bool) {
	var missing *SchemaNode
	for d.err == nil && len(d.repeats) > 0 {
		r := d.repeats[len(d.repeats)-1]
		d.repeats = d.repeats[:len(d.repeats)-1]
		k := d.ns.nameOf(r.n)
		prev := d.defined.get(k)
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
			if l, p, s, ok := liftOnNode(r.lift, def); ok {
				c := *def
				c.LogicalType, c.Precision, c.Scale = l, p, s
				def = &c
			}
			d.orphans.set(k, def)
			again = true
			// The next walk writes def, so what it repeats can hold a
			// further such definition. We walk it here to find those now,
			// rather than one per walk. Where it fails, the next walk
			// reports the failure.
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

// toJSONWalk is the cycle-aware walker behind both the dedup walk and the
// snapshot. visited ends a cycle of pointers or of a slice that holds its
// owner, unless a named type was entered since. d tracks named-type
// definitions and reports conflicting redefinitions, unless d.snapshot is
// set.
//
// enclosingNS is the scope at this node's position; named types emit their
// namespace relative to it and name references emit the fullname. depth
// bounds a distinct-node-per-level chain, which visited cannot see, at the
// same ceiling as maxSchemaJSONDepth. stray is true when we reached n
// through a structural key its parent's kind does not bind; the wire parser
// binds no names there, so we render verbatim and the dedup skips it, or a
// definition-shaped stray body would stand in for the real definition.
func (n *SchemaNode) toJSONWalk(visited map[*SchemaNode]int, d *deduper, enclosingNS string, depth int, b *walkBudget, stray bool) any {
	if depth > maxSchemaJSONDepth {
		d.fail(fmt.Errorf("avro: SchemaNode tree nests deeper than the supported limit (%d)", maxSchemaJSONDepth))
		return nil
	}
	// Charge this node against the shared budget; walkBudget explains why the
	// depth bound alone is not enough. Once either axis is exhausted every
	// further node returns early without descending, pruning at the frontier.
	if b.bytes < 0 {
		d.fail(errSchemaTreeBytes())
		return nil
	}
	if !b.takeNode() {
		d.fail(errSchemaTreeNodes())
		return nil
	}
	// We charge type / name / namespace *before* hashing them into the dedup
	// map, scanning them, or emitting them as a reference, so a huge shared
	// name or namespace cannot amplify per occurrence. The namespace is
	// nsOf's, which fullnames and scopes read, Props included. The type
	// switches below short-circuit on length, so charging once here covers
	// every later emission of the three.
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
	if n == d.liftAt {
		lift = d.liftProps
	}
	if isName && d.snapshot && depth > 0 {
		// A snapshot renders a named type nested in the definition being
		// compared as its fullname, and checkRepeats compares the named type
		// with the first definition of that fullname.
		if d.nested != nil {
			*d.nested = append(*d.nested, repeat{n, lift, d.in})
		}
		return d.ns.fullnameOf(n)
	}
	named, cycle := visited[n]
	if cycle {
		// A cycle back to n. A named type emits the fullname as a reference.
		// An unnamed node closes the cycle on a named type entered since we
		// last entered n, if there is one: we walk n again, and meeting that
		// type again emits its reference. With none, the cycle is unnamed,
		// which is an error.
		if isName {
			fn := d.ns.fullnameOf(n)
			d.noteNullRef(fn, fn, enclosingNS)
			return d.markNull(fn)
		}
		if named == d.named {
			if d.err == nil {
				d.err = fmt.Errorf("avro: cyclic SchemaNode detected")
			}
			return nil
		}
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

	// Dedup: an already-emitted named type becomes a name reference, and a
	// redefinition with a different body is a conflict. We key by fullname,
	// as the spec defines name equality. Where the fullname we emit would bind
	// another type at this position, noteNullRef records an error.
	if !d.snapshot && isName {
		if prev := d.defined.get(nk); prev != nil {
			// We compare only a distinct node, or a lift: a named type
			// referenced repeatedly resolves to the same *SchemaNode and is
			// definitionally equal. Deferring to an actual collision keeps
			// the common case O(n) instead of eagerly marshaling every named
			// type's subtree. Where n is inside prev, n is a reference to
			// prev, so no field lifts onto n, and we give it prev's lift.
			if _, inside := visited[prev]; inside && prev != n {
				lift = d.lifts[prev]
			}
			if d.err == nil {
				d.compareRepeat(prev, repeat{n: n, lift: lift}, b)
			}
			fn := d.ns.fullnameOf(n) // the reference we write
			d.noteNullRef(fn, fn, enclosingNS)
			if d.inferred && enclosingNS != "" && !strings.Contains(fn, ".") {
				d.fail(fmt.Errorf("avro: SchemaFor: the null-namespace type %q recurs inside namespace %q, "+
					"where no reference can denote it (a bare name binds in the enclosing namespace, and "+
					"references have no \"namespace\":\"\" escape); give the type a namespace so a dotted "+
					"reference can name it, or build without WithNamespace", truncForError(fn), truncForError(enclosingNS)))
			}
			return d.markNull(fn)
		}
	}

	// The namespace scope inside this node: a named type opens its own.
	childNS := d.ns.scopeIn(n, enclosingNS)
	if d.home != "" && isNamedKind(n.Type) && !stray {
		if d.staying == 0 && childNS == "" && !strings.Contains(n.Name, ".") {
			if d.moved == nil {
				d.moved = make(map[string]bool)
			}
			d.moved[n.Name] = true
		} else {
			d.staying++
			defer func() { d.staying-- }()
		}
	}

	// A reference to a name this tree does not define emits the stamped
	// definition at its first occurrence through this same recursion, so an
	// extracted subtree is self-contained. Gated on !stray, and a snapshot
	// splices no named type. A reference the tree defines locally stays as
	// written when the written name binds the stamped target at this position.
	refType := n.Type
	stampedRef := false // the stamp, not the written name, binds n here
	if !stray && d.ns.stampedRef(n) {
		// The stamp's target has a name, or stampedRef would refuse it.
		tk := d.ns.nameOf(n.refTarget)
		if d.localNames.get(tk) == nil {
			// In n's place, we write either fn or the target's definition under
			// the name fn.
			fn := d.ns.fullnameOf(n.refTarget)
			// A target that names no type, as where you changed the Type of a
			// definition in a Root tree, is never registered, so each
			// reference emits it, in a snapshot too.
			if d.defined.get(tk) == nil && d.deferred[fn] == nil && (!d.snapshot || !isNamedKind(n.refTarget.Type)) {
				// A fresh visited map: a recursive definition reaches back
				// through the extraction point, which the shared map would
				// misread as an unnamed cycle. The revisit is finite because
				// the target registers in d.defined before walking its
				// children, and the shared budgets bound the emission.
				spliced := n.refTarget.toJSONWalk(make(map[*SchemaNode]int), d, enclosingNS, depth, b, false)
				// A wrapped reference's custom properties ride onto the
				// spliced definition, definition-wins and reserved keys
				// dropped, same as the SchemaCache splice's wrapper arm.
				if m2, ok := spliced.(map[string]any); ok && len(n.Props) > 0 {
					defTyp, _ := m2["type"].(string)
					defLogical, _ := m2["logicalType"].(string)
					for k, v := range mapEntries(n.Props, b.sortMapKeys) {
						if _, has := m2[k]; has {
							continue
						}
						if !b.takeBytes(len(k)) {
							d.fail(errSchemaTreeBytes())
							continue
						}
						pv := boundedSerializableValue(d, depth, b, v)
						if schemaReservedKeyForObject(k, pv, defTyp, defLogical, strayPresence(k, pv)) {
							continue
						}
						m2[k] = pv
					}
				}
				return spliced
			}
			// Already emitted (an earlier splice, or the walk passed the
			// definition): reference it by fullname, the spelling that re-binds
			// regardless of the standalone parse's namespace scope at this
			// position. A stamp from another Root tree can name a different
			// definition of fn, so we compare the two as copies. A reference
			// inside a repeated definition waits for checkRepeats, as a named
			// type nested there does.
			if d.nested != nil {
				*d.nested = append(*d.nested, repeat{n: n.refTarget, in: d.in})
			} else if prev := d.defined.get(tk); prev != nil && d.err == nil {
				d.compareRepeat(prev, repeat{n: n.refTarget}, b)
			} else if d.deferred[fn] != nil {
				d.behind = append(d.behind, repeat{n: n.refTarget})
			}
			refType, stampedRef = fn, true
		} else if k, ok := d.bindRef(n.Type, enclosingNS); !ok || !d.allNames.same(k, tk) {
			// The tree defines the target, but the written name binds another
			// type or none here, as a short name can in an extracted subtree,
			// which converts in the null namespace, or where the tree shadows
			// it. We emit the fullname, so the reference keeps the target it
			// had where it was written, as in Java and fastavro.
			refType, stampedRef = d.ns.fullnameOf(n.refTarget), true
		}
		if tk.ns == "" { // a null-namespace fullname is its short name
			d.noteNullRef(tk.short, refType, enclosingNS)
		}
	}

	// A complex kind or "union" node of kindRefShape is a reference to a type
	// of that name when the tree defines the name in scope or the stamp binds
	// the node. A reference carrying nothing but its Type emits the bare name,
	// since the object {"type":"array"} declares an array with no items. A
	// reference to a type named "union" with a doc or props skips the union
	// arm below and renders as its object. A CustomType's Schema can name a
	// type that another CustomType defines, so SchemaFor writes such a node
	// as a reference, and decides on the whole tree what it is.
	kindRef := false
	if !stray && reusedKindName(n.Type) && kindRefShape(n) {
		ok := d.allNames.lookup(n.Type, enclosingNS) != nil
		kindRef = ok || stampedRef || d.qualify
		if !ok && !stampedRef && d.standIns != nil && n.Type == "union" {
			if d.snapshot {
				d.undecided = true
			} else if len(n.Props) > 0 {
				if d.staying > 0 {
					c := *n
					c.Type = nameMark + c.Type
					n = &c
				}
				d.standIns.nodes = append(d.standIns.nodes, n)
				return map[string]any{d.standIns.key: len(d.standIns.nodes) - 1}
			}
		}
	}
	// A bare reference to a name that only repeated definitions define emits
	// the definition, at the first reference, as the stamp splice above does.
	if _, prim := serPrimitive[n.Type]; d.orphans != nil && !d.snapshot && !stray && !prim && (kindRef || !reusedKindName(n.Type)) && nodeCarriesOnlyType(n) {
		if k, ok := d.bindRef(refType, enclosingNS); ok && d.orphans.get(k) != nil && d.defined.get(k) == nil {
			if d.spliced == nil {
				d.spliced = make(map[*SchemaNode]bool)
			}
			d.spliced[n] = true
			return d.orphans.get(k).toJSONWalk(make(map[*SchemaNode]int), d, enclosingNS, depth, b, false)
		}
	}
	// A reference to a namespaced type in a tree for SchemaFor takes the
	// fullname it binds here, which binds the same wherever SchemaFor puts
	// the tree.
	if _, prim := serPrimitive[n.Type]; d.qualify && !stampedRef && !stray && !prim && (kindRef || !reusedKindName(n.Type)) {
		if k, ok := d.bindRef(n.Type, enclosingNS); ok && k.ns != "" {
			refType = k.fullname()
		}
	}
	if _, prim := serPrimitive[n.Type]; d.inferred && !d.snapshot && !stray && !prim && (kindRef || !reusedKindName(n.Type)) && d.allNames.has(n.Type) {
		d.noteNullRef(n.Type, n.Type, enclosingNS)
	}
	if _, prim := serPrimitive[refType]; !stray && !prim && (kindRef || !reusedKindName(n.Type)) {
		refType = d.markNull(refType)
	}
	// A snapshot writes a reference as the fullname it binds, so a reference
	// compares equal to a definition of that name. A short name that both
	// enclosingNS and the null namespace define binds by where a parse reads
	// it, which a repeat does not have. Unless a stamp binds that name, we
	// write it as an object no type renders as, equal only to the same name
	// written in the same scope.
	var ambiguous map[string]any
	if _, prim := serPrimitive[n.Type]; d.snapshot && !stray && !stampedRef && !prim && (kindRef || !reusedKindName(n.Type)) {
		if k, _, ok := d.allNames.lookupKey(n.Type, enclosingNS); ok {
			refType = k.fullname()
			if d.shadowed && refType != n.Type && d.allNames.has(n.Type) && !d.ns.stampedRef(n) {
				ambiguous = map[string]any{"ref": n.Type, "in": enclosingNS}
			}
		}
	}
	if kindRef && nodeCarriesOnlyType(n) {
		if ambiguous != nil {
			return ambiguous
		}
		return refType
	}

	switch n.Type {
	case "null", "boolean", "int", "long", "float", "double", "string", "bytes":
		// Bare-string emission is only lossless when the node carries
		// nothing but its Type: see nodeCarriesOnlyType, which derives that
		// from the field set rather than listing the fields it remembers.
		if nodeCarriesOnlyType(n) {
			return n.Type
		}
	case "union":
		if !kindRef {
			branches := make([]any, len(n.Branches))
			for i := range n.Branches {
				branches[i] = n.Branches[i].toJSONWalk(visited, d, childNS, depth+1, b, stray)
			}
			return branches
		}
	}

	// The same losslessness question as the primitive arm above, for a name
	// reference: it may collapse to the bare name only when the node carries
	// nothing else. Both sites ask nodeCarriesOnlyType rather than repeating
	// a field list: two hand-written copies drift, and one that misses a
	// field silently drops the stray attribute stored there.
	if n.Type != "array" && n.Type != "map" && !isNamedKind(n.Type) &&
		n.Type != "union" && nodeCarriesOnlyType(n) {
		if ambiguous != nil {
			return ambiguous
		}
		return refType
	}

	// We remember this named type's node for the next occurrence's conflict
	// check, storing the node rather than its marshaled body: eager marshaling
	// is O(depth*subtree), and we need the body only if a duplicate appears.
	if !d.snapshot && !stray {
		// Fullname-keyed like the duplicate check above. Fullname "" has no
		// reference spelling so it stays un-deduped, and stray-reached names
		// register nothing; the wire parser binds neither.
		if nk != (nameKey{}) {
			d.defined.set(nk, n)
			if d.open != nil {
				if d.within == nil {
					d.within = make(map[*SchemaNode]*SchemaNode)
				}
				d.within[n] = d.open
			}
			defer func(open *SchemaNode) { d.open = open }(d.open)
			d.open = n
			if lift != nil {
				if d.lifts == nil {
					d.lifts = make(map[*SchemaNode]map[string]any)
				}
				d.lifts[n] = lift
			}
		}
	}

	m := map[string]any{"type": refType}
	if ambiguous != nil {
		m["type"] = ambiguous
	}
	// A named kind always emits its name, the empty short name a WithLaxNames
	// fn can accept included, matching canonWriter.object and the parser, for
	// which a missing and an empty name are the same fullname. The Name != ""
	// check keeps a name on a non-named kind, parsed or hand-built, as written.
	if n.Name != "" || isNamedKind(n.Type) || n.present.has(presName) {
		m["name"] = n.Name
	}
	if d.snapshot && isName {
		m["name"] = d.ns.fullnameOf(n) // however the copy spells its namespace
	} else if isNamedKind(n.Type) && !strings.Contains(n.Name, ".") {
		// Namespace relative to the enclosing scope, mirroring Java's
		// Name.writeName: omitted when equal (re-parse inherits it),
		// "namespace":"" to escape inheritance for a null-namespace type in a
		// namespaced scope, the value otherwise. A dotted Name carries its own
		// namespace and gets no attribute, since the spec ignores it there.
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
		// Unnamed node with a namespace attribute: we preserve it as-written
		// (the parser ignores it; fidelity only). Presence carries the
		// explicit-empty form, which the value alone cannot show.
		m["namespace"] = n.Namespace
	}
	// Where a kind binds aliases, Apache Avro emits only a non-empty list.
	// Where it does not bind, presence decides, since the
	// key is carried nowhere else.
	if len(n.Aliases) > 0 || (n.present.has(presAliases) && !strayKeyBinds(n.Type, "aliases")) {
		m["aliases"] = b.emitStrings(d, n.Aliases)
	}
	// doc emits when written, not when non-empty: an empty doc is a doc, and
	// Apache Avro emits it.
	if n.Doc != "" || n.present.has(presDoc) {
		m["doc"] = b.emitString(d, n.Doc)
	}
	if n.HasEnumDefault {
		m["default"] = b.emitString(d, n.EnumDefault)
	}
	// A set LogicalType, Precision, or Scale wins over the same key in Props
	// (the Props loop below skips it). A parsed tree holds the key as written
	// in Props, valid or not, so an invalid one survives from there.
	if n.LogicalType != "" {
		m["logicalType"] = b.emitString(d, n.LogicalType)
	}
	if n.Precision != 0 {
		m["precision"] = n.Precision
	}
	if n.Scale != 0 {
		m["scale"] = n.Scale
	}
	// size is required on fixed and 0 is a legal size, so omitting the zero
	// would make the re-emitted schema unparseable. On any other kind it is a
	// stray, surfaced as-written: the same required-or-as-written shape the
	// symbols and fields rules below use.
	if n.Type == "fixed" || n.Size != 0 || n.present.has(presSize) {
		m["size"] = n.Size
	}
	// symbols is required on enum (spec, Complex Types > Enums), so it emits
	// even when empty, and as [] rather than null, which is unparseable.
	if n.Type == "enum" {
		if n.Symbols == nil {
			m["symbols"] = []string{}
		} else {
			m["symbols"] = b.emitStrings(d, n.Symbols)
		}
	} else if len(n.Symbols) > 0 || n.present.has(presSymbols) {
		m["symbols"] = b.emitStrings(d, n.Symbols)
	}
	if n.Items != nil {
		m["items"] = n.Items.toJSONWalk(visited, d, childNS, depth+1, b, stray || n.Type != "array")
	}
	if n.Values != nil {
		m["values"] = n.Values.toJSONWalk(visited, d, childNS, depth+1, b, stray || n.Type != "map")
	}
	// fields is required on record/error (spec, Complex Types > Records), so
	// it emits even when empty.
	if isRecordKind(n.Type) || len(n.Fields) > 0 || n.present.has(presFields) {
		fieldStray := stray || !isRecordKind(n.Type)
		fields := make([]map[string]any, len(n.Fields))
		for i := range n.Fields {
			// We walk the field in place: a copy's Type has its own address,
			// which visited and d.defined would not match against an Items or
			// Values pointer back to the field's Type.
			f := &n.Fields[i]
			name := b.emitString(d, f.Name)
			at, props := d.liftAt, d.liftProps
			d.liftAt, d.liftProps = nil, f.Props
			if branch, ok := fieldLiftBranch(f); ok {
				d.liftAt = &f.Type
				if branch >= 0 {
					d.liftAt = &f.Type.Branches[branch]
				}
			}
			tj := f.Type.toJSONWalk(visited, d, childNS, depth+1, b, fieldStray)
			d.liftAt, d.liftProps = at, props
			fd := map[string]any{"name": name, "type": tj}
			var drop []string
			if d.err == nil {
				fd["type"], drop = unliftFieldType(d, depth+1, b, f, fd["type"])
			}
			if f.HasDefault || f.Default != nil {
				// Inverse of the metadata-API normalization: a Root() of
				// "default":1e1000 holds +/-Inf, which json.Marshal rejects,
				// so applyJSONFixup puts the literal back.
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
			for k, v := range mapEntries(f.Props, b.sortMapKeys) {
				// A key the field's attributes wrote above wins over the
				// same key in Props, so Props cannot change the field's
				// type or name. We leave out a key in drop before we read
				// its value, which json may not be able to write.
				if _, wrote := fd[k]; wrote || slices.Contains(drop, k) {
					continue
				}
				// We emit the Props key as a JSON object key, so charge it,
				// then the value through the depth+node+byte-bounded walk.
				if !b.takeBytes(len(k)) {
					d.fail(errSchemaTreeBytes())
					continue
				}
				fd[k] = boundedSerializableValue(d, depth, b, v)
			}
			if d.snapshot {
				dropNamedLift(fd)
			}
			fields[i] = fd
		}
		m["fields"] = fields
	}
	for k, v := range mapEntries(n.Props, b.sortMapKeys) {
		// A key the node's fields wrote above wins over the same key in
		// Props, so Props cannot change the node's type, size, or name, and
		// a set LogicalType, Precision, or Scale wins. A named type's set
		// Namespace wins too where we omit it as inherited. A snapshot has the
		// namespace in the name, so it leaves out a namespace in Props that
		// nsOf reads as a string, "" included. Props still supplies a key the
		// fields left out. In SchemaFor's tree, the key is in Props only where
		// it is not a string, which the parse must refuse.
		if _, wrote := m[k]; wrote || k == "namespace" && isNamedKind(n.Type) && !d.inferred && (n.Namespace != "" || d.snapshot && d.ns.propsString(n)) {
			continue
		}
		if !b.takeBytes(len(k)) {
			d.fail(errSchemaTreeBytes())
			continue
		}
		m[k] = boundedSerializableValue(d, depth, b, v)
	}
	return m
}

// dropNamedLift deletes the logicalType, precision, and scale of fd, a field
// of a record rendered for a comparison, where its type, or its union's first
// non-null branch, is a named type. Beside a reference the three do nothing,
// and beside a definition they apply to the type, which we compare with its
// own definition, so two copies of the record can differ in them.
func dropNamedLift(fd map[string]any) {
	if l, _ := fd["logicalType"].(string); l == "" {
		return
	}
	t := fd["type"]
	if u, ok := t.([]any); ok {
		i := slices.IndexFunc(u, func(b any) bool { return !isNullBranchTree(b) })
		if i < 0 {
			return
		}
		t = u[i]
	}
	// A name on its own is a named type even where it is a kind's name. In an
	// object, a kind is the type itself.
	m, object := t.(map[string]any)
	if object {
		t = m["type"]
	}
	typ, _ := t.(string)
	if _, prim := serPrimitive[typ]; !prim && !(object && reusedKindName(typ)) {
		delete(fd, "logicalType")
		delete(fd, "precision")
		delete(fd, "scale")
	}
}

// mapEntries yields m's entries in key order when sorted is set, and in map
// order otherwise. A walk that stops at its first failure walks in map order
// and, where it fails, again in key order, so a success skips the sort and a
// failure is the same on every run.
func mapEntries(m map[string]any, sorted bool) iter.Seq2[string, any] {
	return func(yield func(string, any) bool) {
		if !sorted || len(m) < 2 {
			for k, v := range m {
				if !yield(k, v) {
					return
				}
			}
			return
		}
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			if !yield(k, m[k]) {
				return
			}
		}
	}
}

// logicalFieldWins reports whether n's LogicalType, Precision, or Scale, the
// field for the Props key k, is set. Schema then writes the field for k and
// ignores Props[k].
func logicalFieldWins(n *SchemaNode, k string) bool {
	switch k {
	case "logicalType":
		return n.LogicalType != ""
	case "precision":
		return n.Precision != 0
	case "scale":
		return n.Scale != 0
	}
	return false
}

// nodeFromJSON converts a parsed JSON value into a SchemaNode. parentNS
// is the enclosing namespace scope; named types without an explicit
// "namespace" attribute resolve into it (see [SchemaNode].Namespace). wire
// is the compiled node at this position, or nil where the parse built none
// (a stray body); the walk descends the two in step, since the JSON is what
// the node tree was built from.
func nodeFromJSON(v any, parentNS string, memo strayShapeMemo, wire *schemaNode) SchemaNode {
	switch s := v.(type) {
	case string:
		return SchemaNode{Type: s}
	case []any:
		branches := make([]SchemaNode, len(s))
		for i, b := range s {
			branches[i] = nodeFromJSON(b, parentNS, memo, wireBranch(wire, i))
		}
		return SchemaNode{Type: "union", Branches: branches}
	case map[string]any:
		return nodeFromJSONObject(s, parentNS, memo, wire)
	default:
		return SchemaNode{}
	}
}

// wireField, wireItems, wireValues and wireBranch return the compiled node
// at one child position of n, or nil when n is nil or its kind does not
// bind that position: a stray body has no compiled twin.
func wireField(n *schemaNode, i int) *fieldNode {
	if n == nil || !isRecordKind(n.kind) || i >= len(n.fields) {
		return nil
	}
	return &n.fields[i]
}

func wireFieldNode(n *schemaNode, i int) *schemaNode {
	if f := wireField(n, i); f != nil {
		return f.node
	}
	return nil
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

// getString reads m[key] into dst when the body is a JSON string, and
// reports whether it did, which is the attribute's presence as distinct from
// its value. Reserved names match only their exact lowercase spelling, as in
// Java and fastavro; a case variant is an ordinary custom property.
func getString(m map[string]any, key string, dst *string) bool {
	s, ok := m[key].(string)
	if ok {
		*dst = s
	}
	return ok
}

// isRecordKind reports whether typ names the Avro record kind in
// [SchemaNode.Type]. "record" and "error" are both JSON literals for the same
// on-wire kind (the RPC convention names error-record types "error"), and the
// builder normalizes both to node.kind=="record". SchemaNode.Type keeps the
// name as written, so every metadata dispatcher branching on the record kind
// must accept either alias. Centralizing it here stops the set drifting.
func isRecordKind(typ string) bool {
	return typ == "record" || typ == "error"
}

// isNamedKind reports whether typ is one of the four Avro named-type kinds
// (record / error / enum / fixed), the set that carries a Name and can be
// referenced, deduped, and aliased. "error" is the record alias and always
// travels with "record". The named-type analogue of [isRecordKind].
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

// kindRefShape reports whether n, whose Type is a reusedKindName, has the
// shape of a reference to a type of that name. A complex kind's name is a
// reference only as the bare string "array", which Root() builds as a node
// carrying nothing but its Type. No object declares a union, so an object
// such as {"type":"union","doc":"x"} also references a type named "union",
// and a union node with nil Branches has the shape when it carries only what
// such an object may carry.
func kindRefShape(n *SchemaNode) bool {
	if n.Type == "union" {
		return nodeIsNameRefShape(n)
	}
	return nodeCarriesOnlyType(n)
}

// namespaces remembers, for one call, the namespace that Schema writes for each
// named type whose Namespace is "" and whose Props have a "namespace" that is
// not a Go string. We marshal each such value once a call, charging b, so that
// it costs once per node however often a walk asks for it. A nil namespaces is
// for a tree that Parse built, whose namespaces are strings.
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

// fullnameOf returns n's fullname by scopeKey over the node's own Name and
// nsOf. The namespace is already resolved, so it stands in for a written
// attribute and "" means the null namespace; a dotted Name takes precedence
// over it, as at parse.
func (m *namespaces) fullnameOf(n *SchemaNode) string {
	return scopeKey(n.Name, m.nsOf(n), true, "").fullname()
}

// nodeName returns the nameKey of n's fullname. Unlike fullnameOf, nodeName
// does not build the fullname. A dotted Name splits at its last dot, so ".x" is
// "x" in the null namespace, and an undotted Name is in Namespace.
//
// nodeName and nsForChildren run only on a tree that Root builds, where no
// named type has a "namespace" in Props, so they call no method of namespaces:
// nsOf keeps a node in a map, which would move every node that a caller passes
// from the caller's stack to the heap.
func nodeName(n *SchemaNode) nameKey {
	if strings.LastIndexByte(n.Name, '.') >= 0 {
		return splitName(n.Name)
	}
	return nameKey{n.Namespace, n.Name}
}

func (m *namespaces) nameOf(n *SchemaNode) nameKey {
	if strings.LastIndexByte(n.Name, '.') >= 0 {
		return splitName(n.Name)
	}
	return nameKey{m.nsOf(n), n.Name}
}

// nsOf returns the namespace Schema writes for n: Namespace, or a
// "namespace" in Props that marshals as a string, on a named type you build by
// hand with Namespace "". Every scope and fullname the walk computes reads it,
// so the namespace Props supply also scopes the node's children.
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
// that is not a Go string but can marshal as one: a []byte, a NaN, or a type
// of your own, and ok reports that v marshals as a string. It returns "" where
// v marshals as anything else. We walk v before we marshal it, charging b.
// Where the walk refuses v, we return "", and spent reports that b ran out.
func marshaledString(v any, b *walkBudget) (s string, ok, spent bool) {
	r := valueWalkLimit(reflect.ValueOf(v), maxSchemaJSONDepth, b)
	b.keyErr = nil // a map whose key we cannot name is no string either
	if r != valueWalkOK {
		return "", false, r == valueWalkTooWide || r == valueWalkTooLarge
	}
	out, err := json.Marshal(jsonSerializableValue(v))
	if err != nil || json.Unmarshal(out, &s) != nil {
		return "", false, false
	}
	return s, true, false
}

// nsForChildren returns the namespace scope in effect inside n: a named
// type opens its own scope; unnamed nodes pass the enclosing scope
// through.
func nsForChildren(n *SchemaNode, enclosing string) string {
	if n != nil && isNamedKind(n.Type) {
		return nodeName(n).ns
	}
	return enclosing
}

func (m *namespaces) scopeIn(n *SchemaNode, enclosing string) string {
	// Named *kinds* open their own scope even with an empty short name (a user
	// WithLaxNames fn can accept ""; Namespace carries the resolved namespace
	// either way). A name on any other kind scopes nothing, as in the parser
	// and nodeChildScope. The scope is the namespace of n's fullname.
	if n != nil && isNamedKind(n.Type) {
		return m.nameOf(n).ns
	}
	return enclosing
}

// lookupNameRef returns the named target of t when t.Type is a name reference
// (not a structural or primitive kind) and table has it, else nil. ns is the
// enclosing namespace scope at the reference site. The lookup binds in
// refKeys order, the wire's own, so the metadata binding cannot drift from it.
func lookupNameRef(t *SchemaNode, table *nameTable[*SchemaNode], ns string) *SchemaNode {
	if t == nil || !maybeNameRef(t) {
		return nil
	}
	return table.lookup(t.Type, ns)
}

// maybeNameRef reports whether t.Type can name a type. A primitive is never a
// reference. A complex kind, "error" included per [isRecordKind], or "union"
// is a definition, unless the node has the shape of a reference to a type
// named after the kind.
func maybeNameRef(t *SchemaNode) bool {
	_, prim := serPrimitive[t.Type]
	return !prim && (!reusedKindName(t.Type) || kindRefShape(t))
}

// stampNameRefs records, on every node whose Type is a name reference that
// resolves in table, the referenced definition. A reference binds as the parse
// bound it: against the definitions written before it, ns's own first, and
// against every definition in table only when none of those matches. `before`
// collects the definitions as the walk meets them; it is nil when table has no
// shadowed name, since every reference binds the same either way without one.
// Descent is kind-bound, so nothing inside a stray body is stamped. Root trees
// are acyclic and depth-bounded by the parse.
func stampNameRefs(n *SchemaNode, table, before *nameTable[*SchemaNode], ns string) {
	if n == nil {
		return
	}
	var t *SchemaNode
	if before != nil {
		if isNamedKind(n.Type) {
			if k := nodeName(n); table.get(k) == n {
				before.set(k, n)
			}
		}
		t = lookupNameRef(n, before, ns)
	}
	if t == nil {
		t = lookupNameRef(n, table, ns)
	}
	if t != nil {
		n.refTarget = t
		n.refNS = ns
		// Where n's short name binds a type in namespace ns, we keep the
		// type's own string for ns. namespaces.agrees then compares the
		// two by address, without reading them.
		if k := nodeName(t); k.ns != "" && strings.LastIndexByte(n.Type, '.') < 0 {
			n.refNS = k.ns
		}
	}
	child := nsForChildren(n, ns)
	if n.Type == "array" {
		stampNameRefs(n.Items, table, before, child)
	}
	if n.Type == "map" {
		stampNameRefs(n.Values, table, before, child)
	}
	if isRecordKind(n.Type) {
		for i := range n.Fields {
			stampNameRefs(&n.Fields[i].Type, table, before, child)
		}
	}
	if n.Type == "union" {
		for i := range n.Branches {
			stampNameRefs(&n.Branches[i], table, before, child)
		}
	}
}

// collectTreeNames returns, as local, the named types that n's tree defines,
// and as all, those together with the named types that a stamped reference
// brings in from outside the tree, which toJSONWalk writes in the reference's
// place. Each has the first definition of each name, the tree's own before
// one from outside. all is local when no stamp brings one in. twice reports
// that stamps bring in two definitions of one fullname, whether a stamp names
// the definition or it nests in the one a stamp names. We add each node we
// walk to seen.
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

// collectLocalNames calls define for every named type defined in n's tree,
// with its name, descending the same kind-bound structure the emission walk
// treats as non-stray. It runs before the emission walk's own guards on
// arbitrary hand-built input, so it carries its own cycle and depth guards:
// seen holds the nodes walked. A tree from [Schema.Root] has no cycle, so Root
// passes a nil seen and nil stamps. Otherwise we append to stamps each node
// with a stamp whose target we have not walked yet, or whose target defines no
// type, since you changed it.
func collectLocalNames(n *SchemaNode, m *namespaces, define func(k nameKey, def *SchemaNode), seen map[*SchemaNode]bool, depth int, stamps *[]*SchemaNode) {
	if n == nil || depth > maxSchemaJSONDepth {
		return
	}
	if seen[n] {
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
	if n.Type == "array" {
		collectLocalNames(n.Items, m, define, seen, depth+1, stamps)
	}
	if n.Type == "map" {
		collectLocalNames(n.Values, m, define, seen, depth+1, stamps)
	}
	if isRecordKind(n.Type) {
		for i := range n.Fields {
			collectLocalNames(&n.Fields[i].Type, m, define, seen, depth+1, stamps)
		}
	}
	if n.Type == "union" {
		for i := range n.Branches {
			collectLocalNames(&n.Branches[i], m, define, seen, depth+1, stamps)
		}
	}
}

// nodeCarriesNothingBut walks n's exported fields and reports whether every
// one other than Type is zero, skipping the fields exempt reports as carrying
// no loss. We derive the walk from the struct's field set rather than a
// written list, so a field added later cannot be overlooked. Unexported
// state is derived bookkeeping, not as-written content, so it is skipped.
func nodeCarriesNothingBut(n *SchemaNode, exempt func(*SchemaNode, string) bool) bool {
	rv := reflect.ValueOf(n).Elem()
	for _, f := range schemaNodeContentFields {
		if exempt(n, f.name) {
			continue
		}
		if !rv.Field(f.index).IsZero() || n.present.has(f.bit) {
			return false
		}
	}
	return true
}

// schemaNodeContentFields lists the fields nodeCarriesNothingBut walks:
// SchemaNode's exported fields other than Type, each with its presence bit, or
// 0 where it has none. We derive it from the struct once, at init, so a field
// added later is in it and no call repeats reflect's field lookup.
var schemaNodeContentFields = func() []schemaNodeContentField {
	t := reflect.TypeFor[SchemaNode]()
	var fs []schemaNodeContentField
	for i := range t.NumField() {
		f := t.Field(i)
		if !f.IsExported() || f.Name == "Type" {
			continue
		}
		bit, _ := presenceBitFor(f.Name)
		fs = append(fs, schemaNodeContentField{index: i, name: f.Name, bit: bit})
	}
	return fs
}()

type schemaNodeContentField struct {
	index int
	name  string
	bit   presenceSet
}

// presenceSet is a bit per attribute a decoding arm consumed from a body of
// the attribute's shape. On a SchemaNode it tells a written zero from an
// unwritten one (a doc written as "", an aliases written as []), which the
// field alone cannot. On both the SchemaNode and the parser's aobject it is
// the stray-key routing verdict: a structural key the kind does not bind
// stays out of Props iff its arm set the bit. One field rather than one
// bool each keeps every consumer asking the same question.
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

// presenceBits is the one table behind the presence vocabulary: each bit's
// JSON key, the exported SchemaNode field it lands on, and whether the key
// is stray-routed (carried as written on a kind that does not bind it, when
// its body has the key's shape). The emptiness walk, the emitter, the
// guards, and the Props routing all key on it.
var presenceBits = [...]struct {
	key, field string
	bit        presenceSet
	stray      bool
}{
	{"doc", "Doc", presDoc, false},
	{"name", "Name", presName, true},
	{"namespace", "Namespace", presNamespace, true},
	{"aliases", "Aliases", presAliases, true},
	{"symbols", "Symbols", presSymbols, true},
	{"size", "Size", presSize, true},
	{"fields", "Fields", presFields, true},
	{"items", "Items", presItems, true},
	{"values", "Values", presValues, true},
}

// presenceBitFor maps an exported SchemaNode field name to its bit.
func presenceBitFor(field string) (presenceSet, bool) {
	for i := range presenceBits {
		if presenceBits[i].field == field {
			return presenceBits[i].bit, true
		}
	}
	return 0, false
}

// strayKeyBit returns the presence bit a stray-routed key's decoding arm
// records, and false for any other key.
func strayKeyBit(k string) (presenceSet, bool) {
	for i := range presenceBits {
		if presenceBits[i].stray && presenceBits[i].key == k {
			return presenceBits[i].bit, true
		}
	}
	return 0, false
}

// bareEmissionExempt classifies the fields whose value cannot be lost by
// collapsing a node to its bare type name, because they have no emitted form
// there at all. An exemption is a claim with two halves, both checked: an
// exempt field must not block, and a non-exempt field must both block and
// survive the emit and re-parse round trip.
func bareEmissionExempt(n *SchemaNode, field string) bool {
	switch field {
	case "Branches":
		// No JSON key routes to Branches outside a union (the union arm
		// returns before reaching here), so a hand-built value on another
		// kind is inert and collapsing cannot lose it.
		return n.Type != "union"
	case "EnumDefault":
		// HasEnumDefault is the carrier: the "default" key is emitted from
		// it, and a node with EnumDefault set but HasEnumDefault false
		// declares no default at all, so there is nothing to carry. The
		// carrier itself is *not* exempt.
		return !n.HasEnumDefault
	}
	return false
}

// nameRefUsageSiteExempt classifies the fields a node may carry and still be
// emitted as a pure name reference. Doc, Aliases, Namespace and LogicalType
// are usage-site attributes on a wrapped reference that the splice drops,
// since a definition cannot carry a second doc per usage site, and Props are
// the wrapper's custom properties, which the splice merges onto the
// definition. An empty name, symbols list, or fields list defines nothing, so
// Parse takes a wrapper with such a key for a reference. Every other field
// blocks, so the node renders as written and the re-parse judges the hybrid.
// Precision and Scale are not exempt: the parse routes an unconsumed pair to
// Props, so a value here can only come from you writing the field directly.
func nameRefUsageSiteExempt(n *SchemaNode, field string) bool {
	switch field {
	case "Doc", "Aliases", "Namespace", "LogicalType", "Props":
		return true
	case "Name":
		return n.Name == ""
	case "Symbols":
		return len(n.Symbols) == 0
	case "Fields":
		return len(n.Fields) == 0
	}
	return false
}

// nodeCarriesOnlyType reports whether n holds no information beyond its
// Type, so collapsing it to the bare type name (`"int"` rather than
// `{"type":"int"}`) loses nothing.
func nodeCarriesOnlyType(n *SchemaNode) bool {
	return nodeCarriesNothingBut(n, bareEmissionExempt)
}

// nodeIsNameRefShape reports whether n can be emitted as a pure name
// reference, bare or wrapped with custom properties. A stamped node that
// fails this renders as written instead of splicing, so nothing it carries
// is discarded.
func nodeIsNameRefShape(n *SchemaNode) bool {
	return nodeCarriesNothingBut(n, nameRefUsageSiteExempt)
}

// stampedRef reports whether n is a reference whose stamped definition
// toJSONWalk may write in n's place: the stamp still binds n's Type, and n
// carries nothing beyond what a reference may carry.
func (m *namespaces) stampedRef(n *SchemaNode) bool {
	return m.agrees(n) && nodeIsNameRefShape(n)
}

// agrees reports whether n's stamped refTarget is still the type n's
// exported Type names. The stamp survives a struct copy, which is how you
// extract a sub-node, so if you then edit Type, or edit the definition so
// that it has no fullname, the stamp is stale and we ignore it; the node then
// behaves like a hand-built reference. We ask whether one of the names that
// refKeys gives n.Type is the target's, rather than restate which spellings
// bind, at the stamp's own scope rather than the walk's, since an extracted
// node is re-rooted at the null namespace.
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

func nodeFromJSONObject(m map[string]any, parentNS string, memo strayShapeMemo, wire *schemaNode) SchemaNode {
	n := SchemaNode{}

	getString(m, "type", &n.Type)
	n.present.setIf(getString(m, "name", &n.Name), presName)
	// Namespace resolves at build through scopeKey, the parser's rule.
	// A dotted name carries its own namespace; we preserve any attribute
	// beside it as written but it scopes nothing. Named kinds with an empty
	// short name resolve like any undotted name (the parser registers
	// "name":"" under an enclosing namespace as fullname "ns."). Unnamed kinds
	// keep their namespace as written, since a stray name there scopes nothing.
	n.present.setIf(getString(m, "namespace", &n.Namespace), presNamespace)
	if isNamedKind(n.Type) && !strings.Contains(n.Name, ".") {
		n.Namespace = scopeKey(n.Name, n.Namespace, n.present.has(presNamespace), parentNS).ns
	}
	childNS := nsForChildren(&n, parentNS)
	// getString consumes only a string body, so recording presence off the
	// same read keeps the two in step. We record doc on every kind: Apache
	// Avro has no doc slot on a primitive or container, and we already side
	// with fastavro by preserving {"type":"int","doc":"d"}.
	n.present.setIf(getString(m, "doc", &n.Doc), presDoc)
	n.LogicalType, n.Precision, n.Scale = reportedLogical(logicalCarrier(m))
	// We capture size/aliases/symbols through the same decodes the parser's
	// arms run, so a structural field is set exactly when the parse consumes
	// the key. A malformed stray body rides to Props verbatim as its only
	// surface.
	if v, ok := m["size"]; ok {
		if l, err := decodeLaxInt("size", v); err == nil {
			n.Size = int(l)
			n.present |= presSize
		}
	}
	if ss, ok, err := stringSliceFrom(m, "aliases"); err == nil && ok {
		n.Aliases = ss
		n.present |= presAliases
	}
	if ss, ok, err := stringSliceFrom(m, "symbols"); err == nil && ok {
		n.Symbols = ss
		n.present |= presSymbols
	}

	if n.Type == "enum" {
		if d, ok := m["default"].(string); ok {
			n.EnumDefault = d
			n.HasEnumDefault = true
		}
	}

	// Child schemas come from walkNodeChildren, so the child set, the lift
	// decision and each child's namespace scope cannot drift from the wire
	// parser. Inside a stray "fields" the record build never runs, so a
	// typeless element is parseable and fires fieldNoType. This walker alone
	// also enumerates container keys the kind does not bind, since SchemaNode
	// promises to carry them as written; that is read-only, which is why the
	// stray positions are gated off for every other walker.
	walkNodeChildren(m, childNS, nodeChildVisitor{
		strayKeys:      true,
		strayShapeMemo: memo,
		fields:         func(arr []any) { n.Fields = make([]SchemaField, len(arr)); n.present |= presFields },
		field: func(i int, fm map[string]any, typeKey, scope string) {
			typ := nodeFromJSON(fm[typeKey], scope, memo, wireFieldNode(wire, i))
			reportFieldLogicalLift(fm, fm[typeKey], &typ)
			n.Fields[i] = metadataField(fm, typ, nil, wireField(wire, i))
		},
		fieldNoType: func(i int, fm map[string]any) {
			// Typeless element inside a stray "fields": we carry the
			// written attributes (name / doc / aliases / order / default
			// / props) on the field with a zero Type, as-written, never
			// a fabricated zero element.
			n.Fields[i] = metadataField(fm, SchemaNode{}, nil, nil)
		},
		flatField: func(i int, fm map[string]any, kind, scope string) {
			// Flat goavro-style field format: the wire parser lifts the
			// field's defining keys into a nested type named after the field,
			// and the metadata tree must describe that same post-lift schema
			// or the rebuild emits an empty shell.
			flatType := flatLiftTypeMap(fm, kind)
			n.Fields[i] = metadataField(fm, nodeFromJSONObject(flatType, scope, memo, wireFieldNode(wire, i)), flatType, wireField(wire, i))
		},
		items: func(key, scope string) {
			node := nodeFromJSON(m[key], scope, memo, wireItems(wire))
			n.Items = &node
			n.present |= presItems
		},
		values: func(key, scope string) {
			node := nodeFromJSON(m[key], scope, memo, wireValues(wire))
			n.Values = &node
			n.present |= presValues
		},
	})

	// Props holds every attribute that is not structural, as written:
	// logicalType, precision, and scale appear here beside the values we
	// parsed from them above. The structural reads above recorded their
	// verdicts in n.present, so the routing decodes nothing a second time. A
	// reserved key whose value is the wrong JSON type set nothing above, and
	// stays in Props, so that Schema writes it back for a parse to reject.
	for k, v := range m {
		set := true
		switch k {
		case "logicalType", "precision", "scale":
			set = false
		case "aliases":
			set = n.present.has(presAliases)
		case "namespace":
			set = n.present.has(presNamespace)
		case "default":
			set = n.HasEnumDefault
		}
		if set && schemaReservedKeyForObject(k, v, n.Type, "", n.present) {
			continue
		}
		if n.Props == nil {
			n.Props = make(map[string]any)
		}
		n.Props[k] = v
	}

	return n
}

// metadataField builds one SchemaField from its raw field object and
// already-built type node. flatType, non-nil for a flat-form field, is the
// lifted key set. We keep the keys the lift routed into the type out of Props,
// and the routed doc belongs to the lifted type rather than the field, as
// the wire lift routes it. wf is the compiled field, whose default the
// parse validated and coerced; a field inside a stray body has none and
// carries its default as written.
func metadataField(fm map[string]any, typ SchemaNode, flatType map[string]any, wf *fieldNode) SchemaField {
	sf := SchemaField{Type: typ}
	getString(fm, "name", &sf.Name)
	if d, ok := fm["default"]; ok {
		sf.Default = d
		if wf != nil {
			sf.Default = metadataDefault(wf.defaultVal, wf.node)
		}
		sf.HasDefault = true
	}
	if flatType == nil {
		sf.docSet = getString(fm, "doc", &sf.Doc)
	}
	// Field aliases read through the parser's own decode (stringSliceFrom):
	// bound fields are parse-validated and stray-fields elements are
	// shape-checked before this runs, so the gate never declines here. It
	// exists so this path cannot coerce a malformed body.
	if ss, ok, err := stringSliceFrom(fm, "aliases"); err == nil && ok {
		sf.Aliases = ss
	}
	getString(fm, "order", &sf.Order)
	// We consume the exact-lowercase field reserved keys into the SchemaField
	// attributes above and preserve every other key verbatim, a case-variant
	// spelling of a reserved key included, which is an ordinary custom
	// property. Same rule as the type-object Props routing
	// (schemaReservedKeyForObject), for a value of the wrong type as well.
	for k, v := range fm {
		if fieldReservedKeys[k] && (k != "aliases" || sf.Aliases != nil) && (k != "order" || sf.Order != "") {
			continue
		}
		if _, routed := flatType[k]; routed {
			continue
		}
		if sf.Props == nil {
			sf.Props = make(map[string]any)
		}
		sf.Props[k] = v
	}
	return sf
}

// metadataDefault converts a field's wire default, which the parse validated
// and coerced, into the Go form [SchemaField.Default] promises: int32 for
// int, int64 for long, float32 for float, float64 for double, with
// containers rebuilt leaf by leaf. A union narrows along the branch the wire
// selected, so the metadata cannot report a branch the encoder does not
// fill. Every container and byte slice is a fresh copy: the wire value is
// shared by every Root call and must not be reachable through the tree we
// hand back.
func metadataDefault(val any, node *schemaNode) any {
	if node == nil {
		return deepCopyTree(val)
	}
	switch node.kind {
	case "int":
		if n, err := defaultAsInt32(val); err == nil {
			return n
		}
	case "long":
		if n, err := defaultAsInt64(val); err == nil {
			return n
		}
	case "float":
		if f, err := defaultAsFloat(val, 32); err == nil {
			return float32(f)
		}
	case "double":
		if f, err := defaultAsFloat(val, 64); err == nil {
			return f
		}
	case "bytes", "fixed":
		if b, ok := val.([]byte); ok {
			return bytes.Clone(b)
		}
	case "union":
		if branch, v, err := pickedBranch(val, node); err == nil {
			return metadataDefault(v, node.branches[branch])
		}
	case "record":
		if m, ok := val.(map[string]any); ok {
			out := make(map[string]any, len(m))
			for k, v := range m {
				out[k] = normalizeJSONValue(v)
			}
			for _, f := range node.fields {
				if v, ok := m[f.name]; ok {
					out[f.name] = metadataDefault(v, f.node)
				}
			}
			return out
		}
	case "array":
		if a, ok := val.([]any); ok {
			out := make([]any, len(a))
			for i, v := range a {
				out[i] = metadataDefault(v, node.items)
			}
			return out
		}
	case "map":
		if m, ok := val.(map[string]any); ok {
			out := make(map[string]any, len(m))
			for k, v := range m {
				out[k] = metadataDefault(v, node.values)
			}
			return out
		}
	}
	return val
}

// decimalConsumesPrecisionScale reports whether a type object with the given
// type and logicalType, matched exactly as written, is a recognized decimal
// carrier, the one placement where the parser consumes and validates
// "precision"/"scale". Everywhere else they are inert metadata.
func decimalConsumesPrecisionScale(typ, logical string) bool {
	return logical == "decimal" && (typ == "bytes" || typ == "fixed")
}

// logicalCarrier reads the keys a logical type depends on from the type
// object m into a parse-tree object, the input of the parser's own logical
// checks. A key whose body is malformed reads as absent.
//
// The body is in fillLogicalCarrier so that this wrapper inlines, and a caller
// that only reads the object gets it on the stack.
func logicalCarrier(m map[string]any) *aobject {
	o := &aobject{}
	fillLogicalCarrier(o, m)
	return o
}

func fillLogicalCarrier(o *aobject, m map[string]any) {
	o.Type, _ = m["type"].(string)
	o.Logical, _ = m["logicalType"].(string)
	o.Precision, _ = intPtrFrom(m, "precision")
	o.Scale, _ = intPtrFrom(m, "scale")
	if v, ok := m["size"]; ok {
		if l, err := decodeLaxInt("size", v); err == nil {
			o.Size = &l
		}
	}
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
	// We read each key as Schema writes it: from the field when set,
	// otherwise from Props, which the parse reads.
	o := &aobject{Type: n.Type, Logical: n.LogicalType}
	if !logicalFieldWins(n, "logicalType") {
		o.Logical, _ = n.Props["logicalType"].(string)
	}
	if o.Logical != "decimal" && logicalUnderlyingAccept[o.Logical] == nil {
		return false
	}
	// We ask the parser's own checks, so the answer is the codec's.
	if n.Type == "fixed" {
		size := laxInt(n.Size)
		o.Size = &size
	}
	if o.Logical == "decimal" {
		var perr, serr error
		o.Precision, perr = n.logicalParam("precision", n.Precision)
		o.Scale, serr = n.logicalParam("scale", n.Scale)
		if perr != nil || serr != nil {
			return false
		}
	}
	return o.validateLogical() == nil && o.Logical != ""
}

// logicalParam returns the decimal parameter v, the field for the Props key
// k, when it is set, and otherwise Props[k] read as the parse reads it.
func (n *SchemaNode) logicalParam(k string, v int) (*int, error) {
	if logicalFieldWins(n, k) {
		return &v, nil
	}
	return intPtrFrom(n.Props, k)
}

// fieldLogicalLift runs the parser's field-level logical lift
// (liftFieldLogicalIntoType) for a record field with attributes fm and type
// tv as written, over the top level of the type, which is all the lift reads.
// It returns the union branch the lift chose, or -1 for the type itself, and
// the object there after the lift; ok is false when the field lifts nothing.
func fieldLogicalLift(fm map[string]any, tv any) (branch int, target *aobject, ok bool) {
	f := afield{Type: &aschema{}}
	if f.Logical, _ = fm["logicalType"].(string); f.Logical == "" {
		return 0, nil, false
	}
	f.Precision, _ = intPtrFrom(fm, "precision")
	f.Scale, _ = intPtrFrom(fm, "scale")
	switch t := tv.(type) {
	case string:
		f.Type.primitive = t
	case map[string]any:
		f.Type.object = logicalCarrier(t)
	case []any:
		// A branch that is neither a string nor an object (a nested union)
		// stays empty: the lift changes nothing there, as in the parser.
		f.Type.union = make([]aschema, len(t))
		for i, b := range t {
			switch b := b.(type) {
			case string:
				f.Type.union[i].primitive = b
			case map[string]any:
				f.Type.union[i].object = logicalCarrier(b)
			}
		}
	}
	t := f.liftTarget()
	if t == nil {
		return 0, nil, false
	}
	f.liftFieldLogicalIntoType()
	if t.object == nil {
		return 0, nil, false
	}
	branch = -1
	for i := range f.Type.union {
		if &f.Type.union[i] == t {
			branch = i
		}
	}
	return branch, t.object, true
}

// reportFieldLogicalLift sets the logical type that the parser lifts from the
// record field fm on typ, the field's type node, or on the union branch of
// typ that the lift chose, so the tree reports the logical type the lift puts
// there. tv is the field's type as written.
func reportFieldLogicalLift(fm map[string]any, tv any, typ *SchemaNode) {
	branch, target, ok := fieldLogicalLift(fm, tv)
	if !ok {
		return
	}
	node := typ
	if branch >= 0 {
		node = &typ.Branches[branch]
	}
	node.LogicalType, node.Precision, node.Scale = reportedLogical(target)
}

// unliftFieldType is reportFieldLogicalLift's inverse for emission. tj is the
// JSON we emitted for f's type, and the lift picks a target object in tj: the
// type itself, or one of its union branches. When the field's own Props lift
// the same values back on parse, we remove a logicalType, precision, or scale
// key from that object where the node behind it (f.Type, or the chosen branch
// of f.Type) does not hold the key in its Props, and we write back the value
// it does hold. A rebuild then keeps the field-level form as written, rather
// than also writing the values on the type.
//
// drop lists the field's keys to leave out. We set it where Schema wrote a
// definition in place of a reference at the lift's target: the lift targets
// no reference, so the field's keys did nothing in the original.
func unliftFieldType(d *deduper, depth int, b *walkBudget, f *SchemaField, tj any) (out any, drop []string) {
	branch, _, ok := fieldLogicalLift(f.Props, tj)
	if !ok {
		return tj, nil
	}
	node := &f.Type
	m, _ := tj.(map[string]any)
	union, isUnion := tj.([]any)
	if isUnion {
		if branch < 0 || branch >= len(union) || branch >= len(node.Branches) {
			return tj, nil
		}
		node = &node.Branches[branch]
		m, _ = union[branch].(map[string]any)
	}
	if m == nil {
		return tj, nil
	}
	// Where Schema wrote a definition in place of a reference, node is the
	// reference and m is the definition. m's keys are the definition's own
	// and stay. The lift targets no reference, so the field's keys did
	// nothing in the original, and we leave them out rather than let the
	// parse lift them onto the definition. We ask toJSONWalk's own splice
	// tests, since comparing m's type with node.Type misses a type named
	// after its own kind (a fixed named "fixed"). A reference the walk did
	// not splice emits its name, where the lift finds no target.
	if d.ns.stampedRef(node) || d.spliced[node] {
		return tj, []string{"logicalType", "precision", "scale"}
	}
	// A key the type wrote goes back as written, where a set LogicalType,
	// Precision, or Scale won over it, and the relift below checks that the
	// field's keys lift the same result onto the type.
	stripped := maps.Clone(m)
	for _, k := range [...]string{"logicalType", "precision", "scale"} {
		switch w, written := node.Props[k]; {
		case !written:
			delete(stripped, k)
		case logicalFieldWins(node, k) && w != m[k]:
			// m[k] is a string or an int, so the comparison cannot panic.
			stripped[k] = boundedSerializableValue(d, depth, b, w)
		default:
			// The node wrote w to m, from its Props or from the field that
			// holds the same value, bounded and charged, so stripped has it.
		}
	}
	// A primitive left with nothing but its type emits bare, as it was
	// written.
	var bare any = stripped
	if t, ok := stripped["type"].(string); ok && len(stripped) == 1 {
		if _, prim := serPrimitive[t]; prim {
			bare = t
		}
	}
	out = bare
	if isUnion {
		branches := slices.Clone(union)
		branches[branch] = bare
		out = branches
	}
	_, relifted, ok := fieldLogicalLift(f.Props, out)
	if !ok {
		return tj, nil
	}
	l, p, s := reportedLogical(relifted)
	if l != node.LogicalType || p != node.Precision || s != node.Scale {
		return tj, nil
	}
	return out, nil
}

// schemaKeyBinds reports whether a type object of the given kind/logical
// binds reserved key k with raw value v: strayKeyBinds for the keys the kind
// alone decides, plus the two that also depend on the value or the logical.
// schemaReservedKeyForObject asks this once rather than enumerating consumed
// keys; a hand-written list once dropped type-level "default" and "order".
func schemaKeyBinds(k string, v any, typ, logical string) bool {
	switch k {
	case "precision", "scale":
		// Decimal parameters only on a recognized carrier; anywhere else
		// the pair is inert metadata (#71).
		return decimalConsumesPrecisionScale(typ, logical)
	case "logicalType":
		// Consumed only when string-typed: a non-string value can never
		// name a logical, so it is an ordinary custom property (Java reads
		// only textual logicalType props; fastavro and goavro treat any
		// non-matching value as inert). Mirrors the parse arm's
		// string-conditional read.
		_, isString := v.(string)
		return isString
	}
	return strayKeyBinds(typ, k)
}

// schemaReservedKeyForObject reports whether key k with value v on a type
// object of the given kind/logical is consumed or structurally carried, and
// so kept out of props. The parser's extra properties and [Schema.Root]'s
// Props keep logicalType, precision, and scale without asking, and a wrapped
// reference's merged props ask about every key. Reserved names match only
// their exact lowercase spelling. A reserved key stays out of props in two
// ways: the kind binds it, or the kind does not bind it but carries it as
// written on a structural field, which needs both a field and a body of that
// key's shape. A key that is neither goes only to props, which is where
// type-level "default" and "order" go; Java and fastavro keep both as
// properties too.
//
// present carries the shape verdicts the caller's decoding arms recorded,
// so the routing never decodes a body itself; a caller with no arms asks
// strayPresence for the one key in hand.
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
