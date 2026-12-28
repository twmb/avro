package avro

import (
	"cmp"
	"encoding"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"reflect"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestGenerative_SchemaNodeWalkers builds random SchemaNode graphs, shapes our
// own code never builds included, and checks the exported walkers of a
// hand-built tree against each other: Schema, SchemaFor with a CustomType
// whose Schema is the tree, ExpandReferences, and Root of the result.
//
// The nets beside it each cross the axes of a bug found earlier. This one
// names no bug: the generator points Items and Values anywhere, stores value
// copies anywhere, shares and reslices Fields and Branches, and fills Props
// with values no parse builds, and the checks hold for every input.
//
// Each seed replays: the case's subtest name is its seed, and a failure logs
// what the generator did to build the tree.
func TestGenerative_SchemaNodeWalkers(t *testing.T) {
	cases := uint64(2000)
	if raceEnabled {
		// The race detector slows each case, and CI's test job runs with
		// it.
		cases = 200
	}
	w := new(genWorker)
	t.Cleanup(w.close)
	converted, twins := 0, 0
	shapes := map[string]int{}
	for seed := range cases {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			c := genSchemaNodeCase(rand.New(rand.NewPCG(seed, 0x5eed)), genBaseFor(seed))
			for _, k := range genShapeKinds {
				if strings.Contains(strings.Join(c.shape, "; "), k) {
					shapes[k]++
				}
			}
			fails, ok := checkSchemaNodeWalkers(w, c.root)
			if ok {
				converted++
			}
			twinFails, twinOK := checkRenamedTwin(w, func() *SchemaNode {
				return genSchemaNodeCase(rand.New(rand.NewPCG(seed, 0x5eed)), genBaseFor(seed)).root
			}, genOddNames[seed%uint64(len(genOddNames))])
			if twinOK {
				twins++
			}
			genReport(t, c, append(fails, twinFails...))
		})
	}
	// The checks after Schema run only on a tree that converts, and a
	// mutation can find a bug only while the generator still makes it. The race
	// detector's 200 cases are too few to have every mutation.
	t.Logf("%d of %d trees convert; cases per mutation: %v", converted, cases, shapes)
	if converted < int(cases)/5 {
		t.Errorf("only %d of %d trees convert; the round-trip checks barely run", converted, cases)
	}
	if twins < int(cases)/10 {
		t.Errorf("only %d of %d renamed trees convert; the twin check barely runs", twins, cases)
	}
	for _, k := range genShapeKinds {
		if shapes[k] < int(cases)/200 && !raceEnabled {
			t.Errorf("only %d of %d cases have %q", shapes[k], cases, k)
		}
	}
}

// genShapeKinds holds a phrase from the note of each mutation and base shape,
// so the test can count the cases with each.
var genShapeKinds = []string{
	"Items ->", "Values ->", "value copy of", "shared through several pointers", "resliced into",
	"holding its own owner", "lifts", "prop", "stray attribute", "zeroed", "retyped", "chain of", "shadowed short name",
	"fan-out", "record of", "extracted", "edited the extracted", "before any definition", "second definition",
	"at a slot before it", "nested records referencing each other", "second Root tree", "references from two Root trees",
}

// FuzzSchemaNodeWalkers runs the same checks on graphs the fuzzer steers. base
// picks a starting shape from the nets beside this one, and choices drives
// the generator's decisions, one byte each, before seed takes over.
func FuzzSchemaNodeWalkers(f *testing.F) {
	for i := range genStampedBase + 1 {
		f.Add(uint8(i), uint64(i), []byte{})
		f.Add(uint8(i), uint64(i), []byte{0, 1, 2, 3, 4, 5, 6, 7})
	}
	f.Add(uint8(255), uint64(0), []byte{})
	w := new(genWorker)
	f.Cleanup(w.close)
	f.Fuzz(func(t *testing.T, base uint8, seed uint64, choices []byte) {
		r := rand.New(&genByteSource{b: choices, pcg: rand.NewPCG(seed, 0x5eed)})
		b := int(base)
		if b > genStampedBase {
			b = -1
		}
		c := genSchemaNodeCase(r, b)
		fails, _ := checkSchemaNodeWalkers(w, c.root)
		genReport(t, c, fails)
	})
}

// genByteSource is a rand source that reads the fuzzer's bytes first, one per
// draw so that one byte flips one decision, and then a seeded PCG.
type genByteSource struct {
	b   []byte
	pcg *rand.PCG
}

func (s *genByteSource) Uint64() uint64 {
	if len(s.b) == 0 {
		return s.pcg.Uint64()
	}
	v := s.b[0]
	s.b = s.b[1:]
	return uint64(v) * 0x0101010101010101
}

// genBaseFor returns the base shape a seed starts from: one seed in four
// starts from a net's shape, one in eight each from genNested, genShadowed,
// and genStamped, and the rest from a generated tree.
func genBaseFor(seed uint64) int {
	switch {
	case seed%4 == 0:
		return int(seed/4) % len(genBaseShapes)
	case seed%8 == 1:
		return genNestedBase
	case seed%8 == 3:
		return genShadowedBase
	case seed%8 == 5:
		return genStampedBase
	}
	return -1
}

// genNestedBase, genShadowedBase, and genStampedBase are the base indexes
// that start a case from genNested, genShadowed, and genStamped.
var (
	genNestedBase   = len(genBaseShapes)
	genShadowedBase = genNestedBase + 1
	genStampedBase  = genShadowedBase + 1
)

// genCase is a generated graph and what the generator did to build it.
type genCase struct {
	root  *SchemaNode
	shape []string
}

// genFailure is one check that failed on one walker.
type genFailure struct {
	check, walker, detail string
}

// genReport fails t for each failure, and logs what built the case.
func genReport(t *testing.T, c *genCase, fails []genFailure) {
	t.Helper()
	for _, f := range fails {
		t.Errorf("%s on %s: %s", f.check, f.walker, f.detail)
	}
	if len(fails) > 0 {
		t.Logf("shape: %s", strings.Join(c.shape, "; "))
	}
}

//////////////////////////////////////////////////////////////////////////////
// The generator
//////////////////////////////////////////////////////////////////////////////

var (
	genShortNames = []string{"N", "M", "R"}
	genSpaces     = []string{"", "a", "b"}
	genPrimitives = []string{"null", "boolean", "int", "long", "float", "double", "string", "bytes"}
	genKinds      = []string{"record", "error", "enum", "fixed", "array", "map", "union", "int", "string", "N", "a.N", ""}
	genPropKeys   = []string{"x-a", "x-b", "type", "name", "namespace", "doc", "aliases", "items", "values", "fields", "symbols", "size", "logicalType", "precision", "scale", "default", "order", "Aliases"}
	genLogicals   = []struct{ typ, logical string }{
		{"int", "date"}, {"int", "time-millis"}, {"long", "time-micros"}, {"long", "timestamp-millis"},
		{"long", "timestamp-micros"}, {"long", "timestamp-nanos"}, {"long", "local-timestamp-millis"},
		{"string", "uuid"}, {"bytes", "decimal"}, {"bytes", "big-decimal"}, {"string", "date"}, {"long", "x-custom"},
	}
)

// schemaGen builds one random graph. Every node is at its final address when
// we write it, so a later mutation can point at it.
type schemaGen struct {
	r     *rand.Rand
	root  *SchemaNode
	left  int // nodes fill may still write before it writes only leaves
	shape []string

	// defs and byName are the named types written so far, which a reference
	// may name. register rebuilds them, with the other lists, from what root
	// reaches.
	defs   []*SchemaNode
	byName map[string]*SchemaNode
	nodes  []*SchemaNode // reachable nodes, in walk order
	slots  []*SchemaNode // reachable nodes that live in a Fields or Branches slice
	fields []*SchemaField
	parent map[*SchemaNode]*SchemaNode
}

// genMaxExpanded bounds what a case's tree unfolds to. Schema's walk of a
// shared node runs once per path, up to a node budget of 2^20 that the walk
// uses up in about a second, and a case runs a dozen walks. The nets beside
// this one cover the budget itself.
const genMaxExpanded = 1 << 13

func genSchemaNodeCase(r *rand.Rand, base int) *genCase {
	for {
		g := &schemaGen{r: r, byName: map[string]*SchemaNode{}, left: 8 + r.IntN(40)}
		if base == genNestedBase {
			g.root = genNested(r)
			g.note("nested records referencing each other")
			table := new(nameTable[*SchemaNode])
			collectNamedTypes(g.root, table)
			if table.shadowed() {
				g.note("shadowed short name")
			}
		} else if base == genShadowedBase {
			g.root = genShadowed(r)
			g.note("shadowed short name")
		} else if base == genStampedBase {
			g.root = genStamped(r)
			g.note("references from two Root trees")
		} else if base >= 0 {
			g.root = genBaseShapes[base].build()
			g.note("base %s", genBaseShapes[base].name)
		} else {
			g.root = new(SchemaNode)
			g.fill(g.root, "", 0)
		}
		// Most mutations leave a tree that does not convert, and none of the
		// walks genShadowed's references are for runs on such a tree.
		mutations := r.IntN(6)
		if base == genShadowedBase || base == genStampedBase {
			mutations = r.IntN(2)
		}
		for range mutations {
			g.mutate()
		}
		if r.IntN(4) == 0 {
			g.register()
			g.refCopy()
		}
		if genExpandedSize(g.root) <= genMaxExpanded {
			return &genCase{root: g.root, shape: g.shape}
		}
	}
}

// testNS returns a new namespaces, which marshals a namespace in Props that is
// not a Go string as the walks do. A nil namespaces is for a tree that Parse
// built, and a hand-built tree can have such a namespace.
func testNS() *namespaces {
	b := newWalkBudget()
	return &namespaces{b: &b}
}

func nodeFullname(n *SchemaNode) string      { return testNS().fullnameOf(n) }
func nodeIsStampedRef(n *SchemaNode) bool    { return testNS().stampedRef(n) }
func nodeRefTargetAgrees(n *SchemaNode) bool { return testNS().agrees(n) }

// genOddNames are the names that also name a kind of type.
var genOddNames = []string{"union", "array", "map", "record", "enum", "fixed", "error"}

// genStampReach returns every node that n and the definitions its stamps name
// reach.
func genStampReach(n *SchemaNode) (all []*SchemaNode) {
	seen := map[*SchemaNode]bool{}
	for work := []*SchemaNode{n}; len(work) > 0; {
		m := work[len(work)-1]
		work = work[:len(work)-1]
		if m == nil || seen[m] {
			continue
		}
		for _, m := range genReach(m) {
			if !seen[m] {
				seen[m] = true
				all, work = append(all, m), append(work, m.refTarget)
			}
		}
	}
	return all
}

// genRename renames each type of short name from to to, in every node that
// genStampReach returns.
func genRename(n *SchemaNode, from, to string) {
	name := func(s string) string {
		if s == from || strings.HasSuffix(s, "."+from) {
			return strings.TrimSuffix(s, from) + to
		}
		return s
	}
	for _, m := range genStampReach(n) {
		m.Type, m.Name = name(m.Type), name(m.Name)
	}
}

// genHasKindKey reports whether f has, beside its type, a key that a kind
// declares itself with. The parser reads such a field whose type names a kind
// as the definition of one: {"name":"f","type":"enum","symbols":["A"]}.
func genHasKindKey(f *SchemaField) bool {
	return slices.ContainsFunc([]string{"fields", "symbols", "items", "values", "size", "name"}, func(k string) bool { _, has := f.Props[k]; return has })
}

// checkRenamedTwin builds one tree twice, and renames its N to odd, which also
// names a kind, in one, and to a plain name in the other. What a type is named
// changes nothing else, so every walker must treat the two alike, and where
// Schema converts the tree, SchemaFor must convert it under each option, except
// for a tree at the depth limit, which SchemaFor puts in a record.
//
// Four trees are left out, whose meaning the rename changes: one with a bare
// node of Type odd, which becomes a reference, one with a reference to N that
// has more than its Type, or a field with a kind's keys beside one, which
// becomes a declaration, one that names a "union" that nothing defines, which
// is an empty union, and one whose union has a kind and a type of its name,
// whose tags would be the same. ok reports that the trees convert.
func checkRenamedTwin(w *genWorker, build func() *SchemaNode, odd string) (fails []genFailure, ok bool) {
	const plain = "Zq"
	n, twin := build(), build()
	toN := func(m *SchemaNode) bool { return m.Type == "N" || strings.HasSuffix(m.Type, ".N") }
	for _, m := range genStampReach(n) {
		bare := m.Name == "" && m.Items == nil && m.Values == nil && len(m.Fields) == 0 && (odd != "union" || len(m.Branches) == 0) && len(m.Symbols) == 0 && m.Size == 0
		if m.Type == odd && bare || toN(m) && (!nodeCarriesOnlyType(m) || m.Branches != nil) {
			return nil, false
		}
		for i := range m.Fields {
			if f := &m.Fields[i]; toN(&f.Type) && genHasKindKey(f) {
				return nil, false
			}
		}
	}
	genRename(n, "N", odd)
	genRename(twin, "N", plain)
	// A logicalType of a string type of its own marshals as the same string.
	typed := func(props map[string]any) {
		if l, ok := props["logicalType"].(string); ok {
			props["logicalType"] = pinnedNamedString(l)
		}
	}
	for _, m := range genStampReach(twin) {
		typed(m.Props)
		for i := range m.Fields {
			typed(m.Fields[i].Props)
		}
	}
	schemaFor := func(n *SchemaNode, opts ...SchemaOpt) (*Schema, error) {
		return SchemaFor[customHolder](append(opts, CustomType{GoType: reflect.TypeFor[customValue](), Schema: n})...)
	}
	for _, c := range []struct {
		name string
		run  func(*SchemaNode) (*Schema, error)
	}{
		{"Schema", func(n *SchemaNode) (*Schema, error) { return n.Schema() }},
		{"ExpandReferences", func(n *SchemaNode) (*Schema, error) { return n.ExpandReferences().Schema() }},
		{"SchemaFor", func(n *SchemaNode) (*Schema, error) { return schemaFor(n) }},
		{"SchemaFor WithNamespace", func(n *SchemaNode) (*Schema, error) { return schemaFor(n, WithNamespace("x")) }},
		{"SchemaFor WithName", func(n *SchemaNode) (*Schema, error) { return schemaFor(n, WithName("x.Y")) }},
	} {
		var s, ts *Schema
		var err, terr error
		if p := w.guard(func() { s, err = c.run(n); ts, terr = c.run(twin) }); p != "" {
			return append(fails, genFailure{"renamed-twin", c.name, p}), ok
		}
		// Schema can refuse the tree for another reason before it reaches the
		// "union" that nothing defines, so we ask at every option. A tree that
		// Schema converts has no such name.
		if !ok && odd == "union" && terr != nil && strings.Contains(terr.Error(), "unknown ") && strings.Contains(terr.Error(), `"`+plain+`"`) {
			return fails, false
		}
		if c.name == "Schema" {
			if err != nil && strings.Contains(err.Error(), "duplicate union type") {
				return nil, false
			}
			ok = terr == nil
		} else if ok && terr != nil && !strings.Contains(terr.Error(), "nests deeper") {
			fails = append(fails, genFailure{"option-parity", c.name, "Schema converts the tree: " + terr.Error()})
		}
		if got, want := genCanon(s, err), strings.ReplaceAll(genCanon(ts, terr), plain, odd); got != want {
			fails = append(fails, genFailure{"renamed-twin", c.name, fmt.Sprintf("N renamed to %s: %s\n  N renamed to %s: %s", odd, genTrunc(genOutcome(s, err)), plain, genTrunc(genOutcome(ts, terr)))})
		}
	}
	return fails, ok
}

// genExpandedSize estimates the nodes a walk of n unfolds to: a shared node
// counts once per path, a named type's body once per fullname, and a cycle
// stops where it closes.
func genExpandedSize(n *SchemaNode) int {
	// Under a key that its node's kind does not have, such as values on an
	// array, Schema writes each definition in full every time.
	type at struct {
		n      *SchemaNode
		inProp bool
	}
	memo := map[at]int{}
	onPath := map[*SchemaNode]bool{}
	named := map[string]bool{}
	var size func(m *SchemaNode, inProp bool, depth int) int
	size = func(m *SchemaNode, inProp bool, depth int) int {
		if m == nil || depth > maxSchemaJSONDepth+10 {
			return 0
		}
		if onPath[m] {
			return 1
		}
		if v, ok := memo[at{m, inProp}]; ok {
			return v
		}
		if isNamedKind(m.Type) && m.Name != "" && !inProp {
			if fn := nodeFullname(m); named[fn] {
				return 1
			} else {
				named[fn] = true
			}
		}
		onPath[m] = true
		total := 1
		add := func(v int) { total = min(total+v, 1<<30) }
		add(size(m.Items, inProp || m.Type != "array", depth+1))
		add(size(m.Values, inProp || m.Type != "map", depth+1))
		for i := range m.Fields {
			add(size(&m.Fields[i].Type, inProp || !isRecordKind(m.Type), depth+1))
		}
		for i := range m.Branches {
			add(size(&m.Branches[i], inProp || m.Type != "union", depth+1))
		}
		delete(onPath, m)
		memo[at{m, inProp}] = total
		return total
	}
	return size(n, false, 0)
}

func (g *schemaGen) note(format string, args ...any) {
	if len(g.shape) < 40 {
		g.shape = append(g.shape, fmt.Sprintf(format, args...))
	}
}

func genDesc(n *SchemaNode) string {
	if n.Name != "" {
		return fmt.Sprintf("%s %q", n.Type, n.Name)
	}
	return strconv.Quote(n.Type)
}

// fill writes a random node at dst. ns is the scope dst's names resolve in.
func (g *schemaGen) fill(dst *SchemaNode, ns string, depth int) {
	g.left--
	k := g.r.IntN(100)
	if g.left <= 0 || depth >= 6 {
		k = g.r.IntN(36)
	}
	switch {
	case k < 20:
		dst.Type = genPrimitives[g.r.IntN(len(genPrimitives))]
	case k < 27:
		g.logical(dst)
	case k < 36:
		g.ref(dst, ns)
	case k < 50:
		g.named(dst, "record", ns, depth)
	case k < 52:
		g.named(dst, "error", ns, depth)
	case k < 59:
		g.named(dst, "enum", ns, depth)
	case k < 66:
		g.named(dst, "fixed", ns, depth)
	case k < 75:
		dst.Type, dst.Items = "array", new(SchemaNode)
		g.fill(dst.Items, ns, depth+1)
	case k < 84:
		dst.Type, dst.Values = "map", new(SchemaNode)
		g.fill(dst.Values, ns, depth+1)
	case k < 98:
		g.union(dst, ns, depth)
	default:
		g.note("zero node")
	}
	if g.r.IntN(12) == 0 {
		g.props(&dst.Props)
	}
}

// named writes a named type of kind at dst, with a name and namespace in one
// of the spellings a caller can write. When the fullname has a definition
// already, we mostly write a reference to it or a value copy of it instead.
func (g *schemaGen) named(dst *SchemaNode, kind, ns string, depth int) {
	dst.Type = kind
	short, space := genShortNames[g.r.IntN(len(genShortNames))], genSpaces[g.r.IntN(len(genSpaces))]
	switch g.r.IntN(5) {
	case 0:
		dst.Name = short
		if space != "" {
			dst.Name = space + "." + short
		}
	case 1:
		dst.Name = short
		if space != "" {
			dst.Props = map[string]any{"namespace": space}
		}
	default:
		dst.Name, dst.Namespace = short, space
	}
	fn := nodeFullname(dst)
	if def := g.byName[fn]; def != nil {
		switch k := g.r.IntN(10); {
		case k < 5:
			*dst = SchemaNode{}
			g.refTo(dst, def, ns)
			return
		case k < 7:
			// def may be an ancestor still being written, and the copy then
			// shares a Fields slice that holds the copy itself.
			*dst = *def
			g.note("value copy of %s", fn)
			return
		}
		g.note("second definition of %s", fn)
	} else {
		g.byName[fn] = dst
		g.defs = append(g.defs, dst)
	}
	if g.r.IntN(8) == 0 {
		dst.Doc = "doc"
	}
	if g.r.IntN(10) == 0 {
		dst.Aliases = []string{"Al"}
	}
	child := testNS().scopeIn(dst, ns)
	switch kind {
	case "record", "error":
		nf := g.r.IntN(4)
		dst.Fields = make([]SchemaField, nf, nf+g.r.IntN(2))
		for i := range dst.Fields {
			f := &dst.Fields[i]
			f.Name = "f" + strconv.Itoa(i)
			g.fill(&f.Type, child, depth+1)
			if f.Type.Precision != 0 && g.r.IntN(2) == 0 {
				g.lift(f)
			} else {
				g.fieldExtras(f)
			}
		}
	case "enum":
		dst.Symbols = []string{"A", "B", "C"}[:g.r.IntN(4)]
		if g.r.IntN(4) == 0 {
			dst.HasEnumDefault, dst.EnumDefault = true, []string{"A", "Z", ""}[g.r.IntN(3)]
		}
	case "fixed":
		dst.Size = g.r.IntN(17)
		switch g.r.IntN(6) {
		case 0:
			dst.LogicalType, dst.Precision, dst.Scale = "decimal", 1+g.r.IntN(8), g.r.IntN(3)
		case 1:
			dst.Size, dst.LogicalType = 12, "duration"
		case 2:
			dst.Size, dst.LogicalType = 16, "uuid"
		}
	}
	if dst.LogicalType == "" && g.r.IntN(6) == 0 {
		dst.Precision, dst.Scale = g.r.IntN(3), g.r.IntN(3)
		if kind != "fixed" { // which a parse drops, as any that misfits
			dst.LogicalType = []string{"decimal", "date", ""}[g.r.IntN(3)]
		}
	}
}

// refTo writes a reference to def at dst, in scope ns: by fullname, by short
// name where that binds def, or by short name anywhere. Some references are
// wrapped, with attributes of their own.
func (g *schemaGen) refTo(dst, def *SchemaNode, ns string) {
	fn := nodeFullname(def)
	space, short := "", fn
	if i := strings.LastIndexByte(fn, '.'); i >= 0 {
		space, short = fn[:i], fn[i+1:]
	}
	switch g.r.IntN(4) {
	case 0:
		dst.Type = short
	case 1:
		dst.Type = fn
		if space == ns {
			dst.Type = short
		}
	default:
		dst.Type = fn
	}
	switch g.r.IntN(8) {
	case 0:
		dst.Doc = "usage"
	case 1:
		dst.Props = map[string]any{"x-tag": "v"}
	case 2:
		dst.LogicalType = "x-wrapped"
	}
}

// ref writes a reference to a type written so far, or to a name that the
// walk may define later or never.
func (g *schemaGen) ref(dst *SchemaNode, ns string) {
	if len(g.defs) > 0 && g.r.IntN(6) != 0 {
		g.refTo(dst, g.defs[g.r.IntN(len(g.defs))], ns)
		return
	}
	dst.Type = genShortNames[g.r.IntN(len(genShortNames))]
	if s := genSpaces[g.r.IntN(len(genSpaces))]; s != "" && g.r.IntN(2) == 0 {
		dst.Type = s + "." + dst.Type
	}
	g.note("reference to %s before any definition", dst.Type)
}

// logical writes a primitive with a logical type, valid or not, set on the
// field or in Props.
func (g *schemaGen) logical(dst *SchemaNode) {
	l := genLogicals[g.r.IntN(len(genLogicals))]
	dst.Type = l.typ
	if g.r.IntN(2) == 0 {
		dst.LogicalType = l.logical
	} else {
		dst.Props = map[string]any{"logicalType": l.logical}
	}
	if l.logical == "decimal" {
		p, s := 1+g.r.IntN(10), g.r.IntN(4)
		if g.r.IntN(2) == 0 {
			dst.Precision, dst.Scale = p, s
		} else {
			if dst.Props == nil {
				dst.Props = map[string]any{}
			}
			dst.Props["precision"], dst.Props["scale"] = genNumber(g.r, p), genNumber(g.r, s)
		}
	}
}

// genNumber returns v as one of the Go types a caller can put in Props.
func genNumber(r *rand.Rand, v int) any {
	switch r.IntN(4) {
	case 0:
		return v
	case 1:
		return float64(v)
	case 2:
		return json.Number(strconv.Itoa(v))
	default:
		return int64(v)
	}
}

func (g *schemaGen) union(dst *SchemaNode, ns string, depth int) {
	dst.Type = "union"
	dst.Branches = make([]SchemaNode, 1+g.r.IntN(3))
	for i := range dst.Branches {
		if i == 0 && g.r.IntN(2) == 0 {
			dst.Branches[i].Type = "null"
			continue
		}
		g.fill(&dst.Branches[i], ns, depth+1)
	}
}

func (g *schemaGen) fieldExtras(f *SchemaField) {
	switch g.r.IntN(12) {
	case 0:
		f.Doc = "fd"
	case 1:
		f.Aliases = []string{"g"}
	case 2:
		f.Order = []string{"ascending", "descending", "ignore", "sideways"}[g.r.IntN(4)]
	case 3:
		f.HasDefault = true
		f.Default = []any{nil, "x", int64(1), 1.5, true, []any{}, map[string]any{}, []byte("b")}[g.r.IntN(8)]
	case 4:
		g.lift(f)
	case 5:
		g.props(&f.Props)
	}
}

// lift writes a field-level logicalType, and for a decimal its precision and
// scale, beside any type the field has, a reference included.
func (g *schemaGen) lift(f *SchemaField) {
	l := []string{"decimal", "uuid", "date", "timestamp-millis", "x-tag", "duration"}[g.r.IntN(6)]
	if f.Props == nil {
		f.Props = map[string]any{}
	}
	f.Props["logicalType"] = l
	if l == "decimal" {
		f.Props["precision"] = genNumber(g.r, 1+g.r.IntN(8))
		if g.r.IntN(2) == 0 {
			f.Props["scale"] = genNumber(g.r, g.r.IntN(3))
		}
	}
	g.note("field %s lifts %s onto %s", f.Name, l, genDesc(&f.Type))
}

// props adds one or two keys to *p, reserved names included.
func (g *schemaGen) props(p *map[string]any) {
	if *p == nil {
		*p = map[string]any{}
	}
	if g.r.IntN(6) == 0 {
		// Two values no parse builds, which a walk may reject for two
		// different reasons.
		(*p)["x-a"], (*p)["x-b"] = g.odd(0), g.odd(0)
		g.note("props x-a=%T x-b=%T", (*p)["x-a"], (*p)["x-b"])
		return
	}
	for range 1 + g.r.IntN(2) {
		k := genPropKeys[g.r.IntN(len(genPropKeys))]
		(*p)[k] = g.value(0)
		g.note("prop %s=%T", k, (*p)[k])
	}
}

// value returns a Props value: mostly a plain one, and otherwise one that no
// parse builds.
func (g *schemaGen) value(depth int) any {
	if depth > 2 || g.r.IntN(3) != 0 {
		return []any{"v", int64(3), 2.5, true, nil, map[string]any{"k": "v"}, []any{"e"}}[g.r.IntN(7)]
	}
	return g.odd(depth)
}

// odd returns a Props value that no parse builds.
func (g *schemaGen) odd(depth int) any {
	switch g.r.IntN(16) {
	case 0:
		return map[string]any{"k": g.value(depth + 1), "j": g.value(depth + 1)}
	case 1:
		return []any{g.value(depth + 1), "x"}
	case 2:
		return []byte{0xff, 0, 'a'}
	case 3:
		return json.RawMessage(`{"r":[1,{"s":null}]}`)
	case 4:
		m := map[string]any{"k": "v"}
		m["self"] = m
		return m
	case 5:
		s := make([]any, 2)
		s[0], s[1] = "x", s
		return s
	case 6:
		return math.NaN()
	case 7:
		return math.Inf(-1)
	case 8:
		return json.Number("1e400")
	case 9:
		return (*int)(nil)
	case 10:
		return map[int]string{1: "a", 2: "b"}
	case 11:
		return "\xff\xfe"
	case 12:
		var v any = "leaf"
		for range maxSchemaJSONDepth + 2 {
			v = map[string]any{"d": v}
		}
		return v
	case 13:
		return map[string]any{"a": func() {}, "b": math.NaN()}
	case 14:
		return map[bool]string{true: "x"}
	default:
		return struct{ A, b int }{1, 2}
	}
}

// register rebuilds the lists of what root reaches, to a depth that keeps a
// long chain from taking over the picks.
func (g *schemaGen) register() {
	g.nodes, g.slots, g.fields = nil, nil, nil
	g.defs, g.byName = nil, map[string]*SchemaNode{}
	g.parent = map[*SchemaNode]*SchemaNode{}
	seen := map[*SchemaNode]bool{}
	var walk func(n, parent *SchemaNode, slot bool, depth int)
	walk = func(n, parent *SchemaNode, slot bool, depth int) {
		if n == nil || seen[n] || depth > 64 {
			return
		}
		seen[n] = true
		g.nodes = append(g.nodes, n)
		g.parent[n] = parent
		if slot {
			g.slots = append(g.slots, n)
		}
		if isNamedKind(n.Type) {
			if fn := nodeFullname(n); fn != "" && g.byName[fn] == nil {
				g.byName[fn] = n
				g.defs = append(g.defs, n)
			}
		}
		walk(n.Items, n, false, depth+1)
		walk(n.Values, n, false, depth+1)
		for i := range n.Fields {
			g.fields = append(g.fields, &n.Fields[i])
			walk(&n.Fields[i].Type, n, true, depth+1)
		}
		for i := range n.Branches {
			walk(&n.Branches[i], n, true, depth+1)
		}
	}
	walk(g.root, nil, false, 0)
}

func (g *schemaGen) pick() *SchemaNode { return g.nodes[g.r.IntN(len(g.nodes))] }

// target picks a node for a pointer or a copy to go to: the root, an ancestor
// of from, a node in a Fields or Branches slice, or any node.
func (g *schemaGen) target(from *SchemaNode) *SchemaNode {
	switch g.r.IntN(5) {
	case 0:
		return g.root
	case 1:
		if from != nil {
			a := from
			for range 1 + g.r.IntN(3) {
				if p := g.parent[a]; p != nil {
					a = p
				}
			}
			return a
		}
	case 2:
		if len(g.slots) > 0 {
			return g.slots[g.r.IntN(len(g.slots))]
		}
	}
	return g.pick()
}

// mutate applies one random change to the graph. The walks of a long chain
// or a wide fan-out take most of a case's time, so those come rarely.
func (g *schemaGen) mutate() {
	g.register()
	r := g.r
	switch k := r.IntN(40); {
	case k < 6:
		p := g.pick()
		tg := g.target(p)
		if p.Type == "map" || p.Type != "array" && r.IntN(2) == 0 {
			p.Values = tg
			g.note("%s Values -> %s", genDesc(p), genDesc(tg))
		} else {
			p.Items = tg
			g.note("%s Items -> %s", genDesc(p), genDesc(tg))
		}
	case k < 12:
		if len(g.slots) == 0 {
			return
		}
		s, x := g.slots[r.IntN(len(g.slots))], g.target(nil)
		inside := false
		for a := g.parent[s]; a != nil && !inside; a = g.parent[a] {
			inside = a == x
		}
		*s = *x
		g.note("value copy of %s in a slot (inside its own subtree: %v)", genDesc(x), inside)
	case k < 15:
		x := g.target(nil)
		for range 2 + r.IntN(2) {
			if p := g.pick(); r.IntN(2) == 0 {
				p.Items = x
			} else {
				p.Values = x
			}
		}
		g.note("%s shared through several pointers", genDesc(x))
	case k < 18:
		src, dst := g.pick(), g.pick()
		switch {
		case len(src.Fields) > 0:
			i := r.IntN(len(src.Fields))
			j := i + r.IntN(len(src.Fields)-i+1)
			dst.Fields = src.Fields[i:j]
			g.note("Fields[%d:%d] of %s resliced into %s", i, j, genDesc(src), genDesc(dst))
		case len(src.Branches) > 0:
			i := r.IntN(len(src.Branches))
			j := i + r.IntN(len(src.Branches)-i+1)
			dst.Branches = src.Branches[i:j]
			g.note("Branches[%d:%d] of %s resliced into %s", i, j, genDesc(src), genDesc(dst))
		}
	case k < 20:
		g.ownSlice(g.pick())
	case k < 23:
		if len(g.fields) > 0 {
			g.lift(g.fields[r.IntN(len(g.fields))])
		}
	case k < 26:
		if len(g.fields) > 0 && r.IntN(2) == 0 {
			g.props(&g.fields[r.IntN(len(g.fields))].Props)
		} else {
			g.props(&g.pick().Props)
		}
	case k < 28:
		g.stray(g.pick())
	case k < 31:
		switch p := g.pick(); r.IntN(4) {
		case 0:
			*p = SchemaNode{}
			g.note("zeroed a node")
		case 1:
			g.note("%s retyped", genDesc(p))
			p.Type = genKinds[r.IntN(len(genKinds))]
		default:
			if len(g.fields) > 0 {
				g.fields[r.IntN(len(g.fields))].Name = ""
				g.note("zeroed a field name")
			}
		}
	case k < 32:
		g.deep(g.pick())
	case k < 33:
		g.fanout(g.pick())
	case k < 34:
		g.wide(g.pick())
	default:
		g.extract(g.pick())
	}
}

// refCopy picks a named record that defines a named type at a field, or writes
// one at a slot, and a slot outside the record's subtree and ancestors. The
// earlier of the two places gets a copy of the record whose field names the
// type instead, and the later one the record. Where the type has no other
// definition, the copy names a type that only a later copy defines.
func (g *schemaGen) refCopy() {
	pos, slot := map[*SchemaNode]int{}, map[*SchemaNode]bool{}
	for i, n := range g.nodes {
		pos[n] = i
	}
	for _, s := range g.slots {
		slot[s] = true
	}
	type at struct {
		x *SchemaNode
		i int
	}
	var defs []at
	for _, n := range g.nodes {
		for i := range n.Fields {
			if t := &n.Fields[i].Type; isRecordKind(n.Type) && nodeFullname(n) != "" && isNamedKind(t.Type) && nodeFullname(t) != "" {
				defs = append(defs, at{n, i})
			}
		}
	}
	if len(defs) == 0 {
		if len(g.slots) == 0 {
			return
		}
		x := g.slots[g.r.IntN(len(g.slots))]
		*x = SchemaNode{Type: "record", Name: "X", Namespace: genSpaces[g.r.IntN(len(genSpaces))], Fields: []SchemaField{
			{Name: "g", Type: SchemaNode{Type: "fixed", Name: "G", Namespace: genSpaces[g.r.IntN(len(genSpaces))], Size: 4}},
		}}
		g.note("%s defining %s in a slot", genDesc(x), genDesc(&x.Fields[0].Type))
		defs = append(defs, at{x, 0})
	}
	d := defs[g.r.IntN(len(defs))]
	under := func(a, b *SchemaNode) bool { // a is b or below it
		for ; a != nil; a = g.parent[a] {
			if a == b {
				return true
			}
		}
		return false
	}
	var slots []*SchemaNode
	for _, s := range g.slots {
		if !under(s, d.x) && !under(d.x, s) && (pos[s] < pos[d.x] || slot[d.x]) {
			slots = append(slots, s)
		}
	}
	if len(slots) == 0 {
		return
	}
	// The name binds the type, by fullname or by a short name in scope, so
	// the copy differs from the record only in how it writes the type.
	fn := nodeFullname(&d.x.Fields[d.i].Type)
	ref := fn
	if ns := testNS().scopeIn(d.x, ""); ns != "" && strings.HasPrefix(fn, ns+".") && g.r.IntN(2) == 0 {
		ref = fn[len(ns)+1:]
	}
	cp := *d.x
	cp.Fields = slices.Clone(d.x.Fields)
	cp.Fields[d.i].Type = SchemaNode{Type: ref}
	if s := slots[g.r.IntN(len(slots))]; pos[s] < pos[d.x] {
		*s = cp
	} else {
		*s, *d.x = *d.x, cp
	}
	g.note("copy of %s naming %s, at a slot before it", genDesc(d.x), ref)
}

// ownSlice writes at dst a node whose Fields or Branches slice holds a copy
// of the node itself, a cycle with no pointer in it.
func (g *schemaGen) ownSlice(dst *SchemaNode) {
	if g.r.IntN(2) == 0 {
		fs := make([]SchemaField, 2)
		fs[0] = SchemaField{Name: "v", Type: SchemaNode{Type: "int"}}
		owner := SchemaNode{Type: "record", Fields: fs}
		if g.r.IntN(3) != 0 {
			owner.Name = "O"
		}
		fs[1] = SchemaField{Name: "self", Type: owner}
		*dst = owner
		g.note("Fields slice holding its own owner %s", genDesc(&owner))
		return
	}
	bs := make([]SchemaNode, 2)
	bs[0].Type = "null"
	rec := &SchemaNode{Type: "record", Name: "B"}
	owner := SchemaNode{Type: "union", Branches: bs}
	rec.Fields = []SchemaField{{Name: "u", Type: owner}}
	if g.r.IntN(2) == 0 {
		bs[1] = owner
	} else {
		bs[1] = *rec
	}
	*dst = owner
	g.note("Branches slice holding its own owner (%s)", genDesc(&bs[1]))
}

// stray sets a structural attribute that p's kind may not bind.
func (g *schemaGen) stray(p *SchemaNode) {
	switch g.r.IntN(7) {
	case 0:
		p.Items = g.target(p)
	case 1:
		p.Values = &SchemaNode{Type: "record", Name: "S", Fields: []SchemaField{{Name: "s", Type: SchemaNode{Type: "int"}}}}
	case 2:
		p.Fields = []SchemaField{{Name: "s", Type: SchemaNode{Type: "N"}}}
	case 3:
		p.Symbols = []string{"X"}
	case 4:
		p.Size = 3
	case 5:
		p.Name = "Stray"
	case 6:
		p.Branches = []SchemaNode{{Type: "int"}}
	}
	g.note("stray attribute on %s", genDesc(p))
}

// deep writes a chain at dst around the depth bounds of the parse and of the
// walks.
func (g *schemaGen) deep(dst *SchemaNode) {
	n := []int{100, maxDepth - 2, maxDepth + 2, maxSchemaJSONDepth - 3, maxSchemaJSONDepth + 3}[g.r.IntN(5)]
	kind := g.r.IntN(5)
	cur := dst
	for i := range n {
		k := kind
		if k == 4 {
			k = g.r.IntN(4)
		}
		*cur = SchemaNode{}
		switch k {
		case 0:
			cur.Type, cur.Items = "array", new(SchemaNode)
			cur = cur.Items
		case 1:
			cur.Type, cur.Values = "map", new(SchemaNode)
			cur = cur.Values
		case 2:
			cur.Type, cur.Branches = "union", []SchemaNode{{Type: "null"}, {}}
			cur = &cur.Branches[1]
		default:
			cur.Type, cur.Name, cur.Fields = "record", "D"+strconv.Itoa(i), []SchemaField{{Name: "f"}}
			cur = &cur.Fields[0].Type
		}
	}
	cur.Type = "int"
	g.note("chain of %d levels (kind %d)", n, kind)
}

// fanout writes at dst a graph that holds a few nodes per level and reaches
// the deepest one 2^depth ways.
func (g *schemaGen) fanout(dst *SchemaNode) {
	depth := 4 + g.r.IntN(7)
	shape := g.r.IntN(4)
	cur := SchemaNode{Type: "long"}
	for i := range depth {
		c := cur
		switch shape {
		case 0:
			cur = SchemaNode{Type: "array", Items: &c, Values: &c}
		case 1:
			cur = SchemaNode{Type: "union", Branches: []SchemaNode{{Type: "array", Items: &c}, {Type: "map", Values: &c}}}
		case 2:
			cur = SchemaNode{Type: "record", Name: "F" + strconv.Itoa(i), Fields: []SchemaField{
				{Name: "a", Type: SchemaNode{Type: "array", Items: &c}}, {Name: "b", Type: SchemaNode{Type: "map", Values: &c}}}}
		default:
			cur = SchemaNode{Type: "record", Name: "F" + strconv.Itoa(i), Fields: []SchemaField{{Name: "a", Type: c}, {Name: "b", Type: c}}}
		}
	}
	*dst = cur
	g.note("fan-out of depth %d (shape %d)", depth, shape)
}

// wide writes at dst a record with many fields.
func (g *schemaGen) wide(dst *SchemaNode) {
	n := 32 + g.r.IntN(200)
	*dst = SchemaNode{Type: "record", Name: "W", Namespace: genSpaces[g.r.IntN(len(genSpaces))], Fields: make([]SchemaField, n)}
	child := testNS().scopeIn(dst, "")
	for i := range dst.Fields {
		f := &dst.Fields[i]
		f.Name = "w" + strconv.Itoa(i)
		g.fill(&f.Type, child, 6)
	}
	g.note("record of %d fields", n)
}

// extract writes at dst a struct copy of a node from the Root tree of a small
// generated schema, or of a genShadowed tree, with the reference stamps Root
// sets, and sometimes edits the copy. It may also write, at another node, a
// node from a second Root tree of the schema, whose stamps name other copies
// of the same definitions, one of which it may edit.
func (g *schemaGen) extract(dst *SchemaNode) {
	sub := &schemaGen{r: g.r, left: 12, byName: map[string]*SchemaNode{}}
	top := new(SchemaNode)
	if g.r.IntN(3) == 0 {
		top = genShadowed(g.r)
	} else {
		sub.named(top, "record", "", 0)
	}
	s, err := top.Schema()
	if err != nil {
		g.note("extract: the source tree does not convert")
		return
	}
	sub.root = s.Root()
	sub.register()
	x := sub.nodes[g.r.IntN(len(sub.nodes))]
	second := g.r.IntN(3) == 0
	if refs := slices.DeleteFunc(slices.Clone(sub.nodes), func(m *SchemaNode) bool { return m.refTarget == nil }); second && len(refs) > 0 {
		x = refs[g.r.IntN(len(refs))]
	}
	*dst = *x
	g.note("extracted %s from Root of %s", genDesc(x), s.String())
	switch g.r.IntN(6) {
	case 0:
		dst.Type = genShortNames[g.r.IntN(len(genShortNames))]
		g.note("edited the extracted Type to %s", dst.Type)
	case 1:
		dst.Namespace = "b"
		g.note("edited the extracted Namespace")
	case 2:
		dst.Doc = "edited"
		g.note("edited the extracted Doc")
	}
	if second {
		// The node at x's place in a second Root tree of the schema, whose
		// stamps name other copies of the definitions that x's stamps name.
		other := &schemaGen{r: g.r, root: s.Root()}
		other.register()
		y := other.nodes[slices.Index(sub.nodes, x)]
		if g.r.IntN(2) == 0 {
			genEditStamped(g.r, y)
			g.note("edited a definition in a second Root tree")
		}
		*g.pick() = *y
		g.note("extracted %s from a second Root tree", genDesc(y))
	}
}

// genEditStamped changes the canonical form of a definition that a stamp in
// y's tree names, if there is one.
func genEditStamped(r *rand.Rand, y *SchemaNode) {
	var named []*SchemaNode
	for _, m := range genReach(y) {
		if m.refTarget != nil {
			named = append(named, m.refTarget)
		}
	}
	if len(named) == 0 {
		return
	}
	switch m := named[r.IntN(len(named))]; m.Type {
	case "fixed":
		m.Size++
	case "enum":
		m.Symbols = append(slices.Clone(m.Symbols), "Z9")
	default:
		m.Fields = append(slices.Clone(m.Fields), SchemaField{Name: "z9", Type: SchemaNode{Type: "int"}})
	}
}

//////////////////////////////////////////////////////////////////////////////
// The base shapes, from the nets beside this one
//////////////////////////////////////////////////////////////////////////////

var genBaseShapes = []struct {
	name  string
	build func() *SchemaNode
}{
	{"recursive record via Items", func() *SchemaNode {
		node := &SchemaNode{Type: "record", Name: "Node", Fields: []SchemaField{{Name: "v", Type: SchemaNode{Type: "int"}}}}
		node.Fields = append(node.Fields, SchemaField{Name: "children", Type: SchemaNode{Type: "array", Items: node}})
		return node
	}},
	{"recursive record via Values", func() *SchemaNode {
		node := &SchemaNode{Type: "record", Name: "Node", Fields: []SchemaField{{Name: "v", Type: SchemaNode{Type: "int"}}}}
		node.Fields = append(node.Fields, SchemaField{Name: "children", Type: SchemaNode{Type: "map", Values: node}})
		return node
	}},
	{"unnamed array cycle", func() *SchemaNode {
		arr := &SchemaNode{Type: "array"}
		arr.Items = arr
		return arr
	}},
	{"unnamed root cycle through a record", func() *SchemaNode {
		arr := &SchemaNode{Type: "array"}
		arr.Items = &SchemaNode{Type: "record", Name: "X", Fields: []SchemaField{{Name: "t", Type: SchemaNode{Type: "map", Values: arr}}}}
		return arr
	}},
	{"field cycle through a record", func() *SchemaNode {
		outer := &SchemaNode{Type: "record", Name: "Outer", Fields: []SchemaField{{Name: "t", Type: SchemaNode{Type: "array"}}}}
		x := &SchemaNode{Type: "record", Name: "X", Fields: []SchemaField{{Name: "back", Type: SchemaNode{Type: "array", Items: &outer.Fields[0].Type}}}}
		outer.Fields[0].Type.Items = x
		return outer
	}},
	{"value copy of a recursive node", func() *SchemaNode {
		node := &SchemaNode{Type: "record", Name: "N", Fields: []SchemaField{{Name: "v", Type: SchemaNode{Type: "int"}}, {Name: "c", Type: SchemaNode{Type: "array"}}}}
		node.Fields[1].Type.Items = node
		return &SchemaNode{Type: "record", Name: "Top", Fields: []SchemaField{{Name: "a", Type: *node}}}
	}},
	{"value-fields DAG", func() *SchemaNode {
		cur := SchemaNode{Type: "D"}
		for i := range 6 {
			cur = SchemaNode{Type: "record", Name: fmt.Sprintf("V%d", i), Fields: []SchemaField{{Name: "a", Type: cur}, {Name: "b", Type: cur}}}
		}
		return &SchemaNode{Type: "record", Name: "Top", Fields: []SchemaField{
			{Name: "d", Type: SchemaNode{Type: "fixed", Name: "D", Size: 2}}, {Name: "v", Type: cur}}}
	}},
	{"one node under two namespaces", func() *SchemaNode {
		u := &SchemaNode{Type: "array", Items: &SchemaNode{Type: "Foo"}}
		return &SchemaNode{Type: "record", Name: "Top", Fields: []SchemaField{
			{Name: "fa", Type: SchemaNode{Type: "record", Name: "Foo", Namespace: "a", Fields: []SchemaField{{Name: "x", Type: SchemaNode{Type: "int"}}}}},
			{Name: "fb", Type: SchemaNode{Type: "record", Name: "Foo", Namespace: "b", Fields: []SchemaField{{Name: "y", Type: SchemaNode{Type: "string"}}}}},
			{Name: "p", Type: SchemaNode{Type: "record", Name: "P", Namespace: "a", Fields: []SchemaField{{Name: "f", Type: SchemaNode{Type: "map", Values: u}}}}},
			{Name: "q", Type: SchemaNode{Type: "record", Name: "Q", Namespace: "b", Fields: []SchemaField{{Name: "g", Type: SchemaNode{Type: "map", Values: u}}}}},
		}}
	}},
	{"stray bodies", func() *SchemaNode {
		x := &SchemaNode{Type: "Foo"}
		fs := []SchemaField{{Name: "f", Type: SchemaNode{Type: "Foo"}}}
		return &SchemaNode{Type: "record", Name: "Top", Fields: []SchemaField{
			{Name: "foo", Type: SchemaNode{Type: "record", Name: "Foo", Fields: []SchemaField{{Name: "v", Type: SchemaNode{Type: "int"}}}}},
			{Name: "arr", Type: SchemaNode{Type: "array", Items: x}},
			{Name: "int-items", Type: SchemaNode{Type: "int", Items: x}},
			{Name: "rec", Type: SchemaNode{Type: "record", Name: "R", Fields: fs}},
			{Name: "int-fields", Type: SchemaNode{Type: "int", Fields: fs}},
		}}
	}},
	{"field lift onto an enum that sets a decimal's parameters", func() *SchemaNode {
		return &SchemaNode{Type: "record", Name: "Top", Fields: []SchemaField{
			{Name: "a", Type: SchemaNode{Type: "enum", Name: "E", LogicalType: "decimal", Precision: 1, Scale: 1, Symbols: []string{"A"}}, Props: map[string]any{"logicalType": "date"}},
			{Name: "b", Type: SchemaNode{Type: "E"}},
		}}
	}},
	{"field lift onto a fixed that sets a scale", func() *SchemaNode {
		return &SchemaNode{Type: "record", Name: "Top", Fields: []SchemaField{
			{Name: "a", Type: SchemaNode{Type: "fixed", Name: "F", Size: 8, Scale: 1}, Props: map[string]any{"logicalType": "decimal", "precision": 2}},
			{Name: "b", Type: SchemaNode{Type: "F"}},
		}}
	}},
	{"field lift beside a reference, from Root", func() *SchemaNode {
		return MustParse(`{"type":"record","name":"Top","fields":[{"name":"p1","type":{"type":"record","name":"P","fields":[
			{"name":"a","type":{"type":"fixed","name":"Q","size":8}},{"name":"b","type":"Q","logicalType":"decimal","precision":4,"scale":1},
			{"name":"c","type":"Q","tag":"keep"}]}},{"name":"p2","type":"P"}]}`).Root()
	}},
	{"nested diamond, from Root", func() *SchemaNode {
		return MustParse(`{"type":"record","name":"W","fields":[{"name":"a","type":{"type":"record","name":"E","fields":[
			{"name":"x","type":{"type":"record","name":"D","namespace":"o","fields":[{"name":"x","type":"long"}]}},{"name":"y","type":"o.D"}]}},
			{"name":"b","type":"E"},{"name":"c","type":{"type":"array","items":"E"}}]}`).Root()
	}},
	{"recursion by name, from Root", func() *SchemaNode {
		return MustParse(`{"type":"record","name":"W","fields":[{"name":"b","type":{"type":"record","name":"B","fields":[
			{"name":"a","type":["null","W"]},{"name":"d","type":{"type":"enum","name":"D","symbols":["A"]}}]}},{"name":"y","type":"B"},{"name":"z","type":"D"}]}`).Root()
	}},
}

//////////////////////////////////////////////////////////////////////////////
// The checks
//////////////////////////////////////////////////////////////////////////////

// genDeadline turns a walk that does not return into a failure. A case's
// walks take milliseconds; the walks that run into the node budget take a
// second.
var genDeadline = raceInflated(20 * time.Second)

// genWorker runs every guarded walk on one goroutine, so a deep walk grows
// that goroutine's stack once rather than once per call. A hang abandons the
// goroutine, and the next call starts another.
type genWorker struct {
	jobs chan func()
}

// close ends the worker's goroutine once its current walk returns.
func (w *genWorker) close() {
	if w.jobs != nil {
		close(w.jobs)
		w.jobs = nil
	}
}

// guard runs fn on the worker and returns what went wrong: a panic with its
// stack, or no return by the deadline. After a hang, fn still runs, so the
// caller stops reading what fn writes.
func (w *genWorker) guard(fn func()) string {
	if w.jobs == nil {
		jobs := make(chan func())
		go func() {
			for job := range jobs {
				job()
			}
		}()
		w.jobs = jobs
	}
	done := make(chan string, 1)
	w.jobs <- func() {
		msg := ""
		defer func() {
			if r := recover(); r != nil {
				msg = fmt.Sprintf("panic: %v\n%s", r, debug.Stack())
			}
			done <- msg
		}()
		fn()
	}
	select {
	case msg := <-done:
		return msg
	case <-time.After(genDeadline):
		w.close()
		return fmt.Sprintf("hang: no return within %v", genDeadline)
	}
}

func genOutcome(s *Schema, err error) string {
	if err != nil {
		return "error: " + err.Error()
	}
	return "ok: " + s.String()
}

func genCanon(s *Schema, err error) string {
	if err != nil {
		return "error"
	}
	return string(s.Canonical())
}

func genTrunc(s string) string {
	if len(s) > 400 {
		return s[:400] + "..."
	}
	return s
}

// genSchemaWork runs the walk behind Schema, as toJSONDedup does, and returns
// the nodes it charged to its budget, the nodes of the JSON it built, and its
// error.
func genSchemaWork(n *SchemaNode) (charged, emitted int, err error) {
	d := new(deduper)
	b := newWalkBudget()
	tree := n.toJSONDedup(d, &b)
	return maxSchemaJSONNodes - b.nodes, genCountJSON(tree, map[uintptr]bool{}, 0), d.err
}

// genCountJSON counts the values in a tree toJSONWalk built.
func genCountJSON(v any, seen map[uintptr]bool, depth int) int {
	if depth > maxSchemaJSONDepth+10 {
		return 0
	}
	n := 1
	switch v := v.(type) {
	case map[string]any:
		if p := reflect.ValueOf(v).Pointer(); seen[p] {
			return 1
		} else {
			seen[p] = true
		}
		for _, e := range v {
			n += genCountJSON(e, seen, depth+1)
		}
	case []any:
		for _, e := range v {
			n += genCountJSON(e, seen, depth+1)
		}
	case []map[string]any:
		for _, e := range v {
			n += genCountJSON(e, seen, depth+1)
		}
	case []string:
		n += len(v)
	}
	return n
}

// genScopes counts the namespaces a walk can resolve names in.
func genScopes(nodes []*SchemaNode) int {
	seen := map[string]bool{"": true}
	for _, n := range nodes {
		if isNamedKind(n.Type) {
			seen[testNS().scopeIn(n, "")] = true
		}
	}
	return len(seen)
}

// checkSchemaNodeWalkers runs every exported walker of a hand-built tree on
// n and returns each check that failed:
//
//   - no panic and no hang;
//   - work bounded by the node count, where a walk counts its work;
//   - n unchanged afterwards;
//   - the names markCycles marks matching a recursive walk's;
//   - ExpandReferences().Schema() and Schema() with the same canonical form
//     and the same compiled types, logical types included, or both failing,
//     and SchemaFor agreeing with Schema, for n alone, for n beside
//     n.ExpandReferences(), and for n beside a CustomType whose types share
//     n's short names;
//   - Schema unchanged when the root, or a pointer, moves to a value copy of
//     its target;
//   - a converted schema that parses again, and Root().Schema() and Schema()
//     of a node extracted from Root with the same canonical form, parsing to
//     the types the parse built there;
//   - the same output or error text from repeated calls;
//   - each named type in n at the same place, by fullname, in the Root tree
//     of the converted schema, each stamp in n naming a type outside n with
//     that type's canonical form there, and each Root stamp naming the type
//     the parse bound.
//
// converted reports whether Schema converted n.
func checkSchemaNodeWalkers(w *genWorker, n *SchemaNode) (fails []genFailure, converted bool) {
	fail := func(check, walker, format string, args ...any) {
		fails = append(fails, genFailure{check, walker, fmt.Sprintf(format, args...)})
	}
	// guard runs one call on w and reports a panic or a hang; false means the
	// case cannot go on.
	guard := func(walker string, fn func()) bool {
		msg := w.guard(fn)
		if msg == "" {
			return true
		}
		check, _, _ := strings.Cut(msg, ":")
		fail(check, walker, "%s", msg)
		return false
	}
	before := genSnapshot(n)
	unchanged := func(walker string) {
		if after := genSnapshot(n); after != before {
			fail("unchanged", walker, "%s", genDiff(before, after))
			before = after
		}
	}
	reach := genReach(n)

	// twice runs a walker twice and checks that the two outcomes agree. It
	// returns the first outcome, its text, and the bytes the second call
	// allocated.
	twice := func(walker string, call func() (*Schema, error)) (s *Schema, err error, out string, allocated uint64, ok bool) {
		var outs [2]string
		for i := range outs {
			var si *Schema
			var ei error
			if !guard(walker, func() { allocated = allocatedBytes(func() { si, ei = call() }) }) {
				return nil, nil, "", 0, false
			}
			outs[i] = genOutcome(si, ei)
			if i == 0 {
				s, err = si, ei
			}
		}
		if outs[1] != outs[0] {
			fail("determinism", walker, "two calls:\n  %s\n  %s", genTrunc(outs[0]), genTrunc(outs[1]))
		}
		return s, err, outs[0], allocated, true
	}
	s, err, out, schemaBytes, ok := twice("Schema", func() (*Schema, error) { return n.Schema() })
	if !ok {
		return fails, false
	}
	want := genCanon(s, err)

	// Schema's work: the nodes its walk charges, against the JSON it builds.
	var charged, emitted int
	var werr error
	if !guard("Schema", func() { charged, emitted, werr = genSchemaWork(n) }) {
		return fails, err == nil
	}
	switch {
	case werr == nil && charged > 8*(emitted+len(reach))+1024:
		fail("work", "Schema", "the walk charged %d nodes to build %d JSON nodes from %d nodes", charged, emitted, len(reach))
	case werr != nil && strings.Contains(werr.Error(), "expands to more than"):
		fail("work", "Schema", "the walk ran out of its budget on a tree that unfolds to about %d nodes: %v", genExpandedSize(n), werr)
	}
	unchanged("Schema")

	// SchemaFor nests the tree in a record, which a schema at the depth bound
	// may not survive, so the wrapped schema says what SchemaFor returns.
	sf, ef, fout, forBytes, ok := twice("SchemaFor", func() (*Schema, error) { return genSchemaFor(n) })
	if !ok {
		return fails, err == nil
	}
	unchanged("SchemaFor")
	wantFor := "error"
	if err == nil {
		wantFor = genCanon(Parse(`{"type":"record","name":"customHolder","fields":[{"name":"M","type":` + s.String() + `}]}`))
	}
	// A nameless kind in a field with that kind's keys is an error for Schema,
	// and a definition that takes the field's name once SchemaFor reads it.
	flat := slices.ContainsFunc(genReach(n), func(m *SchemaNode) bool {
		return slices.ContainsFunc(m.Fields, func(f SchemaField) bool {
			return isComplexKind(f.Type.Type) && nodeCarriesOnlyType(&f.Type) && genHasKindKey(&f)
		})
	})
	if got := genCanon(sf, ef); got != wantFor && !flat {
		fail("parity", "SchemaFor", "Schema: %s\n  SchemaFor: %s", genTrunc(out), genTrunc(fout))
	}
	if forBytes > 32*schemaBytes+8<<20 {
		fail("work", "SchemaFor", "SchemaFor allocated %d bytes where Schema allocated %d", forBytes, schemaBytes)
	}

	// OkLogicalType on every node, and ExpandReferences: its passes' work,
	// the copy its passes build, and the copy it returns.
	if !guard("OkLogicalType", func() {
		for _, m := range reach {
			m.OkLogicalType()
		}
	}) {
		return fails, err == nil
	}
	var x *expander
	var e0, e1 *SchemaNode
	if !guard("ExpandReferences", func() {
		x = newExpander(n, newWalkBudget())
		e0 = x.clone(n)
	}) {
		return fails, err == nil
	}
	// ExpandReferences walks and copies n's nodes and the nodes of each
	// definition outside n that a stamp leads to.
	far := genFar(reach)
	scopes := genScopes(far)
	if bound := 16 * len(far) * scopes; x.calls > bound {
		fail("work", "ExpandReferences", "%d calls over %d nodes in %d scopes, bound %d", x.calls, len(far), scopes, bound)
	}
	// Wherever genCyclesOracle's walk stays within the depth bound, markCycles
	// must mark the names that walk marks, since those names decide what
	// expands.
	if x.cyclic != nil {
		var diff string
		if !guard("ExpandReferences", func() { diff, _ = genCyclesDiffer(n, maxSchemaJSONDepth) }) {
			return fails, err == nil
		}
		if diff != "" {
			fail("cycles", "ExpandReferences", "%s", diff)
		}
	}
	if !guard("ExpandReferences", func() { e1 = n.ExpandReferences() }) {
		return fails, err == nil
	}
	unchanged("OkLogicalType or ExpandReferences")
	if a, b := genSnapshot(e0), genSnapshot(e1); a != b {
		fail("determinism", "ExpandReferences", "two copies differ: %s", genDiff(a, b))
	}
	if serr := ExpandSharesNoNodeForTest(n, e1); serr != nil {
		fail("copy", "ExpandReferences", "%v", serr)
	}
	if copied := len(genReach(e1)); copied > 4*len(far)*scopes {
		fail("work", "ExpandReferences", "the copy holds %d nodes for %d in %d scopes", copied, len(far), scopes)
	}
	if ref := genUnexpanded(n, e1, err); ref != "" {
		fail("expand", "ExpandReferences", "the copy keeps a reference to %s, though the tree expands in full", ref)
	}
	var es *Schema
	var eerr error
	if !guard("ExpandReferences().Schema", func() { es, eerr = e1.Schema() }) {
		return fails, err == nil
	}
	if got := genCanon(es, eerr); got != want {
		// Schema of n drops a key such as "values" from a reference it writes
		// a definition in place of. Where the copy has the definition later,
		// it keeps the reference, and the key fails the parse, or its value
		// fails json or holds itself.
		//
		// The copy can also convert where n does not: where it expands a
		// reference, it has no logicalType, precision, or scale of the field's.
		dropped := eerr == nil && err != nil && genDropsUnwritable(far)
		if !dropped && (eerr == nil || !slices.ContainsFunc([]string{"marshaling schema node", "unknown complex type", "property value nests deeper"}, func(s string) bool { return strings.Contains(eerr.Error(), s) })) {
			fail("expand-parity", "ExpandReferences", "Schema: %s\n  ExpandReferences().Schema: %s", genTrunc(out), genTrunc(genOutcome(es, eerr)))
		}
	} else if err == nil && !sameCompiledTypes(es.node, s.node, sameLogical, map[[2]*schemaNode]bool{}) {
		fail("expand-types", "ExpandReferences", "Schema: %s\n  ExpandReferences().Schema: %s", genTrunc(out), genTrunc(genOutcome(es, eerr)))
	}

	// SchemaFor with n and its expanded copy as two CustomTypes compares the
	// named types of one with the other's, as Schema does for a record
	// holding both.
	var ps, fs *Schema
	var perr, ferr error
	if !guard("SchemaFor", func() {
		fs, ferr = SchemaFor[customPair](CustomType{GoType: reflect.TypeFor[customValue](), Schema: n},
			CustomType{GoType: reflect.TypeFor[customValue2](), Schema: e1})
	}) || !guard("Schema", func() {
		ps, perr = (&SchemaNode{Type: "record", Name: "customPair", Fields: []SchemaField{{Name: "M", Type: *n}, {Name: "N", Type: *e1}}}).Schema()
	}) {
		return fails, err == nil
	}
	// SchemaFor writes a definition outside n in place of n's first stamped
	// reference to it. In the record, the expanded copy defines it, so n's
	// reference stays as written with its field's keys: the two can differ
	// on whether the copies conflict, but not on what they convert to.
	// Where a field of n lifts a logicalType onto a definition, SchemaFor
	// alone can refuse them: it compares definitions as they are written, and
	// the copy sets the logicalType in place of a reference. Last, SchemaFor
	// reads a Props value as it marshals, with no Go pointers left to count
	// against the depth limit.
	local, names, _ := collectTreeNames(n, testNS(), map[*SchemaNode]bool{})
	errHas := func(err error, s string) bool { return err != nil && strings.Contains(err.Error(), s) }
	lifts := slices.ContainsFunc(far, func(m *SchemaNode) bool {
		return slices.ContainsFunc(m.Fields, func(f SchemaField) bool { return genLiftNode(&f) != nil })
	})
	tolerated := lifts && errHas(ferr, "two different definitions") || ferr == nil && errHas(perr, "nests deeper than the supported limit")
	if fc, pc := genCanon(fs, ferr), genCanon(ps, perr); fc != pc && !tolerated && !flat && (len(byFullname(names)) == len(byFullname(local)) || ferr == nil && perr == nil) {
		fail("parity", "SchemaFor", "two CustomTypes, n and n.ExpandReferences():\n  SchemaFor: %s\n  Schema of a record holding both: %s",
			genTrunc(genOutcome(fs, ferr)), genTrunc(genOutcome(ps, perr)))
	}
	unchanged("SchemaFor of two CustomTypes")

	// Copy invariance: the root, and the middle Items or Values pointer, moved
	// to a value copy of its target.
	variant := func(desc string, run func() (*Schema, error)) bool {
		var vs *Schema
		var verr error
		if !guard("Schema", func() { vs, verr = run() }) {
			return false
		}
		if got := genCanon(vs, verr); got != want {
			fail("copy-invariance", "Schema", "%s:\n  original: %s\n  variant:  %s", desc, genTrunc(out), genTrunc(genOutcome(vs, verr)))
		}
		return true
	}
	root := *n
	if !variant("the root replaced by a value copy", func() (*Schema, error) { return root.Schema() }) {
		return fails, err == nil
	}
	// A field's logicalType lifts onto the node the field holds, and a
	// pointer to that node names the lifted type, which a value copy is not.
	lifted := map[*SchemaNode]bool{}
	for _, m := range reach {
		for i := range m.Fields {
			if at := genLiftNode(&m.Fields[i]); at != nil {
				lifted[at] = true
			}
		}
	}
	var slots []**SchemaNode
	for _, m := range reach {
		if m.Items != nil && !lifted[m.Items] {
			slots = append(slots, &m.Items)
		}
		if m.Values != nil && !lifted[m.Values] {
			slots = append(slots, &m.Values)
		}
	}
	if len(slots) > 0 {
		i := len(slots) / 2
		slot := slots[i]
		old := *slot
		cp := *old
		*slot = &cp
		ok := variant(fmt.Sprintf("pointer %d of %d moved to a value copy of %s", i, len(slots), genDesc(old)), func() (*Schema, error) { return n.Schema() })
		*slot = old
		if !ok {
			return fails, err == nil
		}
	}
	unchanged("Schema")

	if err != nil {
		return fails, err == nil
	}

	// SchemaFor with a CustomType before n's that defines each short name of
	// n's where n does not: in the null namespace for a namespaced type, and
	// in each of n's namespaces for a null-namespace type. n's types stay as
	// the parse built them on their own.
	if shadows := genShadowsFor(n); shadows != nil {
		var cs *Schema
		var cerr error
		if !guard("SchemaFor", func() {
			cs, cerr = SchemaFor[customPair](CustomType{GoType: reflect.TypeFor[customValue](), Schema: shadows},
				CustomType{GoType: reflect.TypeFor[customValue2](), Schema: n})
		}) {
			return fails, true
		}
		switch {
		case cerr != nil && strings.Contains(cerr.Error(), "nests deeper"):
			// customPair nests n a level deeper than n alone.
		case cerr != nil:
			fail("parity", "SchemaFor", "beside %s: %v", genTrunc(genOutcome(shadows.Schema())), cerr)
		case !sameCompiledTypes(cs.node.fields[1].node, s.node, sameLogical, map[[2]*schemaNode]bool{}):
			fail("binding", "SchemaFor", "beside %s, n's types change:\n  %s", genTrunc(genOutcome(shadows.Schema())), genTrunc(genOutcome(cs, nil)))
		}
	}

	// The converted schema parses again, and Root converts back, as does a
	// node extracted from Root.
	if p, perr := Parse(s.String()); perr != nil || string(p.Canonical()) != want {
		fail("round-trip", "Parse", "Parse(String()): %s", genTrunc(genOutcome(p, perr)))
	}
	var r1, r2 *SchemaNode
	if !guard("Root", func() { r1, r2 = s.Root(), s.Root() }) {
		return fails, err == nil
	}
	rbefore := genSnapshot(r1)
	if rbefore != genSnapshot(r2) {
		fail("determinism", "Root", "two Root trees differ: %s", genDiff(rbefore, genSnapshot(r2)))
	}
	// checkRootNode converts x, a node of a Root tree. w is the node the
	// parse built for x, and is nil when x is in a stray body.
	checkRootNode := func(walker string, x *SchemaNode, w *schemaNode, want string) bool {
		var xs, xes *Schema
		var xerr, xeerr error
		if !guard(walker+".Schema", func() { xs, xerr = x.Schema() }) {
			return false
		}
		if xerr != nil || want != "" && string(xs.Canonical()) != want {
			fail("round-trip", walker, "Schema: %s\n  %s.Schema: %s", genTrunc(out), walker, genTrunc(genOutcome(xs, xerr)))
		}
		if xerr == nil && w != nil {
			if p, perr := Parse(xs.String()); perr != nil || !sameCompiledTypes(p.node, w, sameLogical, map[[2]*schemaNode]bool{}) {
				fail("binding", walker, "%s.Schema does not parse to the types the parse built there: %s", walker, genTrunc(genOutcome(xs, xerr)))
			}
		}
		if !guard(walker+".ExpandReferences", func() { xes, xeerr = x.ExpandReferences().Schema() }) {
			return false
		}
		if genCanon(xes, xeerr) != genCanon(xs, xerr) {
			fail("expand-parity", walker, "%s.Schema: %s\n  %s.ExpandReferences().Schema: %s", walker, genTrunc(genOutcome(xs, xerr)), walker, genTrunc(genOutcome(xes, xeerr)))
		} else if xerr == nil && !sameCompiledTypes(xes.node, xs.node, sameLogical, map[[2]*schemaNode]bool{}) {
			fail("expand-types", walker, "%s.Schema: %s\n  %s.ExpandReferences().Schema: %s", walker, genTrunc(genOutcome(xs, xerr)), walker, genTrunc(genOutcome(xes, xeerr)))
		}
		return true
	}
	if desc := genBindsLikeTree(n, r1); desc != "" {
		fail("binding", "Schema", "%s\n  Schema: %s", desc, genTrunc(out))
	}
	rnodes, rwires, misbound := genKindReach(r1, s.node)
	if misbound != "" {
		fail("binding", "Root", "%s\n  Schema: %s", misbound, genTrunc(out))
	}
	if !checkRootNode("Root", r1, s.node, want) {
		return fails, err == nil
	}
	// The middle node, and the first reference, which converts through its
	// stamp.
	picks := []int{min(1+len(rnodes)/2, len(rnodes)-1)}
	if j := slices.IndexFunc(rnodes, func(m *SchemaNode) bool { return m.refTarget != nil }); j > 0 && j != picks[0] {
		picks = append(picks, j)
	}
	for _, i := range picks {
		if i > 0 && !checkRootNode(fmt.Sprintf("Root node %d (%s)", i, genDesc(rnodes[i])), rnodes[i], rwires[i], "") {
			return fails, err == nil
		}
	}
	if after := genSnapshot(r1); after != rbefore {
		fail("unchanged", "Root tree", "%s", genDiff(rbefore, after))
	}
	return fails, true
}

// genBindsLikeTree walks n and r, the Root tree of n's converted schema, side
// by side along the attributes each kind binds, and describes the first
// place where a named type of n's is not, by fullname, the type r has there,
// or where a stamp names a type outside n that r has in another form.
func genBindsLikeTree(n, r *SchemaNode) (desc string) {
	local, _, _ := collectTreeNames(n, testNS(), map[*SchemaNode]bool{})
	var walk func(m, q *SchemaNode, path string, depth int) bool
	walk = func(m, q *SchemaNode, path string, depth int) bool {
		if m == nil || q == nil || depth > maxSchemaJSONDepth {
			return true
		}
		if t := m.refTarget; t != nil && local.get(testNS().nameOf(t)) == nil && nodeIsStampedRef(m) {
			// A type n defines wins over the stamp's definition of its name,
			// inside the stamp's definition too.
			_, names, _ := collectTreeNames(t, testNS(), map[*SchemaNode]bool{})
			if slices.ContainsFunc(slices.Collect(maps.Keys(byFullname(names))), func(fn string) bool { return local.get(splitName(fn)) != nil }) {
				return true
			}
			got := q
			if q.refTarget != nil {
				got = q.refTarget
			}
			// A definition that does not convert alone, such as one with a
			// reference whose own definition the case renamed, has no form to
			// compare.
			ts, terr := t.Schema()
			if terr != nil {
				return true
			}
			if want, have := genCanon(ts, nil), genCanon(got.Schema()); want != have {
				desc = fmt.Sprintf("%s: the stamp names %s, the converted schema has %s", path, genTrunc(want), genTrunc(have))
				return false
			}
			return true
		}
		named := isNamedKind(m.Type) && m.Name != ""
		if q.refTarget != nil {
			// r names a type here, so its body is elsewhere.
			if named && nodeFullname(m) != nodeFullname(q.refTarget) {
				desc = fmt.Sprintf("%s: the tree has %s, the converted schema names %s", path, nodeFullname(m), nodeFullname(q.refTarget))
				return false
			}
			return true
		}
		if !named && !isComplexKind(m.Type) && m.Type != "union" {
			if _, prim := serPrimitive[m.Type]; !prim {
				return true // a reference in the tree
			}
		}
		if m.Type != q.Type || named && nodeFullname(m) != nodeFullname(q) {
			desc = fmt.Sprintf("%s: the tree has %s %q, the converted schema %s %q", path, m.Type, nodeFullname(m), q.Type, nodeFullname(q))
			return false
		}
		switch {
		case m.Type == "array":
			return walk(m.Items, q.Items, path+".items", depth+1)
		case m.Type == "map":
			return walk(m.Values, q.Values, path+".values", depth+1)
		case isRecordKind(m.Type):
			for i := range min(len(m.Fields), len(q.Fields)) {
				if !walk(&m.Fields[i].Type, &q.Fields[i].Type, path+"."+m.Fields[i].Name, depth+1) {
					return false
				}
			}
		case m.Type == "union":
			for i := range min(len(m.Branches), len(q.Branches)) {
				if !walk(&m.Branches[i], &q.Branches[i], fmt.Sprintf("%s[%d]", path, i), depth+1) {
					return false
				}
			}
		}
		return true
	}
	walk(n, r, "$", 0)
	return desc
}

// genUnexpanded returns the fullname of a reference that e, n's expanded
// copy, keeps although ExpandReferences must expand n in full, or "". That is
// when Schema converted n (err is nil), no node of n or of a definition
// outside it that n references holds itself, no short name is in two
// namespaces, no two stamps bring in one name, and the full expansion holds
// under 2,000 nodes. A reference to a type on a cycle, by genCyclesOracle's
// walk, stays.
func genUnexpanded(n, e *SchemaNode, err error) string {
	if _, names, twice := collectTreeNames(n, testNS(), map[*SchemaNode]bool{}); twice || names.shadowed() {
		return ""
	}
	open := map[*SchemaNode]bool{}
	if slices.ContainsFunc(genFar(genReach(n)), func(m *SchemaNode) bool { return genHoldsItself(m, open) }) {
		return ""
	}
	// The tree's definitions, and then those that stamps bring in.
	defs, met := map[string]*SchemaNode{}, map[*SchemaNode]bool{n: true}
	for roots := []*SchemaNode{n}; len(roots) > 0; roots = roots[1:] {
		genKindWalk(roots[0], func(m *SchemaNode, _ string) {
			if fn := nodeFullname(m); isNamedKind(m.Type) && fn != "" && defs[fn] == nil {
				defs[fn] = m
			}
			if t := m.refTarget; t != nil && nodeIsStampedRef(m) && !met[t] {
				met[t], roots = true, append(roots, t)
			}
		})
	}
	cyclic, within := genCyclesOracle(n, maxSchemaJSONDepth)
	if err != nil || !within || genFullSize(n, "", defs, cyclic, 0) >= 2000 || genExpandedHeight(n, "", true, defs, cyclic, map[genScope]int{}) > maxSchemaJSONDepth {
		return ""
	}
	var ref string
	genKindWalk(e, func(m *SchemaNode, ns string) {
		if fn := genBinds(m, ns, defs); fn != "" && !cyclic[fn] && ref == "" {
			ref = fn
		}
	})
	return ref
}

// genExpandedHeight returns how many levels the full expansion of n holds,
// where a copy also holds a body at a stray key, and a reference that it
// expands sits a level above its definition. As clone does, we follow a
// reference only along the keys its node's kind binds. n holds no pointer
// cycle.
func genExpandedHeight(n *SchemaNode, ns string, follow bool, defs map[string]*SchemaNode, cyclic map[string]bool, memo map[genScope]int) int {
	if n == nil {
		return 0
	}
	if fn := genBinds(n, ns, defs); follow && fn != "" && !cyclic[fn] {
		return 1 + genExpandedHeight(defs[fn], "", true, defs, cyclic, memo)
	}
	k := genScope{n: n, ns: ns, follow: follow}
	if h, ok := memo[k]; ok {
		return h
	}
	child, h := testNS().scopeIn(n, ns), 0
	h = max(genExpandedHeight(n.Items, child, follow && n.Type == "array", defs, cyclic, memo),
		genExpandedHeight(n.Values, child, follow && n.Type == "map", defs, cyclic, memo))
	for i := range n.Fields {
		h = max(h, genExpandedHeight(&n.Fields[i].Type, child, follow && isRecordKind(n.Type), defs, cyclic, memo))
	}
	for i := range n.Branches {
		h = max(h, genExpandedHeight(&n.Branches[i], child, follow && n.Type == "union", defs, cyclic, memo))
	}
	memo[k] = h + 1
	return h + 1
}

// genHoldsItself reports whether n reaches itself through Items, Values,
// Fields, or Branches, whether or not its kind binds them. open holds the
// nodes on the path, with false for a node walked to the end.
func genHoldsItself(n *SchemaNode, open map[*SchemaNode]bool) bool {
	if n == nil {
		return false
	}
	if on, ok := open[n]; ok {
		return on
	}
	open[n] = true
	found := genHoldsItself(n.Items, open) || genHoldsItself(n.Values, open)
	for i := range n.Fields {
		found = found || genHoldsItself(&n.Fields[i].Type, open)
	}
	for i := range n.Branches {
		found = found || genHoldsItself(&n.Branches[i], open)
	}
	open[n] = false
	return found
}

// genDropsUnwritable reports whether a field with a reference has a logicalType
// and a precision or scale that Schema cannot write. Those are the keys
// ExpandReferences deletes.
func genDropsUnwritable(nodes []*SchemaNode) bool {
	for _, n := range nodes {
		for i := range n.Fields {
			f := &n.Fields[i]
			at := f.Type.liftAt(f.Props)
			if at == nil || serPrimitive[at.Type] != nil || reusedKindName(at.Type) {
				continue
			}
			for _, k := range []string{"precision", "scale"} {
				if _, err := (&SchemaNode{Type: "int", Props: map[string]any{"x-" + k: f.Props[k]}}).Schema(); err != nil {
					return true
				}
			}
		}
	}
	return false
}

// genBinds returns the fullname that m, a bare reference in namespace ns,
// binds among defs, or "" when m is not a bare reference to one of them. A
// stamp binds m where Schema would write its definition.
func genBinds(m *SchemaNode, ns string, defs map[string]*SchemaNode) string {
	if nodeCarriesOnlyType(m) && nodeIsStampedRef(m) {
		if fn := nodeFullname(m.refTarget); defs[fn] != nil {
			return fn
		}
		return ""
	}
	if _, prim := serPrimitive[m.Type]; prim || reusedKindName(m.Type) || !nodeCarriesOnlyType(m) {
		return ""
	}
	if ns != "" && !strings.Contains(m.Type, ".") && defs[ns+"."+m.Type] != nil {
		return ns + "." + m.Type
	}
	if defs[m.Type] != nil {
		return m.Type
	}
	return ""
}

// genFullSize counts the nodes of m's tree in namespace ns with each
// reference to a type off a cycle counted as that type's definition, and
// stops counting at 2,000.
func genFullSize(m *SchemaNode, ns string, defs map[string]*SchemaNode, cyclic map[string]bool, depth int) int {
	if m == nil || depth > 2000 {
		return 0
	}
	if fn := genBinds(m, ns, defs); fn != "" && !cyclic[fn] {
		return genFullSize(defs[fn], "", defs, cyclic, depth+1)
	}
	size, child := 1, testNS().scopeIn(m, ns)
	add := func(c *SchemaNode) {
		if size < 2000 {
			size += genFullSize(c, child, defs, cyclic, depth+1)
		}
	}
	switch {
	case m.Type == "array":
		add(m.Items)
	case m.Type == "map":
		add(m.Values)
	case isRecordKind(m.Type):
		for i := range m.Fields {
			add(&m.Fields[i].Type)
		}
	case m.Type == "union":
		for i := range m.Branches {
			add(&m.Branches[i])
		}
	}
	return size
}

// genKindWalk calls visit on each node of n's tree, along the attributes each
// kind binds, with the namespace a name there resolves in, once per node and
// namespace.
func genKindWalk(n *SchemaNode, visit func(m *SchemaNode, ns string)) {
	type at struct {
		m  *SchemaNode
		ns string
	}
	seen := map[at]bool{}
	var walk func(m *SchemaNode, ns string, depth int)
	walk = func(m *SchemaNode, ns string, depth int) {
		if m == nil || depth > maxSchemaJSONDepth || seen[at{m, ns}] {
			return
		}
		seen[at{m, ns}] = true
		visit(m, ns)
		child := testNS().scopeIn(m, ns)
		switch {
		case m.Type == "array":
			walk(m.Items, child, depth+1)
		case m.Type == "map":
			walk(m.Values, child, depth+1)
		case isRecordKind(m.Type):
			for i := range m.Fields {
				walk(&m.Fields[i].Type, child, depth+1)
			}
		case m.Type == "union":
			for i := range m.Branches {
				walk(&m.Branches[i], child, depth+1)
			}
		}
	}
	walk(n, "", 0)
}

// genKindReach returns the nodes of a Root tree in walk order, descending only
// where the node's kind binds the attribute, and beside each, the compiled node
// at that place in w, or nil in a stray body. misbound describes the first
// reference whose stamp names another type than the one the parse bound there.
func genKindReach(n *SchemaNode, w *schemaNode) (nodes []*SchemaNode, wires []*schemaNode, misbound string) {
	var walk func(m *SchemaNode, w *schemaNode, path string)
	walk = func(m *SchemaNode, w *schemaNode, path string) {
		if m == nil {
			return
		}
		nodes, wires = append(nodes, m), append(wires, w)
		if m.refTarget != nil {
			if fn := nodeFullname(m.refTarget); w != nil && fn != w.fullname() && misbound == "" {
				misbound = fmt.Sprintf("%s: Root stamps %s, the parse bound %s %q", path, fn, w.kind, w.fullname())
			}
			return
		}
		switch {
		case m.Type == "array":
			walk(m.Items, wireItems(w), path+".items")
		case m.Type == "map":
			walk(m.Values, wireValues(w), path+".values")
		case isRecordKind(m.Type):
			for i := range m.Fields {
				var fw *schemaNode
				if f := wireField(w, i); f != nil {
					fw = f.node
				}
				walk(&m.Fields[i].Type, fw, path+"."+m.Fields[i].Name)
			}
		case m.Type == "union":
			for i := range m.Branches {
				walk(&m.Branches[i], wireBranch(w, i), fmt.Sprintf("%s[%d]", path, i))
			}
		}
	}
	walk(n, w, "root")
	return nodes, wires, misbound
}

// genLiftNode returns the node that f's logicalType lifts onto, or nil.
func genLiftNode(f *SchemaField) *SchemaNode {
	if at := f.Type.liftAt(f.Props); at != nil && at.lift(f.Props).lifted {
		return at
	}
	return nil
}

// genShadowsFor returns a record of fixed types that share a short name with
// a named type of n's, or of a definition outside n that a stamp in n names:
// the null-namespace type for each namespaced one, and the type in each of
// their namespaces for each null-namespace one, where no type of that
// fullname exists. It returns nil when there is none.
func genShadowsFor(n *SchemaNode) *SchemaNode {
	_, all, _ := collectTreeNames(n, testNS(), map[*SchemaNode]bool{})
	table := byFullname(all)
	spaces := map[string]bool{}
	for fn := range table {
		if i := strings.LastIndexByte(fn, '.'); i > 0 {
			spaces[fn[:i]] = true
		}
	}
	add := map[string]bool{}
	for fn := range table {
		if i := strings.LastIndexByte(fn, '.'); i >= 0 {
			if short := fn[i+1:]; short != "" && table[short] == nil {
				add[short] = true
			}
			continue
		}
		for ns := range spaces {
			if table[ns+"."+fn] == nil {
				add[ns+"."+fn] = true
			}
		}
	}
	if len(add) == 0 {
		return nil
	}
	rec := &SchemaNode{Type: "record", Name: "Shadows"}
	for i, fn := range slices.Sorted(maps.Keys(add)) {
		f := SchemaNode{Type: "fixed", Name: fn, Size: 1}
		if j := strings.LastIndexByte(fn, '.'); j >= 0 {
			f.Name, f.Namespace = fn[j+1:], fn[:j]
		}
		rec.Fields = append(rec.Fields, SchemaField{Name: "s" + strconv.Itoa(i), Type: f})
	}
	return rec
}

// customValue2 is a second Go type for a CustomType Schema, and customPair a
// struct for SchemaFor that holds both.
type (
	customValue2 struct{ V int64 }
	customPair   struct {
		M customValue
		N customValue2
	}
)

func genSchemaFor(n *SchemaNode) (*Schema, error) {
	return SchemaFor[customHolder](CustomType{GoType: reflect.TypeFor[customValue](), Schema: n})
}

// genScope is a node in a scope, as a walk that follows references or not
// meets it.
type genScope struct {
	n      *SchemaNode
	ns     string
	follow bool
}

// genCyclesOracle runs, over n's tree, the recursive walk that markCycles
// replaced, kept as an oracle. It returns the names that walk marks, and
// whether the walk stayed within limit levels. markCycles marks the same names
// wherever the walk stays within the depth bound. The recursive walk nests a
// second walk of a definition inside the first one, so it passes the depth
// bound on a nesting that markCycles walks to the end; limit lets a test
// compare there too.
func genCyclesOracle(n *SchemaNode, limit int) (map[string]bool, bool) {
	x := &expander{seen: map[*SchemaNode]bool{}, ns: testNS(),
		cyclic: map[*SchemaNode]bool{}, onPath: map[*SchemaNode]bool{}, done: map[*SchemaNode]bool{}}
	_, x.table, _ = collectTreeNames(n, x.ns, x.seen)
	scanned := map[genScope]bool{}
	within := true
	var walk func(n *SchemaNode, ns string, depth int)
	walk = func(n *SchemaNode, ns string, depth int) {
		if n == nil {
			return
		}
		if depth > limit {
			within = false
			return
		}
		if t := x.resolve(n, ns); t != nil {
			switch {
			case x.onPath[t]:
				x.cyclic[t] = true
			case !x.done[t]:
				x.onPath[t] = true
				walk(t, "", depth+1)
				delete(x.onPath, t)
				x.done[t] = true
			}
			return
		}
		k := genScope{n: n, ns: ns}
		if scanned[k] {
			return
		}
		opened, again := x.enter(n)
		if again && opened == len(x.onPath) {
			return
		}
		child := testNS().scopeIn(n, ns)
		switch {
		case n.Type == "array":
			walk(n.Items, child, depth+1)
		case n.Type == "map":
			walk(n.Values, child, depth+1)
		case isRecordKind(n.Type):
			for i := range n.Fields {
				walk(&n.Fields[i].Type, child, depth+1)
			}
		case n.Type == "union":
			for i := range n.Branches {
				walk(&n.Branches[i], child, depth+1)
			}
		}
		x.leave(n, opened, again)
		scanned[k] = true
	}
	walk(n, "", 0)
	return genCyclicNames(x.cyclic), within
}

func genCyclicNames(cyclic map[*SchemaNode]bool) map[string]bool {
	names := map[string]bool{}
	for def := range cyclic {
		names[nodeFullname(def)] = true
	}
	return names
}

// genFar returns reach and every node of the definitions outside it that
// stamps in it lead to.
func genFar(reach []*SchemaNode) []*SchemaNode {
	far := slices.Clone(reach)
	inFar := map[*SchemaNode]bool{}
	for _, m := range far {
		inFar[m] = true
	}
	for i := 0; i < len(far); i++ {
		if t := far[i].refTarget; t != nil && !inFar[t] {
			for _, m := range genReach(t) {
				if !inFar[m] {
					inFar[m] = true
					far = append(far, m)
				}
			}
		}
	}
	return far
}

// genCyclesDiffer returns how markCycles' answer for n differs from
// genCyclesOracle's, or "", and whether the oracle's walk stayed within limit
// levels; we compare only where it did. The two must mark the same names,
// unless markCycles set cut: nothing expands then, whatever the names, so
// sizeOf must refuse n too when it runs with the oracle's names.
func genCyclesDiffer(n *SchemaNode, limit int) (diff string, within bool) {
	want, within := genCyclesOracle(n, limit)
	if !within {
		return "", false
	}
	blank := func(names map[string]bool) *expander {
		x := &expander{seen: map[*SchemaNode]bool{}, ns: testNS(), cyclic: map[*SchemaNode]bool{},
			onPath: map[*SchemaNode]bool{}, done: map[*SchemaNode]bool{}, sizes: map[*SchemaNode]int{}}
		_, x.table, _ = collectTreeNames(n, x.ns, x.seen)
		for fn := range names {
			x.cyclic[x.table.get(splitName(fn))] = true
		}
		return x
	}
	x := blank(map[string]bool{})
	x.markCycles(n)
	if x.cut {
		if y := blank(want); y.sizeOf(n, "", 0) > maxExpandedNodes || y.cut {
			return "", true
		}
		// A definition outside n can hold itself and have a name that the
		// recursive walk marks, so sizeOf never walks it.
		open := map[*SchemaNode]bool{}
		if slices.ContainsFunc(genFar(genReach(n)), func(m *SchemaNode) bool { return genHoldsItself(m, open) }) {
			return "", true
		}
		return "markCycles set cut on a tree that sizeOf expands", true
	}
	if got := genCyclicNames(x.cyclic); !maps.Equal(got, want) {
		return fmt.Sprintf("markCycles marked %v, the recursive walk %v",
			slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want))), true
	}
	return "", true
}

// genNested builds records nested up to a dozen deep, in random namespaces,
// that reference records around them from a field, a union, an array, or a
// map: enclosing ones, later ones, and records beside the nesting that
// reference back into it. It stores value copies of records in the nesting,
// and may return a struct copy of one node from the Root of the result,
// beside that Root tree.
//
// These shapes make markCycles run a second walk of a definition whose first
// walk is on the stack, through other definitions and through copies.
func genNested(r *rand.Rand) *SchemaNode {
	d, sides := 1+r.IntN(12), r.IntN(4)
	ns := make([]string, d)
	for i := range ns {
		ns[i] = genSpaces[r.IntN(len(genSpaces))]
	}
	ref := func(i int) SchemaNode {
		if ns[i] != "" && r.IntN(2) == 0 {
			return SchemaNode{Type: ns[i] + ".A" + strconv.Itoa(i)}
		}
		return SchemaNode{Type: "A" + strconv.Itoa(i)}
	}
	wrap := func(n SchemaNode) SchemaNode {
		switch r.IntN(4) {
		case 0:
			return SchemaNode{Type: "union", Branches: []SchemaNode{{Type: "null"}, n}}
		case 1:
			return SchemaNode{Type: "array", Items: &n}
		case 2:
			return SchemaNode{Type: "map", Values: &n}
		}
		return n
	}
	field := func(n *SchemaNode, t SchemaNode) {
		n.Fields = append(n.Fields, SchemaField{Name: "f" + strconv.Itoa(len(n.Fields)), Type: t})
	}
	var level func(i int) SchemaNode
	level = func(i int) SchemaNode {
		n := SchemaNode{Type: "record", Name: "A" + strconv.Itoa(i), Namespace: ns[i]}
		for range r.IntN(3) {
			field(&n, SchemaNode{Type: "int"})
		}
		for range r.IntN(3) {
			field(&n, wrap(ref(r.IntN(d))))
		}
		if sides > 0 && r.IntN(2) == 0 {
			field(&n, wrap(SchemaNode{Type: "W" + strconv.Itoa(r.IntN(sides))}))
		}
		if r.IntN(4) == 0 {
			field(&n, SchemaNode{Type: "E"})
		}
		if i+1 < d {
			field(&n, wrap(level(i+1)))
		}
		for range r.IntN(2) {
			field(&n, wrap(ref(r.IntN(d))))
		}
		return n
	}
	top := &SchemaNode{Type: "record", Name: "Top", Fields: []SchemaField{
		{Name: "e", Type: SchemaNode{Type: "enum", Name: "E", Symbols: []string{"x"}}},
		{Name: "spine", Type: level(0)},
	}}
	for m := range sides {
		w := SchemaNode{Type: "record", Name: "W" + strconv.Itoa(m)}
		for range 1 + r.IntN(2) {
			field(&w, wrap(ref(r.IntN(d))))
		}
		top.Fields = slices.Insert(top.Fields, 1+r.IntN(len(top.Fields)), SchemaField{Name: "w" + strconv.Itoa(m), Type: w})
	}
	// A fixed in the null namespace with the short name of a level in another
	// namespace, which a short reference inside that namespace binds by where
	// it sits.
	if j := r.IntN(d); ns[j] != "" && r.IntN(3) == 0 {
		top.Fields = slices.Insert(top.Fields, r.IntN(len(top.Fields)+1), SchemaField{Name: "s", Type: SchemaNode{Type: "fixed", Name: "A" + strconv.Itoa(j), Size: 1}})
	}
	// Value copies of records in the nesting, each in place of an int field of
	// its record or of one nested in it.
	var lv []*SchemaNode
	for _, m := range genReach(top) {
		if isRecordKind(m.Type) && strings.HasPrefix(m.Name, "A") && len(lv) < d {
			lv = append(lv, m)
		}
	}
	for range r.IntN(4) {
		si := r.IntN(len(lv))
		src, dst := lv[si], lv[si+r.IntN(len(lv)-si)]
		for k := range dst.Fields {
			if dst.Fields[k].Type.Type == "int" {
				dst.Fields[k].Type = *src
				break
			}
		}
	}
	if r.IntN(4) == 0 {
		if s, err := top.Schema(); err == nil {
			// The copy's references bind, by Root's stamps, to definitions in
			// the Root tree beside it.
			root := s.Root()
			rs := genReach(root)
			return &SchemaNode{Type: "record", Name: "Holder", Fields: []SchemaField{
				{Name: "copy", Type: *rs[r.IntN(len(rs))]},
				{Name: "root", Type: SchemaNode{Type: "array", Items: root}},
			}}
		}
	}
	return top
}

// genShadowed builds a tree where namespace b and the null namespace both
// define the short name N, with references written "N" before, between, and
// after the two definitions. Inside b a parse binds each by where it sits,
// and inside the null-namespace record Q and at the top each binds N. The
// tree may hold a value copy of the record R that holds the references. It
// may come back as its Root tree, or as a record Holder that holds the Root
// tree and a struct copy of one of its nodes.
func genShadowed(r *rand.Rand) *SchemaNode { return genReferenced(r, "N") }

// genReferenced is genShadowed where name is "N". Where name is "b.N", only b
// defines N, and the null-namespace record Q and the top name it by its
// fullname, so ExpandReferences expands the tree.
func genReferenced(r *rand.Rand, name string) *SchemaNode {
	def := func(ns string) SchemaNode {
		switch r.IntN(3) {
		case 0:
			return SchemaNode{Type: "enum", Name: "N", Namespace: ns, Symbols: []string{"A"}}
		case 1:
			return SchemaNode{Type: "fixed", Name: "N", Namespace: ns, Size: 1 + r.IntN(2)}
		}
		return SchemaNode{Type: "record", Name: "N", Namespace: ns, Fields: []SchemaField{{Name: "v", Type: SchemaNode{Type: "int"}}}}
	}
	ref := func(name string) SchemaNode {
		n := SchemaNode{Type: name}
		switch r.IntN(4) {
		case 0:
			return SchemaNode{Type: "union", Branches: []SchemaNode{{Type: "null"}, n}}
		case 1:
			return SchemaNode{Type: "array", Items: &n}
		case 2:
			return SchemaNode{Type: "map", Values: &n}
		}
		return n
	}
	fields := func(types []SchemaNode) []SchemaField {
		r.Shuffle(len(types), func(i, j int) { types[i], types[j] = types[j], types[i] })
		fs := make([]SchemaField, len(types))
		for i, t := range types {
			fs[i] = SchemaField{Name: "f" + strconv.Itoa(i), Type: t}
		}
		return fs
	}
	inR, inTop := []SchemaNode{def("b")}, []SchemaNode(nil)
	if name != "N" {
		// No type named N in the null namespace.
	} else if r.IntN(2) == 0 {
		inR = append(inR, def(""))
	} else {
		inTop = append(inTop, def(""))
	}
	for range 1 + r.IntN(4) {
		inR = append(inR, ref("N"))
	}
	if r.IntN(2) == 0 {
		inR = append(inR, SchemaNode{Type: "record", Name: "Q", Fields: []SchemaField{{Name: "u", Type: ref(name)}}})
	}
	rec := SchemaNode{Type: "record", Name: "R", Namespace: "b", Fields: fields(inR)}
	inTop = append(inTop, rec)
	for range r.IntN(3) {
		inTop = append(inTop, ref(name))
	}
	if r.IntN(2) == 0 {
		inTop = append(inTop, rec)
	}
	top := &SchemaNode{Type: "record", Name: "Top", Fields: fields(inTop)}
	if r.IntN(2) == 0 {
		if s, err := top.Schema(); err == nil {
			root := s.Root()
			if r.IntN(2) == 0 {
				// The copy's references bind, by Root's stamps, to
				// definitions in the Root tree beside it.
				rs := genReach(root)
				return &SchemaNode{Type: "record", Name: "Holder", Fields: []SchemaField{
					{Name: "copy", Type: *rs[r.IntN(len(rs))]},
					{Name: "root", Type: SchemaNode{Type: "array", Items: root}},
				}}
			}
			return root
		}
	}
	return top
}

// genStamped builds a record Holder, in namespace b or the null namespace,
// with struct copies of nodes from two Root trees of a genReferenced schema
// that also references b.R, mostly references. Their stamps name definitions
// outside the tree, and a definition in the second Root tree may differ from
// the first's. The holder may also reference N itself, and hold copies of a
// record X in b, each with its own Fields, whose field names N or b.N.
func genStamped(r *rand.Rand) *SchemaNode {
	var s *Schema
	name := []string{"N", "b.N"}[r.IntN(2)]
	for s == nil {
		if t, err := genReferenced(r, name).Schema(); err == nil {
			s, _ = Parse(`{"type":"record","name":"Src","fields":[{"name":"t","type":` + t.String() + `},{"name":"r","type":"b.R"}]}`)
		}
	}
	trees := [2][]*SchemaNode{genReach(s.Root()), genReach(s.Root())}
	var types []SchemaNode
	for range 1 + r.IntN(4) {
		src := trees[r.IntN(2)]
		if refs := slices.DeleteFunc(slices.Clone(src), func(m *SchemaNode) bool { return m.refTarget == nil }); len(refs) > 0 && r.IntN(3) != 0 {
			src = refs
		}
		types = append(types, *src[r.IntN(len(src))])
	}
	if r.IntN(2) == 0 {
		genEditStamped(r, trees[1][0])
	}
	for range r.IntN(3) {
		types = append(types, SchemaNode{Type: name})
	}
	if r.IntN(3) == 0 {
		for range 2 {
			g := SchemaNode{Type: []string{"N", "b.N"}[r.IntN(2)]}
			types = append(types, SchemaNode{Type: "record", Name: "X", Namespace: "b", Fields: []SchemaField{{Name: "g", Type: g}}})
		}
	}
	r.Shuffle(len(types), func(i, j int) { types[i], types[j] = types[j], types[i] })
	h := &SchemaNode{Type: "record", Name: "Holder", Namespace: []string{"", "b"}[r.IntN(2)]}
	for i, t := range types {
		h.Fields = append(h.Fields, SchemaField{Name: "f" + strconv.Itoa(i), Type: t})
	}
	return h
}

//////////////////////////////////////////////////////////////////////////////
// The snapshot
//////////////////////////////////////////////////////////////////////////////

type genKey struct {
	p uintptr
	t reflect.Type
	c int
}

// genSnapshot renders everything v reaches: every field, exported or not,
// every slice's spare capacity, and which pointers, slices, and maps share
// storage. Two snapshots of one graph are equal only if nothing it reaches
// changed. Cycles, in the nodes or in Props values, render as a back
// reference.
func genSnapshot(v any) string {
	var b strings.Builder
	ids := map[genKey]int{}
	id := func(k genKey) (int, bool) {
		if i, ok := ids[k]; ok {
			return i, true
		}
		ids[k] = len(ids)
		return len(ids) - 1, false
	}
	var walk func(rv reflect.Value)
	walk = func(rv reflect.Value) {
		switch rv.Kind() {
		case reflect.Invalid:
			b.WriteString("invalid")
		case reflect.Pointer:
			if rv.IsNil() {
				b.WriteString("nil")
				return
			}
			i, seen := id(genKey{rv.Pointer(), rv.Type(), 0})
			if seen {
				fmt.Fprintf(&b, "@p%d", i)
				return
			}
			fmt.Fprintf(&b, "&p%d", i)
			walk(rv.Elem())
		case reflect.Interface:
			if rv.IsNil() {
				b.WriteString("nil")
				return
			}
			fmt.Fprintf(&b, "(%s)", rv.Elem().Type())
			walk(rv.Elem())
		case reflect.Struct:
			if rv.CanAddr() {
				i, seen := id(genKey{rv.UnsafeAddr(), rv.Type(), 0})
				if seen {
					fmt.Fprintf(&b, "@s%d", i)
					return
				}
				fmt.Fprintf(&b, "#s%d", i)
			}
			b.WriteString("{")
			for i := range rv.NumField() {
				b.WriteString(rv.Type().Field(i).Name)
				b.WriteString(":")
				walk(rv.Field(i))
				b.WriteString(" ")
			}
			b.WriteString("}\n")
		case reflect.Slice:
			if rv.IsNil() {
				b.WriteString("nil")
				return
			}
			fmt.Fprintf(&b, "[%d/%d", rv.Len(), rv.Cap())
			i, seen := id(genKey{rv.Pointer(), rv.Type(), rv.Cap()})
			if seen {
				fmt.Fprintf(&b, " @a%d]", i)
				return
			}
			fmt.Fprintf(&b, " #a%d", i)
			full := rv.Slice(0, rv.Cap())
			for j := range full.Len() {
				b.WriteString(" ")
				walk(full.Index(j))
			}
			b.WriteString("]")
		case reflect.Map:
			if rv.IsNil() {
				b.WriteString("nil")
				return
			}
			i, seen := id(genKey{rv.Pointer(), rv.Type(), 0})
			if seen {
				fmt.Fprintf(&b, "@m%d", i)
				return
			}
			fmt.Fprintf(&b, "#m%d{", i)
			keys := rv.MapKeys()
			names := make([]string, len(keys))
			for j, k := range keys {
				names[j] = fmt.Sprintf("%#v", k)
			}
			order := make([]int, len(keys))
			for j := range order {
				order[j] = j
			}
			slices.SortFunc(order, func(x, y int) int { return strings.Compare(names[x], names[y]) })
			for _, j := range order {
				b.WriteString(names[j])
				b.WriteString(":")
				walk(rv.MapIndex(keys[j]))
				b.WriteString(" ")
			}
			b.WriteString("}")
		case reflect.Array:
			b.WriteString("[")
			for j := range rv.Len() {
				walk(rv.Index(j))
				b.WriteString(" ")
			}
			b.WriteString("]")
		case reflect.String:
			b.WriteString(strconv.Quote(rv.String()))
		case reflect.Bool:
			b.WriteString(strconv.FormatBool(rv.Bool()))
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			b.WriteString(strconv.FormatInt(rv.Int(), 10))
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
			b.WriteString(strconv.FormatUint(rv.Uint(), 10))
		case reflect.Float32, reflect.Float64:
			b.WriteString(strconv.FormatFloat(rv.Float(), 'g', -1, 64))
		case reflect.Complex64, reflect.Complex128:
			fmt.Fprint(&b, rv.Complex())
		default: // func, chan, unsafe pointer
			fmt.Fprintf(&b, "%s:%x", rv.Kind(), rv.Pointer())
		}
	}
	walk(reflect.ValueOf(v))
	return b.String()
}

// genDiff shows where two snapshots first differ.
func genDiff(a, b string) string {
	al, bl := strings.Split(a, "\n"), strings.Split(b, "\n")
	for i := range min(len(al), len(bl)) {
		if al[i] != bl[i] {
			return fmt.Sprintf("line %d:\n  before: %s\n  after:  %s", i, genTrunc(al[i]), genTrunc(bl[i]))
		}
	}
	return fmt.Sprintf("%d lines before, %d after", len(al), len(bl))
}

type (
	propTextV struct{ S string }
	propTextP struct{ S string }
	propJSONV struct{ S string }
	propEmbed struct { // its MarshalText panics where the pointer is nil
		*propTextV
		N int
	}
	propInner struct{ I any }
	propTags  struct {
		propInner
		Skip any       `json:"-"`
		Zero propEmbed `json:",omitzero"`
		Omit any       `json:"o,omitempty"`
		Str  int       `json:",string"`
	}
	propNode struct {
		Up   *propNode `json:"-"`
		Kids []*propNode
	}
	propHidden struct {
		Up   *propShadow
		Tags map[any]any
	}
	propShadow struct { // its own fields hide those of propHidden
		propHidden
		Up, Tags int
	}
	propZero   struct{ Up *propIsZero }
	propIsZero struct {
		Z propZero `json:",omitzero"`
	}
	propOwned     struct{ Owner *propOwner }
	propOwner     struct{ Kids []propOwned }
	propEmbedSelf struct {
		X int
		*propEmbedSelf
	}
)

func (propZero) IsZero() bool                   { return true }
func (*propOwned) MarshalJSON() ([]byte, error) { return []byte("1"), nil }

func (t propTextV) MarshalText() ([]byte, error)  { return []byte("v" + t.S), nil }
func (t *propTextP) MarshalText() ([]byte, error) { return []byte("p" + t.S), nil }
func (t propJSONV) MarshalJSON() ([]byte, error)  { return json.Marshal([]any{t.S}) }

// genPropType returns a random Go type for a Props value. The kinds of key are
// those that we name as encoding/json does.
func genPropType(r *rand.Rand, depth int) reflect.Type {
	leaves := []reflect.Type{
		reflect.TypeFor[any](), reflect.TypeFor[encoding.TextMarshaler](), reflect.TypeFor[json.RawMessage](), reflect.TypeFor[int](), reflect.TypeFor[string](), reflect.TypeFor[chan int](),
		reflect.TypeFor[propTextV](), reflect.TypeFor[propTextP](), reflect.TypeFor[propJSONV](), reflect.TypeFor[propEmbed](), reflect.TypeFor[propTags](), reflect.TypeFor[propNode](),
		reflect.TypeFor[propShadow](), reflect.TypeFor[propIsZero](), reflect.TypeFor[propOwner](), reflect.TypeFor[propEmbedSelf](),
	}
	if depth > 3 {
		return leaves[r.IntN(len(leaves))]
	}
	switch r.IntN(8) {
	case 0, 1:
		return reflect.PointerTo(genPropType(r, depth+1))
	case 2:
		return reflect.SliceOf(genPropType(r, depth+1))
	case 3:
		return reflect.ArrayOf(2, genPropType(r, depth+1))
	case 4:
		keys := []reflect.Type{reflect.TypeFor[string](), reflect.TypeFor[int](), reflect.TypeFor[propTextV](), reflect.TypeFor[*propTextV](), reflect.TypeFor[encoding.TextMarshaler](), reflect.TypeFor[propEmbed]()}
		return reflect.MapOf(keys[r.IntN(len(keys))], genPropType(r, depth+1))
	}
	return leaves[r.IntN(len(leaves))]
}

// genPropValue sets v, of a type that genPropType returns, to a random value.
func genPropValue(r *rand.Rand, v reflect.Value, depth int) {
	switch n := v.Addr().Interface().(type) {
	case *propNode:
		n.Kids = []*propNode{{Up: n}}
		return
	case *propShadow:
		n.propHidden = propHidden{n, map[any]any{1.5: 1}}
		return
	case *propIsZero:
		n.Z.Up = n
		return
	case *propOwner:
		n.Kids = []propOwned{{n}}
		return
	case *propEmbedSelf:
		n.propEmbedSelf = n
		return
	}
	switch t := v.Type(); t.Kind() {
	case reflect.Int:
		v.SetInt(int64(r.IntN(3)))
	case reflect.String:
		v.SetString([]string{"", "a", "<\u2028"}[r.IntN(3)])
	case reflect.Pointer:
		if r.IntN(3) != 0 {
			v.Set(reflect.New(t.Elem()))
			genPropValue(r, v.Elem(), depth+1)
		}
	case reflect.Interface:
		if ct := genPropType(r, depth+1); depth < 8 && ct.Kind() != reflect.Interface {
			if !ct.Implements(t) {
				ct = reflect.PointerTo(ct)
			}
			if c := reflect.New(ct).Elem(); ct.Implements(t) {
				genPropValue(r, c, depth+1)
				v.Set(c)
			}
		}
	case reflect.Slice:
		if t == reflect.TypeFor[json.RawMessage]() {
			v.SetBytes([][]byte{nil, []byte(`{"r":[1, null]}`), []byte("null"), []byte("{")}[r.IntN(4)])
		} else if r.IntN(4) != 0 {
			v.Set(reflect.MakeSlice(t, 1, 1))
			genPropValue(r, v.Index(0), depth+1)
		}
	case reflect.Array:
		for i := range t.Len() {
			genPropValue(r, v.Index(i), depth+1)
		}
	case reflect.Map:
		if r.IntN(4) != 0 {
			k, e := reflect.New(t.Key()).Elem(), reflect.New(t.Elem()).Elem()
			for genPropValue(r, k, depth+1); !k.Comparable(); k.SetZero() {
			}
			genPropValue(r, e, depth+1)
			v.Set(reflect.MakeMap(t))
			v.SetMapIndex(k, e)
		}
	case reflect.Struct:
		for i := range t.NumField() {
			if t.Field(i).IsExported() {
				genPropValue(r, v.Field(i), depth+1)
			}
		}
	}
}

// TestGenerative_PropsMatchJSON checks that Schema writes a random Go value in
// Props as encoding/json does, and refuses one that encoding/json refuses.
// Where encoding/json panics, a method of the value did, and we may too.
func TestGenerative_PropsMatchJSON(t *testing.T) {
	var wrote, refused, panicked int
	for seed := range uint64(20000) {
		r := rand.New(rand.NewPCG(seed, 0))
		v := reflect.New(genPropType(r, 0)).Elem()
		genPropValue(r, v, 0)
		props := map[string]any{"p": v.Interface()}
		want, wantErr, jsonPanic := callNoPanic(func() (string, error) {
			b, err := json.Marshal(props["p"])
			return string(b), err
		})
		if jsonPanic != nil {
			panicked++
			continue
		}
		got, err, p := callNoPanic(func() (string, error) {
			s, err := (&SchemaNode{Type: "int", Props: props}).Schema()
			if err != nil {
				return "", err
			}
			return s.String(), nil
		})
		switch {
		case p != nil:
			t.Errorf("seed %d, %v: panic: %v", seed, v.Type(), p)
		case (err != nil) != (wantErr != nil):
			t.Errorf("seed %d, %v: got error %v, and encoding/json has %v", seed, v.Type(), err, wantErr)
		case err != nil:
			refused++
		default:
			wrote++
			var g struct{ P any }
			var w any
			if json.Unmarshal([]byte(got), &g) != nil || json.Unmarshal([]byte(want), &w) != nil || !reflect.DeepEqual(g.P, w) {
				t.Errorf("seed %d, %v: got %s, want p to be %s", seed, v.Type(), got, want)
			}
		}
	}
	if wrote < 5000 || refused < 1000 || panicked > 5000 {
		t.Errorf("wrote %d, refused %d, and encoding/json panicked for %d", wrote, refused, panicked)
	}

	// The size limit counts what an embedded unexported struct writes.
	var wide any = strings.Repeat("a", 1<<10)
	for range 17 {
		wide = []any{wide, wide}
	}
	if _, err := (&SchemaNode{Type: "int", Props: map[string]any{"p": struct{ propInner }{propInner{wide}}}}).Schema(); err == nil {
		t.Error("a value over the size limit in an embedded struct was accepted")
	}

	// A value of a few nodes that encoding/json would write as 2^40.
	wide = 1
	for range 40 {
		wide = []any{wide, wide}
	}
	for _, p := range []any{propInner{wide}, &propInner{wide}, struct{ propInner }{propInner{wide}}, struct{ M map[string]any }{map[string]any{"k": wide}}} {
		if _, err := (&SchemaNode{Type: "int", Props: map[string]any{"p": p}}).Schema(); err == nil || !strings.Contains(err.Error(), "nodes") {
			t.Errorf("a value over the node limit in a %T: got error %v", p, err)
		}
	}

	// A struct that nests so deep that walking it would overflow the stack, by
	// pointer and by value, and one just inside the limit on depth.
	type link struct{ Next any }
	for _, c := range []struct {
		levels int
		err    bool
	}{{maxSchemaJSONDepth - 10, false}, {maxSchemaJSONDepth + 10, true}, {450_000, true}} {
		var ptr, val any
		for range c.levels {
			ptr, val = &link{ptr}, link{val}
		}
		for _, p := range []any{ptr, val} {
			_, err := (&SchemaNode{Type: "int", Props: map[string]any{"p": p}}).Schema()
			if c.err != (err != nil && strings.Contains(err.Error(), "nests deeper")) || !c.err && err != nil {
				t.Errorf("%d levels of %T: got error %v, want one: %v", c.levels, p, err, c.err)
			}
		}
	}

	// A pointer around each map adds no level to the JSON.
	var maps any
	for range maxSchemaJSONDepth - 10 {
		inner := maps
		maps = map[string]any{"d": &inner}
	}
	if _, err := (&SchemaNode{Type: "int", Props: map[string]any{"p": maps}}).Schema(); err != nil {
		t.Errorf("maps behind pointers inside the depth limit: %v", err)
	}

	// Each part that encoding/json writes counts toward the limits before
	// json.Marshal runs, however few bytes it takes in memory.
	big, prefixes := strings.Repeat("k", 1<<20), make([]any, 40)
	for i := range prefixes {
		prefixes[i] = prefixes[:i]
	}
	repeat := func(v any) (vs []any) { return slices.Repeat([]any{v}, 300) }
	for name, p := range map[string]any{
		"string":      repeat(big),
		"key":         repeat(map[string]any{big: 1}),
		"RawMessage":  repeat(json.RawMessage(`"` + big + `"`)),
		"json.Number": repeat(json.Number(strings.Repeat("1", 1<<20))),
		"prefixes":    prefixes,
	} {
		ran := false
		_, err := (&SchemaNode{Type: "int", Props: map[string]any{"p": struct{ A, B any }{marshalRan{&ran}, p}}}).Schema()
		if err == nil || !strings.Contains(err.Error(), "expands to more") || ran {
			t.Errorf("%s: got error %v, and json.Marshal ran: %v", name, err, ran)
		}
	}
}

// marshalRan records that json.Marshal wrote it.
type marshalRan struct{ ran *bool }

func (m marshalRan) MarshalJSON() ([]byte, error) { *m.ran = true; return []byte("1"), nil }

// TestMatrix_SchemaForCopiesSpellReferences crosses how two copies of a
// definition in one CustomType's Schema spell a type that another CustomType
// defines. The copies are equal when the names bind the same type.
func TestMatrix_SchemaForCopiesSpellReferences(t *testing.T) {
	n := SchemaNode{Type: "fixed", Name: "N", Namespace: "a", Size: 4}
	other := SchemaNode{Type: "fixed", Name: "N", Namespace: "b", Size: 4}
	type abRec struct {
		A tagAliasA
		B tagAliasB
		C tagAliasC
	}
	type baRec struct {
		B tagAliasB
		A tagAliasA
		C tagAliasC
	}
	for _, x := range []string{"N", "a.N", "b.N"} {
		for _, y := range []string{"N", "a.N", "b.N"} {
			var fields []SchemaField
			for i, ref := range []string{x, y} {
				fields = append(fields, SchemaField{Name: fmt.Sprint("f", i), Type: SchemaNode{Type: "record", Name: "T", Namespace: "a", Fields: []SchemaField{{Name: "f", Type: SchemaNode{Type: ref}}}}})
			}
			opts := []SchemaOpt{
				CustomType{GoType: reflect.TypeFor[tagAliasA](), Schema: &n},
				CustomType{GoType: reflect.TypeFor[tagAliasB](), Schema: &SchemaNode{Type: "record", Name: "Two", Fields: fields}},
				CustomType{GoType: reflect.TypeFor[tagAliasC](), Schema: &other},
			}
			equal := (x == "b.N") == (y == "b.N")
			for _, typ := range []reflect.Type{reflect.TypeFor[abRec](), reflect.TypeFor[baRec]()} {
				if _, err := schemaFor(typ, opts...); (err == nil) != equal || !equal && !strings.Contains(err.Error(), "definition") {
					t.Errorf("%v with copies that name %s and %s: got error %v, want the copies to be equal: %v", typ, x, y, err, equal)
				}
			}
		}
	}
}

type (
	tagAliasA   struct{ V int }
	tagAliasB   struct{ V int }
	tagAliasC   struct{ V int }
	tagAliasRec struct {
		A tagAliasA
		B *tagAliasB
	}
)

// aliasLeaf returns the named type that a type-alias on a field of type n
// applies to, or nil. Where a union below has two named types, the first is the
// one that the Schema defines.
func aliasLeaf(n *schemaNode) *schemaNode {
	for ; n != nil && !isNamedKind(n.kind); n = cmp.Or(n.items, n.values) {
		if i := slices.IndexFunc(n.branches, func(b *schemaNode) bool { return aliasLeaf(b) != nil }); i >= 0 {
			return aliasLeaf(n.branches[i])
		}
	}
	return n
}

// TestGenerative_SchemaForTypeAliases builds a struct of random fields whose
// types have random CustomType Schemas, many of them named N, and puts
// type-alias tags on the fields. The schema without the tags says what each
// field names, and so whether SchemaFor takes the tags, and on what type.
func TestGenerative_SchemaForTypeAliases(t *testing.T) {
	fixed := func(name, ns string) *SchemaNode {
		return &SchemaNode{Type: "fixed", Name: name, Namespace: ns, Size: 4}
	}
	rec := func(name, ns string, types ...*SchemaNode) *SchemaNode {
		n := &SchemaNode{Type: "record", Name: name, Namespace: ns}
		for i, typ := range types {
			n.Fields = append(n.Fields, SchemaField{Name: fmt.Sprint("a", i), Type: *typ})
		}
		return n
	}
	ref := func(name string) *SchemaNode { return &SchemaNode{Type: name} }
	schemas := []*SchemaNode{
		fixed("N", ""), fixed("N", "x"), fixed("N", "q"), fixed("union", ""), rec("N", ""), rec("N", "x", ref("N")),
		rec("R", "", fixed("N", "")), rec("R", "q", fixed("N", "")), rec("R", "q", ref(".N")), rec("R", "x", fixed("N", "q"), ref("q.N")),
		ref("N"), ref(".N"), ref("x.N"), ref("q.N"), ref("union"), ref("int"), ref("q.R"),
		{Type: "N", Props: map[string]any{"p": 1}}, {Type: ".N", Props: map[string]any{"p": 1}}, {Type: "union", Props: map[string]any{"p": 1}},
		{Type: "array", Items: ref(".N")}, {Type: "map", Values: fixed("N", "")}, {Type: "union", Branches: []SchemaNode{*ref("null"), *fixed("N", "")}},
		{Type: "union", Branches: []SchemaNode{*fixed("N", "x"), *ref(".N")}},
	}
	optSets := [][]SchemaOpt{{WithName("Y")}, {WithName("x.Y")}, {WithName("Y"), WithNamespace("x")}, {WithName("q.Y"), WithNamespace("x")}, {WithName("N"), WithNamespace("x")}}
	types := []reflect.Type{reflect.TypeFor[tagAliasA](), reflect.TypeFor[tagAliasB](), reflect.TypeFor[tagAliasC](), reflect.TypeFor[tagAliasRec]()}

	var took, refused int
	for seed := range uint64(10000) {
		r := rand.New(rand.NewPCG(seed, 1))
		opts := slices.Clone(optSets[r.IntN(len(optSets))])
		defines := map[reflect.Type]bool{types[3]: true}
		for _, typ := range types[:3] {
			schema := schemas[r.IntN(len(schemas))]
			opts = append(opts, CustomType{GoType: typ, Schema: schema})
			n := cmp.Or(schema.Items, schema.Values, schema)
			defines[typ] = n.Name != "" || slices.ContainsFunc(n.Branches, func(b SchemaNode) bool { return b.Name != "" })
		}
		var plain, tagged []reflect.StructField
		var fieldDefines []bool
		tags := make([]string, 2+r.IntN(3))
		for i := range tags {
			typ := types[r.IntN(len(types))]
			fieldDefines = append(fieldDefines, defines[typ])
			switch r.IntN(8) {
			case 0:
				typ = reflect.PointerTo(typ)
			case 1:
				typ = reflect.SliceOf(typ)
			case 2:
				typ = reflect.MapOf(reflect.TypeFor[string](), typ)
			}
			f := reflect.StructField{Name: fmt.Sprint("F", i), Type: typ}
			plain = append(plain, f)
			if tags[i] = []string{"", "z", "z", "y"}[r.IntN(4)]; tags[i] != "" {
				f.Tag = reflect.StructTag(`avro:",type-alias=` + tags[i] + `"`)
			}
			tagged = append(tagged, f)
		}
		want, wantErr := schemaFor(reflect.StructOf(plain), opts...)
		got, err := schemaFor(reflect.StructOf(tagged), opts...)
		desc := fmt.Sprintf("seed %d, tags %q", seed, tags)
		if wantErr != nil {
			if err == nil {
				t.Errorf("%s: got %s, and without the tags %v", desc, got, wantErr)
			}
			continue
		}

		// The field that defines a type must have the alias. A later field has
		// the same alias or none, and an earlier one has none.
		ok, aliases := true, make(map[*schemaNode]string)
		visit := func(n *schemaNode, tag string, defines bool) {
			leaf := aliasLeaf(n)
			first, seen := aliases[leaf]
			switch {
			case leaf == nil || !seen && !defines:
				ok = ok && tag == ""
			case !seen:
				aliases[leaf] = tag
			default:
				ok = ok && (tag == "" || tag == first)
			}
		}
		for i, tag := range tags {
			n := want.node.fields[i].node
			if leaf := aliasLeaf(n); leaf != nil && leaf.name.short == "tagAliasRec" {
				visit(leaf.fields[0].node, "", defines[types[0]])
				visit(leaf.fields[1].node, "", defines[types[1]])
			}
			visit(n, tag, fieldDefines[i])
		}
		if !ok {
			refused++
			if err == nil {
				t.Errorf("%s: got %s, want an error for %s", desc, got, want)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: got error %v for %s", desc, err, want)
			continue
		}
		took++
		if s := strings.NewReplacer(`"aliases":["z"],`, "", `"aliases":["y"],`, "").Replace(got.String()); s != want.String() {
			t.Errorf("%s: got %s, want the types of %s", desc, got, want)
			continue
		}
		for i := range tags {
			leaf, gotLeaf := aliasLeaf(want.node.fields[i].node), aliasLeaf(got.node.fields[i].node)
			if leaf != nil && strings.Join(gotLeaf.bareAliases, " ") != aliases[leaf] {
				t.Errorf("%s: field %d names a type with aliases %q, want %q, in %s", desc, i, gotLeaf.bareAliases, aliases[leaf], got)
			}
		}
	}
	if took < 1000 || refused < 1000 {
		t.Errorf("took the tags of %d and refused those of %d", took, refused)
	}
}

// placeGraph is a graph of named types with short names that repeat across
// namespaces. Type i is a fixed of size i+1, or a record whose first field is
// named k<i> and whose others are unions of null and a type.
type placeGraph []placeType

type placeType struct {
	name nameKey
	refs []int // the types of a record's fields, or nil for a fixed

	// label is what the definition has of its own. Two types with one label
	// differ only where the types that they refer to do.
	label int
}

// id returns the type that n is, or that it refers to in a Root tree.
func (placeGraph) id(n *SchemaNode) int {
	if n.refTarget != nil {
		n = n.refTarget
	}
	if n.Type == "fixed" {
		return n.Size - 1
	}
	id, _ := strconv.Atoi(n.Fields[0].Name[1:])
	return id
}

// render writes type root, asking define at each place of a type not defined
// yet whether to define it there, and wrap at each reference to a null-namespace
// type whether to give the reference a property of its own.
func (g placeGraph) render(root int, define, wrap func() bool) string {
	defined := make(map[int]bool)
	var at func(id int) string
	at = func(id int) string {
		t := g[id]
		if defined[id] || len(defined) > 0 && !define() {
			if t.name.ns == "" && wrap() {
				return fmt.Sprintf(`{"type":".%s","w":1}`, t.name.short)
			}
			return strconv.Quote(t.name.fullname())
		}
		defined[id] = true
		if t.refs == nil {
			return fmt.Sprintf(`{"type":"fixed","name":%q,"namespace":%q,"size":%d}`, t.name.short, t.name.ns, t.label+1)
		}
		s := fmt.Sprintf(`{"type":"record","name":%q,"namespace":%q,"fields":[{"name":"k%d","type":"int"}`, t.name.short, t.name.ns, t.label)
		for i, to := range t.refs {
			s += fmt.Sprintf(`,{"name":"f%d","type":["null",%s]}`, i, at(to))
		}
		return s + "]}"
	}
	return at(root)
}

// binds reports whether each reference in s binds the type that g has there.
func (g placeGraph) binds(s *Schema, root int) bool {
	type pair struct {
		n  *SchemaNode
		id int
	}
	seen := make(map[pair]bool)
	var at func(n *SchemaNode, id int) bool
	at = func(n *SchemaNode, id int) bool {
		if g.id(n) != g[id].label {
			return false
		}
		if n.refTarget != nil {
			n = n.refTarget
		}
		if seen[pair{n, id}] || g[id].refs == nil {
			return true
		}
		seen[pair{n, id}] = true
		for i, to := range g[id].refs {
			if !at(&n.Fields[i+1].Type.Branches[1], to) {
				return false
			}
		}
		return true
	}
	return at(s.Root(), root)
}

// equal reports whether types i and j have equal definitions, all the way down.
func (g placeGraph) equal(i, j int) bool {
	seen := make(map[[2]int]bool)
	var at func(i, j int) bool
	at = func(i, j int) bool {
		if i == j || seen[[2]int{i, j}] {
			return true
		}
		seen[[2]int{i, j}] = true
		if g[i].name != g[j].name || g[i].label != g[j].label {
			return false
		}
		return slices.EqualFunc(g[i].refs, g[j].refs, at)
	}
	return at(i, j)
}

// randomTree appends types that refer to one another to g.
func randomTree(r *rand.Rand, g placeGraph) placeGraph {
	first := len(g)
	shorts := []string{"N", "M", "P"}
	if r.IntN(4) == 0 {
		shorts = []string{"N", "array", "fixed"}
	}
	used := make(map[nameKey]bool)
	for range 3 + r.IntN(5) {
		k := nameKey{[]string{"", "b", "c"}[r.IntN(3)], shorts[r.IntN(3)]}
		if used[k] {
			continue
		}
		used[k] = true
		t := placeType{name: k, label: len(g)}
		if len(g) == first || r.IntN(4) > 0 {
			t.refs = make([]int, 1+r.IntN(3))
		}
		g = append(g, t)
	}
	// In half of the trees a null-namespace type refers only to others, so that
	// it can move without a type of a namespace.
	var null []int
	for i := first; i < len(g); i++ {
		if g[i].name.ns == "" {
			null = append(null, i)
		}
	}
	alone := r.IntN(2) == 0
	for _, t := range g[first:] {
		for i := range t.refs {
			t.refs[i] = first + r.IntN(len(g)-first)
			if alone && t.name.ns == "" {
				t.refs[i] = null[r.IntN(len(null))]
			}
		}
	}
	return g
}

// placeNodes appends types that refer to one another to g, and returns the nodes
// that define or name them in the Root tree of a schema with all of them. It
// returns none where the text binds a name to another type.
func placeNodes(r *rand.Rand, g placeGraph, wrap bool) (placeGraph, []*SchemaNode) {
	first := len(g)
	if first > 1 && !wrap && r.IntN(4) > 0 {
		// A copy of the tree before, with one type changed: it can have another
		// label, or refer to another type. The definitions of a copy with wrap
		// would differ in the properties of their references too.
		n := first - 1
		for _, t := range g[1:first] {
			t.refs = slices.Clone(t.refs)
			for i := range t.refs {
				t.refs[i] += n
			}
			g = append(g, t)
		}
		if t := &g[first+r.IntN(n)]; t.refs == nil || r.IntN(2) == 0 {
			t.label = len(g)
		} else {
			t.refs[r.IntN(len(t.refs))] = first + r.IntN(n)
		}
	} else {
		g = randomTree(r, g)
	}
	var nodes []*SchemaNode
	s, err := Parse(g.render(first, func() bool { return r.IntN(3) != 0 }, func() bool { return wrap && r.IntN(3) == 0 }))
	if err == nil && g.binds(s, first) {
		for _, n := range genReach(s.Root()) {
			if n.refTarget != nil || n.Type == "record" || n.Type == "fixed" {
				nodes = append(nodes, n)
			}
		}
	}
	return g, nodes
}

// join appends a record type of the name k to g, whose fields are two or three
// of nodes, and returns the node that defines it. The tree of nodes begins at
// type from.
func (g placeGraph) join(r *rand.Rand, k nameKey, nodes []*SchemaNode, from int) (placeGraph, *SchemaNode) {
	t := placeType{name: k, label: len(g)}
	n := &SchemaNode{Type: "record", Name: k.short, Namespace: k.ns, Fields: []SchemaField{{Name: fmt.Sprint("k", t.label), Type: SchemaNode{Type: "int"}}}}
	for i := range 2 + r.IntN(2) {
		part := nodes[r.IntN(len(nodes))]
		t.refs = append(t.refs, g.index(part, from))
		n.Fields = append(n.Fields, SchemaField{Name: fmt.Sprint("f", i), Type: nullable(part)})
	}
	return append(slices.Clip(g), t), n
}

// index returns the type that n is, of the tree that begins at type from.
func (g placeGraph) index(n *SchemaNode, from int) int {
	label := g.id(n)
	return from + slices.IndexFunc(g[from:], func(t placeType) bool { return t.label == label })
}

func nullable(n *SchemaNode) SchemaNode {
	return SchemaNode{Type: "union", Branches: []SchemaNode{{Type: "null"}, *n}}
}

// clash reports whether two types that type 0 reaches can have one name, where
// type 0 has the name top and a null-namespace type can move to home.
func (g placeGraph) clash(top nameKey, home string) bool {
	names, seen := map[nameKey]int{top: 0}, map[int]bool{0: true}
	for todo := []int{0}; len(todo) > 0; todo = todo[1:] {
		for _, id := range g[todo[0]].refs {
			if seen[id] {
				continue
			}
			seen[id] = true
			todo = append(todo, id)
			k := g[id].name
			for _, k := range []nameKey{k, {cmp.Or(k.ns, home), k.short}} {
				if other, ok := names[k]; ok && !g.equal(other, id) {
					return true
				}
				names[k] = id
			}
		}
	}
	return false
}

// TestGenerative_SchemaNodeSharedShortNames converts parts of Root trees whose
// types share short names between the null namespace and others. Schema gives a
// schema where each reference binds its type, and so does SchemaFor for parts of
// two trees, unless two types get one name.
func TestGenerative_SchemaNodeSharedShortNames(t *testing.T) {
	seeds := 20000
	if testing.Short() || raceEnabled {
		seeds = 2000
	}
	type a struct{ X chan int }
	type b struct{ X chan int }
	type T struct {
		K int32 `avro:"k0"`
		A a     `avro:"f0"`
		B b     `avro:"f1"`
	}
	converted, dotted, inferred := 0, 0, 0
	for seed := range seeds {
		r := rand.New(rand.NewPCG(uint64(seed), 7))
		wrap := r.IntN(2) == 0
		g, nodes := placeNodes(r, placeGraph{{name: nameKey{"", "T"}}}, wrap)
		if nodes == nil {
			continue
		}
		// Each part alone, and then two or three under a new record.
		for i := range len(nodes) + 4 {
			g, root, n := g, 0, (*SchemaNode)(nil)
			if i < len(nodes) {
				n = nodes[i]
				root = g.id(n)
			} else {
				root = len(g)
				g, n = g.join(r, nameKey{[]string{"", "b", "z"}[r.IntN(3)], "Top"}, nodes, 1)
			}
			got, err := n.Schema()
			if err != nil {
				t.Fatalf("seed %d, part %d of %v: %v", seed, i, g, err)
			}
			if !g.binds(got, root) {
				t.Fatalf("seed %d, part %d of %v: a reference binds another type in %s", seed, i, g, got)
			}
			converted++
			if strings.Contains(got.String(), `".`) {
				dotted++
			}
		}
		// Two parts of one tree or of two, each as the Schema of a CustomType.
		others, from := nodes, 1
		if r.IntN(3) > 0 {
			from = len(g)
			if g, others = placeNodes(r, g, wrap); others == nil {
				continue
			}
		}
		// In half of the pairs, the first is a record of types that move, and the
		// second is a record in a namespace, where they stay.
		x, y := nodes[r.IntN(len(nodes))], others[r.IntN(len(others))]
		g[0].refs = []int{g.index(x, 1), g.index(y, from)}
		if r.IntN(2) == 0 {
			null := slices.DeleteFunc(slices.Clone(nodes), func(n *SchemaNode) bool { return g[g.index(n, 1)].name.ns != "" })
			if len(null) == 0 {
				null = nodes
			}
			g[0].refs = []int{len(g), len(g) + 1}
			g, x = g.join(r, nameKey{"", "X"}, null, 1)
			g, y = g.join(r, nameKey{"z", "Y"}, others, from)
		}
		nx, ny := nullable(x), nullable(y)
		for _, c := range []struct {
			top  nameKey
			home string // the namespace that a null-namespace type can move to
			opts []SchemaOpt
		}{
			{nameKey{"", "N"}, "", []SchemaOpt{WithName("N")}},
			{nameKey{"b", "T"}, "", []SchemaOpt{WithNamespace("b")}},
			{nameKey{"b", "T"}, "b", []SchemaOpt{WithName("b.T")}},
			{nameKey{"x", "N"}, "x", []SchemaOpt{WithName("x.N")}},
			{nameKey{"x", "T"}, "x", []SchemaOpt{WithName("x.T")}},
			{nameKey{"x", "N"}, "", []SchemaOpt{WithName("x.N"), WithNamespace("b")}},
		} {
			opts := c.opts
			got, err := SchemaFor[T](append(opts, CustomType{GoType: reflect.TypeFor[a](), Schema: &nx}, CustomType{GoType: reflect.TypeFor[b](), Schema: &ny})...)
			if err != nil {
				if !strings.Contains(err.Error(), "two different definitions") || !g.clash(c.top, c.home) {
					t.Fatalf("seed %d, SchemaFor with %v of %v: %v", seed, opts, g, err)
				}
				continue
			}
			if !g.binds(got, 0) {
				t.Fatalf("seed %d, SchemaFor with %v of %v: a reference binds another type in %s", seed, opts, g, got)
			}
			inferred++
		}
	}
	if converted < seeds || dotted < seeds/20 || inferred < seeds/2 {
		t.Errorf("%d parts convert, %d of them with a leading dot, and SchemaFor takes %d", converted, dotted, inferred)
	}
}
