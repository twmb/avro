package avro

import (
	"fmt"
	"slices"
	"strings"
)

// CheckCompatibility reports whether data written with the writer schema can
// be read by the reader schema. We return nil on success, or a
// [*CompatibilityError] describing the first incompatibility.
//
// See [Resolve] for a note on argument order.
func CheckCompatibility(writer, reader *Schema) error {
	_, err := matchSchemas(reader.node, writer.node)
	return err
}

type nodePair struct {
	r, w *schemaNode
}

// schemaPath is where we are in a pair of schemas; the root is nil. We build
// the text only for an error, since a recursive pair can nest very deep.
type schemaPath struct {
	up    *schemaPath
	name  string // a field's name, or ".items" or ".values"
	depth int
}

func (p *schemaPath) to(name string) *schemaPath { return &schemaPath{p, name, p.len() + 1} }

func (p *schemaPath) len() int {
	if p == nil {
		return 0
	}
	return p.depth
}

func (p *schemaPath) String() string {
	if p == nil {
		return "(root)"
	}
	names := make([]string, p.depth)
	for ; p != nil; p = p.up {
		names[p.depth-1] = p.name
	}
	var b strings.Builder
	for i, name := range names {
		if i > 0 && !strings.HasPrefix(name, ".") {
			b.WriteByte('.')
		}
		b.WriteString(name)
	}
	return b.String()
}

// maxPathDepth bounds how deep we walk a pair of schemas. Two recursive types
// with cycles of different lengths make new pairs at each level, which could
// overflow the stack.
const maxPathDepth = 100_000

func compatErr(path *schemaPath, readerType, writerType, detail string) error {
	return &CompatibilityError{
		Path:       path.String(),
		ReaderType: readerType,
		WriterType: writerType,
		Detail:     detail,
	}
}

// schemaMatch is how a reader reads a writer, found in one walk.
type schemaMatch struct {
	// parts has, for each pair of nodes, what the reader has for each part of
	// the writer: the index of a field or -1, of a symbol, or of a branch.
	parts map[nodePair][]int
	// badDefault is the error of the first default that we cannot read, which
	// only Resolve needs.
	badDefault error
}

func matchSchemas(r, w *schemaNode) (*schemaMatch, error) {
	m := &schemaMatch{parts: make(map[nodePair][]int)}
	return m, m.match(r, w, nil)
}

// match matches r and w at path, and all inside them. Every branch of a
// writer's union must match. Java and fastavro return the error only for data
// that has the branch, but we return it before you read any data.
func (m *schemaMatch) match(r, w *schemaNode, path *schemaPath) error {
	if r == nil || w == nil {
		return compatErr(path, nodeKind(r), nodeKind(w), "nil schema")
	}
	r, w = r.def(), w.def()
	pair := nodePair{r, w}
	if _, seen := m.parts[pair]; seen {
		return nil
	}
	m.parts[pair] = nil
	if path.len() > maxPathDepth {
		return &CompatibilityError{Path: "(recursive)", ReaderType: r.kind, WriterType: w.kind, Detail: fmt.Sprintf("the schemas pair up more than %d levels deep", maxPathDepth)}
	}

	switch {
	case r.kind == "union":
		branches := newReaderBranchLookup(r)
		if w.kind != "union" {
			i := branches.match(w)
			if i < 0 {
				return compatErr(path, r.kind, w.kind, "writer type matches no reader union branch")
			}
			m.parts[pair] = []int{i}
			return m.match(r.branches[i], w, path)
		}
		to := make([]int, len(w.branches))
		m.parts[pair] = to
		for i, wb := range w.branches {
			if to[i] = branches.match(wb); to[i] < 0 {
				return compatErr(path, r.kind, fmt.Sprintf("union[%d]:%s", i, wb.kind), "writer union branch has no matching reader branch")
			}
			if err := m.match(r.branches[to[i]], wb, path); err != nil {
				return err
			}
		}
		return nil
	case w.kind == "union":
		for _, wb := range w.branches {
			if err := m.match(r, wb, path); err != nil {
				return err
			}
		}
		return nil
	case r.kind != w.kind:
		if promotions[w.kind+">"+r.kind] == nil {
			return compatErr(path, r.kind, w.kind, "incompatible types")
		}
		return nil
	case isNamedKind(r.kind) && !namesMatch(r, w):
		return compatErr(path, r.fullname(), w.fullname(), r.kind+" names do not match")
	}

	switch r.kind {
	case "record":
		return m.record(r, w, path)
	case "array":
		return m.match(r.items, w.items, path.to(".items"))
	case "map":
		return m.match(r.values, w.values, path.to(".values"))
	case "enum":
		to := make([]int, len(w.symbols))
		m.parts[pair] = to
		for i, ws := range w.symbols {
			j, ok := r.symbolIndex(ws)
			if !ok && r.hasEnumDef {
				j, ok = r.symbolIndex(r.enumDef)
			}
			if !ok {
				return compatErr(path, r.fullname(), w.fullname(),
					fmt.Sprintf("writer enum symbol %q not in reader and reader has no default", truncForError(ws)))
			}
			to[i] = j
		}
		return nil
	case "fixed":
		if r.size != w.size {
			return compatErr(path, fmt.Sprintf("fixed(%d)", r.size), fmt.Sprintf("fixed(%d)", w.size), "fixed sizes differ")
		}
	}
	// We refuse to read a decimal as a big-decimal, or a big-decimal as a
	// decimal. A big-decimal has its scale in its bytes and a decimal does not,
	// so reading the bytes of one type as the other gives a wrong number. The
	// spec has no rule for this.
	//
	// We could convert a decimal to a big-decimal later, since every decimal
	// fits in a big-decimal. Both types have the same canonical form, so Resolve
	// would have to stop returning the reader as-is for them, and
	// DecodeSingleObject could not tell which type a message has.
	if r.logical == "decimal" && w.logical == "big-decimal" || r.logical == "big-decimal" && w.logical == "decimal" {
		return compatErr(path, r.logical, w.logical, "only a big-decimal has its scale in its bytes")
	}
	// The spec: decimals match if their precision and scale do.
	if r.logical == "decimal" && w.logical == "decimal" && (r.precision != w.precision || r.scale != w.scale) {
		return compatErr(path,
			fmt.Sprintf("decimal(%d,%d)", r.precision, r.scale),
			fmt.Sprintf("decimal(%d,%d)", w.precision, w.scale),
			"decimal precision or scale differ")
	}
	return nil
}

func (m *schemaMatch) record(r, w *schemaNode, path *schemaPath) error {
	to := make([]int, len(w.fields))
	m.parts[nodePair{r, w}] = to
	from := make([]int, len(r.fields)) // one more than the index of the writer's field, or 0
	for i := range w.fields {
		name := w.fields[i].name
		j, ok := r.fieldIdx[name]
		if !ok {
			to[i] = -1
			continue
		}
		// Two writer fields would go into one reader field. Java refuses that
		// as well, and fastavro drops the second.
		if from[j] > 0 {
			return compatErr(path, "record", "record",
				fmt.Sprintf("writer fields %q and %q both resolve to reader field %q (via name + alias collision); rename the writer or drop the alias to disambiguate",
					truncForError(w.fields[from[j]-1].name), truncForError(name), truncForError(r.fields[j].name)))
		}
		to[i], from[j] = j, i+1
	}
	for j := range r.fields {
		rf := &r.fields[j]
		if i := from[j]; i > 0 {
			if err := m.match(rf.node, w.fields[i-1].node, path.to(rf.name)); err != nil {
				return err
			}
			continue
		}
		if !rf.hasDefault {
			return &CompatibilityError{
				Path:       path.to(rf.name).String(),
				ReaderType: rf.node.kind,
				Detail:     "reader field has no default and is missing from writer",
			}
		}
		if _, err := r.serRecord.fields[j].readDefault(); err != nil && m.badDefault == nil {
			m.badDefault = fmt.Errorf("field %s: %w", truncForError(path.to(rf.name).String()), err)
		}
	}
	return nil
}

// namesMatch reports whether the types match by fullname, by short name, as the
// spec says for any namespace, or by one of the reader's aliases. An alias
// without a dot matches the short name too, as in fastavro. One with a dot
// matches only that fullname, as in Java and fastavro.
func namesMatch(r, w *schemaNode) bool {
	return r.name.short == w.name.short || slices.Contains(r.aliases, w.name) || slices.Contains(r.bareAliases, w.name.short)
}

// readerBranchLookup finds the branch of a reader's union for a writer's node.
// The best match is by full name or alias, the next by the name without its
// namespace, and the last by promotion. The first of two equal branches wins. A
// kind with no name matches itself as if by a full name.
//
// Java matches only a record without its namespace. We do so for an enum and a
// fixed too, as fastavro does.
type readerBranchLookup struct {
	branches map[branchKey]int
	kinds    map[string]int // for a promotion, which only a kind with no name has
}

// branchKey is what a writer's node must have to match a branch. That includes
// the size of a fixed, so that the union can have another branch that fits.
type branchKey struct {
	kind  string
	size  int
	name  nameKey
	short bool // name has no namespace, and matches any
}

func newReaderBranchLookup(r *schemaNode) readerBranchLookup {
	lk := readerBranchLookup{make(map[branchKey]int, 2*len(r.branches)), make(map[string]int, len(r.branches))}
	for i, n := range slices.Backward(r.branches) { // so that the first of two is what stays
		lk.kinds[n.kind] = i
		lk.branches[branchKey{n.kind, n.size, n.name, false}] = i
		for _, alias := range n.aliases {
			lk.branches[branchKey{n.kind, n.size, alias, false}] = i
		}
		if isNamedKind(n.kind) {
			lk.branches[branchKey{n.kind, n.size, nameKey{short: n.name.short}, true}] = i
		}
		for _, alias := range n.bareAliases { // see namesMatch
			lk.branches[branchKey{n.kind, n.size, nameKey{short: alias}, true}] = i
		}
	}
	return lk
}

// match returns the index of the best branch for w, or -1.
func (lk readerBranchLookup) match(w *schemaNode) int {
	if i, ok := lk.branches[branchKey{w.kind, w.size, w.name, false}]; ok {
		return i
	}
	if i, ok := lk.branches[branchKey{w.kind, w.size, nameKey{short: w.name.short}, true}]; ok {
		return i
	}
	best := -1
	for kind, i := range lk.kinds {
		if promotions[w.kind+">"+kind] != nil && (best < 0 || i < best) {
			best = i
		}
	}
	return best
}

func nodeKind(n *schemaNode) string {
	if n == nil {
		return "<nil>"
	}
	return n.kind
}
