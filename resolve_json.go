package avro

import (
	"reflect"
	"slices"
)

// resolvedBranch is what a writer's branch is read as: a branch of the reader's
// union, or a nil branch of an empty union if the reader is no union.
type resolvedBranch struct{ union, branch *schemaNode }

// jsonNode returns the node that decodes the writer's JSON: the reader's, with
// the writer's field names and unions.
func (ctx *resolveCtx) jsonNode(r, w *schemaNode) *schemaNode {
	pair := nodePair{r, w}
	if nd := ctx.json[pair]; nd != nil {
		return nd
	}
	to := ctx.parts[pair]
	switch {
	case w.kind == "union":
		nd := *w
		nd.decodeJSON = nil
		nd.branches = make([]*schemaNode, len(w.branches))
		for i, wb := range w.branches {
			if r.kind == "union" {
				nd.branches[i] = ctx.jsonBranch(wb, r, r.branches[to[i]])
			} else {
				nd.branches[i] = ctx.jsonBranch(wb, r, nil)
			}
		}
		return &nd
	case w.kind == "null" && r.kind == "union":
		return &schemaNode{kind: "null"}
	case r.kind == "union":
		branch := ctx.jsonBranch(w, r, r.branches[to[0]])
		nd := *r
		nd.decodeJSON = func(d *jsonDecoder, v reflect.Value, _ *schemaNode) error {
			return d.decodeBranchInto(v, r, branch)
		}
		return &nd
	case r.kind != w.kind:
		return ctx.jsonLeaf(r, w)
	}
	switch r.kind {
	case "record":
		return ctx.jsonRecord(r, w, to)
	case "array":
		nd := *r
		nd.zeroByteItems, nd.items = w.zeroByteItems, ctx.jsonNode(r.items, w.items)
		return &nd
	case "map":
		nd := *r
		nd.values = ctx.jsonNode(r.values, w.values)
		return &nd
	case "enum":
		nd := r
		if !slices.Equal(r.symbols, w.symbols) {
			nd = ctx.jsonLeaf(r, w)
		}
		ctx.json[pair] = nd
		return nd
	case "bytes", "fixed":
		// Only a node of the same decimal can decode a JSON number.
		raw := r.decodeJSON != nil
		if cw := ctx.custom[r]; cw != nil {
			raw = cw.suppressLogical
		}
		wd, rd := hasDecimalBareNumberArm(w), hasDecimalBareNumberArm(r)
		if (wd || rd) && (r.logical != w.logical || raw) {
			return ctx.jsonLeaf(r, w)
		}
	}
	return r
}

// jsonBranch returns the writer's branch wb, which decodes as the reader's rb.
func (ctx *resolveCtx) jsonBranch(wb, union, rb *schemaNode) *schemaNode {
	target := rb
	if rb == nil {
		target, union = union, new(schemaNode)
	}
	node := ctx.jsonNode(target, wb)
	nd := *wb
	nd.resolved = &resolvedBranch{union, rb}
	// decodeValue has counted the depth of nd, whose kind is that of node if it
	// nests.
	nd.decodeJSON = func(d *jsonDecoder, v reflect.Value, _ *schemaNode) error {
		if node.decodeJSON != nil {
			return node.decodeJSON(d, v, node)
		}
		return d.decodeKind(v, node)
	}
	return &nd
}

func (ctx *resolveCtx) jsonRecord(r, w *schemaNode, to []int) *schemaNode {
	nd := new(schemaNode)
	*nd = *r
	ctx.json[nodePair{r, w}] = nd
	nd.fields = append([]fieldNode(nil), r.fields...)
	nd.fieldIdx = make(map[string]int, len(w.fieldIdx))
	nd.serRecord = &serRecord{fields: append([]serRecordField(nil), r.serRecord.fields...)}
	nd.deserRecord = &deserRecord{names: r.deserRecord.names, fields: append([]deserRecordField(nil), r.deserRecord.fields...)}

	idx := make([]int, len(w.fields)) // of the writer's fields in nd.fields
	for i := range w.fields {
		wf := &w.fields[i]
		if idx[i] = to[i]; to[i] < 0 {
			idx[i] = len(nd.fields)
			nd.fields = append(nd.fields, *wf)
			nd.fields[idx[i]].dropped = true
			continue
		}
		rf := &nd.fields[to[i]]
		// A field that the JSON lacks has the writer's default.
		if rf.hasDefault = wf.hasDefault; wf.hasDefault {
			nd.serRecord.fields[to[i]] = w.serRecord.fields[i]
			nd.deserRecord.fields[to[i]].fn = ctx.decoder(rf.node, wf.node).deser
		}
		rf.node = ctx.jsonNode(rf.node, wf.node)
	}
	for name, i := range w.fieldIdx {
		nd.fieldIdx[name] = idx[i]
	}
	return nd
}

// jsonLeaf returns a node for a value that is read as another type, such as an
// int as a double. It goes through the writer's binary, as in Decode.
func (ctx *resolveCtx) jsonLeaf(r, w *schemaNode) *schemaNode {
	deser := ctx.decoder(r, w).deser
	leaf := w
	if w.decodeJSON != nil {
		leaf = new(schemaNode)
		*leaf = *w
		leaf.decodeJSON = nil
	}
	nd := *r
	nd.decodeJSON = func(d *jsonDecoder, v reflect.Value, _ *schemaNode) error {
		b, err := d.leafBinary(leaf)
		if err != nil {
			return err
		}
		_, err = deser(b, v, d.slab)
		return err
	}
	return &nd
}

// leafBinary returns the binary of the next JSON value, which node is the
// schema of. node is no container and has no CustomType.
func (ctx *jsonDecoder) leafBinary(node *schemaNode) ([]byte, error) {
	var x any
	if c := ctx.scanner.peek(); c != '"' && hasDecimalBareNumberArm(node) {
		num, scale, err := ctx.consumeDecimalNumber(node)
		if err != nil {
			return nil, err
		}
		b, err := decimalNumberBytes(num, scale, node)
		if err != nil {
			return nil, err
		}
		x = b
	} else {
		ctx.suppressLogical = true
		if err := ctx.decodeKind(reflect.ValueOf(&x).Elem(), node); err != nil {
			return nil, err
		}
	}
	if b, ok := x.([]byte); ok && node.kind == "fixed" {
		return b, nil
	}
	if node.kind == "enum" {
		return node.ser(nil, reflect.ValueOf(x), 0)
	}
	return serPrimitive[node.kind](nil, reflect.ValueOf(x), 0)
}
