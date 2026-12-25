package avro

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
)

// resolvedBranch is what a branch of the writer's union resolves to: a branch
// of the reader's union, or a nil branch of an empty union for a reader that
// is no union.
type resolvedBranch struct{ union, branch *schemaNode }

// jsonNode returns the node that DecodeJSON decodes the writer's JSON with: the
// reader's node, with the names of the writer's fields and with its unions. A
// CustomType of the reader is on it as it is on r.
func (ctx *resolveCtx) jsonNode(r, w *schemaNode) (*schemaNode, error) {
	pair := nodePair{r, w}
	if nd := ctx.json[pair]; nd != nil {
		return nd, nil
	}
	switch {
	case w.kind == "union":
		return ctx.jsonWriterUnion(r, w)
	case w.kind == "null" && r.kind == "union":
		return &schemaNode{kind: "null"}, nil
	case r.kind == "union":
		rb := newReaderBranchLookup(r).match(w)
		if rb == nil {
			return nil, errors.New("avro: " + detailWriterTypeNoReaderBranch)
		}
		branch, err := ctx.jsonBranch(w, r, rb)
		if err != nil {
			return nil, err
		}
		nd := *r
		nd.decodeJSON = func(d *jsonDecoder, v reflect.Value, _ *schemaNode) error {
			return d.decodeBranchInto(v, r, branch)
		}
		return &nd, nil
	case r.kind != w.kind:
		return ctx.jsonLeaf(r, w)
	}
	var err error
	switch r.kind {
	case "record":
		return ctx.jsonRecord(r, w)
	case "array":
		nd := *r
		nd.zeroByteItems = w.zeroByteItems
		nd.items, err = ctx.jsonNode(r.items, w.items)
		return &nd, err
	case "map":
		nd := *r
		nd.values, err = ctx.jsonNode(r.values, w.values)
		return &nd, err
	case "enum":
		nd := r
		if !slices.Equal(r.symbols, w.symbols) {
			if nd, err = ctx.jsonLeaf(r, w); err != nil {
				return nil, err
			}
		}
		ctx.json[pair] = nd
		return nd, nil
	case "bytes", "fixed":
		// A decimal takes a JSON number, which only a node that decodes the
		// same decimal decodes as it is.
		raw := r.decodeJSON != nil
		if cw := ctx.custom[r]; cw != nil {
			raw = cw.suppressLogical
		}
		wd, rd := hasDecimalBareNumberArm(w), hasDecimalBareNumberArm(r)
		if (wd || rd) && (r.logical != w.logical || raw) {
			return ctx.jsonLeaf(r, w)
		}
	}
	return r, nil
}

// jsonBranch returns the branch wb of the writer's union, which decodes as the
// branch rb of the reader's union.
func (ctx *resolveCtx) jsonBranch(wb, union, rb *schemaNode) (*schemaNode, error) {
	target := rb
	if rb == nil {
		target, union = union, new(schemaNode)
	}
	node, err := ctx.jsonNode(target, wb)
	if err != nil {
		return nil, err
	}
	nd := *wb
	nd.resolved = &resolvedBranch{union, rb}
	// decodeValue has counted the depth of nd, whose kind is node's if it nests.
	nd.decodeJSON = func(d *jsonDecoder, v reflect.Value, _ *schemaNode) error {
		if node.decodeJSON != nil {
			return node.decodeJSON(d, v, node)
		}
		return d.decodeKind(v, node)
	}
	return &nd, nil
}

func (ctx *resolveCtx) jsonWriterUnion(r, w *schemaNode) (*schemaNode, error) {
	nd := *w
	nd.decodeJSON = nil
	nd.branches = make([]*schemaNode, len(w.branches))
	var lookup readerBranchLookup
	if r.kind == "union" {
		lookup = newReaderBranchLookup(r)
	}
	for i, wb := range w.branches {
		var rb *schemaNode
		if r.kind == "union" {
			if rb = lookup.match(wb); rb == nil {
				return nil, errors.New("avro: " + detailWriterBranchNoReaderBranch)
			}
		}
		var err error
		if nd.branches[i], err = ctx.jsonBranch(wb, r, rb); err != nil {
			return nil, err
		}
	}
	return &nd, nil
}

func (ctx *resolveCtx) jsonRecord(r, w *schemaNode) (*schemaNode, error) {
	nd := new(schemaNode)
	*nd = *r
	ctx.json[nodePair{r, w}] = nd
	nd.fields = append([]fieldNode(nil), r.fields...)
	nd.fieldIdx = make(map[string]int, len(w.fieldIdx))
	nd.serRecord = &serRecord{fields: append([]serRecordField(nil), r.serRecord.fields...)}
	nd.deserRecord = &deserRecord{names: r.deserRecord.names, fields: append([]deserRecordField(nil), r.deserRecord.fields...)}

	lookup := newReaderFieldLookup(r)
	idx := make([]int, len(w.fields)) // of the writer's fields in nd.fields
	for i := range w.fields {
		wf := &w.fields[i]
		ri := lookup.index(wf.name)
		if ri < 0 {
			idx[i] = len(nd.fields)
			nd.fields = append(nd.fields, *wf)
			nd.fields[idx[i]].dropped = true
			continue
		}
		idx[i] = ri
		rf := &nd.fields[ri]
		// A field that the JSON lacks has the writer's default.
		if rf.hasDefault = wf.hasDefault; wf.hasDefault {
			nd.serRecord.fields[ri] = w.serRecord.fields[i]
			resolved, err := resolveNode(rf.node, wf.node, nil, ctx)
			if err != nil {
				return nil, err
			}
			nd.deserRecord.fields[ri].fn = resolved.deser
		}
		var err error
		if rf.node, err = ctx.jsonNode(rf.node, wf.node); err != nil {
			return nil, err
		}
	}
	for name, i := range w.fieldIdx {
		nd.fieldIdx[name] = idx[i]
	}
	return nd, nil
}

// jsonLeaf returns a node for a value that the reader reads as another type,
// such as an int as a double. We decode it from the writer's binary, as Decode
// does.
func (ctx *resolveCtx) jsonLeaf(r, w *schemaNode) (*schemaNode, error) {
	resolved, err := resolveNode(r, w, nil, ctx)
	if err != nil {
		return nil, err
	}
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
		_, err = resolved.deser(b, v, d.slab)
		return err
	}
	return &nd, nil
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
	switch x := x.(type) {
	case int32:
		return appendVarint(nil, x), nil
	case int64:
		return appendVarlong(nil, x), nil
	case float32:
		return appendUint32(nil, math.Float32bits(x)), nil
	case float64:
		return appendUint64(nil, math.Float64bits(x)), nil
	case string:
		if node.kind == "enum" {
			i, _ := node.symbolIndex(x)
			return appendVarint(nil, int32(i)), nil
		}
		return append(appendVarlong(nil, int64(len(x))), x...), nil
	case []byte:
		if node.kind == "fixed" {
			return x, nil
		}
		return append(appendVarlong(nil, int64(len(x))), x...), nil
	}
	return nil, fmt.Errorf("avro json: unexpected %T for Avro type %s", x, node.kind)
}
