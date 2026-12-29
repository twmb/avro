package avro

import (
	"fmt"
	"sync"
)

// skipfn returns src after the next value. sl counts depth and zero-byte items.
type skipfn func(src []byte, sl *slab) ([]byte, error)

func skipNull(src []byte, _ *slab) ([]byte, error) {
	return src, nil
}

// needLen returns an error if src is shorter than n bytes.
func needLen(src []byte, n int, typ string) error {
	if len(src) < n {
		return &ShortBufferError{Type: typ, Need: n, Have: len(src)}
	}
	return nil
}

func skipBytesN(src []byte, n int, typ string) ([]byte, error) {
	if err := needLen(src, n, typ); err != nil {
		return nil, err
	}
	return src[n:], nil
}

func skipBoolean(src []byte, _ *slab) ([]byte, error) { return skipBytesN(src, 1, "boolean") }
func skipFloat(src []byte, _ *slab) ([]byte, error)   { return skipBytesN(src, 4, "float") }
func skipDouble(src []byte, _ *slab) ([]byte, error)  { return skipBytesN(src, 8, "double") }

func skipInt(src []byte, _ *slab) ([]byte, error) {
	_, src, err := readVarint(src)
	return src, err
}

func skipLong(src []byte, _ *slab) ([]byte, error) {
	_, src, err := readVarlong(src)
	return src, err
}

func skipBytes(src []byte, _ *slab) ([]byte, error) {
	n, src, err := readLength(src, "bytes")
	if err != nil {
		return nil, err
	}
	return src[n:], nil
}

func skipFixed(size int) skipfn {
	return func(src []byte, _ *slab) ([]byte, error) { return skipBytesN(src, size, "fixed") }
}

type skipRecordFields struct {
	once     sync.Once
	fields   []skipfn
	node     *schemaNode
	skippers *recordSkippers
}

// recordSkippers has the one skipper of each record of a parse or a resolution.
// Without it, a recursive record would compile another for each path through
// the data.
type recordSkippers struct {
	// Two records can compile at the same time, at decode.
	mu    sync.Mutex
	skips map[*schemaNode]skipfn
	// walk is set if the schema has an array of zero-byte items. We must count
	// those as Decode does, so we cannot jump over a block by its size.
	walk bool
}

// skipRecord returns the skipper of the record w, made on the first call.
func skipRecord(w *schemaNode, rs *recordSkippers) skipfn {
	w = w.def()
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if skip := rs.skips[w]; skip != nil {
		return skip
	}
	s := &skipRecordFields{node: w, skippers: rs}
	if rs.skips == nil {
		rs.skips = make(map[*schemaNode]skipfn)
	}
	rs.skips[w] = s.skip
	return s.skip
}

// compiled returns the skipper of each field. We compile them on first use, so a
// schema costs nothing for the records that no decode skips.
func (s *skipRecordFields) compiled() []skipfn {
	s.once.Do(func() {
		s.fields = make([]skipfn, len(s.node.fields))
		for i := range s.node.fields {
			s.fields[i] = buildSkip(s.node.fields[i].node, s.skippers)
		}
	})
	return s.fields
}

func (s *skipRecordFields) skip(src []byte, sl *slab) ([]byte, error) {
	if sl.depth >= maxDepth {
		return nil, errTooDeep
	}
	sl.depth++
	defer func() { sl.depth-- }()
	var err error
	for _, f := range s.compiled() {
		if src, err = f(src, sl); err != nil {
			return nil, err
		}
	}
	return src, nil
}

// skipBlocks skips an array or a map whose items or entries take at least min
// bytes. It jumps over a block that has a size, unless walk is set. It checks
// every count, so that a skip refuses what a decode refuses.
func skipBlocks(kind string, min int, walk bool, inner skipfn) skipfn {
	return func(src []byte, sl *slab) ([]byte, error) {
		if sl.depth >= maxDepth {
			return nil, errTooDeep
		}
		sl.depth++
		defer func() { sl.depth-- }()
		for {
			count, size, rest, err := readBlockHeader(src, kind)
			if err == nil && (size < 0 || size > int64(len(rest))) {
				err = shortBuffer(kind, size, len(rest))
			}
			if err == nil {
				err = checkBlock(kind, count, len(rest), min, sl)
			}
			if err != nil {
				return nil, err
			}
			src = rest
			if count == 0 {
				return src, nil
			}
			if size > 0 && !walk {
				src = src[size:]
				continue
			}
			for range int(count) {
				if src, err = inner(src, sl); err != nil {
					return nil, err
				}
			}
		}
	}
}

func skipArray(w *schemaNode, rs *recordSkippers) skipfn {
	return skipBlocks("array", w.items.minBytes, rs.walk, buildSkip(w.items, rs))
}

func skipMap(w *schemaNode, rs *recordSkippers) skipfn {
	value := buildSkip(w.values, rs)
	return skipBlocks("map", 1+w.values.minBytes, rs.walk, func(src []byte, sl *slab) ([]byte, error) {
		src, err := skipBytes(src, sl) // the entry key
		if err != nil {
			return nil, err
		}
		return value(src, sl)
	})
}

func skipUnion(w *schemaNode, rs *recordSkippers) skipfn {
	branchSkips := make([]skipfn, len(w.branches))
	for i, br := range w.branches {
		branchSkips[i] = buildSkip(br, rs)
	}
	return func(src []byte, sl *slab) ([]byte, error) {
		idx, src, err := readVarint(src)
		if err != nil {
			return nil, err
		}
		if idx < 0 || int(idx) >= len(branchSkips) {
			return nil, fmt.Errorf("union index %d out of range [0, %d)", idx, len(branchSkips))
		}
		return branchSkips[idx](src, sl)
	}
}

var primitiveSkips = map[string]skipfn{
	"null":    skipNull,
	"boolean": skipBoolean,
	"int":     skipInt,
	"long":    skipLong,
	"float":   skipFloat,
	"double":  skipDouble,
	"bytes":   skipBytes,
	// On the wire, a string is a bytes.
	"string": skipBytes,
}

// buildSkip returns the skipper of w. A record compiles its fields at decode.
func buildSkip(w *schemaNode, rs *recordSkippers) skipfn {
	if f, ok := primitiveSkips[w.kind]; ok {
		return f
	}
	switch w.kind {
	case "record":
		return skipRecord(w, rs)
	case "enum":
		return skipInt // an enum is its symbol index, encoded as an int
	case "array":
		return skipArray(w, rs)
	case "map":
		return skipMap(w, rs)
	case "union":
		return skipUnion(w, rs)
	case "fixed":
		return skipFixed(w.size)
	default:
		return func(src []byte, _ *slab) ([]byte, error) {
			return nil, fmt.Errorf("cannot skip unknown type %q", w.kind)
		}
	}
}
