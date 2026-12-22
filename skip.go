package avro

import (
	"fmt"
	"sync"
)

// skipfn advances past an encoded Avro value without storing it. We thread the
// slab through to share the recursion-depth bound (sl.depth) and the count of
// zero-byte items (sl.zeroByteItems) with deserfn.
type skipfn func(src []byte, sl *slab) ([]byte, error)

func skipNull(src []byte, _ *slab) ([]byte, error) {
	return src, nil
}

// needLen reports a ShortBufferError when src is too short to read n bytes.
// It is the only constructor of the fixed-size short-buffer error, so every
// fixed-length read and skip agrees on the shape.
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

// recordSkippers has the skipper of each record that one parse or one
// resolution compiles, so a record that refers to itself reuses its one skipper
// rather than compiling and keeping a new skipper for each distinct path
// through the data we skip.
type recordSkippers struct {
	// mu guards skips. A record compiles its fields at decode time, inside
	// its sync.Once, so two records can compile at the same time.
	mu    sync.Mutex
	skips map[*schemaNode]skipfn
	// walk is set where the schema has an array of zero-byte items. Decode
	// counts those items, so with walk set, the skip reads every block item by
	// item and never jumps a block by its byte size.
	walk bool
}

// skipRecord returns the skipper of the record w that rs keeps, and makes one
// where rs has none.
func skipRecord(w *schemaNode, rs *recordSkippers) skipfn {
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

func (s *skipRecordFields) skip(src []byte, sl *slab) ([]byte, error) {
	if sl.depth >= maxDepth {
		return nil, errTooDeep
	}
	sl.depth++
	defer func() { sl.depth-- }()
	s.once.Do(func() {
		s.fields = make([]skipfn, len(s.node.fields))
		for i := range s.node.fields {
			s.fields[i] = buildSkip(s.node.fields[i].node, s.skippers)
		}
	})
	var err error
	for _, f := range s.fields {
		if src, err = f(src, sl); err != nil {
			return nil, err
		}
	}
	return src, nil
}

// skipBlocks iterates Avro block-framed data, calling inner once per item or
// entry. Shared by skipArray and skipMap.
//
// blockType labels readBlockHeader errors ("array" or "map"). The value-path
// block walkers pass the same labels, so both paths report identical text for
// identical corruption; readBlockHeader's formats append their own "block".
// blockGuard checks the count of each block, a block with a byte size
// (negative-count framing) included, so that the skip refuses every count that
// the value path refuses. We skip a block with a byte size whole, unless walk
// is set, and run inner for each item or entry of any other block.
func skipBlocks(src []byte, sl *slab, blockType string,
	blockGuard func(count int64, srcLen int, sl *slab) error,
	walk bool,
	inner func(src []byte, sl *slab) ([]byte, error),
) ([]byte, error) {
	if sl.depth >= maxDepth {
		return nil, errTooDeep
	}
	sl.depth++
	defer func() { sl.depth-- }()
	for {
		count, byteSize, rest, end, err := readBlockHeader(src, blockType, true)
		if err != nil {
			return nil, err
		}
		src = rest
		if end {
			return src, nil
		}
		if err := blockGuard(count, len(src), sl); err != nil {
			return nil, err
		}
		if byteSize > 0 && !walk {
			// Negative-count framing: skip the whole block by byte-size.
			src = src[byteSize:]
			continue
		}
		for range int(count) {
			if src, err = inner(src, sl); err != nil {
				return nil, err
			}
		}
	}
}

func skipArray(w *schemaNode, rs *recordSkippers) skipfn {
	itemSkip := buildSkip(w.items, rs)
	minItemBytes := w.items.minBytes
	return func(src []byte, sl *slab) ([]byte, error) {
		return skipBlocks(src, sl, "array",
			func(count int64, srcLen int, sl *slab) error {
				return checkArrayBlockBounds(count, srcLen, minItemBytes, sl)
			},
			rs.walk, itemSkip)
	}
}

func skipMap(w *schemaNode, rs *recordSkippers) skipfn {
	valueSkip := buildSkip(w.values, rs)
	// minEntryBytes = 1 (key length varint, >=1 byte for an empty key) plus
	// the value's minimum wire bytes, identical to deserMap.minEntryBytes.
	minEntryBytes := 1 + w.values.minBytes
	return func(src []byte, sl *slab) ([]byte, error) {
		return skipBlocks(src, sl, "map",
			// Bound the block count against the remaining buffer, as deserMap
			// and skipArray do. Without it the `for range int(count)` loop
			// truncates a count above 2^31 on a 32-bit build and mis-frames
			// what follows. minEntryBytes is at least 1, so a legitimate
			// block is never rejected.
			func(count int64, srcLen int, _ *slab) error {
				return checkMapBlockBounds(count, srcLen, minEntryBytes)
			},
			rs.walk,
			func(src []byte, sl *slab) ([]byte, error) {
				src, err := skipBytes(src, sl) // the entry key
				if err != nil {
					return nil, err
				}
				return valueSkip(src, sl)
			})
	}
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
	// A string is a length-prefixed byte run on the wire, so skipping one
	// *is* skipping bytes; the shared reader already labels its
	// short-buffer error "bytes" for both.
	"string": skipBytes,
}

// buildSkip compiles a skipper for writer node w. rs has the record skippers
// of the operation that reached here, and every arm passes it down, including
// the record arm, whose compile is deferred to decode time.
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
