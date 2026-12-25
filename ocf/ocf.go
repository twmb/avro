// Package ocf implements Avro [Object Container Files] (OCF).
//
// An OCF is self-describing: the schema lives in the file header. Data is
// stored in compressed blocks separated by sync markers, which makes files
// splittable for parallel processing. OCF is the standard way to store Avro
// on disk. To send individual values over the wire, see
// [avro.AppendSingleObject] instead.
//
// See the [Avro specification] for the full format definition.
//
// # Writing
//
//	schema := avro.MustParse(`{
//	    "type": "record",
//	    "name": "User",
//	    "fields": [
//	        {"name": "name", "type": "string"},
//	        {"name": "age", "type": "int"}
//	    ]
//	}`)
//
//	f, err := os.Create("users.avro")
//	if err != nil { ... }
//	w, err := ocf.NewWriter(f, schema, ocf.WithCodec(ocf.SnappyCodec()))
//	if err != nil { ... }
//	for _, u := range users {
//	    if err := w.Encode(&u); err != nil { ... }
//	}
//	if err := w.Close(); err != nil { ... }
//
// # Reading
//
//	f, err := os.Open("users.avro")
//	if err != nil { ... }
//	r, err := ocf.NewReader(f)
//	if err != nil { ... }
//	for {
//	    var u User
//	    if err := r.Decode(&u); err != nil {
//	        if err == io.EOF { break }
//	        ...
//	    }
//	    fmt.Println(u)
//	}
//
// # Appending
//
// Use [NewAppendWriter] to add records to an existing file without
// rewriting it.
//
// # Codecs
//
// Null, deflate, snappy, and zstandard are built in. You can supply your own
// via [WithCodec].
//
// # Block size limits
//
// We cap both the compressed block we read off the wire ([WithMaxBlockBytes])
// and what that block decompresses to ([WithMaxDecompressedBlockBytes]), each
// 64 MiB by default, to bound memory and decode time on untrusted input. We
// also refuse a block that claims more records than fit in its bytes. A record
// that encodes to no bytes ("null", an empty record) takes none of a block, so
// we refuse a block of more than 1,048,576 such records. The Writer applies
// neither byte cap, matching Java's DataFileWriter and fastavro, so it writes a
// block as large as the datums you give it. It flushes records that encode to
// no bytes every 4,096, so a Reader never refuses a Writer's block for its
// count.
//
// A single Avro datum cannot be split across blocks, so a value larger than
// the reader's default cap (say an 80 MiB blob) is written as one block that
// a default reader refuses. The error names the option to raise:
//
//	r, err := ocf.NewReader(f, ocf.WithMaxDecompressedBlockBytes(128<<20))
//
// Match the cap to the largest block your writer produces. For single large
// values, the largest block is the datum size, not [WithBlockBytes].
//
// [Object Container Files]: https://avro.apache.org/docs/current/specification/#object-container-files
// [Avro specification]: https://avro.apache.org/docs/current/specification/#object-container-files
package ocf

import (
	"bufio"
	"bytes"
	"compress/flate"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/twmb/avro"
	"github.com/twmb/avro/internal/blockcount"
	"github.com/twmb/avro/internal/headertext"
	"github.com/twmb/avro/internal/optmark"
)

// Codec compresses and decompresses OCF data blocks.
type Codec interface {
	// Name returns the codec identifier for the "avro.codec" metadata key
	// (e.g. "null", "deflate", "snappy", "zstandard").
	Name() string

	// Compress encodes a raw data block for storage. You must not retain
	// src after Compress returns: a Writer reuses src for the next block.
	Compress(src []byte) ([]byte, error)

	// Decompress decodes a stored data block back to raw bytes.
	Decompress(src []byte) ([]byte, error)

	// Close releases the codec's resources. A codec with no resources can
	// return nil.
	Close() error
}

// BoundedDecompressor is an optional interface a [Codec] can implement. If
// yours does, we call DecompressBounded with our per-block cap (from
// [WithMaxDecompressedBlockBytes]) rather than [Codec.Decompress], so you can
// refuse an oversized block *before* allocating it. Refusing before allocating
// is the only real defense against a decompression bomb, since checking the
// size afterward means the allocation already happened. A Codec without this
// method decompresses unbounded, so for untrusted data supply a Codec that
// bounds itself. All built-in codecs implement BoundedDecompressor.
//
// Note that a wrapper embedding [Codec] does not inherit this method, because
// embedding an interface promotes only that interface's methods. Your wrapper
// must forward DecompressBounded itself, or it silently disables bounding for
// the codec it wraps. [NopCloser] forwards it.
//
// max <= 0 means no limit. max is constant across all calls for a given
// [Reader], so a codec that caches a configured decoder (say a zstd decoder
// built with a memory limit) may honor only the first call's max.
type BoundedDecompressor interface {
	DecompressBounded(src []byte, max int64) ([]byte, error)
}

// NopCloser returns a Codec that wraps c with a no-op Close, so that closing
// a [Writer] or [Reader] (or a constructor failing and releasing the codec it
// was handed) does not close a codec you share with another writer or reader.
// You close the underlying codec yourself once you are done with it.
//
// If c implements [BoundedDecompressor], so does the result: we forward the
// reader's decompression bound to c.
func NopCloser(c Codec) Codec { return nopCloser{c} }

type nopCloser struct{ Codec }

func (nopCloser) Close() error { return nil }

// DecompressBounded forwards the reader's per-block cap to the wrapped codec
// when it implements [BoundedDecompressor], and otherwise falls back to the
// unbounded [Codec.Decompress]: an unbounded codec honestly stays unbounded.
// We always define this method so that wrapping a bounding codec (every
// built-in) preserves the bound. Embedding the [Codec] interface alone would
// not, since it promotes only the interface's own methods.
func (n nopCloser) DecompressBounded(src []byte, max int64) ([]byte, error) {
	if b, ok := n.Codec.(BoundedDecompressor); ok {
		return b.DecompressBounded(src, max)
	}
	return n.Codec.Decompress(src)
}

// WriterOpt is an option for [NewWriter].
type WriterOpt interface{ writerOpt() }

// ReaderOpt is an option for [NewReader].
type ReaderOpt interface{ readerOpt() }

// Opt is an option that applies to both [NewWriter] and [NewReader].
type Opt interface {
	WriterOpt
	ReaderOpt
}

type optCodec struct{ c Codec }

func (optCodec) writerOpt() {}
func (optCodec) readerOpt() {}

type (
	optBlockCount       struct{ n int }
	optBlockBytes       struct{ n int }
	optMetadata         struct{ m map[string][]byte }
	optSyncMarker       struct{ sync [16]byte }
	optSchema           struct{ s string }
	optReaderSchema     struct{ s *avro.Schema }
	optReaderSchemaFunc struct {
		fn func(*Reader) (*avro.Schema, error)
	}
	optMaxBlockBytes        struct{ n int64 }
	optMaxDecompressedBytes struct{ n int64 }
)

func (optBlockCount) writerOpt()           {}
func (optBlockBytes) writerOpt()           {}
func (optMetadata) writerOpt()             {}
func (optSyncMarker) writerOpt()           {}
func (optSchema) writerOpt()               {}
func (optReaderSchema) readerOpt()         {}
func (optReaderSchemaFunc) readerOpt()     {}
func (optMaxBlockBytes) readerOpt()        {}
func (optMaxDecompressedBytes) readerOpt() {}

type optSchemaOpts []avro.SchemaOpt

func (optSchemaOpts) readerOpt() {}
func (optSchemaOpts) writerOpt() {}

type optParseSchema struct {
	fn func(string, ...avro.SchemaOpt) (*avro.Schema, error)
}

func (optParseSchema) readerOpt() {}

type optDecodeOpts []avro.Opt

func (optDecodeOpts) readerOpt() {}

// WithCodec sets the compression codec, overriding the default of null (no
// compression). It is both a [WriterOpt] and a [ReaderOpt]. You do not need to
// register the four built-in codecs (null, deflate, snappy, zstandard) to read
// them. A custom codec whose name matches a built-in codec overrides the
// built-in codec.
//
// We take ownership of the codec you pass and close it exactly once: in
// [Writer.Close] or [Reader.Close] when the constructor succeeds, or in the
// constructor itself when it fails or does not use the codec. Note that the
// last case is easy to hit: [NewReader] and [NewAppendWriter] only use a
// codec whose Name matches the header's avro.codec, NewWriter only uses the
// last WithCodec you pass, and we close every codec we do not use.
//
// If you share one codec across several writers, readers, or files, give it
// a Close that returns nil, or wrap it in [NopCloser].
//
// We ignore a nil codec, whether a nil Codec or a nil pointer in a non-nil
// Codec, on every constructor: we never name, adopt, or close it, and the
// constructor behaves as though you had not passed it. If a nil codec is the
// only codec supplied for a name the file uses, the constructor reports an
// unknown codec.
//
// For reader-side decompression bounding, see [WithMaxDecompressedBlockBytes].
// The bound applies to any codec you supply that implements
// [BoundedDecompressor], including a codec wrapped by [NopCloser]. Every
// built-in codec implements BoundedDecompressor.
func WithCodec(c Codec) Opt { return optCodec{c} }

// WithBlockCount caps the number of items per block, overriding the default of
// 0 (unlimited). We flush a block when either the count cap or the
// [WithBlockBytes] cap is reached.
func WithBlockCount(n int) WriterOpt { return optBlockCount{n} }

// WithBlockBytes caps a block's uncompressed bytes, overriding the default of
// 64 KiB. We flush a block when either the byte cap or the [WithBlockCount]
// cap is reached.
func WithBlockBytes(n int) WriterOpt { return optBlockBytes{n} }

// WithMetadata adds custom metadata to the file header. The spec reserves
// keys starting with "avro.". Repeated calls are cumulative, and a later
// call's value for a key replaces an earlier one.
func WithMetadata(m map[string][]byte) WriterOpt { return optMetadata{m} }

// WithSyncMarker sets the 16-byte sync marker between blocks, overriding the
// random one we generate. You mostly need a fixed marker for deterministic
// test output.
func WithSyncMarker(sync [16]byte) WriterOpt { return optSyncMarker{sync} }

// WithSchema sets the schema JSON we write to the file header, overriding the
// default of [avro.Schema.String]: the original JSON you passed to
// [avro.Parse], with logicalType, precision, scale, doc, aliases, and default
// all preserved, matching Java's DataFileWriter and fastavro. Use WithSchema
// if you want different header text, say the Parsing Canonical Form from
// [avro.Schema.Canonical]. [NewWriter] returns an error unless the text parses
// to a schema with the same canonical form as the schema it writes with, and
// unless each logical type the text declares, with its precision and scale,
// is the schema's at the same place. The text can leave a logical type out.
func WithSchema(schema string) WriterOpt { return optSchema{schema} }

// WithReaderSchema gives us a reader schema to resolve the file's writer
// schema against via [avro.Resolve]. [Reader.Decode] then uses the resolved
// schema. Fields you add in the reader schema must have defaults, and we skip
// writer fields your reader schema omits.
//
// Use [WithReaderSchemaFunc] if you must pick the reader schema from the
// file's header. You can use at most one of the two.
func WithReaderSchema(s *avro.Schema) ReaderOpt { return optReaderSchema{s} }

// WithReaderSchemaFunc is the dynamic counterpart to [WithReaderSchema]. We
// call fn from [NewReader] once the OCF header is parsed, so it can inspect
// the file's writer schema and metadata through rd.Schema() and rd.Metadata()
// before choosing what to resolve against.
//
// A non-nil schema is resolved against the writer schema via [avro.Resolve],
// and [Reader.Decode] then uses the result. (nil, nil) means no resolution:
// records decode against the writer schema directly, as if you passed
// no reader-schema option at all. A non-nil error is returned from
// [NewReader].
//
// Your fn must not call rd.Decode or rd.Close; rd is valid only for
// read-only header inspection during the call. You can use at most one of
// [WithReaderSchema] and WithReaderSchemaFunc.
func WithReaderSchemaFunc(fn func(rd *Reader) (*avro.Schema, error)) ReaderOpt {
	return optReaderSchemaFunc{fn}
}

// WithMaxBlockBytes sets the maximum compressed block size in bytes we accept
// when reading, overriding the default of 64 MiB. It guards against malicious
// or corrupt files that declare very large blocks.
func WithMaxBlockBytes(n int64) ReaderOpt { return optMaxBlockBytes{n} }

// defaultMaxDecompressedBytes bounds the decompressed size of a single block,
// the twin of the compressed limit. A built-in codec allocates the inflated
// size from a length declared inside the compressed payload, so without this
// an ~89-byte snappy frame can demand ~200 MiB. 64 MiB is 1024x any
// default-writer block and keeps a hostile block's decode time to seconds.
const defaultMaxDecompressedBytes = 64 << 20

// defaultMaxBlockBytes is the reader's default ceiling on a block's *declared
// compressed* size, i.e. the [WithMaxBlockBytes] default. We name it rather
// than write it inline because a bound with no name is invisible to any guard
// keyed on names. Such a guard classifies each cap by its constant, and this
// half of the reader-only block pair could not be classified while it was a
// literal.
const defaultMaxBlockBytes = 1 << 26

// ocfEagerBlockAllocLimit is the largest declared size we allocate in one
// shot when your reader cannot say how many bytes remain. It is the default
// WithMaxBlockBytes, derived rather than restated. A larger block needs a
// raised cap, and we read it incrementally from such a reader, so a
// declared-but-absent size cannot force an allocation up to the raised cap.
const ocfEagerBlockAllocLimit = defaultMaxBlockBytes

// WithMaxDecompressedBlockBytes sets the maximum decompressed size in bytes of
// a single block we accept when reading, overriding the default of 64 MiB.
// [WithMaxBlockBytes] bounds the compressed size of a block we read off the
// wire; WithMaxDecompressedBlockBytes bounds what the block decompresses to,
// guarding against "zip bomb" inputs where a tiny compressed block expands to a
// huge output. We refuse a block that claims more records than fit in its
// decompressed length, so the limit also bounds the per-block decode loop. A
// block of records that encode to no bytes can claim at most 1,048,576. Raise
// the limit if you write blocks (via [WithBlockBytes]) that decompress beyond
// the default.
//
// We pass the limit to the codec's [BoundedDecompressor.DecompressBounded],
// which refuses an over-cap block before allocating it. The exception is a
// zstd block, which can allocate up to 8 MiB under a smaller limit, or up to a
// memory limit pinned in the codec's options; see [ZstdCodec]. The limit
// applies to every codec that implements BoundedDecompressor: a codec we
// resolve by name from the file header, and a codec you supply via [WithCodec],
// including a codec wrapped by [NopCloser].
// All four built-in codecs implement it. A codec that does not implement
// BoundedDecompressor decompresses unbounded, and there is no
// post-decompression check, since the allocation would already have happened.
// Supply a self-bounding codec for untrusted data.
func WithMaxDecompressedBlockBytes(n int64) ReaderOpt { return optMaxDecompressedBytes{n} }

// WithSchemaOpts passes [avro.SchemaOpt] values, such as [avro.CustomType] or
// [avro.WithLaxNames], to the parse of the header's embedded schema.
// [NewReader] uses it to register custom type conversions and to accept
// lax-named header schemas. [NewAppendWriter] needs it whenever the header
// schema requires an option to parse at all. [NewWriter] ignores
// WithSchemaOpts: you already parsed the schema you pass to NewWriter.
//
// With [WithReaderSchema] or [WithReaderSchemaFunc] we decode with your reader
// schema's custom types. Parse that schema with them as well.
func WithSchemaOpts(opts ...avro.SchemaOpt) Opt { return optSchemaOpts(opts) }

// WithParseSchema sets the function we parse the header's schema with,
// overriding the default of [avro.Parse]. We pass fn the schema text and the
// [WithSchemaOpts] options, and fn must return a schema that avro.Parse made
// from that text, such as a schema from a cache that has the text as its key.
// We return an error for any other schema, including one that
// [avro.SchemaCache.Parse] or [avro.Resolve] made. A nil fn restores the
// default.
//
// We cannot see which options a schema was parsed with, so use one cache for
// each set of options: a cached schema keeps its [avro.CustomType] conversions.
// We call fn once for each Reader, from the goroutine that calls NewReader, so
// a cache that goroutines share needs a lock.
func WithParseSchema(fn func(string, ...avro.SchemaOpt) (*avro.Schema, error)) ReaderOpt {
	return optParseSchema{fn}
}

// WithDecodeOpts passes [avro.Opt] values to the [avro.Schema.Decode] behind
// every [Reader.Decode], overriding the default of no options. Without it you
// cannot use [avro.TaggedUnions] or [avro.TagLogicalTypes], which change what
// a union decodes to in an *any target. Repeated calls are cumulative.
//
// We drop any option that would make decoded values point into the decode
// input, such as [avro.AliasInput]. A Reader decodes out of a block buffer it
// owns, and we do not promise that buffer outlives the next read.
func WithDecodeOpts(opts ...avro.Opt) ReaderOpt {
	kept := make(optDecodeOpts, 0, len(opts))
	for _, o := range opts {
		if _, aliases := o.(optmark.AliasesInput); !aliases {
			kept = append(kept, o)
		}
	}
	return kept
}

// DeflateCodec returns a [Codec] using raw DEFLATE compression at the given
// level (e.g. [flate.DefaultCompression]).
func DeflateCodec(level int) Codec { return deflateCodec{level: level} }

// SnappyCodec returns a [Codec] using Snappy compression with a trailing
// CRC-32 checksum per block, as required by the Avro spec.
func SnappyCodec() Codec { return snappyCodec{} }

// ZstdCodec returns a [Codec] using Zstandard compression. We pass eopts to
// [zstd.NewWriter] and dopts to [zstd.NewReader]; both may be nil for
// defaults. We prepend [zstd.WithEncoderConcurrency](1) and
// [zstd.WithDecoderConcurrency](1), so pass a different concurrency to
// override. You can share one ZstdCodec across readers and writers via
// [NopCloser].
//
// ZstdCodec implements [BoundedDecompressor]: we refuse a block that
// decompresses to more than the reader's [WithMaxDecompressedBlockBytes] cap.
// We build the decoder lazily on first read with [zstd.WithDecoderMaxMemory]
// set to the cap, or to 8 MiB if the cap is smaller, and then cache that
// decoder. The decoder refuses a frame whose window is larger than its memory
// limit. A streaming writer at zstd levels 1 through 19 declares a window of
// at most 8 MiB, so we read its frames under any cap. A block over the cap can
// make the decoder allocate up to its memory limit before we refuse the block.
//
// Note that a ZstdCodec shared across readers keeps the memory limit of the
// first reader that reads with it. Set zstd.WithDecoderMaxMemory in dopts to
// pin a bound regardless of reader: it replaces ours, and we still refuse a
// block that decompresses to more than each reader's cap.
func ZstdCodec(eopts []zstd.EOption, dopts []zstd.DOption) (Codec, error) {
	eopts = append([]zstd.EOption{zstd.WithEncoderConcurrency(1)}, eopts...)
	enc, err := zstd.NewWriter(nil, eopts...)
	if err != nil {
		return nil, fmt.Errorf("ocf: creating zstd encoder: %w", err)
	}
	// The decoder is built lazily by DecompressBounded so the reader's
	// per-block cap can be folded in as WithDecoderMaxMemory; store the
	// caller's decoder options until then.
	return &zstdCodec{enc: enc, dopts: dopts}, nil
}

// MustZstdCodec is like [ZstdCodec] but panics on error.
func MustZstdCodec(eopts []zstd.EOption, dopts []zstd.DOption) Codec {
	c, err := ZstdCodec(eopts, dopts)
	if err != nil {
		panic(err)
	}
	return c
}

var magic = [4]byte{'O', 'b', 'j', 0x01}

// randRead generates sync markers. It is a variable so tests can override it
// to simulate errors.
var randRead = rand.Read

// Writer encodes Avro values into an OCF. We buffer values into blocks and
// compress and flush them for you. You must Close to flush what remains.
type Writer struct {
	w          io.Writer
	schema     *avro.Schema
	schemaJSON string
	codec      Codec
	sync       [16]byte
	buf        []byte
	count      int
	maxCount   int
	maxBytes   int
	dataHint   int // the last block's data length, to size the next block by
	lastLen    int // the last encoded datum's length, to make room for the next by
	err        error
	userMeta   []kv
	hasSync    bool
	closed     bool
}

// errClosed is returned by Writer/Reader methods invoked after Close. A closed
// OCF object is permanently unusable; mutating it would corrupt the file or
// reuse a released codec.
var errClosed = errors.New("ocf: operation on a closed OCF")

// These are set while we run code of yours that can panic, and stay if it does.
var (
	errWriterPanicked = errors.New("ocf: writing: the io.Writer panicked")
	errReaderPanicked = errors.New("ocf: reading block: the io.Reader or the codec panicked")
)

const defaultBlockBytes = 64 << 10 // 64 KiB

func (w *Writer) shouldFlush() bool {
	// The third clause bounds a block of records that encode to no bytes:
	// they never grow the buffer, so without it the byte-driven flush never
	// triggers and the whole file ends up in one block. Flushing at equality
	// is exact, since each datum raises count by 1.
	return (w.maxCount > 0 && w.count >= w.maxCount) ||
		len(w.buf) >= w.maxBytes ||
		w.count >= len(w.buf)+maxOCFZeroByteSlack
}

// Schema returns the schema used by this Writer.
func (wr *Writer) Schema() *avro.Schema { return wr.schema }

// NewWriter creates a Writer that writes an OCF to w. We write the file
// header immediately.
func NewWriter(w io.Writer, s *avro.Schema, opts ...WriterOpt) (ret *Writer, err error) {
	wr := &Writer{
		w:      w,
		schema: s,
		codec:  nullCodec{},
	}
	// We register the defer before the option loop so it covers every codec that
	// the loop collects. WithCodec written more than once adopts the last and
	// drops the rest. adopted is -1 until then, so an exit before closes all.
	var supplied []Codec
	adopted := -1
	defer func() { closeCodecs(supplied, adopted, wr.codec, ret != nil) }()
	var metaAt map[string]int // the index of each key in wr.userMeta

	for _, o := range opts {
		switch o := o.(type) {
		case optCodec:
			supplied = append(supplied, o.c)
		case optBlockCount:
			wr.maxCount = o.n
		case optBlockBytes:
			wr.maxBytes = o.n
		case optMetadata:
			// Sorted, so the header is the same from run to run.
			for _, k := range slices.Sorted(maps.Keys(o.m)) {
				if i, ok := metaAt[k]; ok {
					wr.userMeta[i].val = o.m[k]
					continue
				}
				if metaAt == nil {
					metaAt = make(map[string]int)
				}
				metaAt[k] = len(wr.userMeta)
				wr.userMeta = append(wr.userMeta, kv{k, o.m[k]})
			}
		case optSyncMarker:
			wr.sync = o.sync
			wr.hasSync = true
		case optSchema:
			wr.schemaJSON = o.s
		}
	}
	// Last non-nil WithCodec wins. Adopting after the loop keeps the
	// superseded codecs in supplied with adopted pointing past them, so the
	// deferred sweep can tell dropped from taken. A nil offer is not a
	// codec and cannot win, as resolveCodec skips nils on the reader side;
	// adopting it would defer the crash to writeHeader.
	for i := len(supplied) - 1; i >= 0; i-- {
		if !isNilCodec(supplied[i]) {
			adopted = i
			wr.codec = supplied[i]
			break
		}
	}
	// Validating reserved metadata keys after the option loop rather than
	// inside it keeps the rejection independent of where WithMetadata sits
	// among the options: rejecting mid-loop returned before a later WithCodec
	// had been adopted and after an earlier one had, so one spelling released
	// the codec and the other never took it. Collect first, then check.
	for _, e := range wr.userMeta {
		if strings.HasPrefix(e.key, "avro.") {
			return nil, fmt.Errorf("ocf: metadata key %q is reserved (avro.* namespace)", truncForError(e.key))
		}
	}
	// A reader decodes with the header text, so the text must describe s. We
	// accept every name, since s already passed your name rules.
	if wr.schemaJSON != "" {
		hs, err := avro.Parse(wr.schemaJSON, avro.WithLaxNames(func(string) error { return nil }))
		if err != nil {
			return nil, fmt.Errorf("ocf: parsing WithSchema text: %w", err)
		}
		if !headertext.Describes(hs, s) {
			return nil, errors.New("ocf: WithSchema text describes a different schema than the one passed to NewWriter")
		}
	} else if headertext.Dangles(s) {
		return nil, errors.New("ocf: the schema's text names a type it does not define, so no reader could parse the header")
	}

	if wr.maxCount < 0 {
		wr.maxCount = 0
	}
	if wr.maxBytes <= 0 {
		wr.maxBytes = defaultBlockBytes
	}

	if !wr.hasSync {
		if _, err := randRead(wr.sync[:]); err != nil {
			return nil, fmt.Errorf("ocf: generating sync marker: %w", err)
		}
	}

	if err := wr.writeHeader(); err != nil {
		return nil, err
	}
	return wr, nil
}

func (w *Writer) writeHeader() error {
	// The spec's avro.schema entry is the schema as JSON, and Java and
	// fastavro both write the full schema, logical types and docs included.
	// Not Canonical(), whose STRIP rule would cost the header its logical
	// types. WithSchema overrides the text.
	schemaBytes := []byte(w.schema.String())
	if w.schemaJSON != "" {
		schemaBytes = []byte(w.schemaJSON)
	}
	meta := []kv{{"avro.schema", schemaBytes}}
	if name := w.codec.Name(); name != "null" {
		meta = append(meta, kv{"avro.codec", []byte(name)})
	}
	meta = append(meta, w.userMeta...)

	if len(schemaBytes) > ocfSchemaSafetyLimit {
		return fmt.Errorf("ocf: schema length %d exceeds the %d-byte limit", len(schemaBytes), ocfSchemaSafetyLimit)
	}

	var hdr []byte
	hdr = append(hdr, magic[:]...)
	hdr = encodeMap(hdr, meta)
	hdr = append(hdr, w.sync[:]...)
	if err := writeFull(w.w, hdr); err != nil {
		return fmt.Errorf("ocf: writing header: %w", err)
	}
	return nil
}

// Encode serializes v and appends it to the current block. We flush the block
// when it hits the count or byte limit, or when its datums outnumber its bytes
// by 4,096, so datums that encode to no bytes ("null", all-null records, size-0
// fixed) do not all go in one block. A [Reader] refuses a block of more than
// 1,048,576 of them.
//
// If v does not fit the schema, we discard that datum and the Writer remains
// usable: we had only appended it to the in-memory block, never the file, so
// datums we already accepted are intact and still flush.
//
// After an I/O or compression error, where we cannot know the sink's state,
// we poison the Writer: every subsequent call returns the same error.
func (w *Writer) Encode(v any) error {
	if w.closed {
		return errClosed
	}
	if w.err != nil {
		return w.err
	}
	// The previous datum's length is our guess at this datum's length.
	w.reserve(w.lastLen)
	// AppendEncode is append-only into w.buf: on error the first len(w.buf)
	// bytes are still exactly the previously accepted datums, and the failed
	// datum's partial bytes sit past them in the backing array (hidden by the
	// unchanged length, overwritten by the next append). Not assigning the
	// returned slice *is* the recovery.
	buf, err := w.schema.AppendEncode(w.buf, v)
	if err != nil {
		return err
	}
	w.lastLen = len(buf) - len(w.buf)
	w.buf = buf
	w.count++
	if w.shouldFlush() {
		return w.flush()
	}
	return nil
}

// reserve makes room in the block buffer for a datum of about n bytes. When
// the buffer is out of room, append would move the buffer to a new array a
// quarter larger, and a block that fills that way is copied about thirty
// times. We instead move the buffer to four times what the block is about to
// need, or to the size the block's datums predict for a whole block plus an
// eighth, whichever is smaller. A datum too large for that size is left to
// append. We keep the buffer from block to block and never pass the buffer to
// the io.Writer, so the moves are a cost of a Writer's first block.
func (w *Writer) reserve(n int) {
	need := len(w.buf) + n
	if need <= cap(w.buf) {
		return
	}
	block := w.maxBytes
	if avg := need / (w.count + 1); w.maxCount > 0 && avg < block/w.maxCount {
		block = avg * w.maxCount
	}
	block += min(block/8, math.MaxInt-block)
	if want := min(4*need, block); want >= need && want > cap(w.buf) {
		w.buf = append(make([]byte, 0, want), w.buf...)
	}
}

// Write appends pre-encoded Avro bytes as a single datum to the current
// block. You must ensure p is exactly one datum encoded with the writer's
// schema. We flush by the same rules as [Encode].
func (w *Writer) Write(p []byte) (int, error) {
	if w.closed {
		return 0, errClosed
	}
	if w.err != nil {
		return 0, w.err
	}
	w.reserve(len(p))
	w.buf = append(w.buf, p...)
	w.count++
	if w.shouldFlush() {
		if err := w.flush(); err != nil {
			return 0, err
		}
	}
	return len(p), nil
}

// Flush writes any buffered items as a block. The Writer remains usable.
func (w *Writer) Flush() error {
	if w.closed {
		return errClosed
	}
	if w.err != nil {
		return w.err
	}
	if w.count > 0 {
		return w.flush()
	}
	return nil
}

// Close flushes any remaining items and closes the codec. We close the codec
// even when the writer is poisoned, because zstd and similar codecs hold
// goroutines and buffers that must be released.
//
// Close is idempotent: later calls return nil without re-closing the codec.
// After Close, Encode, Write, Flush, and Reset all return an error rather
// than silently extending the file.
func (w *Writer) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	var flushErr error
	if w.err == nil && w.count > 0 {
		flushErr = w.flush()
	}
	closeErr := w.codec.Close()
	switch {
	case w.err != nil:
		return w.err
	case flushErr != nil:
		return flushErr
	default:
		return closeErr
	}
}

// blockHeaderMax is the most a block's two varints, its count and its data
// length, can take.
const blockHeaderMax = 2 * binary.MaxVarintLen64

// zstdEncoderOf returns c's encoder when c is our zstd codec, as it is or
// under [NopCloser], and nil for every other codec.
func zstdEncoderOf(c Codec) *zstd.Encoder {
	for {
		nc, ok := c.(nopCloser)
		if !ok {
			break
		}
		c = nc.Codec
	}
	if z, ok := c.(*zstdCodec); ok {
		return z.enc
	}
	return nil
}

func (w *Writer) flush() error {
	// We build the block in one fresh slice: room for the header, then the
	// data, then the sync marker. The header's length is not known until the
	// data's is, so we leave blockHeaderMax in front and write the header
	// right-aligned against the data. The slice is new for every block, so a
	// destination that keeps what it is handed still holds the right bytes.
	var block []byte
	if enc := zstdEncoderOf(w.codec); enc != nil {
		// zstd appends to the slice it is given, so it compresses straight
		// after the header's room. The capacity is the last block's data
		// length. A writer's first block has no block before it: under 1 MiB
		// the capacity is the uncompressed length, and from 1 MiB there is no
		// room for the data, as zstd sizes its own output. append grows the
		// slice when a block needs more.
		hint := w.dataHint
		if hint == 0 && len(w.buf) < 1<<20 {
			hint = len(w.buf)
		}
		block = enc.EncodeAll(w.buf, make([]byte, blockHeaderMax, blockHeaderMax+hint+len(w.sync)))
	} else {
		data, err := w.codec.Compress(w.buf)
		if err != nil {
			w.err = fmt.Errorf("ocf: compressing block: %w", err)
			return w.err
		}
		block = make([]byte, blockHeaderMax, blockHeaderMax+len(data)+len(w.sync))
		block = append(block, data...)
	}
	n := len(block) - blockHeaderMax
	var hdr [blockHeaderMax]byte
	h := binary.AppendVarint(hdr[:0], int64(w.count))
	h = binary.AppendVarint(h, int64(n))
	start := blockHeaderMax - len(h)
	copy(block[start:], h)
	block = append(block, w.sync[:]...)
	// The error stays if the io.Writer panics, as after any failed write.
	w.err = errWriterPanicked
	if err := writeFull(w.w, block[start:]); err != nil {
		w.err = fmt.Errorf("ocf: writing block: %w", err)
		return w.err
	}
	w.err = nil
	w.dataHint = n
	w.buf = w.buf[:0]
	w.count = 0
	return nil
}

// Reset flushes buffered items to the current destination, then starts a new
// OCF on dst with the original schema, codec, and options. If the Writer is in
// an error state we skip the flush and clear the error. Reset errors if you
// already closed the Writer, since its codec is no longer usable.
//
// If Reset fails after switching to dst, on either a sync-marker generation
// error or a header write error, we poison the Writer as a failed
// [Writer.Encode] or [Writer.Flush] does: every subsequent Encode, Flush, and
// Close returns the error until a later successful Reset clears it. (A failed
// flush of the old destination also poisons.) Otherwise, ignoring Reset's
// error and writing on would emit a headerless byte stream onto dst.
func (w *Writer) Reset(dst io.Writer) error {
	if w.closed {
		return errClosed
	}
	if w.err == nil && w.count > 0 {
		if err := w.flush(); err != nil {
			return err
		}
	}
	w.w = dst
	w.buf = w.buf[:0]
	w.count = 0
	w.err = errWriterPanicked
	// The two steps below run *after* the sink has been repointed to dst. A
	// failure here leaves the Writer half-reset (new sink, no header written),
	// so we poison it: otherwise a caller that ignores the returned error and
	// keeps writing emits a silent headerless stream onto dst. A later Reset
	// clears w.err and recovers, matching the flush arm above.
	if !w.hasSync {
		if _, err := randRead(w.sync[:]); err != nil {
			w.err = fmt.Errorf("ocf: generating sync marker: %w", err)
			return w.err
		}
	}
	w.err = w.writeHeader()
	return w.err
}

// NewAppendWriter opens an existing OCF for appending. We read the header to
// recover the schema, codec, and sync marker, then seek to the end.
//
// We return an error if the file does not end with its sync marker, such as
// after a write that stopped partway through a block. A reader could not read
// past that point to the blocks that you append.
//
// We honor [WithBlockCount] and [WithBlockBytes]. [WithCodec] supplies an
// implementation for a non-built-in codec, matched by name against the
// header. [WithSchemaOpts] applies to the header-schema parse, which you need
// whenever that schema requires an option to parse at all (say
// [avro.WithLaxNames] for a file written with a lax-named schema). We ignore
// [WithSchema], [WithSyncMarker], and [WithMetadata]: the header is already
// on disk and we never rewrite it, so the schema, sync marker, and metadata
// always come from the existing file. Java's DataFileWriter.appendTo and
// fastavro's append mode behave the same. We likewise ignore any other
// option.
func NewAppendWriter(rws io.ReadWriteSeeker, opts ...WriterOpt) (ret *Writer, err error) {
	var schemaOpts []avro.SchemaOpt
	var customCodecs []Codec
	adopted := -1
	// The header names one codec, so every other supplied codec is an offer
	// this constructor declines. Collected and deferred before the header read so
	// a failure there, which adopts nothing, still closes all of them.
	var codec Codec
	defer func() { closeCodecs(customCodecs, adopted, codec, ret != nil) }()
	for _, o := range opts {
		switch o := o.(type) {
		case optSchemaOpts:
			schemaOpts = append(schemaOpts, o...)
		case optCodec:
			customCodecs = append(customCodecs, o.c)
		}
	}
	src := &checkedReader{r: rws}
	br := bufio.NewReader(src)
	schema, meta, sync, err := readHeader(br, src, schemaOpts, nil)
	if err != nil {
		return nil, err
	}

	codecName := "null"
	if c, ok := meta["avro.codec"]; ok {
		codecName = string(c)
	}
	// The append-writer compresses new data and never decompresses untrusted
	// blocks, so the read-side decompression cap does not apply here.
	codec, adopted, err = resolveCodec(codecName, customCodecs)
	if err != nil {
		return nil, err
	}

	// A header ends with the marker too, so the file has at least one.
	var last [len(sync)]byte
	if _, err := rws.Seek(-int64(len(last)), io.SeekEnd); err != nil {
		return nil, fmt.Errorf("ocf: seeking to the last sync marker: %w", err)
	}
	if _, err := io.ReadFull(src, last[:]); err != nil {
		return nil, fmt.Errorf("ocf: reading the last sync marker: %w", err)
	}
	if last != sync {
		return nil, errors.New("ocf: cannot append: the file does not end with its sync marker, so its last block is incomplete or damaged")
	}
	if _, err := rws.Seek(0, io.SeekEnd); err != nil {
		return nil, fmt.Errorf("ocf: seeking to end of file: %w", err)
	}

	wr := &Writer{
		w:       rws,
		schema:  schema,
		codec:   codec,
		sync:    sync,
		hasSync: true,
	}
	// Reset writes a header of its own, with the metadata of this one.
	for _, k := range slices.Sorted(maps.Keys(meta)) {
		if !strings.HasPrefix(k, "avro.") {
			wr.userMeta = append(wr.userMeta, kv{k, meta[k]})
		}
	}

	for _, o := range opts {
		switch o := o.(type) {
		case optBlockCount:
			wr.maxCount = o.n
		case optBlockBytes:
			wr.maxBytes = o.n
		}
	}
	if wr.maxCount < 0 {
		wr.maxCount = 0
	}
	if wr.maxBytes <= 0 {
		wr.maxBytes = defaultBlockBytes
	}
	return wr, nil
}

// checkedReader converts an io.Reader contract violation, a count outside
// [0, len(p)] with a nil error, into a named error before bufio's buffer
// arithmetic panics on it. It also bounds a reader stuck returning (0, nil),
// which bufio hands through verbatim on large direct reads.
type checkedReader struct {
	r          io.Reader
	emptyReads int

	// read counts the bytes r has returned. fileSize is the size Stat
	// reported for the regular file r reads, and left subtracts `read` from
	// it, so that left calls Stat again only for a refresh. fileState is 0
	// before we call Stat, 1 when fileSize is set, and -1 when Stat fails or
	// returns nil or a file that is not regular.
	read      int64
	fileSize  int64
	fileState int8
}

// maxConsecutiveEmptyReads mirrors bufio's bound before it reports
// io.ErrNoProgress, applied here uniformly so every read path shares it.
const maxConsecutiveEmptyReads = 100

func (c *checkedReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n < 0 || n > len(p) {
		return 0, fmt.Errorf("ocf: reader returned invalid count %d for a %d-byte read", n, len(p))
	}
	if n == 0 && err == nil && len(p) > 0 {
		c.emptyReads++
		if c.emptyReads >= maxConsecutiveEmptyReads {
			return 0, io.ErrNoProgress
		}
	} else {
		c.emptyReads = 0
	}
	c.read += int64(n)
	return n, err
}

// left reports how many bytes r still has to return, when r can say without
// being read: one with a Len method, as bytes.Reader, bytes.Buffer, and
// strings.Reader have, or a regular file, which Stat describes. We never Seek
// r, so we count a file's size from its start: for a file the caller has
// already read part of, we report more bytes than it has left. refresh calls
// Stat again, since a file can grow.
func (c *checkedReader) left(refresh bool) (int64, bool) {
	switch src := c.r.(type) {
	case interface{ Len() int }:
		return int64(src.Len()), true
	case interface{ Stat() (fs.FileInfo, error) }:
		if c.fileState == 0 || refresh && c.fileState > 0 {
			c.fileState = -1
			if fi, err := src.Stat(); err == nil && fi != nil && fi.Mode().IsRegular() {
				c.fileSize, c.fileState = fi.Size(), 1
			}
		}
		if c.fileState > 0 {
			return c.fileSize - c.read, true
		}
	}
	return 0, false
}

// writeFull converts an io.Writer contract violation (a nil error with
// n != len(p)) into an error. Trusting the lying count would silently
// truncate the file, detectable only when a reader later hits the corruption.
// A short count maps to io.ErrShortWrite, io.Copy's and bufio.Writer's
// discipline; a count outside [0, len(p)] we name.
func writeFull(w io.Writer, p []byte) error {
	n, err := w.Write(p)
	if err != nil {
		return err
	}
	if n != len(p) {
		if n < 0 || n > len(p) {
			return fmt.Errorf("ocf: writer returned invalid count %d for a %d-byte write", n, len(p))
		}
		return io.ErrShortWrite
	}
	return nil
}

// Reader decodes Avro values from an OCF.
type Reader struct {
	r *bufio.Reader
	// src wraps the caller's reader, which allocDeclared asks how many
	// bytes it has left. We read only through r.
	src             *checkedReader
	schema          *avro.Schema
	codec           Codec
	sync            [16]byte
	meta            map[string][]byte
	block           []byte
	remain          int64
	maxBlockBytes   int64
	maxDecompressed int64
	closed          bool
	err             error // why the rest of r cannot be read: a block was cut or corrupt
	// header is the schema from the file header, which the blocks are written
	// with. readBlock asks it how many records fit in a block.
	header *avro.Schema
	// decodeOpts are the caller's [WithDecodeOpts], already stripped of
	// anything that would alias block.
	decodeOpts []avro.Opt
}

// allocDeclared reports whether to allocate a declared size of n bytes in one
// shot. A caller's reader src that can say how many bytes remain decides: one
// shot when the bytes are there, incremental when they are not, so a
// declared-but-absent size costs the bytes that are present. A reader that
// cannot say gets one shot within ocfEagerBlockAllocLimit, and an incremental
// read above it.
//
// The reader's answer only picks how we read. A reader that answers wrong
// makes that read allocate more or copy more, and never changes the bytes we
// return or whether the read fails.
func allocDeclared(n int64, src *checkedReader, br *bufio.Reader) bool {
	// br holds bytes it has read from src and not yet handed to us.
	buffered := int64(br.Buffered())
	left, known := src.left(false)
	if known && n > left+buffered {
		left, known = src.left(true)
	}
	if known {
		return n <= left+buffered
	}
	return n <= ocfEagerBlockAllocLimit
}

// noEOF returns err with io.ErrUnexpectedEOF in the place of io.EOF. io.EOF is
// Decode's end-of-stream sentinel, so it must be reachable only from the Peek
// at the top of readBlock: the stdlib readers return bare io.EOF for any other
// cut, and a %w wrap would make the idiomatic termination check read a
// truncated file as complete. Every error that your code gives us (a reader, a
// codec, a callback, a custom type) passes through here on its way out of
// NewReader and Decode.
func noEOF(err error) error {
	switch {
	case err == io.EOF:
		return io.ErrUnexpectedEOF
	case errors.Is(err, io.EOF):
		return &cutError{err}
	}
	return err
}

// cutError is an error that wraps io.EOF, and matches io.ErrUnexpectedEOF and
// not io.EOF. It keeps the text of the error, and everything else in it. We
// return a pointer, which errors.Is can compare whatever err is.
type cutError struct{ err error }

func (e *cutError) Error() string { return e.err.Error() }

func (e *cutError) Is(target error) bool {
	return target == io.ErrUnexpectedEOF || target != io.EOF && errors.Is(e.err, target)
}

func (e *cutError) As(target any) bool { return errors.As(e.err, target) }

// readHeader never returns a bare io.EOF: NewReader has no end-of-stream
// sentinel, since a stream that ends anywhere inside the header is truncated.
// We normalize every read error through noEOF, for uniformity with readBlock.
func readHeader(br *bufio.Reader, src *checkedReader, schemaOpts []avro.SchemaOpt, parseSchema func(string, ...avro.SchemaOpt) (*avro.Schema, error)) (schema *avro.Schema, meta map[string][]byte, sync [16]byte, err error) {
	var m [4]byte
	if _, err = io.ReadFull(br, m[:]); err != nil {
		return nil, nil, sync, fmt.Errorf("ocf: reading magic: %w", noEOF(err))
	}
	if m != magic {
		return nil, nil, sync, fmt.Errorf("ocf: invalid magic %x", m)
	}

	meta, err = decodeMap(br, src)
	if err != nil {
		// Single normalization chokepoint for every stream read inside
		// decodeMap (map counts, key/value lengths, key/value bytes).
		return nil, nil, sync, fmt.Errorf("ocf: reading metadata: %w", noEOF(err))
	}

	schemaBytes, ok := meta["avro.schema"]
	if !ok {
		return nil, nil, sync, errors.New("ocf: missing avro.schema in metadata")
	}
	text := string(schemaBytes)
	if parseSchema == nil {
		schema, err = avro.Parse(text, schemaOpts...)
	} else if schema, err = parseSchema(text, schemaOpts...); err == nil && (schema == nil || !headertext.Parsed(schema) || schema.String() != text) {
		err = errors.New("WithParseSchema must return a schema that avro.Parse made from the header's text")
	}
	if err != nil {
		return nil, nil, sync, fmt.Errorf("ocf: parsing schema: %w", noEOF(err))
	}

	if _, err = io.ReadFull(br, sync[:]); err != nil {
		return nil, nil, sync, fmt.Errorf("ocf: reading sync marker: %w", noEOF(err))
	}

	return schema, meta, sync, nil
}

// NewReader creates a Reader that decodes an OCF from r. We read the header
// immediately. Use [WithCodec] if the file uses a non-built-in codec.
func NewReader(r io.Reader, opts ...ReaderOpt) (ret *Reader, err error) {
	var customCodecs []Codec
	var readerSchema *avro.Schema
	var readerSchemaFn func(*Reader) (*avro.Schema, error)
	var maxBlockBytes int64
	var maxDecompressed int64
	var schemaOpts []avro.SchemaOpt
	var parseSchema func(string, ...avro.SchemaOpt) (*avro.Schema, error)
	var decodeOpts []avro.Opt
	adopted := -1
	// The header names one codec; every other supplied codec is an offer this
	// constructor declines. Registered before the option loop so it covers
	// whatever the loop collected however the constructor exits, including the
	// arms that return before a codec has been chosen at all (adopted is still
	// -1 there, so all of them are closed).
	var codec Codec
	defer func() { closeCodecs(customCodecs, adopted, codec, ret != nil) }()
	for _, o := range opts {
		switch o := o.(type) {
		case optCodec:
			customCodecs = append(customCodecs, o.c)
		case optReaderSchema:
			readerSchema = o.s
		case optReaderSchemaFunc:
			readerSchemaFn = o.fn
		case optMaxBlockBytes:
			maxBlockBytes = o.n
		case optMaxDecompressedBytes:
			maxDecompressed = o.n
		case optSchemaOpts:
			schemaOpts = append(schemaOpts, o...)
		case optParseSchema:
			parseSchema = o.fn
		case optDecodeOpts:
			decodeOpts = append(decodeOpts, o...)
		}
	}
	if readerSchema != nil && readerSchemaFn != nil {
		return nil, errors.New("ocf: WithReaderSchema and WithReaderSchemaFunc are mutually exclusive")
	}
	if maxBlockBytes <= 0 {
		maxBlockBytes = defaultMaxBlockBytes
	}
	if maxDecompressed <= 0 {
		maxDecompressed = defaultMaxDecompressedBytes
	}

	src := &checkedReader{r: r}
	br := bufio.NewReader(src)
	schema, meta, sync, err := readHeader(br, src, schemaOpts, parseSchema)
	if err != nil {
		return nil, err
	}

	codecName := "null"
	if c, ok := meta["avro.codec"]; ok {
		codecName = string(c)
	}
	codec, adopted, err = resolveCodec(codecName, customCodecs)
	if err != nil {
		return nil, err
	}

	rd := &Reader{
		r:               br,
		src:             src,
		schema:          schema,
		header:          schema,
		codec:           codec,
		sync:            sync,
		meta:            meta,
		maxBlockBytes:   maxBlockBytes,
		maxDecompressed: maxDecompressed,
		decodeOpts:      decodeOpts,
	}

	// After the header parse, so the callback can inspect the writer schema
	// and metadata through rd.
	if readerSchemaFn != nil {
		var chosen *avro.Schema
		chosen, err = readerSchemaFn(rd)
		if err != nil {
			return nil, fmt.Errorf("ocf: reader schema func: %w", noEOF(err))
		}
		readerSchema = chosen
	}

	if readerSchema != nil {
		var resolved *avro.Schema
		resolved, err = avro.Resolve(schema, readerSchema)
		if err != nil {
			return nil, fmt.Errorf("ocf: resolving reader schema: %w", err)
		}
		rd.schema = resolved
	}

	return rd, nil
}

// Decode reads the next datum into v, returning [io.EOF] at end of file. We
// return [io.EOF] only at a clean end of stream, where the file ends exactly
// at a block boundary. A stream truncated mid-block, with a promised block
// header, data, or sync marker cut short, returns an error matching
// [io.ErrUnexpectedEOF] instead, never one matching [io.EOF].
//
// Decoding into v follows the rules of [avro.Schema.Decode]. An error decoding
// a datum leaves the datum unconsumed: the next Decode decodes the same datum,
// so you can retry it with another v. A Reader cannot skip a datum, so a datum
// that fails for every v fails every later Decode, and so does a block that
// fails to decompress, claims more records than fit in it, or has bytes left
// after its last datum. To read past it, give a new Reader the file's header
// followed by the blocks after the failing one.
func (rd *Reader) Decode(v any) error {
	if rd.closed {
		return errClosed
	}
	if rd.remain == 0 {
		if rd.err != nil {
			return rd.err
		}
		if err := rd.readBlock(); err != nil {
			return err
		}
	}
	rest, err := rd.schema.Decode(rd.block, v, rd.decodeOpts...)
	if err != nil {
		// noEOF: a datum error matching io.EOF (e.g. a CustomType decode
		// callback returning it) must not come back as the clean-end sentinel.
		return fmt.Errorf("ocf: decoding datum: %w", noEOF(err))
	}
	rd.block = rest
	rd.remain--
	if rd.remain == 0 && len(rd.block) != 0 {
		rd.err = fmt.Errorf("ocf: %d trailing bytes in block", len(rd.block))
		return rd.err
	}
	return nil
}

// Schema returns the schema we decode with: the schema parsed from the file
// header, or the [avro.Resolve] of it against the reader schema from
// [WithReaderSchema] or [WithReaderSchemaFunc].
func (rd *Reader) Schema() *avro.Schema { return rd.schema }

// Metadata returns the raw metadata from the file header, both "avro.*" and
// your own keys. Do not modify the returned map.
func (rd *Reader) Metadata() map[string][]byte { return rd.meta }

// Close closes the codec, releasing the codec's resources. Close is
// idempotent: later calls return nil without re-closing. After Close, Decode
// returns an error.
func (rd *Reader) Close() error {
	if rd.closed {
		return nil
	}
	rd.closed = true
	return rd.codec.Close()
}

// readBlock advances to the next block containing at least one datum. We skip
// validated count-0 blocks. io.EOF means the stream ends at a block boundary.
func (rd *Reader) readBlock() error {
	for {
		// Nothing of the next block is read yet, so we do not keep this
		// error: a later Decode can read on, such as from a growing file. We
		// compare with ==, because a reader that fails can wrap io.EOF.
		if _, err := rd.r.Peek(1); err == io.EOF {
			return err
		} else if err != nil {
			return fmt.Errorf("ocf: reading block count: %w", noEOF(err))
		}
		// The error stays if the io.Reader or the codec panics, so that no later
		// Decode reads on from the middle of the block or skips the block.
		rd.err = errReaderPanicked
		count, compressed, err := rd.readFrame()
		if err != nil {
			rd.err = err
			return err
		}
		// A count=0 block still requires reading size, data and sync, per
		// spec; bailing on count alone would accept a tail-truncated file as
		// a clean end. We then skip the block, as fastavro does; Java never
		// writes one. The skipped payload is consumed off the wire, bounded
		// like any block, but never handed to the codec.
		if count == 0 {
			rd.err = nil
			continue
		}
		// The codec's bounded path refuses an over-cap block, before
		// allocating it except in zstd; every built-in implements
		// BoundedDecompressor, and a custom codec that does not is unbounded.
		var block []byte
		if b, ok := rd.codec.(BoundedDecompressor); ok {
			block, err = b.DecompressBounded(compressed, rd.maxDecompressed)
		} else {
			block, err = rd.codec.Decompress(compressed)
		}
		if err != nil {
			// noEOF: a codec error matching io.EOF must not come back as
			// Decode's clean-end sentinel (the user's failing Decompress would
			// read as a silently shorter file).
			rd.err = fmt.Errorf("ocf: decompressing block: %w", noEOF(err))
			return rd.err
		}
		// We refuse a count of more records than fit in the block before you
		// loop over it. Java and fastavro leave the count uncapped.
		if most := blockcount.Max(rd.header, len(block)); count > most {
			rd.err = fmt.Errorf("ocf: block claims %d records, more than the %d that fit in a %d-byte block", count, most, len(block))
			return rd.err
		}
		rd.err = nil
		rd.block = block
		rd.remain = count
		return nil
	}
}

// readFrame reads one block: its count, size, data, and sync marker. A stream
// that ends here is truncated, so no error matches io.EOF.
func (rd *Reader) readFrame() (count int64, compressed []byte, err error) {
	if count, err = binary.ReadVarint(rd.r); err != nil {
		return 0, nil, fmt.Errorf("ocf: reading block count: %w", noEOF(err))
	}
	size, err := binary.ReadVarint(rd.r)
	if err != nil {
		return 0, nil, fmt.Errorf("ocf: reading block size: %w", noEOF(err))
	}
	if count < 0 {
		return 0, nil, fmt.Errorf("ocf: invalid negative block count %d", count)
	}
	if size < 0 {
		return 0, nil, fmt.Errorf("ocf: invalid negative block size %d", size)
	}
	if size > rd.maxBlockBytes {
		return 0, nil, fmt.Errorf("ocf: block size %d exceeds safety limit of %d (raise WithMaxBlockBytes)", size, rd.maxBlockBytes)
	}
	// Guard against int truncation on 32-bit even when the user-configured
	// limit allows large values (e.g. larger than MaxInt32).
	if size > math.MaxInt {
		return 0, nil, fmt.Errorf("ocf: block size %d exceeds platform max int", size)
	}
	compressed, n, err := readDeclared(rd.r, rd.src, size)
	if err != nil {
		return 0, nil, fmt.Errorf("ocf: reading block data (%d of %d bytes): %w", n, size, noEOF(err))
	}
	var sync [16]byte
	if _, err := io.ReadFull(rd.r, sync[:]); err != nil {
		return 0, nil, fmt.Errorf("ocf: reading block sync marker: %w", noEOF(err))
	}
	if sync != rd.sync {
		return 0, nil, errors.New("ocf: sync marker mismatch")
	}
	return count, compressed, nil
}

// maxOCFZeroByteSlack is how far a block's record count may exceed its length
// in bytes before the Writer flushes the block.
const maxOCFZeroByteSlack = 4 << 10

// ---------- codecs ----------

// Memory bounds. WithMaxBlockBytes bounds the compressed size read off the
// wire and WithMaxDecompressedBlockBytes bounds what that block inflates to.
// Each built-in codec implements BoundedDecompressor and refuses an over-cap
// block before allocating it: snappy through a DecodedLen pre-check, deflate
// through an io.LimitReader, zstd through the sizes its frames declare, and
// null by rejecting an over-cap raw block. A zstd block that declares no size
// is decoded under a memory limit of at least zstdWindowFloor and checked
// after. Java and fastavro leave the decompressed side unbounded.

type nullCodec struct{}

func (nullCodec) Name() string                        { return "null" }
func (nullCodec) Compress(src []byte) ([]byte, error) { return src, nil }

func (c nullCodec) Decompress(src []byte) ([]byte, error) { return c.DecompressBounded(src, 0) }

func (nullCodec) DecompressBounded(src []byte, max int64) ([]byte, error) {
	if max > 0 && int64(len(src)) > max {
		return nil, fmt.Errorf("ocf: decompressed block %d bytes exceeds limit of %d bytes (raise WithMaxDecompressedBlockBytes)", len(src), max)
	}
	return src, nil
}

func (nullCodec) Close() error { return nil }

type deflateCodec struct {
	level int
}

// deflateWriters pools a writer for each level from flate.HuffmanOnly to
// flate.BestCompression, and deflateReaders pools readers.
var (
	deflateWriters [flate.BestCompression - flate.HuffmanOnly + 1]sync.Pool
	deflateReaders sync.Pool
)

// deflateWriter is a pooled flate.Writer that writes into buf. Compress takes
// buf before it puts the writer back, so the pool never keeps the output.
type deflateWriter struct {
	w   *flate.Writer
	buf bytes.Buffer
}

func (d *deflateWriter) Write(p []byte) (int, error) { return d.buf.Write(p) }

// deflateReader is a pooled flate reader that reads from br. DecompressBounded
// empties br before it puts the reader back, so the pool never keeps the input.
type deflateReader struct {
	br bytes.Reader
	r  io.Reader
}

func (deflateCodec) Name() string { return "deflate" }
func (deflateCodec) Close() error { return nil }

func (c deflateCodec) Compress(src []byte) ([]byte, error) {
	if c.level < flate.HuffmanOnly || c.level > flate.BestCompression {
		return nil, fmt.Errorf("ocf: invalid deflate level %d, want %d to %d", c.level, flate.HuffmanOnly, flate.BestCompression)
	}
	pool := &deflateWriters[c.level-flate.HuffmanOnly]
	d, _ := pool.Get().(*deflateWriter)
	if d == nil {
		d = new(deflateWriter)
		d.w, _ = flate.NewWriter(d, c.level)
	} else {
		d.w.Reset(d)
	}
	// bytes.Buffer.Write never errors, so neither will flate's Write/Close.
	d.w.Write(src)
	d.w.Close()
	out := d.buf.Bytes()
	d.buf = bytes.Buffer{}
	pool.Put(d)
	return out, nil
}

func (c deflateCodec) Decompress(src []byte) ([]byte, error) {
	return c.DecompressBounded(src, 0)
}

func (deflateCodec) DecompressBounded(src []byte, max int64) ([]byte, error) {
	d, _ := deflateReaders.Get().(*deflateReader)
	if d == nil {
		d = new(deflateReader)
		d.r = flate.NewReader(&d.br)
	}
	d.br.Reset(src)
	d.r.(flate.Resetter).Reset(&d.br, nil)
	defer func() {
		d.br.Reset(nil)
		deflateReaders.Put(d)
	}()
	if max <= 0 {
		// flate.NewReader streams without a header length, so io.ReadAll grows
		// unbounded: a deflate "zip bomb" decompresses to arbitrary size. A
		// Reader always has a limit, so only your own call reaches here.
		return io.ReadAll(d.r)
	}
	// Read at most max+1 bytes: if the stream yields more, it exceeds the limit
	// and we reject without materializing the whole bomb. We guard the +1
	// against int64 overflow, since max == MaxInt64 ("effectively unlimited")
	// would wrap to MinInt64, making io.LimitReader read zero bytes and
	// silently truncate a valid block to empty.
	limit := max
	if limit < math.MaxInt64 {
		limit++
	}
	out, err := io.ReadAll(io.LimitReader(d.r, limit))
	if err != nil {
		return nil, err
	}
	if int64(len(out)) > max {
		return nil, fmt.Errorf("ocf: decompressed block exceeds limit of %d bytes (raise WithMaxDecompressedBlockBytes)", max)
	}
	return out, nil
}

type snappyCodec struct{}

func (snappyCodec) Name() string { return "snappy" }
func (snappyCodec) Close() error { return nil }

func (snappyCodec) Compress(src []byte) ([]byte, error) {
	if snappy.MaxEncodedLen(len(src)) < 0 {
		return nil, fmt.Errorf("ocf: snappy cannot compress a block of %d bytes", len(src))
	}
	dst := snappy.Encode(nil, src)
	dst = binary.BigEndian.AppendUint32(dst, crc32.ChecksumIEEE(src))
	return dst, nil
}

func (c snappyCodec) Decompress(src []byte) ([]byte, error) {
	return c.DecompressBounded(src, 0)
}

func (snappyCodec) DecompressBounded(src []byte, max int64) ([]byte, error) {
	if len(src) < 4 {
		return nil, errors.New("ocf: snappy data too short for CRC checksum")
	}
	body := src[:len(src)-4]
	if max > 0 {
		// snappy.Decode allocates the declared length up front; reject an
		// over-limit declaration before that allocation happens.
		n, err := snappy.DecodedLen(body)
		if err != nil {
			return nil, err
		}
		if int64(n) > max {
			return nil, fmt.Errorf("ocf: decompressed block (%d bytes) exceeds limit of %d bytes (raise WithMaxDecompressedBlockBytes)", n, max)
		}
	}
	decoded, err := snappy.Decode(nil, body)
	if err != nil {
		return nil, err
	}
	if crc32.ChecksumIEEE(decoded) != binary.BigEndian.Uint32(src[len(src)-4:]) {
		return nil, errors.New("ocf: snappy CRC mismatch")
	}
	return decoded, nil
}

type zstdCodec struct {
	enc   *zstd.Encoder
	dopts []zstd.DOption

	decOnce sync.Once
	dec     *zstd.Decoder
	decErr  error
}

func (*zstdCodec) Name() string { return "zstandard" }

func (c *zstdCodec) Compress(src []byte) ([]byte, error) {
	return c.enc.EncodeAll(src, nil), nil
}

func (c *zstdCodec) Decompress(src []byte) ([]byte, error) {
	return c.DecompressBounded(src, 0)
}

// zstdWindowFloor is the least memory limit we give a zstd decoder. The
// decoder refuses a frame whose window is larger than its memory limit, and a
// streaming zstd writer declares its level's window whatever the block's size:
// 2 MiB at the reference library's default level, and up to 8 MiB through
// level 19. Java writes such frames. A smaller limit would refuse those blocks
// however small they are, so we check a block's size against max ourselves.
const zstdWindowFloor = 8 << 20

// DecompressBounded lazily builds the decoder on first use, with
// zstd.WithDecoderMaxMemory set to max, or to zstdWindowFloor if max is
// smaller, unless c.dopts sets it. We cache and reuse the decoder, so only the
// first call's max sets that limit. Every call refuses a block that decodes to
// more than max bytes.
func (c *zstdCodec) DecompressBounded(src []byte, max int64) ([]byte, error) {
	c.decOnce.Do(func() {
		// Our options come first, so an option in your dopts wins.
		dopts := []zstd.DOption{zstd.WithDecoderConcurrency(1)}
		if max > 0 {
			m := uint64(max)
			if m < zstdWindowFloor {
				m = zstdWindowFloor
			}
			dopts = append(dopts, zstd.WithDecoderMaxMemory(m))
		}
		c.dec, c.decErr = zstd.NewReader(nil, append(dopts, c.dopts...)...)
	})
	if c.decErr != nil {
		return nil, fmt.Errorf("ocf: creating zstd decoder: %w", c.decErr)
	}
	out, err := c.dec.DecodeAll(src, nil)
	switch {
	case err == nil && max > 0 && int64(len(out)) > max:
		return nil, fmt.Errorf("ocf: decompressed block %d bytes exceeds limit of %d bytes (raise WithMaxDecompressedBlockBytes): %w", len(out), max, zstd.ErrDecoderSizeExceeded)
	case errors.Is(err, zstd.ErrDecoderSizeExceeded) || errors.Is(err, zstd.ErrWindowSizeExceeded):
		raise := "WithMaxDecompressedBlockBytes"
		if len(c.dopts) > 0 {
			raise += ", or a memory limit in ZstdCodec's dopts"
		}
		return nil, fmt.Errorf("ocf: decompressed block exceeds the zstd decoder's memory limit (raise %s): %w", raise, err)
	}
	return out, err
}

func (c *zstdCodec) Close() error {
	c.enc.Close()
	if c.dec != nil {
		c.dec.Close()
	}
	return nil
}

// resolveCodec returns the codec named in the file header, along with the
// index into custom that supplied it, or -1 when the name resolved to a
// built-in. The decompression bound is not injected here; the reader passes
// it at decode time through BoundedDecompressor, so it governs name-resolved
// and WithCodec-supplied codecs alike. The index lets closeCodecs tell which
// supplied codecs went unused.
func resolveCodec(name string, custom []Codec) (Codec, int, error) {
	for i, c := range custom {
		// We skip a nil offer rather than ask its Name, since this scan runs
		// over offers about to be declined. Both choosers ask isNilCodec, so
		// a nil offer has one answer.
		if isNilCodec(c) {
			continue
		}
		if c.Name() == name {
			return c, i, nil
		}
	}
	switch name {
	case "null":
		return nullCodec{}, -1, nil
	case "deflate":
		return deflateCodec{level: flate.DefaultCompression}, -1, nil
	case "snappy":
		return snappyCodec{}, -1, nil
	case "zstandard":
		c, err := ZstdCodec(nil, nil)
		return c, -1, err
	}
	return nil, -1, fmt.Errorf("ocf: unknown codec %q", truncForError(name))
}

// closeCodecs runs last in each constructor. It closes every codec you
// supplied that the constructor did not adopt, since a dropped codec has no
// owner and the inline WithCodec(MustZstdCodec(nil, nil)) form leaves no
// handle. If the constructor returns nothing for you to close, after an error
// or a panic in your code, it closes used, the codec in use, as well. If a
// Close panics, the codecs after it stay open.
//
// adopted is the index of the taken offer, or -1. We skip the adopted codec by
// identity rather than index, or WithCodec(c), WithCodec(c) would close c and
// return a Writer using it, and we close each distinct codec once, since
// Codec.Close is not documented to be idempotent. Nils are never closed and
// stay out of the repeat bookkeeping. A comparable codec goes in a map; an
// uncomparable one is matched by type, which is conservative in the safe
// direction, since a skipped Close leaks where a wrong Close hands back a
// Writer built on a released codec.
func closeCodecs(supplied []Codec, adopted int, used Codec, returned bool) {
	var decided map[Codec]bool      // comparable codecs already accounted for
	var uncomparable []reflect.Type // the rest, tracked by type

	// seen records c if it is new, so each distinct codec is decided once.
	seen := func(c Codec) bool {
		t := reflect.TypeOf(c)
		if reflect.ValueOf(c).Comparable() {
			if decided[c] {
				return true
			}
			if decided == nil {
				decided = make(map[Codec]bool, len(supplied))
			}
			decided[c] = true
			return false
		}
		if slices.Contains(uncomparable, t) {
			return true
		}
		uncomparable = append(uncomparable, t)
		return false
	}

	// The adopted codec is accounted for first and never closed in the loop, so
	// a later offer of it reads as a repeat. The nil test is unreachable today,
	// since both choosers refuse to adopt a nil, but recording a nil would put
	// its type in the seen list and leak a later real codec of that type.
	if adopted >= 0 && !isNilCodec(supplied[adopted]) {
		seen(supplied[adopted])
	}
	for i, c := range supplied {
		if !isNilCodec(c) && i != adopted && !seen(c) {
			c.Close()
		}
	}
	if !returned && used != nil {
		used.Close()
	}
}

// isNilCodec reports whether c holds nothing to call a method on: a non-nil
// interface wrapping a nil pointer passes c != nil and panics at the first
// method call. The kinds listed are those reflect.Value.IsNil accepts. Every
// site that reaches into your offers asks this one function.
func isNilCodec(c Codec) bool {
	if c == nil {
		return true
	}
	if n, ok := c.(nopCloser); ok {
		return isNilCodec(n.Codec)
	}
	switch v := reflect.ValueOf(c); v.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Map,
		reflect.Slice, reflect.Func, reflect.Chan:
		return v.IsNil()
	}
	return false
}

// truncForError caps a wire-derived string at 80 chars for error messages,
// since a metadata value can be any length. It mirrors the root package's
// unexported helper.
func truncForError(s string) string {
	const max = 80
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}

// ---------- Avro map encoding helpers ----------

type kv struct {
	key string
	val []byte
}

func encodeMap(dst []byte, entries []kv) []byte {
	if len(entries) == 0 {
		return append(dst, 0) // zero-count block terminates empty map
	}
	dst = binary.AppendVarint(dst, int64(len(entries)))
	for _, e := range entries {
		dst = binary.AppendVarint(dst, int64(len(e.key)))
		dst = append(dst, e.key...)
		dst = binary.AppendVarint(dst, int64(len(e.val)))
		dst = append(dst, e.val...)
	}
	return append(dst, 0) // terminating zero-count block
}

// ocfSchemaSafetyLimit bounds the avro.schema metadata value. The writer
// enforces the same bound, so a file we write is a file we can read.
const ocfSchemaSafetyLimit = 1 << 26 // 64 MiB

// readDeclared reads the size bytes that a block or a header value declares,
// and returns how many it read. Where allocDeclared declines, we read
// incrementally, so a declared-but-absent size fails after consuming what is
// there rather than forcing an allocation.
func readDeclared(r *bufio.Reader, src *checkedReader, size int64) ([]byte, int64, error) {
	if allocDeclared(size, src, r) {
		b := make([]byte, int(size))
		n, err := io.ReadFull(r, b)
		return b, int64(n), err
	}
	var buf bytes.Buffer
	n, err := io.CopyN(&buf, r, size)
	return buf.Bytes(), n, err
}

func decodeMap(r *bufio.Reader, src *checkedReader) (map[string][]byte, error) {
	m := make(map[string][]byte)
	for {
		count, err := binary.ReadVarint(r)
		if err != nil {
			return nil, err
		}
		if count == 0 {
			return m, nil
		}
		if count < 0 {
			count = -count
			if count < 0 {
				return nil, errors.New("ocf: invalid metadata map block count")
			}
			// Skip block byte-size.
			if _, err := binary.ReadVarint(r); err != nil {
				return nil, err
			}
		}
		// Each entry takes at least two bytes, so the count is bounded by the
		// header, and readDeclared allocates only the bytes that arrive.
		for range count {
			keyLen, err := binary.ReadVarint(r)
			if err != nil {
				return nil, err
			}
			if keyLen < 0 {
				return nil, fmt.Errorf("map key length %d out of range", keyLen)
			}
			key, _, err := readDeclared(r, src, keyLen)
			if err != nil {
				return nil, err
			}
			valLen, err := binary.ReadVarint(r)
			if err != nil {
				return nil, err
			}
			if valLen < 0 || string(key) == "avro.schema" && valLen > ocfSchemaSafetyLimit {
				return nil, fmt.Errorf("map value length %d out of range", valLen)
			}
			val, _, err := readDeclared(r, src, valLen)
			if err != nil {
				return nil, err
			}
			m[string(key)] = val
		}
	}
}
