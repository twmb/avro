// Package ocf implements Avro [Object Container Files] (OCF).
//
// An OCF is self-describing: the schema lives in the file header. Data is
// stored in compressed blocks separated by sync markers, which makes files
// splittable for parallel processing. OCF is the standard way to store Avro
// on disk. To send individual values over the wire, see
// [avro.Schema.AppendSingleObject] instead.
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
// To bound memory and decode time on untrusted input, we cap the compressed
// block we read off the wire, at 64 MiB by default ([WithMaxBlockBytes]), and
// what that block decompresses to, at 256 MiB by default
// ([WithMaxDecompressedBlockBytes]). We also refuse a block that claims more
// records than fit in its bytes. A record that encodes to no bytes ("null", an
// empty record) takes none of a block, so we refuse a block of more than
// 1,048,576 such records. The Writer applies neither byte cap, matching Java's
// DataFileWriter and fastavro, so it writes a block as large as the datums you
// give it. It flushes records that encode to no bytes every 4,096, so a Reader
// never refuses a Writer's block for its count.
//
// A single Avro datum cannot be split across blocks, so a value larger than
// the reader's default cap (say an 80 MiB blob in a file with no compression)
// is written as one block that a default reader refuses. The error names the
// option to raise:
//
//	r, err := ocf.NewReader(f, ocf.WithMaxBlockBytes(128<<20))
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
	"cmp"
	"compress/flate"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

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

func (n nopCloser) DecompressBounded(src []byte, max int64) ([]byte, error) {
	return decompress(n.Codec, src, max)
}

// decompress decompresses src with c, under the limit of max bytes if c is a
// [BoundedDecompressor].
func decompress(c Codec, src []byte, max int64) ([]byte, error) {
	if b, ok := c.(BoundedDecompressor); ok {
		return b.DecompressBounded(src, max)
	}
	return c.Decompress(src)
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

// options is what the options of a Writer or a Reader set.
type options struct {
	codecs          []Codec // none nil, see isNilCodec
	maxCount        int
	maxBytes        int
	meta            map[string][]byte
	sync            [16]byte
	hasSync         bool
	schemaJSON      string
	readerSchema    *avro.Schema
	readerSchemaFn  func(*Reader) (*avro.Schema, error)
	maxBlockBytes   int64
	maxDecompressed int64
	schemaOpts      []avro.SchemaOpt
	parseSchema     func(string, ...avro.SchemaOpt) (*avro.Schema, error)
	decodeOpts      []avro.Opt
}

type opt func(*options)

func (opt) writerOpt() {}
func (opt) readerOpt() {}

// collect applies opts in order. We ignore a nil option. A size of 0 or less
// is the default.
func collect[O any](opts []O) *options {
	var c options
	for _, o := range opts {
		if o, ok := any(o).(opt); ok {
			o(&c)
		}
	}
	c.maxBytes = cmp.Or(max(c.maxBytes, 0), defaultBlockBytes)
	c.maxBlockBytes = cmp.Or(max(c.maxBlockBytes, 0), defaultMaxBlockBytes)
	c.maxDecompressed = cmp.Or(max(c.maxDecompressed, 0), defaultMaxDecompressedBytes)
	return &c
}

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
func WithCodec(c Codec) Opt {
	return opt(func(o *options) {
		if !isNilCodec(c) {
			o.codecs = append(o.codecs, c)
		}
	})
}

// WithBlockCount caps the number of items per block, overriding the default of
// 0 (unlimited). We flush a block when either the count cap or the
// [WithBlockBytes] cap is reached.
func WithBlockCount(n int) WriterOpt { return opt(func(o *options) { o.maxCount = n }) }

// WithBlockBytes caps a block's uncompressed bytes, overriding the default of
// 64 KiB. We flush a block when either the byte cap or the [WithBlockCount]
// cap is reached.
func WithBlockBytes(n int) WriterOpt { return opt(func(o *options) { o.maxBytes = n }) }

// WithMetadata adds custom metadata to the file header. The spec reserves
// keys starting with "avro.". Repeated calls are cumulative, and a later
// call's value for a key replaces an earlier one.
func WithMetadata(m map[string][]byte) WriterOpt {
	return opt(func(o *options) {
		if o.meta == nil {
			o.meta = make(map[string][]byte)
		}
		maps.Copy(o.meta, m)
	})
}

// WithSyncMarker sets the 16-byte sync marker between blocks, overriding the
// random one we generate. You mostly need a fixed marker for deterministic
// test output.
func WithSyncMarker(sync [16]byte) WriterOpt {
	return opt(func(o *options) { o.sync, o.hasSync = sync, true })
}

// WithSchema sets the schema JSON we write to the file header, overriding the
// default of [avro.Schema.String]: the original JSON you passed to
// [avro.Parse], with logicalType, precision, scale, doc, aliases, and default
// all preserved, matching Java's DataFileWriter and fastavro. Use WithSchema
// if you want different header text, say the Parsing Canonical Form from
// [avro.Schema.Canonical]. [NewWriter] returns an error unless the text parses
// to a schema with the same canonical form as the schema it writes with, and
// unless each logical type the text declares, with its precision and scale,
// is the schema's at the same place. The text can leave a logical type out.
func WithSchema(schema string) WriterOpt { return opt(func(o *options) { o.schemaJSON = schema }) }

// WithReaderSchema gives us a reader schema to resolve the file's writer
// schema against via [avro.Resolve]. [Reader.Decode] then uses the resolved
// schema. Fields you add in the reader schema must have defaults, and we skip
// writer fields your reader schema omits.
//
// Use [WithReaderSchemaFunc] if you must pick the reader schema from the
// file's header. You can use at most one of the two.
func WithReaderSchema(s *avro.Schema) ReaderOpt { return opt(func(o *options) { o.readerSchema = s }) }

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
	return opt(func(o *options) { o.readerSchemaFn = fn })
}

// WithMaxBlockBytes sets the maximum compressed block size in bytes we accept
// when reading, overriding the default of 64 MiB. It guards against malicious
// or corrupt files that declare very large blocks.
func WithMaxBlockBytes(n int64) ReaderOpt { return opt(func(o *options) { o.maxBlockBytes = n }) }

// defaultMaxDecompressedBytes bounds what one block decompresses to. A codec
// can allocate the length that the payload declares, and a snappy block of a few
// bytes can declare 4 GiB. It is more than defaultMaxBlockBytes, since a block
// is mostly larger once it is decompressed.
const defaultMaxDecompressedBytes = 256 << 20

// defaultMaxBlockBytes is the default of [WithMaxBlockBytes].
const defaultMaxBlockBytes = 1 << 26

// WithMaxDecompressedBlockBytes sets the maximum decompressed size in bytes of
// a single block we accept when reading, overriding the default of 256 MiB.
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
// including a codec wrapped by [NopCloser]. A codec that does not implement
// BoundedDecompressor decompresses unbounded, and there is no
// post-decompression check, since the allocation would already have happened.
// Supply a self-bounding codec for untrusted data.
func WithMaxDecompressedBlockBytes(n int64) ReaderOpt {
	return opt(func(o *options) { o.maxDecompressed = n })
}

// WithSchemaOpts passes [avro.SchemaOpt] values, such as [avro.CustomType] or
// [avro.WithLaxNames], to the parse of the header's embedded schema.
// [NewReader] uses it to register custom type conversions and to accept
// lax-named header schemas. [NewAppendWriter] needs it whenever the header
// schema requires an option to parse at all. [NewWriter] ignores
// WithSchemaOpts: you already parsed the schema you pass to NewWriter.
//
// With [WithReaderSchema] or [WithReaderSchemaFunc] we decode with your reader
// schema's custom types. Parse that schema with them as well.
func WithSchemaOpts(opts ...avro.SchemaOpt) Opt {
	return opt(func(o *options) { o.schemaOpts = append(o.schemaOpts, opts...) })
}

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
	return opt(func(o *options) { o.parseSchema = fn })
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
	keep := slices.DeleteFunc(slices.Clone(opts), func(o avro.Opt) bool {
		_, aliases := o.(optmark.AliasesInput)
		return aliases
	})
	return opt(func(o *options) { o.decodeOpts = append(o.decodeOpts, keep...) })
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
	// DecompressBounded builds the decoder, once it knows the reader's cap.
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

// randRead makes sync markers. Tests replace it.
var randRead = rand.Read

// Writer encodes Avro values into an OCF. We buffer values into blocks and
// compress and flush them for you. You must Close to flush what remains.
//
// Make one call at a time: code that a call runs, such as a CustomType, must not
// use the Writer.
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
	closed     bool
	err        error
	meta       map[string][]byte
	hasSync    bool
}

// errClosed is the err of a closed Writer or Reader, which every later read or
// write returns.
var errClosed = errors.New("ocf: operation on a closed OCF")

// These are set while we run code of yours that can panic, and stay if it does.
var (
	errWriterPanicked = errors.New("ocf: writing: the io.Writer or the codec panicked")
	errReaderPanicked = errors.New("ocf: reading block: the io.Reader or the codec panicked")
)

const defaultBlockBytes = 64 << 10 // 64 KiB

func (w *Writer) shouldFlush() bool {
	// Records that encode to no bytes never fill the buffer, so the third
	// clause bounds their count.
	return (w.maxCount > 0 && w.count >= w.maxCount) ||
		len(w.buf) >= w.maxBytes ||
		w.count >= len(w.buf)+maxOCFZeroByteSlack
}

// Schema returns the schema used by this Writer.
func (wr *Writer) Schema() *avro.Schema { return wr.schema }

// NewWriter creates a Writer that writes an OCF to w. We write the file
// header immediately.
func NewWriter(w io.Writer, s *avro.Schema, opts ...WriterOpt) (ret *Writer, err error) {
	o := collect(opts)
	wr := &Writer{
		w:          w,
		schema:     s,
		schemaJSON: o.schemaJSON,
		codec:      nullCodec{},
		sync:       o.sync,
		hasSync:    o.hasSync,
		maxCount:   o.maxCount,
		maxBytes:   o.maxBytes,
		meta:       o.meta,
	}
	if n := len(o.codecs); n > 0 {
		wr.codec = o.codecs[n-1]
	}
	defer func() { closeCodecs(o.codecs, wr.codec, ret != nil) }()

	for _, k := range slices.Sorted(maps.Keys(o.meta)) {
		if strings.HasPrefix(k, "avro.") {
			return nil, fmt.Errorf("ocf: metadata key %q is reserved (avro.* namespace)", truncForError(k))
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
	if err := wr.writeHeader(); err != nil {
		return nil, err
	}
	return wr, nil
}

// writeHeader writes a header, with a new sync marker unless the marker is
// fixed.
func (w *Writer) writeHeader() error {
	if !w.hasSync {
		if _, err := randRead(w.sync[:]); err != nil {
			return fmt.Errorf("ocf: generating sync marker: %w", err)
		}
	}
	// Java and fastavro write the full schema too, not Canonical(), which has
	// no logical types.
	text := cmp.Or(w.schemaJSON, w.schema.String())
	if len(text) > ocfSchemaSafetyLimit {
		return fmt.Errorf("ocf: schema length %d exceeds the %d-byte limit", len(text), ocfSchemaSafetyLimit)
	}
	meta := []kv{{"avro.schema", []byte(text)}}
	if name := w.codec.Name(); name != "null" {
		meta = append(meta, kv{"avro.codec", []byte(name)})
	}
	for _, k := range slices.Sorted(maps.Keys(w.meta)) {
		meta = append(meta, kv{k, w.meta[k]})
	}
	hdr := encodeMap(magic[:], meta)
	hdr = append(hdr, w.sync[:]...)
	if err := writeFull(w.w, hdr); err != nil {
		return fmt.Errorf("ocf: writing header: %w", err)
	}
	return nil
}

// usable returns nil if we can write to the Writer, or why not.
func (w *Writer) usable() error {
	if w.closed {
		return errClosed
	}
	return w.err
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
	if err := w.usable(); err != nil {
		return err
	}
	// On an error, w.buf still has exactly the datums before this one, since
	// AppendEncode only appends.
	buf, err := w.schema.AppendEncode(w.buf, v)
	if err == nil {
		err = w.usable() // a CustomType can close us
	}
	if err != nil {
		return err
	}
	w.buf = buf
	return w.added()
}

// added counts the datum that is now in the block, and flushes the block if it
// is full.
func (w *Writer) added() error {
	w.count++
	if w.shouldFlush() {
		return w.flush()
	}
	// When one more datum of the average size would not fit, we grow the buffer
	// to four times its length, or to a full block if that is smaller. Left to
	// append, the block would be copied about 30 times until it is full. Every
	// later block has the first one's buffer.
	if n := len(w.buf); n+n/w.count > cap(w.buf) && cap(w.buf) < w.maxBytes {
		size := w.maxBytes
		if n < size/4 {
			size = 4 * n
		}
		w.buf = append(make([]byte, 0, size+min(n/8, math.MaxInt-size)), w.buf...)
	}
	return nil
}

// Write appends pre-encoded Avro bytes as a single datum to the current
// block. You must ensure p is exactly one datum encoded with the writer's
// schema. We flush by the same rules as [Writer.Encode].
func (w *Writer) Write(p []byte) (int, error) {
	if err := w.usable(); err != nil {
		return 0, err
	}
	w.buf = append(w.buf, p...)
	if err := w.added(); err != nil {
		return 0, err
	}
	return len(p), nil
}

// Flush writes any buffered items as a block. The Writer remains usable.
func (w *Writer) Flush() error {
	if err := w.usable(); err != nil || w.count == 0 {
		return err
	}
	return w.flush()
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
	w.closed = true // first, since the io.Writer and the codec can call Close too
	err := w.err
	if err == nil && w.count > 0 {
		err = w.flush()
	}
	if closeErr := w.codec.Close(); err == nil {
		err = closeErr
	}
	return err
}

func (w *Writer) flush() error {
	// The error stays if the codec or the io.Writer panics, as after any failed
	// write.
	w.err = errWriterPanicked
	data, err := w.codec.Compress(w.buf)
	if err != nil {
		w.err = fmt.Errorf("ocf: compressing block: %w", err)
		return w.err
	}
	// The slice is new for every block, so a destination that keeps what it is
	// given still has the right bytes.
	block := make([]byte, 0, 2*binary.MaxVarintLen64+len(data)+len(w.sync))
	block = binary.AppendVarint(block, int64(w.count))
	block = binary.AppendVarint(block, int64(len(data)))
	block = append(block, data...)
	block = append(block, w.sync[:]...)
	if err := writeFull(w.w, block); err != nil {
		w.err = fmt.Errorf("ocf: writing block: %w", err)
		return w.err
	}
	w.err = nil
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
	// A failure from here on leaves dst without a header, so we keep the error.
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
	var ropts []ReaderOpt
	for _, o := range opts {
		if o, ok := o.(ReaderOpt); ok {
			ropts = append(ropts, o)
		}
	}
	rd, err := NewReader(rws, ropts...)
	if err != nil {
		return nil, err
	}
	defer func() {
		if ret == nil {
			rd.Close()
		}
	}()

	// A header ends with the marker too, so the file has at least one.
	last := rd.sync
	if _, err := rws.Seek(-int64(len(last)), io.SeekEnd); err != nil {
		return nil, fmt.Errorf("ocf: seeking to the last sync marker: %w", err)
	}
	if _, err := io.ReadFull(&checkedReader{r: rws}, last[:]); err != nil {
		return nil, fmt.Errorf("ocf: reading the last sync marker: %w", err)
	}
	if last != rd.sync {
		return nil, errors.New("ocf: cannot append: the file does not end with its sync marker, so its last block is incomplete or damaged")
	}
	if _, err := rws.Seek(0, io.SeekEnd); err != nil {
		return nil, fmt.Errorf("ocf: seeking to end of file: %w", err)
	}

	// Reset writes a header of its own, with the metadata of this one.
	maps.DeleteFunc(rd.meta, func(k string, _ []byte) bool { return strings.HasPrefix(k, "avro.") })
	o := collect(opts)
	return &Writer{
		w:        rws,
		schema:   rd.schema,
		codec:    rd.codec,
		sync:     rd.sync,
		hasSync:  true,
		maxCount: o.maxCount,
		maxBytes: o.maxBytes,
		meta:     rd.meta,
	}, nil
}

// checkedReader returns an error for a count outside [0, len(p)], on which
// bufio panics, and io.ErrNoProgress for a reader that returns (0, nil) again
// and again, which bufio does not check on a large read.
type checkedReader struct {
	r          io.Reader
	emptyReads int
}

// maxConsecutiveEmptyReads is bufio's bound before io.ErrNoProgress.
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
	return n, err
}

// writeFull returns an error if w returns a nil error and a count other than
// len(p), or we would write a truncated file and report no error.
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
//
// Make one call at a time: code that a call runs, such as a CustomType, must not
// use the Reader.
type Reader struct {
	r               *bufio.Reader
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
	// with. readFrame asks how many of its records fit in a block.
	header *avro.Schema
	// decodeOpts are the caller's [WithDecodeOpts], already stripped of
	// anything that would alias block.
	decodeOpts []avro.Opt
}

// noEOF returns err with io.ErrUnexpectedEOF in the place of io.EOF. Decode
// returns io.EOF only at a clean end, or your loop would read a truncated file
// as complete. Every error of your code (a reader, a codec, a callback, a
// custom type) goes through here on its way out of NewReader and Decode.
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

// readHeader never returns an error that matches io.EOF: a stream that ends
// inside the header is truncated.
func readHeader(br *bufio.Reader, o *options) (schema *avro.Schema, meta map[string][]byte, sync [16]byte, err error) {
	var m [4]byte
	if _, err = io.ReadFull(br, m[:]); err != nil {
		return nil, nil, sync, fmt.Errorf("ocf: reading magic: %w", noEOF(err))
	}
	if m != magic {
		return nil, nil, sync, fmt.Errorf("ocf: invalid magic %x", m)
	}

	meta, err = decodeMap(br)
	if err != nil {
		return nil, nil, sync, fmt.Errorf("ocf: reading metadata: %w", noEOF(err))
	}

	schemaBytes, ok := meta["avro.schema"]
	if !ok {
		return nil, nil, sync, errors.New("ocf: missing avro.schema in metadata")
	}
	text := string(schemaBytes)
	if o.parseSchema == nil {
		schema, err = avro.Parse(text, o.schemaOpts...)
	} else if schema, err = o.parseSchema(text, o.schemaOpts...); err == nil && (schema == nil || !headertext.Parsed(schema) || schema.String() != text) {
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
	o := collect(opts)
	rd := &Reader{
		r:               bufio.NewReader(&checkedReader{r: r}),
		maxBlockBytes:   o.maxBlockBytes,
		maxDecompressed: o.maxDecompressed,
		decodeOpts:      o.decodeOpts,
	}
	defer func() { closeCodecs(o.codecs, rd.codec, ret != nil) }()
	if o.readerSchema != nil && o.readerSchemaFn != nil {
		return nil, errors.New("ocf: WithReaderSchema and WithReaderSchemaFunc are mutually exclusive")
	}
	if rd.header, rd.meta, rd.sync, err = readHeader(rd.r, o); err != nil {
		return nil, err
	}
	if rd.codec, err = resolveCodec(rd.meta, o.codecs); err != nil {
		return nil, err
	}
	rd.schema = rd.header
	if o.readerSchemaFn != nil {
		if o.readerSchema, err = o.readerSchemaFn(rd); err != nil {
			return nil, fmt.Errorf("ocf: reader schema func: %w", noEOF(err))
		}
	}
	if o.readerSchema != nil {
		if rd.schema, err = avro.Resolve(rd.header, o.readerSchema); err != nil {
			return nil, fmt.Errorf("ocf: resolving reader schema: %w", err)
		}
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
		// A CustomType can return io.EOF, which must not read as the clean end.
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

// readBlock advances to the next block with a datum in it, past any block with
// a count of 0. io.EOF means the stream ends at a block boundary.
func (rd *Reader) readBlock() error {
	for rd.remain == 0 {
		// Nothing of the next block is read yet, so we do not keep this
		// error: a later Decode can read on, such as from a growing file. We
		// compare with ==, because a reader that fails can wrap io.EOF.
		if _, err := rd.r.Peek(1); err == io.EOF {
			return err
		} else if err != nil {
			return fmt.Errorf("ocf: reading block count: %w", noEOF(err))
		}
		// This error stays if the io.Reader or the codec panics, so that no
		// later Decode reads on from the middle of the block.
		rd.err = errReaderPanicked
		rd.remain, rd.block, rd.err = rd.readFrame()
		if rd.err != nil {
			return rd.err
		}
	}
	return nil
}

// readFrame reads one block, its count, size, data, and sync marker, and
// decompresses the data. A stream that ends here is truncated, so no error
// matches io.EOF.
func (rd *Reader) readFrame() (count int64, block []byte, err error) {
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
	compressed, err := readDeclared(rd.r, size)
	if err != nil {
		return 0, nil, fmt.Errorf("ocf: reading block data (%d of %d bytes): %w", len(compressed), size, noEOF(err))
	}
	var sync [16]byte
	if _, err := io.ReadFull(rd.r, sync[:]); err != nil {
		return 0, nil, fmt.Errorf("ocf: reading block sync marker: %w", noEOF(err))
	}
	if sync != rd.sync {
		return 0, nil, errors.New("ocf: sync marker mismatch")
	}
	// We read a block with a count of 0 like any other, since the file can be
	// cut inside it, and never hand its data to the codec.
	if count == 0 {
		return 0, nil, nil
	}
	if block, err = decompress(rd.codec, compressed, rd.maxDecompressed); err != nil {
		return 0, nil, fmt.Errorf("ocf: decompressing block: %w", noEOF(err))
	}
	// Java and fastavro leave the count uncapped.
	if most := blockcount.Max(rd.header, len(block)); count > most {
		return 0, nil, fmt.Errorf("ocf: block claims %d records, more than the %d that fit in a %d-byte block", count, most, len(block))
	}
	return count, block, nil
}

// maxOCFZeroByteSlack is how far a block's record count may exceed its length
// in bytes before the Writer flushes the block.
const maxOCFZeroByteSlack = 4 << 10

// ---------- codecs ----------

// Each built-in codec refuses a block over the cap without decompressing all of
// it, except zstd, which can decode up to its decoder's memory limit before it
// checks the size. Java and fastavro have no such cap.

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
		d.w, _ = flate.NewWriter(&d.buf, c.level)
	} else {
		d.w.Reset(&d.buf)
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
	// We read one byte past max, which shows that a block is over max without
	// inflating the rest. For math.MaxInt64, max + 1 would overflow.
	limit := int64(math.MaxInt64)
	if max > 0 && max < limit {
		limit = max + 1
	}
	out, err := io.ReadAll(io.LimitReader(d.r, limit))
	if err == nil && max > 0 && int64(len(out)) > max {
		return nil, fmt.Errorf("ocf: decompressed block exceeds limit of %d bytes (raise WithMaxDecompressedBlockBytes)", max)
	}
	return out, err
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
	// Decode allocates the declared length up front. A length that does not
	// parse fails in Decode as well.
	if n, err := snappy.DecodedLen(body); err == nil && max > 0 && int64(n) > max {
		return nil, fmt.Errorf("ocf: decompressed block (%d bytes) exceeds limit of %d bytes (raise WithMaxDecompressedBlockBytes)", n, max)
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
	last  atomic.Int64 // the length of the last block we compressed
	dopts []zstd.DOption

	decOnce sync.Once
	dec     *zstd.Decoder
	decErr  error
}

func (*zstdCodec) Name() string { return "zstandard" }

func (c *zstdCodec) Compress(src []byte) ([]byte, error) {
	// We give zstd a buffer of the last block's compressed length. With no
	// buffer, zstd allocates one as long as src, if src is under 1 MiB.
	out := c.enc.EncodeAll(src, make([]byte, 0, c.last.Load()))
	c.last.Store(int64(len(out)))
	return out, nil
}

func (c *zstdCodec) Decompress(src []byte) ([]byte, error) {
	return c.DecompressBounded(src, 0)
}

// zstdWindowFloor is the least memory limit that we give a zstd decoder, which
// refuses a frame with a larger window, however small the block. A streaming
// writer declares its level's window, up to 8 MiB through level 19, as Java
// does. We check the block's size against the cap ourselves.
const zstdWindowFloor = 8 << 20

// DecompressBounded builds the decoder on the first call, with that call's
// limit, but at least zstdWindowFloor, as the memory limit unless c.dopts sets
// one. Every call refuses a block that decodes to more bytes than its own
// limit.
func (c *zstdCodec) DecompressBounded(src []byte, limit int64) ([]byte, error) {
	c.decOnce.Do(func() {
		// Our options come first, so an option in your dopts wins.
		dopts := []zstd.DOption{zstd.WithDecoderConcurrency(1)}
		if limit > 0 {
			dopts = append(dopts, zstd.WithDecoderMaxMemory(uint64(max(limit, zstdWindowFloor))))
		}
		c.dec, c.decErr = zstd.NewReader(nil, append(dopts, c.dopts...)...)
	})
	if c.decErr != nil {
		return nil, fmt.Errorf("ocf: creating zstd decoder: %w", c.decErr)
	}
	out, err := c.dec.DecodeAll(src, nil)
	switch {
	case err == nil && limit > 0 && int64(len(out)) > limit:
		return nil, fmt.Errorf("ocf: decompressed block %d bytes exceeds limit of %d bytes (raise WithMaxDecompressedBlockBytes): %w", len(out), limit, zstd.ErrDecoderSizeExceeded)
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

// resolveCodec returns the codec that the header's metadata names: the first
// of custom with the name, or a built-in one.
func resolveCodec(meta map[string][]byte, custom []Codec) (Codec, error) {
	name := "null"
	if c, ok := meta["avro.codec"]; ok {
		name = string(c)
	}
	for _, c := range custom {
		if c.Name() == name {
			return c, nil
		}
	}
	switch name {
	case "null":
		return nullCodec{}, nil
	case "deflate":
		return deflateCodec{level: flate.DefaultCompression}, nil
	case "snappy":
		return snappyCodec{}, nil
	case "zstandard":
		return ZstdCodec(nil, nil)
	}
	return nil, fmt.Errorf("ocf: unknown codec %q", truncForError(name))
}

// closeCodecs runs last in each constructor. It closes once each codec you
// supplied, other than used, the codec in use: nothing else has a handle on a
// codec written inline, as in WithCodec(MustZstdCodec(nil, nil)). If the
// constructor returns nothing for you to close, after an error or a panic in
// your code, it closes used as well.
func closeCodecs(supplied []Codec, used Codec, returned bool) {
	for i, c := range supplied {
		same := func(o Codec) bool { return sameCodec(c, o) }
		if !same(used) && !slices.ContainsFunc(supplied[:i], same) {
			c.Close()
		}
	}
	if !returned && used != nil {
		used.Close()
	}
}

// sameCodec reports whether a and b are one codec. Comparing two codecs with,
// say, a map in them panics, so we count two of one type as one: a skipped
// Close leaks, and a wrong one closes a codec in use.
func sameCodec(a, b Codec) bool {
	if reflect.TypeOf(a) != reflect.TypeOf(b) {
		return false
	}
	ok := reflect.ValueOf(a).Comparable()
	return ok == reflect.ValueOf(b).Comparable() && (!ok || a == b)
}

// isNilCodec reports whether c is nil, or a non-nil Codec with a nil value in
// it, such as a nil pointer, which can panic at the first method call.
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

// truncForError caps s at 80 chars for an error message.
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

// eagerBytes is the most we allocate for a declared size before its bytes
// arrive.
const eagerBytes = 512 << 10

// readDeclared reads the size bytes that a block or a header value declares, or
// as many as there are. A size whose bytes are not there costs at most
// eagerBytes, or 128 times the bytes that are.
func readDeclared(r io.Reader, size int64) ([]byte, error) {
	if size > math.MaxInt { // on a 32-bit platform
		return nil, fmt.Errorf("%d bytes exceed the platform's largest int", size)
	}
	b := make([]byte, min(size, eagerBytes))
	for n := 0; ; {
		m, err := io.ReadFull(r, b[n:])
		n += m
		if err != nil || int64(n) == size {
			return b[:n], err
		}
		b = append(make([]byte, 0, min(size, 128*int64(n))), b...)
		b = b[:cap(b)]
	}
}

func decodeMap(r *bufio.Reader) (map[string][]byte, error) {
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
		// Each entry takes at least two bytes, so a count that is too high ends
		// in an error, and readDeclared bounds what an entry allocates.
		for range count {
			keyLen, err := binary.ReadVarint(r)
			if err != nil {
				return nil, err
			}
			if keyLen < 0 {
				return nil, fmt.Errorf("map key length %d out of range", keyLen)
			}
			key, err := readDeclared(r, keyLen)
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
			val, err := readDeclared(r, valLen)
			if err != nil {
				return nil, err
			}
			m[string(key)] = val
		}
	}
}
