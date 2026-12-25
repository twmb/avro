// Package avro encodes and decodes [Avro specification] data.
//
// Parse an Avro JSON schema with [Parse] (or [MustParse] for package-level
// vars), then call [Schema.Encode] / [Schema.Decode] for binary encoding, or
// [Schema.EncodeJSON] / [Schema.DecodeJSON] for JSON encoding. Use
// [SchemaFor] to infer a schema from a Go type, or [Schema.Root] to inspect a
// parsed schema's structure.
//
// # Basic usage
//
//	schema := avro.MustParse(`{
//	    "type": "record",
//	    "name": "User",
//	    "fields": [
//	        {"name": "name", "type": "string"},
//	        {"name": "age",  "type": "int"}
//	    ]
//	}`)
//
//	type User struct {
//	    Name string `avro:"name"`
//	    Age  int    `avro:"age"`
//	}
//
//	// Encode
//	data, err := schema.Encode(&User{Name: "Alice", Age: 30})
//
//	// Decode
//	var u User
//	_, err = schema.Decode(data, &u)
//
// # JSON encoding
//
// [Schema.EncodeJSON] is schema-aware: we handle bytes, unions, and
// NaN/Infinity floats correctly. Use it rather than a generic JSON encoder
// when serializing decoded Avro data. Options control the output format:
// [TaggedUnions] for Avro JSON union wrappers ({"type": value}),
// [TagLogicalTypes] for qualified branch names, and [LinkedinFloats] for the
// goavro NaN/Infinity convention.
//
// # Encoding from JSON input
//
// You can encode generically-decoded JSON data (map[string]any with float64
// numbers and string timestamps) directly. We fill missing map keys from
// schema defaults. We accept [encoding/json.Number] for numeric Avro types
// only: string, bytes, fixed, and enum reject a Number, so use a Go string or
// []byte for those types. Timestamp fields accept RFC 3339 strings, and string
// fields accept [encoding.TextAppender] and [encoding.TextMarshaler]
// implementations (with [encoding.TextUnmarshaler] on decode).
//
// # Schema evolution
//
// Avro data is always written with a specific schema, the "writer schema".
// When you read that data later, your application may expect a different
// "reader schema": you may have added a field, removed one, or widened an int
// to a long.
//
// [Resolve] takes the writer and reader schemas and returns a schema that
// decodes data in the writer's wire format into the reader's layout:
//
//   - We fill reader-only fields from defaults.
//   - We skip writer-only fields.
//   - We match fields in both by name (or alias) and decode them, promoting
//     types where needed (e.g. int to long).
//
// You usually get the writer schema from the data itself: an OCF file header
// embeds it, and schema registries store it by ID or fingerprint.
//
// As a concrete example, suppose v1 of your application wrote User records
// with just a name:
//
//	var writerSchema = avro.MustParse(`{
//	    "type": "record", "name": "User",
//	    "fields": [
//	        {"name": "name", "type": "string"}
//	    ]
//	}`)
//
// In v2, you added an email field with a default:
//
//	var readerSchema = avro.MustParse(`{
//	    "type": "record", "name": "User",
//	    "fields": [
//	        {"name": "name",  "type": "string"},
//	        {"name": "email", "type": "string", "default": ""}
//	    ]
//	}`)
//
//	type User struct {
//	    Name  string `avro:"name"`
//	    Email string `avro:"email"`
//	}
//
// To read old v1 data with your v2 struct, resolve the two schemas:
//
//	resolved, err := avro.Resolve(writerSchema, readerSchema)
//
//	// Decode v1 data: "email" is absent in the old data, so it gets
//	// the reader default ("").
//	var u User
//	_, err = resolved.Decode(v1Data, &u)
//	// u == User{Name: "Alice", Email: ""}
//
// If you only want to check whether two schemas are compatible, use
// [CheckCompatibility].
//
// A null union branch decodes to the target's Go zero value, replacing any
// prior value. Use *T if you need to tell null from zero.
//
// The reader schema decides precision. A float or double schema rounds
// silently on both encode and decode, and a finite value out of range becomes
// +/-Inf on the wire. An int, long, bytes, or string schema never loses
// precision silently: decoding into a Go type that cannot hold the value
// exactly, such as a long above 2^53 into a float64, is an error. The exception
// is a decimal, which rounds into a float32 or a float64. If you need large
// integers to round-trip exactly, keep the reader schema long and decode into
// an int64.
//
// # Struct tags
//
// Use the "avro" struct tag to control field mapping and schema inference.
// The format is avro:"[name][,option]..." where the name maps the Go field
// to the Avro field name (empty = use Go field name, "-" = exclude).
//
// Encoding/decoding options:
//
//	avro:"name"           // map to Avro field "name"
//	avro:"-"              // exclude field
//	avro:",inline"        // flatten nested struct fields into parent record
//	avro:",omitzero"      // encode a zero value as the field's default (or null)
//
// Schema inference options (used by [SchemaFor]):
//
//	avro:",default=value"       // field default; last option, scalars only
//	avro:",alias=old_name"      // field alias; repeatable, or alias=[a,b]
//	avro:",type-alias=old_name" // named type alias; same two spellings
//	avro:",timestamp-micros"    // logical type; see the list below
//	avro:",decimal(10,2)"       // decimal logical type, precision and scale
//	avro:",uuid"                // UUID logical type
//
// The logical types you can override with are timestamp-millis,
// timestamp-micros, timestamp-nanos, the same three with a local- prefix, date,
// time-millis, and time-micros.
//
// The alias tag adds an alias to the field itself. The type-alias tag adds an
// alias to the named type (record, enum, or fixed) that the field references;
// we walk through pointers, slices, and maps to find the named type. You need
// type-alias when a writer schema uses a different name for the same type: a
// legacy schema naming a record "r508" instead of "FieldSummary".
//
// An [ArrayRecord] is a record's field values as a []any: the slice index
// corresponds to the field index in the schema. Use an ArrayRecord when you
// have a record's values in field order and do not want to build a
// map[string]any for every record. We do not fill schema defaults for an
// ArrayRecord.
//
// When you encode a map[string]any as a record, we fill missing keys from
// the schema's defaults. A ["null", T] field with no default has an implicit
// null default, so a missing key there fills null rather than erroring. The
// omitzero tag applies the same fill to a struct's zero-valued fields, and to
// fields whose IsZero() method reports true: a zero value encodes the field's
// default, or null for a nullable field with no default. A non-nullable field
// with no default has nothing to fill with, so it encodes the zero value
// itself. Note that omitzero differs from map fill for a [T, "null"] union
// with no default: omitzero encodes null where map fill errors on the missing
// key.
//
// We inline embedded (anonymous) struct fields automatically; an explicit name
// tag prevents the inlining. When several fields resolve to one name, a tagged
// field wins over an untagged one at any depth, and among equally tagged
// fields the shallowest wins. Two fields at the same depth with the same
// tagged status are ambiguous, and we error rather than pick one. [SchemaFor]
// rejects the type outright, while encode and decode reject only when the
// schema actually has a field with that name.
//
// # Custom types
//
// [CustomType] registers custom Go type conversions for logical types,
// domain types, or to replace our built-in behavior. A matching custom type
// replaces our built-in logical type deserializer: your Decode callback
// receives raw Avro-native values, not enriched types like [time.Time]. A
// [CustomType] with nil Decode suppresses the built-in handler with zero
// overhead, producing raw values directly. A [CustomType] that names no
// logical or Avro type leaves the built-in logical types in place, and its
// callback receives their values. Use [NewCustomType] for type-safe primitive
// conversions, or the [CustomType] struct directly for complex cases (records,
// fixed types, property-based dispatch). You register custom types per-schema
// via [SchemaOpt].
//
// # Parsing options
//
// [Parse], [SchemaCache.Parse], and [SchemaFor] accept [WithLaxNames] to allow
// non-standard characters in type and field names. Pass [JavaNaming] to
// WithLaxNames to accept the names Java's Avro library accepts.
//
// # Errors
//
// You can inspect encode and decode errors with [errors.As]:
//
//   - [*SemanticError]: type mismatch, with a dotted field path for
//     nested records
//   - [*ShortBufferError]: input truncated mid-value
//   - [*CompatibilityError]: schema evolution incompatibility
//
// # Other features
//
//   - Schema Cache: [SchemaCache] accumulates named types across Parse
//     calls, for schema registry workflows
//   - Schema Introspection: [Schema.Root] returns a [SchemaNode];
//     [Schema.String] returns the original JSON
//   - Single Object Encoding: [Schema.AppendSingleObject],
//     [Schema.DecodeSingleObject]
//   - Fingerprinting: [Schema.Canonical], [Schema.Fingerprint], [NewRabin]
//   - Object Container Files: the [github.com/twmb/avro/ocf] sub-package
//
// The README's "Encode/decode behavior contract" section lists the
// intentional asymmetries between the encoder and the decoder.
//
// [Avro specification]: https://avro.apache.org/docs/current/specification/
package avro
