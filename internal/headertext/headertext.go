// Package headertext lets ocf ask package avro about the schema text it writes
// in a file header, so that ocf needs no copy of avro's naming rules. Package
// avro sets the functions when it initializes.
package headertext

// Dangles reports whether the text of s, an *avro.Schema, names a type that the
// text does not define. A SchemaCache keeps such text where the text it
// rebuilds fails to parse or binds a reference to another type. No reader can
// parse a header with such text.
var Dangles func(s any) bool

// Describes reports whether text and s, each an *avro.Schema, have the same
// types, so that a reader decodes s's data with text. text may leave out a
// logical type that s has.
var Describes func(text, s any) bool

// Parsed reports whether avro.Parse made s, an *avro.Schema, so that s decodes
// what its text describes. The zero Schema, and one from a SchemaCache or from
// avro.Resolve, may not.
var Parsed func(s any) bool
