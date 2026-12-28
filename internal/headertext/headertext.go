// Package headertext has what ocf asks package avro about the schema text of a
// file header. Package avro sets the functions when it initializes.
package headertext

// Dangles reports whether the text of s, an *avro.Schema, names a type that the
// text does not define. A SchemaCache can return such an s, and no reader can
// parse a header with its text.
var Dangles func(s any) bool

// Describes reports whether text and s, each an *avro.Schema, have the same
// types, so that a reader decodes s's data with text. text may leave out a
// logical type that s has.
var Describes func(text, s any) bool

// Parsed reports whether avro.Parse made s, an *avro.Schema, so that s decodes
// what its text describes. The zero Schema, and one from a SchemaCache or from
// avro.Resolve, may not.
var Parsed func(s any) bool
