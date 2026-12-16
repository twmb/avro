// Package headertext lets ocf ask package avro about the schema text it writes
// in a file header, so that ocf needs no copy of avro's naming rules. Package
// avro sets both functions when it initializes.
package headertext

// Dangles reports whether the text of s, an *avro.Schema, names a type that
// the text does not define. A SchemaCache keeps such text when no text can
// name the type, and no reader can parse a header with it.
var Dangles func(s any) bool

// Describes reports whether text and s, each an *avro.Schema, have the same
// types, so that a reader decodes s's data with text. text may leave out a
// logical type that s has.
var Describes func(text, s any) bool
