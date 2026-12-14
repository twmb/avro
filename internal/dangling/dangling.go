// Package dangling lets ocf ask whether a schema's text names a type that the
// text does not define. A SchemaCache keeps such text when no text can name
// the type, and no reader can parse a header with it.
package dangling

// Text reports whether the text of s, an *avro.Schema, names a type that the
// text does not define. Package avro sets Text when it initializes.
var Text func(s any) bool
