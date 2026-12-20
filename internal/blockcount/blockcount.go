// Package blockcount lets ocf ask package avro how many records of a schema fit
// in a block, so that ocf needs no copy of avro's encoding sizes. Package avro
// sets the function when it initializes.
package blockcount

// Max returns the most records of s, an *avro.Schema, that fit in a block of n
// bytes. A record of a schema that encodes to no bytes takes none of the block,
// so for such a schema Max returns the cap Decode puts on the zero-byte array
// items of one value.
var Max func(s any, n int) int64
