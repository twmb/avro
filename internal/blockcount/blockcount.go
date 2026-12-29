// Package blockcount has what ocf asks package avro about its encoding sizes.
// Package avro sets the function when it initializes.
package blockcount

// Max returns the most records of s, an *avro.Schema, that fit in n bytes, or
// for records that encode to no bytes, the cap that Decode puts on such array
// items.
var Max func(s any, n int) int64
