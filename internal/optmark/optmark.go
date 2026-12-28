// Package optmark lets a package that hosts a decode ask what an [avro.Opt]
// does.
package optmark

// AliasesInput is implemented by options that make decoded values point into
// the input. Drop them if you decode from a buffer that you reuse, as ocf does,
// or your next read would overwrite the values.
type AliasesInput interface{ AvroOptAliasesInput() }
