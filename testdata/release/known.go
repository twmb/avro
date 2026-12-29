package main

import "regexp"

// explained is a deliberate difference from a release.
type explained struct {
	release string // entries for a release before the last do nothing
	differs *regexp.Regexp
	why     string
}

// known has each way that this tree deliberately refuses what the last release
// accepts, or changes what the release gave. Add an entry only for a decision,
// and match no more than what it decided: a difference looks like
//
//	REFUSES DecodeJSON decimal|null <- 1e16385: avro json: ...
//	CHANGES Encode string|date <- time.Time: string => date
//	CHANGES DecodeJSON decimal <- 1.255: another &string, exact
var known = []explained{
	{"v1.11.0", regexp.MustCompile(`^REFUSES DecodeJSON .*decimal.* <- (1e16385|1\.3{28}\.\.\.): `), "a decimal has at most 16,384 places, and at most 65,536 on v1.11.0"},
	{"v1.11.0", regexp.MustCompile(`^REFUSES Decode .*big-decimal.* <- scale (16385|1099511627776): .*scale # exceeds # limit$`), "a big-decimal has a scale of at most 16,384"},
	{"v1.11.0", regexp.MustCompile(`^REFUSES Encode(JSON)? (\S+\|)?time-millis(\|\S+)? <- time\.Duration (1000h0m0s|2562047h47m16\.85\.\.\.): .*overflows int#$`), "a time.Duration is never a plain number in a union that has time-millis"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES Encode(JSON)? \S+ <- \*?time\.Time: ((int\.)?(date|time-millis)|(long\.)?time-micros|string|uuid|string\.uuid) => (long\.|int\.)?((local-)?timestamp-\S+|date)$`), "a time.Time is a timestamp before it is a date"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES Encode(JSON)? \S+ <- time\.Duration [^:]+: (double|float|long|enum|E|unknown-logical|(long\.)?(local-)?timestamp-\S+) => (int\.)?time-millis$`), "a time.Duration is for time-millis"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES Encode(JSON)? \S+ <- \*?big\.Rat: (string|uuid|string\.uuid) => (decimal|decimal-fixed|big-decimal|bytes\.decimal|bytes\.big-decimal|D4)$`), "a big.Rat is for a decimal"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES Encode(JSON)? \S+ <- \[\d*\]uint8: (array|string|uuid|string\.uuid|bytes|bytes\.\S+|big-decimal|decimal|decimal-fixed|D4) => (fixed|uuid-fixed|decimal-fixed|duration|F4|U16|D4|DU)$`), "bytes of a fixed's size are for the fixed"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES Encode(JSON)? \S+ <- string: (bytes|uuid|string\.uuid) => (enum|E)$`), "a string that is a symbol of an enum is for the enum"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES DecodeJSON .*decimal.* <- (\{"[\w.]+":)?(1\.255|0\.30000000000000004|1255e-3|5e-324|1e-400|1\.3{28}\.\.\.)\}?: another .*(string|MyStr|json\.Number)[,}\]]*, exact$`), "a string or a json.Number gets the exact number, rather than the number rounded to the scale"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES DecodeJSON \S+\|\S+ <- (10000000000000000000e-1|0e999999999|1e16385): `), "10000000000000000000e-1 and 0e999999999 are whole numbers that an int, a long, or a decimal refused, and a decimal refuses 1e16385"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES DecodeJSON \S*decimal\S* => \S*(bytes|string|uuid)\S* <- "((\\u0000)+})?": another &any:(\[\]uint8|string)$`), "a decimal keeps its bytes through Resolve, rather than the fewest bytes for its number"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES Decode(JSON)? \S*decimal\S* custom <- .*: another &(any:&)?string$`), "where every CustomType skips a decimal, a string gets the decimal's number rather than the decimal's bytes"},
	{"v1.11.0", regexp.MustCompile(`^REFUSES Decode(JSON)? \S*big-decimal\S*( => \S+)?( custom| skipped)? <- .*(big-decimal|short buffer for uvarlong).*, was the bytes in a string$`), "a string is the digits of a big-decimal, so an invalid big-decimal is an error, rather than its bytes"},
	{"v1.11.0", regexp.MustCompile(`^REFUSES Decode(JSON)? \S+ => \S*big-decimal\S*( custom| skipped)? <- .*(big-decimal|short buffer for uvarlong).*, was the bytes in a string$`), "a string is the digits of a big-decimal, so an invalid big-decimal is an error, rather than its bytes"},
	{"v1.11.0", regexp.MustCompile(`^REFUSES DecodeJSON \S*big-decimal\|\S+( custom| skipped)? <- ".*(fixed value has # bytes, schema declares #|cannot use string with Avro type (float|double)), was the bytes in a string$`), "a JSON string that is no big-decimal is for a later branch of the union, which can refuse it"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES DecodeJSON \S*big-decimal\|\S+ <- ".*string.*, was the bytes in a string$`), "a JSON string that is no big-decimal is for a later branch of the union"},
	{"v1.11.0", regexp.MustCompile(`^REFUSES Encode(JSON)? \S*recursive\S*( custom)? <- map\[string\]interface \{\}: .*, was a record of nulls$`), "a tagged value that its branch refuses is an error, rather than a record of nulls"},
	{"v1.11.0", regexp.MustCompile(`^REFUSES DecodeJSON \S*recursive\S*( custom)? <- \{"(null|boolean|int|long|float|double|string|bytes|array|map|[A-Z]\w*)(\.[\w-]+)?":.*, was a record of nulls$`), "a tagged value that its branch refuses is an error, rather than a record of nulls"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES Encode(JSON)? (null\|)?recursive\|map( custom)? <- map\[string\]interface \{\}: (recursive|L) => map, was a record of nulls$`), "a map whose one key names a branch that refuses its value is a map, rather than a record of nulls"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES DecodeJSON \S*float\S* => \S*float\S* <- (\{"float":)?("NaN"|NaN|null)\}?: another &float64$`), "a NaN in JSON has no bits, and Resolve's schema gives the one that the reader alone gives"},
	{"v1.11.0", regexp.MustCompile(`^REFUSES Encode(JSON)? \S*decimal\S* custom <- \*?(string|lib\.MyStr): .*(invalid (big-)?decimal string|invalid JSON number|cannot be represented at scale # without rounding)`), "where every CustomType skips a decimal, a string is the decimal's number rather than its bytes"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES Encode(JSON)? \S*decimal\S* custom <- \*?(string|lib\.MyStr): another (encoding|(big-)?decimal(-fixed)?( custom)?)$`), "where every CustomType skips a decimal, a string is the decimal's number rather than its bytes"},
	{"v1.11.0", regexp.MustCompile(`^REFUSES (Parse|Decode(JSON)?) \S*decimal\S* => \S*decimal\S*( custom| skipped)? <- .*: reader (big-decimal vs writer decimal|decimal vs writer big-decimal): only a big-decimal has its scale in its bytes`), "Resolve refuses a decimal read as a big-decimal, and the reverse"},
}
