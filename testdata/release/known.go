package main

import "regexp"

// explained is a difference from a release that is deliberate.
type explained struct {
	release string // entries for a release before the last do nothing
	differs *regexp.Regexp
	why     string
}

// known has each way that this tree deliberately refuses or changes what the
// last release gave. Add an entry only for a decision, and match no more than
// what it decided: a difference looks like
//
//	REFUSES DecodeJSON decimal|null <- 1e16385: avro json: ...
//	CHANGES Encode string|date <- time.Time: string => date
//	CHANGES DecodeJSON decimal <- 1.255: another &string
var known = []explained{
	{"v1.11.0", regexp.MustCompile(`^REFUSES DecodeJSON .*<- (1e16385|1\.3{28}\.\.\.): `), "a decimal has at most 16,384 places, and at most 65,536 on v1.11.0"},
	{"v1.11.0", regexp.MustCompile(`^REFUSES Decode .*big-decimal.*scale # exceeds # limit$`), "so does a big-decimal"},
	{"v1.11.0", regexp.MustCompile(`^REFUSES Encode(JSON)? \S*time-millis\S* <- \*?time\.Duration: .*overflows int#$`), "a time.Duration is never a plain number in a union that has time-millis"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES Encode(JSON)? \S+ <- \*?time\.Time: \S+ => (long\.|int\.)?((local-)?timestamp-\S+|date)$`), "a time.Time is for a timestamp, then for a date"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES Encode(JSON)? \S+ <- \*?time\.Duration: \S+ => (int\.)?time-millis$`), "a time.Duration is for time-millis"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES Encode(JSON)? \S+ <- \*?big\.Rat: \S+ => (decimal|decimal-fixed|big-decimal|bytes\.decimal|bytes\.big-decimal|D4)$`), "a big.Rat is for a decimal"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES Encode(JSON)? \S+ <- (\[\d*\]uint8|json\.RawMessage): \S+ => (fixed|uuid-fixed|decimal-fixed|duration|F4|U16|D4|DU)$`), "bytes of a fixed's size are for the fixed"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES Encode(JSON)? \S+ <- (string|lib\.MyStr|\*?lib\.Text[VP]): \S+ => (enum|E)$`), "a string that an enum has is for the enum"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES DecodeJSON .*decimal.* <- (\{"[\w.]+":)?[\d.e-]+\}?: another .*(string|MyStr|json\.Number)`), "a string gets the exact number, rather than rounded to the scale"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES DecodeJSON \S+ <- (10000000000000000000e-1|0e999999999|1e16385): `), "these fit an int or a decimal that refused them, and 1e16385 no longer fits a decimal"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES DecodeJSON .*decimal.* => .* <- "((\\u0000)+})?": another `), "a decimal keeps its bytes through Resolve, rather than the fewest that hold its number"},
	{"v1.11.0", regexp.MustCompile(`^CHANGES Decode(JSON)? .*decimal.* custom <- .*: another &(any:&)?string$`), "a string gets the number where every CustomType skips a decimal, rather than its bytes"},
}
