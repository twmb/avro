// This program gives the same schemas, values, documents, and bytes to the last
// release and to this tree, and lists the kinds of difference that known does
// not explain. TestDifferentialRelease builds it, with the two copies of lib.
package main

import (
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"maps"
	"math/big"
	"math/rand/v2"
	"os"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	cur "compare/cur"
	old "compare/old"
)

type schema struct {
	name, json string
	def        string // a default for a field of this type, as JSON
}

var types = []schema{
	{"null", `"null"`, `null`},
	{"boolean", `"boolean"`, `true`},
	{"int", `"int"`, `-1`},
	{"long", `"long"`, `9223372036854775807`},
	{"float", `"float"`, `0.1`},
	{"double", `"double"`, `1e300`},
	{"string", `"string"`, `"ÿ"`},
	{"bytes", `"bytes"`, `"ÿ"`},
	{"enum", `{"type":"enum","name":"E","symbols":["A","B"]}`, `"A"`},
	{"fixed", `{"type":"fixed","name":"F4","size":4}`, `"ÿ\u0000ab"`},
	{"date", `{"type":"int","logicalType":"date"}`, `1`},
	{"time-millis", `{"type":"int","logicalType":"time-millis"}`, `1`},
	{"time-micros", `{"type":"long","logicalType":"time-micros"}`, `1`},
	{"timestamp-millis", `{"type":"long","logicalType":"timestamp-millis"}`, `1`},
	{"timestamp-nanos", `{"type":"long","logicalType":"timestamp-nanos"}`, `1`},
	{"local-timestamp-micros", `{"type":"long","logicalType":"local-timestamp-micros"}`, `1`},
	{"uuid", `{"type":"string","logicalType":"uuid"}`, `"12345678-1234-1234-1234-123456789abc"`},
	{"uuid-fixed", `{"type":"fixed","name":"U16","size":16,"logicalType":"uuid"}`, `"0123456789abcdef"`},
	{"decimal", `{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}`, `"}"`},
	{"decimal-fixed", `{"type":"fixed","name":"D4","size":4,"logicalType":"decimal","precision":9,"scale":2}`, `"\u0000\u0000\u0000}"`},
	{"big-decimal", `{"type":"bytes","logicalType":"big-decimal"}`, `"\u0002}\u0004"`},
	{"duration", `{"type":"fixed","name":"DU","size":12,"logicalType":"duration"}`, `"0123456789ab"`},
	{"unknown-logical", `{"type":"long","logicalType":"x-custom"}`, `1`},
	{"array", `{"type":"array","items":"int"}`, `[1,2]`},
	{"array-null", `{"type":"array","items":"null"}`, `[null]`},
	{"map", `{"type":"map","values":"string"}`, `{"a":"b"}`},
	{"record", `{"type":"record","name":"R","fields":[{"name":"f","type":"int"}]}`, `{"f":1}`},
	{"recursive", `{"type":"record","name":"L","fields":[{"name":"f","type":["null","string"],"default":null},{"name":"next","type":["null","L"],"default":null}]}`, `{}`},
}

// docs are JSON documents as other tools and people write them, some invalid.
var docs = append(strings.Fields(`
	null true false 0 -0 1 -1 65 200 1.0 1.5 -1.5 1.25 1.250 1.255 0.1 0.30000000000000004 1e2 1E+2 1e-2 125e-2 1255e-3 10000000000000000000e-1
	2147483647 2147483648 -2147483649 9007199254740993 9223372036854775807 9223372036854775808 18446744073709551615 3.5e38 1e309 1e400 5e-324 1e-400 0e999999999
	1e16384 1e16385 12345678901234567890.12 1234567.89 21474836.48 01 +1 .5 1. 0x10 1_0 NaN Infinity -Infinity "NaN" "Infinity" "-INF"
	"" "a" "A" "Z" "abcd" "}" "}" "\u0000\u0000\u0000}" "\u0002}\u0004" "ÿ" "ÿ" "Ā" "\ud800" "😀" " " "\n" "\x" "\/"
	"1" "1.25" "1.255" "true" "null" "0123456789ab" "0123456789abcdef" "12345678-1234-1234-1234-123456789abc" "123456781234123412341234567890ab"
	"2024-01-02" "2024-01-02T03:04:05Z" "2024-01-02T03:04:05.123456789-05:00" "03:04:05"
	[] [1] [1,2] [1,] [null] ["a"] [[1]] {} {"a":1} {"a":1,} {"a":"b"} {"f":1} {"f":null} {"f":"a"} {"F":1} {"f":1,"f":2} {"f":1,"x":2} {"f":{"string":"a"}}
	{"next":{"f":"a"}} {"next":{"L":{"f":null}}} 1x /*c*/1 [1 {"a": "a tru`),
	strings.Repeat("9", 7000), "1."+strings.Repeat("3", 20000), ` 1 `, "1 2", `{"f":1} x`)

// diff counts the cases of one kind of difference, and has the first.
type diff struct {
	n       int
	example string
}

const (
	wasNulls = ", was a record of nulls"
	wasBytes = ", was the bytes in a string"
)

// diffs has the differences of the cases that one goroutine ran.
type diffs struct {
	kinds          map[string]*diff
	cases, accepts int
}

var (
	numbers  = regexp.MustCompile(`"(?:[^"\\]|\\.)*"|-?\d+(?:\.\d+)?(?:e[+-]?\d+)?`)
	contents = regexp.MustCompile(`\((?:"(?:[^"\\]|\\.)*"|[^()"]*)\)`)
	tag      = regexp.MustCompile(`^(?:\{"f":)?\{"([^"]+)":`)
	strs     = regexp.MustCompile(`\("((?:[^"\\]|\\.)*)"\)`)
	texts    = regexp.MustCompile(`(?:string|MyStr)\("((?:[^"\\]|\\.)*)"\)`)
	number   = regexp.MustCompile(`^(?:\{"[\w.]+":)?(-?\d[\d.eE+-]*)\}?$`)
	// nulls is a value of the schema "recursive" with no field set, in either
	// encoding, at any position and in any union.
	nulls = regexp.MustCompile(`^(?:(?:\x02(?:\x02k)?)?[\x00-\x06]?\x00{2,3}|\[?(?:\{"[kfL]":)*\{"f":null,"next":null\}+\]?)$`)
)

// check compares the results of one case. A difference's key is what known
// matches: PANICS, REFUSES, or CHANGES, the operation, the schema's name, the
// input, and the error or the kind of each result. Where a document is a
// number and every string that DecodeJSON now gives for it is that number, the
// key ends in "exact". Where an error or another value replaces a record of nulls,
// it ends in wasNulls. Where the schema has a big-decimal and the release gave a
// string that is no number, or that is in the input as it is, it ends in wasBytes.
// Accepting more is fine, so we only count that.
func (d *diffs) check(op, class, input string, old, cur cur.Result, describe func() string) {
	d.cases++
	if old == cur {
		return
	}
	exact := ""
	if m := number.FindStringSubmatch(input); op == "DecodeJSON" && m != nil && len(m[1]) <= 1<<15 {
		want, ok := new(big.Rat).SetString(m[1])
		got := strs.FindAllStringSubmatch(cur.Out, -1)
		for _, s := range got {
			r, isNumber := new(big.Rat).SetString(s[1])
			ok = ok && isNumber && r.Cmp(want) == 0
		}
		if ok && len(got) > 0 {
			exact = ", exact"
		}
	}
	if len(input) > 30 {
		input = input[:30] + "..."
	}
	key := " " + op + " " + class + " <- " + input + ": "
	switch {
	case cur.Panic && !old.Panic:
		key = "PANICS" + key + cur.Err
	case old.Err == "" && cur.Err != "":
		key = "REFUSES" + key + numbers.ReplaceAllString(cur.Err, "#")
		if strings.HasPrefix(op, "Encode") && nulls.MatchString(old.Out) {
			key += wasNulls
		}
	case old.Err != "" && cur.Err == "":
		d.accepts++
		return
	case old.Err == "":
		key = "CHANGES" + key + "another " + kind(op, class, cur.Out) + exact
		// The nulls are the bytes of a zero time too.
		if strings.HasPrefix(op, "Encode") && strings.HasPrefix(input, "map[") && nulls.MatchString(old.Out) {
			key += wasNulls
		}
		if from, to := kind(op, class, old.Out), kind(op, class, cur.Out); from != to {
			key = strings.Replace(key, "another "+to, from+" => "+to, 1)
		}
	default:
		return
	}
	// Without an error, only a JSON string can have gone to another branch.
	moved := strings.HasPrefix(input, `"`) && !strings.HasSuffix(class, " custom")
	if strings.HasPrefix(op, "Decode") && strings.Contains(class, "big-decimal") && !strings.HasSuffix(key, wasNulls) && (cur.Err != "" || moved) {
		m, in := texts.FindAllStringSubmatch(old.Out, -1), describe()
		if len(m) > 0 && !slices.ContainsFunc(m, func(s []string) bool { return number.MatchString(s[1]) && !strings.Contains(in, s[1]) }) {
			key += wasBytes
		}
	}
	if d.kinds[key] == nil {
		d.kinds[key] = &diff{example: fmt.Sprintf("%.400s\n\t\told: %.200q %.200s\n\t\tnew: %.200q %.200s", describe(), old.Out, old.Err, cur.Out, cur.Err)}
	}
	d.kinds[key].n++
}

// kind is what out is, without its contents: the Go types of a decode, or the
// branch that the first byte or the tag of a union's encoding names.
func kind(op, class, out string) string {
	if branches := strings.Split(class, "|"); op == "Encode" && len(branches) > 1 && out != "" && int(out[0])/2 < len(branches) {
		return branches[out[0]/2]
	}
	if m := tag.FindStringSubmatch(out); op == "EncodeJSON" && m != nil {
		return m[1]
	}
	if strings.HasPrefix(op, "Encode") {
		return "encoding"
	}
	out, _, _ = strings.Cut(out, " rest=")
	return contents.ReplaceAllString(out, "")
}

// both is one schema in both versions.
type both struct {
	text   string
	custom int
	old    *old.Schema
	cur    *cur.Schema
}

func parse(text string, custom int) both {
	return both{text, custom, old.Parse(text, custom), cur.Parse(text, custom)}
}

func wrapSchema(pos, s string) string {
	switch pos {
	case "field":
		return `{"type":"record","name":"Top","fields":[{"name":"f","type":` + s + `}]}`
	case "item":
		return `{"type":"array","items":` + s + `}`
	case "value":
		return `{"type":"map","values":` + s + `}`
	}
	return s
}

// valueNames are the types of the values to encode, and for a time.Duration
// the value, since known has a rule for the ones too long for time-millis.
var valueNames = func() (names []string) {
	for _, v := range cur.Values() {
		name := fmt.Sprintf("%T", v)
		if d, ok := v.(time.Duration); ok {
			name += " " + d.String()
		}
		names = append(names, name)
	}
	return names
}()

// before and after are the JSON around a document at a position.
var (
	before = map[string]string{"field": `{"f":`, "item": `[`, "value": `{"k":`, "middle": `{"a":1,"f":`}
	after  = map[string]string{"field": `}`, "item": `]`, "value": `}`, "middle": `,"z":2}`}
)

func (d *diffs) encode(class string, s both, opt, val int, pos string, typed, asJSON bool) {
	op := "Encode"
	if asJSON {
		op = "EncodeJSON"
	}
	d.check(op, class, valueNames[val], cur.Result(s.old.Encode(opt, val, pos, typed, asJSON)), s.cur.Encode(opt, val, pos, typed, asJSON), func() string {
		return fmt.Sprintf("%s <- %s at %q, typed %v, lib.Opts[%d], lib.Customs[%d]", s.text, cur.Dump(cur.Values()[val]), pos, typed, opt, s.custom)
	})
}

// input is a document or an encoding to decode.
type input struct {
	name string // what known matches
	data []byte
}

// decode decodes in at pos into each target whose index is in `only`, or into
// every target when `only` is nil.
func (d *diffs) decode(class string, s both, opt int, only []int, pos string, in input, asJSON bool) {
	op, data := "Decode", in.data
	switch {
	case asJSON:
		op, data = "DecodeJSON", slices.Concat([]byte(before[pos]), data, []byte(after[pos]))
	case pos == "item":
		data = slices.Concat([]byte{2}, data, []byte{0})
	case pos == "value":
		data = slices.Concat([]byte{2, 2, 'k'}, data, []byte{0})
	case pos == "middle":
		data = slices.Concat([]byte{2}, data, []byte{4})
	}
	// A decode changes what its target points at, so we build new targets for
	// each input.
	olds, curs := old.Targets(), cur.Targets()
	for i := range curs {
		if only != nil && !slices.Contains(only, i) {
			continue
		}
		was, is := cur.Result(s.old.Decode(opt, olds[i], pos, data, asJSON)), s.cur.Decode(opt, curs[i], pos, data, asJSON)
		if asJSON && was.Err == "" && is.Err != "" {
			// {} is a record of nulls, where it is a value at all.
			empty := slices.Concat([]byte(before[pos]), []byte("{}"), []byte(after[pos]))
			if was == cur.Result(s.old.Decode(opt, old.Targets()[i], pos, empty, asJSON)) {
				is.Err += wasNulls
			}
		}
		d.check(op, class, in.name, was, is, func() string {
			return fmt.Sprintf("%s <- %q into %T at %q, lib.Opts[%d], lib.Customs[%d]", s.text, data, cur.Targets()[i], pos, opt, s.custom)
		})
	}
}

func documents(docs ...string) (ins []input) {
	for _, doc := range docs {
		ins = append(ins, input{doc, []byte(doc)})
	}
	return ins
}

// tagged returns documents that name each branch a tagged union can have.
func tagged() (ins []input) {
	for _, tag := range cur.Tags {
		for _, v := range []string{`null`, `1`, `1.255`, `"a"`, `"A"`, `{"f":1}`, `[1]`} {
			ins = append(ins, documents(`{"`+tag+`":`+v+`}`)...)
		}
	}
	return ins
}

// wires returns at most n values encoded with s, and for each, the encoding
// cut short and with a bit changed. It adds random bytes, and counts, sizes,
// and scales at our limits.
func wires(s string, n int) (out []input) {
	h := fnv.New64a()
	h.Write([]byte(s))
	rng := rand.New(rand.NewPCG(h.Sum64(), 0))
	schema := cur.Parse(s, 0)
	for _, i := range rng.Perm(len(valueNames)) {
		if r := schema.Encode(cur.NoOpts, i, "", false, false); r.Err == "" && len(r.Out) < 400 && len(out) < n {
			out = append(out, input{"encoded", []byte(r.Out)})
		}
	}
	for _, in := range slices.Clone(out) {
		if b := in.data; len(b) > 0 {
			flipped := slices.Clone(b)
			flipped[rng.IntN(len(b))] ^= 1 << rng.IntN(8)
			out = append(out, input{"cut short", b[:rng.IntN(len(b))]}, input{"bit changed", flipped})
		}
	}
	for n := range 16 {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(rng.Uint32()) & []byte{15, 255}[rng.IntN(2)]
		}
		out = append(out, input{"random", b})
	}
	for _, v := range []int64{1 << 31, 1<<63 - 1, -1 << 63} {
		out = append(out, input{fmt.Sprint("varint ", v), binary.AppendVarint(nil, v)})
	}
	for _, count := range []int64{4096, 4097, 1 << 40} {
		out = append(out, input{fmt.Sprint("count ", count), append(binary.AppendVarint(nil, count), 0)})
	}
	for _, scale := range []int64{-2, 16384, 16385, 1 << 40} {
		b := binary.AppendVarint([]byte{2, 5}, scale)
		out = append(out, input{fmt.Sprint("scale ", scale), append(binary.AppendVarint(nil, int64(len(b))), b...)})
	}
	return append(out, input{"varint, padded", []byte{0x80, 0x00}}, input{"varint, 10 bytes", []byte("\xff\xff\xff\xff\xff\xff\xff\xff\xff\x7f")})
}

func main() {
	var singles, pairs []schema
	for _, t := range types {
		singles = append(singles, t, schema{"null|" + t.name, `["null",` + t.json + `]`, "null"}, schema{t.name + "|null", `[` + t.json + `,"null"]`, t.def})
		for _, u := range types {
			pairs = append(pairs, schema{name: t.name + "|" + u.name, json: `[` + t.json + `,` + u.json + `]`}, schema{name: "null|" + t.name + "|" + u.name, json: `["null",` + t.json + `,` + u.json + `]`})
		}
	}
	// few are the targets of a decode with an option, a custom type, a
	// resolution, or a union of two types, and fewer those of a document
	// through a resolution.
	var few []int
	for i, t := range cur.Targets() {
		switch fmt.Sprintf("%T", t) {
		case "*interface {}", "*int64", "*string", "**big.Rat", "*int32", "*float64", "*[]uint8", "*time.Time", "*json.Number", "*map[string]interface {}", "*[]interface {}":
			few = append(few, i)
		}
	}
	fewer := few[:4]
	plain, named := documents(docs...), tagged()
	var jobs []func(*diffs)
	// add adds a job for a schema that either version parses.
	add := func(s schema, f func(*diffs)) {
		jobs = append(jobs, func(d *diffs) {
			p := parse(s.json, 0)
			was, is := cur.Result(p.old.Canonical()), p.cur.Canonical()
			d.check("Parse", s.name, "schema", was, is, func() string { return s.json })
			if was.Err == "" || is.Err == "" {
				f(d)
			}
		})
	}
	for _, s := range singles {
		for _, pos := range []string{"", "field", "item", "value"} {
			add(s, func(d *diffs) {
				w := parse(wrapSchema(pos, s.json), 0)
				for v := range valueNames {
					for _, typed := range []bool{false, true} {
						d.encode(s.name, w, cur.NoOpts, v, pos, typed, false)
						for opt := range cur.Opts {
							d.encode(s.name, w, opt, v, pos, typed, true)
						}
					}
				}
				for _, asJSON := range []bool{false, true} {
					ins := wires(s.json, 30)
					if asJSON {
						ins = slices.Concat(plain, named)
					}
					for _, in := range ins {
						d.decode(s.name, w, cur.NoOpts, nil, pos, in, asJSON)
						for opt := 1; opt < len(cur.Opts); opt++ {
							d.decode(s.name, w, opt, few, pos, in, asJSON)
						}
					}
				}
			})
		}
		// The cases for custom types, and for a field that has a default, that
		// the target lacks, or that one schema of a resolution lacks.
		add(s, func(d *diffs) {
			for custom := 1; custom < len(cur.Customs); custom++ {
				c := parse(s.json, custom)
				for v := range cur.Plain {
					d.encode(s.name+" custom", c, cur.NoOpts, v, "", false, false)
					d.encode(s.name+" custom", c, cur.NoOpts, v, "", false, true)
				}
				for _, in := range plain {
					d.decode(s.name+" custom", c, cur.NoOpts, few, "", in, true)
				}
				for _, in := range wires(s.json, 12) {
					d.decode(s.name+" custom", c, cur.NoOpts, few, "", in, false)
				}
			}
			top := func(fields string) string { return `{"type":"record","name":"Top","fields":[` + fields + `]}` }
			const a, z = `{"name":"a","type":"int"}`, `{"name":"z","type":"int"}`
			all := top(a + `,{"name":"f","type":` + s.json + `},` + z)
			withDefault := top(a + `,{"name":"f","type":` + s.json + `,"default":` + s.def + `}`)
			skipped, dropped := parse(all, 0), parse(all+" => "+top(z+","+a), 0)
			filled, resolved := parse(withDefault, 0), parse(top(a)+" => "+withDefault, 0)
			for _, opt := range []int{cur.NoOpts, cur.Tagged, cur.SkipUnknown, cur.RejectUnknownKeys} {
				for _, to := range []both{skipped, dropped} {
					for _, in := range plain {
						d.decode(s.name+" skipped", to, opt, nil, "middle", in, true)
					}
					for _, in := range wires(s.json, 30) {
						d.decode(s.name+" skipped", to, opt, nil, "middle", in, false)
					}
				}
				d.decode(s.name+" default", filled, opt, nil, "", input{"no field", []byte(`{"a":1}`)}, true)
				d.decode(s.name+" default", resolved, opt, nil, "", input{"no field", []byte(`{"a":1}`)}, true)
				d.decode(s.name+" default", resolved, opt, nil, "", input{"no field", []byte{2}}, false)
				for v := range valueNames {
					d.encode(s.name+" default", filled, opt, v, "", false, false)
					d.encode(s.name+" default", filled, opt, v, "", false, true)
				}
			}
		})
		for _, r := range singles {
			name := s.name + " => " + r.name
			add(schema{name: name, json: s.json + " => " + r.json}, func(d *diffs) {
				to := parse(s.json+" => "+r.json, 0)
				for _, in := range wires(s.json, 8) {
					d.decode(name, to, cur.NoOpts, few, "", in, false)
				}
				for _, in := range plain {
					d.decode(name, to, cur.NoOpts, fewer, "", in, true)
				}
			})
		}
	}
	for _, s := range pairs {
		add(s, func(d *diffs) {
			for _, pos := range []string{"", "field"} {
				w := parse(wrapSchema(pos, s.json), 0)
				for v := range valueNames {
					for _, typed := range []bool{false, true} {
						d.encode(s.name, w, cur.NoOpts, v, pos, typed, false)
						d.encode(s.name, w, cur.TaggedLogical, v, pos, typed, true)
					}
				}
				for _, in := range slices.Concat(plain, named) {
					d.decode(s.name, w, cur.NoOpts, few, pos, in, true)
				}
				for _, in := range wires(s.json, 8) {
					d.decode(s.name, w, cur.NoOpts, few, pos, in, false)
				}
			}
		})
	}

	all, work := diffs{kinds: map[string]*diff{}}, make(chan func(*diffs))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for job := range work {
				d := diffs{kinds: map[string]*diff{}}
				job(&d)
				mu.Lock()
				all.cases, all.accepts = all.cases+d.cases, all.accepts+d.accepts
				for k, v := range d.kinds {
					if all.kinds[k] == nil {
						all.kinds[k] = &diff{example: v.example}
					}
					all.kinds[k].n += v.n
				}
				mu.Unlock()
			}
		})
	}
	for _, job := range jobs {
		work <- job
	}
	close(work)
	wg.Wait()
	report(os.Args[1], all)
}

// report lists the kinds of difference that known does not explain, at most
// 40, and the entries of known for the release that explain nothing. It exits
// 1 if it lists any, or if no case ran.
func report(release string, all diffs) {
	keys := slices.Sorted(maps.Keys(all.kinds))
	slices.Reverse(keys) // REFUSES first
	used := map[int]int{}
	unexplained, unused := 0, 0
	for _, k := range keys {
		i := slices.IndexFunc(known, func(e explained) bool { return e.release == release && e.differs.MatchString(k) })
		if i >= 0 {
			used[i] += all.kinds[k].n
		} else if unexplained++; unexplained <= 40 {
			fmt.Printf("%s (%d cases)\n\t%s\n", k, all.kinds[k].n, all.kinds[k].example)
		}
	}
	for i, e := range known {
		if e.release == release && used[i] == 0 {
			unused++
			fmt.Printf("known has an entry that explains nothing: %s\n", e.differs)
		} else if e.release == release {
			fmt.Printf("%d cases differ: %s\n", used[i], e.why)
		}
	}
	fmt.Printf("%d cases compared with %s, %d accepted that it refuses, %d kinds of difference that known does not explain\n", all.cases, release, all.accepts, unexplained)
	if unexplained > 0 || unused > 0 || all.cases == 0 {
		os.Exit(1)
	}
}
