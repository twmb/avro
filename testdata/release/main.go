// This program gives the same schemas, values, and documents to the last
// release and to this tree, and lists every difference that known does not
// explain. TestDifferentialRelease builds it, with the two copies of lib.
package main

import (
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"os"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	cur "compare/cur"
	old "compare/old"
)

type schema struct {
	name, json string
	def        string // a default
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

// diff is one kind of difference.
type diff struct {
	n       int
	example string
}

type diffs map[string]*diff

var (
	cases, accepts atomic.Int64
	numbers        = regexp.MustCompile(`"(?:[^"\\]|\\.)*"|-?\d+(?:\.\d+)?(?:e[+-]?\d+)?`)
	contents       = regexp.MustCompile(`\((?:"(?:[^"\\]|\\.)*"|[^()"]*)\)`)
	tag            = regexp.MustCompile(`^(?:\{"f":)?\{"([^"]+)":`)
)

// check compares the results of one case. A difference's key is what known
// matches: what differs, the operation, the schemas, the input, and the error
// or what the result went from and to. Accepting more is fine, so we only count
// that.
func (d diffs) check(op, class, input string, old, cur cur.Result, describe func() string) {
	cases.Add(1)
	if old == cur {
		return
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
	case old.Err != "" && cur.Err == "":
		accepts.Add(1)
		return
	case old.Err == "" && !sameMap(op, class, old.Out, cur.Out):
		key = "CHANGES" + key + "another " + kind(op, class, cur.Out)
		if from, to := kind(op, class, old.Out), kind(op, class, cur.Out); from != to {
			key = strings.Replace(key, "another "+to, from+" => "+to, 1)
		}
	default:
		return
	}
	if d[key] == nil {
		d[key] = &diff{example: fmt.Sprintf("%.400s\n\t\told: %.200q %.200s\n\t\tnew: %.200q %.200s", describe(), old.Out, old.Err, cur.Out, cur.Err)}
	}
	d[key].n++
}

// sameMap reports whether two encodings differ only in the order of a Go map.
func sameMap(op, class, a, b string) bool {
	sorted := func(s string) string { b := []byte(s); slices.Sort(b); return string(b) }
	return strings.HasPrefix(op, "Encode") && strings.Contains(class, "map") && sorted(a) == sorted(b)
}

// kind is what out is, without its contents: the Go types of a decode, or the
// branch that an encoding of a union is for.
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

// valueTypes are the types of the values to encode.
var valueTypes = func() (names []string) {
	for _, v := range cur.Values() {
		names = append(names, fmt.Sprintf("%T", v))
	}
	return names
}()

// before and after are the JSON around a document at a position.
var (
	before = map[string]string{"field": `{"f":`, "item": `[`, "value": `{"k":`, "middle": `{"a":1,"f":`}
	after  = map[string]string{"field": `}`, "item": `]`, "value": `}`, "middle": `,"z":2}`}
)

func encode(d diffs, class, s string, custom, opt, val int, pos string, typed, asJSON bool) {
	op := "Encode"
	if asJSON {
		op = "EncodeJSON"
	}
	d.check(op, class, valueTypes[val], cur.Result(old.Encode(s, custom, opt, val, pos, typed, asJSON)), cur.Encode(s, custom, opt, val, pos, typed, asJSON), func() string {
		return fmt.Sprintf("%s <- %s at %q, typed %v, options %d, custom types %d", s, cur.Dump(cur.Values()[val]), pos, typed, opt, custom)
	})
}

// decode decodes data at pos into the targets that only has, or into them all.
func decode(d diffs, class, s string, custom, opt int, only []int, pos string, data []byte, asJSON bool) {
	op, input, wrapped := "Decode", "bytes", data
	switch {
	case asJSON:
		op, input, wrapped = "DecodeJSON", string(data), slices.Concat([]byte(before[pos]), data, []byte(after[pos]))
	case pos == "item":
		wrapped = slices.Concat([]byte{2}, data, []byte{0})
	case pos == "value":
		wrapped = slices.Concat([]byte{2, 2, 'k'}, data, []byte{0})
	}
	// A decode changes what its target points at, so each gets new ones.
	olds, curs := old.Targets(), cur.Targets()
	for i := range curs {
		if only != nil && !slices.Contains(only, i) {
			continue
		}
		d.check(op, class, input, cur.Result(old.Decode(s, custom, opt, olds, i, pos, wrapped, asJSON)), cur.Decode(s, custom, opt, curs, i, pos, wrapped, asJSON), func() string {
			return fmt.Sprintf("%s <- %q into %T at %q, options %d, custom types %d", s, wrapped, cur.Targets()[i], pos, opt, custom)
		})
	}
}

// wires returns at most n encodings of s, and for each, one cut short and one
// with a bit changed. It adds random bytes, and counts and sizes at our limits.
func wires(s string, n int) (out [][]byte) {
	h := fnv.New64a()
	h.Write([]byte(s))
	rng := rand.New(rand.NewPCG(h.Sum64(), 0))
	for _, i := range rng.Perm(len(valueTypes)) {
		if r := cur.Encode(s, 0, 0, i, "", false, false); r.Err == "" && len(r.Out) < 400 && len(out) < n {
			out = append(out, []byte(r.Out))
		}
	}
	for _, b := range slices.Clone(out) {
		if len(b) > 0 {
			flipped := slices.Clone(b)
			flipped[rng.IntN(len(b))] ^= 1 << rng.IntN(8)
			out = append(out, b[:rng.IntN(len(b))], flipped)
		}
	}
	for n := range 16 {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(rng.Uint32()) & []byte{15, 255}[rng.IntN(2)]
		}
		out = append(out, b)
	}
	for _, v := range []int64{1 << 31, 1<<63 - 1, -1 << 63} {
		out = append(out, binary.AppendVarint(nil, v))
	}
	for _, count := range []int64{4096, 4097, 1 << 40} {
		out = append(out, append(binary.AppendVarint(nil, count), 0))
	}
	for _, scale := range []int64{-2, 16384, 16385, 1 << 40} {
		b := binary.AppendVarint([]byte{2, 5}, scale)
		out = append(out, append(binary.AppendVarint(nil, int64(len(b))), b...))
	}
	return append(out, []byte{0x80, 0x00}, []byte("\xff\xff\xff\xff\xff\xff\xff\xff\xff\x7f"))
}

func main() {
	var singles, pairs, jobs = []schema{}, []schema{}, []func(diffs){}
	for _, t := range types {
		singles = append(singles, t, schema{name: "null|" + t.name, json: `["null",` + t.json + `]`}, schema{name: t.name + "|null", json: `[` + t.json + `,"null"]`})
		for _, u := range types {
			pairs = append(pairs, schema{name: t.name + "|" + u.name, json: `[` + t.json + `,` + u.json + `]`}, schema{name: "null|" + t.name + "|" + u.name, json: `["null",` + t.json + `,` + u.json + `]`})
		}
	}
	nvals := len(valueTypes)
	tagged := nvals - 13*len(cur.Tags) // the first value that is a tagged union
	var few []int                      // the targets for the suites with many schemas
	for i, t := range cur.Targets() {
		switch fmt.Sprintf("%T", t) {
		case "*interface {}", "*int64", "*int32", "*float64", "*string", "*[]uint8", "*time.Time", "**big.Rat", "*json.Number", "*map[string]interface {}", "*[]interface {}":
			few = append(few, i)
		}
	}
	add := func(s schema, f func(diffs)) {
		jobs = append(jobs, func(d diffs) {
			was, is := cur.Result(old.Parse(s.json)), cur.Parse(s.json)
			d.check("Parse", s.name, "schema", was, is, func() string { return s.json })
			if was.Err == "" || is.Err == "" {
				f(d)
			}
		})
	}
	for _, s := range singles {
		for _, pos := range []string{"", "field", "item", "value"} {
			add(s, func(d diffs) {
				w := wrapSchema(pos, s.json)
				for v := range nvals {
					for _, typed := range []bool{false, true} {
						encode(d, s.name, w, 0, 0, v, pos, typed, false)
						for opt := range cur.Opts {
							encode(d, s.name, w, 0, opt, v, pos, typed, true)
						}
					}
				}
				for _, asJSON := range []bool{false, true} {
					var data [][]byte
					if asJSON {
						for _, doc := range docs {
							data = append(data, []byte(doc))
						}
						for _, tag := range cur.Tags {
							for _, v := range []string{`null`, `1`, `1.255`, `"a"`, `"A"`, `{"f":1}`, `[1]`} {
								data = append(data, []byte(`{"`+tag+`":`+v+`}`))
							}
						}
					} else {
						data = wires(s.json, 30)
					}
					for _, b := range data {
						decode(d, s.name, w, 0, 0, nil, pos, b, asJSON)
						for opt := 1; opt < len(cur.Opts); opt++ {
							decode(d, s.name, w, 0, opt, few, pos, b, asJSON)
						}
					}
				}
			})
		}
		// Custom types, and a field that has a default, that the target lacks,
		// or that one side of a resolution lacks.
		add(s, func(d diffs) {
			for custom := 1; custom < len(cur.Customs); custom++ {
				for v := range tagged {
					encode(d, s.name+" custom", s.json, custom, 0, v, "", false, false)
					encode(d, s.name+" custom", s.json, custom, 0, v, "", false, true)
				}
				for _, doc := range docs {
					decode(d, s.name+" custom", s.json, custom, 0, few, "", []byte(doc), true)
				}
				for _, b := range wires(s.json, 12) {
					decode(d, s.name+" custom", s.json, custom, 0, few, "", b, false)
				}
			}
			top := func(fields string) string { return `{"type":"record","name":"Top","fields":[` + fields + `]}` }
			const a, z = `{"name":"a","type":"int"}`, `{"name":"z","type":"int"}`
			all := top(a + `,{"name":"f","type":` + s.json + `},` + z)
			for _, opt := range []int{0, 1, 4} {
				for _, to := range []string{all, all + " => " + top(z+","+a)} {
					for _, doc := range docs {
						decode(d, s.name+" skipped", to, 0, opt, nil, "middle", []byte(doc), true)
					}
					for _, b := range wires(s.json, 30) {
						decode(d, s.name+" skipped", to, 0, opt, nil, "", slices.Concat([]byte{2}, b, []byte{4}), false)
					}
				}
				if s.def == "" {
					continue
				}
				withDefault := top(a + `,{"name":"f","type":` + s.json + `,"default":` + s.def + `}`)
				decode(d, s.name+" default", withDefault, 0, opt, nil, "", []byte(`{"a":1}`), true)
				decode(d, s.name+" default", top(a)+" => "+withDefault, 0, opt, nil, "", []byte(`{"a":1}`), true)
				decode(d, s.name+" default", top(a)+" => "+withDefault, 0, opt, nil, "", []byte{2}, false)
				for v := range nvals {
					encode(d, s.name+" default", withDefault, 0, opt, v, "", false, false)
					encode(d, s.name+" default", withDefault, 0, opt, v, "", false, true)
				}
			}
		})
		for _, r := range singles {
			add(schema{name: s.name + " => " + r.name, json: s.json + " => " + r.json}, func(d diffs) {
				for _, b := range wires(s.json, 8) {
					decode(d, s.name+" => "+r.name, s.json+" => "+r.json, 0, 0, few, "", b, false)
				}
				for _, doc := range docs {
					decode(d, s.name+" => "+r.name, s.json+" => "+r.json, 0, 0, few[:4], "", []byte(doc), true)
				}
			})
		}
	}
	for _, s := range pairs {
		add(s, func(d diffs) {
			for _, pos := range []string{"", "field"} {
				w := wrapSchema(pos, s.json)
				for v := range nvals {
					for _, typed := range []bool{false, true} {
						encode(d, s.name, w, 0, 0, v, pos, typed, false)
						encode(d, s.name, w, 0, 2, v, pos, typed, true)
					}
				}
				for _, doc := range docs {
					decode(d, s.name, w, 0, 0, few, pos, []byte(doc), true)
				}
				for _, b := range wires(s.json, 8) {
					decode(d, s.name, w, 0, 0, few, pos, b, false)
				}
			}
		})
	}

	all, work := diffs{}, make(chan func(diffs))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for job := range work {
				d := diffs{}
				job(d)
				mu.Lock()
				for k, v := range d {
					if all[k] == nil {
						all[k] = &diff{example: v.example}
					}
					all[k].n += v.n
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

// report lists the differences that known does not explain, and the entries of
// known for this release that explain nothing, and fails if it lists any.
func report(release string, all diffs) {
	var keys []string
	for k := range all {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	slices.Reverse(keys) // what it refuses first
	used := map[int]int{}
	unexplained, unused := 0, 0
	for _, k := range keys {
		i := slices.IndexFunc(known, func(e explained) bool { return e.release == release && e.differs.MatchString(k) })
		if i >= 0 {
			used[i] += all[k].n
		} else if unexplained++; unexplained <= 40 {
			fmt.Printf("%s (%d cases)\n\t%s\n", k, all[k].n, all[k].example)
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
	fmt.Printf("%d cases compared with %s, %d accepted that it refuses, %d kinds of difference that known does not explain\n", cases.Load(), release, accepts.Load(), unexplained)
	if unexplained > 0 || unused > 0 || cases.Load() == 0 {
		os.Exit(1)
	}
}
