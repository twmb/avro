package avro

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"
)

// ---------------------------------------------------------------------
// The oracle: encoding/json, executed rather than restated.
//
// Every twin below is the code the corresponding production site ran before
// one decoder replaced five hand-spelled ones. We keep them here, and only
// here, so the matrix compares against a reference outside this package. The
// alternative is comparing against whatever the decoder currently does.
// ---------------------------------------------------------------------

func oracleDecodeLenient(schema string) (any, error) {
	v, _, err := oracleDecodeLenientOffset(schema)
	return v, err
}

// oracleDecodeLenientOffset also reports where the stdlib decoder stopped. That
// gives the consumed count the shared decoder returns an independent answer to
// check against, rather than leaving it merely self-consistent.
func oracleDecodeLenientOffset(schema string) (any, int, error) {
	dec := json.NewDecoder(strings.NewReader(schema))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, 0, err
	}
	return v, int(dec.InputOffset()), nil
}

func oracleDecodeStrict(schema string) (any, error) {
	dec := json.NewDecoder(strings.NewReader(schema))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var tail json.RawMessage
	if err := dec.Decode(&tail); !errors.Is(err, io.EOF) {
		return nil, errors.New("invalid schema: unexpected trailing content")
	}
	return v, nil
}

// oracleParseSchemaTree is parseSchemaTree with the stdlib decode.
func oracleParseSchemaTree(schema string) (*aschema, error) {
	v, err := oracleDecodeStrict(schema)
	if err != nil {
		return nil, boundJSONErrorEcho(err)
	}
	var s aschema
	if err := aschemaFromAny(v, &s, nil); err != nil {
		return nil, err
	}
	return &s, nil
}

// oracleUnmarshalAny is unmarshalAnyPreservePrecision with the stdlib decode.
func oracleUnmarshalAny(raw string) (any, error) {
	v, err := oracleDecodeStrict(raw)
	if err != nil {
		return nil, err
	}
	return normalizeJSONValue(v), nil
}

// oracleCacheNormalize is SchemaCache.Parse's input normalization with the
// stdlib decode: re-marshal only when the input is exactly one JSON value.
func oracleCacheNormalize(schema string) string {
	v, err := oracleDecodeStrict(schema)
	if err != nil {
		return schema
	}
	normalized, err := json.Marshal(v)
	if err != nil {
		return schema
	}
	return string(normalized)
}

// oracleTagDefault is the struct-tag default read, built on the stdlib decode.
//
// Unlike the other twins here it is NOT a copy of what the site used to do.
// This is the one site whose behavior changed. It used to ask
// json.Decoder.More whether anything followed, and More answers `c != ']' &&
// c != '}'`, so it called `42]` a complete value and discarded the bracket.
// A twin copying that would assert the behavior the change removed.
//
// So we state the rule independently on this side: decode one value, then
// require the rest of the text to be whitespace, using the decoder's own
// offset accounting (InputOffset) rather than the consumed count the
// implementation computes. That keeps the oracle answerable from stdlib alone,
// and it still crosses the arithmetic the implementation uses to find the same
// boundary. JSON nested past the decoder's limit is refused rather than taken
// as text, as stdlib's depth error says.
func oracleTagDefault(raw string) (any, error) {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		if strings.Contains(err.Error(), "exceeded max depth") {
			return nil, err
		}
		return raw, nil
	}
	for _, c := range raw[dec.InputOffset():] {
		switch c {
		case ' ', '\t', '\n', '\r':
		default:
			return raw, nil
		}
	}
	return v, nil
}

// ---------------------------------------------------------------------
// The corpus: the input axis.
// ---------------------------------------------------------------------

// decodeCell is one schema-text input plus the class it belongs to. The class
// is what the liveness floor counts. An axis that stops being generated reds
// instead of quietly emptying.
type decodeCell struct {
	name  string
	class string
	in    string
}

// decodeCorpus spans the input axis: every JSON shape a schema can be written
// in, crossed with the boundaries where a decoder can silently differ from the
// stdlib one it replaced. The number rows matter most; see [decodeSchemaAny]
// for the two silent failures a resolving decoder causes.
var decodeCorpus = func() []decodeCell {
	cells := []decodeCell{
		// Numbers: syntax forms whose literal must survive the decode.
		{"int", "number", `{"type":"int","p":42}`},
		{"negative-zero-integer", "number", `{"type":"int","p":-0}`},
		{"negative-zero-float", "number", `{"type":"int","p":-0.0}`},
		{"exact-integer-exponent", "number", `{"type":"int","p":1.0e3}`},
		{"fractional", "number", `{"type":"int","p":1.5}`},
		{"exponent-plus", "number", `{"type":"int","p":1E+2}`},
		{"exponent-minus", "number", `{"type":"int","p":1e-2}`},
		{"beyond-int64", "number", `{"type":"int","p":123456789012345678901234567890}`},
		{"at-int64-edge", "number", `{"type":"int","p":9007199254740993}`},
		{"overflow-to-inf", "number", `{"type":"int","p":1e1000}`},
		{"zero", "number", `{"type":"int","p":0}`},
		{"negative", "number", `{"type":"int","p":-17}`},

		// Strings: escapes and the byte sequences a decode must repair.
		{"plain", "string", `{"type":"int","p":"plain"}`},
		{"escapes", "string", `{"type":"int","p":"a\tb\nc\"d\\e\/f"}`},
		{"unicode-escape", "string", `{"type":"int","p":"\u00e9"}`},
		{"surrogate-pair", "string", `{"type":"int","p":"\ud83d\ude00"}`},
		{"unpaired-surrogate", "string", `{"type":"int","p":"\ud800"}`},
		{"unpaired-surrogate-then-text", "string", `{"type":"int","p":"\ud800x"}`},
		{"literal-multibyte", "string", "{\"type\":\"int\",\"p\":\"\u00e9\u4e2d\"}"},
		{"empty", "string", `{"type":"int","p":""}`},
		{"key-with-escape", "string", `{"type":"int","abc":1}`},

		// Containers.
		{"empty-object", "container", `{"type":"int","p":{}}`},
		{"empty-array", "container", `{"type":"int","p":[]}`},
		{"nested", "container", `{"type":"int","p":{"a":[1,{"b":[2]}]}}`},
		{"duplicate-keys", "container", `{"type":"int","p":1,"p":2}`},
		{"union", "container", `["null","int"]`},
		{"record", "container", `{"type":"record","name":"R","doc":"d","fields":[{"name":"a","type":"int"}]}`},

		// Bare literals.
		{"true", "literal", `{"type":"int","p":true}`},
		{"false", "literal", `{"type":"int","p":false}`},
		{"null", "literal", `{"type":"int","p":null}`},
		{"bare-primitive", "literal", `"string"`},

		// Whitespace placement.
		{"leading-space", "space", "  \t\n\r" + `{"type":"int"}`},
		{"trailing-space", "space", `{"type":"int"}` + "  \t\n\r"},
		{"interior-space", "space", `{ "type" : "int" , "p" : [ 1 , 2 ] }`},

		// Trailing content: the rule the strict callers own.
		{"second-value", "trailing", `{"type":"int"} {"type":"long"}`},
		{"trailing-garbage", "trailing", `{"type":"int"} oops`},
		{"digit-run", "trailing", `00`},
		{"trailing-comma-object", "trailing", `{"type":"int",}`},

		// Malformed: the accept/reject boundary itself.
		{"unterminated-string", "malformed", `{"type":"int","p":"abc}`},
		{"unterminated-object", "malformed", `{"type":"int"`},
		{"leading-zero", "malformed", `{"type":"int","p":01}`},
		{"bare-nan", "malformed", `{"type":"int","p":NaN}`},
		{"bare-infinity", "malformed", `{"type":"int","p":Infinity}`},
		{"lone-minus", "malformed", `{"type":"int","p":-}`},
		{"dot-no-digit", "malformed", `{"type":"int","p":1.}`},
		{"exponent-no-digit", "malformed", `{"type":"int","p":1e}`},
		{"single-quotes", "malformed", `{'type':'int'}`},
		{"empty-input", "malformed", ``},
		{"only-space", "malformed", `   `},
		{"bad-escape", "malformed", `{"type":"int","p":"\q"}`},
		{"raw-control-char", "malformed", "{\"type\":\"int\",\"p\":\"a\x01b\"}"},
	}
	// Raw invalid UTF-8. A decode repairs it one replacement rune per byte
	// rather than per run, a distinction no escape can express, so we build
	// it here rather than writing it as a literal.
	cells = append(cells,
		decodeCell{"invalid-utf8-single", "string", "{\"type\":\"int\",\"p\":\"\xa8\"}"},
		decodeCell{"invalid-utf8-run", "string", "{\"type\":\"int\",\"p\":\"\xa8\xa8\xa8\"}"},
		decodeCell{"invalid-utf8-between-valid", "string", "{\"type\":\"int\",\"p\":\"a\xa8\u00e9\"}"},
		decodeCell{"invalid-utf8-in-key", "string", "{\"type\":\"int\",\"\xa8\":1}"},
		decodeCell{"truncated-utf8", "string", "{\"type\":\"int\",\"p\":\"\xe4\xb8\"}"},
		// An escape before the invalid byte takes the decode's copying path.
		decodeCell{"invalid-utf8-after-escape", "string", "{\"type\":\"int\",\"p\":\"\\t\xa8\"}"},
	)
	// The nesting boundary, which no mutation-driven corpus reaches: the
	// decoder accepts exactly the depth the stdlib decoder accepted.
	//
	// The innermost value is an axis of its own, not a detail. An empty
	// innermost container agrees with the stdlib decode whatever the bound is
	// charged per, value or container, because there is no leaf to spend the
	// last unit on. Only a *non-empty* innermost separates the two, so a
	// ladder of empty containers can run at every depth and still measure
	// nothing about which rule the decoder implements.
	for _, n := range []int{2, 9999, 10000, 10001, 10002} {
		for _, inner := range []struct{ name, body string }{
			{"empty", ""},
			{"number", "1"},
			{"string", `"x"`},
			{"object", `{"a":1}`},
		} {
			cells = append(cells,
				decodeCell{
					name:  fmt.Sprintf("nesting-array-%d-%s", n, inner.name),
					class: "depth",
					in:    strings.Repeat("[", n) + inner.body + strings.Repeat("]", n),
				},
				decodeCell{
					name:  fmt.Sprintf("nesting-object-%d-%s", n, inner.name),
					class: "depth",
					in:    strings.Repeat(`{"a":`, n) + cmp.Or(inner.body, "{}") + strings.Repeat("}", n),
				})
		}
	}
	return cells
}()

// ---------------------------------------------------------------------
// The matrix: input class x call site.
// ---------------------------------------------------------------------

// decodeSite is one production caller of the shared decoder, paired with the
// stdlib twin of what that caller used to do. The site axis is what makes the
// matrix a class net rather than a decoder net. Every caller re-enters the
// decoder's contract, and a caller with no cell is a route on which we prove
// nothing. [TestCensus_SchemaJSONDecodeCallSites] keeps this list equal to the
// set the source actually contains.
type decodeSite struct {
	name string
	// run returns a comparable rendering of the site's output, or an error.
	// Rendering rather than the value itself, because two sites hand back
	// unexported trees that only compare usefully as a whole.
	run    func(in string) (any, error)
	oracle func(in string) (any, error)
}

var decodeSites = []decodeSite{
	{
		name:   "decodeSchemaAnyStrict",
		run:    func(in string) (any, error) { return decodeSchemaAnyStrict(in) },
		oracle: func(in string) (any, error) { return oracleDecodeStrict(in) },
	},
	{
		name:   "parseSchemaTree",
		run:    func(in string) (any, error) { return parseSchemaTree(in) },
		oracle: func(in string) (any, error) { return oracleParseSchemaTree(in) },
	},
	{
		name:   "unmarshalAnyPreservePrecision",
		run:    func(in string) (any, error) { return unmarshalAnyPreservePrecision(in) },
		oracle: func(in string) (any, error) { return oracleUnmarshalAny(in) },
	},
	{
		name: "unmarshalDefault",
		// Never fails by contract: it re-reads bytes an earlier decode
		// already accepted. Feeding it the whole corpus asks more of
		// it than production does, which is the point. A decoder that
		// diverges on malformed input diverges on valid input too.
		run:    func(in string) (any, error) { return unmarshalDefault(json.RawMessage(in)), nil },
		oracle: func(in string) (any, error) { v, _ := oracleDecodeLenient(in); return v, nil },
	},
	{
		name:   "SchemaCache.Parse normalization",
		run:    func(in string) (any, error) { return cacheNormalizeSchema(in), nil },
		oracle: func(in string) (any, error) { return oracleCacheNormalize(in), nil },
	},
	{
		name:   "SchemaFor struct-tag default",
		run:    func(in string) (any, error) { return tagDefaultValue(in) },
		oracle: func(in string) (any, error) { return oracleTagDefault(in) },
	},
}

// TestMatrix_SchemaJSONDecodeCallSiteParity crosses every schema-text input
// class with every caller of the shared decoder. Each caller must land exactly
// where the stdlib decode it replaced landed: same value, same accept/reject
// verdict.
//
// The oracle is encoding/json, executed here rather than described, so no cell
// passes by agreeing with the decoder about something they are both wrong
// about. The site axis is the one the mechanism turns on. We prove a single
// decoder serving six callers on the callers, not on itself.
func TestMatrix_SchemaJSONDecodeCallSiteParity(t *testing.T) {
	t.Parallel()
	classSeen := map[string]int{}
	siteSeen := map[string]int{}
	for _, cell := range decodeCorpus {
		for _, site := range decodeSites {
			t.Run(cell.class+"/"+cell.name+"/"+site.name, func(t *testing.T) {
				classSeen[cell.class]++
				siteSeen[site.name]++
				want, wantErr := site.oracle(cell.in)
				got, gotErr := site.run(cell.in)
				if (wantErr == nil) != (gotErr == nil) {
					t.Fatalf("accept/reject differs: stdlib err=%v, shared err=%v\n  input %q", wantErr, gotErr, cell.in)
				}
				if wantErr != nil {
					return
				}
				if !reflect.DeepEqual(want, got) {
					t.Fatalf("value differs for %q\n  stdlib %#v\n  shared %#v", cell.in, want, got)
				}
			})
		}
	}
	// A generated axis proves nothing until it is realized. Both axes carry
	// a floor so an arm that stops being produced reds here rather than
	// leaving the matrix looking crossed.
	for _, class := range []string{"number", "string", "container", "literal", "space", "trailing", "malformed", "depth"} {
		if classSeen[class] < len(decodeSites) {
			t.Errorf("input class %q ran %d cells, expected at least one per site (%d)", class, classSeen[class], len(decodeSites))
		}
	}
	for _, site := range decodeSites {
		if siteSeen[site.name] != len(decodeCorpus) {
			t.Errorf("site %q ran %d cells, expected %d", site.name, siteSeen[site.name], len(decodeCorpus))
		}
	}
}

// TestInvariant_SchemaDecodeNumbersStayLiteral pins the property the parse path
// depends on: every number the shared decoder emits is the author's literal,
// byte for byte. Answered from the input rather than from a sibling decoder.
//
// The parity matrix would also red if a number were resolved here, but only for
// as long as its twin stays stdlib. So we state the rule with no second
// implementation to agree with, because the two failures it prevents are
// silent. A re-marshal of a resolved "-0" loses the sign a float default
// encodes. A re-marshal of a resolved long literal is short enough to walk past
// the length cap that refuses the literal. Both produce wrong bytes and no
// error, so the guard has to be one nothing can quietly co-edit.
func TestInvariant_SchemaDecodeNumbersStayLiteral(t *testing.T) {
	literals := []string{
		"0", "-0", "-0.0", "1", "-17", "1.5", "1e3", "1.0e3", "1E+2", "1e-2",
		"9007199254740993", "123456789012345678901234567890", "1e1000",
		"1." + strings.Repeat("0", 1021) + "e3",
		"1." + strings.Repeat("0", 1020) + "e3",
	}
	for _, lit := range literals {
		t.Run(lit[:min(len(lit), 24)], func(t *testing.T) {
			v, err := decodeSchemaAnyStrict(`{"p":` + lit + `,"a":[` + lit + `]}`)
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			m := v.(map[string]any)
			for path, got := range map[string]any{
				"object member": m["p"],
				"array element": m["a"].([]any)[0],
			} {
				n, ok := got.(json.Number)
				if !ok {
					t.Fatalf("%s: decoder resolved the number to %T(%v); it must stay the literal, or a re-marshal writes a different number than the author did", path, got, got)
				}
				if string(n) != lit {
					t.Fatalf("%s: literal changed: wrote %q, decoder returned %q", path, lit, string(n))
				}
			}
		})
	}
}

// ---------------------------------------------------------------------
// The call-site guard.
// ---------------------------------------------------------------------

// sharedDecoderEntryPoints are the decoder's exported-to-the-package entry
// points. A call to either is a site whose behavior the matrix owes a cell.
var sharedDecoderEntryPoints = map[string]bool{
	"decodeSchemaAny":       true,
	"decodeSchemaAnyStrict": true,
}

// schemaDecodeCallers is the call-site set the matrix claims to cover, keyed by
// the enclosing function. [TestCensus_SchemaJSONDecodeCallSites] derives the
// set from source rather than trusting this list, and we compare the derivation
// against the list. A site appearing or disappearing is then a decision made
// here rather than a silent change.
var schemaDecodeCallers = map[string]string{
	"parseSchemaTree":               "schema_parse.go",
	"unmarshalAnyPreservePrecision": "schema.go",
	"unmarshalDefault":              "schema.go",
	"cacheNormalizeSchema":          "cache.go",
	"tagDefaultValue":               "schema_for.go",
	"asParsed":                      "schema_for.go",    // only what json.Marshal wrote, so no cell's spelling reaches it
	"toJSONWalk":                    "schema_node.go",   // a property's value, also only what json.Marshal wrote
	"decodeSchemaAnyStrict":         "schema_decode.go", // the strict wrapper calls the lenient form
}

// TestCensus_SchemaJSONDecodeCallSites derives the shared decoder's callers
// from the package source. They must be exactly the set the parity matrix
// exercises. It reds in both directions: a new caller that no cell covers fails
// here, and a caller that disappears fails here too, so the guard cannot go
// stale by watching code that is gone.
//
// We also require that no source file reconstruct the decode this replaced. A
// json.Decoder put into UseNumber mode *is* the old hand-spelled site. Five of
// them had already drifted into three different trailing-content rules, so a
// sixth reappearing has to fail rather than quietly coexist.
func TestCensus_SchemaJSONDecodeCallSites(t *testing.T) {
	files := censusSourceFiles(t)
	fset := token.NewFileSet()

	found := map[string]string{}
	useNumber := map[string][]int{}
	for _, path := range files {
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatalf("parsing %s: %v", path, err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			fn, ok := n.(*ast.FuncDecl)
			if !ok {
				return true
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				switch sel := call.Fun.(type) {
				case *ast.Ident:
					if sharedDecoderEntryPoints[sel.Name] {
						found[fn.Name.Name] = path
					}
				case *ast.SelectorExpr:
					if sel.Sel.Name == "UseNumber" {
						useNumber[path] = append(useNumber[path], fset.Position(call.Pos()).Line)
					}
				}
				return true
			})
			return true
		})
	}

	for name, wantFile := range schemaDecodeCallers {
		gotFile, ok := found[name]
		if !ok {
			t.Errorf("registered caller %s (%s) no longer calls the shared decoder — either it was removed, in which case drop its row and its matrix cell, or it went back to decoding by hand", name, wantFile)
			continue
		}
		if gotFile != wantFile {
			t.Errorf("caller %s moved from %s to %s; update the row so the guard keeps describing the code", name, wantFile, gotFile)
		}
	}
	for name, file := range found {
		if _, ok := schemaDecodeCallers[name]; !ok {
			t.Errorf("%s (%s) calls the shared decoder but has no row here and no cell in the parity matrix — a caller re-enters the decoder's contract, so it is unproven until the matrix crosses it", name, file)
		}
	}
	for file, lines := range useNumber {
		t.Errorf("%s puts a json.Decoder into UseNumber mode at line(s) %v — that is the hand-spelled schema decode the shared decoder replaced. Route it through decodeSchemaAny / decodeSchemaAnyStrict", file, lines)
	}

	// Anti-rot: with an empty derivation this guard passes forever while
	// proving nothing.
	if len(found) == 0 {
		t.Fatal("the AST scan found no callers at all; the scan is not seeing the package")
	}
	names := make([]string, 0, len(found))
	for name := range found {
		names = append(names, name)
	}
	sort.Strings(names)
	t.Logf("shared decoder callers derived from source: %s", strings.Join(names, ", "))
}

// TestMatrix_ParseDecodeErrorSentinels pins what a caller can ask about a
// schema that failed to decode. [Parse] echoes the decode error rather than
// wrapping it in one of its own, so the sentinels reach errors.Is: [io.EOF]
// means the text held no value at all, [io.ErrUnexpectedEOF] means it ran out
// part way through one, and a well-formed-but-wrong schema is neither.
//
// Two answers rather than one is the whole point. "Nothing was passed" and "a
// truncated schema was passed" are different mistakes. A decoder that collapsed
// them, or that reported its own error type for both, would take a distinction
// away from callers without anything failing.
func TestMatrix_ParseDecodeErrorSentinels(t *testing.T) {
	for _, c := range []struct {
		name      string
		schema    string
		sentinel  error
		neither   bool
		alsoValid bool
	}{
		{name: "empty", schema: ``, sentinel: io.EOF},
		{name: "only-whitespace", schema: "  \t\n ", sentinel: io.EOF},
		{name: "truncated-string", schema: `"abc`, sentinel: io.ErrUnexpectedEOF},
		{name: "truncated-object", schema: `{"type":"int"`, sentinel: io.ErrUnexpectedEOF},
		{name: "truncated-array", schema: `["null"`, sentinel: io.ErrUnexpectedEOF},
		{name: "truncated-literal", schema: `tru`, sentinel: io.ErrUnexpectedEOF},
		{name: "truncated-escape", schema: `"\`, sentinel: io.ErrUnexpectedEOF},
		{name: "truncated-unicode-escape", schema: `"\u00`, sentinel: io.ErrUnexpectedEOF},
		{name: "truncated-escaped-string", schema: `"a\nb`, sentinel: io.ErrUnexpectedEOF},
		{name: "truncated-key", schema: `{"ty`, sentinel: io.ErrUnexpectedEOF},
		{name: "truncated-after-key", schema: `{"type"`, sentinel: io.ErrUnexpectedEOF},
		{name: "truncated-minus", schema: `-`, sentinel: io.ErrUnexpectedEOF},
		{name: "truncated-fraction", schema: `1.`, sentinel: io.ErrUnexpectedEOF},
		{name: "truncated-exponent", schema: `1e+`, sentinel: io.ErrUnexpectedEOF},
		{name: "syntax-error", schema: `{"type":}`, neither: true},
		{name: "missing-colon", schema: `{"type" "int"}`, neither: true},
		{name: "missing-array-comma", schema: `["null" "int"]`, neither: true},
		{name: "escaped-string-control-char", schema: "\"a\\n\x01\"", neither: true},
		{name: "bad-hex-escape", schema: `"\uX"`, neither: true},
		{name: "surrogate-then-bad-hex-escape", schema: `"\ud800\uzzzz"`, neither: true},
		{name: "trailing-content", schema: `"int" "long"`, neither: true},
		{name: "valid-but-unknown-type", schema: `"nope"`, neither: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := Parse(c.schema)
			if err == nil {
				t.Fatalf("Parse(%q) succeeded", c.schema)
			}
			if c.neither {
				for _, s := range []error{io.EOF, io.ErrUnexpectedEOF} {
					if errors.Is(err, s) {
						t.Fatalf("Parse(%q) reported %v; this input is malformed, not truncated: %v", c.schema, s, err)
					}
				}
				return
			}
			if !errors.Is(err, c.sentinel) {
				t.Fatalf("Parse(%q) = %v; want errors.Is(err, %v)", c.schema, err, c.sentinel)
			}
			other := io.ErrUnexpectedEOF
			if c.sentinel == io.ErrUnexpectedEOF {
				other = io.EOF
			}
			if errors.Is(err, other) {
				t.Fatalf("Parse(%q) reported BOTH sentinels, which collapses the distinction: %v", c.schema, err)
			}
		})
	}
}

// TestInvariant_RootCannotFailToDecode pins why [Schema.Root] may panic on a
// decode error. The text it decodes is the exact text a parse already accepted,
// through the same decoder, so the panic is unreachable rather than merely
// unlikely, for every schema a parse returns.
//
// It used to be unreachable for a weaker reason. Root's decode was the lenient
// one, accepting a superset of what the parse accepted, so the two agreeing was
// a coincidence of two spellings. Now they are one function, and the property
// is that a decoder is deterministic and carries no state between calls.
func TestInvariant_RootCannotFailToDecode(t *testing.T) {
	// Every schema in the corpus that parses at all, plus the ownership
	// shapes, re-decoded exactly as Root re-decodes them.
	var texts []string
	for _, cell := range decodeCorpus {
		texts = append(texts, cell.in)
	}
	for _, sch := range ownershipShapes {
		texts = append(texts, sch)
	}
	checked := 0
	for _, text := range texts {
		s, err := Parse(text)
		if err != nil {
			continue
		}
		checked++
		if s.full != text {
			t.Errorf("Schema.full (%q) is not the text that parsed (%q); Root would decode something no parse validated", s.full, text)
		}
		if _, err := unmarshalAnyPreservePrecision(s.full); err != nil {
			t.Errorf("re-decoding an accepted schema failed: %v\n  schema %q", err, text)
		}
	}
	if checked == 0 {
		t.Fatal("no corpus entry parsed, so this asserts nothing")
	}
	t.Logf("re-decoded %d accepted schemas without error", checked)
}

// ---------------------------------------------------------------------
// What a `default=` tag body is allowed to be.
// ---------------------------------------------------------------------

// tagDefaultCase is one `default=` tag body and the value it must produce.
// wantRaw means the body is not JSON and the whole text stands in as a string.
type tagDefaultCase struct {
	body    string
	want    any
	wantRaw bool
	why     string
}

// TestMatrix_SchemaForTagDefaultAcceptSet fixes which `default=` tag bodies are
// read as JSON and which fall back to the text verbatim.
//
// The accept set is chosen, not inherited. This site used to ask
// json.Decoder.More whether anything followed the value, and More answers
// `c != ']' && c != '}'`, so a body of `42]` reported nothing-follows, the
// bracket was silently discarded, and the field got the number 42. The two
// sites that decode a whole schema asked a different question (a second decode
// must reach EOF) and rejected the same text. That was a divergence between two
// spellings of one rule, not a decision, and one of them threw away input
// without saying so.
//
// Discarding is the worse answer, so all of them now reject. `42]` is not the
// number 42, it is a body that is not JSON, and it takes the same fallback as
// `hello`. On a typed field that fallback then fails validation, which is the
// point: we get an error instead of a silently different default.
func TestMatrix_SchemaForTagDefaultAcceptSet(t *testing.T) {
	cases := []tagDefaultCase{
		{body: `42`, want: json.Number("42"), why: "a bare JSON value is the value"},
		{body: ` 42 `, want: json.Number("42"), why: "surrounding whitespace is not content"},
		{body: "\t42\n", want: json.Number("42"), why: "every JSON space is whitespace here"},
		{body: `"hi"`, want: "hi", why: "a quoted JSON string is that string"},
		{body: `true`, want: true, why: "a bare literal is the literal"},
		{body: `[1,2]`, want: []any{json.Number("1"), json.Number("2")}, why: "a container is the container"},
		{body: `9223372036854775807`, want: json.Number("9223372036854775807"), why: "the literal survives, so a long default is not rounded"},

		{body: `42]`, wantRaw: true, why: "a trailing bracket is content; it used to be discarded in silence"},
		{body: `42}`, wantRaw: true, why: "a trailing brace is content; it used to be discarded in silence"},
		{body: `42 43`, wantRaw: true, why: "a second value is content"},
		{body: `42,`, wantRaw: true, why: "a trailing comma is content"},
		{body: `hello`, wantRaw: true, why: "unquoted text is not JSON, which is what the fallback is for"},
		{body: `note (a`, wantRaw: true, why: "the tag splitter hands the rest of the tag over verbatim, brackets unbalanced"},
		{body: ``, wantRaw: true, why: "an empty body names no value"},
		{body: `[1,2`, wantRaw: true, why: "a truncated container is not a container"},
	}
	for _, c := range cases {
		t.Run(strings.NewReplacer(" ", "_", "\t", "_tab_", "\n", "_nl_").Replace(c.body), func(t *testing.T) {
			got, err := tagDefaultValue(c.body)
			want := c.want
			if c.wantRaw {
				want = c.body
			}
			if err != nil || !reflect.DeepEqual(want, got) {
				t.Fatalf("%s: want %#v, got %#v (%s)", c.body, want, got, c.why)
			}
		})
	}

	// A body nested just inside the decoder's limit is read as JSON, and the
	// record around it nests past the limit, so SchemaFor refuses the schema.
	deep := strings.Repeat("[", maxJSONValueNesting-2) + strings.Repeat("]", maxJSONValueNesting-2)
	if got, err := tagDefaultValue(deep); err != nil || len(got.([]any)) != 1 {
		t.Fatalf("a body nested %d deep was not read as JSON: %v", maxJSONValueNesting-2, err)
	}
	st := reflect.StructOf([]reflect.StructField{{Name: "F", Type: reflect.TypeFor[[]int](), Tag: reflect.StructTag(`avro:"f,default=` + deep + `"`)}})
	if _, err := schemaForType(st, WithName("R")); err == nil || !strings.Contains(err.Error(), "exceeded max depth") {
		t.Fatalf("a default nested past the limit inside its record: %v, want the depth error", err)
	}
	// A body nested past the decoder's limit is JSON we refuse, not text, so
	// even a string field does not take it as a string default.
	deeper := strings.Repeat("[", maxJSONValueNesting+1) + strings.Repeat("]", maxJSONValueNesting+1)
	st = reflect.StructOf([]reflect.StructField{{Name: "F", Type: reflect.TypeFor[string](), Tag: reflect.StructTag(`avro:"f,default=` + deeper + `"`)}})
	if _, err := schemaForType(st, WithName("R")); err == nil || !strings.Contains(err.Error(), "exceeded max depth") || strings.Count(err.Error(), `"f"`) != 1 {
		t.Fatalf("a string field's default nested past the limit: %v, want the depth error naming field f once", err)
	}
}

// tagTrailingBracket is the shape the rule above changes: a `long` field whose
// default body carries a trailing bracket.
type tagTrailingBracket struct {
	N int64 `avro:"n,default=42]"`
}

// tagPlainDefault is its unchanged twin, so the cell measures the bracket
// rather than the tag machinery.
type tagPlainDefault struct {
	N int64 `avro:"n,default=42"`
}

// TestMatrix_SchemaForTagDefaultTrailingBracket carries the rule to the surface
// an author actually types. The fallback is only half the story: on a typed
// field the verbatim string then has to survive Avro validation, and it does
// not. A body of `42]` used to build a schema with the long default 42.
func TestMatrix_SchemaForTagDefaultTrailingBracket(t *testing.T) {
	if _, err := SchemaFor[tagTrailingBracket](); err == nil {
		t.Fatal("a `default=42]` tag built a schema; the trailing bracket must not be discarded, and the string it falls back to is not a long")
	}
	s, err := SchemaFor[tagPlainDefault]()
	if err != nil {
		t.Fatalf("`default=42` must still build: %v", err)
	}
	if !strings.Contains(s.String(), `"default":42`) {
		t.Fatalf("`default=42` lost its default: %s", s)
	}
}

// ---------------------------------------------------------------------
// What a returned tree may share.
// ---------------------------------------------------------------------

// mutableContainers records the identity of every map and slice reachable from
// a SchemaNode tree's caller-writable surfaces, keyed by address so two trees
// can be compared for overlap. Strings are excluded on purpose: nothing can be
// written through one, so sharing them is not sharing state.
func mutableContainers(n *SchemaNode, path string, out map[uintptr]string, seen map[*SchemaNode]bool) {
	if n == nil || seen[n] {
		return
	}
	seen[n] = true
	var walk func(p string, v any)
	walk = func(p string, v any) {
		switch t := v.(type) {
		case map[string]any:
			out[reflect.ValueOf(t).Pointer()] = p
			for k, e := range t {
				walk(p+"."+k, e)
			}
		case []any:
			if len(t) > 0 {
				out[reflect.ValueOf(t).Pointer()] = p
			}
			for i, e := range t {
				walk(fmt.Sprintf("%s[%d]", p, i), e)
			}
		case []byte:
			if len(t) > 0 {
				out[reflect.ValueOf(t).Pointer()] = p
			}
		}
	}
	if n.Props != nil {
		out[reflect.ValueOf(n.Props).Pointer()] = path + ".Props"
		walk(path+".Props", any(n.Props))
	}
	if len(n.Symbols) > 0 {
		out[reflect.ValueOf(n.Symbols).Pointer()] = path + ".Symbols"
	}
	if len(n.Aliases) > 0 {
		out[reflect.ValueOf(n.Aliases).Pointer()] = path + ".Aliases"
	}
	for i := range n.Fields {
		f := &n.Fields[i]
		fp := fmt.Sprintf("%s.Fields[%d]", path, i)
		if f.Props != nil {
			out[reflect.ValueOf(f.Props).Pointer()] = fp + ".Props"
			walk(fp+".Props", any(f.Props))
		}
		if len(f.Aliases) > 0 {
			out[reflect.ValueOf(f.Aliases).Pointer()] = fp + ".Aliases"
		}
		if f.HasDefault {
			walk(fp+".Default", f.Default)
		}
		mutableContainers(&f.Type, fp+".Type", out, seen)
	}
	mutableContainers(n.Items, path+".Items", out, seen)
	mutableContainers(n.Values, path+".Values", out, seen)
	for i := range n.Branches {
		mutableContainers(&n.Branches[i], fmt.Sprintf("%s.Branches[%d]", path, i), out, seen)
	}
}

// ownershipShapes puts a decoded container on each surface a caller can write
// through, including the second-occurrence reference paths (a self-reference,
// and a diamond where one definition is reached twice), because a tree sharing
// a container with itself would share it across calls too.
var ownershipShapes = map[string]string{
	"node props":     `{"type":"record","name":"R","meta":{"a":[1,2],"b":{"c":3}},"fields":[{"name":"x","type":"int"}]}`,
	"field props":    `{"type":"record","name":"R","fields":[{"name":"x","type":"int","tags":{"t":[1]}}]}`,
	"nested props":   `{"type":"record","name":"R","fields":[{"name":"x","type":{"type":"int","p":{"q":{"r":[1,{"s":2}]}}}}]}`,
	"union props":    `["null",{"type":"record","name":"R","up":{"z":[1,{"k":2}]},"fields":[{"name":"a","type":"int"}]}]`,
	"stray routed":   `{"type":"record","name":"R","fields":[{"name":"x","type":{"type":"int","size":{"q":1},"symbols":[1,2]}}]}`,
	"map default":    `{"type":"record","name":"R","fields":[{"name":"m","type":{"type":"map","values":"long"},"default":{"a":1,"b":2}}]}`,
	"array default":  `{"type":"record","name":"R","fields":[{"name":"l","type":{"type":"array","items":"int"},"default":[1,2,3]}]}`,
	"record default": `{"type":"record","name":"R","fields":[{"name":"r","type":{"type":"record","name":"S","fields":[{"name":"v","type":"string"}]},"default":{"v":"z"}}]}`,
	"bytes default":  `{"type":"record","name":"R","fields":[{"name":"b","type":"bytes","default":"\u00ff\u00fe"}]}`,
	"symbols":        `{"type":"enum","name":"E","symbols":["A","B"],"aliases":["X"]}`,
	"recursive":      `{"type":"record","name":"R","rp":{"n":[1]},"fields":[{"name":"self","type":["null","R"],"default":null}]}`,
	"diamond":        `{"type":"record","name":"R","fields":[{"name":"x","type":{"type":"record","name":"S","sp":{"n":[1]},"fields":[{"name":"v","type":"int"}]}},{"name":"y","type":"S"}]}`,
}

// TestInvariant_RootTreesShareNoMutableState pins [Schema.Root]'s ownership
// contract: the tree handed back is the caller's alone. Two calls share no map
// and no slice either could write through. Neither shares one with the schema's
// own internals, the props a [CustomType] callback reads while other goroutines
// encode.
//
// The contract is not new, but what makes it true moved. The schema decoder
// hands back substrings of the schema text where a reflect-driven decode
// allocated fresh strings, so what a returned tree shares with the text it came
// from became a live question. A string cannot be written through, which is why
// we count only the containers.
func TestInvariant_RootTreesShareNoMutableState(t *testing.T) {
	names := make([]string, 0, len(ownershipShapes))
	for name := range ownershipShapes {
		names = append(names, name)
	}
	sort.Strings(names)
	totalContainers := 0
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			s, err := Parse(ownershipShapes[name])
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			first := map[uintptr]string{}
			second := map[uintptr]string{}
			mutableContainers(s.Root(), "$", first, map[*SchemaNode]bool{})
			mutableContainers(s.Root(), "$", second, map[*SchemaNode]bool{})
			if len(first) == 0 {
				t.Fatalf("no writable container reached the tree, so this cell asserts nothing")
			}
			totalContainers += len(first)
			for addr, path := range first {
				if other, ok := second[addr]; ok {
					t.Errorf("two Root trees share a container: %s and %s are the same object; a caller writing through one would change the other", path, other)
				}
			}
			// The parse-side props are the CustomType callback's surface,
			// documented read-only and read concurrently. A Root tree
			// reaching them would put a documented-writable surface on top
			// of a documented-read-only one.
			internal := map[uintptr]string{}
			collectNodeProps(s.node, "$", internal, map[*schemaNode]bool{})
			for addr, path := range first {
				if other, ok := internal[addr]; ok {
					t.Errorf("a Root tree shares %s with the schema's internal props at %s", path, other)
				}
			}
		})
	}
	if totalContainers < len(ownershipShapes) {
		t.Errorf("only %d writable containers across %d shapes; the corpus stopped producing them", totalContainers, len(ownershipShapes))
	}
}

// collectNodeProps records the containers reachable from the compiled tree's
// props, which is what a CustomType callback is handed.
func collectNodeProps(n *schemaNode, path string, out map[uintptr]string, seen map[*schemaNode]bool) {
	if n == nil || seen[n] {
		return
	}
	seen[n] = true
	var walk func(p string, v any)
	walk = func(p string, v any) {
		switch t := v.(type) {
		case map[string]any:
			out[reflect.ValueOf(t).Pointer()] = p
			for k, e := range t {
				walk(p+"."+k, e)
			}
		case []any:
			if len(t) > 0 {
				out[reflect.ValueOf(t).Pointer()] = p
			}
			for i, e := range t {
				walk(fmt.Sprintf("%s[%d]", p, i), e)
			}
		}
	}
	if n.props != nil {
		walk(path+".props", any(n.props))
	}
	for i := range n.fields {
		collectNodeProps(n.fields[i].node, fmt.Sprintf("%s.fields[%d]", path, i), out, seen)
	}
	collectNodeProps(n.items, path+".items", out, seen)
	collectNodeProps(n.values, path+".values", out, seen)
	for i := range n.branches {
		collectNodeProps(n.branches[i], fmt.Sprintf("%s.branches[%d]", path, i), out, seen)
	}
}

// ---------------------------------------------------------------------
// Fuzz: the same parities, over inputs nobody wrote down.
// ---------------------------------------------------------------------

func addDecodeSeeds(f *testing.F) {
	for _, cell := range decodeCorpus {
		if cell.class == "depth" {
			continue // seeds are stored verbatim; 10k brackets bloat the corpus
		}
		f.Add(cell.in)
	}
}

// FuzzSchemaDecodeParity: the decoder against the stdlib decode, in both the
// lenient and strict forms, plus the normalized tree the metadata surfaces read.
func FuzzSchemaDecodeParity(f *testing.F) {
	addDecodeSeeds(f)
	f.Fuzz(func(t *testing.T, in string) {
		wantLenient, wantOff, wantErr := oracleDecodeLenientOffset(in)
		gotLenient, gotOff, gotErr := decodeSchemaAny(in)
		if (wantErr == nil) != (gotErr == nil) {
			t.Fatalf("lenient accept/reject differs: stdlib=%v shared=%v", wantErr, gotErr)
		}
		// The consumed count is an answer, not bookkeeping: it is the whole
		// of what every strict caller decides on, so a decoder landing on
		// the right value at the wrong offset would split the two callers
		// that share this decode.
		if wantErr == nil && wantOff != gotOff {
			t.Fatalf("consumed count differs: stdlib=%d shared=%d for %q", wantOff, gotOff, in)
		}
		// Parse echoes a decode error rather than replacing it, so these two
		// sentinels are part of what a caller can ask about the failure:
		// "nothing was given" against "a truncated schema was given".
		for _, sentinel := range []error{io.EOF, io.ErrUnexpectedEOF} {
			if errors.Is(wantErr, sentinel) != errors.Is(gotErr, sentinel) {
				t.Fatalf("errors.Is(%v) differs: stdlib err=%v shared err=%v", sentinel, wantErr, gotErr)
			}
		}
		if wantErr == nil && !reflect.DeepEqual(wantLenient, gotLenient) {
			t.Fatalf("lenient value differs\n stdlib %#v\n shared %#v", wantLenient, gotLenient)
		}

		wantStrict, wantErr := oracleDecodeStrict(in)
		gotStrict, gotErr := decodeSchemaAnyStrict(in)
		if (wantErr == nil) != (gotErr == nil) {
			t.Fatalf("strict accept/reject differs: stdlib=%v shared=%v", wantErr, gotErr)
		}
		if wantErr != nil {
			return
		}
		if !reflect.DeepEqual(wantStrict, gotStrict) {
			t.Fatalf("strict value differs\n stdlib %#v\n shared %#v", wantStrict, gotStrict)
		}
		if !reflect.DeepEqual(normalizeJSONValue(wantStrict), normalizeJSONValue(gotStrict)) {
			t.Fatalf("normalized value differs for %q", in)
		}
	})
}

// FuzzSchemaParseTreeParity: the whole parse tree, including the raw default
// bytes and the props map, must match the tree the stdlib decode produced.
func FuzzSchemaParseTreeParity(f *testing.F) {
	addDecodeSeeds(f)
	f.Fuzz(func(t *testing.T, in string) {
		want, wantErr := oracleParseSchemaTree(in)
		got, gotErr := parseSchemaTree(in)
		if (wantErr == nil) != (gotErr == nil) {
			t.Fatalf("accept/reject differs: stdlib=%v shared=%v", wantErr, gotErr)
		}
		if wantErr != nil {
			return
		}
		if !reflect.DeepEqual(want, got) {
			t.Fatalf("parse tree differs\n stdlib %#v\n shared %#v", want, got)
		}
	})
}

// FuzzSchemaParseEndToEnd: a schema that parses must still round-trip its own
// text and produce a metadata tree and canonical form.
func FuzzSchemaParseEndToEnd(f *testing.F) {
	addDecodeSeeds(f)
	f.Fuzz(func(t *testing.T, in string) {
		_, wantErr := oracleParseSchemaTree(in)
		_, gotErr := parseSchemaTree(in)
		if (wantErr == nil) != (gotErr == nil) {
			t.Fatalf("accept/reject differs: stdlib=%v shared=%v", wantErr, gotErr)
		}
		s, err := Parse(in)
		if err != nil {
			return
		}
		if got := s.String(); got != in {
			t.Fatalf("String() returned %q for input %q", got, in)
		}
		if s.Root() == nil {
			t.Fatal("Root returned nil for a schema that parsed")
		}
		_ = s.Canonical()
	})
}

// FuzzSchemaTagDefaultParity covers the struct-tag default on its own, because
// it is the one caller whose contract is not "decode this". A value that is not
// exactly one JSON value stays a verbatim string, so its accept path and its
// fallback path are different answers the other sites never produce.
func FuzzSchemaTagDefaultParity(f *testing.F) {
	addDecodeSeeds(f)
	for _, s := range []string{
		"note (a", "hello", "42 oops", "", "  ", "true", "[1,2]", "-0",
		// A complete value followed by a closing bracket or brace. This is
		// the shape the old rule called complete and this one calls
		// trailing, and no other seed here ends that way; a corpus without
		// it cannot tell the two rules apart.
		"0}", "0]", "42]", `"s"}`, "[1,2]]", `{"a":1}}`, "true]", "null}",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, in string) {
		want, wantErr := oracleTagDefault(in)
		got, err := tagDefaultValue(in)
		if (wantErr == nil) != (err == nil) || !reflect.DeepEqual(want, got) {
			t.Fatalf("tag default differs for %q\n stdlib %#v\n shared %#v", in, want, got)
		}
	})
}

////////////////////////
// EXPAND REFERENCES  //
////////////////////////

// expandCountNodes counts every SchemaNode in a tree, descending the same
// structure ExpandReferences copies.
func expandCountNodes(n *SchemaNode, depth int) int {
	if n == nil || depth > maxSchemaJSONDepth {
		return 0
	}
	c := 1
	c += expandCountNodes(n.Items, depth+1)
	c += expandCountNodes(n.Values, depth+1)
	for i := range n.Fields {
		c += expandCountNodes(&n.Fields[i].Type, depth+1)
	}
	for i := range n.Branches {
		c += expandCountNodes(&n.Branches[i], depth+1)
	}
	return c
}

// expandJSON renders a node for comparison. json.Marshal walks the exported
// fields only, which is exactly the surface a caller can see.
func expandJSON(t *testing.T, n *SchemaNode) string {
	t.Helper()
	b, err := json.Marshal(n)
	if err != nil {
		t.Fatalf("marshaling node: %v", err)
	}
	return string(b)
}

// TestExpandReferencesCyclesStayReferences: expanding a recursive definition
// does not terminate, so the edge that closes the cycle keeps its reference.
func TestExpandReferencesCyclesStayReferences(t *testing.T) {
	t.Run("self", func(t *testing.T) {
		s := mustParse(t, `{"type":"record","name":"N","fields":[
			{"name":"next","type":["null","N"]},
			{"name":"v","type":"int"}]}`)
		e := s.Root().ExpandReferences()
		back := e.Fields[0].Type.Branches[1]
		if back.Type != "N" || len(back.Fields) != 0 {
			t.Errorf("self back-reference expanded: %s", expandJSON(t, &back))
		}
		if len(e.Fields) != 2 || e.Fields[1].Type.Type != "int" {
			t.Errorf("the rest of the record was lost: %s", expandJSON(t, e))
		}
	})
	t.Run("mutual", func(t *testing.T) {
		// A and B name each other, so both are on the cycle and neither
		// expands anywhere. Expanding whichever copy is not yet on the path
		// would give one B the recursive body and another the expanded one,
		// and Schema reads two same-named bodies that differ as a conflict.
		s := mustParse(t, `{"type":"record","name":"Top","fields":[
			{"name":"x","type":{"type":"record","name":"A","fields":[
				{"name":"b","type":{"type":"record","name":"B","fields":[
					{"name":"a","type":["null","A"]}]}}]}},
			{"name":"y","type":"B"}]}`)
		e := s.Root().ExpandReferences()
		inA := e.Fields[0].Type.Fields[0].Type // B, inside A
		backA := inA.Fields[0].Type.Branches[1]
		if backA.Type != "A" || len(backA.Fields) != 0 {
			t.Errorf("the cycle-closing reference to A expanded: %s", expandJSON(t, &backA))
		}
		// B does not close the cycle, so it expands, and every copy of it has
		// to come out identical, which is the whole reason the verdict is per
		// name rather than per position.
		atY := e.Fields[1].Type
		if atY.Type != "record" || atY.Name != "B" {
			t.Fatalf("B did not expand: %s", expandJSON(t, &atY))
		}
		if a, b := expandJSON(t, &inA), expandJSON(t, &atY); a != b {
			t.Errorf("two copies of B differ:\n %s\n %s", a, b)
		}
		if _, err := e.Schema(); err != nil {
			t.Errorf("mutually recursive expansion does not rebuild: %v", err)
		}
	})
}

// expandDoublingSchema names one record per level, each holding its
// predecessor once as a definition and once as a reference. The text grows
// linearly and the fully expanded tree grows as 2^levels.
func expandDoublingSchema(levels int) string {
	s := `{"type":"record","name":"R0","fields":[{"name":"v","type":"int"}]}`
	for i := 1; i <= levels; i++ {
		s = fmt.Sprintf(`{"type":"record","name":"R%d","fields":[{"name":"a","type":%s},{"name":"b","type":"R%d"}]}`,
			i, s, i-1)
	}
	return s
}

// TestExpandReferencesIsBounded: a schema whose full expansion is over the
// ceiling comes back copied but NOT expanded. Stopping partway is not an
// option. A half-expanded copy of a name conflicts with the whole one and
// Schema refuses the tree, so the verdict is all or nothing.
func TestExpandReferencesIsBounded(t *testing.T) {
	// 2^20 expanded nodes against a 2^18 ceiling, from ~40 lines of text.
	s := mustParse(t, expandDoublingSchema(20))
	r := s.Root()
	in := expandCountNodes(r, 0)
	if in > 500 {
		t.Fatalf("the input itself is %d nodes; this cell measures expansion, not input size", in)
	}
	if got := expandCountNodes(s.Root().ExpandReferences(), 0); got != in {
		t.Errorf("expanded to %d nodes; over the ceiling the copy must stay at the input's %d", got, in)
	}
	// Still a valid tree: what was not expanded is what it already was.
	if _, err := s.Root().ExpandReferences().Schema(); err != nil {
		t.Errorf("the unexpanded copy no longer rebuilds: %v", err)
	}

	// The same shape under the ceiling expands in full, so the cell measures
	// the ceiling and not a blanket refusal to expand.
	small := mustParse(t, expandDoublingSchema(10))
	sr := small.Root()
	se := sr.ExpandReferences()
	sin, sout := expandCountNodes(sr, 0), expandCountNodes(se, 0)
	if sout <= sin {
		t.Errorf("a %d-node tree whose full expansion fits the ceiling came back at %d nodes", sin, sout)
	}
	if sout > maxExpandedNodes {
		t.Errorf("expanded to %d nodes, over the %d ceiling", sout, maxExpandedNodes)
	}
	if _, err := se.Schema(); err != nil {
		t.Errorf("the fully expanded tree does not rebuild: %v", err)
	}

	// Records in many namespaces that each hold one shared unnamed subtree,
	// as a field's items or as a stray body, would list that subtree once per
	// namespace. The walks stop at the ceiling instead.
	var nest func(d int) *SchemaNode
	nest = func(d int) *SchemaNode {
		if d == 0 {
			return &SchemaNode{Type: "long"}
		}
		return &SchemaNode{Type: "union", Branches: []SchemaNode{{Type: "null"}, {Type: "array", Items: nest(d - 1)}, {Type: "map", Values: nest(d - 1)}}}
	}
	shared := nest(9) // 2556 nodes
	for _, stray := range []bool{false, true} {
		root := &SchemaNode{Type: "record", Name: "Root"}
		for i := range 600 {
			r := SchemaNode{Type: "record", Name: "R", Namespace: fmt.Sprintf("ns%d", i), Fields: []SchemaField{{Name: "a", Type: SchemaNode{Type: "array", Items: shared}}}}
			if stray {
				r.Fields, r.Items = nil, shared
			}
			root.Fields = append(root.Fields, SchemaField{Name: fmt.Sprintf("f%d", i), Type: r})
		}
		root.Fields = append(root.Fields, SchemaField{Name: "ref", Type: SchemaNode{Type: "ns0.R"}})
		if x := newExpander(root, newWalkBudget()); x.calls > 2*maxExpandedNodes {
			t.Errorf("stray %v: %d calls over a tree of %d nodes", stray, x.calls, 600*3+2556)
		}
	}
	// A stray body of more distinct nodes than the ceiling, beside a
	// reference: sizeOf cuts its walk once it has sized more nodes than the
	// ceiling, which only the stray body can make it do here.
	strayBody := &SchemaNode{Type: "int", Branches: make([]SchemaNode, maxExpandedNodes+2)}
	beside := &SchemaNode{Type: "record", Name: "B", Fields: []SchemaField{
		{Name: "d", Type: SchemaNode{Type: "fixed", Name: "F", Size: 1}},
		{Name: "r", Type: SchemaNode{Type: "F"}},
		{Name: "s", Type: SchemaNode{Type: "array", Items: strayBody}},
	}}
	if x := newExpander(beside, newWalkBudget()); x.expand || !x.cut {
		t.Errorf("a stray body of %d nodes: expand %v, cut %v; want the walk cut and nothing expanded", len(strayBody.Branches), x.expand, x.cut)
	}

	// A tree whose expansion holds exactly the ceiling expands, and one more
	// node does not. L3 holds three L2s, each of 340 L1s of 256 ints, so the
	// expansion holds 1 + 3*(1 + 340*257) = 2^18 nodes.
	ints := func(name string, n int) SchemaNode {
		r := SchemaNode{Type: "record", Name: name}
		for i := range n {
			r.Fields = append(r.Fields, SchemaField{Name: fmt.Sprintf("i%d", i), Type: SchemaNode{Type: "int"}})
		}
		return r
	}
	refs := func(def SchemaNode, n int) []SchemaField {
		fs := []SchemaField{{Name: "f0", Type: def}}
		for i := 1; i < n; i++ {
			fs = append(fs, SchemaField{Name: fmt.Sprintf("f%d", i), Type: SchemaNode{Type: def.Name}})
		}
		return fs
	}
	l2 := SchemaNode{Type: "record", Name: "L2", Fields: refs(ints("L1", 256), 340)}
	for _, extra := range []int{0, 1} {
		l3 := &SchemaNode{Type: "record", Name: "L3", Fields: refs(l2, 3)}
		for i := range extra {
			l3.Fields = append(l3.Fields, SchemaField{Name: fmt.Sprintf("x%d", i), Type: SchemaNode{Type: "int"}})
		}
		in, out := expandCountNodes(l3, 0), expandCountNodes(l3.ExpandReferences(), 0)
		switch want := maxExpandedNodes + extra; {
		case extra == 0 && out != want:
			t.Errorf("a tree that expands to the %d-node ceiling came back at %d nodes", want, out)
		case extra == 1 && out != in:
			t.Errorf("a tree that expands to %d nodes, one past the ceiling, came back at %d nodes, not its own %d", want, out, in)
		}
	}

	// A namespace that a Props value supplies is marshaled within a budget. A
	// tree whose namespace fits the budget expands, and one a byte over it
	// expands nothing, rather than read the namespace as "" and expand the
	// reference G, which names no type of the tree.
	ns := []byte("x.y")
	need := newWalkBudget()
	valueWalkLimit(reflect.ValueOf(ns), maxSchemaJSONDepth, &need)
	need = walkBudget{nodes: maxSchemaJSONNodes - need.nodes, bytes: maxSchemaJSONBytes - need.bytes}
	tree := &SchemaNode{Type: "record", Name: "T", Fields: []SchemaField{
		{Name: "g", Type: SchemaNode{Type: "fixed", Name: "G", Size: 1, Props: map[string]any{"namespace": ns}}},
		{Name: "dotted", Type: SchemaNode{Type: "x.y.G"}},
		{Name: "bare", Type: SchemaNode{Type: "G"}},
	}}
	for _, over := range []bool{false, true} {
		b := need
		if over {
			b.bytes--
		}
		e := newExpander(tree, b).clone(tree)
		dotted, bare := e.Fields[1].Type.Type, e.Fields[2].Type.Type
		switch {
		case !over && (dotted != "fixed" || bare != "G"):
			t.Errorf("within the budget, x.y.G became %q and G became %q; want the definition and the reference", dotted, bare)
		case over && (dotted != "x.y.G" || bare != "G"):
			t.Errorf("a byte over the budget, x.y.G became %q and G became %q; want both as written", dotted, bare)
		}
	}
}

// TestExpandReferencesSizeSaturates: the ceiling is decided from a count, and
// that count saturates. A doubling chain reaches 2^40 in forty lines of text.
// A sum that kept adding would be judged on a number the walk cannot hold, and
// nothing is built to find out.
func TestExpandReferencesSizeSaturates(t *testing.T) {
	r := mustParse(t, expandDoublingSchema(40)).Root()
	x := &expander{
		table:  new(nameTable[*SchemaNode]),
		cyclic: map[*SchemaNode]bool{},
		onPath: map[*SchemaNode]bool{},
		done:   map[*SchemaNode]bool{},
		sizes:  map[*SchemaNode]int{},
	}
	collectNamedTypes(r, x.table)
	x.markCycles(r)
	if got := x.sizeOf(r, "", 0); got != maxExpandedNodes+1 {
		t.Errorf("sized the 2^40 expansion at %d, want the saturation value %d", got, maxExpandedNodes+1)
	}
	// And a tree that fits is sized exactly, so saturation is not just "always
	// return the cap".
	small := mustParse(t, expandDoublingSchema(3)).Root()
	y := &expander{
		table:  new(nameTable[*SchemaNode]),
		cyclic: map[*SchemaNode]bool{},
		onPath: map[*SchemaNode]bool{},
		done:   map[*SchemaNode]bool{},
		sizes:  map[*SchemaNode]int{},
	}
	collectNamedTypes(small, y.table)
	y.markCycles(small)
	y.expand = true
	if got, want := y.sizeOf(small, "", 0), expandCountNodes(small.ExpandReferences(), 0); got != want {
		t.Errorf("sized the expansion at %d, but it built %d nodes", got, want)
	}
}

// TestExpandReferencesDeepTree: a tree nested past the supported limit comes
// back as a copy that owns every node down to the leaf, and building it does
// not deepen the stack.
func TestExpandReferencesDeepTree(t *testing.T) {
	deep := &SchemaNode{Type: "int"}
	for range maxSchemaJSONDepth + 200 {
		deep = &SchemaNode{Type: "array", Items: deep}
	}
	done := make(chan *SchemaNode, 1)
	go func() { done <- deep.ExpandReferences() }()
	var got *SchemaNode
	select {
	case got = <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("ExpandReferences did not return on a deeply nested tree")
	}
	a, b := got, deep
	for i := range 100 {
		if a == nil || a.Type != "array" || a.Items == nil {
			t.Fatalf("level %d: got %v, want an array", i, a)
		}
		if a == b || a.Items == b.Items {
			t.Fatalf("level %d shares a node with the receiver", i)
		}
		a, b = a.Items, b.Items
	}
	// Past the depth bound the copy still owns every node, down to the leaf.
	for i := 100; b != nil; i++ {
		if a == nil || a == b || a.Type != b.Type {
			t.Fatalf("level %d: copy %v, receiver %v", i, a, b)
		}
		a, b = a.Items, b.Items
	}
	if a != nil {
		t.Fatalf("the copy runs deeper than the receiver")
	}
	// The passes stop at the depth bound too, since they recurse, beside a
	// reference that makes them run.
	top := &SchemaNode{Type: "record", Name: "Top", Fields: []SchemaField{
		{Name: "d", Type: SchemaNode{Type: "fixed", Name: "D", Size: 1}}, {Name: "r", Type: SchemaNode{Type: "D"}}, {Name: "deep", Type: *deep}}}
	if x := newExpander(top, newWalkBudget()); len(x.seen) > maxSchemaJSONDepth+3 || x.calls > maxSchemaJSONDepth+5 {
		t.Errorf("the passes met %d nodes in %d calls, of a chain %d deep", len(x.seen), x.calls, maxSchemaJSONDepth+200)
	}
}

// TestExpandReferencesWrappedReferenceKept: a reference carrying usage-site
// attributes stays as written. A definition cannot hold a second doc, and
// Schema would collapse the expanded copy back to a reference and lose the
// custom properties that rode on it.
func TestExpandReferencesWrappedReferenceKept(t *testing.T) {
	s := mustParse(t, `{"type":"record","name":"Top","fields":[
		{"name":"a","type":{"type":"record","name":"I","fields":[{"name":"x","type":"int"}]}},
		{"name":"b","type":{"type":"I","tag":"keep"}}]}`)
	e := s.Root().ExpandReferences()
	b := e.Fields[1].Type
	if b.Type != "I" || len(b.Fields) != 0 {
		t.Errorf("wrapped reference expanded: %s", expandJSON(t, &b))
	}
	if b.Props["tag"] != "keep" {
		t.Errorf("wrapped reference lost its property: %s", expandJSON(t, &b))
	}
}

// A field's Props beside a definition, or a field's or a reference's Props
// beside a reference that Schema replaces with its definition, can have
// values that the text has another spelling for, or none.
func TestSchemaFieldPropsBesideDefinition(t *testing.T) {
	// The logicalType is no UTF-8, so the text has U+FFFD for its byte, and the
	// copies of D that ExpandReferences writes have the byte.
	def := SchemaNode{Type: "fixed", Name: "D", Size: 2}
	n := &SchemaNode{Type: "record", Name: "R", Fields: []SchemaField{
		{Name: "a", Type: def, Props: map[string]any{"logicalType": "\xff"}},
		{Name: "b", Type: SchemaNode{Type: "D"}},
	}}
	for name, tree := range map[string]*SchemaNode{"Schema": n, "ExpandReferences": n.ExpandReferences()} {
		if _, err := tree.Schema(); err != nil {
			t.Errorf("%s of a field whose logicalType is not UTF-8: %v", name, err)
		}
	}

	// Beside a reference, the field's scale does nothing. Schema leaves it out
	// where it writes the definition, so it does not read the value, which
	// holds itself.
	loop := map[string]any{}
	loop["loop"] = loop
	ref := MustParse(`{"type":"record","name":"T","fields":[{"name":"a","type":{"type":"fixed","name":"D","size":12}},{"name":"b","type":"D"}]}`).Root().Fields[1].Type
	if _, err := (&SchemaNode{Type: "record", Name: "R", Fields: []SchemaField{{Name: "a", Type: ref, Props: map[string]any{"logicalType": "duration", "scale": loop}}}}).Schema(); err != nil {
		t.Errorf("Schema reads a property that it leaves out: %v", err)
	}

	// A reference's own Props are merged onto the definition Schema writes in
	// its place. A body under a stray structural key that json cannot write is
	// no schema, so it stays a custom property, and Schema reports it. The
	// same body with a number json can write is schema-shaped, and Schema
	// drops it.
	for key, body := range map[string]func(json.Number) any{
		"items":  func(n json.Number) any { return map[string]any{"type": "int", "default": n} },
		"fields": func(n json.Number) any { return []any{map[string]any{"name": "a", "type": "int", "default": n}} },
		"size":   func(n json.Number) any { return n },
	} {
		ref := MustParse(`{"type":"record","name":"T","fields":[{"name":"a","type":{"type":"enum","name":"E","symbols":["A"]}},{"name":"b","type":"E"}]}`).Root().Fields[1].Type
		ref.Props = map[string]any{key: body("x")}
		if _, err := ref.Schema(); err == nil || !strings.Contains(err.Error(), "marshaling schema node") {
			t.Errorf("Schema of a reference whose %q holds json.Number(\"x\"): %v, want the marshal error", key, err)
		}
		ref.Props = map[string]any{key: body("1")}
		if s, err := ref.Schema(); err != nil {
			t.Errorf("Schema of a reference with a schema-shaped %q: %v", key, err)
		} else if _, ok := s.Root().Props[key]; ok {
			t.Errorf("a schema-shaped %q on a reference survived as a property: %v", key, s.Root().Props)
		}
	}
}

func TestExpandReferencesNil(t *testing.T) {
	var n *SchemaNode
	if got := n.ExpandReferences(); got != nil {
		t.Errorf("got %v, want nil", got)
	}
}

// TestMatrix_ExpandReferencesCopy checks the copy ExpandReferences builds. We
// write each node once per scope it is copied in, so the occurrences of one
// definition share its body.
func TestMatrix_ExpandReferencesCopy(t *testing.T) {
	t.Parallel()
	// Each input node is copied in one scope, so the copy holds one node for
	// each node of the input, and every occurrence of a record holds the one
	// Fields slice of its definition's copy.
	t.Run("copied-once", func(t *testing.T) {
		for _, c := range []struct{ name, schema string }{
			{"refs200", benchRefsSchema},
			{"doubling", expandDoublingSchema(10)},
			{"nested-diamond", `{"type":"record","name":"W","fields":[{"name":"a","type":{"type":"record","name":"E","fields":[
				{"name":"x","type":{"type":"record","name":"D","fields":[{"name":"x","type":"int"},{"name":"y","type":{"type":"array","items":"string"}}]}},
				{"name":"y","type":"D"}]}},{"name":"b","type":"E"},{"name":"c","type":{"type":"array","items":"E"}}]}`},
		} {
			t.Run(c.name, func(t *testing.T) {
				n := mustParse(t, c.schema).Root()
				e := n.ExpandReferences()
				if got, want := len(genReach(e)), len(genReach(n)); got != want {
					t.Errorf("the copy holds %d nodes, want the input's %d", got, want)
				}
				if expandCountNodes(e, 0) <= expandCountNodes(n, 0) {
					t.Fatalf("nothing expanded; this cell measures nothing")
				}
				fields := map[string]*SchemaField{}
				for _, m := range genReach(e) {
					if m.Type != "record" || len(m.Fields) == 0 {
						continue
					}
					fn := nodeFullname(m)
					if f, ok := fields[fn]; !ok {
						fields[fn] = &m.Fields[0]
					} else if f != &m.Fields[0] {
						t.Errorf("two occurrences of %s hold different Fields slices", fn)
					}
				}
			})
		}
	})

	// A logicalType beside a reference does nothing, so b loses it once its
	// reference expands, and a custom key beside a reference stays. b loses it
	// too where a has the same one beside Q's definition, since Root reports
	// it on Q itself. The keys go from the copy's Props, never from n, and
	// with P referenced twice, both occurrences hold the one copy of P's
	// fields.
	t.Run("lift-drop", func(t *testing.T) {
		for _, q := range []struct{ name, def, lift, defLift string }{
			{"fixed", `{"type":"fixed","name":"Q","size":8}`, `"logicalType":"decimal","precision":4,"scale":1`, ""},
			{"record", `{"type":"record","name":"Q","fields":[{"name":"x","type":"int"}]}`, `"logicalType":"x-tag"`, ""},
			{"fixed-lifted", `{"type":"fixed","name":"Q","size":8}`, `"logicalType":"decimal","precision":4,"scale":1`, `,"logicalType":"decimal","precision":4,"scale":1`},
		} {
			p := `{"type":"record","name":"P","fields":[{"name":"a","type":` + q.def + q.defLift + `},{"name":"b","type":"Q",` + q.lift + `},{"name":"c","type":"Q","tag":"keep"}]}`
			for _, twice := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/twice=%v", q.name, twice), func(t *testing.T) {
					top := `{"type":"record","name":"Top","fields":[{"name":"p1","type":` + p + `}`
					if twice {
						top += `,{"name":"p2","type":"P"}`
					}
					n := mustParse(t, top+`]}`).Root()
					before := expandJSON(t, n)
					e := n.ExpandReferences()
					if after := expandJSON(t, n); after != before {
						t.Errorf("ExpandReferences changed n:\n before: %s\n after:  %s", before, after)
					}
					if n.Fields[0].Type.Fields[1].Props["logicalType"] == nil {
						t.Errorf("n's field b lost its logicalType")
					}
					for i := range e.Fields {
						fs := e.Fields[i].Type.Fields
						if kind := fs[0].Type.Type; fs[1].Type.Type != kind || fs[2].Type.Type != kind {
							t.Fatalf("P%d: b and c hold %q and %q, want the expanded %s", i+1, fs[1].Type.Type, fs[2].Type.Type, kind)
						}
						if (len(fs[0].Props) != 0) != (q.defLift != "") || len(fs[1].Props) != 0 || !reflect.DeepEqual(fs[2].Props, map[string]any{"tag": "keep"}) {
							t.Errorf("P%d: field Props a %v, b %v, c %v; want a's own, b empty, and c's tag", i+1, fs[0].Props, fs[1].Props, fs[2].Props)
						}
					}
					if twice && &e.Fields[0].Type.Fields[0] != &e.Fields[1].Type.Fields[0] {
						t.Errorf("the two occurrences of P hold different Fields slices")
					}
				})
			}
		}
	})

	// The occurrences of one definition share what is below them, and an
	// append to a slice of one must not show in another, whatever spare
	// capacity a slice of that length was copied with.
	t.Run("append", func(t *testing.T) {
		// grow appends to every slice of n, as a caller does that first gives
		// n its own copy of what it points at.
		var grow func(n *SchemaNode, mark string)
		grow = func(n *SchemaNode, mark string) {
			fields, branches := len(n.Fields), len(n.Branches)
			n.Aliases = append(n.Aliases, mark)
			n.Symbols = append(n.Symbols, mark)
			n.Fields = append(n.Fields, SchemaField{Name: mark})
			n.Branches = append(n.Branches, SchemaNode{Type: mark})
			for i := range fields {
				n.Fields[i].Aliases = append(n.Fields[i].Aliases, mark)
				grow(&n.Fields[i].Type, mark)
			}
			for i := range branches {
				grow(&n.Branches[i], mark)
			}
			for _, p := range []**SchemaNode{&n.Items, &n.Values} {
				if *p != nil {
					own := **p
					*p = &own
					grow(*p, mark)
				}
			}
		}
		for size := 1; size <= 40; size++ {
			var names, fields, branches []string
			for i := range size {
				names = append(names, fmt.Sprintf(`"s%d"`, i))
				fields = append(fields, fmt.Sprintf(`{"name":"f%d","type":"int"}`, i))
				branches = append(branches, fmt.Sprintf(`{"type":"fixed","name":"X%d","size":1}`, i))
			}
			list := strings.Join(names, ",")
			e := `{"type":"enum","name":"E","aliases":[` + list + `],"symbols":[` + list + `]}`
			a := `{"type":"record","name":"A","aliases":[` + strings.ReplaceAll(list, "s", "t") + `],"fields":[` + strings.Join(fields, ",") +
				`,{"name":"e","aliases":[` + list + `],"type":` + e + `},{"name":"u","type":[` + strings.Join(branches, ",") + `]},{"name":"es","type":{"type":"array","items":"E"}}]}`
			n := mustParse(t, `{"type":"record","name":"T","fields":[{"name":"def","type":`+a+`},{"name":"ref","type":"A"},
				{"name":"items","type":{"type":"array","items":"A"}},{"name":"values","type":{"type":"map","values":"A"}},{"name":"branch","type":["null","A"]}]}`).Root()
			x := n.ExpandReferences()
			all := map[string]*SchemaNode{
				"def": &x.Fields[0].Type, "ref": &x.Fields[1].Type, "items": x.Fields[2].Type.Items, "values": x.Fields[3].Type.Values, "branch": &x.Fields[4].Type.Branches[1],
				"input": &n.Fields[0].Type, "second": &n.ExpandReferences().Fields[0].Type,
			}
			for one := range all {
				for other := range all {
					if one == other {
						continue
					}
					a, b := *all[one], *all[other] // each pair starts from the slices as we made them
					grow(&a, "a")
					before := expandJSON(t, &a)
					grow(&b, "b")
					if expandJSON(t, &a) != before {
						t.Fatalf("size %d: an append to %s changed %s", size, other, one)
					}
				}
			}
		}
	})

	// A field's logicalType lifts onto the copy of a named type's definition
	// only: not onto an int that carries a name, a fixed with no name, or a
	// fixed in the Branches of a reference, where Schema writes Branches
	// for a union only. The pointer loop keeps the tree from expanding.
	t.Run("lift-only-onto-a-definition", func(t *testing.T) {
		loop := &SchemaNode{Type: "array"}
		loop.Items = loop
		decimal := map[string]any{"logicalType": "decimal", "precision": int64(4)}
		for _, c := range []struct {
			name  string
			typ   SchemaNode
			props map[string]any
		}{
			{"named-int", SchemaNode{Type: "int", Name: "x"}, map[string]any{"logicalType": "date"}},
			{"nameless-fixed", SchemaNode{Type: "fixed", Size: 16}, decimal},
			{"branch-of-a-reference", SchemaNode{Type: "Q", Branches: []SchemaNode{{Type: "fixed", Name: "F", Size: 16}}}, decimal},
		} {
			n := &SchemaNode{Type: "record", Name: "R", Fields: []SchemaField{{Name: "f", Type: c.typ, Props: c.props}, {Name: "l", Type: SchemaNode{Type: "array", Items: loop}}}}
			at := &n.ExpandReferences().Fields[0].Type
			if len(at.Branches) > 0 {
				at = &at.Branches[0]
			}
			if at.LogicalType != "" {
				t.Errorf("%s: the copy has LogicalType %q, want none", c.name, at.LogicalType)
			}
		}
	})

	// X and T are defined outside and inside the tree, and reference each
	// other. A reference to X with no stamp comes before the stamped one that
	// brings X in, and both close the cycle, so Z still expands.
	t.Run("outside-definition-named-first", func(t *testing.T) {
		outside := mustParse(t, `{"type":"record","name":"R","fields":[{"name":"t","type":{"type":"record","name":"T","fields":[{"name":"a","type":["null",{"type":"record","name":"X","fields":[{"name":"t","type":"T"}]}]}]}},{"name":"x","type":"X"}]}`).Root()
		z := SchemaNode{Type: "record", Name: "Z", Fields: []SchemaField{{Name: "v", Type: SchemaNode{Type: "int"}}}}
		unstamped := SchemaNode{Type: "record", Name: "T", Fields: []SchemaField{{Name: "a", Type: SchemaNode{Type: "union", Branches: []SchemaNode{{Type: "null"}, {Type: "X"}}}}}}
		fields := []SchemaField{{Name: "z", Type: z}, {Name: "z2", Type: SchemaNode{Type: "Z"}}, {Name: "p", Type: unstamped}, {Name: "q", Type: outside.Fields[1].Type}}
		for range 2 {
			e := (&SchemaNode{Type: "record", Name: "Top", Fields: fields}).ExpandReferences()
			if got := e.Fields[1].Type.Type; got != "record" {
				t.Errorf("with %s before %s, the reference to Z copied as %q, want the record", fields[2].Name, fields[3].Name, got)
			}
			fields[2], fields[3] = fields[3], fields[2]
		}

		// The tree's own T wins over the one defined inside an outside X.
		holdsT := mustParse(t, `{"type":"record","name":"R","fields":[{"name":"x","type":{"type":"record","name":"X","fields":[{"name":"t","type":{"type":"record","name":"T","fields":[{"name":"a","type":"int"}]}}]}},{"name":"r","type":"X"}]}`).Root()
		ownT := SchemaNode{Type: "record", Name: "T", Fields: []SchemaField{{Name: "own", Type: SchemaNode{Type: "int"}}}}
		e := (&SchemaNode{Type: "record", Name: "Top", Fields: []SchemaField{
			{Name: "t", Type: ownT}, {Name: "q", Type: holdsT.Fields[1].Type}, {Name: "r", Type: SchemaNode{Type: "T"}},
		}}).ExpandReferences()
		if got := e.Fields[2].Type.Fields; len(got) != 1 || got[0].Name != "own" {
			t.Errorf("the reference to T copied with fields %v, want the tree's own", got)
		}
	})

	// A reference from a Root tree whose own Type you then change is the type
	// you wrote, and no longer the definition it had: an int is an int, and
	// another name is a name that this node alone does not define.
	t.Run("retyped-reference", func(t *testing.T) {
		ref := mustParse(t, `{"type":"record","name":"R","fields":[{"name":"a","type":{"type":"fixed","name":"A","size":1}},{"name":"b","type":{"type":"fixed","name":"B","size":2}},{"name":"r","type":"A"}]}`).Root().Fields[2].Type
		if s, err := ref.Schema(); err != nil || string(s.Canonical()) != `{"name":"A","type":"fixed","size":1}` {
			t.Fatalf("the reference as Root returned it: %v, %v, want the fixed A", s, err)
		}
		ref.Type = "int"
		if s, err := ref.Schema(); err != nil || string(s.Canonical()) != `"int"` {
			t.Errorf("the reference with its Type set to int: %v, %v, want an int", s, err)
		}
		if e := ref.ExpandReferences(); e.Type != "int" || e.Size != 0 {
			t.Errorf("the reference with its Type set to int expands to %+v, want an int", e)
		}
		ref.Type = "B"
		if s, err := ref.Schema(); err == nil {
			t.Errorf("the reference with its Type set to B: %v, want an error, since the node defines no B", s)
		}
		// a.N written in b and changed to N names no type in b.
		r := mustParse(t, `{"type":"record","name":"b.R","fields":[{"name":"d","type":{"type":"fixed","name":"a.N","size":1}},{"name":"r","type":"a.N"}]}`).Root()
		r.Fields[1].Type.Type = "N"
		if s, err := r.Schema(); err == nil {
			t.Errorf("a.N written in b, retyped to N: %v, want an error", s)
		}
		if e := r.ExpandReferences(); e.Fields[1].Type.Type != "N" {
			t.Errorf("a.N written in b, retyped to N, expands to %q, want N", e.Fields[1].Type.Type)
		}
	})

	// In namespace a, the primitive int stays an int beside a fixed named
	// a.int, and the reference a.int is the fixed.
	t.Run("primitive-beside-namesake", func(t *testing.T) {
		root := mustParse(t, `{"type":"record","name":"R","namespace":"a","fields":[{"name":"t","type":{"type":"fixed","name":"int","size":1}},{"name":"p","type":"int"},{"name":"q","type":"a.int"}]}`).Root()
		if e := root.ExpandReferences(); e.Fields[1].Type.Type != "int" || e.Fields[2].Type.Type != "fixed" {
			t.Errorf("p and q expanded to %q and %q, want int and fixed", e.Fields[1].Type.Type, e.Fields[2].Type.Type)
		}
		if s, err := root.Fields[1].Type.Schema(); err != nil || string(s.Canonical()) != `"int"` {
			t.Errorf("the int extracted: %v, %v", s, err)
		}
	})

	// A namespace in Props that is no string leaves N in the null namespace,
	// so the reference expands, unless the walk runs out of budget on it.
	t.Run("props-namespace-no-string", func(t *testing.T) {
		deep := any("a")
		for range 5000 {
			deep = []any{deep}
		}
		for _, c := range []struct {
			name string
			ns   any
			want string
		}{
			{"int", 5, "fixed"},
			{"array", []any{"a"}, "fixed"},
			{"too-deep", deep, "fixed"},
			{"too-wide", make([]any, 1<<21), "N"},
		} {
			n := &SchemaNode{Type: "record", Name: "R", Fields: []SchemaField{
				{Name: "a", Type: SchemaNode{Type: "fixed", Name: "N", Size: 1, Props: map[string]any{"namespace": c.ns}}},
				{Name: "b", Type: SchemaNode{Type: "N"}},
			}}
			if got := n.ExpandReferences().Fields[1].Type.Type; got != c.want {
				t.Errorf("%s: the reference expanded to %q, want %q", c.name, got, c.want)
			}
		}
	})

	// Two Root trees whose definition of E was changed, to an int in one and
	// to an array of E in the other. A stamped reference is the changed type.
	// A reference with no stamp names no type, and beside references from both
	// trees nothing expands, since the array holds itself by name.
	t.Run("retyped-definition", func(t *testing.T) {
		root := func(to func(e *SchemaNode) SchemaNode) *SchemaNode {
			r := mustParse(t, `{"type":"record","name":"R","fields":[{"name":"e","type":{"type":"enum","name":"E","symbols":["A"]}},{"name":"r","type":"E"},{"name":"s","type":"E"}]}`).Root()
			r.Fields[0].Type = to(&r.Fields[1].Type)
			return r
		}
		toInt := root(func(*SchemaNode) SchemaNode { return SchemaNode{Type: "int", Name: "E"} })
		toArray := root(func(e *SchemaNode) SchemaNode { return SchemaNode{Type: "array", Name: "E", Items: e} })
		for _, c := range []struct {
			name string
			a, b SchemaNode
			want [2]string
		}{
			{"one tree", toInt.Fields[1].Type, toInt.Fields[2].Type, [2]string{"int", "int"}},
			{"beside a reference with no stamp", toInt.Fields[1].Type, SchemaNode{Type: "E"}, [2]string{"int", "E"}},
			{"two trees", toInt.Fields[1].Type, toArray.Fields[2].Type, [2]string{"E", "E"}},
			{"two trees, the array first", toArray.Fields[2].Type, toInt.Fields[1].Type, [2]string{"E", "E"}},
		} {
			e := (&SchemaNode{Type: "record", Name: "H", Fields: []SchemaField{{Name: "a", Type: c.a}, {Name: "b", Type: c.b}}}).ExpandReferences()
			if got := [2]string{e.Fields[0].Type.Type, e.Fields[1].Type.Type}; got != c.want {
				t.Errorf("%s: the references copied as %q, want %q", c.name, got, c.want)
			}
		}

		// The int is in the tree, and a reference beside it brings in the enum
		// of another Root tree. Nothing expands, so the int's reference does
		// not become the enum.
		enum := root(func(*SchemaNode) SchemaNode { return SchemaNode{Type: "enum", Name: "E", Symbols: []string{"A"}} })
		n := &SchemaNode{Type: "record", Name: "H", Fields: []SchemaField{{Name: "x", Type: *toInt}, {Name: "y", Type: enum.Fields[1].Type}}}
		if got := n.ExpandReferences().Fields[0].Type.Fields[1].Type.Type; got != "E" {
			t.Errorf("the reference to the int copied as %q, want E", got)
		}
	})

	// A decimal beside a fixed type's definition goes on the copies that
	// replace references to it, and not on the definition, nor on a copy at a
	// stray key that shares its node, whether or not anything expands.
	t.Run("lift-only-onto-a-replaced-reference", func(t *testing.T) {
		for _, withRef := range []bool{false, true} {
			n := &SchemaNode{Type: "record", Name: "R", Fields: []SchemaField{
				{Name: "f", Type: SchemaNode{Type: "fixed", Name: "D", Size: 4}, Props: map[string]any{"logicalType": "decimal", "precision": int64(4)}},
				{Name: "g", Type: SchemaNode{Type: "int"}},
			}}
			want := ""
			if withRef {
				n.Fields[1].Type, want = SchemaNode{Type: "D"}, "decimal"
			}
			n.Items = &n.Fields[0].Type
			e := n.ExpandReferences()
			if e.Fields[0].Type.LogicalType != "" || e.Items.LogicalType != "" || e.Fields[1].Type.LogicalType != want {
				t.Errorf("reference %v: the definition has LogicalType %q, the stray copy %q, and g %q; want none, none, and %q",
					withRef, e.Fields[0].Type.LogicalType, e.Items.LogicalType, e.Fields[1].Type.LogicalType, want)
			}
		}
	})

	// The same decimal beside a D at a stray key defines nothing, so it goes
	// on no copy of the D that the tree defines.
	t.Run("lift-at-a-stray-key", func(t *testing.T) {
		d := SchemaNode{Type: "fixed", Name: "D", Size: 4}
		n := &SchemaNode{Type: "record", Name: "R", Fields: []SchemaField{
			{Name: "d", Type: d},
			{Name: "s", Type: SchemaNode{Type: "int", Fields: []SchemaField{{Name: "f", Type: d, Props: map[string]any{"logicalType": "decimal", "precision": int64(4)}}}}},
			{Name: "r", Type: SchemaNode{Type: "D"}},
		}}
		if got := n.ExpandReferences().Fields[2].Type; got.Type != "fixed" || got.LogicalType != "" {
			t.Errorf("the reference copied as %q with LogicalType %q, want the fixed with none", got.Type, got.LogicalType)
		}
	})

	// A bare reference to Foo binds to a different definition under records
	// in two namespaces, so a node or a Fields slice that both records hold
	// has a copy per namespace; under two records of one namespace it has one
	// copy.
	t.Run("scope", func(t *testing.T) {
		for _, shared := range []string{"node", "fields"} {
			for _, qns := range []string{"b", "a"} {
				t.Run(shared+"/q-namespace="+qns, func(t *testing.T) {
					u := &SchemaNode{Type: "array", Items: &SchemaNode{Type: "Foo"}}
					pf := []SchemaField{{Name: "f", Type: SchemaNode{Type: "map", Values: u}}}
					qf := []SchemaField{{Name: "g", Type: SchemaNode{Type: "map", Values: u}}}
					// foo returns the copy of the reference to Foo in record
					// r's copy, and the copy of what both records hold.
					foo := func(r *SchemaNode) (*SchemaNode, any) {
						return r.Fields[0].Type.Values.Items, r.Fields[0].Type.Values
					}
					if shared == "fields" {
						pf = []SchemaField{{Name: "f", Type: SchemaNode{Type: "Foo"}}}
						qf = pf
						foo = func(r *SchemaNode) (*SchemaNode, any) { return &r.Fields[0].Type, &r.Fields[0] }
					}
					n := &SchemaNode{Type: "record", Name: "Top", Fields: []SchemaField{
						{Name: "fa", Type: SchemaNode{Type: "record", Name: "Foo", Namespace: "a", Fields: []SchemaField{{Name: "x", Type: SchemaNode{Type: "int"}}}}},
						{Name: "fb", Type: SchemaNode{Type: "record", Name: "Foo", Namespace: "b", Fields: []SchemaField{{Name: "y", Type: SchemaNode{Type: "string"}}}}},
						{Name: "p", Type: SchemaNode{Type: "record", Name: "P", Namespace: "a", Fields: pf}},
						{Name: "q", Type: SchemaNode{Type: "record", Name: "Q", Namespace: qns, Fields: qf}},
					}}
					e := n.ExpandReferences()
					fp, sp := foo(&e.Fields[2].Type)
					fq, sq := foo(&e.Fields[3].Type)
					if len(fp.Fields) == 0 || fp.Fields[0].Name != "x" {
						t.Errorf("under a.P, Foo expanded to %s, want a.Foo with field x", expandJSON(t, fp))
					}
					if want := map[string]string{"a": "x", "b": "y"}[qns]; len(fq.Fields) == 0 || fq.Fields[0].Name != want {
						t.Errorf("under %s.Q, Foo expanded to %s, want the definition with field %s", qns, expandJSON(t, fq), want)
					}
					if same := sp == sq; same != (qns == "a") {
						t.Errorf("what P and Q hold is one copy: %v; want %v", same, qns == "a")
					}
					s, err := n.Schema()
					es, eerr := e.Schema()
					if err != nil || eerr != nil || string(s.Canonical()) != string(es.Canonical()) {
						t.Errorf("Schema of n and of the copy differ:\n n:    %v %v\n copy: %v %v", s, err, es, eerr)
					}
				})
			}
		}
	})

	// One node x as an array's Items and as an int's Items, and one Fields
	// slice under a record and under an int: the array and the record follow
	// the reference, and the int's Items and Fields are stray keys, whose
	// bodies we copy without reading them for names.
	t.Run("stray", func(t *testing.T) {
		x := &SchemaNode{Type: "Foo"}
		fs := []SchemaField{{Name: "f", Type: SchemaNode{Type: "Foo"}}}
		n := &SchemaNode{Type: "record", Name: "Top", Fields: []SchemaField{
			{Name: "foo", Type: SchemaNode{Type: "record", Name: "Foo", Fields: []SchemaField{{Name: "v", Type: SchemaNode{Type: "int"}}}}},
			{Name: "arr", Type: SchemaNode{Type: "array", Items: x}},
			{Name: "int-items", Type: SchemaNode{Type: "int", Items: x}},
			{Name: "rec", Type: SchemaNode{Type: "record", Name: "R", Fields: fs}},
			{Name: "int-fields", Type: SchemaNode{Type: "int", Fields: fs}},
			{Name: "union", Type: SchemaNode{Type: "union", Branches: []SchemaNode{{Type: "Foo"}}}},
			{Name: "int-branches", Type: SchemaNode{Type: "int", Branches: []SchemaNode{{Type: "Foo"}}}},
		}}
		e := n.ExpandReferences()
		arr, stray := e.Fields[1].Type.Items, e.Fields[2].Type.Items
		if arr.Type != "record" || stray.Type != "Foo" || arr == stray || stray == x {
			t.Errorf("array Items %q, int Items %q (one copy: %v, x itself: %v); want the expanded record, and a copy of the reference", arr.Type, stray.Type, arr == stray, stray == x)
		}
		rec, strayFields := e.Fields[3].Type.Fields, e.Fields[4].Type.Fields
		if rec[0].Type.Type != "record" || strayFields[0].Type.Type != "Foo" || &rec[0] == &strayFields[0] || &strayFields[0] == &fs[0] {
			t.Errorf("record field %q, int field %q (one copy: %v, fs itself: %v); want the expanded record, and a copy of the reference", rec[0].Type.Type, strayFields[0].Type.Type, &rec[0] == &strayFields[0], &strayFields[0] == &fs[0])
		}
		if u, strayBranch := e.Fields[5].Type.Branches[0].Type, e.Fields[6].Type.Branches[0].Type; u != "record" || strayBranch != "Foo" {
			t.Errorf("union branch %q, int branch %q; want the expanded record, and a copy of the reference", u, strayBranch)
		}
	})

	// Schema writes Branches only for a union, so a definition or a reference
	// in another kind's Branches binds nothing, for Schema and for
	// ExpandReferences alike.
	t.Run("stray-branches", func(t *testing.T) {
		stray := func(b SchemaNode) SchemaNode { return SchemaNode{Type: "int", Branches: []SchemaNode{b}} }
		stamped := mustParse(t, `{"type":"record","name":"W","fields":[{"name":"d","type":{"type":"fixed","name":"D","size":1}},{"name":"r","type":"D"}]}`).Root().Fields[1].Type
		top := func(fs ...SchemaField) *SchemaNode { return &SchemaNode{Type: "record", Name: "Top", Fields: fs} }
		d := &SchemaNode{Type: "record", Name: "D", Fields: []SchemaField{{Name: "f", Type: stray(SchemaNode{Type: "D"})}}}
		for _, c := range []struct {
			name     string
			n        *SchemaNode
			converts bool
		}{
			{"only-definition", top(SchemaField{Name: "x", Type: stray(SchemaNode{Type: "fixed", Name: "D", Size: 1})}, SchemaField{Name: "r", Type: SchemaNode{Type: "D"}}), false},
			{"shadows-definition", top(SchemaField{Name: "d", Type: SchemaNode{Type: "fixed", Name: "D", Size: 2}},
				SchemaField{Name: "x", Type: stray(SchemaNode{Type: "fixed", Name: "D", Size: 4})}, SchemaField{Name: "r", Type: SchemaNode{Type: "D"}}), true},
			{"stamped-beside", top(SchemaField{Name: "x", Type: stray(SchemaNode{Type: "fixed", Name: "D", Size: 1})}, SchemaField{Name: "r", Type: stamped}), true},
			{"reference-back", top(SchemaField{Name: "a", Type: *d}, SchemaField{Name: "b", Type: SchemaNode{Type: "D"}}), true},
		} {
			t.Run(c.name, func(t *testing.T) {
				s, err := c.n.Schema()
				if (err == nil) != c.converts {
					t.Fatalf("Schema: %v, want converting %v", err, c.converts)
				}
				e := c.n.ExpandReferences()
				es, eerr := e.Schema()
				if fmt.Sprint(eerr) != fmt.Sprint(err) || err == nil && string(es.Canonical()) != string(s.Canonical()) {
					t.Errorf("ExpandReferences().Schema(): %v %v\nSchema: %v %v", es, eerr, s, err)
				}
				if last := e.Fields[len(e.Fields)-1].Type; c.converts && last.Type == "D" {
					t.Errorf("the reference stayed a reference; want the definition")
				}
			})
		}
	})

	// A named pointer cycle expands nothing, so the reference b stays. The
	// same tree without the cycle expands b to the one copy of Node's body.
	t.Run("cycle-and-reference", func(t *testing.T) {
		for _, cyclic := range []bool{true, false} {
			t.Run(fmt.Sprintf("cyclic=%v", cyclic), func(t *testing.T) {
				node := &SchemaNode{Type: "record", Name: "Node"}
				items := &SchemaNode{Type: "int"}
				if cyclic {
					items = node
				}
				node.Fields = []SchemaField{{Name: "v", Type: SchemaNode{Type: "int"}}, {Name: "children", Type: SchemaNode{Type: "array", Items: items}}}
				n := &SchemaNode{Type: "record", Name: "Top", Fields: []SchemaField{
					{Name: "a", Type: SchemaNode{Type: "array", Items: node}},
					{Name: "b", Type: SchemaNode{Type: "Node"}},
				}}
				e := n.ExpandReferences()
				def, b := e.Fields[0].Type.Items, &e.Fields[1].Type
				switch {
				case cyclic && b.Type != "Node":
					t.Errorf("b expanded to %q beside a pointer cycle", b.Type)
				case !cyclic && (b.Type != "record" || len(b.Fields) != 2 || &b.Fields[0] != &def.Fields[0]):
					t.Errorf("b is %q, want the one copy of Node's body", b.Type)
				}
				if cyclic && def.Fields[1].Type.Items != def {
					t.Errorf("the copy of the cycle does not close on the copy of Node")
				}
				s, err := n.Schema()
				es, eerr := e.Schema()
				if err != nil || eerr != nil || string(s.Canonical()) != string(es.Canonical()) {
					t.Errorf("Schema of n and of the copy differ:\n n:    %v %v\n copy: %v %v", s, err, es, eerr)
				}
			})
		}
	})

	// The doubling chain at 16 levels unfolds to 196,607 nodes, under the
	// ceiling, and at 17 to 393,215, over it.
	t.Run("ceiling", func(t *testing.T) {
		r16 := mustParse(t, expandDoublingSchema(16)).Root()
		e := r16.ExpandReferences()
		if got := expandCountNodes(e, 0); got != 3<<16-1 {
			t.Errorf("16 levels unfold to %d nodes, want %d", got, 3<<16-1)
		}
		if _, err := e.Schema(); err != nil {
			t.Errorf("the expanded 16 levels do not rebuild: %v", err)
		}
		r17 := mustParse(t, expandDoublingSchema(17)).Root()
		if got, want := expandCountNodes(r17.ExpandReferences(), 0), expandCountNodes(r17, 0); got != want {
			t.Errorf("17 levels came back with %d nodes, want the input's %d", got, want)
		}

		// A reference in a stray body stays the one node it is, so a record
		// of references to R15 at Items and Values of the 16 levels leaves the
		// copy under the ceiling.
		stray := &SchemaNode{Type: "record", Name: "S", Fields: []SchemaField{{Name: "a", Type: SchemaNode{Type: "R15"}}}}
		r16.Items, r16.Values = stray, stray
		if got := r16.ExpandReferences().Fields[1].Type.Type; got != "record" {
			t.Errorf("16 levels beside a stray reference to R15: b copied as %q, want the record", got)
		}
	})

	// A chain far past the depth bound comes back as a copy that owns every
	// node, built without recursing.
	t.Run("depth", func(t *testing.T) {
		deep := &SchemaNode{Type: "int"}
		for range 200_000 {
			deep = &SchemaNode{Type: "array", Items: deep}
		}
		a, b := deep.ExpandReferences(), deep
		for i := 0; b != nil; i++ {
			if a == nil || a == b || a.Type != b.Type {
				t.Fatalf("level %d: copy %v, receiver %v", i, a, b)
			}
			a, b = a.Items, b.Items
		}
		if a != nil {
			t.Fatalf("the copy runs deeper than the receiver")
		}

		// A definition X met first near the root and then through a
		// reference at the end of a chain of d arrays: the walk reaches X's
		// int at depth d+23, and the copy expands only within the bound.
		// With a reference to X before the chain, the walk reads X's size
		// from what it noted at that reference.
		for _, d := range []int{maxSchemaJSONDepth - 23, maxSchemaJSONDepth - 22} {
			for _, before := range []bool{false, true} {
				inner := &SchemaNode{Type: "int"}
				for range 20 {
					inner = &SchemaNode{Type: "array", Items: inner}
				}
				chain := &SchemaNode{Type: "X"}
				for range d {
					chain = &SchemaNode{Type: "array", Items: chain}
				}
				n := &SchemaNode{Type: "record", Name: "Top", Fields: []SchemaField{
					{Name: "a", Type: SchemaNode{Type: "record", Name: "X", Fields: []SchemaField{{Name: "c", Type: *inner}}}},
					{Name: "b", Type: *chain},
				}}
				if before {
					n.Fields = slices.Insert(n.Fields, 1, SchemaField{Name: "r", Type: SchemaNode{Type: "X"}})
				}
				end := &n.ExpandReferences().Fields[len(n.Fields)-1].Type
				for range d {
					end = end.Items
				}
				if expanded, want := end.Type == "record", d+23 <= maxSchemaJSONDepth; expanded != want {
					t.Errorf("a reference %d levels deep, one before it %v: expanded %v, want %v", d, before, expanded, want)
				}
			}
		}

		// A definition at the depth bound is one a reference can name.
		def := &SchemaNode{Type: "fixed", Name: "F", Size: 1}
		for range maxSchemaJSONDepth - 1 {
			def = &SchemaNode{Type: "array", Items: def}
		}
		n := &SchemaNode{Type: "record", Name: "Top", Fields: []SchemaField{{Name: "a", Type: *def}, {Name: "b", Type: SchemaNode{Type: "F"}}}}
		if got := n.ExpandReferences().Fields[1].Type.Type; got != "fixed" {
			t.Errorf("a reference to a fixed at the depth bound copied as %q, want the fixed", got)
		}
	})

	// Each form of reference, as the only one in its tree, expands: a tree
	// with no reference skips the passes, and mayReference must not skip a
	// tree with one.
	t.Run("only-reference", func(t *testing.T) {
		stamped := mustParse(t, `{"type":"record","name":"W","fields":[{"name":"d","type":{"type":"fixed","name":"D","size":1}},{"name":"r","type":"D"}]}`).Root().Fields[1].Type
		for _, c := range []struct {
			name     string
			def, ref SchemaNode
		}{
			{"short", SchemaNode{Type: "fixed", Name: "D", Namespace: "a", Size: 1}, SchemaNode{Type: "D"}},
			{"fullname", SchemaNode{Type: "fixed", Name: "D", Namespace: "a", Size: 1}, SchemaNode{Type: "a.D"}},
			{"kind-name", SchemaNode{Type: "fixed", Name: "record", Size: 1}, SchemaNode{Type: "record"}},
			{"kind-name-in-namespace", SchemaNode{Type: "fixed", Name: "record", Namespace: "a", Size: 1}, SchemaNode{Type: "record"}},
			{"union-name", SchemaNode{Type: "fixed", Name: "union", Size: 1}, SchemaNode{Type: "union"}},
			{"stamped", SchemaNode{Type: "int"}, stamped},
		} {
			t.Run(c.name, func(t *testing.T) {
				n := &SchemaNode{Type: "record", Name: "W", Namespace: "a", Fields: []SchemaField{{Name: "d", Type: c.def}, {Name: "r", Type: c.ref}}}
				if got := n.ExpandReferences().Fields[1].Type.Type; got != "fixed" {
					t.Errorf("the reference copied as %q, want the fixed definition", got)
				}
			})
		}
	})

	// References from two Root trees that define b.N, where one tree's b.N
	// nests in the record that a reference names, or the record names b.N in
	// turn: nothing expands, in any order, so a reference to one tree's b.N
	// does not become the other's, and Schema refuses the copy as it refuses
	// the tree.
	t.Run("two-roots-nested", func(t *testing.T) {
		inR := mustParse(t, `{"type":"record","name":"Top","fields":[
			{"name":"r","type":{"type":"record","name":"b.R","fields":[{"name":"a","type":{"type":"enum","name":"N","symbols":["A"]}},{"name":"b","type":"N"}]}},
			{"name":"x","type":"b.R"},{"name":"n","type":"b.N"}]}`).Root()
		alone := mustParse(t, `{"type":"record","name":"Top","fields":[{"name":"n","type":{"type":"enum","name":"b.N","symbols":["B"]}},{"name":"x","type":"b.N"},
			{"name":"w","type":{"type":"record","name":"W","fields":[{"name":"n","type":"b.N"}]}},{"name":"y","type":"W"}]}`).Root()
		r1, n1, n2, w2 := inR.Fields[1].Type, inR.Fields[2].Type, alone.Fields[1].Type, alone.Fields[3].Type
		// Two b.P that are written alike, whose b.N differ.
		named := func(symbol string) SchemaNode {
			return mustParse(t, `{"type":"record","name":"Top","fields":[{"name":"n","type":{"type":"enum","name":"b.N","symbols":["`+symbol+`"]}},
				{"name":"q","type":{"type":"record","name":"b.Q","fields":[{"name":"n","type":"N"}]}},
				{"name":"p","type":{"type":"record","name":"b.P","fields":[{"name":"q","type":"Q"}]}},{"name":"r","type":"b.P"}]}`).Root().Fields[3].Type
		}
		for _, c := range []struct {
			name string
			a, b SchemaNode
			want int // how many of the two expand
		}{
			{"nested, then named", r1, n2, 0},
			{"named, then nested", n2, r1, 0},
			{"nested, then named in a record", r1, w2, 0},
			{"named in a record, then nested", w2, r1, 0},
			{"named by a type both trees write alike", named("A"), named("B"), 0},
			{"nested and named in one tree", r1, n1, 2},
			{"named in a record and alone in one tree", w2, n2, 2},
		} {
			n := &SchemaNode{Type: "record", Name: "Holder", Fields: []SchemaField{{Name: "a", Type: c.a}, {Name: "b", Type: c.b}}}
			e := n.ExpandReferences()
			got := 0
			for _, f := range e.Fields {
				if isNamedKind(f.Type.Type) {
					got++
				}
			}
			_, err := n.Schema()
			_, eerr := e.Schema()
			if got != c.want || (err == nil) != (c.want == 2) || (eerr == nil) != (c.want == 2) {
				t.Errorf("%s: %d references expanded, want %d; Schema of the tree: %v, of the copy: %v", c.name, got, c.want, err, eerr)
			}
		}
	})

	// A record that defines D, beside references from two Root trees whose
	// stamps name the D of each tree: the record's own D stands in for both,
	// so both references expand.
	t.Run("two-roots", func(t *testing.T) {
		const w = `{"type":"record","name":"W","fields":[{"name":"d","type":{"type":"fixed","name":"D","size":1}},{"name":"r","type":"D"}]}`
		n := &SchemaNode{Type: "record", Name: "Top", Fields: []SchemaField{{Name: "d", Type: SchemaNode{Type: "fixed", Name: "D", Size: 1}},
			{Name: "a", Type: mustParse(t, w).Root().Fields[1].Type}, {Name: "b", Type: mustParse(t, w).Root().Fields[1].Type}}}
		e := n.ExpandReferences()
		for _, f := range e.Fields[1:] {
			if f.Type.Type != "fixed" {
				t.Errorf("%s copied as %q, want the fixed definition", f.Name, f.Type.Type)
			}
		}
	})
}
