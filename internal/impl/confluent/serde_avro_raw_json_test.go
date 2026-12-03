package confluent

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"

	"github.com/linkedin/goavro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

// The tests in this file compare the schema-directed reader with goavro.
// Correctness means: for every document, encoding through the reader gives the
// same bytes as NativeFromTextual followed by BinaryFromNative, or both reject
// the document.
//
// goavro encodes an Avro map with several entries in Go map iteration order, so
// two encodings of the same input can differ in byte order. Whenever a schema
// contains a map the outputs are compared by decoding them instead.

// avroOutcome is the result of encoding one document.
type avroOutcome struct {
	binary []byte
	err    error
}

func encodeDatum(codec *goavro.Codec, datum any, err error) avroOutcome {
	if err != nil {
		return avroOutcome{err: err}
	}
	binary, err := codec.BinaryFromNative(nil, datum)
	return avroOutcome{binary: binary, err: err}
}

// goavroOutcome encodes with goavro alone. It uses a fresh codec because
// goavro's union decoding keeps ordering state in the codec that earlier
// documents can change.
func goavroOutcome(tb testing.TB, schema string, doc []byte) avroOutcome {
	tb.Helper()
	codec, err := goavro.NewCodecForStandardJSONFull(schema)
	require.NoError(tb, err)
	return goavroOutcomeOn(codec, doc)
}

func goavroOutcomeOn(codec *goavro.Codec, doc []byte) avroOutcome {
	datum, _, err := codec.NativeFromTextual(doc)
	return encodeDatum(codec, datum, err)
}

// readerOutcome encodes with the reader alone, without the goavro fallback.
func readerOutcome(codec *goavro.Codec, reader *avroRawJSONReader, doc []byte) avroOutcome {
	datum, err := reader.read(doc)
	return encodeDatum(codec, datum, err)
}

// fallbackOutcome encodes the way the encoder does: the reader first, goavro
// for what the reader rejects.
func fallbackOutcome(codec *goavro.Codec, reader *avroRawJSONReader, doc []byte) avroOutcome {
	datum, err := avroNativeFromRawJSON(codec, reader, doc)
	return encodeDatum(codec, datum, err)
}

// sameOutcome reports whether both rejected, or both produced the same value.
// With compareDecoded the values are compared after decoding, for schemas
// whose encodings can differ in map entry order.
func sameOutcome(codec *goavro.Codec, compareDecoded bool, a, b avroOutcome) bool {
	if (a.err == nil) != (b.err == nil) {
		return false
	}
	if a.err != nil || bytes.Equal(a.binary, b.binary) {
		return true
	}
	if !compareDecoded {
		return false
	}
	x, _, errX := codec.NativeFromBinary(a.binary)
	y, _, errY := codec.NativeFromBinary(b.binary)
	// fmt prints maps in key order and NaN as NaN, unlike reflect.DeepEqual.
	return errX == nil && errY == nil && fmt.Sprintf("%#v", x) == fmt.Sprintf("%#v", y)
}

// differentialCase is one schema with the reader built for it.
type differentialCase struct {
	schema         string
	codec          *goavro.Codec
	reader         *avroRawJSONReader
	compareDecoded bool
}

func newDifferentialCase(tb testing.TB, schema string) differentialCase {
	tb.Helper()
	codec, err := goavro.NewCodecForStandardJSONFull(schema)
	require.NoError(tb, err)
	reader, err := newAvroRawJSONReader(schema)
	require.NoError(tb, err)
	return differentialCase{
		schema:         schema,
		codec:          codec,
		reader:         reader,
		compareDecoded: strings.Contains(schema, `"map"`),
	}
}

// differentialTally counts how the reader compared with goavro.
type differentialTally struct {
	identical  int // the same bytes
	bothReject int
	fallback   int // the reader rejects, goavro accepts, and the encoder falls back

	// unexplained holds every case where the reader accepted a document and
	// gave a different result than goavro, where the encoder's result differs
	// from goavro's, or where a document that is valid JSON needed the fallback.
	unexplained []string
}

// compare encodes doc every way and records the outcome. It returns goavro's
// outcome.
func (d *differentialTally) compare(tb testing.TB, c differentialCase, label string, doc []byte) avroOutcome {
	tb.Helper()
	want := goavroOutcome(tb, c.schema, doc)
	got := readerOutcome(c.codec, c.reader, doc)
	full := fallbackOutcome(c.codec, c.reader, doc)

	same := func(a, b avroOutcome) bool { return sameOutcome(c.codec, c.compareDecoded, a, b) }
	if !same(full, want) {
		d.unexplained = append(d.unexplained, "encoder differs from goavro: "+label)
	}
	switch {
	case same(got, want) && want.err == nil:
		d.identical++
	case same(got, want):
		d.bothReject++
	case got.err != nil && want.err == nil && !json.Valid(doc):
		d.fallback++
	default:
		d.unexplained = append(d.unexplained, fmt.Sprintf("%s: goavro err=%v bytes=%x, reader err=%v bytes=%x", label, want.err, want.binary, got.err, got.binary))
	}
	return want
}

func (d *differentialTally) add(o *differentialTally) {
	d.identical += o.identical
	d.bothReject += o.bothReject
	d.fallback += o.fallback
	d.unexplained = append(d.unexplained, o.unexplained...)
}

func (d *differentialTally) requireNoDifferences(t *testing.T) {
	t.Helper()
	t.Logf("identical bytes=%d, both reject=%d, reader rejects and encoder falls back=%d, unexplained=%d",
		d.identical, d.bothReject, d.fallback, len(d.unexplained))
	require.Empty(t, d.unexplained)
}

// requireProcessorMatchesGoavro encodes the documents through the
// schema_registry_encode processor and checks each message against goavro
// alone: the same bytes (after the wire format header), or an error with the
// same text. It returns goavro's outcome for each document.
func requireProcessorMatchesGoavro(t *testing.T, schema string, docs [][]byte) []avroOutcome {
	t.Helper()

	wants := make([]avroOutcome, len(docs))
	for i, doc := range docs {
		wants[i] = goavroOutcome(t, schema, doc)
	}
	requireProcessorMatchesOutcomes(t, schema, docs, wants)
	return wants
}

// requireProcessorMatchesOutcomes is requireProcessorMatchesGoavro for
// outcomes the caller has already computed.
func requireProcessorMatchesOutcomes(t *testing.T, schema string, docs [][]byte, wants []avroOutcome) {
	t.Helper()

	codec, err := goavro.NewCodecForStandardJSONFull(schema)
	require.NoError(t, err)
	compareDecoded := strings.Contains(schema, `"map"`)

	encoder, _ := newRawJSONTestEncoder(t, schema)
	out, errs := encodeBatch(t, encoder, docs)
	for i, doc := range docs {
		want := wants[i]
		if want.err != nil {
			require.Error(t, errs[i], "doc %.80q", doc)
			assert.Equal(t, want.err.Error(), errs[i].Error(), "doc %.80q", doc)
			continue
		}
		require.NoError(t, errs[i], "doc %.80q", doc)
		got := avroOutcome{binary: out[i][len(wireFrame(nil)):]}
		assert.True(t, sameOutcome(codec, compareDecoded, got, want), "doc %.80q: got %x want %x", doc, got.binary, want.binary)
		assert.Equal(t, wireFrame(nil), out[i][:len(wireFrame(nil))])
	}
}

// ---- Differential matrix ----------------------------------------------------

func singleFieldSchema(fieldType string) string {
	return avroTestRecord("Sample", avroTestField("v", fieldType))
}

// supportedFieldTypes are field types the reader supports, as the type of a
// field named v.
var supportedFieldTypes = []string{
	`"string"`, `"bytes"`, `"int"`, `"long"`, `"float"`, `"double"`, `"boolean"`, `"null"`,
	`["null","string"]`, `["null","bytes"]`, `["null","int"]`, `["null","long"]`, `["null","float"]`, `["null","double"]`, `["null","boolean"]`,
	`["string","null"]`, `["long","null"]`,
	`["null","int","long"]`, `["null","long","int"]`, `["int","long"]`, `["long","int"]`,
	`["null","long","double"]`, `["null","double","long"]`, `["null","int","double"]`, `["null","int","float"]`, `["null","long","float"]`,
	`["null","float","double"]`,
	`["null","double","string"]`, `["double","string"]`, `["float","string"]`, `["int","string"]`,
	`["null","int","string"]`, `["null","long","string","boolean"]`, `["null","int","long","float","double","string","boolean"]`,
	`["string","boolean"]`, `["boolean","double"]`,
	`{"type":"array","items":"int"}`, `{"type":"array","items":"string"}`, `{"type":"array","items":"double"}`, `{"type":"array","items":"boolean"}`,
	`{"type":"array","items":["null","long"]}`, `{"type":"array","items":["null","string"]}`, `{"type":"array","items":["int","long"]}`,
	`["null",{"type":"array","items":"long"}]`, `["null",{"type":"array","items":["null","string"]}]`, `["null",{"type":"array","items":"double"}]`,
	`{"type":"map","values":"long"}`, `{"type":"map","values":["null","double"]}`, `["null",{"type":"map","values":"string"}]`,
	`["null",{"type":"record","name":"Tag","fields":[{"name":"a","type":"long"},{"name":"b","type":["null","string"],"default":null}]}]`,
	`{"type":"record","name":"Tag","fields":[{"name":"a","type":"long"},{"name":"b","type":"string","default":"unset"}]}`,
	`["null",{"type":"record","name":"Tag","fields":[{"name":"a","type":["null","long"]}]},{"type":"array","items":"long"}]`,
	`["null",{"type":"record","name":"Tag","fields":[{"name":"a","type":"long"}]},{"type":"array","items":"string"}]`,
	`["null","string",{"type":"array","items":"string"}]`,
	`["boolean",{"type":"array","items":"long"},{"type":"map","values":"string"}]`,
	`{"type":"long","logicalType":"timestamp-millis"}`, `{"type":"long","logicalType":"timestamp-micros"}`,
	`{"type":"int","logicalType":"date"}`, `{"type":"int","logicalType":"time-millis"}`, `{"type":"long","logicalType":"time-micros"}`,
	`{"type":"array","items":{"type":"long","logicalType":"timestamp-millis"}}`,
}

// matrixValues are JSON texts for the value of the field v: type extremes,
// numbers around the limits of each Avro number type, every escape, containers
// of every shape, and malformed text.
var matrixValues = []string{
	`null`, `true`, `false`,
	`0`, `-0`, `1`, `-1`, `5`, `42`,
	`2147483647`, `2147483648`, `-2147483648`, `-2147483649`,
	`9007199254740992`, `9007199254740993`, `-9007199254740993`,
	`9223372036854775807`, `9223372036854775808`, `-9223372036854775808`, `-9223372036854775809`,
	`18446744073709551616`, `123456789012345678901234567890`,
	`1.5`, `1.0`, `-1.0`, `0.0`, `-0.0`, `0.1`, `100.25`,
	`1e3`, `1E3`, `1e+3`, `1e-3`, `1.5e300`, `1e308`, `1.7976931348623157e308`, `1e309`, `1e999`, `-1e999`, `1e9999`, `-1e9999`, `1e-400`, `5e-324`,
	`1e9990`, `1e999.5`, `1e9991`,
	`3.4028235e38`, `3.5e38`, `1e39`, `1000000000000000000000000000000000000000`,
	`""`, `"abc"`, `"a\"b"`, `"a\\b"`, `"a\/b"`, `"\b\f\n\r\t"`, `"\u00e9"`, `"\u00E9"`, `"é"`, `"😀"`, `"\ud83d\ude00"`,
	`"\ud800"`, `"\ud800A"`, `"\udc00"`, `"\u0000"`, `"\u12"`, `"\x"`, `"\q"`,
	`"héllo wörld ✓"`, `"null"`, `"true"`, `"12"`, `"1.5"`,
	"\"line\nbreak\"", "\"tab\there\"", "\"bad\xff\xfeutf8\"", "\"\x01ctl\"",
	`"` + strings.Repeat("x", 100000) + `"`,
	`"` + strings.Repeat("é\n", 5) + `"`,
	`[]`, `[ ]`, `[1]`, `[1,2,3]`, `["a"]`, `["a","b"]`, `[null]`, `[null,"a",null]`, `[[1]]`, `[1.5]`, `[1e999]`, `[true]`, `[1,]`, `[,1]`, `[1 2]`,
	`{}`, `{ }`, `{"a":1}`, `{"a":"x"}`, `{"a":null}`, `{"a":1,"a":2}`, `{"a":1,"b":"y"}`, `{"b":"y","a":1}`, `{"a":1,"a":"x"}`,
	`{"a":1,"extra":2}`, `{"a":1.5}`, `{"a":1e999}`, `{"b":"y"}`, `{"a":1,}`, `{"a" 1}`, `{"a":{"a":1}}`,
	`{"v":1}`, `{"v":"x"}`, `[{"a":1,"b":"x"}]`,
	`nul`, `tru`, `-`, `+1`, `.5`, `1.`, `1e`, `01`, `0x10`, `'a'`, `NaN`, `Infinity`,
}

// whitespaceVariants wrap a value, marked $V, in documents with whitespace of
// every kind (including the kinds only goavro accepts), a second root value and
// trailing text.
var whitespaceVariants = []string{
	`{"v": $V }`,
	" \n\t{ \"v\" :\r\n$V\t}\n ",
	"\v{\"v\":$V}",
	"{\"v\":\f$V}",
	"{\"v\":$V\x85}",
	"{\"v\":\xa0$V}",
	`{"v":$V} trailing`,
	`{"v":$V}{"v":$V}`,
	`{"v":$V`,
	`{"v":$V,}`,
	`{"w":$V}`,
	`{"v":$V,"v":$V}`,
	`{}`, ``, ` `, `{`,
}

// whitespaceValues are the values the whitespace variants are applied to.
var whitespaceValues = []string{`null`, `1`, `1.5`, `"x"`, `true`, `[]`, `[1]`, `{}`, `{"a":1}`, `1e999`}

func matrixDocuments() [][]byte {
	var docs [][]byte
	for _, v := range matrixValues {
		docs = append(docs, []byte(`{"v":`+v+`}`))
	}
	for _, v := range whitespaceValues {
		for _, variant := range whitespaceVariants {
			docs = append(docs, []byte(strings.ReplaceAll(variant, "$V", v)))
		}
	}
	return docs
}

func TestAvroRawJSONReaderMatchesGoavroMatrix(t *testing.T) {
	docs := matrixDocuments()

	var total differentialTally
	for _, fieldType := range supportedFieldTypes {
		schema := singleFieldSchema(fieldType)
		c := newDifferentialCase(t, schema)

		var tally differentialTally
		wants := make([]avroOutcome, len(docs))
		for i, doc := range docs {
			wants[i] = tally.compare(t, c, fmt.Sprintf("type=%s doc=%.80q", fieldType, doc), doc)
		}
		total.add(&tally)

		// goavro reorders the member list of a union as it reads documents.
		// For every supported schema the answers must not depend on the
		// documents read before, or the reader's fixed member choice would not
		// model goavro: read all documents on one codec forwards, then backwards.
		shared, err := goavro.NewCodecForStandardJSONFull(schema)
		require.NoError(t, err)
		for pass := range 2 {
			for k := range docs {
				i := k
				if pass == 1 {
					i = len(docs) - 1 - k
				}
				got := goavroOutcomeOn(shared, docs[i])
				assert.True(t, sameOutcome(c.codec, c.compareDecoded, got, wants[i]),
					"goavro result depends on earlier documents: type=%s doc=%.80q", fieldType, docs[i])
			}
		}

		requireProcessorMatchesGoavro(t, schema, docs)
	}
	total.requireNoDifferences(t)
	require.Positive(t, total.identical)
	require.Positive(t, total.bothReject)
	require.Positive(t, total.fallback)
}

// TestAvroRawJSONReaderRecordShapes covers record handling: defaults, absent,
// unknown and duplicate keys, nesting, named type references and whitespace.
func TestAvroRawJSONReaderRecordShapes(t *testing.T) {
	record := func(fields ...string) string { return avroTestRecord("Order", fields...) }

	tests := []struct {
		name   string
		schema string
		docs   []string
	}{
		{
			name: "defaults of every type with the field absent",
			schema: record(
				avroTestField("b", `"boolean"`, `true`), avroTestField("y", `"bytes"`, `"ab"`), avroTestField("d", `"double"`, `1.5`),
				avroTestField("f", `"float"`, `2.5`), avroTestField("i", `"int"`, `7`), avroTestField("l", `"long"`, `8`),
				avroTestField("s", `"string"`, `"x"`), avroTestField("un", `["null","int"]`, `null`), avroTestField("us", `["string","null"]`, `"hi"`),
				avroTestField("ul", `["long","null"]`, `5`), avroTestField("unn", `["null","string"]`, `"null"`),
				avroTestField("arr", `{"type":"array","items":"long"}`, `[1,2]`), avroTestField("mp", `{"type":"map","values":"string"}`, `{"k":"v"}`),
				avroTestField("ts", `{"type":"long","logicalType":"timestamp-millis"}`, `1000`),
			),
			docs: []string{
				`{}`, `{"b":false}`, `{"i":3,"l":4,"s":"q","un":9}`, `{"un":null,"us":null,"ul":null}`, `{"us":"x","ul":99,"unn":"z"}`,
				`{"arr":[],"mp":{}}`, `{"ts":-1500}`, `{"ts":0}`, `{"ts":9223372036854775807}`, `{"ts":-9223372036854775808}`,
			},
		},
		{
			name:   "a field without a default may be absent only if nullable with a default",
			schema: record(avroTestField("a", `"long"`), avroNullable("b", `"string"`), avroTestField("c", `["null","long"]`)),
			docs:   []string{`{}`, `{"a":1}`, `{"a":1,"c":null}`, `{"a":1,"c":2}`, `{"a":1,"b":"x","c":null}`, `{"c":null,"b":"x","a":1}`},
		},
		{
			name:   "unknown, duplicate and differently cased keys",
			schema: record(avroTestField("a", `"long"`)),
			docs:   []string{`{"a":1,"extra":2}`, `{"extra":1,"a":2}`, `{"a":1,"a":2}`, `{"a":1,"a":"x"}`, `{"A":1}`, `{"\u0061":1}`, `{"a":1,"\u0061":2}`},
		},
		{
			name: "nested records, arrays of records and maps",
			schema: record(
				avroTestField("in", avroTestRecord("Inner", avroNullable("x", `"double"`), avroTestField("tags", `{"type":"array","items":"string"}`))),
				avroNullable("list", `{"type":"array","items":"example.telemetry.Inner"}`),
				avroTestField("m", `{"type":"map","values":["null","Inner"]}`),
			),
			docs: []string{
				`{"in":{"tags":[]},"m":{}}`,
				`{"in":{"x":1,"tags":["a","b"]},"list":[{"tags":["c"]},{"x":2.5,"tags":[]}],"m":{"k":null,"j":{"tags":[]}}}`,
				`{"in":{"x":1e999,"tags":[]},"m":{}}`,
				`{"in":{"x":null,"tags":[]},"m":{"k":{"x":3,"tags":[]},"k":null}}`,
				`{"in":{"tags":[]},"list":[],"m":{}}`,
				`{"in":{"tags":[]},"list":[null],"m":{}}`,
				`{"in":{"tags":[1]},"m":{}}`,
				`{"in":[],"m":{}}`,
				`{"in":{"tags":[]},"m":[]}`,
			},
		},
		{
			name: "references to named records across namespaces",
			schema: `{"type":"record","name":"Top","namespace":"n.one","fields":[` +
				`{"name":"a","type":{"type":"record","name":"Leaf","namespace":"n.two","fields":[{"name":"v","type":"long"}]}},` +
				`{"name":"b","type":"n.two.Leaf"},{"name":"c","type":["null","n.two.Leaf"]},{"name":"d","type":{"type":"array","items":"n.two.Leaf"}}]}`,
			docs: []string{
				`{"a":{"v":1},"b":{"v":2},"c":null,"d":[]}`,
				`{"a":{"v":1},"b":{"v":2},"c":{"v":3},"d":[{"v":4}]}`,
				`{"a":{"v":1},"b":{"w":2},"c":null,"d":[]}`,
			},
		},
		{
			name: "an unqualified reference resolves in the enclosing namespace",
			schema: `{"type":"record","name":"Top","namespace":"n.one","fields":[` +
				`{"name":"a","type":{"type":"record","name":"Leaf","fields":[{"name":"v","type":"long"}]}},{"name":"b","type":"Leaf"}]}`,
			docs: []string{`{"a":{"v":1},"b":{"v":2}}`, `{"a":{"v":1},"b":{}}`},
		},
		{
			name:   "whitespace and trailing data around the root",
			schema: record(avroTestField("a", `["null","long"]`), avroTestField("b", `{"type":"array","items":"long"}`)),
			docs: []string{
				" \n\t{ \"a\" : 1 ,\r\n \"b\" : [ 1 , 2 ] } ", `{"a":1,"b":[1]} trailing garbage`, `{"a":1,"b":[1]}{"a":2}`,
				"\v{\"a\":1,\"b\":[]}", "{\"a\":1,\"b\":[\f1]}", "{\"a\":1,\"b\":[1] }", "", " ", "{", `{"a":1,"b":[1]`,
			},
		},
		{
			name:   "many fields",
			schema: record(manyNullableFields(70)...),
			docs: []string{
				manyFieldsDocument(70, false), manyFieldsDocument(70, true), `{"f0":1,"f0":2}`,
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := newDifferentialCase(t, test.schema)
			var tally differentialTally
			for _, doc := range test.docs {
				tally.compare(t, c, fmt.Sprintf("doc=%.80q", doc), []byte(doc))
			}
			tally.requireNoDifferences(t)

			docs := make([][]byte, len(test.docs))
			for i, d := range test.docs {
				docs[i] = []byte(d)
			}
			requireProcessorMatchesGoavro(t, test.schema, docs)
		})
	}
}

func manyNullableFields(n int) []string {
	fields := make([]string, n)
	for i := range fields {
		fields[i] = avroNullable(fmt.Sprintf("f%d", i), `"long"`)
	}
	return fields
}

// manyFieldsDocument sets every second of n fields, and with duplicate also
// repeats the last one set.
func manyFieldsDocument(n int, duplicate bool) string {
	var parts []string
	for i := 0; i < n; i += 2 {
		parts = append(parts, fmt.Sprintf(`"f%d":%d`, i, i))
	}
	if duplicate {
		parts = append(parts, fmt.Sprintf(`"f%d":1`, n-2))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

// ---- Randomised differential test -------------------------------------------

// documentGenerator builds documents from the JSON text of a schema, with its
// own small reading of the schema that does not use the reader's model. The
// documents are mostly valid and, when perturb is set, sometimes wrong: wrong
// types, odd numbers, missing, unknown and repeated keys, escapes.
type documentGenerator struct {
	rand    *rand.Rand
	perturb bool
	records map[string]map[string]any // record schemas by full and short name
	root    any
}

func newDocumentGenerator(tb testing.TB, seed int64, schema string) *documentGenerator {
	tb.Helper()
	g := &documentGenerator{rand: rand.New(rand.NewSource(seed)), records: map[string]map[string]any{}}
	require.NoError(tb, json.Unmarshal([]byte(schema), &g.root))
	g.collect(g.root, "")
	return g
}

// collect registers every record schema under its full and short name.
func (g *documentGenerator) collect(schema any, namespace string) {
	switch s := schema.(type) {
	case []any:
		for _, member := range s {
			g.collect(member, namespace)
		}
	case map[string]any:
		if s["type"] == "record" {
			name := s["name"].(string)
			if ns, ok := s["namespace"].(string); ok {
				namespace = ns
			}
			g.records[name] = s
			g.records[namespace+"."+name] = s
			for _, f := range s["fields"].([]any) {
				g.collect(f.(map[string]any)["type"], namespace)
			}
			return
		}
		for _, key := range []string{"type", "items", "values"} {
			if inner, ok := s[key]; ok {
				g.collect(inner, namespace)
			}
		}
	}
}

var perturbedScalars = []string{
	`null`, `true`, `false`, `0`, `-0`, `1`, `-7`, `2147483647`, `2147483648`, `-2147483649`, `9007199254740993`,
	`9223372036854775807`, `9223372036854775808`, `1.5`, `1.0`, `1e3`, `-2.5e-3`, `1e308`, `1e309`, `1e999`, `1e-400`, `3.5e38`,
	`""`, `"abc"`, `"a\"b\\c"`, `"é😀"`, `"\ud800"`, `"héllo"`, `"x\ny"`, `"\x"`, `[]`, `{}`, `[1,2]`, `{"a":1}`,
}

func (g *documentGenerator) scalar(typ string) string {
	r := g.rand
	switch typ {
	case "boolean":
		return []string{`true`, `false`}[r.Intn(2)]
	case "int":
		return fmt.Sprint(int32(r.Uint32()))
	case "long":
		return fmt.Sprint(int64(r.Uint64()) >> uint(r.Intn(60)))
	case "float", "double":
		if r.Intn(20) == 0 {
			return []string{`1e999`, `-1e999`, `null`}[r.Intn(3)]
		}
		return []string{fmt.Sprint(r.Intn(1000)), fmt.Sprintf("%g", r.NormFloat64()*1e3), fmt.Sprintf("%e", r.NormFloat64())}[r.Intn(3)]
	case "string", "bytes":
		return []string{`"abc"`, `"north-7"`, `"éx"`, `""`, `"a\nb"`, `"\"q\""`, `"日本語"`}[r.Intn(7)]
	}
	return `null`
}

func (g *documentGenerator) separator() string {
	return []string{",", ", ", " , ", ",\n"}[g.rand.Intn(4)]
}

func (g *documentGenerator) value(schema any) string {
	r := g.rand
	if g.perturb && r.Intn(12) == 0 {
		return perturbedScalars[r.Intn(len(perturbedScalars))]
	}
	switch s := schema.(type) {
	case string:
		if rec, ok := g.records[s]; ok {
			return g.record(rec)
		}
		return g.scalar(s)
	case []any:
		return g.value(s[r.Intn(len(s))])
	case map[string]any:
		switch t := s["type"].(type) {
		case string:
			switch t {
			case "record":
				return g.record(s)
			case "array":
				var parts []string
				for i, n := 0, r.Intn(4); i < n; i++ {
					parts = append(parts, g.value(s["items"]))
				}
				return "[" + strings.Join(parts, g.separator()) + "]"
			case "map":
				var parts []string
				for i, n := 0, r.Intn(4); i < n; i++ {
					key := i
					if g.perturb {
						key = r.Intn(5)
					}
					parts = append(parts, fmt.Sprintf("%q:%s", fmt.Sprintf("k%d", key), g.value(s["values"])))
				}
				return "{" + strings.Join(parts, g.separator()) + "}"
			}
			if rec, ok := g.records[t]; ok {
				return g.record(rec)
			}
			return g.scalar(t)
		default:
			return g.value(t)
		}
	}
	return `null`
}

func (g *documentGenerator) record(schema map[string]any) string {
	r := g.rand
	var parts []string
	for _, f := range schema["fields"].([]any) {
		field := f.(map[string]any)
		_, hasDefault := field["default"]
		if (g.perturb || hasDefault) && r.Intn(10) == 0 {
			continue
		}
		parts = append(parts, fmt.Sprintf("%q:%s", field["name"], g.value(field)))
	}
	if g.perturb && r.Intn(25) == 0 {
		parts = append(parts, `"unknown_key":1`)
	}
	if g.perturb && r.Intn(40) == 0 && len(parts) > 0 {
		parts = append(parts, parts[0])
	}
	r.Shuffle(len(parts), func(i, j int) { parts[i], parts[j] = parts[j], parts[i] })
	return "{" + strings.Join(parts, g.separator()) + "}"
}

func (g *documentGenerator) document() []byte {
	doc := g.value(g.root)
	if g.perturb && g.rand.Intn(30) == 0 {
		doc += " trailing"
	}
	return []byte(doc)
}

// manifestSchema has nested nullable arrays of records, and unions with
// several numeric members.
func manifestSchema() string {
	parcel := avroTestRecord("Parcel",
		avroTestField("sku", `"string"`),
		avroNullable("quantity", `"int"`),
		avroTestField("count", `["null","int","long"]`, "null"),
		avroNullable("dims", `{"type":"array","items":["null","double"]}`),
		avroTestField("note", `"bytes"`, `"n/a"`),
	)
	return avroTestRecord("Manifest",
		avroTestField("id", `"string"`),
		avroNullable("weight", `"double"`),
		avroTestField("reference", `["null","int","long"]`, "null"),
		avroTestField("label", `["null","double","string"]`, "null"),
		avroNullable("parcels", `{"type":"array","items":`+parcel+`}`),
		avroTestField("priority", `"float"`),
	)
}

// profileSchema has maps and the supported logical types.
func profileSchema() string {
	return avroTestRecord("Profile",
		avroNullable("name", `"string"`),
		avroNullable("attributes", `{"type":"map","values":["null","float","string"]}`),
		avroTestField("counters", `{"type":"map","values":"long"}`),
		avroTestField("created", `{"type":"long","logicalType":"timestamp-micros"}`, "0"),
		avroTestField("opened", `{"type":"long","logicalType":"timestamp-millis"}`),
		avroTestField("birthday", `{"type":"int","logicalType":"date"}`),
		avroTestField("wake", `{"type":"int","logicalType":"time-millis"}`),
		avroTestField("elapsed", `{"type":"long","logicalType":"time-micros"}`),
		avroNullable("score", `"double"`),
	)
}

func TestAvroRawJSONReaderMatchesGoavroRandomised(t *testing.T) {
	tests := []struct {
		name   string
		schema string
		count  int
	}{
		{name: "wide flat record", schema: flatReadingSchema(), count: 4000},
		{name: "nested nullable arrays of records", schema: manifestSchema(), count: 6000},
		{name: "maps and logical types", schema: profileSchema(), count: 6000},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := newDifferentialCase(t, test.schema)
			gen := newDocumentGenerator(t, 20240607, test.schema)

			var tally differentialTally
			for i := 0; i < test.count; i++ {
				gen.perturb = i%3 == 0
				doc := gen.document()
				tally.compare(t, c, fmt.Sprintf("doc %d: %.200q", i, doc), doc)
			}
			tally.requireNoDifferences(t)
			require.Positive(t, tally.identical)
			require.Positive(t, tally.bothReject)
		})
	}
}

// ---- Schema support ---------------------------------------------------------

func TestAvroRawJSONReaderSchemaSupport(t *testing.T) {
	supported := []string{
		flatReadingSchema(), nestedShipmentSchema(), manifestSchema(), profileSchema(),
	}
	for _, schema := range supported {
		_, err := newAvroRawJSONReader(schema)
		require.NoError(t, err)
	}

	field := func(typ string) string { return avroTestRecord("Sample", avroTestField("v", typ)) }
	tests := []struct {
		name   string
		schema string
		docs   []string
	}{
		{"enum", field(`{"type":"enum","name":"Mode","symbols":["idle","active"]}`), []string{`{"v":"idle"}`, `{"v":"other"}`}},
		{"enum in a union", field(`["null",{"type":"enum","name":"Mode","symbols":["idle","active"]}]`), []string{`{"v":"idle"}`, `{"v":null}`, `{"v":"other"}`}},
		{"fixed", field(`{"type":"fixed","name":"Key","size":2}`), []string{`{"v":"ab"}`, `{"v":"abc"}`}},
		{"decimal", field(`{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}`), []string{`{"v":"ab"}`, `{"v":5}`}},
		{"uuid", field(`{"type":"string","logicalType":"uuid"}`), []string{`{"v":"6ba7b810-9dad-11d1-80b4-00c04fd430c8"}`, `{"v":1}`}},
		{"logical type in a union", field(`["null",{"type":"long","logicalType":"timestamp-millis"}]`), []string{`{"v":5}`, `{"v":null}`, `{"v":"x"}`}},
		{"string with bytes", field(`["null","string","bytes"]`), []string{`{"v":"ab"}`, `{"v":null}`, `{"v":"é"}`, `{"v":1}`}},
		{
			"record with map",
			field(`["null",{"type":"record","name":"Tag","fields":[{"name":"a","type":"long"}]},{"type":"map","values":"long"}]`),
			[]string{`{"v":{"a":1}}`, `{"v":{"b":1}}`, `{"v":{}}`, `{"v":null}`},
		},
		{
			"two records",
			field(`["null",{"type":"record","name":"Tag","fields":[{"name":"a","type":"long"}]},{"type":"record","name":"Label","fields":[{"name":"a","type":"long"}]}]`),
			[]string{`{"v":{"a":1}}`, `{"v":{"b":1}}`, `{"v":null}`},
		},
		{"float with double and no null", field(`["float","double"]`), []string{`{"v":null}`, `{"v":1}`, `{"v":1.5}`}},
		{
			"recursive record",
			`{"type":"record","name":"Chain","fields":[{"name":"value","type":"long"},{"name":"next","type":["null","Chain"],"default":null}]}`,
			[]string{`{"value":1}`, `{"value":1,"next":{"value":2,"next":null}}`, `{"value":"x"}`},
		},
		{"array root", `{"type":"array","items":"long"}`, []string{`[1,2]`, `["x"]`}},
		{"union root", `["null","long"]`, []string{`null`, `5`, `"x"`}},
		{"primitive root", `"long"`, []string{`5`, `"x"`}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := newAvroRawJSONReader(test.schema)
			require.Error(t, err)

			// The encoder still encodes exactly as goavro does.
			docs := make([][]byte, len(test.docs))
			for i, d := range test.docs {
				docs[i] = []byte(d)
			}
			requireProcessorMatchesGoavro(t, test.schema, docs)
		})
	}
}

// ---- Processor ---------------------------------------------------------------

func TestSchemaRegistryEncodeAvroRawJSONEndToEnd(t *testing.T) {
	// Flat record: identical bytes, and the input comes back out of the
	// decoder.
	t.Run("flat record", func(t *testing.T) {
		schema := flatReadingSchema()
		encoder, decoder := newRawJSONTestEncoder(t, schema)

		docs := benchmarkDocs(60, flatReadingDoc)
		out, errs := encodeBatch(t, encoder, docs)
		for i, doc := range docs {
			require.NoError(t, errs[i])
			want := goavroOutcome(t, schema, doc)
			require.NoError(t, want.err)
			assert.Equal(t, wireFrame(want.binary), out[i], "doc %d", i)
		}
		requireRoundTrip(t, decoder, docs, out)
	})

	// Nested arrays of records, with unions of several numeric members.
	t.Run("nested arrays of records", func(t *testing.T) {
		schema := manifestSchema()
		encoder, decoder := newRawJSONTestEncoder(t, schema)

		docs := [][]byte{
			[]byte(`{"id":"m-1","weight":12.5,"reference":7,"label":"fragile","parcels":[{"sku":"A1","quantity":2,"count":3000000000,"dims":[1.5,null,2],"note":"top"},{"sku":"B2","quantity":null,"count":null,"dims":null,"note":"n/a"}],"priority":1.5}`),
			[]byte(`{"id":"m-2","weight":null,"reference":3000000000,"label":2.5,"parcels":null,"priority":0.25}`),
			[]byte(`{"id":"m-3","weight":0.5,"reference":null,"label":null,"parcels":[],"priority":2}`),
		}
		out, errs := encodeBatch(t, encoder, docs)
		for i, doc := range docs {
			require.NoError(t, errs[i])
			want := goavroOutcome(t, schema, doc)
			require.NoError(t, want.err)
			assert.Equal(t, wireFrame(want.binary), out[i], "doc %d", i)
		}
		requireRoundTrip(t, decoder, docs, out)
	})

	// Maps: entry order differs between encodings of the same input, so the
	// outputs are compared by decoding them.
	t.Run("maps", func(t *testing.T) {
		schema := avroTestRecord("Inventory",
			avroTestField("attributes", `{"type":"map","values":"string"}`),
			avroNullable("scores", `{"type":"map","values":["null","double"]}`),
			avroTestField("counts", `{"type":"map","values":"long"}`),
		)
		encoder, decoder := newRawJSONTestEncoder(t, schema)

		docs := [][]byte{
			[]byte(`{"attributes":{"color":"red","size":"large","shape":"round"},"scores":{"a":1.5,"b":null,"c":2.5},"counts":{"x":1,"y":2,"z":3}}`),
			[]byte(`{"attributes":{},"scores":null,"counts":{}}`),
		}
		out, errs := encodeBatch(t, encoder, docs)
		codec, err := goavro.NewCodecForStandardJSONFull(schema)
		require.NoError(t, err)
		for i, doc := range docs {
			require.NoError(t, errs[i])
			want := goavroOutcome(t, schema, doc)
			require.NoError(t, want.err)
			got := avroOutcome{binary: out[i][len(wireFrame(nil)):]}
			assert.True(t, sameOutcome(codec, true, got, want), "doc %d", i)
		}
		requireRoundTrip(t, decoder, docs, out)
	})
}

// requireRoundTrip decodes the encoded messages with schema_registry_decode and
// requires the JSON value of each to equal its input.
func requireRoundTrip(t *testing.T, decoder *schemaRegistryDecoder, docs, encoded [][]byte) {
	t.Helper()

	for i, e := range encoded {
		res, err := decoder.Process(t.Context(), service.NewMessage(e))
		require.NoError(t, err, "doc %d", i)
		require.Len(t, res, 1)
		decoded, err := res[0].AsBytes()
		require.NoError(t, err)
		assert.JSONEq(t, string(docs[i]), string(decoded), "doc %d", i)
	}
}

// TestSchemaRegistryEncodeAvroRawJSONInvalidDocuments requires the error for a
// document that does not match a supported schema to be goavro's own.
func TestSchemaRegistryEncodeAvroRawJSONInvalidDocuments(t *testing.T) {
	docs := [][]byte{
		[]byte(`{"id":12,"carrier":null,"weight_kg":null,"items":null}`),
		[]byte(`{"id":"s","carrier":7,"weight_kg":null,"items":null}`),
		[]byte(`{"id":"s","carrier":null,"weight_kg":null,"items":[{"sku":"x","quantity":1.5}]}`),
		[]byte(`{"id":"s","carrier":null,"weight_kg":null,"items":[{"sku":"x","quantity":"many"}]}`),
		[]byte(`{"id":"s","carrier":null,"weight_kg":null,"items":[{"quantity":1}]}`),
		[]byte(`{"id":"s","carrier":null,"weight_kg":null,"items":[],"extra":1}`),
		[]byte(`{"carrier":null,"weight_kg":null,"items":null}`),
		[]byte(`{"id":"s","carrier":null,"weight_kg":null,"items":[`),
		[]byte(`not json`),
		[]byte(``),
	}
	schema := nestedShipmentSchema()
	requireProcessorMatchesGoavro(t, schema, docs)

	_, errs := encodeBatch(t, mustEncoder(t, schema), docs)
	for i, err := range errs {
		assert.Error(t, err, "doc %d", i)
	}
}

func mustEncoder(t *testing.T, schema string) *schemaRegistryEncoder {
	t.Helper()
	encoder, _ := newRawJSONTestEncoder(t, schema)
	return encoder
}

// manifestDocs returns n valid documents of manifestSchema that use every
// numeric union member.
func manifestDocs(n int) [][]byte {
	references := []string{`7`, `3000000000`, `null`}
	labels := []string{`2.5`, `"fragile"`, `null`}
	docs := make([][]byte, n)
	for i := range docs {
		docs[i] = []byte(fmt.Sprintf(`{"id":"m-%d","weight":%d.5,"reference":%s,"label":%s,"parcels":[{"sku":"A%d","quantity":%d,"count":%s,"dims":[1.5,null,%d],"note":"top"}],"priority":1.5}`,
			i, i, references[i%3], labels[i%3], i, i%9, references[(i+1)%3], i))
	}
	return docs
}

// TestSchemaRegistryEncodeAvroRawJSONConcurrent encodes valid documents with one
// encoder from several goroutines. The encoder is used for the first time by the
// goroutines, so a document that reached goavro's union decoding would sort the
// member list shared by the codec and be reported by the race detector. The
// reader handles every document here, so nothing is reported. The test is only
// meaningful under the race detector.
func TestSchemaRegistryEncodeAvroRawJSONConcurrent(t *testing.T) {
	schema := manifestSchema()
	encoder, _ := newRawJSONTestEncoder(t, schema)
	docs := manifestDocs(64)

	// The expected bytes come from another encoder, so the encoder under test
	// is used for the first time by the concurrent goroutines.
	want, errs := encodeBatch(t, mustEncoder(t, schema), docs)
	for _, err := range errs {
		require.NoError(t, err)
	}

	const workers = 8
	results := make([][][]byte, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for range 20 {
				batch := make(service.MessageBatch, len(docs))
				for i, d := range docs {
					batch[i] = service.NewMessage(d)
				}
				res, err := encoder.ProcessBatch(t.Context(), batch)
				if !assert.NoError(t, err) {
					return
				}
				results[w] = results[w][:0]
				for _, m := range res[0] {
					b, err := m.AsBytes()
					assert.NoError(t, err)
					assert.NoError(t, m.GetError())
					results[w] = append(results[w], b)
				}
			}
		})
	}
	wg.Wait()

	for w := range results {
		assert.Equal(t, want, results[w], "worker %d", w)
	}
}

// TestSchemaRegistryEncodeAvroRawJSONConcurrentMixed encodes valid documents,
// documents the reader rejects but goavro accepts, and documents both reject,
// from several goroutines on one encoder, and requires every result to equal
// the result for the same document from a single-threaded pass on that encoder.
//
// goavro's union decoding sorts a member list shared by the codec, which is not
// safe for concurrent use. The single-threaded pass runs first, so that list is
// already in its final order when the goroutines start and goavro only reads it
// while reading the documents it handles (fallback and invalid ones). Documents
// the reader accepts never reach goavro. The race detector therefore reports
// only unsafe use in the reader and its callers, and equal results show that the
// reader keeps no per-document state in the shared reader.
func TestSchemaRegistryEncodeAvroRawJSONConcurrentMixed(t *testing.T) {
	schema := manifestSchema()
	encoder, _ := newRawJSONTestEncoder(t, schema)
	reader, err := newAvroRawJSONReader(schema)
	require.NoError(t, err)

	type kind int
	const (
		readerAccepts kind = iota // valid, read by the reader
		goavroAccepts             // rejected by the reader, accepted by goavro
		bothReject
	)
	var docs [][]byte
	var kinds []kind
	add := func(k kind, doc []byte) {
		docs = append(docs, doc)
		kinds = append(kinds, k)
	}
	for _, doc := range manifestDocs(32) {
		add(readerAccepts, doc)
		// Leading whitespace that only goavro accepts.
		add(goavroAccepts, append([]byte("\v"), doc...))
		add(bothReject, []byte(strings.Replace(string(doc), `"priority":1.5`, `"priority":"high"`, 1)))
		add(bothReject, doc[:len(doc)/2])
		add(bothReject, []byte(strings.TrimSuffix(string(doc), "}")+`,"extra":1}`))
	}

	// The single-threaded pass, which also puts goavro's shared union state in
	// its final order.
	want, wantErrs := encodeBatch(t, encoder, docs)
	for i, doc := range docs {
		_, readErr := reader.read(doc)
		switch kinds[i] {
		case readerAccepts:
			require.NoError(t, readErr, "doc %d", i)
			require.NoError(t, wantErrs[i], "doc %d", i)
		case goavroAccepts:
			require.Error(t, readErr, "doc %d", i)
			require.NoError(t, wantErrs[i], "doc %d", i)
		case bothReject:
			require.Error(t, readErr, "doc %d", i)
			require.Error(t, wantErrs[i], "doc %d", i)
		}
	}

	const workers = 8
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			// Each worker starts at a different document.
			order := make([]int, len(docs))
			for i := range order {
				order[i] = (i + w*7) % len(docs)
			}
			for round := range 10 {
				batch := make(service.MessageBatch, len(docs))
				for i, idx := range order {
					batch[i] = service.NewMessage(docs[idx])
				}
				res, err := encoder.ProcessBatch(t.Context(), batch)
				if !assert.NoError(t, err) {
					return
				}
				for i, m := range res[0] {
					idx := order[i]
					if wantErrs[idx] != nil {
						if assert.Error(t, m.GetError(), "worker %d round %d doc %d", w, round, idx) {
							assert.Equal(t, wantErrs[idx].Error(), m.GetError().Error(), "worker %d round %d doc %d", w, round, idx)
						}
						continue
					}
					if assert.NoError(t, m.GetError(), "worker %d round %d doc %d", w, round, idx) {
						got, err := m.AsBytes()
						assert.NoError(t, err)
						assert.Equal(t, want[idx], got, "worker %d round %d doc %d", w, round, idx)
					}
				}
			}
		})
	}
	wg.Wait()
}

// ---- Nesting limit ----------------------------------------------------------

// chainSchema returns a schema of depth+1 named records, R0 holding a long and
// each Ri holding one field of type R(i-1), so that a document can nest
// objects as deep as depth+1 although the schema is shallow. Every Ri is
// defined in an optional field of the root. With plain, the root also has a
// required field of type R<depth>, which is not below a union.
func chainSchema(depth int, plain bool) string {
	var fields []string
	for i := 0; i <= depth; i++ {
		var rec string
		if i == 0 {
			rec = `{"type":"record","name":"R0","fields":[{"name":"v","type":"long"}]}`
		} else {
			rec = fmt.Sprintf(`{"type":"record","name":"R%d","fields":[{"name":"c","type":"R%d"}]}`, i, i-1)
		}
		fields = append(fields, fmt.Sprintf(`{"name":"d%d","type":["null",%s],"default":null}`, i, rec))
	}
	if plain {
		fields = append(fields, fmt.Sprintf(`{"name":"p","type":"R%d"}`, depth))
	}
	return `{"type":"record","name":"Top","fields":[` + strings.Join(fields, ",") + `]}`
}

// chainDocument nests depth+1 objects in the field named field.
func chainDocument(field string, depth int) []byte {
	return []byte(fmt.Sprintf(`{%q:%s{"v":1}%s}`, field, strings.Repeat(`{"c":`, depth), strings.Repeat("}", depth+1)))
}

// TestSchemaRegistryEncodeAvroRawJSONNestingLimit nests records deeper and deeper
// around the limit encoding/json puts on every value below a union, which
// goavro applies and the reader must not exceed. Below a union goavro rejects
// documents beyond the limit; outside a union it accepts any depth, so the
// reader has to fall back there.
func TestSchemaRegistryEncodeAvroRawJSONNestingLimit(t *testing.T) {
	// encoding/json's maximum nesting depth, independent of the reader's own limit.
	const limit = 10000

	t.Run("below a union", func(t *testing.T) {
		// One schema serves every depth, as each depth has its own root field.
		schema := chainSchema(limit+1, false)
		depths := []int{10, limit - 3, limit - 2, limit - 1, limit, limit + 1}
		docs := make([][]byte, len(depths))
		for i, depth := range depths {
			docs[i] = chainDocument(fmt.Sprintf("d%d", depth), depth)
		}

		// The chain has no union whose member order goavro changes, so one codec
		// gives the same answers as a fresh one per document.
		codec, err := goavro.NewCodecForStandardJSONFull(schema)
		require.NoError(t, err)
		wants := make([]avroOutcome, len(docs))
		for i, doc := range docs {
			wants[i] = goavroOutcomeOn(codec, doc)
		}
		requireProcessorMatchesOutcomes(t, schema, docs, wants)
		for i, depth := range depths {
			// The union value holds depth+1 nested objects.
			require.Equal(t, depth+1 <= limit, wants[i].err == nil, "the limit applies where this test expects it, depth %d", depth)
		}

		// The reader itself reads a document just under the limit, so the fast
		// path is used at depth.
		reader, err := newAvroRawJSONReader(schema)
		require.NoError(t, err)
		got := readerOutcome(codec, reader, docs[1])
		require.NoError(t, got.err)
		assert.Equal(t, wants[1].binary, got.binary)
	})

	// Outside a union goavro accepts any depth.
	for _, depth := range []int{limit - 1, limit, limit + 1} {
		t.Run(fmt.Sprintf("outside a union/depth=%d", depth), func(t *testing.T) {
			schema := chainSchema(depth, true)
			doc := chainDocument("p", depth)
			codec, err := goavro.NewCodecForStandardJSONFull(schema)
			require.NoError(t, err)
			want := goavroOutcomeOn(codec, doc)
			require.NoError(t, want.err)
			requireProcessorMatchesOutcomes(t, schema, [][]byte{doc}, []avroOutcome{want})
		})
	}
}

// ---- Whitespace -------------------------------------------------------------

// TestAvroRawJSONReaderNonJSONWhitespace places the whitespace bytes that only
// goavro treats as whitespace (vertical tab, form feed, and the bytes 0x85 and
// 0xA0) in every position of arrays, records and maps, below a union and
// outside any union. Below a union encoding/json reads the value first and
// rejects them; outside it goavro accepts them and the reader falls back.
func TestAvroRawJSONReaderNonJSONWhitespace(t *testing.T) {
	record := `{"type":"record","name":"Tag","fields":[{"name":"a","type":"long"},{"name":"b","type":["null","string"],"default":null}]}`
	arrayDocs := []string{`{"v":$W[1,2]}`, `{"v":[$W1,2]}`, `{"v":[1$W,2]}`, `{"v":[1,$W2]}`, `{"v":[1,2$W]}`, `{"v":[$W]}`, `{"v":[1,2]$W}`, `{"v":$W[]}`}
	objectDocs := []string{
		`{"v":{$W"a":1}}`, `{"v":{"a"$W:1}}`, `{"v":{"a":$W1}}`, `{"v":{"a":1$W}}`, `{"v":{"a":1,$W"b":"x"}}`,
		`{"v":{"a":1$W,"b":"x"}}`, `{"v":{$W}}`, `{"v":$W{"a":1}}`, `{"v":{"a":1}$W}`,
	}
	mapDocs := []string{
		`{"v":{$W"k":1}}`, `{"v":{"k"$W:1}}`, `{"v":{"k":$W1}}`, `{"v":{"k":1$W}}`, `{"v":{"k":1,$W"j":2}}`, `{"v":{$W}}`, `{"v":$W{"k":1}}`,
	}
	fieldDocs := []string{`{$W"v":1}`, `{"v"$W:1}`, `{"v":$W1}`, `{"v":1$W}`, `{"v":1,$W}`, `$W{"v":1}`, `{"v":1}$W`}
	tests := []struct {
		name      string
		fieldType string
		docs      []string
	}{
		{"array below a union", `["null",{"type":"array","items":"int"}]`, arrayDocs},
		{"record below a union", `["null",` + record + `]`, objectDocs},
		{"map below a union", `["null",{"type":"map","values":"long"}]`, mapDocs},
		{"array outside a union", `{"type":"array","items":"int"}`, arrayDocs},
		{"record outside a union", record, objectDocs},
		{"map outside a union", `{"type":"map","values":"long"}`, mapDocs},
		{"scalar field", `["null","long"]`, fieldDocs},
	}
	var total differentialTally
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := singleFieldSchema(test.fieldType)
			c := newDifferentialCase(t, schema)
			var docs [][]byte
			var tally differentialTally
			for _, template := range test.docs {
				for _, ws := range []string{"\v", "\f", "\x85", "\xa0"} {
					doc := []byte(strings.ReplaceAll(template, "$W", ws))
					docs = append(docs, doc)
					tally.compare(t, c, fmt.Sprintf("doc=%q", doc), doc)
				}
			}
			tally.requireNoDifferences(t)
			requireProcessorMatchesGoavro(t, schema, docs)
			total.add(&tally)
		})
	}
	require.Positive(t, total.bothReject, "goavro rejects these bytes below a union")
	require.Positive(t, total.fallback, "goavro accepts these bytes outside a union")
}
