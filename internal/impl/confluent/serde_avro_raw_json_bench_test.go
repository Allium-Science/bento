package confluent

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

// ---- Fixtures ---------------------------------------------------------------

const rawJSONTestSubject = "readings"

// rawJSONTestSchemaID is the id the fake registry gives the schema served for
// rawJSONTestSubject.
const rawJSONTestSchemaID = 7

// avroTestField renders a record field. A default is passed as JSON text.
func avroTestField(name, typ string, def ...string) string {
	s := fmt.Sprintf(`{"name":%q,"type":%s`, name, typ)
	if len(def) > 0 {
		s += `,"default":` + def[0]
	}
	return s + "}"
}

// avroNullable renders a union of null and typ, with the null default.
func avroNullable(name, typ string) string {
	return avroTestField(name, `["null",`+typ+`]`, "null")
}

func avroTestRecord(name string, fields ...string) string {
	return fmt.Sprintf(`{"type":"record","name":%q,"namespace":"example.telemetry","fields":[%s]}`, name, strings.Join(fields, ","))
}

// flatReadingSchema is a flat record of 28 fields, 17 of them nullable.
func flatReadingSchema() string {
	return avroTestRecord("Reading",
		avroTestField("id", `"string"`),
		avroTestField("device", `"string"`),
		avroTestField("site", `"string"`),
		avroTestField("kind", `"string"`),
		avroTestField("seq", `"long"`),
		avroTestField("taken_at", `"long"`),
		avroTestField("ok", `"boolean"`),
		avroTestField("count", `"int"`),
		avroTestField("level", `"double"`),
		avroTestField("ratio", `"float"`),
		avroTestField("payload", `"bytes"`),
		avroNullable("unit", `"string"`),
		avroNullable("note", `"string"`),
		avroNullable("batch", `"long"`),
		avroNullable("attempts", `"int"`),
		avroNullable("temperature", `"double"`),
		avroNullable("humidity", `"double"`),
		avroNullable("pressure", `"double"`),
		avroNullable("voltage", `"float"`),
		avroNullable("lat", `"double"`),
		avroNullable("lon", `"double"`),
		avroNullable("firmware", `"string"`),
		avroNullable("region", `"string"`),
		avroNullable("tag", `"string"`),
		avroNullable("flagged", `"boolean"`),
		avroNullable("latency_ms", `"long"`),
		avroNullable("signal", `"int"`),
		avroNullable("quality", `"double"`),
	)
}

// flatReadingDoc returns a document of about 600 bytes for flatReadingSchema.
// Every third nullable field is null.
func flatReadingDoc(i int) []byte {
	nullable := func(n int, v string) string {
		if (i+n)%3 == 0 {
			return "null"
		}
		return v
	}
	return []byte(fmt.Sprintf(`{"id":"reading-%06d","device":"sensor-%03d","site":"plant-north-%d","kind":"environment","seq":%d,"taken_at":%d,"ok":%t,"count":%d,"level":%d.25,"ratio":0.5,"payload":"c2Vuc29yLWJsb2I=","unit":%s,"note":%s,"batch":%s,"attempts":%s,"temperature":%s,"humidity":%s,"pressure":%s,"voltage":%s,"lat":%s,"lon":%s,"firmware":%s,"region":%s,"tag":%s,"flagged":%s,"latency_ms":%s,"signal":%s,"quality":%s}`,
		i, i%500, i%7, 1_000_000+i, 1_700_000_000_000+i*1000, i%2 == 0, i%100, i%40,
		nullable(0, `"celsius"`), nullable(1, `"calibrated against the reference unit"`), nullable(2, fmt.Sprint(9_000_000_000+i)),
		nullable(3, fmt.Sprint(i%5)), nullable(4, fmt.Sprintf("%d.375", 15+i%20)), nullable(5, fmt.Sprintf("%d.5", 30+i%50)),
		nullable(6, "1013.25"), nullable(7, "3.5"), nullable(8, "51.5072"), nullable(9, "-0.1276"),
		nullable(10, `"2.4.1-rc2"`), nullable(11, `"eu-west"`), nullable(12, `"calibration"`),
		nullable(13, "true"), nullable(14, fmt.Sprint(20+i%80)), nullable(15, fmt.Sprint(-60-i%30)), nullable(16, "0.97")))
}

// nestedShipmentSchema is a record with a nullable array of records that each
// have several nullable fields.
func nestedShipmentSchema() string {
	item := avroTestRecord("Item",
		avroTestField("sku", `"string"`),
		avroNullable("quantity", `"int"`),
		avroNullable("unit_price", `"double"`),
		avroNullable("discount", `"double"`),
		avroNullable("label", `"string"`),
		avroNullable("batch", `"long"`),
	)
	return avroTestRecord("Shipment",
		avroTestField("id", `"string"`),
		avroNullable("carrier", `"string"`),
		avroNullable("weight_kg", `"double"`),
		avroNullable("items", `{"type":"array","items":`+item+`}`),
	)
}

// nestedShipmentDoc returns a document of the nested schema with n items.
func nestedShipmentDoc(i, n int) []byte {
	items := make([]string, n)
	for j := range items {
		items[j] = fmt.Sprintf(`{"sku":"SKU-%05d","quantity":%d,"unit_price":%d.99,"discount":null,"label":"bin %d","batch":%d}`,
			i*100+j, 1+j%9, 5+j, j, 4_000_000_000+j)
	}
	return []byte(fmt.Sprintf(`{"id":"shipment-%d","carrier":"overland","weight_kg":%d.5,"items":[%s]}`, i, 10+i%90, strings.Join(items, ",")))
}

// newRawJSONTestEncoder returns an avro_raw_json encoder and decoder that
// resolve rawJSONTestSubject and its schema id through a fake registry.
func newRawJSONTestEncoder(tb testing.TB, schema string) (*schemaRegistryEncoder, *schemaRegistryDecoder) {
	tb.Helper()

	body, err := json.Marshal(map[string]any{"schema": schema, "id": rawJSONTestSchemaID})
	require.NoError(tb, err)

	urlStr := runSchemaRegistryServer(tb, func(path string) ([]byte, error) {
		switch path {
		case "/subjects/" + rawJSONTestSubject + "/versions/latest", fmt.Sprintf("/schemas/ids/%d", rawJSONTestSchemaID):
			return body, nil
		}
		return nil, fmt.Errorf("unknown path %v", path)
	})

	subj, err := service.NewInterpolatedString(rawJSONTestSubject)
	require.NoError(tb, err)

	encoder, err := newSchemaRegistryEncoder(urlStr, noopReqSign, nil, subj, true, false, &http.Transport{}, time.Hour, time.Hour, service.MockResources())
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = encoder.Close(tb.Context()) })

	decoder, err := newSchemaRegistryDecoder(urlStr, noopReqSign, nil, true, false, &http.Transport{}, false, service.MockResources())
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = decoder.Close(tb.Context()) })

	return encoder, decoder
}

// encodeBatch runs the documents through the encoder as one batch and returns
// the encoded bytes of each, or the error of each message that failed.
func encodeBatch(tb testing.TB, encoder *schemaRegistryEncoder, docs [][]byte) (out [][]byte, errs []error) {
	tb.Helper()

	batch := make(service.MessageBatch, len(docs))
	for i, d := range docs {
		batch[i] = service.NewMessage(d)
	}
	res, err := encoder.ProcessBatch(tb.Context(), batch)
	require.NoError(tb, err)
	require.Len(tb, res, 1)
	require.Len(tb, res[0], len(docs))

	out = make([][]byte, len(docs))
	errs = make([]error, len(docs))
	for i, m := range res[0] {
		if errs[i] = m.GetError(); errs[i] != nil {
			continue
		}
		out[i], err = m.AsBytes()
		require.NoError(tb, err)
	}
	return out, errs
}

// wireFrame prefixes an Avro payload with the registry wire format header.
func wireFrame(payload []byte) []byte {
	header := make([]byte, 5)
	binary.BigEndian.PutUint32(header[1:], rawJSONTestSchemaID)
	return append(header, payload...)
}

// ---- Benchmarks -------------------------------------------------------------

const rawJSONBenchBatch = 100

// benchmarkRawJSONEncode measures encoding batches of the documents through the
// schema_registry_encode processor with avro_raw_json enabled. With expectErrors
// every message is expected to fail, which measures the time to reach the error.
func benchmarkRawJSONEncode(b *testing.B, schema string, docs [][]byte, expectErrors bool) {
	encoder, _ := newRawJSONTestEncoder(b, schema)

	// Resolve the schema once so the loop measures encoding only.
	_, _ = encodeBatch(b, encoder, docs[:1])

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch := make(service.MessageBatch, rawJSONBenchBatch)
		for j := range batch {
			batch[j] = service.NewMessage(docs[(i*rawJSONBenchBatch+j)%len(docs)])
		}
		res, err := encoder.ProcessBatch(b.Context(), batch)
		if err != nil {
			b.Fatal(err)
		}
		if failed := res[0][0].GetError() != nil; failed != expectErrors {
			b.Fatalf("message failed = %v, want %v: %v", failed, expectErrors, res[0][0].GetError())
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rawJSONBenchBatch), "ns/msg")
}

func benchmarkDocs(count int, doc func(i int) []byte) [][]byte {
	docs := make([][]byte, count)
	for i := range docs {
		docs[i] = doc(i)
	}
	return docs
}

func BenchmarkSchemaRegistryEncodeRawJSONFlat(b *testing.B) {
	benchmarkRawJSONEncode(b, flatReadingSchema(), benchmarkDocs(200, flatReadingDoc), false)
}

func BenchmarkSchemaRegistryEncodeRawJSONNestedArray(b *testing.B) {
	for _, items := range []int{5, 30} {
		b.Run(fmt.Sprintf("items=%d", items), func(b *testing.B) {
			docs := benchmarkDocs(200, func(i int) []byte { return nestedShipmentDoc(i, items) })
			benchmarkRawJSONEncode(b, nestedShipmentSchema(), docs, false)
		})
	}
}

// BenchmarkSchemaRegistryEncodeRawJSONInvalid measures the time to reach the
// error for documents that do not match the schema, with the wrong type in the
// first field, in the last field and in the last item of a long array.
func BenchmarkSchemaRegistryEncodeRawJSONInvalid(b *testing.B) {
	b.Run("flat/first field", func(b *testing.B) {
		docs := benchmarkDocs(200, func(i int) []byte {
			doc := string(flatReadingDoc(i))
			return []byte(`{"id":12` + doc[strings.Index(doc, `,"device"`):])
		})
		benchmarkRawJSONEncode(b, flatReadingSchema(), docs, true)
	})
	b.Run("flat/last field", func(b *testing.B) {
		docs := benchmarkDocs(200, func(i int) []byte {
			doc := string(flatReadingDoc(i))
			return []byte(doc[:strings.LastIndex(doc, `"quality":`)] + `"quality":"high"}`)
		})
		benchmarkRawJSONEncode(b, flatReadingSchema(), docs, true)
	})
	b.Run("nested/last item", func(b *testing.B) {
		docs := benchmarkDocs(200, func(i int) []byte {
			doc := string(nestedShipmentDoc(i, 30))
			return []byte(strings.Replace(doc, `"batch":4000000029}]`, `"batch":"x"}]`, 1))
		})
		benchmarkRawJSONEncode(b, nestedShipmentSchema(), docs, true)
	})
}

// BenchmarkSchemaRegistryEncodeRawJSONUnsupportedSchema measures a schema the
// schema-directed reader does not model (it has an enum), so every message is
// read by goavro.
func BenchmarkSchemaRegistryEncodeRawJSONUnsupportedSchema(b *testing.B) {
	schema := strings.Replace(flatReadingSchema(), `"fields":[`,
		`"fields":[`+avroTestField("mode", `{"type":"enum","name":"Mode","symbols":["idle","active"]}`)+",", 1)
	docs := benchmarkDocs(200, func(i int) []byte {
		return []byte(strings.Replace(string(flatReadingDoc(i)), "{", `{"mode":"active",`, 1))
	})
	benchmarkRawJSONEncode(b, schema, docs, false)
}
