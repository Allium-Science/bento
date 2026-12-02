package message

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
)

var fastDecodeSeeds = []string{
	`{"address":"0xC36442b4a4522E871399CD717aBDD847Ab11FE88","block_number":250000001,"log_index":7,"topics":["0x30","0x01"],"data":"0x","removed":false,"x":null,"meta":{"source":"test","timestamp":1718000000000}}`,
	`{"a":1,"a":2}`, `{"a":{"b":[1,2,{"c":null}]}}`, `[]`, `{}`, `[{}]`, `[[]]`, `null`, `true`, `false`, `"s"`, `""`, `0`, `-0`, `1e400`, `-1E-400`,
	`123456789012345678901234567890`, `1.0`, `1.50`, `0.1e1`, `999`, `1000`, `-1`, `007`, `01`, `1.`, `.5`, `+1`, `0x10`, `NaN`, `Infinity`, `-`, `1e`, `1e+`, `-a`,
	`"\u0000"`, `"\ud83d\ude00"`, `"\ud83d"`, `"\udc00x"`, `"\u00e9\u2028\u2029"`, `"<a>&</a>"`, `"\/"`, `"\x"`, `"\u12"`, `"\`, `"abc`, `"a\"b"`, `"\\"`, `"\\\""`,
	"\"\xff\"", "\"a\xc3\"", "\"h\xc3\xa9llo\"", "\"tab\there\"", "\"nl\nhere\"", "\"\x12\\b0000\"", "{\"k\xff\":1}", `{"k\n":1}`, `{"é":"ü"}`,
	`{"a":1} `, ` {"a":1}`, "{\"a\":1}\n", "\t\r\n {\n\t\"a\" :\r 1 ,\n \"b\" : [ 1 , 2 ] }\n", `{"a":1}{"b":2}`, `{"a":1} x`, `1 2`, `[1,]`, `[,1]`, `{"a":}`, `{"a" 1}`, `{a:1}`, `{'a':1}`,
	`{"":1}`, `{"":-}`, `{"a":1,}`, `{,}`, `{"a"}`, `[1 2]`, `[`, `{`, `]`, `}`, `[[[[[[[[[[1]]]]]]]]]]`, ``, ` `, `nul`, `tru`, `nulll`, `truefalse`, `/*c*/1`, "\ufeff{}",
	`{"a":1e5,"b":1E+5,"c":-1.5e-3}`, `"\u0041\b\f\n\r\t\"\\"`, `[1,"a",true,null,{"k":[]}]`, `{"k":"` + strings.Repeat("x", 300) + `"}`,
	`{"` + strings.Repeat("k", 100) + `":1}`, strings.Repeat("[", 600) + strings.Repeat("]", 600),
	`{"a":{"b":{"c":{}}},"a":[]}`, `{"k":"\u00e9","k":"\ud800"}`, `{"a\u0062":1,"ab":2}`, "{\"a\":\"\x7f\"}", `[1,2,3,[4,5,[6]],{"a":[7,8]}]`,
	"[\"\u2028\",\"\xe2\x80\xa8\",\"\xed\xa0\x80\"]", `-0.0`, `1E5`, `[-]`, `[0e]`, `{"a":1,"b":}`, `{"a":1 "b":2}`,
}

// The fast decoder may decline a document, but one it finishes must be a
// document encoding/json accepts, with the same value.
func checkFastDecode(t *testing.T, raw []byte) {
	t.Helper()
	fast, ok := decodeJSONFast(raw)
	if !ok {
		return
	}
	std, err := decodeJSONStd(raw)
	if err != nil {
		t.Errorf("fast decoder accepted %q, encoding/json rejects it: %v", raw, err)
		return
	}
	if !reflect.DeepEqual(fast, std) {
		t.Errorf("decode %q:\n fast %#v\n std  %#v", raw, fast, std)
	}
}

func TestDecodeJSONFastMatchesStdlib(t *testing.T) {
	// Twice, so the second pass runs against warm key and size caches.
	for range 2 {
		for _, s := range fastDecodeSeeds {
			checkFastDecode(t, []byte(s))
		}
	}
}

func TestDecodeJSONFastIsUsed(t *testing.T) {
	for _, s := range []string{fastDecodeSeeds[0], `{"a":"h\u00e9\"llo","b":[1.5,-2e3]}`, " [ ] ", `"x"`} {
		if _, ok := decodeJSONFast([]byte(s)); !ok {
			t.Errorf("the fast decoder declined %s", s)
		}
	}
}

// A decoder is reused across messages. Nothing one document leaves behind may
// reach the next, and the result must not alias the input.
func TestDecodeJSONFastIsolation(t *testing.T) {
	raw := []byte(`{"key":"value","arr":["a","b"],"n":1234,"neg":-5,"f":1.5,"esc":"x\u00e9"}`)
	v, ok := decodeJSONFast(raw)
	if !ok {
		t.Fatal("declined")
	}
	for i := range raw {
		raw[i] = 'X'
	}
	// A declined array leaves elements on the stack.
	for _, bad := range []string{`["leak1","leak2",`, `[["a"],["b"],[`, `[1,2,{"a":["x","y"` + `}`, `["a" "b"]`} {
		if _, ok := decodeJSONFast([]byte(bad)); ok {
			t.Fatalf("accepted %q", bad)
		}
		// The decoder goes back to the pool. Whichever one comes out next
		// must hold nothing from that document.
		d := fastDecoderPool.Get().(*fastDecoder)
		if d.data != nil || len(d.stack) != 0 {
			t.Errorf("decoder kept state after declining %q: data=%q stack=%d", bad, d.data, len(d.stack))
		}
		for _, e := range d.stack[:cap(d.stack)] {
			if e != nil {
				t.Errorf("decoder kept a reference after declining %q: %#v", bad, e)
			}
		}
		fastDecoderPool.Put(d)
	}
	if got, ok := decodeJSONFast([]byte(`[1]`)); !ok || !reflect.DeepEqual(got, []any{smallJSONNumbers[1]}) {
		t.Fatalf("got %#v", got)
	}
	want := map[string]any{
		"key": "value", "arr": []any{"a", "b"}, "n": json.Number("1234"),
		"neg": json.Number("-5"), "f": json.Number("1.5"), "esc": "x\u00e9",
	}
	if !reflect.DeepEqual(v, want) {
		t.Fatalf("result changed after the input was overwritten: %#v", v)
	}
}

// The key and size caches belong to a decoder, not to a result: changing one
// result must not show up in another.
func TestDecodeJSONFastResultsAreIndependent(t *testing.T) {
	raw := []byte(`{"a":{"b":[1,2]},"c":"d"}`)
	one, _ := decodeJSONFast(raw)
	two, _ := decodeJSONFast(raw)
	one.(map[string]any)["a"].(map[string]any)["b"].([]any)[0] = "changed"
	one.(map[string]any)["new"] = true
	std, _ := decodeJSONStd(raw)
	if !reflect.DeepEqual(two, std) {
		t.Fatalf("a second result changed: %#v", two)
	}
}

// A wide object must not make every empty object after it expensive.
func TestDecodeJSONFastEmptyObjectsStayCheap(t *testing.T) {
	var wide strings.Builder
	wide.WriteString(`[{`)
	for i := range 120 {
		fmt.Fprintf(&wide, `%q:%d,`, fmt.Sprintf("key%d", i), i)
	}
	wide.WriteString(`"last":0}]`)
	if _, ok := decodeJSONFast([]byte(wide.String())); !ok {
		t.Fatal("declined the wide document")
	}
	const n = 2000
	doc := []byte("[" + strings.Repeat("{},", n-1) + "{}]")

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if _, ok := decodeJSONFast(doc); !ok {
		t.Fatal("declined")
	}
	runtime.ReadMemStats(&after)
	if per := (after.TotalAlloc - before.TotalAlloc) / n; per > 256 {
		t.Errorf("%d bytes allocated per empty object, want a small map header", per)
	}
}

func TestDecodeJSONFastConcurrent(t *testing.T) {
	var docs [][]byte
	for _, s := range fastDecodeSeeds {
		docs = append(docs, []byte(s))
	}
	for i := range 40 {
		docs = append(docs, fmt.Appendf(nil, `{"id":%d,"name":"n%d","tags":["a","b%d"],"nested":{"v":%d.5,"s":"h\u00e9llo %d"},"list":[%d,%d,%d]}`, i, i, i, i, i, i, i*7, i*13))
	}
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := range 200 {
				for k := range docs {
					// Each goroutine walks the documents from its own offset.
					raw := docs[(k+g*7+round)%len(docs)]
					// Decode a private copy so the check also catches a result
					// that still points into its input.
					in := append([]byte(nil), raw...)
					fast, ok := decodeJSONFast(in)
					for i := range in {
						in[i] = '#'
					}
					if !ok {
						continue
					}
					std, err := decodeJSONStd(raw)
					if err != nil {
						t.Errorf("fast decoder accepted %q, encoding/json rejects it: %v", raw, err)
						return
					}
					if !reflect.DeepEqual(fast, std) {
						t.Errorf("decode %q:\n fast %#v\n std  %#v", raw, fast, std)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
}

// With BENTO_USE_NUMBER=false the standard library decodes, numbers are float64.
func TestDecodeJSONWithoutUseNumber(t *testing.T) {
	orig := useNumber
	t.Cleanup(func() { useNumber = orig })

	raw := []byte(`{"a":1,"b":[2.5,-3],"c":"x"}`)

	useNumber = true
	got, err := decodeJSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]any{"a": json.Number("1"), "b": []any{json.Number("2.5"), json.Number("-3")}, "c": "x"}; !reflect.DeepEqual(got, want) {
		t.Errorf("useNumber: %#v", got)
	}

	useNumber = false
	got, err = decodeJSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]any{"a": float64(1), "b": []any{2.5, float64(-3)}, "c": "x"}; !reflect.DeepEqual(got, want) {
		t.Errorf("float64: %#v", got)
	}
}

// decodeJSON returns the same value or the same error as the standard library
// whether or not the fast path finishes the document.
func TestDecodeJSONMatchesStd(t *testing.T) {
	for _, s := range fastDecodeSeeds {
		got, gotErr := decodeJSON([]byte(s))
		want, wantErr := decodeJSONStd([]byte(s))
		if (gotErr == nil) != (wantErr == nil) || (gotErr != nil && gotErr.Error() != wantErr.Error()) {
			t.Errorf("%q: error %v, want %v", s, gotErr, wantErr)
			continue
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%q: %#v, want %#v", s, got, want)
		}
	}
}

func FuzzDecodeJSONFast(f *testing.F) {
	for _, s := range fastDecodeSeeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		checkFastDecode(t, raw)
		// Again with the caches this document just warmed.
		checkFastDecode(t, raw)
	})
}

// benchDecodeDocs is the built-in generic sample, or, when BENTO_BENCH_JSONL
// names a file, the documents in it, one per line.
func benchDecodeDocs(b *testing.B) [][]byte {
	if path := os.Getenv("BENTO_BENCH_JSONL"); path != "" {
		f, err := os.Open(path)
		if err != nil {
			b.Fatal(err)
		}
		defer f.Close()
		var docs [][]byte
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 0, 1<<20), 64<<20)
		for sc.Scan() {
			if line := sc.Bytes(); len(strings.TrimSpace(string(line))) > 0 {
				docs = append(docs, append([]byte(nil), line...))
			}
		}
		if err := sc.Err(); err != nil {
			b.Fatal(err)
		}
		if len(docs) == 0 {
			b.Fatalf("no documents in %s", path)
		}
		return docs
	}

	doc := map[string]any{
		"id": 1234567, "name": "sample record", "active": true, "score": 12.75, "parent": nil,
		"tags":    []any{"alpha", "beta", "gamma", "delta"},
		"owner":   map[string]any{"id": 42, "email": "someone@example.com", "roles": []any{"admin", "reader"}},
		"address": "0xC36442b4a4522E871399CD717aBDD847Ab11FE88",
		"note":    "a longer piece of ordinary text, long enough that scanning it takes more than a few bytes",
	}
	items := make([]any, 8)
	for i := range items {
		items[i] = map[string]any{"index": i, "value": float64(i) * 1.5, "label": fmt.Sprintf("item-%d", i), "flags": []any{true, false, nil}}
	}
	doc["items"] = items
	raw, err := json.Marshal(doc)
	if err != nil {
		b.Fatal(err)
	}
	return [][]byte{raw}
}

func BenchmarkDecodeJSON(b *testing.B) {
	docs := benchDecodeDocs(b)
	total := 0
	for _, d := range docs {
		total += len(d)
	}
	avg := int64(total / len(docs))

	b.Run("fast", func(b *testing.B) {
		b.SetBytes(avg)
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			if _, ok := decodeJSONFast(docs[i]); !ok {
				b.Fatal("declined")
			}
			if i++; i == len(docs) {
				i = 0
			}
		}
	})
	b.Run("std", func(b *testing.B) {
		b.SetBytes(avg)
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			if _, err := decodeJSONStd(docs[i]); err != nil {
				b.Fatal(err)
			}
			if i++; i == len(docs) {
				i = 0
			}
		}
	})
}
