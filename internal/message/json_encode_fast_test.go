package message

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"
	"unicode"
)

var fastEncodeSeeds = []string{
	`{"address":"0xC36442b4a4522E871399CD717aBDD847Ab11FE88","block_number":250000001,"topics":["0x30","0x01"],"data":"0x","meta":{"mode":"realtime","timestamp":1718000000000}}`,
	`{"b":1,"a":2,"aa":3,"B":4,"":5,"é":6,"z":{"y":1,"x":[{"q":1,"p":2}]}}`, `[]`, `{}`, `null`, `true`, `"s"`, `0`, `-0`, `1e400`,
	`123456789012345678901234567890`, `1.0`, `1.50`, `-1.5e-3`, `1E+5`, `"\u0000"`, `"\ud83d\ude00"`, `"\ud83d"`,
	`"\u00e9\u2028\u2029"`, `"<a>&</a>"`, `"\/"`, "\"a\xffb\"", `"\u0041\b\f\n\r\t\"\\"`, `"\u007f\u0080\u001f"`,
	`{"k\n":"v\t","\u2028":1}`, `[1.5,0.000001,0.0000001,1e21,1e20,123456789.125,-0.0,5e-324,1.7976931348623157e308]`,
	`[[[[[[[[[[1]]]]]]]]]]`,
	`{"\uffff":1,"\ud83d\ude00":2,"\ue000":3,"a":5,"A":6," ":7,"\u007f":8}`,
}

// retype swaps json.Number leaves for the Go number types bloblang and jq
// leave in a structured message.
func retype(v any, salt int) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			out[k] = retype(e, salt+len(k))
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = retype(e, salt+i)
		}
		return out
	case json.Number:
		f, err := t.Float64()
		if err != nil {
			return t
		}
		switch salt % 5 {
		case 0:
			return f
		case 1:
			return int64(f)
		case 2:
			return int(f)
		case 3:
			return uint64(math.Abs(f))
		}
	}
	return v
}

// The fast encoder may decline a value, but what it writes must be exactly
// what encoding/json writes.
func checkFastEncode(t *testing.T, v any) {
	t.Helper()
	fast, ok := encodeJSONFast(v)
	if !ok {
		return
	}
	if std := encodeJSONStd(v); !bytes.Equal(fast, std) {
		t.Errorf("encode %#v:\n fast %s\n std  %s", v, fast, std)
	}
}

func TestEncodeJSONFastMatchesStdlib(t *testing.T) {
	for _, s := range fastEncodeSeeds {
		v, err := decodeJSON([]byte(s))
		if err != nil {
			continue
		}
		checkFastEncode(t, v)
		for salt := range 5 {
			checkFastEncode(t, retype(v, salt))
		}
	}
	for _, v := range []any{
		math.NaN(), math.Inf(1), math.Inf(-1), 1e21, 1e20, 1e-7, 1e-6, 0.1, float32(0.1), 100.0, math.Copysign(0, -1),
		123456789.0, 1e100, 1.5e-10, -2.5e-9, 5e-324, math.MaxFloat64, float64(1<<53 + 1),
		int64(math.MinInt64), uint64(math.MaxUint64), int(-7), int32(3), []byte("bytes"), "a\xffb", "<>&\u2028", "\x00\x1f\x7f",
		map[string]any{"b": 1, "a": []any{nil, true, "x"}, "\xff": 1}, json.Number("1.50"), json.Number(""), json.Number("abc"),
		json.Number("01"), json.Number("1."), json.Number("-"), json.Number("1e"), json.Number("+1"), json.Number(" 1"),
		map[string]any(nil), []any(nil), []any{}, map[string]any{}, nil, []string{"a"}, map[string]string{"b": "1"},
		time.Unix(0, 0).UTC(), map[any]any{"a": 1}, struct{ A int }{1},
	} {
		checkFastEncode(t, v)
	}
}

func TestEncodeJSONFastIsUsed(t *testing.T) {
	v, err := decodeJSON([]byte(fastEncodeSeeds[0]))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := encodeJSONFast(v); !ok {
		t.Fatal("the fast encoder declined an ordinary decoded document")
	}
}

// The wrapper keeps encodeJSON's contract: no trailing newline, nil when the
// document cannot be encoded, and standard output for what the fast path
// declines.
func TestEncodeJSONWrapper(t *testing.T) {
	for _, s := range fastEncodeSeeds {
		v, err := decodeJSON([]byte(s))
		if err != nil {
			continue
		}
		got, want := encodeJSON(v), encodeJSONStd(v)
		if !bytes.Equal(got, want) {
			t.Errorf("encodeJSON(%s):\n got  %s\n want %s", s, got, want)
		}
		if len(got) > 0 && got[len(got)-1] == '\n' {
			t.Errorf("encodeJSON(%s) kept the trailing newline", s)
		}
	}
	for _, v := range []any{math.NaN(), math.Inf(1), json.Number("abc"), func() {}, make(chan int)} {
		if got := encodeJSON(v); got != nil {
			t.Errorf("encodeJSON(%#v) = %s, want nil", v, got)
		}
	}
	// Declined values come out as the standard path writes them.
	for _, v := range []any{
		map[string]any(nil), []any(nil), map[string]any{"a": "\x00"}, "\xff", "\u2028", []float32{1.5}, []byte("b"),
		map[string]any{"a": []any{map[string]any(nil)}},
	} {
		if got, want := encodeJSON(v), encodeJSONStd(v); !bytes.Equal(got, want) {
			t.Errorf("encodeJSON(%#v) = %s, want %s", v, got, want)
		}
	}
	if got := string(encodeJSON(map[string]any(nil))); got != "null" {
		t.Errorf("encodeJSON(nil map) = %s", got)
	}
	if got := string(encodeJSON("<&>")); got != `"<&>"` {
		t.Errorf("encodeJSON escaped HTML: %s", got)
	}
}

func TestEncodeJSONFastDepth(t *testing.T) {
	for _, depth := range []int{1, 100, 510, 511, 512, 513, 600, 1001, 1100} {
		var arr, obj any = []any{}, map[string]any{}
		for range depth {
			arr = []any{arr}
			obj = map[string]any{"k": obj}
		}
		checkFastEncode(t, arr)
		checkFastEncode(t, obj)
		if got, want := encodeJSON(obj), encodeJSONStd(obj); !bytes.Equal(got, want) {
			t.Errorf("depth %d: encodeJSON differs from the standard path", depth)
		}
	}

	cycle := map[string]any{}
	cycle["self"] = cycle
	if got, want := encodeJSON(cycle), encodeJSONStd(cycle); !bytes.Equal(got, want) {
		t.Errorf("cycle: got %.40s, want %.40s", got, want)
	}
}

// Every rune and every byte, as a value and as a key, and every float around
// the formatting boundaries.
func TestEncodeJSONFastExhaustive(t *testing.T) {
	if testing.Short() {
		t.Skip("exhaustive check")
	}
	for r := rune(0); r <= unicode.MaxRune; r++ {
		s := "a" + string(r) + "b"
		checkFastEncode(t, s)
		checkFastEncode(t, map[string]any{s: s})
	}
	for b := range 256 {
		s := "a" + string([]byte{byte(b)}) + "b"
		checkFastEncode(t, s)
		checkFastEncode(t, map[string]any{s: s})
	}

	check := func(f float64) {
		checkFastEncode(t, f)
		checkFastEncode(t, -f)
		checkFastEncode(t, []any{f, map[string]any{"f": f}})
	}
	for _, f := range []float64{
		0, 1, 0.1, 0.5, 1e-6, 1e-7, 1e21, 1e20, 5e-324, math.SmallestNonzeroFloat64, math.MaxFloat64,
		1 << 53, 1<<53 + 2, 1e15, 1e16, 1e17, 123456789012345680000, 0.000001234, 1.5e-9, 9.999999999999999e20,
	} {
		check(f)
	}
	for e := -330; e <= 310; e++ {
		f, _ := strconv.ParseFloat("1e"+strconv.Itoa(e), 64)
		for _, g := range []float64{f, math.Nextafter(f, 0), math.Nextafter(f, math.Inf(1)), f * 9.5, f * 1.5} {
			check(g)
		}
	}
	rng := rand.New(rand.NewPCG(1, 2))
	for range 300000 {
		check(math.Float64frombits(rng.Uint64()))
	}
	for range 100000 {
		check(float64(rng.Int64N(1<<53)) / float64(rng.Int64N(1000000)+1))
	}
	for range 100000 {
		n := int64(rng.Uint64())
		checkFastEncode(t, n)
		checkFastEncode(t, int(n))
		checkFastEncode(t, uint64(n))
	}
}

// Many goroutines share the encoder pool, each encoding its own trees and
// checking them against the standard path. Run with -race.
func TestEncodeJSONFastConcurrent(t *testing.T) {
	const goroutines, rounds = 32, 200
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Go(func() {
			trees := make([]any, 0, len(fastEncodeSeeds))
			for i, s := range fastEncodeSeeds {
				v, err := decodeJSON([]byte(s))
				if err != nil {
					continue
				}
				if (g+i)%2 == 0 {
					v = retype(v, g+i)
				}
				trees = append(trees, map[string]any{
					fmt.Sprintf("goroutine-%d", g): v,
					"nested":                       []any{v, map[string]any{fmt.Sprint(i): v}},
				})
			}
			for r := range rounds {
				v := trees[(g+r)%len(trees)]
				fast, ok := encodeJSONFast(v)
				if !ok {
					continue
				}
				if std := encodeJSONStd(v); !bytes.Equal(fast, std) {
					t.Errorf("goroutine %d round %d:\n fast %s\n std  %s", g, r, fast, std)
					return
				}
			}
		})
	}
	wg.Wait()
}

// The result must not share memory with the pooled buffer: later encodes, and
// writes by the caller, must not change it.
func TestEncodeJSONFastResultIsNotAliased(t *testing.T) {
	first, err := decodeJSON([]byte(`{"a":"first","b":[1,2,3]}`))
	if err != nil {
		t.Fatal(err)
	}
	other, err := decodeJSON([]byte(`{"a":"OTHER","b":[9,9,9,9,9,9,9,9,9,9,9,9],"c":{"d":"another long value"}}`))
	if err != nil {
		t.Fatal(err)
	}

	got, ok := encodeJSONFast(first)
	if !ok {
		t.Fatal("declined")
	}
	want := string(got)
	for range 100 {
		if _, ok := encodeJSONFast(other); !ok {
			t.Fatal("declined")
		}
		if string(got) != want {
			t.Fatalf("result changed after a later encode: %s, want %s", got, want)
		}
	}

	for i := range got {
		got[i] = 'X'
	}
	again, _ := encodeJSONFast(first)
	if string(again) != want {
		t.Fatalf("writing to a result changed a later one: %s, want %s", again, want)
	}
}

func FuzzEncodeJSONFast(f *testing.F) {
	for _, s := range fastEncodeSeeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		if v, err := decodeJSON(raw); err == nil {
			checkFastEncode(t, v)
			checkFastEncode(t, retype(v, len(raw)))
		}
		// JSON decoding never yields invalid UTF-8 or the escape-sensitive
		// runes verbatim, so also use the raw input as a key and a value.
		s := string(raw)
		checkFastEncode(t, map[string]any{s: s, "k": []any{s, map[string]any{s: nil}}})
	})
}

// benchmarkTrees returns the documents to encode: one JSON document per line
// from the file named by BENTO_BENCH_JSONL if it is set, otherwise a built-in
// sample.
func benchmarkTrees(b *testing.B) []any {
	b.Helper()
	var docs [][]byte
	if path := os.Getenv("BENTO_BENCH_JSONL"); path != "" {
		file, err := os.Open(path)
		if err != nil {
			b.Fatal(err)
		}
		defer file.Close()
		r := bufio.NewReader(file)
		for {
			line, err := r.ReadBytes('\n')
			if len(bytes.TrimSpace(line)) > 0 {
				docs = append(docs, line)
			}
			if err != nil {
				break
			}
		}
		if len(docs) == 0 {
			b.Fatalf("no documents in %s", path)
		}
	} else {
		docs = [][]byte{[]byte(fastEncodeSeeds[0])}
	}
	trees := make([]any, 0, len(docs))
	for _, d := range docs {
		v, err := decodeJSON(d)
		if err != nil {
			b.Fatal(err)
		}
		trees = append(trees, v)
	}
	return trees
}

func BenchmarkEncodeJSON(b *testing.B) {
	trees := benchmarkTrees(b)
	b.Run("fast", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			if _, ok := encodeJSONFast(trees[i%len(trees)]); !ok {
				b.Fatal("declined")
			}
			i++
		}
	})
	b.Run("std", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			encodeJSONStd(trees[i%len(trees)])
			i++
		}
	})
}
