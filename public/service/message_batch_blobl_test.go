package service

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/bloblang"
)

func TestMessageBatchExecutorMapping(t *testing.T) {
	partOne := NewMessage(nil)
	partOne.SetStructured(map[string]any{
		"content": "hello world 1",
	})

	partTwo := NewMessage(nil)
	partTwo.SetStructured(map[string]any{
		"content": "hello world 2",
	})

	blobl, err := bloblang.Parse(`root.new_content = json("content").from_all().join(" - ")`)
	require.NoError(t, err)

	res, err := MessageBatch{partOne, partTwo}.BloblangExecutor(blobl).Query(0)
	require.NoError(t, err)

	resI, err := res.AsStructured()
	require.NoError(t, err)
	assert.Equal(t, map[string]any{
		"new_content": "hello world 1 - hello world 2",
	}, resI)
}

func TestMessageBatchExecutorQueryValue(t *testing.T) {
	partOne := NewMessage(nil)
	partOne.SetStructured(map[string]any{
		"content": "hello world 1",
	})

	partTwo := NewMessage(nil)
	partTwo.SetStructured(map[string]any{
		"content": "hello world 2",
	})

	tests := map[string]struct {
		mapping    string
		batchIndex int
		exp        any
		err        string
	}{
		"returns string": {
			mapping: `root = json("content")`,
			exp:     "hello world 1",
		},
		"returns integer": {
			mapping: `root = json("content").length()`,
			exp:     int64(13),
		},
		"returns float": {
			mapping: `root = json("content").length() / 2`,
			exp:     float64(6.5),
		},
		"returns bool": {
			mapping: `root = json("content").length() > 0`,
			exp:     true,
		},
		"returns bytes": {
			mapping: `root = content()`,
			exp:     []byte(`{"content":"hello world 1"}`),
		},
		"returns nil": {
			mapping: `root = null`,
			exp:     nil,
		},
		"returns null string": {
			mapping: `root = "null"`,
			exp:     "null",
		},
		"returns an array": {
			mapping: `root = [ json("content") ]`,
			exp:     []any{"hello world 1"},
		},
		"returns an object": {
			mapping: `root.new_content = json("content")`,
			exp:     map[string]any{"new_content": "hello world 1"},
		},
		"supports batch-wide queries": {
			mapping: `root.new_content = json("content").from_all().join(" - ")`,
			exp:     map[string]any{"new_content": "hello world 1 - hello world 2"},
		},
		"handles the specified message index correctly": {
			mapping:    `root = json("content")`,
			batchIndex: 1,
			exp:        "hello world 2",
		},
		"returns an error if the mapping throws": {
			mapping: `root = throw("kaboom")`,
			exp:     nil,
			err:     "failed assignment (line 1): kaboom",
		},
		"returns an error if the root is deleted": {
			mapping: `root = deleted()`,
			exp:     nil,
			err:     "root was deleted",
		},
		"doesn't error out if a field is deleted": {
			mapping: `root.foo = deleted()`,
			exp:     map[string]any{},
			err:     "",
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			blobl, err := bloblang.Parse(test.mapping)
			require.NoError(t, err)

			res, err := MessageBatch{partOne, partTwo}.BloblangExecutor(blobl).QueryValue(test.batchIndex)
			if test.err != "" {
				require.ErrorContains(t, err, test.err)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, test.exp, res)
		})
	}
}

func TestMessageBatchExecutorQueryMessageValueThis(t *testing.T) {
	newBatch := func() MessageBatch {
		first := NewMessage(nil)
		first.SetStructured(map[string]any{
			"name":     "widget",
			"count":    int64(7),
			"price":    2.5,
			"active":   true,
			"note":     nil,
			"json_num": "123.45",
			"json_boo": "true",
			"json_obj": "{}",
			"detail":   map[string]any{"colour": "red", "sizes": []any{"s", "m"}},
			"tags":     []any{"a", "b"},
			"digits":   "42",
		})
		first.MetaSetMut("region", "north")

		second := NewMessage(nil)
		second.SetStructured(map[string]any{"name": "gadget", "count": int64(3)})

		return MessageBatch{first, second}
	}

	tests := map[string]struct {
		mapping    string
		batchIndex int
		exp        any
		err        bool
	}{
		"string field": {
			mapping: `root = this.name`,
			exp:     "widget",
		},
		"number field": {
			mapping: `root = this.count`,
			exp:     int64(7),
		},
		"float field": {
			mapping: `root = this.price`,
			exp:     2.5,
		},
		"bool field": {
			mapping: `root = this.active`,
			exp:     true,
		},
		"null field": {
			mapping: `root = this.note`,
			exp:     nil,
		},
		"missing field": {
			mapping: `root = this.nope`,
			exp:     nil,
		},
		"nested field": {
			mapping: `root = this.detail.colour`,
			exp:     "red",
		},
		"array element": {
			mapping: `root = this.tags.index(1)`,
			exp:     "b",
		},
		"whole document": {
			mapping: `root = this`,
			exp: map[string]any{
				"name":     "widget",
				"count":    int64(7),
				"price":    2.5,
				"active":   true,
				"note":     nil,
				"json_num": "123.45",
				"json_boo": "true",
				"json_obj": "{}",
				"detail":   map[string]any{"colour": "red", "sizes": []any{"s", "m"}},
				"tags":     []any{"a", "b"},
				"digits":   "42",
			},
		},
		"object field": {
			mapping: `root = this.detail`,
			exp:     map[string]any{"colour": "red", "sizes": []any{"s", "m"}},
		},
		"array field": {
			mapping: `root = this.tags`,
			exp:     []any{"a", "b"},
		},
		"object built from fields": {
			mapping: `root.label = this.name
root.total = this.count * this.price`,
			exp: map[string]any{"label": "widget", "total": 17.5},
		},
		"method on a field": {
			mapping: `root = this.digits.number()`,
			exp:     float64(42),
		},
		"conditional on this": {
			mapping: `root = if this.active { this.name } else { "inactive" }`,
			exp:     "widget",
		},
		"conditional statement on this": {
			mapping: `if this.count > 100 {
  root = "big"
} else {
  root = "small"
}`,
			exp: "small",
		},
		"variable holding a field": {
			mapping: `let n = this.name
root = $n.uppercase()`,
			exp: "WIDGET",
		},
		"indexed message": {
			mapping:    `root = this.name`,
			batchIndex: 1,
			exp:        "gadget",
		},
		"this stays on the indexed message under from": {
			mapping: `root = this.name.from(1)`,
			exp:     "widget",
		},
		"json of another message of the batch": {
			mapping: `root = json("name").from(1)`,
			exp:     "gadget",
		},
		"json of every message of the batch": {
			mapping: `root = json("name").from_all()`,
			exp:     []any{"widget", "gadget"},
		},
		"this combined with another message of the batch": {
			mapping: `root = this.name + "/" + json("name").from(1)`,
			exp:     "widget/gadget",
		},
		"batch index": {
			mapping:    `root = batch_index()`,
			batchIndex: 1,
			exp:        int64(1),
		},
		"batch size": {
			mapping: `root = batch_size()`,
			exp:     int64(2),
		},
		"metadata with this": {
			mapping: `root = this.name + "-" + @region`,
			exp:     "widget-north",
		},
		"metadata function": {
			mapping: `root = metadata("region")`,
			exp:     "north",
		},
		"all metadata": {
			mapping: `root = @`,
			exp:     map[string]any{"region": "north"},
		},
		"string that looks like a number": {
			mapping: `root = this.json_num`,
			exp:     "123.45",
		},
		"string that looks like a bool": {
			mapping: `root = this.json_boo`,
			exp:     "true",
		},
		"string that looks like an object": {
			mapping: `root = this.json_obj`,
			exp:     "{}",
		},
		"root deleted": {
			mapping: `root = if this.count > 1 { deleted() } else { this.name }`,
			err:     true,
		},
		"assigns nothing": {
			mapping: `root = if this.count > 100 { this.name }`,
			exp:     nil,
		},
		"metadata cannot be assigned": {
			mapping: `meta foo = this.name`,
			err:     true,
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			blobl, err := bloblang.Parse(test.mapping)
			require.NoError(t, err)

			res, err := newBatch().BloblangExecutor(blobl).QueryMessageValue(test.batchIndex)
			if test.err {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.exp, res)
		})
	}
}

func TestMessageBatchExecutorQueryMessageValueDeleted(t *testing.T) {
	msg := NewMessage(nil)
	msg.SetStructured(map[string]any{"count": int64(2)})

	blobl, err := bloblang.Parse(`root = if this.count > 1 { deleted() }`)
	require.NoError(t, err)

	_, err = MessageBatch{msg}.BloblangExecutor(blobl).QueryMessageValue(0)
	require.ErrorIs(t, err, bloblang.ErrRootDeleted)
}

func TestMessageBatchExecutorQueryMessageValueResultIsACopy(t *testing.T) {
	for _, mapping := range []string{
		`root = this.detail`,
		`root = this`,
		`root.wrapped = this.detail`,
		`root = this.tags`,
	} {
		t.Run(mapping, func(t *testing.T) {
			msg := NewMessage(nil)
			msg.SetStructured(map[string]any{
				"detail": map[string]any{"colour": "red", "sizes": []any{"s", "m"}},
				"tags":   []any{"a", "b"},
			})

			original, err := msg.AsStructuredMut()
			require.NoError(t, err)

			blobl, err := bloblang.Parse(mapping)
			require.NoError(t, err)
			exec := MessageBatch{msg}.BloblangExecutor(blobl)

			expected, err := exec.QueryMessageValue(0)
			require.NoError(t, err)

			res, err := exec.QueryMessageValue(0)
			require.NoError(t, err)
			scribble(res)

			again, err := exec.QueryMessageValue(0)
			require.NoError(t, err)
			assert.Equal(t, expected, again)

			structured, err := msg.AsStructured()
			require.NoError(t, err)
			assert.Equal(t, original, structured)
			assert.Equal(t, map[string]any{
				"detail": map[string]any{"colour": "red", "sizes": []any{"s", "m"}},
				"tags":   []any{"a", "b"},
			}, structured)
		})
	}
}

// scribble overwrites every nested element of a value in place.
func scribble(v any) {
	switch t := v.(type) {
	case map[string]any:
		for k, e := range t {
			scribble(e)
			t[k] = "scribbled"
		}
	case []any:
		for i, e := range t {
			scribble(e)
			t[i] = "scribbled"
		}
	}
}

func TestMessageBatchExecutorQueryMessageValueBodyParsing(t *testing.T) {
	tests := map[string]struct {
		body    []byte
		mapping string
		exp     any
		err     bool
	}{
		"this on a non JSON body": {
			body:    []byte(`not json`),
			mapping: `root = this.a`,
			err:     true,
		},
		"whole document of a non JSON body": {
			body:    []byte(`not json`),
			mapping: `root = this`,
			err:     true,
		},
		"this on an empty body": {
			body:    []byte{},
			mapping: `root = this.a`,
			err:     true,
		},
		"content of a non JSON body": {
			body:    []byte(`not json`),
			mapping: `root = content()`,
			exp:     []byte(`not json`),
		},
		"literal with a non JSON body": {
			body:    []byte(`not json`),
			mapping: `root = "ok"`,
			exp:     "ok",
		},
		"batch index with a non JSON body": {
			body:    []byte(`not json`),
			mapping: `root = batch_index()`,
			exp:     int64(0),
		},
		"json function on a non JSON body": {
			body:    []byte(`not json`),
			mapping: `root = json("a")`,
			err:     true,
		},
		"this on a JSON body": {
			body:    []byte(`{"a":"yes"}`),
			mapping: `root = this.a`,
			exp:     "yes",
		},
		"this on a JSON scalar body": {
			body:    []byte(`"just a string"`),
			mapping: `root = this`,
			exp:     "just a string",
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			blobl, err := bloblang.Parse(test.mapping)
			require.NoError(t, err)

			batch := MessageBatch{NewMessage(test.body)}

			_, queryErr := batch.BloblangExecutor(blobl).Query(0)

			res, err := batch.BloblangExecutor(blobl).QueryMessageValue(0)
			if test.err {
				require.Error(t, err)
				assert.Error(t, queryErr, "Query and QueryMessageValue disagree on whether the mapping fails")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.exp, res)
		})
	}
}

func TestInterpolationExecutor(t *testing.T) {
	batch := MessageBatch{
		NewMessage([]byte("foo")),
		NewMessage([]byte("bar")),
	}

	interp, err := NewInterpolatedString("${! content().uppercase().from(0) + content() }")
	require.NoError(t, err)

	exec := batch.InterpolationExecutor(interp)

	s, err := exec.TryString(0)
	require.NoError(t, err)
	assert.Equal(t, "FOOfoo", s)

	b, err := exec.TryBytes(0)
	require.NoError(t, err)
	assert.Equal(t, "FOOfoo", string(b))

	s, err = exec.TryString(1)
	require.NoError(t, err)
	assert.Equal(t, "FOObar", s)

	b, err = exec.TryBytes(1)
	require.NoError(t, err)
	assert.Equal(t, "FOObar", string(b))
}

func benchmarkReadingBatch() MessageBatch {
	batch := make(MessageBatch, 10)
	for i := range batch {
		msg := NewMessage(nil)
		msg.SetStructured(map[string]any{
			"label": "reading label",
			"value": float64(i) + 0.5,
			"site":  map[string]any{"name": "north", "zone": "a", "levels": []any{"x", "y", "z"}},
		})
		// Reading the structured form up front means the benchmarks measure
		// the mappings and not the parse of the message bodies.
		if _, err := msg.AsStructured(); err != nil {
			panic(err)
		}
		batch[i] = msg
	}
	return batch
}

func BenchmarkMessageBatchExecutorQueryMessageValue(b *testing.B) {
	batch := benchmarkReadingBatch()

	for _, mapping := range []string{
		`root = this.label`,
		`root = this.site`,
		`root = json("label")`,
		`root = batch_index()`,
	} {
		blobl, err := bloblang.Parse(mapping)
		require.NoError(b, err)
		exec := batch.BloblangExecutor(blobl)

		b.Run(mapping, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := exec.QueryMessageValue(i % len(batch)); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMessageBatchExecutorQueryAndRead(b *testing.B) {
	batch := benchmarkReadingBatch()

	for _, mapping := range []string{
		`root = this.label`,
		`root = this.site`,
	} {
		blobl, err := bloblang.Parse(mapping)
		require.NoError(b, err)
		exec := batch.BloblangExecutor(blobl)

		b.Run(mapping, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				msg, err := exec.Query(i % len(batch))
				if err != nil {
					b.Fatal(err)
				}
				v, err := msg.AsStructured()
				if err != nil {
					if v, err = msg.AsBytes(); err != nil {
						b.Fatal(err)
					}
				}
				_ = v
			}
		})
	}
}

// allocsTolerance absorbs the small run to run variation of allocation counts,
// which is far below the thousands of allocations that parsing a large body
// takes.
const allocsTolerance = 5

// largeJSONBody returns a valid JSON document with the given number of items.
func largeJSONBody(items int) []byte {
	var large strings.Builder
	large.WriteString(`{"items":[`)
	for i := range items {
		if i > 0 {
			large.WriteString(",")
		}
		fmt.Fprintf(&large, `{"id":%d,"name":"item %d","tags":["x","y"]}`, i, i)
	}
	large.WriteString(`]}`)
	return []byte(large.String())
}

func TestMessageBatchExecutorQueryMessageValueDoesNotParseUnlessNeeded(t *testing.T) {
	blobl, err := bloblang.Parse(`root = "ok"`)
	require.NoError(t, err)

	small := []byte(`{"a":1}`)

	// Each run uses a message that has not been parsed, so a parse of the body
	// during the mapping would allocate in proportion to its size.
	allocsFor := func(body []byte) float64 {
		return testing.AllocsPerRun(20, func() {
			batch := MessageBatch{NewMessage(body)}
			res, err := batch.BloblangExecutor(blobl).QueryMessageValue(0)
			if err != nil || res != "ok" {
				t.Fatal("unexpected result", res, err)
			}
		})
	}

	assert.InDelta(t, allocsFor(small), allocsFor(largeJSONBody(2000)), allocsTolerance)
}

func TestMessageBatchExecutorQueryMessageValueFailureDoesNotParse(t *testing.T) {
	blobl, err := bloblang.Parse(`root = throw("kaboom")`)
	require.NoError(t, err)

	small := []byte(`{"a":1}`)

	allocsFor := func(body []byte) float64 {
		return testing.AllocsPerRun(20, func() {
			batch := MessageBatch{NewMessage(body)}
			if _, err := batch.BloblangExecutor(blobl).QueryMessageValue(0); err == nil {
				t.Fatal("expected an error")
			}
		})
	}

	assert.InDelta(t, allocsFor(small), allocsFor(largeJSONBody(2000)), allocsTolerance)
}

func TestMessageBatchExecutorQueryMessageValueErrorsMatchQuery(t *testing.T) {
	for name, body := range map[string][]byte{
		"non JSON body": []byte(`not json`),
		"empty body":    {},
	} {
		for _, mapping := range []string{`root = this.a`, `root = this`, `root.x = this.a.b`} {
			t.Run(name+" "+mapping, func(t *testing.T) {
				blobl, err := bloblang.Parse(mapping)
				require.NoError(t, err)

				batch := MessageBatch{NewMessage(body)}

				_, queryErr := batch.BloblangExecutor(blobl).Query(0)
				require.Error(t, queryErr)

				_, valueErr := batch.BloblangExecutor(blobl).QueryMessageValue(0)
				require.Error(t, valueErr)

				assert.Equal(t, queryErr.Error(), valueErr.Error())
			})
		}
	}
}

func TestMessageBatchExecutorQueryMessageValueNumberTypes(t *testing.T) {
	blobl, err := bloblang.Parse(`root = this.n`)
	require.NoError(t, err)

	t.Run("parsed from JSON text", func(t *testing.T) {
		res, err := MessageBatch{NewMessage([]byte(`{"n":5}`))}.BloblangExecutor(blobl).QueryMessageValue(0)
		require.NoError(t, err)
		assert.Equal(t, json.Number("5"), res)
	})

	t.Run("set structurally", func(t *testing.T) {
		msg := NewMessage(nil)
		msg.SetStructured(map[string]any{"n": int64(5)})

		res, err := MessageBatch{msg}.BloblangExecutor(blobl).QueryMessageValue(0)
		require.NoError(t, err)
		assert.Equal(t, int64(5), res)
	})
}

func TestMessageBatchExecutorQueryMessageValueReadsAreNotMaskedByFallbacks(t *testing.T) {
	tests := map[string]struct {
		mapping string
		exp     any
	}{
		"catch on a field": {
			mapping: `root = this.a.catch("fallback")`,
			exp:     "field",
		},
		"or on metadata": {
			mapping: `root = @k | "fallback"`,
			exp:     "meta",
		},
		"or on a field": {
			mapping: `root = this.a | "fallback"`,
			exp:     "field",
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			blobl, err := bloblang.Parse(test.mapping)
			require.NoError(t, err)

			msg := NewMessage([]byte(`{"a":"field"}`))
			msg.MetaSetMut("k", "meta")

			res, err := MessageBatch{msg}.BloblangExecutor(blobl).QueryMessageValue(0)
			require.NoError(t, err)
			assert.Equal(t, test.exp, res)
		})
	}
}

func TestMessageBatchExecutorQueryMessageValueInnerMappingFailure(t *testing.T) {
	// The `this` belongs to the inner mapping, which has no message to read, so
	// the outer mapping never reads the message and must neither parse it nor
	// blame it for the failure.
	blobl, err := bloblang.Parse(`root = "x".bloblang("root = (a -> this)")`)
	require.NoError(t, err)

	t.Run("same error as Query", func(t *testing.T) {
		batch := MessageBatch{NewMessage([]byte(`not json`))}

		_, queryErr := batch.BloblangExecutor(blobl).Query(0)
		require.Error(t, queryErr)

		_, valueErr := batch.BloblangExecutor(blobl).QueryMessageValue(0)
		require.Error(t, valueErr)

		assert.Equal(t, queryErr.Error(), valueErr.Error())
	})

	t.Run("body is not parsed", func(t *testing.T) {
		allocsFor := func(body []byte) float64 {
			return testing.AllocsPerRun(20, func() {
				batch := MessageBatch{NewMessage(body)}
				if _, err := batch.BloblangExecutor(blobl).QueryMessageValue(0); err == nil {
					t.Fatal("expected an error")
				}
			})
		}
		assert.InDelta(t, allocsFor([]byte(`{"a":1}`)), allocsFor(largeJSONBody(2000)), allocsTolerance)
	})
}

func TestMessageBatchExecutorQueryMessageValueOutOfRange(t *testing.T) {
	newMsg := func() *Message {
		msg := NewMessage(nil)
		msg.SetStructured(map[string]any{"a": "x"})
		return msg
	}

	batches := map[string]MessageBatch{
		"empty batch": {},
		"one message": {newMsg()},
	}
	indexes := []int{0, 1, 5, -1, -7}

	for _, mapping := range []string{`root = "ok"`, `root = this.a`, `root = json("a")`, `root = batch_index()`} {
		blobl, err := bloblang.Parse(mapping)
		require.NoError(t, err)

		for name, batch := range batches {
			for _, index := range indexes {
				t.Run(fmt.Sprintf("%v %v %v", mapping, name, index), func(t *testing.T) {
					exec := batch.BloblangExecutor(blobl)

					_, queryErr := exec.Query(index)
					_, valueErr := exec.QueryMessageValue(index)

					if queryErr != nil {
						require.Error(t, valueErr)
						assert.Equal(t, queryErr.Error(), valueErr.Error())
					} else {
						assert.NoError(t, valueErr)
					}
				})
			}
		}
	}
}

func TestMessageBatchExecutorQueryMessageValueParsesFailureOnce(t *testing.T) {
	// A body that fails to parse only after most of it has been read, so that
	// each attempt to parse it allocates in proportion to its size.
	body := append(largeJSONBody(500), []byte(` trailing`)...)

	allocsFor := func(mapping string) float64 {
		blobl, err := bloblang.Parse(mapping)
		require.NoError(t, err)

		return testing.AllocsPerRun(20, func() {
			batch := MessageBatch{NewMessage(body)}
			res, err := batch.BloblangExecutor(blobl).QueryMessageValue(0)
			if err != nil || res != "x" {
				t.Fatal("unexpected result", res, err)
			}
		})
	}

	one := allocsFor(`root = this.a | "x"`)
	four := allocsFor(`root = this.a | this.b | this.c | this.d | "x"`)

	assert.Less(t, four, one*1.5)
}

func TestMessageBatchExecutorQueryValueDoesNotReadTheMessage(t *testing.T) {
	msg := NewMessage([]byte(`{"a":"field"}`))
	msg.MetaSetMut("k", "meta")

	t.Run("this is an error", func(t *testing.T) {
		blobl, err := bloblang.Parse(`root = this.a`)
		require.NoError(t, err)

		_, err = MessageBatch{msg}.BloblangExecutor(blobl).QueryValue(0)
		require.Error(t, err)
	})

	t.Run("metadata with @ is an error", func(t *testing.T) {
		blobl, err := bloblang.Parse(`root = @k`)
		require.NoError(t, err)

		_, err = MessageBatch{msg}.BloblangExecutor(blobl).QueryValue(0)
		require.Error(t, err)
	})

	t.Run("fallbacks still apply", func(t *testing.T) {
		for mapping, exp := range map[string]any{
			`root = this.a.catch("fallback")`: "fallback",
			`root = @k | "fallback"`:          "fallback",
		} {
			blobl, err := bloblang.Parse(mapping)
			require.NoError(t, err)

			res, err := MessageBatch{msg}.BloblangExecutor(blobl).QueryValue(0)
			require.NoError(t, err)
			assert.Equal(t, exp, res)
		}
	})
}

func TestMessageBatchExecutorQueryMessageValueOutOfRangeAllocations(t *testing.T) {
	blobl, err := bloblang.Parse(`root = "ok"`)
	require.NoError(t, err)

	allocsFor := func(batch MessageBatch, index int) float64 {
		exec := batch.BloblangExecutor(blobl)
		return testing.AllocsPerRun(20, func() {
			if res, err := exec.QueryMessageValue(index); err != nil || res != "ok" {
				t.Fatal("unexpected result", res, err)
			}
		})
	}

	batch := MessageBatch{NewMessage([]byte(`{"a":1}`))}

	inRange := allocsFor(batch, 0)
	assert.Equal(t, inRange, allocsFor(batch, 5))
	assert.Equal(t, inRange, allocsFor(batch, -5))
	assert.Equal(t, inRange, allocsFor(MessageBatch{}, 0))
}

func TestMessageBatchExecutorQueryMessageValueMetadataOfIndexedMessage(t *testing.T) {
	first := NewMessage([]byte(`{"a":1}`))
	first.MetaSetMut("k", "first")
	second := NewMessage([]byte(`{"a":2}`))
	second.MetaSetMut("k", "second")
	second.MetaSetMut("other", map[string]any{"n": "v"})

	batch := MessageBatch{first, second}

	for mapping, exp := range map[string]any{
		`root = @k`:                    "second",
		`root = metadata("k")`:         "second",
		`root = @`:                     map[string]any{"k": "second", "other": map[string]any{"n": "v"}},
		`root = @other`:                map[string]any{"n": "v"},
		`root = root_meta("k")`:        "second",
		`root = @k.from(0)`:            "second",
		`root = metadata("k").from(0)`: "first",
	} {
		t.Run(mapping, func(t *testing.T) {
			blobl, err := bloblang.Parse(mapping)
			require.NoError(t, err)

			res, err := batch.BloblangExecutor(blobl).QueryMessageValue(1)
			require.NoError(t, err)
			assert.Equal(t, exp, res)

			if m, ok := res.(map[string]any); ok {
				scribble(m)
				again, err := batch.BloblangExecutor(blobl).QueryMessageValue(1)
				require.NoError(t, err)
				assert.Equal(t, exp, again)
			}
		})
	}
}
