package pure_test

import (
	"bufio"
	"bytes"
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/Jeffail/gabs/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/internal/component/testutil"
	"github.com/warpstreamlabs/bento/internal/manager/mock"
	"github.com/warpstreamlabs/bento/internal/message"
)

func TestJQAllParts(t *testing.T) {
	conf, err := testutil.ProcessorFromYAML(`
jq:
  query: .foo.bar
`)
	require.NoError(t, err)

	jSet, err := mock.NewManager().NewProcessor(conf)
	require.NoError(t, err)

	msgIn := message.QuickBatch([][]byte{
		[]byte(`{"foo":{"bar":0}}`),
		[]byte(`{"foo":{"bar":1}}`),
		[]byte(`{"foo":{"bar":2}}`),
	})
	msgs, res := jSet.ProcessBatch(context.Background(), msgIn)
	require.NoError(t, res)
	require.Len(t, msgs, 1)
	for i, part := range message.GetAllBytes(msgs[0]) {
		assert.Equal(t, strconv.Itoa(i), string(part))
	}
}

func TestJQValidation(t *testing.T) {
	conf, err := testutil.ProcessorFromYAML(`
jq:
  query: .foo.bar
`)
	require.NoError(t, err)

	jSet, err := mock.NewManager().NewProcessor(conf)
	require.NoError(t, err)

	msgIn := message.QuickBatch([][]byte{[]byte("this is bad json")})
	msgs, res := jSet.ProcessBatch(context.Background(), msgIn)

	require.NoError(t, res)
	require.Len(t, msgs, 1)

	assert.Equal(t, "this is bad json", string(message.GetAllBytes(msgs[0])[0]))
}

func TestJQMutation(t *testing.T) {
	conf, err := testutil.ProcessorFromYAML(`
jq:
  query: '{foo: .foo} | .foo.bar = "baz"'
`)
	require.NoError(t, err)

	jSet, err := mock.NewManager().NewProcessor(conf)
	require.NoError(t, err)

	ogObj := gabs.New()
	_, _ = ogObj.Set("is this", "foo", "original", "content")
	_, _ = ogObj.Set("remove this", "bar")
	ogExp := ogObj.String()

	msgIn := message.QuickBatch(make([][]byte, 1))
	msgIn.Get(0).SetStructured(ogObj.Data())
	msgs, res := jSet.ProcessBatch(context.Background(), msgIn)
	require.NoError(t, res)
	require.Len(t, msgs, 1)

	assert.Equal(t, `{"foo":{"bar":"baz","original":{"content":"is this"}}}`, string(message.GetAllBytes(msgs[0])[0]))
	assert.Equal(t, ogExp, ogObj.String())
}

func TestJQ(t *testing.T) {
	type jTest struct {
		name     string
		path     string
		inputStr string
		input    any
		output   string
		err      string
	}

	tests := []jTest{
		{
			name:     "select obj",
			path:     ".foo.bar",
			inputStr: `{"foo":{"bar":{"baz":1}}}`,
			output:   `{"baz":1}`,
		},
		{
			name:     "select array",
			path:     ".foo.bar",
			inputStr: `{"foo":{"bar":["baz","qux"]}}`,
			output:   `["baz","qux"]`,
		},
		{
			name:     "select obj as str",
			path:     ".foo.bar",
			inputStr: `{"foo":{"bar":"{\"baz\":1}"}}`,
			output:   `"{\"baz\":1}"`,
		},
		{
			name:     "select str",
			path:     ".foo.bar",
			inputStr: `{"foo":{"bar":"hello world"}}`,
			output:   `"hello world"`,
		},
		{
			name:     "select float",
			path:     ".foo.bar",
			inputStr: `{"foo":{"bar":0.123}}`,
			output:   `0.123`,
		},
		{
			name:     "select int",
			path:     ".foo.bar",
			inputStr: `{"foo":{"bar":123}}`,
			output:   `123`,
		},
		{
			name:     "select bool",
			path:     ".foo.bar",
			inputStr: `{"foo":{"bar":true}}`,
			output:   `true`,
		},
		{
			name:     "null result",
			path:     ".baz.qux",
			inputStr: `{"foo":{"bar":true}}`,
			output:   `null`,
		},
		{
			name:     "empty string",
			path:     ".foo.bar",
			inputStr: `{"foo":{"bar":""}}`,
			output:   `""`,
		},
		{
			name:     "convert to csv",
			path:     "[.ts,.id,.msg] | @csv",
			inputStr: `{"id":"1054fe28","msg":"sample \"log\"","ts":1641393111}`,
			output:   `"1641393111,\"1054fe28\",\"sample \"\"log\"\"\""`,
		},
		{
			name: "invalid type",
			path: ".ts | length",
			input: map[string]any{
				"ts": time.Unix(1000, 0),
			},
			err: "invalid type: time.Time",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			conf, err := testutil.ProcessorFromYAML(`
jq:
  query: '` + test.path + `'
`)
			require.NoError(t, err)

			jSet, err := mock.NewManager().NewProcessor(conf)
			require.NoError(t, err)

			var inMsg message.Batch
			if test.inputStr != "" {
				inMsg = append(inMsg, message.NewPart([]byte(test.inputStr)))
			} else {
				part := message.NewPart(nil)
				part.SetStructuredMut(test.input)
				inMsg = append(inMsg, part)
			}

			msgs, _ := jSet.ProcessBatch(context.Background(), inMsg)
			require.Len(t, msgs, 1)
			if test.err == "" {
				assert.Equal(t, test.output, string(message.GetAllBytes(msgs[0])[0]))
			} else {
				assert.Error(t, msgs[0][0].ErrorGet())
				assert.Contains(t, msgs[0][0].ErrorGet().Error(), test.err)
			}
		})
	}
}

func TestJQ_OutputRaw(t *testing.T) {
	type jTest struct {
		name   string
		path   string
		input  string
		output string
	}

	tests := []jTest{
		{
			name:   "select obj",
			path:   ".foo.bar",
			input:  `{"foo":{"bar":{"baz":1}}}`,
			output: `{"baz":1}`,
		},
		{
			name:   "select array",
			path:   ".foo.bar",
			input:  `{"foo":{"bar":["baz","qux"]}}`,
			output: `["baz","qux"]`,
		},
		{
			name:   "select obj as str",
			path:   ".foo.bar",
			input:  `{"foo":{"bar":"{\"baz\":1}"}}`,
			output: `{"baz":1}`,
		},
		{
			name:   "select str",
			path:   ".foo.bar",
			input:  `{"foo":{"bar":"hello world"}}`,
			output: `hello world`,
		},
		{
			name:   "select float",
			path:   ".foo.bar",
			input:  `{"foo":{"bar":0.123}}`,
			output: `0.123`,
		},
		{
			name:   "select int",
			path:   ".foo.bar",
			input:  `{"foo":{"bar":123}}`,
			output: `123`,
		},
		{
			name:   "select bool",
			path:   ".foo.bar",
			input:  `{"foo":{"bar":true}}`,
			output: `true`,
		},
		{
			name:   "null result",
			path:   ".baz.qux",
			input:  `{"foo":{"bar":true}}`,
			output: `null`,
		},
		{
			name:   "empty string",
			path:   ".foo.bar",
			input:  `{"foo":{"bar":""}}`,
			output: ``,
		},
		{
			name:   "convert to csv",
			path:   "[.ts,.id,.msg] | @csv",
			input:  `{"id":"1054fe28","msg":"sample \"log\"","ts":1641393111}`,
			output: `1641393111,"1054fe28","sample ""log"""`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			conf, err := testutil.ProcessorFromYAML(`
jq:
  query: '` + test.path + `'
  output_raw: true
`)
			require.NoError(t, err)

			jSet, err := mock.NewManager().NewProcessor(conf)
			require.NoError(t, err)

			inMsg := message.QuickBatch(
				[][]byte{
					[]byte(test.input),
				},
			)
			msgs, _ := jSet.ProcessBatch(context.Background(), inMsg)
			require.Len(t, msgs, 1)
			assert.Equal(t, test.output, string(message.GetAllBytes(msgs[0])[0]))
		})
	}
}

// The metadata variable is only populated for queries that mention it. Both
// kinds of query must still see what they saw before.
func TestJQMetadataReference(t *testing.T) {
	tests := map[string]struct {
		query string
		want  string
	}{
		"field in an object":     {`{id: .id, topic: $metadata.topic}`, `{"id":7,"topic":"logs"}`},
		"inside select":          {`select($metadata.topic == "logs") | .id`, `7`},
		"select drops":           {`select($metadata.topic == "other") | .id`, ``},
		"piped into a function":  {`. + {m: ($metadata | keys)}`, `{"id":7,"m":["partition","topic"]}`},
		"inside a def":           {`def t: $metadata.topic; {id: .id, t: t}`, `{"id":7,"t":"logs"}`},
		"inside reduce":          {`reduce range(2) as $i (0; . + ($metadata.partition))`, `6`},
		"as a path argument":     {`.id as $id | {($metadata.topic): $id}`, `{"logs":7}`},
		"only in a string":       {`{id: .id, note: "no $metadata reference here"}`, `{"id":7,"note":"no $metadata reference here"}`},
		"string and a real read": {`{n: "$metadata", t: $metadata.topic}`, `{"n":"$metadata","t":"logs"}`},
		"no reference":           {`{id: .id}`, `{"id":7}`},
		"select without it":      {`select(.id == 7) | .id`, `7`},
		"select that drops":      {`select(.id == 8) | .id`, ``},
		// gojq allows binding a variable with the same name as the one
		// Bento declares. The binding wins inside its scope, and the outer
		// one stays visible outside it.
		"shadowed by as": {`. as $metadata | {id: $metadata.id, topic: $metadata.topic}`, `{"id":7,"topic":null}`},
		"shadow in scope": {
			`(.id as $metadata | $metadata) as $x | {x: $x, topic: $metadata.topic}`,
			`{"x":7,"topic":"logs"}`,
		},
		"shadow in reduce": {`reduce (1, 2) as $metadata (0; . + $metadata)`, `3`},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			pConf, err := testutil.ProcessorFromYAML("jq:\n  query: '" + test.query + "'\n")
			require.NoError(t, err)
			proc, err := mock.NewManager().NewProcessor(pConf)
			require.NoError(t, err)

			part := message.NewPart([]byte(`{"id":7}`))
			part.MetaSetMut("topic", "logs")
			part.MetaSetMut("partition", 3)
			out, res := proc.ProcessBatch(t.Context(), message.Batch{part})
			require.NoError(t, res)
			if test.want == "" {
				require.Empty(t, out)
				return
			}
			require.Len(t, out, 1)
			require.Len(t, out[0], 1)
			assert.JSONEq(t, test.want, string(out[0][0].AsBytes()))
		})
	}
}

// Metadata values that are not strings must reach the query unchanged.
func TestJQMetadataReferenceStructuredValue(t *testing.T) {
	pConf, err := testutil.ProcessorFromYAML("jq:\n  query: '{h: $metadata.headers.k}'\n")
	require.NoError(t, err)
	proc, err := mock.NewManager().NewProcessor(pConf)
	require.NoError(t, err)

	part := message.NewPart([]byte(`{}`))
	part.MetaSetMut("headers", map[string]any{"k": "v"})
	out, res := proc.ProcessBatch(t.Context(), message.Batch{part})
	require.NoError(t, res)
	require.Len(t, out, 1)
	assert.JSONEq(t, `{"h":"v"}`, string(out[0][0].AsBytes()))
}

// A query that filters on the body and never reads $metadata, run over
// messages carrying the metadata a Kafka input and a few processors leave
// behind. Set BENTO_BENCH_JSONL to a file with one JSON document per line to
// use real bodies instead of the built-in one.
func BenchmarkJQNoMetadataReference(b *testing.B) {
	bodies := [][]byte{[]byte(`{"address":"0x00000000000000000000000000000000000000aa","blockNumber":"0xc4b0bf","data":"0x0000000000000000000000000000000000000000000000000000000000000001","logIndex":"0x5","removed":false,"topics":["0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef","0x0000000000000000000000000000000000000000000000000000000000000001","0x0000000000000000000000000000000000000000000000000000000000000002"],"transactionHash":"0x00000000000000000000000000000000000000000000000000000000000000bb","transactionIndex":"0x2"}`)}
	if path := os.Getenv("BENTO_BENCH_JSONL"); path != "" {
		f, err := os.Open(path)
		require.NoError(b, err)
		defer f.Close()

		bodies = nil
		scanner := bufio.NewScanner(f)
		scanner.Buffer(nil, 16<<20)
		for scanner.Scan() {
			if line := bytes.TrimSpace(scanner.Bytes()); len(line) > 0 {
				bodies = append(bodies, bytes.Clone(line))
			}
		}
		require.NoError(b, scanner.Err())
		require.NotEmpty(b, bodies)
	}

	pConf, err := testutil.ProcessorFromYAML(`
jq:
  query: 'select(.topics[0] == "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef")'
`)
	require.NoError(b, err)
	proc, err := mock.NewManager().NewProcessor(pConf)
	require.NoError(b, err)

	metaKeys := []string{
		"kafka_key", "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp_ms",
		"kafka_lag", "kafka_tombstone_message", "trace_id", "source",
	}
	batch := make(message.Batch, len(bodies))
	for i, body := range bodies {
		part := message.NewPart(body)
		for _, k := range metaKeys {
			part.MetaSetMut(k, "value-of-"+k)
		}
		batch[i] = part
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		part := batch[i%len(batch)]
		if _, err := proc.ProcessBatch(context.Background(), message.Batch{part}); err != nil {
			b.Fatal(err)
		}
	}
}
