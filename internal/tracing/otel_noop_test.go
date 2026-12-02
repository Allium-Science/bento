package tracing

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/warpstreamlabs/bento/internal/message"
)

func newTestBatch(n int) message.Batch {
	batch := make(message.Batch, n)
	for i := range batch {
		batch[i] = message.NewPart([]byte("hello"))
	}
	return batch
}

func newRecordingProvider() (*sdktrace.TracerProvider, *tracetest.SpanRecorder) {
	sr := tracetest.NewSpanRecorder()
	return sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr)), sr
}

func TestIsNoop(t *testing.T) {
	assert.True(t, isNoop(noop.NewTracerProvider()))

	tp, _ := newRecordingProvider()
	assert.False(t, isNoop(tp))
}

func TestNilSpanMethodsAreSafe(t *testing.T) {
	var span *Span
	assert.NotPanics(t, func() {
		span.SetTag("error", "true")
		span.LogKV("event", "error", "type", "boom")
		span.Finish()
	})

	m, err := span.TextMap()
	assert.NoError(t, err)
	assert.Nil(t, m)
}

func TestWithChildSpanNoop(t *testing.T) {
	tp := noop.NewTracerProvider()
	part := message.NewPart([]byte("hello"))

	out, span := WithChildSpan(tp, "test", part)
	assert.Same(t, part, out)
	assert.Nil(t, span)
	assert.Equal(t, part.GetContext(), out.GetContext())

	// A nil span returned here must survive everything callers do with it.
	span.SetTag("k", "v")
	span.LogKV("event", "x")
	span.Finish()
	m, err := span.TextMap()
	assert.NoError(t, err)
	assert.Nil(t, m)
}

func TestWithChildSpansNoop(t *testing.T) {
	tp := noop.NewTracerProvider()

	t.Run("returns the batch and a nil span per message", func(t *testing.T) {
		batch := newTestBatch(5)
		orig := append(message.Batch(nil), batch...)

		out, spans := WithChildSpans(tp, "test", batch)
		require.Len(t, out, len(batch))
		for i := range out {
			assert.Same(t, orig[i], out[i])
		}
		require.Len(t, spans, len(batch))
		for _, s := range spans {
			assert.Nil(t, s)
			s.SetTag("k", "v")
			s.LogKV("event", "x")
			s.Finish()
			m, err := s.TextMap()
			assert.NoError(t, err)
			assert.Nil(t, m)
		}
	})

	t.Run("keeps the spans slice indexable by message", func(t *testing.T) {
		batch := newTestBatch(3)
		batch[1] = nil

		out, spans := WithChildSpans(tp, "test", batch)
		require.Len(t, out, 3)
		assert.Nil(t, out[1])
		require.Len(t, spans, 3)
		assert.Nil(t, spans[2])
	})

	t.Run("empty batch", func(t *testing.T) {
		out, spans := WithChildSpans(tp, "test", nil)
		assert.Empty(t, out)
		assert.Empty(t, spans)
	})
}

func TestInitSpansNoop(t *testing.T) {
	tp := noop.NewTracerProvider()

	t.Run("InitSpans leaves the batch untouched", func(t *testing.T) {
		batch := newTestBatch(4)
		orig := append(message.Batch(nil), batch...)
		ctxs := make([]context.Context, len(batch))
		for i, p := range batch {
			ctxs[i] = p.GetContext()
		}

		InitSpans(tp, "test", batch)
		for i := range batch {
			assert.Same(t, orig[i], batch[i])
			assert.Equal(t, ctxs[i], batch[i].GetContext())
		}
	})

	t.Run("InitSpan returns the same part", func(t *testing.T) {
		part := message.NewPart([]byte("hello"))
		assert.Same(t, part, InitSpan(tp, "test", part))
	})
}

// The no-op provider copies the span context of its parent and nothing else,
// so skipping it must leave every value read back from a part unchanged.
func TestNoopReadBackMatchesStartedSpan(t *testing.T) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}))
	tp := noop.NewTracerProvider()

	textMap := map[string]any{
		"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
	}

	tests := []struct {
		name string
		part func(t *testing.T) *message.Part
	}{
		{
			name: "no parent span",
			part: func(t *testing.T) *message.Part { return message.NewPart([]byte("hello")) },
		},
		{
			name: "remote parent from a text map",
			part: func(t *testing.T) *message.Part {
				batch := message.Batch{message.NewPart([]byte("hello"))}
				require.NoError(t, InitSpansFromParentTextMap(tp, "test", textMap, batch))
				return batch[0]
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			part := test.part(t)

			// What the old code produced: a started no-op span on the part.
			startedCtx, _ := tp.Tracer(name).Start(part.GetContext(), "test")
			started := part.WithContext(startedCtx)

			out, _ := WithChildSpan(tp, "test", part)
			assert.Equal(t, GetTraceID(started), GetTraceID(out))
			assert.Equal(t, trace.SpanFromContext(started.GetContext()).SpanContext(), trace.SpanFromContext(out.GetContext()).SpanContext())
			assert.Equal(t, GetActiveSpan(started) == nil, GetActiveSpan(out) == nil)
			assert.Nil(t, GetActiveSpan(out))

			startedSpan, outSpan := GetSpan(started), GetSpan(out)
			require.NotNil(t, startedSpan)
			require.NotNil(t, outSpan)
			startedMap, err := startedSpan.TextMap()
			require.NoError(t, err)
			outMap, err := outSpan.TextMap()
			require.NoError(t, err)
			assert.Equal(t, startedMap, outMap)

			batch := message.Batch{part}
			InitSpans(tp, "test", batch)
			assert.Equal(t, GetTraceID(started), GetTraceID(batch[0]))
		})
	}
}

// A program embedding Bento can hand it a message whose context carries a
// recording span from its own provider while Bento's tracer is off. Bento
// must treat that span exactly as it did before: start a (no-op) child, hand
// back a new part, and leave the caller's span open and untouched.
func TestNoopProviderLeavesForeignRecordingSpanAlone(t *testing.T) {
	foreign, sr := newRecordingProvider()
	ctx, foreignSpan := foreign.Tracer("embedder").Start(context.Background(), "outer")
	plain := message.NewPart([]byte("plain"))
	carrying := message.WithContext(ctx, message.NewPart([]byte("carrying")))
	require.NotNil(t, GetActiveSpan(carrying))

	prov := noop.NewTracerProvider()

	out, span := WithChildSpan(prov, "child", carrying)
	require.NotNil(t, span, "a part carrying a recording span takes the ordinary path")
	assert.NotSame(t, carrying, out)
	assert.Nil(t, GetActiveSpan(out), "the child started by the no-op provider does not record")
	assert.Equal(t, GetTraceID(carrying), GetTraceID(out))
	span.SetTag("error", "true")
	span.Finish()

	batch := message.Batch{plain, carrying}
	outBatch, spans := WithChildSpans(prov, "child", batch)
	require.Len(t, spans, 2)
	assert.Nil(t, spans[0], "the plain part beside it still skips")
	assert.Same(t, plain, outBatch[0])
	assert.NotNil(t, spans[1])
	assert.NotSame(t, carrying, outBatch[1])
	assert.Nil(t, GetActiveSpan(outBatch[1]))
	FinishSpans(outBatch)

	assert.Empty(t, sr.Ended(), "the embedder's span must still be open")
	assert.True(t, foreignSpan.IsRecording())
	foreignSpan.End()
	ended := sr.Ended()
	require.Len(t, ended, 1)
	assert.Empty(t, ended[0].Attributes(), "nothing was written to the embedder's span")
}

func TestWithChildSpanRecording(t *testing.T) {
	tp, sr := newRecordingProvider()
	part := message.NewPart([]byte("hello"))

	out, span := WithChildSpan(tp, "child", part)
	require.NotNil(t, span)
	assert.NotSame(t, part, out)
	assert.NotNil(t, GetActiveSpan(out))
	assert.NotEqual(t, EmptyTraceID, GetTraceID(out))
	assert.Nil(t, GetActiveSpan(part), "the original part is unchanged")

	span.SetTag("k", "v")
	span.LogKV("event", "x")
	m, err := span.TextMap()
	require.NoError(t, err)
	assert.NotNil(t, m)
	span.Finish()

	ended := sr.Ended()
	require.Len(t, ended, 1)
	assert.Equal(t, "child", ended[0].Name())
}

func TestWithChildSpansRecording(t *testing.T) {
	tp, sr := newRecordingProvider()
	batch := newTestBatch(3)

	out, spans := WithChildSpans(tp, "child", batch)
	require.Len(t, out, 3)
	require.Len(t, spans, 3)
	for i := range out {
		assert.NotSame(t, batch[i], out[i])
		assert.NotNil(t, spans[i])
		assert.NotNil(t, GetActiveSpan(out[i]))
		spans[i].Finish()
	}
	assert.Len(t, sr.Ended(), 3)
}

func TestWithChildSpanRecordingNestsUnderParent(t *testing.T) {
	tp, sr := newRecordingProvider()
	part := InitSpan(tp, "root", message.NewPart([]byte("hello")))
	require.NotNil(t, GetActiveSpan(part))

	out, span := WithChildSpan(tp, "child", part)
	span.Finish()
	FinishSpans(message.Batch{part})

	ended := sr.Ended()
	require.Len(t, ended, 2)
	child, root := ended[0], ended[1]
	assert.Equal(t, "child", child.Name())
	assert.Equal(t, "root", root.Name())
	assert.Equal(t, root.SpanContext().SpanID(), child.Parent().SpanID())
	assert.Equal(t, root.SpanContext().TraceID(), child.SpanContext().TraceID())
	assert.Equal(t, root.SpanContext().TraceID().String(), GetTraceID(out))
}

func TestInitSpansRecording(t *testing.T) {
	tp, sr := newRecordingProvider()
	batch := newTestBatch(3)
	orig := append(message.Batch(nil), batch...)

	InitSpans(tp, "root", batch)
	for i := range batch {
		assert.NotSame(t, orig[i], batch[i])
		assert.NotNil(t, GetActiveSpan(batch[i]))
	}

	// Spans already present are not replaced.
	again := append(message.Batch(nil), batch...)
	InitSpans(tp, "root", batch)
	for i := range batch {
		assert.Same(t, again[i], batch[i])
	}

	FinishSpans(batch)
	assert.Len(t, sr.Ended(), 3)
}

func BenchmarkWithChildSpanNoop(b *testing.B) {
	tp := noop.NewTracerProvider()
	part := message.NewPart([]byte(`{"foo":"bar"}`))

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, span := WithChildSpan(tp, "bench", part)
		span.Finish()
	}
}

func BenchmarkWithChildSpansNoop(b *testing.B) {
	tp := noop.NewTracerProvider()
	batch := make(message.Batch, 500)
	for i := range batch {
		batch[i] = message.NewPart([]byte(`{"foo":"bar"}`))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, spans := WithChildSpans(tp, "bench", batch)
		for _, s := range spans {
			s.Finish()
		}
	}
}

func BenchmarkInitSpansNoop(b *testing.B) {
	tp := noop.NewTracerProvider()
	batch := make(message.Batch, 500)
	for i := range batch {
		batch[i] = message.NewPart([]byte(`{"foo":"bar"}`))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		InitSpans(tp, "bench", batch)
	}
}
