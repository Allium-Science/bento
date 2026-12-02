package processor

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/warpstreamlabs/bento/internal/component"
	"github.com/warpstreamlabs/bento/internal/message"
)

type tracerObs struct {
	component.Observability
	tp trace.TracerProvider
}

func (o tracerObs) Tracer() trace.TracerProvider { return o.tp }

func newTracerObs(tp trace.TracerProvider) component.Observability {
	return tracerObs{Observability: component.NoopObservability(), tp: tp}
}

func TestMarkErrNilSpan(t *testing.T) {
	t.Run("part without a span still records the error", func(t *testing.T) {
		part := message.NewPart([]byte("foo"))
		assert.NotPanics(t, func() { MarkErr(part, nil, errors.New("boom")) })
		assert.EqualError(t, part.ErrorGet(), "boom")
	})

	t.Run("nil error is a no-op", func(t *testing.T) {
		part := message.NewPart([]byte("foo"))
		MarkErr(part, nil, nil)
		assert.NoError(t, part.ErrorGet())
	})
}

func TestProcessorErrorRecordedWithNoopTracer(t *testing.T) {
	obs := newTracerObs(noop.NewTracerProvider())

	t.Run("single message processor", func(t *testing.T) {
		agrp := NewAutoObservedProcessor("foo", &fnProcessor{
			fn: func(c context.Context, m *message.Part) ([]*message.Part, error) {
				return nil, errors.New("boom")
			},
		}, obs)

		msgs, err := agrp.ProcessBatch(context.Background(), message.QuickBatch([][]byte{[]byte("a"), []byte("b")}))
		require.NoError(t, err)
		require.Len(t, msgs, 1)
		require.Len(t, msgs[0], 2)
		for _, p := range msgs[0] {
			assert.EqualError(t, p.ErrorGet(), "boom")
		}
	})

	t.Run("batch processor, whole batch error", func(t *testing.T) {
		agrp := NewAutoObservedBatchedProcessor("foo", &fnBatchProcessor{
			fn: func(c *BatchProcContext, msgs message.Batch) ([]message.Batch, error) {
				// Spans are indexable by message and nil-safe.
				c.Span(0).SetTag("k", "v")
				c.Span(1).LogKV("event", "x")
				return nil, errors.New("boom")
			},
		}, obs)

		msgs, err := agrp.ProcessBatch(context.Background(), message.QuickBatch([][]byte{[]byte("a"), []byte("b")}))
		require.NoError(t, err)
		require.Len(t, msgs, 1)
		require.Len(t, msgs[0], 2)
		for _, p := range msgs[0] {
			assert.ErrorContains(t, p.ErrorGet(), "boom")
		}
	})

	t.Run("batch processor, individual errors", func(t *testing.T) {
		agrp := NewAutoObservedBatchedProcessor("foo", &fnBatchProcessor{
			fn: func(c *BatchProcContext, msgs message.Batch) ([]message.Batch, error) {
				c.OnError(errors.New("bad"), 1, nil)
				return []message.Batch{msgs}, nil
			},
		}, obs)

		msgs, err := agrp.ProcessBatch(context.Background(), message.QuickBatch([][]byte{[]byte("a"), []byte("b")}))
		require.NoError(t, err)
		require.Len(t, msgs, 1)
		assert.NoError(t, msgs[0][0].ErrorGet())
		assert.ErrorContains(t, msgs[0][1].ErrorGet(), "bad")
	})
}

func TestProcessorErrorRecordedOnSpanWithRecordingTracer(t *testing.T) {
	sr := tracetest.NewSpanRecorder()
	obs := newTracerObs(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr)))

	agrp := NewAutoObservedProcessor("foo", &fnProcessor{
		fn: func(c context.Context, m *message.Part) ([]*message.Part, error) {
			return nil, errors.New("boom")
		},
	}, obs)

	part := message.NewPart([]byte("a"))
	msgs, err := agrp.ProcessBatch(context.Background(), message.Batch{part})
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	assert.EqualError(t, msgs[0][0].ErrorGet(), "boom")

	ended := sr.Ended()
	require.Len(t, ended, 1)
	assert.Equal(t, "foo", ended[0].Name())

	var tagged bool
	for _, kv := range ended[0].Attributes() {
		if string(kv.Key) == "error" && kv.Value.AsString() == "true" {
			tagged = true
		}
	}
	assert.True(t, tagged, "error tag set on the span")
	require.Len(t, ended[0].Events(), 1)
}
