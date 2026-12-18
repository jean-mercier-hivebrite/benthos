// Copyright 2025 Redpanda Data, Inc.

package service

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type fnBatchReader struct {
	connectWithContext   func(ctx context.Context) error
	readBatchWithContext func(ctx context.Context) (MessageBatch, AckFunc, error)
	close                func(ctx context.Context) error
}

func (f *fnBatchReader) Connect(ctx context.Context) error {
	return f.connectWithContext(ctx)
}

func (f *fnBatchReader) ReadBatch(ctx context.Context) (MessageBatch, AckFunc, error) {
	return f.readBatchWithContext(ctx)
}

func (f *fnBatchReader) Close(ctx context.Context) error {
	return f.close(ctx)
}

func TestSpanBatchReader(t *testing.T) {
	tests := []struct {
		name     string
		contents string
		mapping  string
	}{
		{
			name:     "mapping fails",
			contents: `{}`,
			mapping:  `root.foo = this.bar.not_null()`,
		},
		{
			name:     "result not JSON",
			contents: `{}`,
			mapping:  `root = "this isnt json"`,
		},
		{
			name:     "result not an object",
			contents: `{}`,
			mapping:  `root = ["foo","bar"]`,
		},
		{
			name:     "result not a span",
			contents: `{}`,
			mapping:  `root = {"foo":"bar"}`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var connCalled, closeCalled, waitCalled bool

			spec := NewConfigSpec().Field(NewExtractTracingSpanMappingField())
			pConf, err := spec.ParseYAML(fmt.Sprintf(`extract_tracing_map: '%v'`, test.mapping), nil)
			require.NoError(t, err)

			r, err := pConf.WrapBatchInputExtractTracingSpanMapping("foo", &fnBatchReader{
				connectWithContext: func(ctx context.Context) error {
					connCalled = true
					return nil
				},
				readBatchWithContext: func(ctx context.Context) (MessageBatch, AckFunc, error) {
					m := MessageBatch{
						NewMessage([]byte(test.contents)),
					}
					return m, func(context.Context, error) error {
						return nil
					}, nil
				},
				close: func(ctx context.Context) error {
					closeCalled = true
					waitCalled = true
					return nil
				},
			})
			require.NoError(t, err)

			assert.NoError(t, r.Connect(t.Context()))

			res, _, err := r.ReadBatch(t.Context())
			require.NoError(t, err)
			assert.Len(t, res, 1)

			rBytes, err := res[0].AsBytes()
			require.NoError(t, err)
			assert.Equal(t, test.contents, string(rBytes))

			assert.NoError(t, r.Close(t.Context()))

			assert.True(t, connCalled)
			assert.True(t, closeCalled)
			assert.True(t, waitCalled)
		})
	}
}

func TestSpanBatchReaderExtractsEachMessage(t *testing.T) {
	prev := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTextMapPropagator(prev) })

	traceparents := []string{
		"00-11111111111111111111111111111111-1111111111111111-01",
		"00-22222222222222222222222222222222-2222222222222222-01",
		"00-33333333333333333333333333333333-3333333333333333-01",
	}

	spec := NewConfigSpec().Field(NewExtractTracingSpanMappingField())
	pConf, err := spec.ParseYAML(`extract_tracing_map: 'root = @'`, nil)
	require.NoError(t, err)

	r, err := pConf.WrapBatchInputExtractTracingSpanMapping("foo", &fnBatchReader{
		connectWithContext: func(context.Context) error { return nil },
		readBatchWithContext: func(context.Context) (MessageBatch, AckFunc, error) {
			var batch MessageBatch
			for _, tp := range traceparents {
				msg := NewMessage([]byte(`{}`))
				msg.MetaSetMut("traceparent", tp)
				batch = append(batch, msg)
			}
			return batch, func(context.Context, error) error { return nil }, nil
		},
		close: func(context.Context) error { return nil },
	})
	require.NoError(t, err)

	res, _, err := r.ReadBatch(t.Context())
	require.NoError(t, err)
	require.Len(t, res, len(traceparents))

	for index, msg := range res {
		want, err := trace.TraceIDFromHex(traceparents[index][3:35])
		require.NoError(t, err)
		assert.Equal(t, want, trace.SpanContextFromContext(msg.Context()).TraceID(), "message %d", index)
	}
}

type fnReader struct {
	connectWithContext func(ctx context.Context) error
	readWithContext    func(ctx context.Context) (*Message, AckFunc, error)
	close              func(ctx context.Context) error
}

func (f *fnReader) Connect(ctx context.Context) error {
	return f.connectWithContext(ctx)
}

func (f *fnReader) Read(ctx context.Context) (*Message, AckFunc, error) {
	return f.readWithContext(ctx)
}

func (f *fnReader) Close(ctx context.Context) error {
	return f.close(ctx)
}

func TestSpanReader(t *testing.T) {
	tests := []struct {
		name     string
		contents string
		mapping  string
	}{
		{
			name:     "mapping fails",
			contents: `{}`,
			mapping:  `root.foo = this.bar.not_null()`,
		},
		{
			name:     "result not JSON",
			contents: `{}`,
			mapping:  `root = "this isnt json"`,
		},
		{
			name:     "result not an object",
			contents: `{}`,
			mapping:  `root = ["foo","bar"]`,
		},
		{
			name:     "result not a span",
			contents: `{}`,
			mapping:  `root = {"foo":"bar"}`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var connCalled, closeCalled, waitCalled bool

			spec := NewConfigSpec().Field(NewExtractTracingSpanMappingField())
			pConf, err := spec.ParseYAML(fmt.Sprintf(`extract_tracing_map: '%v'`, test.mapping), nil)
			require.NoError(t, err)

			r, err := pConf.WrapInputExtractTracingSpanMapping("foo", &fnReader{
				connectWithContext: func(ctx context.Context) error {
					connCalled = true
					return nil
				},
				readWithContext: func(ctx context.Context) (*Message, AckFunc, error) {
					m := NewMessage([]byte(test.contents))
					return m, func(context.Context, error) error {
						return nil
					}, nil
				},
				close: func(ctx context.Context) error {
					closeCalled = true
					waitCalled = true
					return nil
				},
			})
			require.NoError(t, err)

			assert.NoError(t, r.Connect(t.Context()))

			msg, _, err := r.Read(t.Context())
			require.NoError(t, err)

			rBytes, err := msg.AsBytes()
			require.NoError(t, err)
			assert.Equal(t, test.contents, string(rBytes))

			assert.NoError(t, r.Close(t.Context()))

			assert.True(t, connCalled)
			assert.True(t, closeCalled)
			assert.True(t, waitCalled)
		})
	}
}
