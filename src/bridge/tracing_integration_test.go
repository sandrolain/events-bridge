package bridge

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type httpTraceSourceMessage struct {
	fields map[string]string
	acks   *atomic.Int32
	naks   *atomic.Int32
}

func (m *httpTraceSourceMessage) GetID() []byte { return []byte("event-1") }
func (m *httpTraceSourceMessage) GetMetadata() (map[string]string, error) {
	return map[string]string{}, nil
}
func (m *httpTraceSourceMessage) GetData() ([]byte, error)           { return []byte("payload"), nil }
func (m *httpTraceSourceMessage) Ack(*message.ReplyData) error       { m.acks.Add(1); return nil }
func (m *httpTraceSourceMessage) Nak() error                         { m.naks.Add(1); return nil }
func (m *httpTraceSourceMessage) W3CTraceContext() map[string]string { return m.fields }

type httpTraceForwardRunner struct{ endpoint string }

func (r httpTraceForwardRunner) Process(ctx context.Context, _ *message.RunnerInput) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.endpoint, nil)
	if err != nil {
		return err
	}
	for key, value := range message.W3CTraceHeaders(ctx) {
		req.Header.Set(key, value)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("downstream bridge returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func (httpTraceForwardRunner) Close() error { return nil }

func TestTraceContextContinuesAcrossTwoBridgeInstancesOverHTTP(t *testing.T) {
	newBridge := func(sourceType string, exporter *tracetest.InMemoryExporter) *EventsBridge {
		provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sdktrace.NewSimpleSpanProcessor(exporter)))
		t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
		return &EventsBridge{
			cfg:             &config.Config{Source: connectors.SourceConfig{Type: sourceType}},
			logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
			metrics:         telemetry.NoopObserver(),
			tracer:          provider.Tracer("bridge-integration-test"),
			tracePropagator: propagation.TraceContext{},
		}
	}

	upstreamTraceID, err := trace.TraceIDFromHex("01000000000000000000000000000001")
	require.NoError(t, err)
	upstreamSpanID, err := trace.SpanIDFromHex("0100000000000001")
	require.NoError(t, err)
	traceState, err := trace.ParseTraceState("vendor=value")
	require.NoError(t, err)
	upstream := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: upstreamTraceID, SpanID: upstreamSpanID, TraceFlags: trace.FlagsSampled,
		TraceState: traceState, Remote: true,
	})
	inbound := propagation.MapCarrier{}
	(propagation.TraceContext{}).Inject(trace.ContextWithRemoteSpanContext(context.Background(), upstream), inbound)

	exporterA := tracetest.NewInMemoryExporter()
	exporterB := tracetest.NewInMemoryExporter()
	bridgeA := newBridge("http", exporterA)
	bridgeB := newBridge("http", exporterB)
	var ackA, nakA, ackB, nakB atomic.Int32
	var downstreamProcessed atomic.Int32
	var baggageSeen atomic.Bool

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("baggage") != "" {
			baggageSeen.Store(true)
		}
		carrier := map[string]string{"traceparent": r.Header.Get("traceparent"), "tracestate": r.Header.Get("tracestate")}
		downstream := message.NewRunnerMessage(&httpTraceSourceMessage{fields: carrier, acks: &ackB, naks: &nakB})
		messages := make(chan *message.RunnerMessage, 1)
		if !bridgeB.admitContextMessage(r.Context(), messages, downstream) {
			http.Error(w, "downstream event was rejected", http.StatusInternalServerError)
			return
		}
		downstream = <-messages
		runErr := bridgeB.callRunner(downstream.TraceContext(r.Context()), downstream, 0, "http-sink", traceTestRunner{process: func(ctx context.Context, _ *message.RunnerInput) error {
			if !trace.SpanFromContext(ctx).SpanContext().IsValid() {
				return fmt.Errorf("downstream runner has no active trace span")
			}
			downstreamProcessed.Add(1)
			return nil
		}})
		if runErr != nil {
			downstream.GetOriginal().Nak()
			downstream.FinishTrace(string(pipelineFailed), runErr)
			http.Error(w, runErr.Error(), http.StatusInternalServerError)
			return
		}
		if err := downstream.GetOriginal().Ack(nil); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		downstream.FinishTrace(string(pipelineCompleted), nil)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	upstreamMessage := message.NewRunnerMessage(&httpTraceSourceMessage{fields: inbound, acks: &ackA, naks: &nakA})
	messages := make(chan *message.RunnerMessage, 1)
	require.True(t, bridgeA.admitContextMessage(context.Background(), messages, upstreamMessage))
	upstreamMessage = <-messages
	err = bridgeA.callRunner(upstreamMessage.TraceContext(context.Background()), upstreamMessage, 0, "http-forward", httpTraceForwardRunner{endpoint: server.URL})
	require.NoError(t, err)
	require.NoError(t, upstreamMessage.GetOriginal().Ack(nil))
	upstreamMessage.FinishTrace(string(pipelineCompleted), nil)

	require.EqualValues(t, 1, ackA.Load())
	require.EqualValues(t, 0, nakA.Load())
	require.EqualValues(t, 1, ackB.Load())
	require.EqualValues(t, 0, nakB.Load())
	require.EqualValues(t, 1, downstreamProcessed.Load())
	require.False(t, baggageSeen.Load())

	spansA := exporterA.GetSpans()
	spansB := exporterB.GetSpans()
	require.Len(t, spansA, 2)
	require.Len(t, spansB, 2)
	var upstreamPipeline, upstreamRunner, downstreamPipeline tracetest.SpanStub
	for _, span := range spansA {
		switch span.Name {
		case "pipeline":
			upstreamPipeline = span
		case "runner.attempt":
			upstreamRunner = span
		}
	}
	for _, span := range spansB {
		if span.Name == "pipeline" {
			downstreamPipeline = span
		}
	}
	require.Equal(t, upstream.TraceID(), upstreamRunner.SpanContext.TraceID())
	require.Equal(t, upstream.TraceID(), upstreamPipeline.SpanContext.TraceID())
	require.Equal(t, upstream.SpanID(), upstreamPipeline.Parent.SpanID())
	require.Equal(t, upstreamPipeline.SpanContext.SpanID(), upstreamRunner.Parent.SpanID())
	require.Equal(t, upstream.TraceID(), downstreamPipeline.SpanContext.TraceID())
	require.Equal(t, upstreamRunner.SpanContext.SpanID(), downstreamPipeline.Parent.SpanID())
	require.True(t, downstreamPipeline.Parent.IsRemote())
	require.Equal(t, traceState, downstreamPipeline.SpanContext.TraceState())
}
