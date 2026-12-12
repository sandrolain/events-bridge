//go:build integration

package bridge

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.opentelemetry.io/otel/trace"
)

const (
	tracewayImage         = "ghcr.io/tracewayapp/traceway:v2.1.19-sqlite"
	tracewayProjectToken  = "events-bridge-trace-token"
	tracewayDemoEmail     = "admin@events-bridge.example"
	tracewayDemoPassword  = "events-bridge-demo-password"
	tracewayBootstrapPath = "../../examples/site-deploy/traceway-bootstrap.yaml"
)

func TestTracewayStoresBridgeTrace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        tracewayImage,
			ExposedPorts: []string{"80/tcp"},
			Env: map[string]string{
				"JWT_SECRET":           "events-bridge-traceway-integration-secret-0123456789",
				"BOOTSTRAP_FILE":       "/etc/traceway/bootstrap.yaml",
				"SQLITE_CACHE_SIZE_MB": "16",
			},
			Files: []testcontainers.ContainerFile{{
				HostFilePath:      filepath.Clean(tracewayBootstrapPath),
				ContainerFilePath: "/etc/traceway/bootstrap.yaml",
				FileMode:          0o444,
			}},
			WaitingFor: wait.ForHTTP("/health").WithPort("80/tcp").WithStartupTimeout(4 * time.Minute),
		},
		Started: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
		defer cleanupCancel()
		require.NoError(t, container.Terminate(cleanupCtx))
	})

	host, err := container.Host(ctx)
	require.NoError(t, err)
	port, err := container.MappedPort(ctx, "80/tcp")
	require.NoError(t, err)
	baseURL := fmt.Sprintf("http://%s:%s", host, port.Port())

	t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "Authorization=Bearer "+tracewayProjectToken)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	traceSet, err := telemetry.NewTraces(telemetry.TracesConfig{
		Enabled:     true,
		Protocol:    "http",
		Endpoint:    baseURL + "/api/otel/v1/traces",
		ServiceName: "events-bridge-traceway-integration",
	}, logger)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, traceSet.Shutdown()) })

	bridge := &EventsBridge{
		cfg:                  &config.Config{Source: connectors.SourceConfig{Type: "integration-test"}},
		logger:               logger,
		metrics:              telemetry.NoopObserver(),
		tracer:               traceSet.Tracer,
		tracePropagator:      traceSet.Propagator,
		traceShutdownTimeout: traceSet.ShutdownTimeout,
	}
	var acks, naks atomic.Int32
	msg := message.NewRunnerMessage(&httpTraceSourceMessage{
		fields: map[string]string{},
		acks:   &acks,
		naks:   &naks,
	})
	messages := make(chan *message.RunnerMessage, 1)
	require.True(t, bridge.admitContextMessage(ctx, messages, msg))
	msg = <-messages
	pipelineSpanID := trace.SpanContextFromContext(msg.TraceContext(ctx)).SpanID().String()
	traceID := trace.SpanContextFromContext(msg.TraceContext(ctx)).TraceID().String()
	var runnerSpanID string
	err = bridge.callRunner(msg.TraceContext(ctx), msg, 0, "integration-test", traceTestRunner{process: func(runnerCtx context.Context, _ *message.RunnerInput) error {
		runnerSpanID = trace.SpanContextFromContext(runnerCtx).SpanID().String()
		return nil
	}})
	require.NoError(t, err)
	require.NoError(t, msg.GetOriginal().Ack(nil))
	msg.FinishTrace(string(pipelineCompleted), nil)
	require.NoError(t, traceSet.Provider.ForceFlush(ctx))
	require.EqualValues(t, 1, acks.Load())
	require.Zero(t, naks.Load())

	client := &http.Client{Timeout: 5 * time.Second}
	var loginResponse struct {
		Token    string `json:"token"`
		Projects []struct {
			ID string `json:"id"`
		} `json:"projects"`
	}
	loginBody := fmt.Sprintf(`{"email":%q,"password":%q}`, tracewayDemoEmail, tracewayDemoPassword)
	require.NoError(t, postJSON(ctx, client, baseURL+"/api/login", loginBody, "", &loginResponse))
	require.NotEmpty(t, loginResponse.Token)
	require.NotEmpty(t, loginResponse.Projects)
	projectID := loginResponse.Projects[0].ID
	require.NotEmpty(t, projectID)

	traceURL, err := url.Parse(baseURL + "/api/spans/traces/" + traceID)
	require.NoError(t, err)
	query := traceURL.Query()
	query.Set("projectId", projectID)
	query.Set("at", time.Now().UTC().Format(time.RFC3339Nano))
	traceURL.RawQuery = query.Encode()

	var traceResponse struct {
		Spans []struct {
			Name         string `json:"name"`
			TraceID      string `json:"traceId"`
			SpanID       string `json:"spanId"`
			ParentSpanID string `json:"parentSpanId"`
		} `json:"spans"`
	}
	var lastStatus int
	var lastBody string
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		request, requestErr := http.NewRequestWithContext(ctx, http.MethodGet, traceURL.String(), nil)
		require.NoError(t, requestErr)
		request.Header.Set("Authorization", "Bearer "+loginResponse.Token)
		response, requestErr := client.Do(request)
		if requestErr == nil {
			body, readErr := io.ReadAll(response.Body)
			_ = response.Body.Close()
			if readErr == nil {
				lastStatus = response.StatusCode
				lastBody = string(body)
				if response.StatusCode == http.StatusOK && json.Unmarshal(body, &traceResponse) == nil && len(traceResponse.Spans) > 0 {
					break
				}
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	require.Equalf(t, http.StatusOK, lastStatus, "Traceway span query response: %s", lastBody)
	require.NotEmpty(t, traceResponse.Spans, lastBody)

	spanByName := make(map[string]struct {
		traceID string
		spanID  string
		parent  string
	}, len(traceResponse.Spans))
	for _, span := range traceResponse.Spans {
		spanByName[span.Name] = struct {
			traceID string
			spanID  string
			parent  string
		}{traceID: span.TraceID, spanID: span.SpanID, parent: span.ParentSpanID}
	}
	pipeline, hasPipeline := spanByName["pipeline"]
	runner, hasRunner := spanByName["runner.attempt"]
	require.True(t, hasPipeline, "Traceway did not return the pipeline span: %s", lastBody)
	require.True(t, hasRunner, "Traceway did not return the runner span: %s", lastBody)
	require.Equal(t, traceID, pipeline.traceID)
	require.Equal(t, traceID, runner.traceID)
	require.Equal(t, pipelineSpanID, pipeline.spanID)
	require.Equal(t, runnerSpanID, runner.spanID)
	require.Equal(t, pipeline.spanID, runner.parent)
}

func postJSON(ctx context.Context, client *http.Client, endpoint, body, bearer string, result any) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		request.Header.Set("Authorization", "Bearer "+bearer)
	}
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		payload, _ := io.ReadAll(response.Body)
		return fmt.Errorf("POST %s returned HTTP %d: %s", endpoint, response.StatusCode, payload)
	}
	return json.NewDecoder(response.Body).Decode(result)
}
