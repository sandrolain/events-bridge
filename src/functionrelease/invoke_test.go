package functionrelease

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/functionprocess"
	"github.com/sandrolain/events-bridge/src/functionprotocol"
)

func TestInvokePreservesIntentionalResponseAndRepeatedHeaders(t *testing.T) {
	release, config := shellRelease(t, functionprotocol.Frame{
		Envelope: functionprotocol.Envelope{Type: "response", Status: 422, Headers: map[string][]string{"Set-Cookie": {"a=1", "b=2"}}},
		Body:     []byte{0x00, 0x80, 0xff},
	}, "printf diagnostic >&2\n")
	var logs bytes.Buffer
	config.Logs = func(string) io.Writer { return &logs }
	response, err := Invoke(context.Background(), release, InvocationRequest{Data: []byte("input"), HTTP: &HTTPRequest{
		Method: "POST", Path: "/submit", Query: map[string][]string{"tag": {"a", "b"}},
		Headers: map[string][]string{"X-Test": {"one", "two"}}, RequestID: "request-1",
	}}, config)
	if err != nil {
		t.Fatal(err)
	}
	if response.HTTP == nil || response.HTTP.Status != 422 || len(response.HTTP.Headers["Set-Cookie"]) != 2 || !bytes.Equal(response.HTTP.Body, []byte{0x00, 0x80, 0xff}) {
		t.Fatalf("response = %+v, want 422, repeated headers and binary body", response)
	}
	if logs.String() != "diagnostic" {
		t.Fatalf("logs = %q, want the function stderr", logs.String())
	}
}

func TestInvokeRunsTypeScriptWithConfiguredEnvironment(t *testing.T) {
	root := t.TempDir()
	responsePath := filepath.Join(root, "response.bin")
	var output bytes.Buffer
	if err := functionprotocol.WriteFrame(&output, functionprotocol.Frame{
		Envelope: functionprotocol.Envelope{Type: "response", Status: 422}, Body: []byte("typescript response"),
	}, functionprotocol.Limits{}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(responsePath, output.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	entryPoint := filepath.Join(root, "dist", "index.js")
	if err := os.Mkdir(filepath.Dir(entryPoint), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(entryPoint, []byte("// fake node entry point"), 0o600); err != nil {
		t.Fatal(err)
	}
	tools := filepath.Join(root, "tools")
	if err := os.Mkdir(tools, 0o700); err != nil {
		t.Fatal(err)
	}
	oldPath := os.Getenv("PATH")
	t.Setenv("PATH", tools+string(os.PathListSeparator)+oldPath)
	nodePath := filepath.Join(tools, "node")
	if err := os.WriteFile(nodePath, []byte("#!/bin/sh\n[ \"$FUNCTION_ALLOWED\" = visible ] || exit 7\ncat \"$FUNCTION_RESPONSE\" >&3\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(nodePath, 0o700); err != nil { // #nosec G302 -- fake Node runtime must be executable in the isolated test directory.
		t.Fatal(err)
	}
	release := Release{Directory: root, Runtime: "typescript", Executable: runtimeNode, EntryPoint: filepath.Join("dist", "index.js")}
	response, err := Invoke(context.Background(), release, InvocationRequest{HTTP: &HTTPRequest{}}, InvokeConfig{
		Environment: map[string]string{"FUNCTION_ALLOWED": "visible", "FUNCTION_RESPONSE": responsePath},
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.HTTP == nil || response.HTTP.Status != 422 || string(response.HTTP.Body) != "typescript response" {
		t.Fatalf("TypeScript response = %+v", response)
	}
}

func TestInvokeCarriesGenericEventAndReturnsDataAndMetadata(t *testing.T) {
	root := t.TempDir()
	responsePath := filepath.Join(root, "response.bin")
	requestPath := filepath.Join(root, "request.bin")
	var output bytes.Buffer
	if err := functionprotocol.WriteFrame(&output, functionprotocol.Frame{
		Envelope: functionprotocol.Envelope{Type: "response", Metadata: map[string]string{"handled": "yes"}},
		Body:     []byte("updated event"),
	}, functionprotocol.Limits{}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(responsePath, output.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	commandPath := filepath.Join(root, "handler.sh")
	if err := os.WriteFile(commandPath, []byte("#!/bin/sh\ncat > \"$FUNCTION_REQUEST\"\ncat \"$FUNCTION_RESPONSE\" >&3\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(commandPath, 0o700); err != nil { // #nosec G302 -- fake runtime must be executable in the isolated test directory.
		t.Fatal(err)
	}
	release := Release{Directory: root, Runtime: "go", Executable: "handler.sh"}
	request := InvocationRequest{ID: []byte("event-7"), Data: []byte{0x00, 0x80, 0xff}, Metadata: map[string]string{"source.type": "nats", "event.type": "created"}}
	response, err := Invoke(context.Background(), release, request, InvokeConfig{Environment: map[string]string{
		"FUNCTION_REQUEST": requestPath, "FUNCTION_RESPONSE": responsePath,
	}})
	if err != nil {
		t.Fatal(err)
	}
	if response.HTTP != nil || string(response.Data) != "updated event" || response.Metadata["handled"] != "yes" {
		t.Fatalf("generic response = %+v", response)
	}
	requestBytes, err := os.ReadFile(requestPath) // #nosec G304 -- requestPath is under t.TempDir.
	if err != nil {
		t.Fatal(err)
	}
	frame, err := functionprotocol.ReadFrame(bytes.NewReader(requestBytes), functionprotocol.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if string(frame.Envelope.EventID) != "event-7" || frame.Envelope.Metadata["source.type"] != "nats" || frame.Envelope.Metadata["event.type"] != "created" || !bytes.Equal(frame.Body, request.Data) {
		t.Fatalf("generic request frame = %+v body=%v", frame.Envelope, frame.Body)
	}
}

func TestInvokeKillsDescendantsHoldingOutputPipes(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "late-output")
	release, config := shellRelease(t, functionprotocol.Frame{Envelope: functionprotocol.Envelope{Type: "response", Status: 200}}, "(sleep 0.6; printf late > \"$LATE_MARKER\") &\n")
	config.Environment["LATE_MARKER"] = marker
	started := time.Now()
	if _, err := Invoke(context.Background(), release, InvocationRequest{}, config); err == nil {
		t.Fatal("Invoke() accepted a process with a descendant holding its output pipe")
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("descendant cleanup took %s, want under one second", elapsed)
	}
	time.Sleep(700 * time.Millisecond)
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("late descendant wrote output after invocation cleanup: %v", err)
	}
}

func TestInvokeRejectsInvalidOrOversizedOutput(t *testing.T) {
	release, config := shellRelease(t, functionprotocol.Frame{Envelope: functionprotocol.Envelope{Type: "response", Status: 200}}, "")
	responsePath := filepath.Join(release.Directory, "response.bin")
	data, err := os.ReadFile(responsePath) // #nosec G304 -- responsePath is created under t.TempDir.
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(responsePath, append(data, 0x01), 0o600); err != nil { // #nosec G703 -- responsePath is under t.TempDir().
		t.Fatal(err)
	}
	if _, err := Invoke(context.Background(), release, InvocationRequest{}, config); err == nil {
		t.Fatal("Invoke() accepted trailing output")
	}
	if err := os.WriteFile(responsePath, bytes.Repeat([]byte("x"), 128), 0o600); err != nil {
		t.Fatal(err)
	}
	config.ProtocolLimits = functionprotocol.Limits{MaxEnvelopeBytes: 32, MaxBodyBytes: 16, MaxTotalBytes: 64}
	if _, err := Invoke(context.Background(), release, InvocationRequest{}, config); err == nil {
		t.Fatal("Invoke() accepted output beyond configured total limit")
	}
}

func TestInvokeEnforcesExecutionTimeout(t *testing.T) {
	release, config := shellRelease(t, functionprotocol.Frame{Envelope: functionprotocol.Envelope{Type: "response", Status: 200}}, "sleep 2\n")
	config.Timeout = 20 * time.Millisecond
	started := time.Now()
	if _, err := Invoke(context.Background(), release, InvocationRequest{}, config); err == nil {
		t.Fatal("Invoke() succeeded after timeout")
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("timeout took %s, want under one second", elapsed)
	}
}

func TestSmokeTestAcceptsValidApplicationErrorAndRejectsServerError(t *testing.T) {
	release, config := shellRelease(t, functionprotocol.Frame{Envelope: functionprotocol.Envelope{Type: "response", Status: 404}}, "")
	if err := SmokeTest(context.Background(), release, config); err != nil {
		t.Fatalf("SmokeTest() rejected intentional 404: %v", err)
	}
	release, config = shellRelease(t, functionprotocol.Frame{Envelope: functionprotocol.Envelope{Type: "response", Status: 503}}, "")
	if err := SmokeTest(context.Background(), release, config); err == nil {
		t.Fatal("SmokeTest() accepted HTTP 503")
	}
}

func shellRelease(t *testing.T, response functionprotocol.Frame, extraScript string) (Release, InvokeConfig) {
	t.Helper()
	root := t.TempDir()
	responsePath := filepath.Join(root, "response.bin")
	var output bytes.Buffer
	if err := functionprotocol.WriteFrame(&output, response, functionprotocol.Limits{}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(responsePath, output.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	commandPath := filepath.Join(root, "handler.sh")
	script := "#!/bin/sh\ncat >/dev/null\n" + extraScript + "cat \"$FUNCTION_RESPONSE\" >&3\n"
	if err := os.WriteFile(commandPath, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(commandPath, 0o700); err != nil { // #nosec G302 -- fake runtime must be executable in the isolated test directory.
		t.Fatal(err)
	}
	return Release{Directory: root, Runtime: "go", Executable: "handler.sh"}, InvokeConfig{Environment: map[string]string{"FUNCTION_RESPONSE": responsePath}}
}

func TestInvokeKeepsStdoutOutOfResponseAndBoundsLogs(t *testing.T) {
	release, config := shellRelease(t, functionprotocol.Frame{
		Envelope: functionprotocol.Envelope{Type: "response", Status: 200}, Body: []byte("body"),
	}, "echo garbage\ni=0\nwhile [ $i -lt 1500 ]; do echo line; i=$((i+1)); done\n")
	var logs bytes.Buffer
	config.Logs = func(string) io.Writer { return &logs }
	response, err := Invoke(context.Background(), release, InvocationRequest{HTTP: &HTTPRequest{Method: "GET", Path: "/"}}, config)
	if err != nil {
		t.Fatalf("Invoke() error = %v", err)
	}
	if response.HTTP == nil || string(response.HTTP.Body) != "body" {
		t.Fatalf("response = %+v, want body unaffected by stdout", response)
	}
	lines := bytes.Count(logs.Bytes(), []byte("\n"))
	if !bytes.Contains(logs.Bytes(), []byte("garbage")) || !bytes.Contains(logs.Bytes(), []byte("events-bridge: function output truncated")) {
		t.Fatalf("logs = %q, want stdout text and a truncation marker", logs.String())
	}
	if lines > LogMaxLines+2 || logs.Len() > LogMaxBytes+256 {
		t.Fatalf("logs use %d lines and %d bytes, want within limits", lines, logs.Len())
	}
}

func TestInvokeEnforcesCPUTimeLimit(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("resource limits are implemented on Linux only")
	}
	release, config := shellRelease(t, functionprotocol.Frame{
		Envelope: functionprotocol.Envelope{Type: "response", Status: 200}, Body: []byte("body"),
	}, "while :; do :; done\n")
	config.Timeout = 20 * time.Second
	config.Resources = functionprocess.Limits{CPUTime: time.Second}
	start := time.Now()
	if _, err := Invoke(context.Background(), release, InvocationRequest{HTTP: &HTTPRequest{Method: "GET", Path: "/"}}, config); err == nil {
		t.Fatal("expected the CPU limit to stop the function")
	}
	if elapsed := time.Since(start); elapsed > 15*time.Second {
		t.Fatalf("CPU limit took %s to take effect", elapsed)
	}
}
