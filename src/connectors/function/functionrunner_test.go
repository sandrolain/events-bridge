package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/sdk/evbf"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/connectors/function/internal/release"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/utils"
)

func TestFunctionRunnerBuildsSmokeTestsPromotesAndPreservesCurrentOnFailure(t *testing.T) {
	root := filepath.Join(t.TempDir(), "functions")
	store, err := release.OpenStore(root)
	if err != nil {
		t.Fatal(err)
	}
	allowReleaseCleanup(t, root)
	provider := &mutableBuildSource{revision: "rev-1", body: "first response"}
	cfg := &RunnerConfig{
		Source:  connectors.BuildSourceConfig{Type: "filesystem"},
		Runtime: "go", ReleasePath: root, BuildTimeout: 2 * time.Minute,
		InvokeTimeout: time.Second,
	}
	if err := validateRunnerConfig(cfg); err != nil {
		t.Fatal(err)
	}
	runner := &FunctionRunner{cfg: cfg, provider: provider, store: store, logger: slog.Default()}
	if err := runner.refresh(context.Background()); err != nil {
		t.Fatalf("initial build and smoke test failed: %v", err)
	}
	first, err := store.Current()
	if err != nil || first.SourceRevision != "rev-1" {
		t.Fatalf("first active release = %+v, err=%v", first, err)
	}
	input := message.NewRunnerInput(message.NewRunnerMessage(&httpFunctionMessage{
		request: &message.HTTPRequest{Method: "POST", Path: "/submit", ID: []byte("request-1"), Body: []byte("payload")},
	}))
	if err := runner.Process(context.Background(), input); err != nil {
		t.Fatal(err)
	}
	response := input.GetResponse()
	if response == nil || response.StatusCode != 422 || string(response.Body) != "first response" || len(response.Headers["Set-Cookie"]) != 2 {
		t.Fatalf("function response = %+v, want 422, binary-safe body and repeated cookies", response)
	}

	provider.revision = "rev-2"
	provider.body = "second response"
	if err := runner.refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	second, err := store.Current()
	if err != nil || second.SourceRevision != "rev-2" || second.ID == first.ID {
		t.Fatalf("updated release = %+v, err=%v", second, err)
	}
	if _, err := os.Stat(filepath.Join(first.Directory, first.Executable)); err != nil {
		t.Fatalf("prior immutable release was removed during promotion: %v", err)
	}

	provider.revision = "rev-3"
	provider.failCompile = true
	if err := runner.refresh(context.Background()); err == nil {
		t.Fatal("refresh succeeded for an invalid Go source")
	}
	current, err := store.Current()
	if err != nil || current.ID != second.ID {
		t.Fatalf("current release after build failure = %+v, err=%v; want %q", current, err, second.ID)
	}
}

func TestFunctionRunnerProcessesGenericEvents(t *testing.T) {
	root := filepath.Join(t.TempDir(), "functions")
	store, err := release.OpenStore(root)
	if err != nil {
		t.Fatal(err)
	}
	allowReleaseCleanup(t, root)
	stage, err := store.Stage()
	if err != nil {
		t.Fatal(err)
	}
	var responseFrame bytes.Buffer
	if err := evbf.WriteFrame(&responseFrame, evbf.Frame{
		Envelope: evbf.Envelope{Type: "response", Metadata: map[string]string{"handled": "yes"}},
		Body:     []byte("function output"),
	}, evbf.Limits{}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stage, "index.js"), responseFrame.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	release, err := store.Publish(stage, "generic-release", "typescript", "node", "index.js", "rev", "fingerprint")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Activate(release.ID); err != nil {
		t.Fatal(err)
	}
	tools := filepath.Join(t.TempDir(), "tools")
	if err := os.Mkdir(tools, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", tools+string(os.PathListSeparator)+os.Getenv("PATH"))
	nodePath := filepath.Join(tools, "node")
	if err := os.WriteFile(nodePath, []byte("#!/bin/sh\ncat \"$1\" >&3\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(nodePath, 0o700); err != nil { // #nosec G302 -- fake Node runtime must be executable in the isolated test directory.
		t.Fatal(err)
	}
	cfg := &RunnerConfig{Source: connectors.BuildSourceConfig{Type: "filesystem"}, Runtime: "typescript", ReleasePath: root, TypeScriptEntryPoint: "index.js", InvokeTimeout: time.Second}
	if err := validateRunnerConfig(cfg); err != nil {
		t.Fatal(err)
	}
	runner := &FunctionRunner{cfg: cfg, store: store, logger: slog.Default()}
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("source input"), map[string]string{"source.type": "nats", "event.type": "book.created"}))
	if err := runner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
		t.Fatal(err)
	}
	data, err := msg.GetData()
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := msg.GetMetadata()
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "function output" || metadata["handled"] != "yes" || metadata["source.type"] != "nats" || msg.GetResponse() != nil {
		t.Fatalf("generic event result = data %q metadata %v HTTP %v", data, metadata, msg.GetResponse())
	}
}

func TestFunctionRunnerPinsOneReleaseWhileGitRefreshPromotesAnother(t *testing.T) {
	root := filepath.Join(t.TempDir(), "functions")
	store, err := release.OpenStore(root)
	if err != nil {
		t.Fatal(err)
	}
	allowReleaseCleanup(t, root)
	marker := filepath.Join(t.TempDir(), "invocation-started")
	tools := filepath.Join(t.TempDir(), "tools")
	if err := os.Mkdir(tools, 0o700); err != nil {
		t.Fatal(err)
	}
	oldPath := os.Getenv("PATH")
	t.Setenv("PATH", tools+string(os.PathListSeparator)+oldPath)
	t.Setenv("FUNCTION_STARTED_MARKER", marker)
	nodePath := filepath.Join(tools, "node")
	if err := os.WriteFile(nodePath, []byte("#!/bin/sh\nprintf started > \"$FUNCTION_STARTED_MARKER\"\nsleep 0.2\ncat \"$1\" >&3\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(nodePath, 0o700); err != nil { // #nosec G302 -- fake Node runtime must be executable in the isolated test directory.
		t.Fatal(err)
	}
	first := publishFrameRelease(t, store, "release-1", "first")
	second := publishFrameRelease(t, store, "release-2", "second")
	if err := store.Activate(first.ID); err != nil {
		t.Fatal(err)
	}
	cfg := &RunnerConfig{
		Source: connectors.BuildSourceConfig{Type: "filesystem"}, Runtime: "typescript", ReleasePath: root,
		TypeScriptEntryPoint: "index.js", InvokeTimeout: time.Second, Environment: map[string]string{"FUNCTION_STARTED_MARKER": marker},
	}
	if err := validateRunnerConfig(cfg); err != nil {
		t.Fatal(err)
	}
	runner := &FunctionRunner{cfg: cfg, store: store, logger: slog.Default()}
	firstResult := make(chan *message.Response, 1)
	firstError := make(chan error, 1)
	go func() {
		input := message.NewRunnerInput(message.NewRunnerMessage(&httpFunctionMessage{request: &message.HTTPRequest{Method: "GET", Path: "/function"}}))
		if err := runner.Process(context.Background(), input); err != nil {
			firstError <- err
			return
		}
		firstResult <- input.GetResponse()
	}()
	deadline := time.Now().Add(time.Second)
	for {
		select {
		case err := <-firstError:
			t.Fatalf("first invocation failed before starting: %v", err)
		default:
		}
		if _, err := os.Stat(marker); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("first invocation did not start")
		}
		time.Sleep(time.Millisecond)
	}
	if err := store.Activate(second.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-firstError:
		t.Fatal(err)
	case response := <-firstResult:
		if response == nil || string(response.Body) != "first" {
			t.Fatalf("in-flight response = %+v, want pinned first release", response)
		}
	case <-time.After(time.Second):
		t.Fatal("first invocation did not finish")
	}
	input := message.NewRunnerInput(message.NewRunnerMessage(&httpFunctionMessage{request: &message.HTTPRequest{Method: "GET", Path: "/function"}}))
	if err := runner.Process(context.Background(), input); err != nil {
		t.Fatal(err)
	}
	if response := input.GetResponse(); response == nil || string(response.Body) != "second" {
		t.Fatalf("new invocation response = %+v, want second release", response)
	}
}

func publishFrameRelease(t *testing.T, store *release.Store, id, body string) release.Release {
	t.Helper()
	stage, err := store.Stage()
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := evbf.WriteFrame(&buf, evbf.Frame{
		Envelope: evbf.Envelope{Type: "response", Status: 200}, Body: []byte(body),
	}, evbf.Limits{}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stage, "index.js"), buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	release, err := store.Publish(stage, id, "typescript", "node", "index.js", id, "fingerprint")
	if err != nil {
		t.Fatal(err)
	}
	return release
}

func TestFunctionRunnerPollsGitBuildSourceUpdates(t *testing.T) {
	root := filepath.Join(t.TempDir(), "functions")
	store, err := release.OpenStore(root)
	if err != nil {
		t.Fatal(err)
	}
	allowReleaseCleanup(t, root)
	provider := &pollingBuildSource{revision: "rev-1", body: "first response"}
	cfg := &RunnerConfig{
		Source: connectors.BuildSourceConfig{Type: "git"}, Runtime: "go", ReleasePath: root,
		BuildTimeout: time.Minute, InvokeTimeout: time.Second, PollInterval: 10 * time.Millisecond,
	}
	if err := validateRunnerConfig(cfg); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	runner := &FunctionRunner{cfg: cfg, provider: provider, store: store, logger: slog.Default(), ctx: ctx, cancel: cancel, pollDone: make(chan struct{})}
	if err := runner.refresh(ctx); err != nil {
		t.Fatal(err)
	}
	go runner.pollGitBranch()
	provider.update("rev-2", "second response")
	deadline := time.Now().Add(5 * time.Second)
	for {
		current, err := store.Current()
		if err != nil {
			t.Fatal(err)
		}
		if current.SourceRevision == "rev-2" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Git polling did not activate revision rev-2; current=%q", current.SourceRevision)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := runner.Close(); err != nil {
		t.Fatal(err)
	}
}

type pollingBuildSource struct {
	mu       sync.Mutex
	revision string
	body     string
}

func (s *pollingBuildSource) Snapshot(_ context.Context, destination string) (connectors.BuildSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.WriteFile(filepath.Join(destination, "go.mod"), []byte("module example/function\n\ngo 1.24\n"), 0o600); err != nil {
		return connectors.BuildSnapshot{}, err
	}
	if err := os.WriteFile(filepath.Join(destination, "main.go"), []byte(functionMainSource(s.body)), 0o600); err != nil {
		return connectors.BuildSnapshot{}, err
	}
	return connectors.BuildSnapshot{Directory: destination, Revision: s.revision}, nil
}

func (s *pollingBuildSource) update(revision, body string) {
	s.mu.Lock()
	s.revision, s.body = revision, body
	s.mu.Unlock()
}

func (*pollingBuildSource) Close() error { return nil }

type mutableBuildSource struct {
	revision    string
	body        string
	failCompile bool
}

func (s *mutableBuildSource) Snapshot(_ context.Context, destination string) (connectors.BuildSnapshot, error) {
	module := "module example/function\n\ngo 1.24\n"
	if err := os.WriteFile(filepath.Join(destination, "go.mod"), []byte(module), 0o600); err != nil {
		return connectors.BuildSnapshot{}, err
	}
	source := functionMainSource(s.body)
	if s.failCompile {
		source = "package main\nfunc main() { invalid code }\n"
	}
	if err := os.WriteFile(filepath.Join(destination, "main.go"), []byte(source), 0o600); err != nil {
		return connectors.BuildSnapshot{}, err
	}
	return connectors.BuildSnapshot{Directory: destination, Revision: s.revision}, nil
}

func (*mutableBuildSource) Close() error { return nil }

func functionMainSource(body string) string {
	normal := encodeTestResponseFrame(evbf.Frame{
		Envelope: evbf.Envelope{
			Version: evbf.Version,
			Type:    "response",
			Status:  422,
			Headers: map[string][]string{"Set-Cookie": {"a=1", "b=2"}},
		},
		Body: []byte(body),
	})
	smoke := encodeTestResponseFrame(evbf.Frame{
		Envelope: evbf.Envelope{Version: evbf.Version, Type: "response", Status: 200},
	})
	const source = `package main

import (
	"bytes"
	"io"
	"os"
)

var normalResponse = []byte(%s)
var smokeResponse = []byte(%s)

func main() {
	request, err := io.ReadAll(os.Stdin)
	if err != nil {
		panic(err)
	}
	response := normalResponse
	if bytes.Contains(request, []byte("/.events-bridge-smoke")) {
		response = smokeResponse
	}
	if _, err := os.NewFile(3, "events-bridge-response").Write(response); err != nil {
		panic(err)
	}
}
`
	return fmt.Sprintf(source, fmt.Sprintf("%#v", normal), fmt.Sprintf("%#v", smoke))
}

func encodeTestResponseFrame(frame evbf.Frame) []byte {
	var buf bytes.Buffer
	if err := evbf.WriteFrame(&buf, frame, evbf.Limits{}); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

type httpFunctionMessage struct {
	request *message.HTTPRequest
}

func (m *httpFunctionMessage) GetID() []byte                         { return m.request.ID }
func (*httpFunctionMessage) GetMetadata() (map[string]string, error) { return nil, nil }
func (*httpFunctionMessage) GetData() ([]byte, error)                { return nil, nil }
func (*httpFunctionMessage) Ack(*message.Reply) error                { return nil }
func (*httpFunctionMessage) Nak() error                              { return nil }
func (m *httpFunctionMessage) GetHTTPRequest() *message.HTTPRequest  { return m.request }

func allowReleaseCleanup(t *testing.T, root string) {
	t.Helper()
	t.Cleanup(func() {
		_ = filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil || entry.Type()&os.ModeSymlink != 0 {
				return walkErr
			}
			mode := os.FileMode(0o600)
			if entry.IsDir() {
				mode = 0o700
			}
			_ = os.Chmod(path, mode) // #nosec G122 -- cleanup root is an isolated t.TempDir tree.
			return nil
		})
	})
}

type revisionSource struct {
	revision  string
	snapshots int
}

func (s *revisionSource) Snapshot(context.Context, string) (connectors.BuildSnapshot, error) {
	s.snapshots++
	return connectors.BuildSnapshot{}, errors.New("snapshot requested")
}

func (s *revisionSource) Revision(context.Context) (string, error) { return s.revision, nil }

func (s *revisionSource) Close() error { return nil }

type retryingRevisionSource struct {
	revisionSource
	cancel context.CancelFunc
}

func (s *retryingRevisionSource) WatchRevisions(ctx context.Context, interval time.Duration, onChange func(string) error, onError func(error)) error {
	return connectors.PollRevisions(ctx, s, interval, onChange, onError)
}

func (s *retryingRevisionSource) Snapshot(ctx context.Context, destination string) (connectors.BuildSnapshot, error) {
	snapshot, err := s.revisionSource.Snapshot(ctx, destination)
	if s.snapshots == 3 {
		s.cancel()
	}
	return snapshot, err
}

func TestFunctionRunnerRetriesFailedWatchedRevision(t *testing.T) {
	root := t.TempDir()
	store, err := release.OpenStore(root)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	provider := &retryingRevisionSource{revisionSource: revisionSource{revision: "rev-1"}, cancel: cancel}
	var logs bytes.Buffer
	runner := &FunctionRunner{
		cfg:      &RunnerConfig{Source: connectors.BuildSourceConfig{Type: "git"}, Runtime: "go", ReleasePath: root, BuildTimeout: time.Second, PollInterval: time.Millisecond},
		provider: provider, store: store, logger: slog.New(slog.NewTextHandler(&logs, nil)), ctx: ctx, pollDone: make(chan struct{}),
	}
	runner.pollGitBranch()
	if provider.snapshots != 3 {
		t.Fatalf("snapshot attempts = %d, want 3", provider.snapshots)
	}
	if count := bytes.Count(logs.Bytes(), []byte("Git function refresh failed; retaining active release")); count != 2 {
		t.Fatalf("refresh failure logs = %d, want 2; logs: %s", count, &logs)
	}
	if bytes.Contains(logs.Bytes(), []byte("Git revision check failed")) {
		t.Fatalf("refresh error logged as a revision check error: %s", &logs)
	}
}

func TestRefreshSkipsSnapshotWhenRevisionIsAlreadyActive(t *testing.T) {
	root := t.TempDir()
	allowReleaseCleanup(t, root)
	store, err := release.OpenStore(root)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &RunnerConfig{Source: connectors.BuildSourceConfig{Type: "git"}, Runtime: "typescript", ReleasePath: root, TypeScriptEntryPoint: "index.js", BuildTimeout: time.Minute, InvokeTimeout: time.Second, PollInterval: time.Minute}
	runner := &FunctionRunner{cfg: cfg, store: store, logger: slog.Default()}
	fingerprint, err := runner.buildFingerprint()
	if err != nil {
		t.Fatal(err)
	}
	stage, err := store.Stage()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stage, "index.js"), []byte("// entry"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Publish(stage, "active-release", "typescript", "node", "index.js", "rev-1", fingerprint); err != nil {
		t.Fatal(err)
	}
	source := &revisionSource{revision: "rev-1"}
	runner.provider = source
	if err := runner.refresh(context.Background()); err != nil {
		t.Fatalf("refresh() with the active revision error = %v", err)
	}
	if source.snapshots != 0 {
		t.Fatalf("snapshots = %d for an unchanged revision, want 0", source.snapshots)
	}
	source.revision = "rev-2"
	if err := runner.refresh(context.Background()); err == nil || source.snapshots != 1 {
		t.Fatalf("refresh() for a new revision = %v, snapshots = %d; want a snapshot request", err, source.snapshots)
	}
	current, err := store.Current()
	if err != nil || current.ID != "active-release" {
		t.Fatalf("active release = %+v, err=%v; want the previous release kept", current, err)
	}
}

func TestRunnerConfigDefaultsPassValidation(t *testing.T) {
	cfg, ok := NewRunnerConfig().(*RunnerConfig)
	if !ok {
		t.Fatal("unexpected runner config type")
	}
	options := map[string]any{
		"source":      map[string]any{"type": "git", "options": map[string]any{}},
		"runtime":     "go",
		"releasePath": t.TempDir(),
	}
	if err := utils.ParseConfig(options, cfg); err != nil {
		t.Fatal(err)
	}
	if err := validateRunnerConfig(cfg); err != nil {
		t.Fatalf("default configuration rejected: %v", err)
	}
	if cfg.MaxFrameBytes != defaultFrameTotalBytes {
		t.Fatalf("maxFrameBytes = %d, want %d", cfg.MaxFrameBytes, defaultFrameTotalBytes)
	}
}
