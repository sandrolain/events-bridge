package bridge

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/sandrolain/events-bridge/src/common/expreval"
	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/dashboard"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/telemetry"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/workspace"
)

// Test helpers

func newTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(bytes.NewBuffer(nil), &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))
}

func newCapturingTestLogger() (*slog.Logger, *bytes.Buffer) {
	output := bytes.NewBuffer(nil)
	return slog.New(slog.NewTextHandler(output, &slog.HandlerOptions{Level: slog.LevelDebug})), output
}

func newTestConfig() *config.Config {
	return &config.Config{
		Source: connectors.SourceConfig{
			Type:   "cli",
			Buffer: 10,
			Options: map[string]any{
				"command": "echo",
				"args":    []string{"test"},
			},
		},
		Runners: []connectors.RunnerConfig{
			{
				Type:     "pass",
				Routines: 1,
			},
		},
	}
}

type startupCleanupService struct{ closed bool }

func (s *startupCleanupService) Close() error { s.closed = true; return nil }

func TestNewEventsBridgeClosesServicesAfterExpressionInitializationFailure(t *testing.T) {
	service := &startupCleanupService{}
	previousLoader := loadServicePlugin
	loadServicePlugin = func(string, string, string, string, map[string]any) (connectors.Service, error) { return service, nil }
	t.Cleanup(func() { loadServicePlugin = previousLoader })

	cfg := &config.Config{
		Services: []connectors.ServiceConfig{{Name: "store", Type: "fake"}},
		Runners:  []connectors.RunnerConfig{{Type: "pass", IfExpr: "("}},
	}
	_, err := NewEventsBridge(cfg, newTestLogger())
	if err == nil || !strings.Contains(err.Error(), "runner expressions init") {
		t.Fatalf("NewEventsBridge error = %v", err)
	}
	if !service.closed {
		t.Fatal("service was not closed after startup failure")
	}
}

// Test connector plugin paths are absolute and lower-case the type.

func TestConnectorPath(t *testing.T) {
	for _, connType := range []string{"http", "HTTP", "MqTt"} {
		got, err := connectorPath(connType)
		if err != nil {
			t.Fatalf("connectorPath(%q) error: %v", connType, err)
		}
		if !filepath.IsAbs(got) {
			t.Fatalf("connectorPath(%q) = %q, want an absolute path", connType, got)
		}
		if filepath.Base(got) != strings.ToLower(connType)+".so" {
			t.Fatalf("connectorPath(%q) = %q, want the lower-case plugin file", connType, got)
		}
	}
}

func TestProcessRunnerMessageMaterializesAndPropagatesSnapshot(t *testing.T) {
	repositoryPath := t.TempDir()
	repo, err := git.PlainInit(repositoryPath, false)
	if err != nil {
		t.Fatal(err)
	}
	worktree, err := repo.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(repositoryPath, "context"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repositoryPath, "context", "brief.md"), []byte("approved context"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := worktree.Add("context/brief.md"); err != nil {
		t.Fatal(err)
	}
	commit, err := worktree.Commit("snapshot", &git.CommitOptions{Author: &object.Signature{
		Name: "test", Email: "test@example.com", When: time.Now(),
	}})
	if err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{Workspace: &config.WorkspaceConfig{Repositories: map[string]string{"repo-a": repositoryPath}}}
	bridge := &EventsBridge{cfg: cfg, logger: newTestLogger()}
	adapter := testutil.NewAdapter([]byte("event"), map[string]string{
		"git.repository": "repo-a",
		"git.commit":     commit.String(),
	})
	msg := message.NewRunnerMessage(adapter)
	runner := &snapshotReaderRunner{}
	got, keep, err := bridge.processRunnerMessage(context.Background(), msg, 0, runner, connectors.RunnerConfig{}, nil, nil)
	if err != nil || !keep || got != msg {
		t.Fatalf("processRunnerMessage() = %v, %v, %v", got, keep, err)
	}
	if runner.data != "approved context" {
		t.Fatalf("runner read %q; want snapshot contents", runner.data)
	}
	if runner.eventData != "event" {
		t.Fatalf("runner read event data %q; want original source payload", runner.eventData)
	}
	if ref := msg.GetWorkspace().Ref(); ref.RepositoryID != "repo-a" || ref.Commit != commit.String() {
		t.Fatalf("workspace ref = %+v", ref)
	}
	if err := msg.CloseWorkspace(); err != nil {
		t.Fatal(err)
	}
}

func TestEnsureWorkspaceSupportsAnySourceWithoutGitContext(t *testing.T) {
	bridge := &EventsBridge{cfg: &config.Config{}, logger: newTestLogger()}
	sourceData := []byte{0x00, 0xff, 0x80}
	adapter := testutil.NewAdapter(sourceData, map[string]string{"source": "nats"})
	msg := message.NewRunnerMessage(adapter)
	currentPayload := []byte{0x01, 0x02, 0xfe}
	msg.SetData(currentPayload)

	if err := bridge.ensureWorkspace(context.Background(), msg); err != nil {
		t.Fatalf("ensureWorkspace() without Git metadata: %v", err)
	}
	w := msg.GetWorkspace()
	if w == nil || w.HasSnapshot() {
		t.Fatalf("workspace = %+v; want temporary workspace without Git snapshot", w)
	}
	gotSource, err := w.ReadEventData(w.EventDataURI())
	if err != nil || !bytes.Equal(gotSource, sourceData) {
		t.Fatalf("source data = %v, %v; want %v", gotSource, err, sourceData)
	}
	gotPayload, err := w.ReadPayload(w.EventPayloadURI())
	if err != nil || !bytes.Equal(gotPayload, currentPayload) {
		t.Fatalf("pipeline payload = %v, %v; want %v", gotPayload, err, currentPayload)
	}
	if err := msg.CloseWorkspace(); err != nil {
		t.Fatal(err)
	}
}

func TestEnsureWorkspaceSupportsEventWithoutPayloadAndRejectsPartialGitContext(t *testing.T) {
	bridge := &EventsBridge{cfg: &config.Config{}, logger: newTestLogger()}
	msg := message.NewRunnerMessage(testutil.NewAdapter(nil, map[string]string{"source": "http"}))
	if err := bridge.ensureWorkspace(context.Background(), msg); err != nil {
		t.Fatalf("ensureWorkspace() without payload: %v", err)
	}
	w := msg.GetWorkspace()
	if w.HasEventData() || w.HasPayload() {
		t.Fatal("workspace exposed absent payload bytes as present artifacts")
	}
	if err := w.WritePayload(w.EventPayloadURI(), []byte("generated")); err != nil {
		t.Fatalf("WritePayload() on absent payload: %v", err)
	}
	got, err := w.ReadPayload(w.EventPayloadURI())
	if err != nil || string(got) != "generated" {
		t.Fatalf("created payload = %q, %v; want generated", got, err)
	}
	if err := msg.CloseWorkspace(); err != nil {
		t.Fatal(err)
	}

	empty := message.NewRunnerMessage(testutil.NewAdapter([]byte{}, map[string]string{"source": "grpc"}))
	if err := bridge.ensureWorkspace(context.Background(), empty); err != nil {
		t.Fatalf("ensureWorkspace() with empty payload: %v", err)
	}
	emptyWorkspace := empty.GetWorkspace()
	for name, read := range map[string]func() ([]byte, error){
		"source":  func() ([]byte, error) { return emptyWorkspace.ReadEventData(emptyWorkspace.EventDataURI()) },
		"current": func() ([]byte, error) { return emptyWorkspace.ReadPayload(emptyWorkspace.EventPayloadURI()) },
	} {
		data, err := read()
		if err != nil || data == nil || len(data) != 0 {
			t.Errorf("empty %s payload = %#v, %v; want present empty bytes", name, data, err)
		}
	}
	if err := empty.CloseWorkspace(); err != nil {
		t.Fatal(err)
	}

	partial := message.NewRunnerMessage(testutil.NewAdapter(nil, map[string]string{"git.repository": "repo-a"}))
	if err := bridge.ensureWorkspace(context.Background(), partial); err == nil || !strings.Contains(err.Error(), "both metadata keys") {
		t.Fatalf("ensureWorkspace() with partial Git metadata = %v; want explicit incomplete-context error", err)
	}
	unknown := message.NewRunnerMessage(testutil.NewAdapter(nil, map[string]string{
		"git.repository": "unknown", "git.commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	}))
	configuredBridge := &EventsBridge{cfg: &config.Config{Workspace: &config.WorkspaceConfig{Repositories: map[string]string{"repo-a": t.TempDir()}}}, logger: newTestLogger()}
	if err := configuredBridge.ensureWorkspace(context.Background(), unknown); err == nil || !strings.Contains(err.Error(), "unconfigured repository") {
		t.Fatalf("ensureWorkspace() with unconfigured repository = %v; want explicit configuration error", err)
	}
}

type fileSourceMessage struct {
	*testutil.Adapter
	files []message.SourceFile
}

func (m *fileSourceMessage) GetSourceFiles() []message.SourceFile { return m.files }

func TestWorkspaceFilesPersistAcrossRunnerPasses(t *testing.T) {
	bridge := &EventsBridge{cfg: &config.Config{}, logger: newTestLogger()}
	source := &fileSourceMessage{Adapter: testutil.NewAdapter([]byte("payload"), nil), files: []message.SourceFile{{Path: "input/data.txt", Data: []byte("source file")}}}
	msg := message.NewRunnerMessage(source)
	writer := &workspaceMutationRunner{path: "output/result.txt", data: "runner one"}
	reader := &workspaceMutationRunner{path: "input/data.txt", verify: "source file"}
	for _, runner := range []connectors.Runner{writer, reader} {
		if _, ok, err := bridge.processRunnerMessage(context.Background(), msg, 0, runner, connectors.RunnerConfig{}, nil, nil); err != nil || !ok {
			t.Fatalf("runner pass = ok %v, err %v", ok, err)
		}
	}
	if !reader.readOK {
		t.Fatal("second runner did not receive the source file from the shared workspace")
	}
	if err := msg.CloseWorkspace(); err != nil {
		t.Fatal(err)
	}
}

type retrySlogRunner struct {
	calls int
}

func (r *retrySlogRunner) Process(ctx context.Context, _ *message.RunnerInput) error {
	r.calls++
	connectors.LoggerFromContext(ctx).Info("probe deploy log", "call", r.calls)
	if r.calls == 1 {
		return errors.New("temporary deploy failure")
	}
	return nil
}

func (*retrySlogRunner) Close() error { return nil }

type loggingSuccessRunner struct{}

func (loggingSuccessRunner) Process(ctx context.Context, _ *message.RunnerInput) error {
	connectors.LoggerFromContext(ctx).Info("runner completed despite dashboard storage failure")
	return nil
}

func (loggingSuccessRunner) Close() error { return nil }

func TestRunnerSlogPersistenceFailureDoesNotChangeSuccessfulOutcome(t *testing.T) {
	databasePath := filepath.Join(t.TempDir(), "dashboard.sqlite")
	store, err := dashboard.OpenStore(config.DashboardConfig{
		DatabasePath: databasePath,
		Retention:    "24h", MaxStorageBytes: 1 << 20, MaxOutputBytes: 1 << 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	rawDB, err := sql.Open("sqlite", databasePath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()
	if _, err := rawDB.Exec(`CREATE TRIGGER reject_log BEFORE INSERT ON log_events BEGIN SELECT RAISE(FAIL, 'test rejection'); END`); err != nil {
		t.Fatal(err)
	}
	bridge := &EventsBridge{
		cfg: &config.Config{
			Source:  connectors.SourceConfig{Type: "git"},
			Runners: []connectors.RunnerConfig{{Type: "http", CaptureLogs: true}},
		},
		logger: newTestLogger(), dashboardStore: store,
	}
	msg := message.NewRunnerMessage(testutil.NewAdapter(nil, map[string]string{"git.url": "https://gitea.test/site.git"}))
	if err := bridge.callRunner(context.Background(), msg, 0, "http", loggingSuccessRunner{}); err != nil {
		t.Fatalf("callRunner() returned dashboard storage error: %v", err)
	}
	bridge.finishDashboardExecution(msg, string(pipelineCompleted))
	runs, err := store.ListRuns(context.Background(), 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs.Runs) != 1 {
		t.Fatalf("run count = %d, want 1", len(runs.Runs))
	}
	run, err := store.GetRun(context.Background(), runs.Runs[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Outcome != string(pipelineCompleted) || len(run.Attempts) != 1 || run.Attempts[0].Outcome != "succeeded" {
		t.Fatalf("run outcome/attempts = %q / %+v; dashboard logging failure changed the runner result", run.Outcome, run.Attempts)
	}
}

func TestDashboardIncludesAfterReplyRunnerStageAndAttempt(t *testing.T) {
	store, err := dashboard.OpenStore(config.DashboardConfig{DatabasePath: filepath.Join(t.TempDir(), "dashboard.sqlite"), Retention: "24h", MaxStorageBytes: 1 << 20, MaxOutputBytes: 1 << 16})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	bridge := &EventsBridge{
		cfg:    &config.Config{Source: connectors.SourceConfig{Type: "git"}, Runners: []connectors.RunnerConfig{{Type: "main"}}},
		logger: newTestLogger(), dashboardStore: store,
		runners:           []RunnerItem{{Config: connectors.RunnerConfig{Type: "main"}}},
		afterReplyRunners: []RunnerItem{{Runner: loggingSuccessRunner{}, Config: connectors.RunnerConfig{Type: "http", CaptureLogs: true}}},
	}
	msg := message.NewRunnerMessage(testutil.NewAdapter(nil, map[string]string{"git.url": "https://example.test/repo"}))
	if err := bridge.callRunner(context.Background(), msg, 1, "http", loggingSuccessRunner{}); err != nil {
		t.Fatal(err)
	}
	bridge.finishDashboardExecution(msg, string(pipelineCompleted))
	runs, err := store.ListRuns(context.Background(), 10, 0)
	if err != nil || len(runs.Runs) != 1 {
		t.Fatalf("runs = %+v, error = %v", runs, err)
	}
	run, err := store.GetRun(context.Background(), runs.Runs[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	wantStages := []dashboard.Stage{{Kind: "source", Type: "git"}, {Kind: "runner", Index: 0, Type: "main"}, {Kind: "runner", Index: 1, Type: "http"}}
	if !reflect.DeepEqual(run.Stages, wantStages) || len(run.Attempts) != 1 || run.Attempts[0].RunnerIndex != 1 || run.Attempts[0].Outcome != "succeeded" {
		t.Fatalf("stages/attempts = %+v / %+v", run.Stages, run.Attempts)
	}
}

func TestRunnerSlogCapturePreservesRetryAttemptsAndOutcome(t *testing.T) {
	store, err := dashboard.OpenStore(config.DashboardConfig{
		DatabasePath:    filepath.Join(t.TempDir(), "dashboard.sqlite"),
		Retention:       "24h",
		MaxStorageBytes: 1 << 20,
		MaxOutputBytes:  1 << 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	bridge := &EventsBridge{
		cfg: &config.Config{
			Source: connectors.SourceConfig{Type: "git"},
			Runners: []connectors.RunnerConfig{
				{Type: "docker", CaptureLogs: true},
				{Type: "http"},
			},
		},
		logger: newTestLogger(), dashboardStore: store,
	}
	msg := message.NewRunnerMessage(testutil.NewAdapter(nil, map[string]string{
		"git.url": "https://gitea.test/site.git", "git.commit": strings.Repeat("a", 40),
	}))
	runner := &retrySlogRunner{}
	retry := connectors.RunnerRetryConfig{MaxAttempts: 2, InitialDelay: time.Nanosecond, MaxDelay: time.Nanosecond}
	if err := bridge.callRunnerWithRetry(context.Background(), msg, 0, "docker", runner, retry); err != nil {
		t.Fatalf("callRunnerWithRetry() error = %v", err)
	}
	bridge.finishDashboardExecution(msg, string(pipelineCompleted))

	runs, err := store.ListRuns(context.Background(), 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs.Runs) != 1 {
		t.Fatalf("run count = %d, want 1", len(runs.Runs))
	}
	run, err := store.GetRun(context.Background(), runs.Runs[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	wantStages := []dashboard.Stage{{Kind: "source", Type: "git"}, {Kind: "runner", Index: 0, Type: "docker"}, {Kind: "runner", Index: 1, Type: "http"}}
	if run.Outcome != string(pipelineCompleted) || len(run.Attempts) != 2 || run.Attempts[0].Number != 1 || run.Attempts[0].Outcome != "failed" || run.Attempts[1].Number != 2 || run.Attempts[1].Outcome != "succeeded" || !reflect.DeepEqual(run.Stages, wantStages) {
		t.Fatalf("run outcome/attempts = %q / %+v", run.Outcome, run.Attempts)
	}
	subscription, err := store.Subscribe(context.Background(), run.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer subscription.Cancel()
	seen := map[int]bool{}
	for _, event := range subscription.Replay {
		var record dashboard.SlogRecord
		if err := json.Unmarshal([]byte(event.Data), &record); err != nil {
			t.Fatalf("decode runner slog: %v", err)
		}
		if record.Message != "probe deploy log" {
			continue
		}
		if record.RunID != run.ID || record.JobID != "runner-0-docker" || record.ComponentID != "runner-0-docker" || record.Attempt < 1 || record.Attempt > 2 {
			t.Fatalf("runner log context = %+v", record)
		}
		seen[record.Attempt] = true
	}
	if !seen[1] || !seen[2] {
		t.Fatalf("captured runner attempts = %#v, want attempts 1 and 2", seen)
	}
}

func TestExplicitGitRunnerGetsNeutralWorkspaceForRepositoryURI(t *testing.T) {
	bridge := &EventsBridge{cfg: &config.Config{}, logger: newTestLogger()}
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte(`{"repository":"https://example.invalid/team/repo.git"}`), map[string]string{
		"git.repository": "https://example.invalid/team/repo.git",
		"git.commit":     strings.Repeat("a", 40),
	}))
	runner := &neutralWorkspaceProbeRunner{}
	processed, ok, err := bridge.processRunnerMessage(context.Background(), msg, 0, runner, connectors.RunnerConfig{}, nil, nil)
	if err != nil || !ok || processed != msg {
		t.Fatalf("processRunnerMessage() = %v, %v, %v", processed, ok, err)
	}
	if !runner.sawWorkspace || runner.sawSnapshot {
		t.Fatalf("workspace seen=%v snapshot=%v; want neutral workspace", runner.sawWorkspace, runner.sawSnapshot)
	}
	if got, err := msg.GetData(); err != nil || !bytes.Equal(got, []byte(`{"repository":"https://example.invalid/team/repo.git"}`)) {
		t.Fatalf("pipeline payload = %q, err=%v", got, err)
	}
	if err := msg.CloseWorkspace(); err != nil {
		t.Fatal(err)
	}
}

func TestNeutralRunnerReusesExistingGitSnapshotWorkspace(t *testing.T) {
	repositoryPath := t.TempDir()
	repo, err := git.PlainInit(repositoryPath, false)
	if err != nil {
		t.Fatal(err)
	}
	worktree, err := repo.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repositoryPath, "base.txt"), []byte("base"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := worktree.Add("base.txt"); err != nil {
		t.Fatal(err)
	}
	commit, err := worktree.Commit("snapshot", &git.CommitOptions{Author: &object.Signature{
		Name: "test", Email: "test@example.com", When: time.Now(),
	}})
	if err != nil {
		t.Fatal(err)
	}
	w, err := workspace.NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, commit.String(), workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}}, 4096, nil)
	if err != nil {
		t.Fatal(err)
	}
	msg := message.NewRunnerMessage(testutil.NewAdapter(nil, nil))
	msg.SetWorkspace(w)
	if err := w.WriteFile("base.txt", []byte("previous runner")); err != nil {
		t.Fatal(err)
	}
	bridge := &EventsBridge{cfg: &config.Config{}, logger: newTestLogger()}
	if err := bridge.prepareRunnerWorkspace(context.Background(), msg, true); err != nil {
		t.Fatal(err)
	}
	if msg.GetWorkspace() != w || !w.HasSnapshot() {
		t.Fatal("neutral runner replaced the existing snapshot workspace")
	}
	got, err := w.ReadFile("base.txt")
	if err != nil || string(got) != "previous runner" {
		t.Fatalf("workspace file = %q, err=%v; want previous runner mutation", got, err)
	}
	if err := msg.CloseWorkspace(); err != nil {
		t.Fatal(err)
	}
}

type neutralWorkspaceProbeRunner struct {
	sawWorkspace bool
	sawSnapshot  bool
}

func (*neutralWorkspaceProbeRunner) RequiresWorkspace() bool        { return true }
func (*neutralWorkspaceProbeRunner) RequiresNeutralWorkspace() bool { return true }
func (r *neutralWorkspaceProbeRunner) Process(_ context.Context, input *message.RunnerInput) error {
	w := input.GetWorkspace()
	r.sawWorkspace = w != nil
	r.sawSnapshot = w != nil && w.HasSnapshot()
	return nil
}
func (*neutralWorkspaceProbeRunner) Close() error { return nil }

type workspaceMutationRunner struct {
	path   string
	data   string
	verify string
	readOK bool
}

func (r *workspaceMutationRunner) RequiresWorkspace() bool { return true }
func (r *workspaceMutationRunner) Close() error            { return nil }
func (r *workspaceMutationRunner) Process(_ context.Context, input *message.RunnerInput) error {
	if r.verify != "" {
		data, err := input.GetWorkspace().ReadFile(r.path)
		r.readOK = err == nil && string(data) == r.verify
		return err
	}
	return input.GetWorkspace().WriteFile(r.path, []byte(r.data))
}

func TestAgentTransformAgentReceivesCurrentPayload(t *testing.T) {
	bridge := &EventsBridge{cfg: &config.Config{}, logger: newTestLogger()}
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("source"), nil))
	first := pipelineTestRunner{requiresWorkspace: true, process: func(input *message.RunnerInput) error {
		if err := input.GetWorkspace().WritePayload(input.GetWorkspace().EventPayloadURI(), []byte("agent update")); err != nil {
			return err
		}
		input.SetData([]byte("agent update"))
		return nil
	}}
	transform := pipelineTestRunner{process: func(input *message.RunnerInput) error {
		input.SetData([]byte(`{"transformed":true}`))
		return nil
	}}
	var secondSawCurrent bool
	second := pipelineTestRunner{requiresWorkspace: true, process: func(input *message.RunnerInput) error {
		w := input.GetWorkspace()
		got, err := w.ReadPayload(w.EventPayloadURI())
		secondSawCurrent = err == nil && bytes.Equal(got, []byte(`{"transformed":true}`)) && !w.PayloadModified()
		return err
	}}
	for _, runner := range []connectors.Runner{first, transform, second} {
		if _, ok, err := bridge.processRunnerMessage(context.Background(), msg, 0, runner, connectors.RunnerConfig{}, nil, nil); err != nil || !ok {
			t.Fatalf("pipeline pass = ok %v, err %v", ok, err)
		}
	}
	if !secondSawCurrent {
		t.Fatal("second workspace runner observed a stale payload or write marker")
	}
	if got, err := msg.GetSourceData(); err != nil || !bytes.Equal(got, []byte("source")) {
		t.Fatalf("source data = %q, err=%v", got, err)
	}
	if err := msg.CloseWorkspace(); err != nil {
		t.Fatal(err)
	}
}

type pipelineTestRunner struct {
	requiresWorkspace bool
	process           func(*message.RunnerInput) error
}

type retryTestRunner struct {
	calls  int
	fail   int
	cancel context.CancelFunc
}

func (r *retryTestRunner) Process(context.Context, *message.RunnerInput) error {
	r.calls++
	if r.cancel != nil {
		r.cancel()
	}
	if r.calls <= r.fail {
		return errors.New("temporary failure")
	}
	return nil
}
func (*retryTestRunner) Close() error { return nil }

func TestProcessRunnerMessageRetriesConfiguredRunner(t *testing.T) {
	bridge := &EventsBridge{cfg: &config.Config{}, logger: newTestLogger()}
	adapter := testutil.NewAdapter([]byte("event"), nil)
	msg := message.NewRunnerMessage(adapter)
	runner := &retryTestRunner{fail: 2}
	cfg := connectors.RunnerConfig{
		Type: "test",
		Retry: connectors.RunnerRetryConfig{
			MaxAttempts:  3,
			InitialDelay: time.Nanosecond,
			MaxDelay:     time.Nanosecond,
		},
	}

	got, keep, err := bridge.processRunnerMessage(context.Background(), msg, 0, runner, cfg, nil, nil)
	if err != nil || !keep || got != msg {
		t.Fatalf("processRunnerMessage() = %v, %v, %v; want original message, true, nil", got, keep, err)
	}
	if runner.calls != 3 {
		t.Fatalf("runner calls = %d; want 3", runner.calls)
	}
	if adapter.NakCalls != 0 {
		t.Fatalf("NAK calls = %d; want 0 after successful retry", adapter.NakCalls)
	}
}

func TestProcessRunnerMessageContinueOnErrorAfterRetryExhaustion(t *testing.T) {
	bridge := &EventsBridge{cfg: &config.Config{}, logger: newTestLogger()}
	adapter := testutil.NewAdapter([]byte("event"), nil)
	msg := message.NewRunnerMessage(adapter)
	runner := &retryTestRunner{fail: 3}
	cfg := connectors.RunnerConfig{
		Type:    "test",
		Retry:   connectors.RunnerRetryConfig{MaxAttempts: 2, InitialDelay: time.Nanosecond},
		OnError: "continue",
	}

	got, keep, err := bridge.processRunnerMessage(context.Background(), msg, 0, runner, cfg, nil, nil)
	if err != nil || !keep || got != msg {
		t.Fatalf("processRunnerMessage() = %v, %v, %v; want original message, true, nil", got, keep, err)
	}
	if runner.calls != 2 {
		t.Fatalf("runner calls = %d; want 2", runner.calls)
	}
	if adapter.NakCalls != 0 {
		t.Fatalf("NAK calls = %d; want 0 for continue policy", adapter.NakCalls)
	}
}

func TestProcessRunnerMessageDefaultFailureRequestsRedelivery(t *testing.T) {
	bridge := &EventsBridge{cfg: &config.Config{}, logger: newTestLogger()}
	adapter := testutil.NewAdapter([]byte("event"), nil)
	msg := message.NewRunnerMessage(adapter)
	runner := &retryTestRunner{fail: 1}

	got, keep, err := bridge.processRunnerMessage(context.Background(), msg, 0, runner, connectors.RunnerConfig{Type: "test"}, nil, nil)
	if err != nil || keep || got != nil {
		t.Fatalf("processRunnerMessage() = %v, %v, %v; want nil, false, nil", got, keep, err)
	}
	if adapter.NakCalls != 1 {
		t.Fatalf("NAK calls = %d; want 1 for default redeliver policy", adapter.NakCalls)
	}
}

func TestProcessRunnerMessageStopsRetryAfterCancellation(t *testing.T) {
	bridge := &EventsBridge{cfg: &config.Config{}, logger: newTestLogger()}
	adapter := testutil.NewAdapter([]byte("event"), nil)
	msg := message.NewRunnerMessage(adapter)
	ctx, cancel := context.WithCancel(context.Background())
	runner := &retryTestRunner{fail: 3, cancel: cancel}
	cfg := connectors.RunnerConfig{
		Type:  "test",
		Retry: connectors.RunnerRetryConfig{MaxAttempts: 3, InitialDelay: time.Second},
	}

	got, keep, err := bridge.processRunnerMessage(ctx, msg, 0, runner, cfg, nil, nil)
	if err != nil || keep || got != nil {
		t.Fatalf("processRunnerMessage() = %v, %v, %v; want nil, false, nil after cancellation", got, keep, err)
	}
	if runner.calls != 1 {
		t.Fatalf("runner calls = %d; want 1 after cancellation", runner.calls)
	}
	if adapter.NakCalls != 1 {
		t.Fatalf("NAK calls = %d; want existing cancellation settlement behavior", adapter.NakCalls)
	}
}

func (r pipelineTestRunner) RequiresWorkspace() bool { return r.requiresWorkspace }
func (r pipelineTestRunner) Process(_ context.Context, input *message.RunnerInput) error {
	return r.process(input)
}
func (pipelineTestRunner) Close() error { return nil }

type snapshotReaderRunner struct {
	data      string
	eventData string
}

func (*snapshotReaderRunner) RequiresWorkspace() bool { return true }
func (r *snapshotReaderRunner) Process(_ context.Context, input *message.RunnerInput) error {
	w := input.GetWorkspace()
	data, err := w.ReadFile("context/brief.md")
	if err != nil {
		return err
	}
	r.data = string(data)
	eventData, err := w.ReadEventData(w.EventDataURI())
	if err != nil {
		return err
	}
	r.eventData = string(eventData)
	return nil
}
func (*snapshotReaderRunner) Close() error { return nil }

func TestContextMessagesClosesBufferedWorkspacesAfterCancellation(t *testing.T) {
	makeMessage := func() (*message.RunnerMessage, *workspace.Workspace) {
		t.Helper()
		w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{ReadPaths: []string{"context"}, WritePaths: []string{"context"}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.WriteFile("context/file.txt", []byte("context")); err != nil {
			t.Fatal(err)
		}
		msg := message.NewRunnerMessage(testutil.NewAdapter(nil, nil))
		msg.SetWorkspace(w)
		return msg, w
	}
	first, firstWorkspace := makeMessage()
	second, secondWorkspace := makeMessage()
	source := make(chan *message.RunnerMessage, 2)
	source <- first
	source <- second
	close(source)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for msg := range contextMessages(ctx, source) {
		// A delivered message has transferred to the downstream consumer, which
		// owns its workspace cleanup. The relay only drains messages still in source.
		_ = msg.CloseWorkspace()
	}

	deadline := time.After(time.Second)
	for {
		_, firstErr := firstWorkspace.ReadFile("context/file.txt")
		_, secondErr := secondWorkspace.ReadFile("context/file.txt")
		if errors.Is(firstErr, workspace.ErrClosed) && errors.Is(secondErr, workspace.ErrClosed) {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("workspaces not closed after cancellation: first=%v second=%v", firstErr, secondErr)
		case <-time.After(time.Millisecond):
		}
	}
}

// Test EventsBridge message handling methods

func TestEventsBridgeHandleSuccess(t *testing.T) {
	cfg := newTestConfig()
	logger := newTestLogger()
	bridge := &EventsBridge{
		cfg:    cfg,
		logger: logger,
	}

	// Create test message
	adapter := testutil.NewAdapter([]byte("test"), nil)
	msg := message.NewRunnerMessage(adapter)

	// Handle success
	bridge.HandleSuccess(msg, "test operation", "key", "value")

	// Verify message was acknowledged
	if adapter.AckCalls != 1 {
		t.Errorf("HandleSuccess() AckCalls = %d, want 1", adapter.AckCalls)
	}
	if adapter.NakCalls != 0 {
		t.Errorf("HandleSuccess() NakCalls = %d, want 0", adapter.NakCalls)
	}
}

func TestEventsBridgeHandleError(t *testing.T) {
	cfg := newTestConfig()
	logger := newTestLogger()
	bridge := &EventsBridge{
		cfg:    cfg,
		logger: logger,
	}

	// Create test message
	adapter := testutil.NewAdapter([]byte("test"), nil)
	msg := message.NewRunnerMessage(adapter)

	// Handle error
	testErr := errors.New("test error")
	bridge.HandleError(msg, testErr, "test operation", "key", "value")

	// Verify message was naked
	if adapter.NakCalls != 1 {
		t.Errorf("HandleError() NakCalls = %d, want 1", adapter.NakCalls)
	}
	if adapter.AckCalls != 0 {
		t.Errorf("HandleError() AckCalls = %d, want 0", adapter.AckCalls)
	}
}

func TestEventsBridgeHandleRunnerError(t *testing.T) {
	cfg := newTestConfig()
	logger := newTestLogger()
	bridge := &EventsBridge{
		cfg:    cfg,
		logger: logger,
	}

	// Create test message
	adapter := testutil.NewAdapter([]byte("test"), nil)
	msg := message.NewRunnerMessage(adapter)

	// Handle runner error
	testErr := errors.New("runner error")
	retMsg, ok, err := bridge.HandleRunnerError(msg, testErr, "runner operation")

	// Verify return values are correct for rill pipeline
	if retMsg != nil {
		t.Error("HandleRunnerError() should return nil message")
	}
	if ok {
		t.Error("HandleRunnerError() should return false for ok")
	}
	if err != nil {
		t.Error("HandleRunnerError() should return nil error")
	}

	// Verify message was naked
	if adapter.NakCalls != 1 {
		t.Errorf("HandleRunnerError() NakCalls = %d, want 1", adapter.NakCalls)
	}
}

func TestEventsBridgeHandleRunnerErrorCancellationErrorsAreFailed(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "deadline exceeded", err: context.DeadlineExceeded},
		{name: "wrapped deadline exceeded", err: fmt.Errorf("runner timeout: %w", context.DeadlineExceeded)},
		{name: "canceled", err: context.Canceled},
		{name: "wrapped canceled", err: fmt.Errorf("runner cancellation: %w", context.Canceled)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, output := newCapturingTestLogger()
			bridge := &EventsBridge{cfg: newTestConfig(), logger: logger}
			adapter := testutil.NewAdapter([]byte("test"), nil)
			msg := message.NewRunnerMessage(adapter)

			retMsg, ok, err := bridge.HandleRunnerError(msg, tt.err, "runner operation")
			if retMsg != nil || ok || err != nil {
				t.Fatalf("HandleRunnerError() = %v, %v, %v; want nil, false, nil", retMsg, ok, err)
			}
			if adapter.NakCalls != 1 || adapter.AckCalls != 0 {
				t.Fatalf("ACK/NAK calls = %d/%d; want 0/1", adapter.AckCalls, adapter.NakCalls)
			}
			logs := output.String()
			if !strings.Contains(logs, "pipeline_outcome=failed") || strings.Contains(logs, "pipeline_outcome=cancelled") {
				t.Fatalf("HandleRunnerError() outcome log = %q; want failed and not cancelled", logs)
			}
		})
	}
}

// Test EventsBridge message handling error paths

func TestEventsBridgeHandleSuccess_AckError(t *testing.T) {
	cfg := newTestConfig()
	logger := newTestLogger()
	bridge := &EventsBridge{
		cfg:    cfg,
		logger: logger,
	}

	// Create adapter that returns error on Ack
	adapter := testutil.NewAdapter([]byte("test"), nil)
	adapter.AckErr = errors.New("ack failed")
	msg := message.NewRunnerMessage(adapter)

	// Should not panic even if Ack fails
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("HandleSuccess() panicked with Ack error: %v", r)
		}
	}()

	bridge.HandleSuccess(msg, "test operation", "key", "value")

	// Should still attempt to Ack
	if adapter.AckCalls != 1 {
		t.Errorf("HandleSuccess() AckCalls = %d, want 1", adapter.AckCalls)
	}
}

func TestEventsBridgeHandleSuccess_NilMessage(t *testing.T) {
	cfg := newTestConfig()
	logger := newTestLogger()
	bridge := &EventsBridge{
		cfg:    cfg,
		logger: logger,
	}

	// Should not panic with nil message
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("HandleSuccess() panicked with nil message: %v", r)
		}
	}()

	bridge.HandleSuccess(nil, "test operation", "key", "value")
}

func TestEventsBridgeHandleError_NakError(t *testing.T) {
	cfg := newTestConfig()
	logger := newTestLogger()
	bridge := &EventsBridge{
		cfg:    cfg,
		logger: logger,
	}

	// Create adapter that returns error on Nak
	adapter := testutil.NewAdapter([]byte("test"), nil)
	adapter.NakErr = errors.New("nak failed")
	msg := message.NewRunnerMessage(adapter)

	// Should not panic even if Nak fails
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("HandleError() panicked with Nak error: %v", r)
		}
	}()

	testErr := errors.New("test error")
	bridge.HandleError(msg, testErr, "test operation", "key", "value")

	// Should still attempt to Nak
	if adapter.NakCalls != 1 {
		t.Errorf("HandleError() NakCalls = %d, want 1", adapter.NakCalls)
	}
}

func TestEventsBridgeHandleError_NilMessage(t *testing.T) {
	cfg := newTestConfig()
	logger := newTestLogger()
	bridge := &EventsBridge{
		cfg:    cfg,
		logger: logger,
	}

	// Should not panic with nil message
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("HandleError() panicked with nil message: %v", r)
		}
	}()

	testErr := errors.New("test error")
	bridge.HandleError(nil, testErr, "test operation", "key", "value")
}

func TestEventsBridgeHandleError_NilError(t *testing.T) {
	cfg := newTestConfig()
	logger := newTestLogger()
	bridge := &EventsBridge{
		cfg:    cfg,
		logger: logger,
	}

	adapter := testutil.NewAdapter([]byte("test"), nil)
	msg := message.NewRunnerMessage(adapter)

	// Should handle nil error gracefully
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("HandleError() panicked with nil error: %v", r)
		}
	}()

	bridge.HandleError(msg, nil, "test operation", "key", "value")

	// Should still Nak the message
	if adapter.NakCalls != 1 {
		t.Errorf("HandleError() NakCalls = %d, want 1", adapter.NakCalls)
	}
}

func TestEventsBridgeHandleRunnerError_NilMessage(t *testing.T) {
	cfg := newTestConfig()
	logger := newTestLogger()
	bridge := &EventsBridge{
		cfg:    cfg,
		logger: logger,
	}

	// Should not panic with nil message
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("HandleRunnerError() panicked with nil message: %v", r)
		}
	}()

	testErr := errors.New("runner error")
	retMsg, ok, err := bridge.HandleRunnerError(nil, testErr, "runner operation")

	// Should return expected values
	if retMsg != nil {
		t.Error("HandleRunnerError() should return nil message")
	}
	if ok {
		t.Error("HandleRunnerError() should return false")
	}
	if err != nil {
		t.Error("HandleRunnerError() should return nil error")
	}
}

func TestEventsBridgeHandleRunnerError_NakError(t *testing.T) {
	cfg := newTestConfig()
	logger := newTestLogger()
	bridge := &EventsBridge{
		cfg:    cfg,
		logger: logger,
	}

	// Create adapter that returns error on Nak
	adapter := testutil.NewAdapter([]byte("test"), nil)
	adapter.NakErr = errors.New("nak failed")
	msg := message.NewRunnerMessage(adapter)

	// Should not panic even if Nak fails
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("HandleRunnerError() panicked with Nak error: %v", r)
		}
	}()

	testErr := errors.New("runner error")
	retMsg, ok, err := bridge.HandleRunnerError(msg, testErr, "runner operation")

	// Should still return expected values
	if retMsg != nil {
		t.Error("HandleRunnerError() should return nil message")
	}
	if ok {
		t.Error("HandleRunnerError() should return false")
	}
	if err != nil {
		t.Error("HandleRunnerError() should return nil error")
	}

	// Should still attempt to Nak
	if adapter.NakCalls != 1 {
		t.Errorf("HandleRunnerError() NakCalls = %d, want 1", adapter.NakCalls)
	}
}

// Test NewEventsBridge

func TestNewEventsBridge_NilConfig(t *testing.T) {
	logger := newTestLogger()

	bridge, err := NewEventsBridge(nil, logger)

	if bridge != nil {
		t.Error("NewEventsBridge() should return nil bridge for nil config")
	}
	if err == nil {
		t.Fatal("NewEventsBridge() should return error for nil config")
	}
	if err.Error() != "config cannot be nil" {
		t.Errorf("NewEventsBridge() error = %v, want 'config cannot be nil'", err)
	}
}

func TestNewEventsBridge_NilLogger(t *testing.T) {
	cfg := newTestConfig()

	bridge, err := NewEventsBridge(cfg, nil)

	if bridge != nil {
		t.Error("NewEventsBridge() should return nil bridge for nil logger")
	}
	if err == nil {
		t.Fatal("NewEventsBridge() should return error for nil logger")
	}
	if err.Error() != "logger cannot be nil" {
		t.Errorf("NewEventsBridge() error = %v, want 'logger cannot be nil'", err)
	}
}

func TestNewEventsBridge_InvalidSourceType(t *testing.T) {
	cfg := newTestConfig()
	cfg.Source.Type = "nonexistent"
	logger := newTestLogger()

	bridge, err := NewEventsBridge(cfg, logger)

	if bridge != nil {
		t.Error("NewEventsBridge() should return nil bridge for invalid source")
	}
	if err == nil {
		t.Fatal("NewEventsBridge() should return error for invalid source")
	}
}

func TestNewEventsBridge_InvalidRunnerType(t *testing.T) {
	cfg := newTestConfig()
	cfg.Runners = []connectors.RunnerConfig{
		{
			Type:     "nonexistent",
			Routines: 1,
		},
	}
	logger := newTestLogger()

	bridge, err := NewEventsBridge(cfg, logger)

	if bridge != nil {
		t.Error("NewEventsBridge() should return nil bridge for invalid runner")
	}
	if err == nil {
		t.Fatal("NewEventsBridge() should return error for invalid runner")
	}
}

func TestNewEventsBridge_InvalidRunnerExpression(t *testing.T) {
	tests := []struct {
		name   string
		field  string
		config func(*connectors.RunnerConfig)
	}{
		{
			name:  "ifExpr",
			field: "ifExpr",
			config: func(cfg *connectors.RunnerConfig) {
				cfg.IfExpr = "("
			},
		},
		{
			name:  "filterExpr",
			field: "filterExpr",
			config: func(cfg *connectors.RunnerConfig) {
				cfg.FilterExpr = "("
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := newTestConfig()
			cfg.Source.Type = "nonexistent"
			tt.config(&cfg.Runners[0])

			bridge, err := NewEventsBridge(cfg, newTestLogger())
			if bridge != nil {
				t.Fatal("NewEventsBridge() should return nil for an invalid runner expression")
			}
			if err == nil || !strings.Contains(err.Error(), "runner 0 "+tt.field) {
				t.Fatalf("NewEventsBridge() error = %v, want runner 0 %s error", err, tt.field)
			}
		})
	}
}

// Target-related tests are obsolete since Target has been removed in favor of Runners
/*
func TestNewEventsBridge_InvalidTargetType(t *testing.T) {
	cfg := newTestConfig()
	cfg.Target.Type = "nonexistent"
	logger := newTestLogger()

	bridge, err := NewEventsBridge(cfg, logger)

	if bridge != nil {
		t.Error("NewEventsBridge() should return nil bridge for invalid target")
	}
	if err == nil {
		t.Fatal("NewEventsBridge() should return error for invalid target")
	}
}
*/

func TestNewEventsBridge_NoRunners(t *testing.T) {
	t.Skip("Skipping test that requires CLI plugin - tested in integration tests")
	cfg := newTestConfig()
	cfg.Runners = []connectors.RunnerConfig{}
	logger := newTestLogger()

	bridge, err := NewEventsBridge(cfg, logger)

	if err != nil {
		t.Fatalf("NewEventsBridge() unexpected error = %v", err)
	}
	if bridge == nil {
		t.Fatal("NewEventsBridge() returned nil bridge")
	}
	if len(bridge.runners) != 0 {
		t.Errorf("NewEventsBridge() runners length = %d, want 0", len(bridge.runners))
	}
}

/*
func TestNewEventsBridge_NoTarget(t *testing.T) {
	t.Skip("Skipping test that requires CLI plugin - tested in integration tests")
	cfg := newTestConfig()
	cfg.Target.Type = "none"
	logger := newTestLogger()

	bridge, err := NewEventsBridge(cfg, logger)

	if err != nil {
		t.Fatalf("NewEventsBridge() unexpected error = %v", err)
	}
	if bridge == nil {
		t.Fatal("NewEventsBridge() returned nil bridge")
	}
	if bridge.target != nil {
		t.Error("NewEventsBridge() should have nil target for type 'none'")
	}
}

func TestNewEventsBridge_EmptyTargetType(t *testing.T) {
	t.Skip("Skipping test that requires CLI plugin - tested in integration tests")
	cfg := newTestConfig()
	cfg.Target.Type = ""
	logger := newTestLogger()

	bridge, err := NewEventsBridge(cfg, logger)

	if err != nil {
		t.Fatalf("NewEventsBridge() unexpected error = %v", err)
	}
	if bridge == nil {
		t.Fatal("NewEventsBridge() returned nil bridge")
	}
	if bridge.target != nil {
		t.Error("NewEventsBridge() should have nil target for empty type")
	}
}
*/

// Test Close

func TestEventsBridge_Close(t *testing.T) {
	t.Skip("Skipping test that requires CLI plugin - tested in integration tests")
	cfg := newTestConfig()
	logger := newTestLogger()

	bridge, err := NewEventsBridge(cfg, logger)
	if err != nil {
		t.Fatalf("NewEventsBridge() unexpected error = %v", err)
	}

	err = bridge.Close()
	if err != nil {
		t.Errorf("Close() unexpected error = %v", err)
	}
}

func TestEventsBridge_Close_NilSource(t *testing.T) {
	t.Skip("Skipping test that requires CLI plugin - tested in integration tests")
	cfg := newTestConfig()
	logger := newTestLogger()

	bridge, err := NewEventsBridge(cfg, logger)
	if err != nil {
		t.Fatalf("NewEventsBridge() unexpected error = %v", err)
	}

	bridge.source = nil
	err = bridge.Close()
	if err != nil {
		t.Errorf("Close() should handle nil source, got error = %v", err)
	}
}

/*
func TestEventsBridge_Close_NilTarget(t *testing.T) {
	t.Skip("Skipping test that requires CLI plugin - tested in integration tests")
	cfg := newTestConfig()
	logger := newTestLogger()

	bridge, err := NewEventsBridge(cfg, logger)
	if err != nil {
		t.Fatalf("NewEventsBridge() unexpected error = %v", err)
	}

	bridge.target = nil
	err = bridge.Close()
	if err != nil {
		t.Errorf("Close() should handle nil target, got error = %v", err)
	}
}
*/

func TestEventsBridge_Close_NilRunners(t *testing.T) {
	t.Skip("Skipping test that requires CLI plugin - tested in integration tests")
	cfg := newTestConfig()
	cfg.Runners = []connectors.RunnerConfig{}
	logger := newTestLogger()

	bridge, err := NewEventsBridge(cfg, logger)
	if err != nil {
		t.Fatalf("NewEventsBridge() unexpected error = %v", err)
	}

	err = bridge.Close()
	if err != nil {
		t.Errorf("Close() should handle empty runners, got error = %v", err)
	}
}

// Test closeWithRetry

func TestCloseWithRetry_Success(t *testing.T) {
	callCount := 0
	closeFunc := func() error {
		callCount++
		return nil
	}

	err := closeWithRetry(closeFunc, 3, time.Millisecond)

	if err != nil {
		t.Errorf("closeWithRetry() unexpected error = %v", err)
	}
	if callCount != 1 {
		t.Errorf("closeWithRetry() called %d times, want 1", callCount)
	}
}

func TestCloseWithRetry_SuccessAfterRetries(t *testing.T) {
	callCount := 0
	closeFunc := func() error {
		callCount++
		if callCount < 2 {
			return errors.New("temporary error")
		}
		return nil
	}

	err := closeWithRetry(closeFunc, 3, time.Millisecond)

	if err != nil {
		t.Errorf("closeWithRetry() unexpected error = %v", err)
	}
	if callCount != 2 {
		t.Errorf("closeWithRetry() called %d times, want 2", callCount)
	}
}

func TestCloseWithRetry_Failure(t *testing.T) {
	callCount := 0
	testErr := errors.New("persistent error")
	closeFunc := func() error {
		callCount++
		return testErr
	}

	err := closeWithRetry(closeFunc, 3, time.Millisecond)

	if err == nil {
		t.Fatal("closeWithRetry() should return error after all retries")
	}
	if err != testErr {
		t.Errorf("closeWithRetry() error = %v, want %v", err, testErr)
	}
	if callCount != 3 {
		t.Errorf("closeWithRetry() called %d times, want 3", callCount)
	}
}

// Test min

// Test Run - basic flow test
func TestEventsBridge_Run_Cancelled(t *testing.T) {
	source := &blockingTestSource{
		messages: make(chan *message.RunnerMessage),
		started:  make(chan struct{}),
	}
	bridge := &EventsBridge{
		cfg:    &config.Config{Source: connectors.SourceConfig{Buffer: 1}},
		logger: newTestLogger(),
		source: source,
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- bridge.Run(ctx)
	}()

	<-source.started
	cancel()

	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run() did not stop after context cancellation")
	}

	if err := bridge.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
}

func TestEventsBridge_Run_CancelsRunnerProcess(t *testing.T) {
	adapter := testutil.NewAdapter([]byte("payload"), nil)
	source := &blockingTestSource{
		messages: make(chan *message.RunnerMessage, 1),
		started:  make(chan struct{}),
	}
	source.messages <- message.NewRunnerMessage(adapter)
	close(source.messages)

	runner := &cancelableTestRunner{started: make(chan struct{})}
	bridge := &EventsBridge{
		cfg:    &config.Config{Source: connectors.SourceConfig{Buffer: 1}},
		logger: newTestLogger(),
		source: source,
		runners: []RunnerItem{{
			Config: connectors.RunnerConfig{Routines: 1},
			Runner: runner,
		}},
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- bridge.Run(ctx)
	}()

	select {
	case <-runner.started:
	case <-time.After(time.Second):
		t.Fatal("runner did not start processing")
	}
	cancel()

	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run() did not stop after runner context cancellation")
	}

	if adapter.NakCalls != 1 || adapter.AckCalls != 0 {
		t.Fatalf("message dispositions = ACK %d, NAK %d; want ACK 0, NAK 1", adapter.AckCalls, adapter.NakCalls)
	}
}

func TestEventsBridgeCancellationObservesBufferedSourceDrain(t *testing.T) {
	const sourceBuffer = 4
	observation := &pipelineObservation{}
	source := &pipelineBenchmarkSource{
		messages:    newPipelineBenchmarkMessages(256, 8, 0, observation),
		observation: observation,
		bufferFull:  make(chan struct{}),
	}
	baseRunner := &cancelableTestRunner{started: make(chan struct{})}
	runner := &pipelineActiveRunner{Runner: baseRunner}
	bridge := newPipelineBenchmarkBridge(source, runner, 1, sourceBuffer)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- bridge.Run(ctx) }()

	select {
	case <-baseRunner.started:
	case <-time.After(time.Second):
		t.Fatal("runner did not start processing")
	}
	select {
	case <-source.bufferFull:
	case <-time.After(time.Second):
		t.Fatal("source buffer did not reach its configured capacity")
	}
	if got := observation.maxSourceBuffer.Load(); got != sourceBuffer {
		t.Fatalf("source buffer high-water = %d, want %d", got, sourceBuffer)
	}

	cancel()
	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run() did not return after cancellation")
	}
	if err := bridge.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if got := runner.max.Load(); got != 1 {
		t.Fatalf("active runner high-water = %d, want 1", got)
	}
	activeMessage := source.messages[0].GetOriginal().(*pipelineBenchmarkMessage)
	if activeMessage.NakCalls != 1 || activeMessage.AckCalls != 0 {
		t.Fatalf("active message dispositions ACK/NAK = %d/%d, want 0/1", activeMessage.AckCalls, activeMessage.NakCalls)
	}
}

type blockingTestSource struct {
	messages chan *message.RunnerMessage
	started  chan struct{}
}

func (s *blockingTestSource) Produce(context.Context, int) (<-chan *message.RunnerMessage, error) {
	close(s.started)
	return s.messages, nil
}

func (s *blockingTestSource) Close() error {
	return nil
}

type cancelableTestRunner struct {
	started chan struct{}
}

func (r *cancelableTestRunner) Process(ctx context.Context, _ *message.RunnerInput) error {
	close(r.started)
	<-ctx.Done()
	return ctx.Err()
}

func (r *cancelableTestRunner) Close() error {
	return nil
}

// Test RunnerItem struct
func TestRunnerItem(t *testing.T) {
	item := RunnerItem{
		Config: connectors.RunnerConfig{
			Type:     "test",
			Routines: 1,
		},
		Runner: nil,
	}

	if item.Config.Type != "test" {
		t.Errorf("RunnerItem.Config.Type = %s, want test", item.Config.Type)
	}
	if item.Runner != nil {
		t.Error("RunnerItem.Runner should be nil")
	}
}

type coverageTestRunner struct {
	processErr   error
	closeErr     error
	processCalls int
	closeCalls   int
}

func (r *coverageTestRunner) Process(context.Context, *message.RunnerInput) error {
	r.processCalls++
	return r.processErr
}

func (r *coverageTestRunner) Close() error {
	r.closeCalls++
	return r.closeErr
}

type coverageTestSource struct {
	messages     []*message.RunnerMessage
	produceErr   error
	closeErr     error
	produceCalls int
	closeCalls   int
}

func (s *coverageTestSource) Produce(context.Context, int) (<-chan *message.RunnerMessage, error) {
	s.produceCalls++
	if s.produceErr != nil {
		return nil, s.produceErr
	}

	messages := make(chan *message.RunnerMessage, len(s.messages))
	for _, msg := range s.messages {
		messages <- msg
	}
	close(messages)
	return messages, nil
}

func (s *coverageTestSource) Close() error {
	s.closeCalls++
	return s.closeErr
}

type settlementCapabilitiesTestSource struct {
	coverageTestSource
	capabilities connectors.SettlementCapabilities
}

func (s *settlementCapabilitiesTestSource) SettlementCapabilities() connectors.SettlementCapabilities {
	return s.capabilities
}

func TestLogSourceSettlementCapabilities(t *testing.T) {
	tests := []struct {
		name        string
		source      connectors.Source
		reply       bool
		wantWarning string
	}{
		{
			name: "supported operations",
			source: &settlementCapabilitiesTestSource{
				capabilities: connectors.SettlementCapabilities{Ack: true, Nak: true, Reply: true},
			},
		},
		{
			name: "disabled unsupported reply is not warned",
			source: &settlementCapabilitiesTestSource{
				capabilities: connectors.SettlementCapabilities{Ack: true, Nak: true},
			},
		},
		{
			name: "unsupported operations continue with warning",
			source: &settlementCapabilitiesTestSource{
				capabilities: connectors.SettlementCapabilities{Ack: true},
			},
			reply:       true,
			wantWarning: "source has unsupported settlement operations",
		},
		{
			name:        "unknown operations warn",
			source:      &coverageTestSource{},
			wantWarning: "source settlement capabilities are unknown",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logs bytes.Buffer
			bridge := &EventsBridge{
				cfg: &config.Config{Source: connectors.SourceConfig{Type: "test", Reply: tt.reply}},
				logger: slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{
					Level: slog.LevelDebug,
				})),
				source: tt.source,
			}

			bridge.logSourceSettlementCapabilities()

			output := logs.String()
			if tt.wantWarning != "" && !strings.Contains(output, tt.wantWarning) {
				t.Fatalf("log output %q does not contain warning %q", output, tt.wantWarning)
			}
			if tt.wantWarning == "" && strings.Contains(output, "level=WARN") {
				t.Fatalf("supported source unexpectedly warned: %q", output)
			}
		})
	}
}

func TestEventsBridgeInitializeRunners(t *testing.T) {
	tests := []struct {
		name        string
		configs     []connectors.RunnerConfig
		wantErr     bool
		wantPassRun bool
	}{
		{name: "no runners"},
		{
			name:        "pass runner",
			configs:     []connectors.RunnerConfig{{Type: "pass", Routines: 1}},
			wantPassRun: true,
		},
		{
			name:    "unknown runner",
			configs: []connectors.RunnerConfig{{Type: "coverage-test-unknown", Routines: 1}},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bridge := &EventsBridge{
				cfg:     &config.Config{Runners: tt.configs},
				logger:  newTestLogger(),
				runners: make([]RunnerItem, len(tt.configs)),
			}
			for i, runnerConfig := range tt.configs {
				bridge.runners[i].Config = runnerConfig
			}

			err := bridge.initializeRunners()
			if tt.wantErr {
				if err == nil || !strings.Contains(err.Error(), "failed to create runner 0") {
					t.Fatalf("initializeRunners() error = %v, want runner initialization error", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("initializeRunners() error = %v", err)
			}
			if tt.wantPassRun && bridge.runners[0].Runner != nil {
				t.Fatal("pass runner should not create a connector")
			}
		})
	}
}

func TestEventsBridgeProcessRunnerMessage(t *testing.T) {
	tests := []struct {
		name        string
		kind        string
		ifExpr      string
		filterExpr  string
		useRunner   bool
		runnerErr   error
		wantMessage bool
		wantOK      bool
		wantProcess int
		wantAck     int
		wantNak     int
	}{
		{
			name:        "no runner",
			wantMessage: true,
			wantOK:      true,
		},
		{
			name:        "if expression skips runner",
			kind:        "skip",
			ifExpr:      "metadata.kind == 'run'",
			useRunner:   true,
			wantMessage: true,
			wantOK:      true,
		},
		{
			name:      "if expression error naks message",
			kind:      "run",
			ifExpr:    "metadata.missing > 1",
			useRunner: true,
			wantNak:   1,
		},
		{
			name:        "runner and filter succeed",
			kind:        "run",
			ifExpr:      "metadata.kind == 'run'",
			filterExpr:  "metadata.kind == 'run'",
			useRunner:   true,
			wantMessage: true,
			wantOK:      true,
			wantProcess: 1,
		},
		{
			name:        "runner error naks message",
			useRunner:   true,
			runnerErr:   errors.New("process failed"),
			wantProcess: 1,
			wantNak:     1,
		},
		{
			name:        "filter false acknowledges message",
			kind:        "skip",
			filterExpr:  "metadata.kind == 'accept'",
			useRunner:   true,
			wantProcess: 1,
			wantAck:     1,
		},
		{
			name:        "filter expression error naks message",
			filterExpr:  "metadata.missing > 1",
			useRunner:   true,
			wantProcess: 1,
			wantNak:     1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			adapter := testutil.NewAdapter([]byte("payload"), map[string]string{"kind": tt.kind})
			msg := message.NewRunnerMessage(adapter)
			runner := &coverageTestRunner{processErr: tt.runnerErr}
			var runnerConnector connectors.Runner
			if tt.useRunner {
				runnerConnector = runner
			}

			newEvaluator := func(expression string) *expreval.ExprEvaluator {
				if expression == "" {
					return nil
				}
				evaluator, err := expreval.NewExprEvaluator(expression)
				if err != nil {
					t.Fatalf("NewExprEvaluator(%q) error = %v", expression, err)
				}
				return evaluator
			}

			bridge := &EventsBridge{logger: newTestLogger()}
			got, ok, err := bridge.processRunnerMessage(
				context.Background(),
				msg,
				0,
				runnerConnector,
				connectors.RunnerConfig{IfExpr: tt.ifExpr, FilterExpr: tt.filterExpr},
				newEvaluator(tt.ifExpr),
				newEvaluator(tt.filterExpr),
			)
			if err != nil {
				t.Fatalf("processRunnerMessage() error = %v", err)
			}
			if tt.wantMessage && got != msg {
				t.Fatalf("processRunnerMessage() message = %v, want original message", got)
			}
			if !tt.wantMessage && got != nil {
				t.Fatalf("processRunnerMessage() message = %v, want nil", got)
			}
			if ok != tt.wantOK {
				t.Fatalf("processRunnerMessage() ok = %v, want %v", ok, tt.wantOK)
			}
			if runner.processCalls != tt.wantProcess {
				t.Fatalf("runner Process calls = %d, want %d", runner.processCalls, tt.wantProcess)
			}
			if adapter.AckCalls != tt.wantAck || adapter.NakCalls != tt.wantNak {
				t.Fatalf("ACK/NAK calls = %d/%d, want %d/%d", adapter.AckCalls, adapter.NakCalls, tt.wantAck, tt.wantNak)
			}
		})
	}
}

func TestProcessRunnerMessageFilterErrorRecordsOneFailedOutcome(t *testing.T) {
	logger, output := newCapturingTestLogger()
	adapter := testutil.NewAdapter([]byte("payload"), map[string]string{"kind": "run"})
	msg := message.NewRunnerMessage(adapter)
	runner := &coverageTestRunner{}
	filter, err := expreval.NewExprEvaluator("metadata.missing > 1")
	if err != nil {
		t.Fatal(err)
	}
	bridge := &EventsBridge{logger: logger}

	got, keep, err := bridge.processRunnerMessage(context.Background(), msg, 0, runner, connectors.RunnerConfig{Type: "test-runner"}, nil, filter)
	if err != nil || got != nil || keep {
		t.Fatalf("processRunnerMessage() = %v, %v, %v; want nil, false, nil", got, keep, err)
	}
	if runner.processCalls != 1 || adapter.AckCalls != 0 || adapter.NakCalls != 1 {
		t.Fatalf("calls: runner=%d ACK=%d NAK=%d; want 1/0/1", runner.processCalls, adapter.AckCalls, adapter.NakCalls)
	}
	if got := strings.Count(output.String(), "runner_outcome="); got != 1 {
		t.Fatalf("runner_outcome records = %d, want 1; logs: %s", got, output.String())
	}
	if !strings.Contains(output.String(), "runner_outcome=failed") || !strings.Contains(output.String(), "pipeline_outcome=failed") {
		t.Fatalf("logs do not classify the filter error as one failed phase and pipeline: %s", output.String())
	}
}

func TestProcessRunnerMessageFilterFalseIsDistinctFromIfSkip(t *testing.T) {
	tests := []struct {
		name        string
		ifExpr      string
		filterExpr  string
		wantOutcome string
		wantProcess int
		wantAck     int
		wantNak     int
	}{
		{name: "ifExpr skip", ifExpr: "metadata.kind == 'run'", wantOutcome: "skipped"},
		{name: "filter ends pipeline", filterExpr: "metadata.kind == 'run'", wantOutcome: "filtered", wantProcess: 1, wantAck: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, output := newCapturingTestLogger()
			adapter := testutil.NewAdapter([]byte("payload"), map[string]string{"kind": "skip"})
			msg := message.NewRunnerMessage(adapter)
			runner := &coverageTestRunner{}
			makeEvaluator := func(expr string) *expreval.ExprEvaluator {
				if expr == "" {
					return nil
				}
				evaluator, err := expreval.NewExprEvaluator(expr)
				if err != nil {
					t.Fatal(err)
				}
				return evaluator
			}
			bridge := &EventsBridge{logger: logger}

			got, keep, err := bridge.processRunnerMessage(context.Background(), msg, 0, runner, connectors.RunnerConfig{Type: "test-runner", IfExpr: tt.ifExpr, FilterExpr: tt.filterExpr}, makeEvaluator(tt.ifExpr), makeEvaluator(tt.filterExpr))
			if err != nil {
				t.Fatalf("processRunnerMessage() error = %v", err)
			}
			if tt.wantAck == 0 && (got != msg || !keep) || tt.wantAck == 1 && (got != nil || keep) {
				t.Fatalf("processRunnerMessage() = %v, %v; want event retained=%v", got, keep, tt.wantAck == 0)
			}
			if runner.processCalls != tt.wantProcess || adapter.AckCalls != tt.wantAck || adapter.NakCalls != tt.wantNak {
				t.Fatalf("calls: runner=%d ACK=%d NAK=%d; want %d/%d/%d", runner.processCalls, adapter.AckCalls, adapter.NakCalls, tt.wantProcess, tt.wantAck, tt.wantNak)
			}
			if got := strings.Count(output.String(), "runner_outcome="); got != 1 || !strings.Contains(output.String(), "runner_outcome="+tt.wantOutcome) {
				t.Fatalf("runner outcome logs = %d, want one %q: %s", got, tt.wantOutcome, output.String())
			}
			ackReply, ackHasReplyType := adapter.AckData.(*message.Reply)
			if tt.wantAck == 1 && (ackHasReplyType && ackReply != nil || !strings.Contains(output.String(), "pipeline_outcome=filtered") || !strings.Contains(output.String(), "reply_requested=false")) {
				t.Fatalf("filter settlement = %#v; want ACK without reply: %s", adapter.AckData, output.String())
			}
		})
	}
}

func TestEventsBridgeRunnerWorkerContinuesAfterTerminalOutcomes(t *testing.T) {
	kinds := []string{"success", "filtered", "failure", "after-failure"}
	adapters := make([]*testutil.Adapter, 0, len(kinds))
	messages := make([]*message.RunnerMessage, 0, len(kinds))
	for _, kind := range kinds {
		adapter := testutil.NewAdapter([]byte(kind), map[string]string{"kind": kind})
		adapters = append(adapters, adapter)
		messages = append(messages, message.NewRunnerMessage(adapter))
	}

	processCalls := make(map[string]int, len(kinds))
	runner := contextResultRunner{process: func(_ context.Context, input *message.RunnerInput) error {
		metadata, err := input.GetAllMetadata()
		if err != nil {
			return err
		}
		kind := metadata["kind"]
		processCalls[kind]++
		if kind == "failure" {
			return errors.New("synthetic runner failure")
		}
		return nil
	}}
	filter, err := expreval.NewExprEvaluator("metadata.kind != 'filtered'")
	if err != nil {
		t.Fatal(err)
	}
	bridge := &EventsBridge{
		cfg:    &config.Config{Source: connectors.SourceConfig{Buffer: 4}},
		logger: newTestLogger(),
		source: &coverageTestSource{messages: messages},
		runners: []RunnerItem{{
			Config:          connectors.RunnerConfig{Type: "test-runner", Routines: 1, FilterExpr: "metadata.kind != 'filtered'"},
			Runner:          runner,
			FilterEvaluator: filter,
		}},
	}

	if err := bridge.Run(context.Background()); err != nil {
		t.Fatalf("bridge.Run() error = %v", err)
	}
	for _, kind := range kinds {
		if processCalls[kind] != 1 {
			t.Errorf("runner Process calls for %q = %d, want 1", kind, processCalls[kind])
		}
	}
	for i, adapter := range adapters {
		wantAck, wantNak := 1, 0
		if kinds[i] == "failure" {
			wantAck, wantNak = 0, 1
		}
		if adapter.AckCalls != wantAck || adapter.NakCalls != wantNak {
			t.Errorf("%q dispositions ACK/NAK = %d/%d, want %d/%d", kinds[i], adapter.AckCalls, adapter.NakCalls, wantAck, wantNak)
		}
	}
}

type contextResultRunner struct {
	process func(context.Context, *message.RunnerInput) error
}

func (r contextResultRunner) Process(ctx context.Context, input *message.RunnerInput) error {
	return r.process(ctx, input)
}

func (contextResultRunner) Close() error { return nil }

func TestProcessRunnerMessageClassifiesRunnerTimeoutAgainstBridgeContext(t *testing.T) {
	tests := []struct {
		name           string
		bridgeCanceled bool
		wantOutcome    string
		wantPipeline   string
	}{
		{name: "runner local deadline", wantOutcome: "failed", wantPipeline: "failed"},
		{name: "bridge cancellation", bridgeCanceled: true, wantOutcome: "cancelled", wantPipeline: "cancelled"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, output := newCapturingTestLogger()
			adapter := testutil.NewAdapter([]byte("payload"), nil)
			msg := message.NewRunnerMessage(adapter)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			runnerErr := context.DeadlineExceeded
			if tt.bridgeCanceled {
				runnerErr = context.Canceled
			}
			runner := contextResultRunner{process: func(context.Context, *message.RunnerInput) error {
				if tt.bridgeCanceled {
					cancel()
				}
				return runnerErr
			}}
			bridge := &EventsBridge{logger: logger}

			got, keep, err := bridge.processRunnerMessage(ctx, msg, 0, runner, connectors.RunnerConfig{Type: "test-runner"}, nil, nil)
			if err != nil || got != nil || keep {
				t.Fatalf("processRunnerMessage() = %v, %v, %v; want nil, false, nil", got, keep, err)
			}
			if adapter.AckCalls != 0 || adapter.NakCalls != 1 {
				t.Fatalf("ACK/NAK calls = %d/%d; want 0/1", adapter.AckCalls, adapter.NakCalls)
			}
			if got := strings.Count(output.String(), "runner_outcome="); got != 1 || !strings.Contains(output.String(), "runner_outcome="+tt.wantOutcome) {
				t.Fatalf("runner outcome logs = %d, want one %q: %s", got, tt.wantOutcome, output.String())
			}
			if !strings.Contains(output.String(), "pipeline_outcome="+tt.wantPipeline) {
				t.Fatalf("pipeline outcome log missing %q: %s", tt.wantPipeline, output.String())
			}
		})
	}
}

func TestAckSourceReplyPreparationFailureIsNotAttempted(t *testing.T) {
	logger, output := newCapturingTestLogger()
	adapter := testutil.NewAdapter([]byte("payload"), nil)
	adapter.DataErr = errors.New("reply payload unavailable")
	original := &replyPreparationFailureTestMessage{Adapter: adapter}
	msg := message.NewRunnerMessage(original)
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{ReadPaths: []string{"."}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	msg.SetWorkspace(w)
	source := &coverageTestSource{messages: []*message.RunnerMessage{msg}}
	bridge := &EventsBridge{
		cfg:    &config.Config{Source: connectors.SourceConfig{Buffer: 1, Reply: true}},
		logger: logger,
		source: source,
	}

	if err := bridge.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if adapter.AckCalls != 0 || adapter.NakCalls != 0 {
		t.Fatalf("ACK/NAK calls = %d/%d; want 0/0", adapter.AckCalls, adapter.NakCalls)
	}
	if !original.reported || !errors.Is(original.reportedErr, adapter.DataErr) {
		t.Fatalf("reply preparation failure reported = %v, error %v", original.reported, original.reportedErr)
	}
	if _, err := w.ReadFile("after-close"); !errors.Is(err, workspace.ErrClosed) {
		t.Fatalf("workspace read after reply preparation failure = %v; want ErrClosed", err)
	}
	logs := output.String()
	if !strings.Contains(logs, "settlement_operation=ack") || !strings.Contains(logs, "settlement_result=not_attempted") || !strings.Contains(logs, "reply_preparation_error=") {
		t.Fatalf("reply preparation failure was not logged as an unattempted ACK: %s", logs)
	}
	if strings.Contains(logs, "settlement_error=") {
		t.Fatalf("reply preparation error was conflated with connector settlement: %s", logs)
	}
}

type requestDeadlineTestMessage struct {
	*testutil.Adapter
	deadline time.Time
	started  time.Time
}

func (m *requestDeadlineTestMessage) GetRequestDeadline() (time.Time, bool) {
	return m.deadline, true
}

func (m *requestDeadlineTestMessage) GetRequestStartedAt() time.Time { return m.started }

func TestAdmitContextMessageConsumesRequestBudgetWhileQueued(t *testing.T) {
	logger, _ := newCapturingTestLogger()
	deadline := time.Now().Add(40 * time.Millisecond)
	original := &requestDeadlineTestMessage{Adapter: testutil.NewAdapter([]byte("payload"), nil), deadline: deadline}
	msg := message.NewRunnerMessage(original)
	bridge := &EventsBridge{logger: logger}
	messages := make(chan *message.RunnerMessage)

	started := time.Now()
	if !bridge.admitContextMessage(context.Background(), messages, msg) {
		t.Fatal("an expired request stopped admission for subsequent source messages")
	}
	if elapsed := time.Since(started); elapsed < 30*time.Millisecond || elapsed > time.Second {
		t.Fatalf("queued request elapsed %v, want it to consume its 40ms budget", elapsed)
	}
	if original.AckCalls != 0 || original.NakCalls != 0 {
		t.Fatalf("expired before-admission request was settled: ACK/NAK %d/%d", original.AckCalls, original.NakCalls)
	}
}

type deadlineCaptureRunner struct {
	deadline time.Time
	has      bool
	ctx      context.Context
}

func (r *deadlineCaptureRunner) Process(ctx context.Context, _ *message.RunnerInput) error {
	r.deadline, r.has = ctx.Deadline()
	r.ctx = ctx
	return nil
}

func (*deadlineCaptureRunner) Close() error { return nil }

func TestCallRunnerReceivesSourceDeadlineWithoutTracing(t *testing.T) {
	logger, _ := newCapturingTestLogger()
	wantDeadline := time.Now().Add(time.Second)
	original := &requestDeadlineTestMessage{Adapter: testutil.NewAdapter([]byte("payload"), nil), deadline: wantDeadline}
	msg := message.NewRunnerMessage(original)
	bridge := &EventsBridge{logger: logger}
	messages := make(chan *message.RunnerMessage, 1)
	if !bridge.admitContextMessage(context.Background(), messages, msg) {
		t.Fatal("message admission failed")
	}
	msg = <-messages
	runner := &deadlineCaptureRunner{}
	if err := bridge.callRunner(context.Background(), msg, 0, "deadline-test", runner); err != nil {
		t.Fatal(err)
	}
	if !runner.has || runner.deadline.Sub(wantDeadline) > 10*time.Millisecond || wantDeadline.Sub(runner.deadline) > 10*time.Millisecond {
		t.Fatalf("runner deadline = %v, want %v", runner.deadline, wantDeadline)
	}
	msg.FinishTrace(string(pipelineCompleted), nil)
	select {
	case <-runner.ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("terminal pipeline outcome did not release its request context")
	}
}

func TestAdmitContextMessageRecordsBoundedHTTPRequestQueueMetric(t *testing.T) {
	localMetrics, err := telemetry.NewLocalMetrics(time.Minute, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = localMetrics.Shutdown() })
	logger, _ := newCapturingTestLogger()
	started := time.Now().Add(-25 * time.Millisecond)
	original := &requestDeadlineTestMessage{
		Adapter:  testutil.NewAdapter([]byte("payload"), nil),
		deadline: time.Now().Add(time.Second),
		started:  started,
	}
	msg := message.NewRunnerMessage(original)
	bridge := &EventsBridge{logger: logger, metrics: telemetry.NewCompositeObserver(localMetrics)}
	messages := make(chan *message.RunnerMessage, 1)
	if !bridge.admitContextMessage(context.Background(), messages, msg) {
		t.Fatal("message admission failed")
	}
	msg.FinishTrace(string(pipelineCompleted), nil)
	var sample telemetry.MetricSample
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		snapshot := localMetrics.Snapshot()
		if len(snapshot.Samples) > 0 {
			sample = snapshot.Samples[0]
			break
		}
		time.Sleep(time.Millisecond)
	}
	if sample.HTTPRequestQueueCount != 1 || sample.HTTPRequestQueueTotalMS < 20 {
		t.Fatalf("HTTP queue metrics = %d/%fms; want one ingress-to-admission sample", sample.HTTPRequestQueueCount, sample.HTTPRequestQueueTotalMS)
	}
}

type replyPreparationFailureTestMessage struct {
	*testutil.Adapter
	reported    bool
	reportedErr error
}

func (m *replyPreparationFailureTestMessage) ReplyPreparationFailed(err error) error {
	m.reported = true
	m.reportedErr = err
	return nil
}

func TestSettlementCleanupErrorDoesNotChangeConnectorResult(t *testing.T) {
	tests := []struct {
		name        string
		nak         bool
		wantAck     int
		wantNak     int
		wantOutcome string
	}{
		{name: "ACK", wantAck: 1, wantOutcome: "ack"},
		{name: "NAK", nak: true, wantNak: 1, wantOutcome: "nak"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, output := newCapturingTestLogger()
			adapter := testutil.NewAdapter([]byte("payload"), nil)
			msg := message.NewRunnerMessage(adapter)
			w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{WritePaths: []string{"."}}, nil)
			if err != nil {
				t.Fatal(err)
			}
			msg.SetWorkspace(w)
			parent := filepath.Dir(w.Dir())
			t.Cleanup(func() {
				_ = os.Chmod(parent, 0o700) // #nosec G302 -- restore the test-only directory before cleanup.
				_ = os.RemoveAll(w.Dir())
			})
			if err := os.Chmod(parent, 0o500); err != nil { // #nosec G302 -- deny parent writes to force RemoveAll to fail.
				t.Fatal(err)
			}
			observer := &recordingObserver{}
			bridge := &EventsBridge{cfg: newTestConfig(), logger: logger, metrics: observer}
			if tt.nak {
				bridge.HandleError(msg, errors.New("pipeline failed"), "test operation")
			} else {
				bridge.HandleSuccess(msg, "test operation")
			}
			cleanupErr := msg.CloseWorkspace()
			if cleanupErr == nil {
				t.Skip("filesystem permits removing the workspace despite read-only parent")
			}
			if adapter.AckCalls != tt.wantAck || adapter.NakCalls != tt.wantNak {
				t.Fatalf("ACK/NAK calls = %d/%d; want %d/%d", adapter.AckCalls, adapter.NakCalls, tt.wantAck, tt.wantNak)
			}
			logs := output.String()
			if !strings.Contains(logs, "settlement_operation="+tt.wantOutcome) || !strings.Contains(logs, "settlement_result=succeeded") || !strings.Contains(logs, "workspace_cleanup_error=") {
				t.Fatalf("connector success and cleanup error were not recorded separately: %s", logs)
			}
			if strings.Contains(logs, "settlement_result=failed") {
				t.Fatalf("cleanup error changed the connector result: %s", logs)
			}
			if len(observer.settlements) != 1 || observer.settlements[0].operation != tt.wantOutcome || observer.settlements[0].result != settlementSucceeded {
				t.Fatalf("cleanup error changed settlement metrics: %+v", observer.settlements)
			}
			if err := os.Chmod(parent, 0o700); err != nil { // #nosec G302 -- restore the test-only directory before cleanup.
				t.Fatal(err)
			}
		})
	}
}

func TestEventsBridgeRunSourceOutcomes(t *testing.T) {
	produceErr := errors.New("produce failed")
	ackErr := errors.New("ack failed")
	tests := []struct {
		name       string
		produceErr error
		ackErr     error
		reply      bool
		wantErr    string
		wantAck    int
		wantNak    int
	}{
		{
			name:    "source messages are acknowledged",
			wantAck: 1,
		},
		{
			name:    "reply data is returned to source",
			reply:   true,
			wantAck: 1,
		},
		{
			name:    "ack failure does not nak message",
			ackErr:  ackErr,
			wantAck: 1,
		},
		{
			name:       "produce error is returned",
			produceErr: produceErr,
			wantErr:    "failed to produce messages from source",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			adapter := testutil.NewAdapter([]byte("payload"), map[string]string{"kind": "test"})
			adapter.AckErr = tt.ackErr
			msg := message.NewRunnerMessage(adapter)
			source := &coverageTestSource{messages: []*message.RunnerMessage{msg}, produceErr: tt.produceErr}
			bridge := &EventsBridge{
				cfg:     &config.Config{Source: connectors.SourceConfig{Buffer: 1, Reply: tt.reply}},
				logger:  newTestLogger(),
				source:  source,
				runners: nil,
			}

			err := bridge.Run(context.Background())
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("Run() error = %v, want error containing %q", err, tt.wantErr)
				}
			} else if err != nil {
				t.Fatalf("Run() error = %v", err)
			}
			if adapter.AckCalls != tt.wantAck || adapter.NakCalls != tt.wantNak {
				t.Fatalf("ACK/NAK calls = %d/%d, want %d/%d", adapter.AckCalls, adapter.NakCalls, tt.wantAck, tt.wantNak)
			}

			if tt.reply {
				reply, ok := adapter.AckData.(*message.Reply)
				if !ok {
					t.Fatalf("ACK data type = %T, want *message.Reply", adapter.AckData)
				}
				if string(reply.Data) != "payload" || len(reply.Metadata) != 0 {
					t.Fatalf("reply data = %#v, want payload without request metadata", reply)
				}
			}
		})
	}
}

func TestEventsBridgeRunAckFailureDoesNotNakAndContinues(t *testing.T) {
	first := testutil.NewAdapter([]byte("first"), map[string]string{"kind": "test"})
	first.AckErr = errors.New("ack failed")
	second := testutil.NewAdapter([]byte("second"), map[string]string{"kind": "test"})
	source := &coverageTestSource{
		messages: []*message.RunnerMessage{
			message.NewRunnerMessage(first),
			message.NewRunnerMessage(second),
		},
	}
	bridge := &EventsBridge{
		cfg:     &config.Config{Source: connectors.SourceConfig{Buffer: 1}},
		logger:  newTestLogger(),
		source:  source,
		runners: nil,
	}

	if err := bridge.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}
	if first.AckCalls != 1 || first.NakCalls != 0 {
		t.Fatalf("first message ACK/NAK calls = %d/%d, want 1/0", first.AckCalls, first.NakCalls)
	}
	if second.AckCalls != 1 || second.NakCalls != 0 {
		t.Fatalf("second message ACK/NAK calls = %d/%d, want 1/0", second.AckCalls, second.NakCalls)
	}
}

func TestEventsBridgeRunWithCancelledContextDoesNotProduce(t *testing.T) {
	source := &coverageTestSource{}
	bridge := &EventsBridge{
		cfg:    &config.Config{Source: connectors.SourceConfig{Buffer: 1}},
		logger: newTestLogger(),
		source: source,
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := bridge.Run(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v, want context.Canceled", err)
	}
	if source.produceCalls != 0 {
		t.Fatalf("Produce calls = %d, want 0", source.produceCalls)
	}
}

func TestEventsBridgeCloseClosesSourceAndRunners(t *testing.T) {
	source := &coverageTestSource{}
	runner := &coverageTestRunner{}
	bridge := &EventsBridge{
		logger:  newTestLogger(),
		source:  source,
		runners: []RunnerItem{{Runner: runner}},
	}

	if err := bridge.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if source.closeCalls != 1 || runner.closeCalls != 1 {
		t.Fatalf("Close calls = source %d, runner %d; want 1 each", source.closeCalls, runner.closeCalls)
	}
}

func TestEventsBridgeCloseReturnsRunnerError(t *testing.T) {
	runner := &coverageTestRunner{closeErr: errors.New("runner close failed")}
	bridge := &EventsBridge{
		logger:  newTestLogger(),
		runners: []RunnerItem{{Runner: runner}},
	}

	err := bridge.Close()
	if err == nil || !strings.Contains(err.Error(), "encountered 1 close errors") {
		t.Fatalf("Close() error = %v, want one close error", err)
	}
	if runner.closeCalls != 3 {
		t.Fatalf("runner Close calls = %d, want 3 retries", runner.closeCalls)
	}
}

func TestAfterReplyRunnerStartupValidation(t *testing.T) {
	for _, cfg := range []connectors.RunnerConfig{
		{Type: "pass", Routines: 2},
		{Type: "pass", Route: &connectors.RunnerRouteConfig{}},
		{Type: "pass", OnError: "invalid"},
		{Type: "pass", IfExpr: "("},
	} {
		b := &EventsBridge{cfg: &config.Config{AfterReply: &config.AfterReplyConfig{Runners: []connectors.RunnerConfig{cfg}}}}
		if err := b.initializeAfterReply(); err == nil {
			t.Fatalf("expected invalid runner to fail: %+v", cfg)
		}
	}
	b := &EventsBridge{cfg: &config.Config{AfterReply: &config.AfterReplyConfig{Runners: []connectors.RunnerConfig{{Type: "pass"}}}}}
	if err := b.initializeAfterReply(); err != nil {
		t.Fatal(err)
	}
	if len(b.afterReplyRunners) != 1 || len(b.runners) != 0 {
		t.Fatal("afterReply runners must remain separate")
	}
}
