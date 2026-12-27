package dashboard

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/config"
)

func testStore(t *testing.T, maxOutput int64) *Store {
	t.Helper()
	store, err := OpenStore(config.DashboardConfig{DatabasePath: filepath.Join(t.TempDir(), "dashboard.sqlite"), Retention: "24h", MaxStorageBytes: 1 << 20, MaxOutputBytes: maxOutput})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestStorePersistsRunAndReplaysLiveLogs(t *testing.T) {
	store := testStore(t, 1024)
	runID, err := NewRunID()
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now().UTC()
	stages := []Stage{{Kind: "source", Type: "git"}, {Kind: "runner", Index: 0, Type: "docker"}}
	if err := store.CreateRun(context.Background(), Run{ID: runID, StartedAt: started, RepositoryURL: "https://example.test/repo", Commit: "abc123", Stages: stages}); err != nil {
		t.Fatal(err)
	}
	subscription, err := store.Subscribe(context.Background(), runID, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer subscription.Cancel()
	if _, err := store.AppendLog(context.Background(), runID, "stdout", "ready\n", time.Now()); err != nil {
		t.Fatal(err)
	}
	select {
	case event := <-subscription.Events:
		if event.Sequence != 1 || event.Data != "ready\n" {
			t.Fatalf("event = %#v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("subscriber did not receive log")
	}
	if err := store.FinishRun(context.Background(), runID, "succeeded", "unknown", "", time.Now()); err != nil {
		t.Fatal(err)
	}
	run, err := store.GetRun(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Outcome != "succeeded" || run.LogBytes != int64(len("ready\n")) || !reflect.DeepEqual(run.Stages, stages) {
		t.Fatalf("run = %#v", run)
	}
	page, err := store.ListRuns(context.Background(), 25, 0)
	if err != nil {
		t.Fatal(err)
	}
	if page.Total != 1 || len(page.Runs) != 1 {
		t.Fatalf("page = %#v", page)
	}
	if !reflect.DeepEqual(page.Runs[0].Stages, stages) {
		t.Fatalf("listed stages = %#v, want %#v", page.Runs[0].Stages, stages)
	}
	replay, err := store.Subscribe(context.Background(), runID, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Cancel()
	if len(replay.Replay) != 1 || replay.Replay[0].Sequence != 1 {
		t.Fatalf("replay = %#v", replay.Replay)
	}
}

func TestStoreCreateRunRejectsEmptyAndDuplicateIDs(t *testing.T) {
	store := testStore(t, 4096)
	ctx := context.Background()
	if err := store.CreateRun(ctx, Run{}); err == nil {
		t.Fatal("CreateRun accepted an empty ID")
	}
	if err := store.CreateRun(ctx, Run{ID: "unique"}); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateRun(ctx, Run{ID: "unique"}); err == nil {
		t.Fatal("CreateRun accepted a duplicate ID")
	}
}

func TestStoreListRunsFiltered(t *testing.T) {
	store := testStore(t, 4096)
	ctx := context.Background()
	base := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	for _, run := range []Run{
		{ID: "one", Pipeline: "alpha", StartedAt: base, RepositoryURL: "https://example.test/a_b%repo", Commit: "abc!123", Outcome: "succeeded"},
		{ID: "two", Pipeline: "beta", StartedAt: base.Add(time.Hour), RepositoryURL: "https://example.test/other", Commit: "def456", Outcome: "failed"},
		{ID: "three", StartedAt: base.Add(2 * time.Hour), RepositoryURL: "https://example.test/other", Commit: "abc999", Outcome: "succeeded"},
		{ID: "wildcard-control", StartedAt: base.Add(3 * time.Hour), RepositoryURL: "https://example.test/axbQrepo", Commit: "control", Outcome: "succeeded"},
	} {
		if err := store.CreateRun(ctx, run); err != nil {
			t.Fatal(err)
		}
		if _, err := store.db.Exec(`UPDATE runs SET outcome=? WHERE id=?`, run.Outcome, run.ID); err != nil {
			t.Fatal(err)
		}
	}
	since, until := base, base.Add(2*time.Hour)
	tests := []struct {
		name   string
		filter RunFilter
		want   []string
	}{
		{"outcome", RunFilter{Outcome: "failed"}, []string{"two"}},
		{"pipeline", RunFilter{Pipeline: "alpha"}, []string{"one"}},
		{"query", RunFilter{Query: "ABC"}, []string{"three", "one"}},
		{"escaped_like", RunFilter{Query: "a_b%"}, []string{"one"}},
		{"since_inclusive", RunFilter{Since: &since}, []string{"wildcard-control", "three", "two", "one"}},
		{"until_exclusive", RunFilter{Until: &until}, []string{"two", "one"}},
		{"combined", RunFilter{Outcome: "succeeded", Query: "abc", Since: &since, Until: &until}, []string{"one"}},
		{"filtered_offset", RunFilter{Outcome: "succeeded"}, []string{"three"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			limit, offset := 25, 0
			if tt.name == "filtered_offset" {
				limit, offset = 1, 1
			}
			page, err := store.ListRunsFiltered(ctx, limit, offset, tt.filter)
			if err != nil {
				t.Fatal(err)
			}
			if page.Total != int64(len(tt.want)) && tt.name != "filtered_offset" || len(page.Runs) != len(tt.want) {
				t.Fatalf("page total/len = %d/%d, want %d", page.Total, len(page.Runs), len(tt.want))
			}
			if tt.name == "filtered_offset" && page.Total != 3 {
				t.Fatalf("filtered total = %d, want 3", page.Total)
			}
			for i, id := range tt.want {
				if page.Runs[i].ID != id {
					t.Fatalf("run[%d]=%q, want %q", i, page.Runs[i].ID, id)
				}
			}
		})
	}
}

func TestStoreComponentLogSummariesAndBeforeWindow(t *testing.T) {
	store := testStore(t, 4096)
	ctx := context.Background()
	for i, record := range []string{`{"level":"info"}`, `{"level":"WARN"}`, `{"level":"warning"}`, `{"level":"error"}`, `not json`, `{"level":`} {
		if _, err := store.AppendComponentLog(ctx, "component", "worker", "", record, time.Unix(int64(i+1), 0)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.AppendComponentLog(ctx, "quiet", "worker", "", `{"level":"info"}`, time.Unix(5, 0)); err != nil {
		t.Fatal(err)
	}
	components, err := store.ListLogComponents(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(components) != 2 || components[0].Count != 6 || components[0].WarnCount != 2 || components[0].ErrorCount != 1 || components[0].LastErrorAt == nil || !components[0].LastErrorAt.Equal(time.Unix(4, 0).UTC()) {
		t.Fatalf("components = %#v", components)
	}
	encoded, err := json.Marshal(components[1])
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "lastErrorAt") {
		t.Fatalf("lastErrorAt should be omitted without an error: %s", encoded)
	}
	if len(components) != 2 || components[1].LastErrorAt != nil {
		t.Fatalf("component without errors = %#v", components[1:])
	}
	logs, err := store.ListComponentLogsBefore(ctx, "component", 4, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) != 2 || logs[0].Sequence != 2 || logs[1].Sequence != 3 {
		t.Fatalf("before logs = %#v", logs)
	}
}

func TestStoreSeparatesSameComponentByPipeline(t *testing.T) {
	store := testStore(t, 4096)
	ctx := context.Background()
	for _, pipeline := range []string{"alpha", "beta"} {
		if _, err := store.AppendPipelineComponentLog(ctx, pipeline, "runner-0-copy", "runner", "", `{"level":"info"}`, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	components, err := store.ListLogComponents(ctx)
	if err != nil || len(components) != 2 {
		t.Fatalf("components = %+v, err=%v; want two pipeline-scoped components", components, err)
	}
	if components[0].Pipeline != "alpha" || components[1].Pipeline != "beta" || components[0].ID != components[1].ID {
		t.Fatalf("components = %+v; want same component ID under alpha and beta", components)
	}
	filtered, err := store.ListLogComponentsFiltered(ctx, "beta")
	if err != nil || len(filtered) != 1 || filtered[0].Pipeline != "beta" {
		t.Fatalf("filtered components = %+v, err=%v; want beta only", filtered, err)
	}
}

func TestStoreBindComponentLogsNoOpsForMissingBindingAndRetainsFailure(t *testing.T) {
	store := testStore(t, 4096)
	ctx := context.Background()
	if _, err := store.AppendComponentLog(ctx, "source", "source", "event", `{"kind":"slog"}`, time.Now()); err != nil {
		t.Fatal(err)
	}
	for _, binding := range [][3]string{{"", "event", "run"}, {"source", "", "run"}, {"source", "event", ""}} {
		if err := store.BindComponentEventLogs(ctx, binding[0], binding[1], binding[2]); err != nil {
			t.Fatalf("empty binding %q = %v; want no-op", binding, err)
		}
	}
	if err := store.BindComponentEventLogs(ctx, "source", "event", "missing-run"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("binding to missing run = %v; want ErrNotFound", err)
	}
	logs, err := store.ListComponentLogs(ctx, "source", 0, 10)
	if err != nil || len(logs) != 1 || logs[0].Data != `{"kind":"slog"}` {
		t.Fatalf("source log after failed binding = %+v, err=%v", logs, err)
	}
}

func TestStoreMigratesLegacyRunsWithEmptyStages(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("version_%d", version), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "dashboard-legacy.sqlite")
			db, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			legacySchema := `CREATE TABLE runs (
		id TEXT PRIMARY KEY,
		started_at INTEGER NOT NULL,
		finished_at INTEGER,
		repository_url TEXT NOT NULL DEFAULT '',
		commit_sha TEXT NOT NULL DEFAULT '',
		outcome TEXT NOT NULL DEFAULT 'running',
		publication TEXT NOT NULL DEFAULT 'unknown',
		log_bytes INTEGER NOT NULL DEFAULT 0,
		truncated INTEGER NOT NULL DEFAULT 0,
		capture_error TEXT NOT NULL DEFAULT ''
	);
	CREATE TABLE attempts (
		id INTEGER PRIMARY KEY,
		run_id TEXT NOT NULL,
		runner_index INTEGER NOT NULL,
		runner_type TEXT NOT NULL,
		attempt INTEGER NOT NULL,
		started_at INTEGER NOT NULL,
		finished_at INTEGER,
		duration_ms INTEGER NOT NULL DEFAULT 0,
		outcome TEXT NOT NULL DEFAULT 'running',
		error TEXT NOT NULL DEFAULT ''
	);`
			if version == 2 {
				legacySchema += `
		CREATE TABLE component_log_events (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			component_id TEXT NOT NULL,
			component_type TEXT NOT NULL,
			event_id TEXT NOT NULL DEFAULT '',
			created_at INTEGER NOT NULL,
			data TEXT NOT NULL,
			bytes INTEGER NOT NULL
		);`
			}
			legacySchema += fmt.Sprintf(`
	INSERT INTO runs (id, started_at) VALUES ('legacy-run', 100);
	PRAGMA user_version=%d;`, version)
			_, err = db.Exec(legacySchema)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			store, err := OpenStore(config.DashboardConfig{DatabasePath: path, Retention: "24h", MaxStorageBytes: 1 << 20, MaxOutputBytes: 1 << 16})
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			var schemaVersion int
			if err := store.db.QueryRow("PRAGMA user_version").Scan(&schemaVersion); err != nil {
				t.Fatal(err)
			}
			if schemaVersion != 4 {
				t.Fatalf("schema version = %d, want 4", schemaVersion)
			}
			run, err := store.GetRun(context.Background(), "legacy-run")
			if err != nil {
				t.Fatal(err)
			}
			if run.Stages == nil || len(run.Stages) != 0 {
				t.Fatalf("legacy stages = %#v, want an empty array", run.Stages)
			}
		})
	}
}

func TestStoreMigratesPopulatedV3ToV4(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dashboard-v3.sqlite")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`CREATE TABLE runs (
		id TEXT PRIMARY KEY, started_at INTEGER NOT NULL, finished_at INTEGER,
		repository_url TEXT NOT NULL DEFAULT '', commit_sha TEXT NOT NULL DEFAULT '',
		outcome TEXT NOT NULL DEFAULT 'running', publication TEXT NOT NULL DEFAULT 'unknown',
		stages_json TEXT NOT NULL DEFAULT '[]', log_bytes INTEGER NOT NULL DEFAULT 0,
		truncated INTEGER NOT NULL DEFAULT 0, capture_error TEXT NOT NULL DEFAULT ''
	);
	CREATE TABLE attempts (id INTEGER PRIMARY KEY, run_id TEXT, runner_index INTEGER, runner_type TEXT, attempt INTEGER, started_at INTEGER, finished_at INTEGER, duration_ms INTEGER, outcome TEXT, error TEXT);
	CREATE TABLE log_events (run_id TEXT, sequence INTEGER, created_at INTEGER, stream TEXT, data TEXT, PRIMARY KEY(run_id, sequence));
	CREATE TABLE component_log_events (id INTEGER PRIMARY KEY AUTOINCREMENT, component_id TEXT NOT NULL, component_type TEXT NOT NULL, event_id TEXT NOT NULL DEFAULT '', created_at INTEGER NOT NULL, data TEXT NOT NULL, bytes INTEGER NOT NULL);
	INSERT INTO runs (id, started_at, finished_at, repository_url, commit_sha, outcome, publication, stages_json, log_bytes) VALUES ('keep-run', 100, 110, 'repo', 'abc', 'succeeded', 'published', '[{"kind":"source","type":"git"}]', 7);
	INSERT INTO attempts (id, run_id, runner_index, runner_type, attempt, started_at, duration_ms, outcome, error) VALUES (9, 'keep-run', 0, 'copy', 1, 101, 2, 'succeeded', '');
	INSERT INTO log_events (run_id, sequence, created_at, stream, data) VALUES ('keep-run', 1, 102, 'stdout', 'kept');
	INSERT INTO component_log_events (id, component_id, component_type, event_id, created_at, data, bytes) VALUES (11, 'source-git-0', 'source', 'event', 103, '{"level":"info"}', 16);
	PRAGMA user_version=3;`)
	if err != nil {
		t.Fatal(err)
	}
	store := &Store{db: db, maxStorageBytes: 1 << 20, maxOutputBytes: 1 << 16, subscribers: make(map[string]map[chan LogEvent]struct{})}
	if err := store.initialize(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var version int
	if err := store.db.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != 4 {
		t.Fatalf("schema version = %d, err=%v; want 4", version, err)
	}
	run, err := store.GetRun(context.Background(), "keep-run")
	if err != nil {
		t.Fatal(err)
	}
	if run.ID != "keep-run" || run.RepositoryURL != "repo" || run.Commit != "abc" || run.Outcome != "succeeded" || len(run.Stages) != 1 || len(run.Attempts) != 1 {
		t.Fatalf("migrated run lost data: %+v", run)
	}
	components, err := store.ListLogComponents(context.Background())
	if err != nil || len(components) != 1 || components[0].ID != "source-git-0" || components[0].Pipeline != "" {
		t.Fatalf("migrated component logs = %+v, err=%v", components, err)
	}
	var streamData string
	if err := store.db.QueryRow("SELECT data FROM log_events WHERE run_id='keep-run' AND sequence=1").Scan(&streamData); err != nil || streamData != "kept" {
		t.Fatalf("migrated log = %q, err=%v", streamData, err)
	}
}

func TestCaptureRedactsBeforePersistenceAndStreaming(t *testing.T) {
	store := testStore(t, 4096)
	runID, _ := NewRunID()
	if err := store.CreateRun(context.Background(), Run{ID: runID}); err != nil {
		t.Fatal(err)
	}
	capture := NewCapture(store, runID)
	writer := capture.Writer("stdout")
	_, _ = writer.Write([]byte("Authorization: Bearer "))
	_, _ = writer.Write([]byte("abcdef123456\napi_key=secret-value\n"))
	if err := capture.Close(); err != nil {
		t.Fatal(err)
	}
	subscription, err := store.Subscribe(context.Background(), runID, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer subscription.Cancel()
	if len(subscription.Replay) == 0 {
		t.Fatalf("events = %#v", subscription.Replay)
	}
	var output strings.Builder
	for _, event := range subscription.Replay {
		output.WriteString(event.Data)
	}
	got := output.String()
	if strings.Contains(got, "abcdef123456") || strings.Contains(got, "secret-value") || !strings.Contains(got, "[REDACTED]") {
		t.Fatalf("unredacted output: %q", got)
	}
}

func TestStoreEnforcesPerRunOutputLimit(t *testing.T) {
	store := testStore(t, 4)
	runID, _ := NewRunID()
	if err := store.CreateRun(context.Background(), Run{ID: runID}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AppendLog(context.Background(), runID, "stdout", "12345", time.Now()); !errors.Is(err, ErrOutputLimit) {
		t.Fatalf("AppendLog error = %v", err)
	}
	run, err := store.GetRun(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	if !run.Truncated {
		t.Fatal("run should be marked truncated")
	}
}

func TestStoreDisconnectsSlowSubscriberWithoutDroppingPersistedLogs(t *testing.T) {
	store := testStore(t, 1024)
	runID, _ := NewRunID()
	if err := store.CreateRun(context.Background(), Run{ID: runID}); err != nil {
		t.Fatal(err)
	}
	slow, err := store.Subscribe(context.Background(), runID, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Cancel()

	for i := 1; i <= 129; i++ {
		if _, err := store.AppendLog(context.Background(), runID, "stdout", "x", time.Now()); err != nil {
			t.Fatalf("append event %d: %v", i, err)
		}
	}
	for i := 1; i <= 128; i++ {
		event, ok := <-slow.Events
		if !ok || event.Sequence != int64(i) {
			t.Fatalf("slow subscriber event %d = %#v, open=%t", i, event, ok)
		}
	}
	if _, ok := <-slow.Events; ok {
		t.Fatal("slow subscriber should be disconnected after its buffer overflows")
	}

	replay, err := store.Subscribe(context.Background(), runID, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Cancel()
	if len(replay.Replay) != 129 {
		t.Fatalf("persisted replay has %d events, want 129", len(replay.Replay))
	}
}

func TestStoreReplayReportsPrunedSequenceGap(t *testing.T) {
	store := testStore(t, 1024)
	runID, _ := NewRunID()
	if err := store.CreateRun(context.Background(), Run{ID: runID}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := store.AppendLog(context.Background(), runID, "stdout", "x", time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.db.Exec(`DELETE FROM log_events WHERE run_id=? AND sequence < 3`, runID); err != nil {
		t.Fatal(err)
	}

	subscription, err := store.Subscribe(context.Background(), runID, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer subscription.Cancel()
	if !subscription.Gap {
		t.Fatal("replay should report that earlier log sequences were pruned")
	}
	if len(subscription.Replay) != 1 || subscription.Replay[0].Sequence != 3 {
		t.Fatalf("replay after gap = %#v, want sequence 3", subscription.Replay)
	}
}

func TestStoreAppendFailureDoesNotPublishUnpersistedLog(t *testing.T) {
	store := testStore(t, 1024)
	runID, _ := NewRunID()
	if err := store.CreateRun(context.Background(), Run{ID: runID}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`CREATE TRIGGER reject_log BEFORE INSERT ON log_events BEGIN SELECT RAISE(FAIL, 'test failure'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AppendLog(context.Background(), runID, "stdout", "never published", time.Now()); err == nil {
		t.Fatal("AppendLog should report persistence failure")
	}
	run, err := store.GetRun(context.Background(), runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.LogBytes != 0 {
		t.Fatalf("failed append updated log byte count to %d", run.LogBytes)
	}
	subscription, err := store.Subscribe(context.Background(), runID, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer subscription.Cancel()
	if len(subscription.Replay) != 0 {
		t.Fatalf("failed append appeared in replay: %#v", subscription.Replay)
	}
}

func TestOpenStoreReopensCurrentSchema(t *testing.T) {
	cfg := config.DashboardConfig{DatabasePath: filepath.Join(t.TempDir(), "dashboard.sqlite"), Retention: "24h", MaxStorageBytes: 1 << 20, MaxOutputBytes: 1 << 16}
	for range 2 {
		store, err := OpenStore(cfg)
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("close store: %v", err)
		}
	}
}

func TestStoreCloseClosesLiveSubscribers(t *testing.T) {
	store := testStore(t, 4096)
	if err := store.CreateRun(context.Background(), Run{ID: "close-run"}); err != nil {
		t.Fatal(err)
	}
	subscription, err := store.Subscribe(context.Background(), "close-run", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := <-subscription.Events; ok {
		t.Fatal("store close left subscriber channel open")
	}
}

func TestStoreSubscribeReturnsCanceledContextError(t *testing.T) {
	store := testStore(t, 4096)
	if err := store.CreateRun(context.Background(), Run{ID: "cancel-subscription"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := store.Subscribe(ctx, "cancel-subscription", 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("Subscribe with canceled context = %v; want context.Canceled", err)
	}
}

func TestOpenStoreRejectsInvalidConfigurationAndFutureSchema(t *testing.T) {
	base := config.DashboardConfig{DatabasePath: filepath.Join(t.TempDir(), "dashboard.sqlite"), Retention: "24h", MaxStorageBytes: 1024, MaxOutputBytes: 512}
	for _, test := range []struct {
		name string
		edit func(*config.DashboardConfig)
	}{
		{"invalid_retention", func(cfg *config.DashboardConfig) { cfg.Retention = "tomorrow" }},
		{"zero_retention", func(cfg *config.DashboardConfig) { cfg.Retention = "0s" }},
		{"zero_storage", func(cfg *config.DashboardConfig) { cfg.MaxStorageBytes = 0 }},
		{"zero_output", func(cfg *config.DashboardConfig) { cfg.MaxOutputBytes = 0 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := base
			test.edit(&cfg)
			if store, err := OpenStore(cfg); err == nil {
				_ = store.Close()
				t.Fatal("OpenStore accepted invalid configuration")
			}
		})
	}
	path := filepath.Join(t.TempDir(), "future.sqlite")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("PRAGMA user_version=5"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := base
	cfg.DatabasePath = path
	if store, err := OpenStore(cfg); err == nil {
		_ = store.Close()
		t.Fatal("OpenStore accepted a schema newer than version 4")
	}
	blockedParent := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(blockedParent, []byte("file"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg = base
	cfg.DatabasePath = filepath.Join(blockedParent, "dashboard.sqlite")
	if store, err := OpenStore(cfg); err == nil {
		_ = store.Close()
		t.Fatal("OpenStore created a database beneath a regular file")
	}
	corruptPath := filepath.Join(t.TempDir(), "corrupt.sqlite")
	if err := os.WriteFile(corruptPath, []byte("not a SQLite database"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg = base
	cfg.DatabasePath = corruptPath
	if store, err := OpenStore(cfg); err == nil {
		_ = store.Close()
		t.Fatal("OpenStore accepted a non-SQLite database file")
	}
}

func TestStoreSchemaMigrationsRollbackMalformedSchemas(t *testing.T) {
	for _, test := range []struct {
		name    string
		version int
		schema  string
	}{
		{"initial schema", 0, `CREATE TABLE runs (id TEXT);`},
		{"v1 duplicate component table", 1, `CREATE TABLE runs (id TEXT PRIMARY KEY, started_at INTEGER NOT NULL, finished_at INTEGER, repository_url TEXT, commit_sha TEXT, outcome TEXT, publication TEXT, log_bytes INTEGER, truncated INTEGER, capture_error TEXT);
			CREATE TABLE attempts (id INTEGER PRIMARY KEY, run_id TEXT, runner_index INTEGER, runner_type TEXT, attempt INTEGER, started_at INTEGER, finished_at INTEGER, duration_ms INTEGER, outcome TEXT, error TEXT);
			CREATE TABLE component_log_events (id INTEGER PRIMARY KEY, component_id TEXT, component_type TEXT, event_id TEXT, created_at INTEGER, data TEXT, bytes INTEGER);`},
		{"v3 missing component table", 3, `CREATE TABLE runs (id TEXT PRIMARY KEY, started_at INTEGER NOT NULL);`},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "schema.sqlite")
			db, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(test.schema + fmt.Sprintf(" PRAGMA user_version=%d;", test.version)); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			_, err = OpenStore(config.DashboardConfig{DatabasePath: path, Retention: "24h", MaxStorageBytes: 1 << 20, MaxOutputBytes: 1 << 16})
			if err == nil {
				t.Fatal("OpenStore accepted malformed legacy schema")
			}
			db, err = sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			var version int
			if err := db.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != test.version {
				t.Fatalf("schema version after failed migration = %d, err=%v; want %d", version, err, test.version)
			}
		})
	}
}

func TestStoreRejectsMigrationThatWouldDuplicateLegacySchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "broken-v2.sqlite")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`CREATE TABLE runs (
		id TEXT PRIMARY KEY, started_at INTEGER NOT NULL, finished_at INTEGER,
		repository_url TEXT NOT NULL DEFAULT '', commit_sha TEXT NOT NULL DEFAULT '',
		outcome TEXT NOT NULL DEFAULT 'running', publication TEXT NOT NULL DEFAULT 'unknown',
		stages_json TEXT NOT NULL DEFAULT '[]', log_bytes INTEGER NOT NULL DEFAULT 0,
		truncated INTEGER NOT NULL DEFAULT 0, capture_error TEXT NOT NULL DEFAULT ''
	);
	CREATE TABLE attempts (id INTEGER PRIMARY KEY, run_id TEXT, runner_index INTEGER, runner_type TEXT, attempt INTEGER, started_at INTEGER, finished_at INTEGER, duration_ms INTEGER, outcome TEXT, error TEXT);
	CREATE TABLE component_log_events (id INTEGER PRIMARY KEY, component_id TEXT, component_type TEXT, event_id TEXT, created_at INTEGER, data TEXT, bytes INTEGER);
	PRAGMA user_version=2;`)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = OpenStore(config.DashboardConfig{DatabasePath: path, Retention: "24h", MaxStorageBytes: 1 << 20, MaxOutputBytes: 1 << 16})
	if err == nil {
		t.Fatal("OpenStore migrated a v2 database whose stages column already exists")
	}
	db, err = sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var version int
	if err := db.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != 2 {
		t.Fatalf("schema version after rejected migration = %d, err=%v; want rolled-back v2", version, err)
	}
}

func TestOpenStoreMarksInterruptedRunsOnReopen(t *testing.T) {
	cfg := config.DashboardConfig{DatabasePath: filepath.Join(t.TempDir(), "dashboard.sqlite"), Retention: "24h", MaxStorageBytes: 1 << 20, MaxOutputBytes: 1 << 16}
	store, err := OpenStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CreateRun(context.Background(), Run{ID: "unfinished"}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = OpenStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	run, err := store.GetRun(context.Background(), "unfinished")
	if err != nil {
		t.Fatal(err)
	}
	if run.Outcome != "interrupted" || run.FinishedAt.IsZero() {
		t.Fatalf("reopened unfinished run = %+v; want interrupted with finish time", run)
	}
}

func TestCaptureFlushesLargePartialLinesAndReportsBackpressure(t *testing.T) {
	store := testStore(t, 1<<20)
	if err := store.CreateRun(context.Background(), Run{ID: "large-capture"}); err != nil {
		t.Fatal(err)
	}
	capture := NewCapture(store, "large-capture")
	data := strings.Repeat("x", (64<<10)+17)
	if n, err := capture.Writer("stdout").Write([]byte(data)); err != nil || n != len(data) {
		t.Fatalf("large capture write = %d, %v; want %d bytes accepted", n, err, len(data))
	}
	if err := capture.Close(); err != nil {
		t.Fatal(err)
	}
	if got := capture.ErrorText(); got != "" {
		t.Fatalf("successful capture error text = %q; want empty", got)
	}
	subscription, err := store.Subscribe(context.Background(), "large-capture", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer subscription.Cancel()
	if len(subscription.Replay) != 2 || len(subscription.Replay[0].Data) != 64<<10 || len(subscription.Replay[1].Data) != 17 {
		t.Fatalf("large partial line chunks = %+v; want bounded 64KiB plus remainder", subscription.Replay)
	}
	if (*Capture)(nil).ErrorText() != "" {
		t.Fatal("nil capture reported an error")
	}
	backpressured := &Capture{queue: make(chan LogEvent, 1)}
	backpressured.queue <- LogEvent{}
	writer := &CaptureWriter{capture: backpressured, stream: "stdout"}
	if _, err := writer.Write([]byte("dropped\n")); err != nil {
		t.Fatalf("backpressured writer returned a write error: %v", err)
	}
	if got := backpressured.ErrorText(); got != ErrCaptureBackpressure.Error() {
		t.Fatalf("backpressure error text = %q; want %q", got, ErrCaptureBackpressure.Error())
	}
}

func TestStoreCleanupAppliesRetentionToRunsAndComponentLogs(t *testing.T) {
	store := testStore(t, 4096)
	ctx := context.Background()
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	for _, run := range []Run{
		{ID: "expired", StartedAt: now.Add(-72 * time.Hour)},
		{ID: "recent", StartedAt: now.Add(-time.Hour)},
		{ID: "running", StartedAt: now.Add(-72 * time.Hour)},
	} {
		if err := store.CreateRun(ctx, run); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.FinishRun(ctx, "expired", "succeeded", "published", "", now.Add(-48*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := store.FinishRun(ctx, "recent", "succeeded", "published", "", now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AppendComponentLog(ctx, "comp", "worker", "old", `{}`, now.Add(-48*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AppendComponentLog(ctx, "comp", "worker", "new", `{}`, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := store.Cleanup(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetRun(ctx, "expired"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expired run lookup = %v, want ErrNotFound", err)
	}
	for _, id := range []string{"recent", "running"} {
		if _, err := store.GetRun(ctx, id); err != nil {
			t.Errorf("retained run %q lookup = %v", id, err)
		}
	}
	logs, err := store.ListComponentLogs(ctx, "comp", 0, 10)
	if err != nil || len(logs) != 1 || logs[0].Data != `{}` {
		t.Fatalf("retained component logs = %+v, err=%v; want only recent entry", logs, err)
	}
	var eventID string
	if err := store.db.QueryRow(`SELECT event_id FROM component_log_events`).Scan(&eventID); err != nil || eventID != "new" {
		t.Fatalf("retained component event id = %q, err=%v", eventID, err)
	}
}

func TestStoreComponentLogRetentionAndStorageLimits(t *testing.T) {
	store := testStore(t, 5)
	store.maxStorageBytes = 5
	ctx := context.Background()
	for _, item := range []struct{ id, data string }{{"a", "123"}, {"a", "456"}} {
		if _, err := store.AppendPipelineComponentLog(ctx, "p", item.id, "worker", "", item.data, time.Unix(1, 0)); err != nil {
			t.Fatal(err)
		}
	}
	logs, err := store.ListComponentLogs(ctx, "a", 0, 10)
	if err != nil || len(logs) != 1 || logs[0].Data != "456" {
		t.Fatalf("per-component retained logs = %+v, err=%v; want newest record only", logs, err)
	}
	if _, err := store.AppendPipelineComponentLog(ctx, "p", "b", "worker", "", "123", time.Unix(2, 0)); err != nil {
		t.Fatalf("append beyond global log budget should prune oldest record: %v", err)
	}
	if _, err := store.AppendPipelineComponentLog(ctx, "p", "a", "worker", "", "123456", time.Unix(3, 0)); !errors.Is(err, ErrOutputLimit) {
		t.Fatalf("append beyond per-component output limit = %v, want ErrOutputLimit", err)
	}
	if _, err := store.ListComponentLogs(ctx, "a", 0, 10); err != nil {
		t.Fatal(err)
	}
	if logs, err := store.ListComponentLogs(ctx, "a", 0, 10); err != nil || len(logs) != 0 {
		t.Fatalf("globally pruned component logs = %+v, err=%v; want none", logs, err)
	}
	if _, err := store.AppendPipelineComponentLog(ctx, "p", "", "worker", "", "x", time.Now()); err == nil {
		t.Fatal("append with empty component ID succeeded")
	}
	if err := store.CreateRun(ctx, Run{ID: "fills-budget"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AppendLog(ctx, "fills-budget", "stdout", "12345", time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AppendPipelineComponentLog(ctx, "p", "c", "worker", "", "x", time.Now()); !errors.Is(err, ErrStorageLimit) {
		t.Fatalf("component append with no prunable storage = %v; want ErrStorageLimit", err)
	}
}

func TestStoreComponentAppendFailureIsReturnedWithoutPersistence(t *testing.T) {
	store := testStore(t, 4096)
	if _, err := store.db.Exec(`CREATE TRIGGER reject_component BEFORE INSERT ON component_log_events BEGIN SELECT RAISE(FAIL, 'test failure'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AppendComponentLog(context.Background(), "component", "worker", "", `{}`, time.Now()); err == nil {
		t.Fatal("component append hid a persistence failure")
	}
	components, err := store.ListLogComponents(context.Background())
	if err != nil || len(components) != 0 {
		t.Fatalf("component logs after failed append = %+v, err=%v", components, err)
	}
}

func TestStoreRunStorageLimitMarksTruncationWithoutPublishing(t *testing.T) {
	store := testStore(t, 16)
	store.maxStorageBytes = 5
	ctx := context.Background()
	for _, id := range []string{"first", "second"} {
		if err := store.CreateRun(ctx, Run{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.AppendLog(ctx, "first", "stdout", "12345", time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AppendLog(ctx, "second", "stdout", "x", time.Now()); !errors.Is(err, ErrStorageLimit) {
		t.Fatalf("append beyond storage limit = %v, want ErrStorageLimit", err)
	}
	run, err := store.GetRun(ctx, "second")
	if err != nil || !run.Truncated || run.LogBytes != 0 {
		t.Fatalf("storage-rejected run = %+v, err=%v; want truncated with no bytes", run, err)
	}
	subscription, err := store.Subscribe(ctx, "second", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer subscription.Cancel()
	if len(subscription.Replay) != 0 {
		t.Fatalf("storage-rejected log entered replay: %+v", subscription.Replay)
	}
}

func TestStoreSavesAttemptsInRunnerOrder(t *testing.T) {
	store := testStore(t, 4096)
	ctx := context.Background()
	if err := store.CreateRun(ctx, Run{ID: "attempts"}); err != nil {
		t.Fatal(err)
	}
	for _, attempt := range []Attempt{
		{RunnerIndex: 1, RunnerType: "second", Number: 1, StartedAt: time.Unix(2, 0), Outcome: "succeeded"},
		{RunnerIndex: 0, RunnerType: "first", Number: 2, StartedAt: time.Unix(3, 0), FinishedAt: time.Unix(4, 0), Outcome: "failed", Error: "retry"},
		{RunnerIndex: 0, RunnerType: "first", Number: 1, StartedAt: time.Unix(1, 0), Outcome: "failed"},
	} {
		if err := store.SaveAttempt(ctx, "attempts", attempt); err != nil {
			t.Fatal(err)
		}
	}
	run, err := store.GetRun(ctx, "attempts")
	if err != nil {
		t.Fatal(err)
	}
	if len(run.Attempts) != 3 || run.Attempts[0].RunnerIndex != 0 || run.Attempts[0].Number != 1 || run.Attempts[1].Number != 2 || run.Attempts[1].FinishedAt.IsZero() || run.Attempts[2].RunnerIndex != 1 || !run.Attempts[2].FinishedAt.IsZero() {
		t.Fatalf("saved attempt order and timestamps = %+v", run.Attempts)
	}
	if err := store.FinishRun(ctx, "missing", "failed", "unknown", "", time.Now()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("FinishRun on missing id = %v, want ErrNotFound", err)
	}
}

func TestStoreCleanupPrunesToDiskBudget(t *testing.T) {
	store := testStore(t, 4096)
	ctx := context.Background()
	now := time.Now().UTC()
	for _, id := range []string{"old-completed", "new-completed", "active"} {
		if err := store.CreateRun(ctx, Run{ID: id}); err != nil {
			t.Fatal(err)
		}
		if err := store.SaveAttempt(ctx, id, Attempt{RunnerType: "worker", StartedAt: now, Outcome: "succeeded"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.FinishRun(ctx, "old-completed", "succeeded", "published", "", now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := store.FinishRun(ctx, "new-completed", "succeeded", "published", "", now); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AppendComponentLog(ctx, "component", "worker", "", strings.Repeat("x", 256), now); err != nil {
		t.Fatal(err)
	}
	store.maxStorageBytes = 1
	if err := store.Cleanup(ctx, now); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetRun(ctx, "old-completed"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("old completed run after budget pruning = %v", err)
	}
	if _, err := store.GetRun(ctx, "new-completed"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("new completed run after budget pruning = %v", err)
	}
	if _, err := store.GetRun(ctx, "active"); err != nil {
		t.Fatalf("active run after budget pruning = %v", err)
	}
	components, err := store.ListLogComponents(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(components) != 0 {
		t.Fatalf("Cleanup returned nil with a 1-byte storage budget but retained component logs: %+v", components)
	}
}

func TestStoreCleanupPrunesComponentLogsUntilWithinBudget(t *testing.T) {
	store := testStore(t, 1<<20)
	ctx := context.Background()
	now := time.Now().UTC()
	if err := store.CreateRun(ctx, Run{ID: "active"}); err != nil {
		t.Fatal(err)
	}
	const logs = 200
	var newest int64
	for i := range logs {
		event, err := store.AppendComponentLog(ctx, "component", "worker", "", strings.Repeat("x", 1024), now.Add(time.Duration(i)))
		if err != nil {
			t.Fatal(err)
		}
		newest = event.Sequence
	}
	if _, err := store.db.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
		t.Fatal(err)
	}
	full, err := store.diskBytes()
	if err != nil {
		t.Fatal(err)
	}
	store.maxStorageBytes = full - 100<<10
	if err := store.Cleanup(ctx, now); err != nil {
		t.Fatal(err)
	}
	size, err := store.diskBytes()
	if err != nil {
		t.Fatal(err)
	}
	if size > store.maxStorageBytes {
		t.Fatalf("disk size after cleanup = %d, budget %d", size, store.maxStorageBytes)
	}
	events, err := store.ListComponentLogs(ctx, "component", 0, logs)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) == 0 || len(events) == logs || events[len(events)-1].Sequence != newest {
		t.Fatalf("retained component logs = %d, want only the newest ones", len(events))
	}
	if _, err := store.GetRun(ctx, "active"); err != nil {
		t.Fatalf("active run after budget pruning = %v", err)
	}
}

func TestCaptureContextAndPersistenceError(t *testing.T) {
	store := testStore(t, 4096)
	capture := NewCapture(store, "missing-run")
	ctx := WithCapture(context.Background(), capture)
	if CaptureFromContext(ctx) != capture || CaptureFromContext(context.Background()) != nil {
		t.Fatal("capture context did not preserve or distinguish capture values")
	}
	if got := (*Capture)(nil).ErrorText(); got != "" {
		t.Fatalf("nil capture error text = %q, want empty", got)
	}
	_, _ = capture.Writer("stderr").Write([]byte("write fails at persistence\n"))
	if err := capture.Close(); err == nil {
		t.Fatal("capture Close succeeded after its run was missing")
	}
	if got := capture.ErrorText(); !strings.Contains(got, ErrNotFound.Error()) {
		t.Fatalf("capture error text = %q, want persistence failure", got)
	}
}
