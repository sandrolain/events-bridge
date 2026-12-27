package dashboard

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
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
