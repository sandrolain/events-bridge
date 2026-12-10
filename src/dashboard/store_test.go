package dashboard

import (
	"context"
	"database/sql"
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
			if schemaVersion != 3 {
				t.Fatalf("schema version = %d, want 3", schemaVersion)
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
