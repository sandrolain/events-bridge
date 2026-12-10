package dashboard

import (
	"context"
	"errors"
	"path/filepath"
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
	if err := store.CreateRun(context.Background(), Run{ID: runID, StartedAt: started, RepositoryURL: "https://example.test/repo", Commit: "abc123"}); err != nil {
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
	if run.Outcome != "succeeded" || run.LogBytes != int64(len("ready\n")) {
		t.Fatalf("run = %#v", run)
	}
	page, err := store.ListRuns(context.Background(), 25, 0)
	if err != nil {
		t.Fatal(err)
	}
	if page.Total != 1 || len(page.Runs) != 1 {
		t.Fatalf("page = %#v", page)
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
