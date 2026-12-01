package workspace

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestWorkspacePolicyBoundsAccessAndClosesAttemptDirectory(t *testing.T) {
	var events []AuditEvent
	w, err := NewTemp(t.TempDir(), Policy{
		ReadPaths:  []string{"input"},
		WritePaths: []string{"output"},
		MaxRead:    4,
		MaxWrite:   8,
	}, func(event AuditEvent) { events = append(events, event) })
	if err != nil {
		t.Fatal(err)
	}
	dir := w.Dir()
	if err := w.WriteFile("output/nested/result.txt", []byte("done")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.ReadFile("output/nested/result.txt"); !errors.Is(err, ErrDenied) {
		t.Fatalf("read outside allowlist = %v, want ErrDenied", err)
	}
	if err := w.WriteFile("../escape", []byte("x")); !errors.Is(err, ErrDenied) {
		t.Fatalf("traversal write = %v, want ErrDenied", err)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(dir), "escape")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("outside file stat = %v, want not-exist", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("workspace directory stat = %v, want not-exist", err)
	}
	if len(events) != 3 || events[1].Err == nil || events[2].Err == nil {
		t.Fatalf("audit events = %#v", events)
	}
}

func TestWorkspaceReadAndWriteLimits(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{
		ReadPaths:  []string{"input.txt"},
		WritePaths: []string{"output.txt"},
		MaxRead:    3,
		MaxWrite:   3,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := os.WriteFile(filepath.Join(w.Dir(), "input.txt"), []byte("four"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := w.ReadFile("input.txt"); err == nil {
		t.Fatal("oversized read succeeded")
	}
	if err := w.WriteFile("output.txt", []byte("four")); err == nil {
		t.Fatal("oversized write succeeded")
	}
}
