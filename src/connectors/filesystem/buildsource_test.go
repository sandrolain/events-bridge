package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFilesystemBuildSourceReturnsImmutableSnapshots(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "handler.ts"), []byte("first"), 0o600); err != nil {
		t.Fatal(err)
	}
	provider, err := NewBuildSource(&FilesystemBuildSourceConfig{Path: root})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = provider.Close() }()
	firstDestination := t.TempDir()
	first, err := provider.Snapshot(context.Background(), firstDestination)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "handler.ts"), []byte("after restart"), 0o600); err != nil {
		t.Fatal(err)
	}
	oldContent, err := os.ReadFile(filepath.Join(first.Directory, "handler.ts"))
	if err != nil || string(oldContent) != "first" {
		t.Fatalf("existing snapshot content = %q, err=%v", oldContent, err)
	}
	secondDestination := t.TempDir()
	second, err := provider.Snapshot(context.Background(), secondDestination)
	if err != nil {
		t.Fatal(err)
	}
	newContent, err := os.ReadFile(filepath.Join(second.Directory, "handler.ts"))
	if err != nil || string(newContent) != "after restart" {
		t.Fatalf("new snapshot content = %q, err=%v", newContent, err)
	}
	if first.Revision == second.Revision {
		t.Fatalf("changed source kept revision %q", first.Revision)
	}
}

func TestFilesystemBuildSourceRejectsUnsafePathsAndSnapshots(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "file")
	if err := os.WriteFile(file, []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "linked")
	if err := os.Symlink(root, link); err != nil {
		t.Fatal(err)
	}
	unclean := root + string(os.PathSeparator) + ".." + string(os.PathSeparator) + filepath.Base(root)
	for _, path := range []string{"relative", unclean, file, link} {
		if _, err := NewBuildSource(&FilesystemBuildSourceConfig{Path: path}); err == nil {
			t.Errorf("NewBuildSource(%q) succeeded; want path validation error", path)
		}
	}

	provider, err := NewBuildSource(&FilesystemBuildSourceConfig{Path: root})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Snapshot(context.Background(), root); err == nil || !strings.Contains(err.Error(), "must not overlap") {
		t.Fatalf("Snapshot into source root error = %v; want overlap rejection", err)
	}
	if _, err := provider.Snapshot(context.Background(), filepath.Join(root, "child")); err == nil || !strings.Contains(err.Error(), "must not overlap") {
		t.Fatalf("Snapshot into source child error = %v; want overlap rejection", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := provider.Snapshot(canceled, t.TempDir()); !errors.Is(err, context.Canceled) {
		t.Fatalf("Snapshot with canceled context error = %v; want context.Canceled", err)
	}
}
