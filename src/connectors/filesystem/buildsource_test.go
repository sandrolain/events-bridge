package main

import (
	"context"
	"os"
	"path/filepath"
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
