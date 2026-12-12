package main

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"testing"
)

func TestGitBuildSourceSnapshotsBranchRevisions(t *testing.T) {
	remoteDir := t.TempDir()
	initBareRepo(t, remoteDir)
	workDir := t.TempDir()
	initWorkRepo(t, workDir)
	writeCommit := func(value string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(workDir, "function.ts"), []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
		mustRunGit(t, workDir, "add", ".")
		mustRunGit(t, workDir, "commit", "-m", "update function", gitAuthorArg)
		mustRunGit(t, workDir, "push", "origin", gitBranch)
	}
	remoteURL := (&url.URL{Scheme: "file", Path: remoteDir}).String()
	mustRunGit(t, workDir, "remote", "add", "origin", remoteURL)
	writeCommit("first")

	provider, err := NewBuildSource(&GitBuildSourceConfig{
		RepositoryPath: filepath.Join(t.TempDir(), "checkout"),
		RemoteURL:      remoteURL,
		Branch:         gitBranch,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = provider.Close() }()
	buildSource := provider.(*GitBuildSource)
	snapshot := func() (string, string) {
		t.Helper()
		destination := t.TempDir()
		result, err := buildSource.Snapshot(context.Background(), destination)
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(destination, "function.ts")) // #nosec G304 -- destination is created under t.TempDir.
		if err != nil {
			t.Fatal(err)
		}
		return result.Revision, string(data)
	}
	firstRevision, firstContent := snapshot()
	if len(firstRevision) != 40 {
		t.Fatalf("Git snapshot revision = %q, want full commit hash", firstRevision)
	}
	if firstContent != "first" {
		t.Fatalf("initial snapshot content = %q, want first", firstContent)
	}
	replayRevision, replayContent := snapshot()
	if replayRevision != firstRevision || replayContent != firstContent {
		t.Fatalf("unchanged branch snapshot = (%q, %q), want (%q, %q)", replayRevision, replayContent, firstRevision, firstContent)
	}
	writeCommit("second")
	updatedRevision, updatedContent := snapshot()
	if updatedRevision == firstRevision || updatedContent != "second" {
		t.Fatalf("updated branch snapshot = (%q, %q), want a new revision and second", updatedRevision, updatedContent)
	}
}
