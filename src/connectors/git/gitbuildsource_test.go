package main

import (
	"context"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestValidateGitBuildSourceSubDir(t *testing.T) {
	tests := []struct {
		name string
		path string
		want bool
	}{
		{name: "empty root", path: ""}, {name: "dot root", path: "."},
		{name: "nested", path: "functions/example"},
		{name: "absolute", path: "/functions", want: true},
		{name: "Windows absolute", path: "C:/functions", want: true},
		{name: "parent", path: "functions/../example", want: true},
		{name: "unclean", path: "functions//example", want: true},
		{name: "backslash", path: `functions\\example`, want: true},
		{name: "git segment", path: "functions/.git/src", want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateBuildSourceSubDir(test.path)
			if (err != nil) != test.want {
				t.Fatalf("validateBuildSourceSubDir(%q) error = %v, want error %v", test.path, err, test.want)
			}
		})
	}
}

func TestGitBuildSourceRejectsCanceledAndNonemptySnapshotRequests(t *testing.T) {
	repositoryPath := filepath.Join(t.TempDir(), "checkout")
	remoteURL := (&url.URL{Scheme: "file", Path: filepath.Join(t.TempDir(), "remote.git")}).String()
	provider, err := NewBuildSource(&GitBuildSourceConfig{RepositoryPath: repositoryPath, RemoteURL: remoteURL, Branch: gitBranch})
	if err != nil {
		t.Fatal(err)
	}
	source := provider.(*GitBuildSource)
	destination := t.TempDir()
	if err := os.WriteFile(filepath.Join(destination, "existing"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Snapshot(context.Background(), destination); err == nil || !strings.Contains(err.Error(), "destination must be empty") {
		t.Fatalf("Snapshot(nonempty) error = %v; want empty-destination validation", err)
	}
	if _, err := os.Stat(repositoryPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("repository path after rejected destination = %v; want no clone", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := source.Snapshot(canceled, t.TempDir()); !errors.Is(err, context.Canceled) {
		t.Fatalf("Snapshot(canceled) error = %v; want context.Canceled", err)
	}
}

func TestGitBuildSourceSubDirSnapshotAndLimits(t *testing.T) {
	remoteDir := t.TempDir()
	initBareRepo(t, remoteDir)
	workDir := t.TempDir()
	initWorkRepo(t, workDir)
	remoteURL := (&url.URL{Scheme: "file", Path: remoteDir}).String()
	mustRunGit(t, workDir, "remote", "add", "origin", remoteURL)
	for file, content := range map[string]string{
		"functions/nested/index.ts": "nested",
		"functions/nested/extra.ts": "extra",
		"other.ts":                  "outside",
	} {
		fullPath := filepath.Join(workDir, filepath.FromSlash(file))
		if err := os.MkdirAll(filepath.Dir(fullPath), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(fullPath, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	mustRunGit(t, workDir, "add", ".")
	mustRunGit(t, workDir, "commit", "-m", "seed", gitAuthorArg)
	mustRunGit(t, workDir, "push", "origin", gitBranch)

	newSource := func(subdir string, maxFiles int, maxBytes int64) *GitBuildSource {
		t.Helper()
		provider, err := NewBuildSource(&GitBuildSourceConfig{RepositoryPath: filepath.Join(t.TempDir(), "checkout"), RemoteURL: remoteURL, Branch: gitBranch, SubDir: subdir, MaxFiles: maxFiles, MaxBytes: maxBytes})
		if err != nil {
			t.Fatal(err)
		}
		return provider.(*GitBuildSource)
	}
	check := func(subdir string, maxFiles int, maxBytes int64, wantErr string) {
		t.Helper()
		dst := t.TempDir()
		_, err := newSource(subdir, maxFiles, maxBytes).Snapshot(context.Background(), dst)
		if wantErr != "" {
			if err == nil || !strings.Contains(err.Error(), wantErr) {
				t.Fatalf("snapshot error = %v, want containing %q", err, wantErr)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(dst, "index.ts")) // #nosec G304 -- path inside the test temp directory.
		if err != nil || string(data) != "nested" {
			t.Fatalf("subtree root file = %q, err = %v", data, err)
		}
		if _, err := os.Stat(filepath.Join(dst, "functions")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("snapshot contains source prefix: stat error = %v", err)
		}
	}
	check("functions/nested", 2, 1024, "")
	check("missing", 2, 1024, "missing or is not a directory")
	check("other.ts", 2, 1024, "missing or is not a directory")
	check("functions/nested", 1, 1024, "exceeds 1 files")
	check("functions/nested", 2, 10, "exceeds 10 bytes")
}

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
