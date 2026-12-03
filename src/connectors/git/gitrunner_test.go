package main

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/workspace"
)

func TestGitRunnerImportsAllowedReference(t *testing.T) {
	repositoryPath := t.TempDir()
	repo, err := git.PlainInit(repositoryPath, false)
	if err != nil {
		t.Fatal(err)
	}
	buildPath := filepath.Join(repositoryPath, "build.sh")
	if err := os.WriteFile(buildPath, []byte("#!/bin/sh\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// #nosec G302 -- executable mode is required to verify imported Git file permissions.
	if err := os.Chmod(buildPath, 0o700); err != nil {
		t.Fatal(err)
	}
	worktree, err := repo.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := worktree.Add("build.sh"); err != nil {
		t.Fatal(err)
	}
	commit, err := worktree.Commit("fixture", &git.CommitOptions{Author: &object.Signature{Name: "test", Email: "test@example.invalid", When: time.Now()}})
	if err != nil {
		t.Fatal(err)
	}
	repositoryURL := (&url.URL{Scheme: "file", Path: repositoryPath}).String()
	runner, err := NewRunner(&GitRunnerConfig{URIPath: "repository", AllowedRepositories: []string{repositoryURL}, Destination: "source"})
	if err != nil {
		t.Fatal(err)
	}
	w, err := workspace.NewGitSnapshot(context.Background(), t.TempDir(), "base", repositoryPath, commit.String(), workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}, MaxWrite: 1024}, 1024, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	input := message.NewRunnerMessage(testutil.NewAdapter(nil, map[string]string{"repository": repositoryURL + "?ref=" + commit.String()}))
	input.SetWorkspace(w)
	if err := runner.Process(context.Background(), message.NewRunnerInput(input)); err != nil {
		t.Fatal(err)
	}
	data, err := w.ReadFile("source/build.sh")
	if err != nil || string(data) != "#!/bin/sh\n" {
		t.Fatalf("imported content = %q, err=%v", data, err)
	}
	metadata, err := input.GetMetadata()
	if err != nil || metadata["git.import.commit"] != commit.String() {
		t.Fatalf("import metadata = %v, err=%v", metadata, err)
	}
	if got := w.Ref(); got.RepositoryID != "base" || got.Commit != commit.String() {
		t.Fatalf("patch base ref changed after import: %+v", got)
	}
	patch, _, err := w.Patch(context.Background(), 1024)
	if err != nil || !strings.Contains(string(patch), "source/build.sh") {
		t.Fatalf("patch after import = %q, err=%v", patch, err)
	}
}

func TestGitRunnerRejectsRepositoryBeforeClone(t *testing.T) {
	runner, err := NewRunner(&GitRunnerConfig{URIPath: "repository", AllowedRepositories: []string{"https://example.invalid/team/repo.git"}})
	if err != nil {
		t.Fatal(err)
	}
	input := message.NewRunnerMessage(testutil.NewAdapter(nil, map[string]string{"repository": "https://example.invalid/other/repo.git"}))
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	input.SetWorkspace(w)
	if err := runner.Process(context.Background(), message.NewRunnerInput(input)); err == nil {
		t.Fatal("Process() succeeded for a repository outside the allowlist")
	}
}

func TestGitRunnerResolvesBranch(t *testing.T) {
	repositoryPath := t.TempDir()
	repo, err := git.PlainInit(repositoryPath, false)
	if err != nil {
		t.Fatal(err)
	}
	worktree, err := repo.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repositoryPath, "branch.txt"), []byte("feature"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := worktree.Add("branch.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := worktree.Commit("feature", &git.CommitOptions{Author: &object.Signature{Name: "test", Email: "test@example.invalid", When: time.Now()}}); err != nil {
		t.Fatal(err)
	}
	branch := plumbing.NewBranchReferenceName("feature")
	if err := worktree.Checkout(&git.CheckoutOptions{Branch: branch, Create: true}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repositoryPath, "branch.txt"), []byte("updated feature"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := worktree.Add("branch.txt"); err != nil {
		t.Fatal(err)
	}
	commit, err := worktree.Commit("updated feature", &git.CommitOptions{Author: &object.Signature{Name: "test", Email: "test@example.invalid", When: time.Now()}})
	if err != nil {
		t.Fatal(err)
	}
	repositoryURL := (&url.URL{Scheme: "file", Path: repositoryPath}).String()
	runner, err := NewRunner(&GitRunnerConfig{URIPath: "repository", AllowedRepositories: []string{repositoryURL}})
	if err != nil {
		t.Fatal(err)
	}
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}, MaxWrite: 1024}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	input := message.NewRunnerMessage(testutil.NewAdapter(nil, map[string]string{"repository": repositoryURL + "?ref=feature"}))
	input.SetWorkspace(w)
	if err := runner.Process(context.Background(), message.NewRunnerInput(input)); err != nil {
		t.Fatal(err)
	}
	data, err := w.ReadFile("branch.txt")
	if err != nil || string(data) != "updated feature" {
		t.Fatalf("branch file = %q, err=%v", data, err)
	}
	metadata, _ := input.GetMetadata()
	if metadata["git.import.commit"] != commit.String() {
		t.Fatalf("resolved commit = %q, want %s", metadata["git.import.commit"], commit)
	}
}

func TestGitReferenceMappingUsesConfiguredSource(t *testing.T) {
	metadataURI := "https://example.invalid/team/meta.git?ref=release"
	payloadURI := "https://example.invalid/team/payload.git?ref=main"
	runner := &GitRunner{cfg: &GitRunnerConfig{ReferenceFrom: "metadata", URIPath: "repository"}}
	got, err := runner.resolveReference(map[string]string{"repository": metadataURI}, []byte(`{"repository":"`+payloadURI+`"}`))
	if err != nil || got.repository != "https://example.invalid/team/meta.git" || got.ref != "release" {
		t.Fatalf("metadata mapping = %+v, err=%v", got, err)
	}
	runner.cfg.ReferenceFrom = "payload"
	runner.cfg.URIPath = "git.repository"
	got, err = runner.resolveReference(map[string]string{"repository": metadataURI}, []byte(`{"git":{"repository":"`+payloadURI+`"}}`))
	if err != nil || got.repository != "https://example.invalid/team/payload.git" || got.ref != "main" {
		t.Fatalf("payload mapping = %+v, err=%v", got, err)
	}
}

func TestGitRepositoryURLProtection(t *testing.T) {
	for _, value := range []string{"https://example.invalid/team/repo.git", "ssh://git@example.invalid/team/repo.git", "file:///tmp/repo"} {
		if _, err := canonicalRepository(value); err != nil {
			t.Errorf("canonicalRepository(%q): %v", value, err)
		}
	}
	for _, value := range []string{"https://user:pass@example.invalid/team/repo.git", "https://example.invalid/team/repo.git?x=1", "ftp://example.invalid/team/repo.git"} {
		if _, err := canonicalRepository(value); err == nil {
			t.Errorf("canonicalRepository(%q) succeeded", value)
		}
	}
	got, err := protectedGitURL("https://example.invalid/team/repo.git")
	if err != nil || !strings.HasPrefix(got, "eb-https://") {
		t.Fatalf("protected Git URL = %q, err=%v", got, err)
	}
}
