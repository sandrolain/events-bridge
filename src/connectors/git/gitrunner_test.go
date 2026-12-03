package main

import (
	"context"
	"net/http"
	"net/http/httptest"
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
	called := false
	gitRunner := runner.(*GitRunner)
	gitRunner.cloneRepository = func(_ context.Context, _ string, _ *git.CloneOptions) (*git.Repository, error) {
		called = true
		return nil, nil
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
	if called {
		t.Fatal("clone transport was called for a rejected repository")
	}
}

func TestGitRunnerUsesValidatedCanonicalEndpoint(t *testing.T) {
	repositoryPath := t.TempDir()
	repo, err := git.PlainInit(repositoryPath, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repositoryPath, "from-fixture.txt"), []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	worktree, err := repo.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := worktree.Add("from-fixture.txt"); err != nil {
		t.Fatal(err)
	}
	commit, err := worktree.Commit("fixture", &git.CommitOptions{Author: &object.Signature{Name: "test", Email: "test@example.invalid", When: time.Now()}})
	if err != nil {
		t.Fatal(err)
	}
	requested := "https://EXAMPLE.INVALID:8443/team/../repo.git?ref=" + commit.String()
	canonical := "https://example.invalid:8443/repo.git"
	var endpoint string
	runner := &GitRunner{
		cfg: &GitRunnerConfig{ReferenceFrom: "metadata", URIPath: "repository", AllowedRepositories: []string{canonical}, MaxBytes: 1024},
		cloneRepository: func(_ context.Context, _ string, options *git.CloneOptions) (*git.Repository, error) {
			endpoint = options.URL
			return repo, nil
		},
	}
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	input := message.NewRunnerMessage(testutil.NewAdapter(nil, map[string]string{"repository": requested}))
	input.SetWorkspace(w)
	if err := runner.Process(context.Background(), message.NewRunnerInput(input)); err != nil {
		t.Fatal(err)
	}
	if endpoint != "eb-https://example.invalid:8443/repo.git" {
		t.Fatalf("clone endpoint = %q; want canonical allowed endpoint", endpoint)
	}
	if got, err := w.ReadFile("from-fixture.txt"); err != nil || string(got) != "fixture" {
		t.Fatalf("imported file = %q, err=%v", got, err)
	}
}

func TestGitRunnerRejectsHTTPRedirect(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/redirected", http.StatusFound)
	}))
	defer server.Close()
	runner, err := NewRunner(&GitRunnerConfig{URIPath: "repository", AllowedRepositories: []string{server.URL + "/repo.git"}})
	if err != nil {
		t.Fatal(err)
	}
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	input := message.NewRunnerMessage(testutil.NewAdapter(nil, map[string]string{"repository": server.URL + "/repo.git"}))
	input.SetWorkspace(w)
	err = runner.Process(context.Background(), message.NewRunnerInput(input))
	if err == nil || !strings.Contains(err.Error(), "redirects are not allowed") {
		t.Fatalf("Process() error = %v; want redirect rejection", err)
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
