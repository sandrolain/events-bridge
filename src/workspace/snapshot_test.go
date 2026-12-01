package workspace

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing/object"
)

func TestGitSnapshotMaterializesExactCommitAndBuildsBoundedPatch(t *testing.T) {
	repositoryPath := t.TempDir()
	repo, err := git.PlainInit(repositoryPath, false)
	if err != nil {
		t.Fatal(err)
	}
	worktree, err := repo.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	writeRepoFile(t, repositoryPath, "src/input.txt", "before\n")
	baseCommit := commitRepo(t, worktree, "snapshot base")
	writeRepoFile(t, repositoryPath, "src/input.txt", "advanced\n")
	_ = commitRepo(t, worktree, "advance branch")

	policy := Policy{ReadPaths: []string{"."}, WritePaths: []string{"src"}, MaxRead: 128, MaxWrite: 128}
	w, err := NewGitSnapshot(context.Background(), t.TempDir(), "events", repositoryPath, baseCommit, policy, 1024, nil)
	if err != nil {
		t.Fatal(err)
	}
	workspaceDir, patchDir := w.Dir(), w.patchDir
	defer w.Close()

	got, err := w.ReadFile("src/input.txt")
	if err != nil || string(got) != "before\n" {
		t.Fatalf("ReadFile() = %q, %v; want base commit contents", got, err)
	}
	if ref := w.Ref(); ref.RepositoryID != "events" || ref.Commit != baseCommit {
		t.Fatalf("SnapshotRef = %+v; want configured repository and exact commit", ref)
	}
	if err := w.WriteFile("src/input.txt", []byte("after\n")); err != nil {
		t.Fatal(err)
	}
	patch, digest, err := w.Patch(context.Background(), 1024)
	if err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{"diff --git a/src/input.txt b/src/input.txt", "-before", "+after"} {
		if !strings.Contains(string(patch), token) {
			t.Errorf("patch missing %q: %s", token, patch)
		}
	}
	if len(digest) != 64 {
		t.Fatalf("patch digest length = %d; want SHA-256", len(digest))
	}
	secondPatch, secondDigest, err := w.Patch(context.Background(), 1024)
	if err != nil || string(secondPatch) != string(patch) || secondDigest != digest {
		t.Fatalf("repeated Patch() = %q, %q, %v; want stable result", secondPatch, secondDigest, err)
	}
	if _, _, err := w.Patch(context.Background(), 1); err == nil {
		t.Fatal("Patch() ignored a smaller output bound")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{workspaceDir, patchDir} {
		if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("workspace path still exists after close: %s (%v)", dir, err)
		}
	}
}

func TestGitSnapshotRejectsUnsupportedEntriesAndOversize(t *testing.T) {
	t.Run("symlink", func(t *testing.T) {
		repositoryPath, commit := newSnapshotRepo(t, func(repoPath string) {
			if err := os.WriteFile(filepath.Join(repoPath, "target.txt"), []byte("target"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("target.txt", filepath.Join(repoPath, "link.txt")); err != nil {
				t.Fatal(err)
			}
		})
		_, err := NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, commit, Policy{}, 1024, nil)
		if err == nil || !strings.Contains(err.Error(), "unsupported symlink") {
			t.Fatalf("NewGitSnapshot() error = %v; want symlink refusal", err)
		}
	})

	t.Run("size", func(t *testing.T) {
		repositoryPath, commit := newSnapshotRepo(t, func(repoPath string) {
			writeRepoFile(t, repoPath, "data.txt", "larger than cap")
		})
		_, err := NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, commit, Policy{}, 4, nil)
		if err == nil || !strings.Contains(err.Error(), "snapshot exceeds 4 bytes") {
			t.Fatalf("NewGitSnapshot() error = %v; want snapshot size rejection", err)
		}
	})

	t.Run("short commit", func(t *testing.T) {
		repositoryPath, _ := newSnapshotRepo(t, func(repoPath string) {
			writeRepoFile(t, repoPath, "data.txt", "x")
		})
		_, err := NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, "abc123", Policy{}, 1024, nil)
		if err == nil || !strings.Contains(err.Error(), "full 40-character hash") {
			t.Fatalf("NewGitSnapshot() error = %v; want full hash validation", err)
		}
	})
}

func TestGitSnapshotRejectsCommitUnavailableAfterHistoryRewrite(t *testing.T) {
	repositoryPath, _ := newSnapshotRepo(t, func(repoPath string) {
		writeRepoFile(t, repoPath, "data.txt", "available")
	})
	missingCommit := strings.Repeat("f", 40)
	if _, err := NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, missingCommit, Policy{}, 1024, nil); err == nil || !strings.Contains(err.Error(), "resolve commit") {
		t.Fatalf("NewGitSnapshot() error = %v; want missing rewritten commit to fail", err)
	}
}

func newSnapshotRepo(t *testing.T, seed func(string)) (string, string) {
	t.Helper()
	repositoryPath := t.TempDir()
	repo, err := git.PlainInit(repositoryPath, false)
	if err != nil {
		t.Fatal(err)
	}
	worktree, err := repo.Worktree()
	if err != nil {
		t.Fatal(err)
	}
	if seed != nil {
		seed(repositoryPath)
	}
	commit := commitRepo(t, worktree, "snapshot")
	return repositoryPath, commit
}

func writeRepoFile(t *testing.T, repositoryPath, name, content string) {
	t.Helper()
	fullPath := filepath.Join(repositoryPath, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(fullPath), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fullPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func commitRepo(t *testing.T, worktree *git.Worktree, message string) string {
	t.Helper()
	status, err := worktree.Status()
	if err != nil {
		t.Fatal(err)
	}
	for name, fileStatus := range status {
		if fileStatus.Worktree == git.Untracked || fileStatus.Worktree == git.Modified {
			if _, err := worktree.Add(name); err != nil {
				t.Fatal(err)
			}
		}
	}
	hash, err := worktree.Commit(message, &git.CommitOptions{
		Author: &object.Signature{Name: "test", Email: "test@example.com", When: time.Now()},
	})
	if err != nil {
		t.Fatal(err)
	}
	return hash.String()
}
