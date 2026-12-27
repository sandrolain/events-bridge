package workspace

import (
	"bytes"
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
	if err := os.WriteFile(filepath.Join(w.Dir(), "src/input.txt"), []byte("docker result\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	w.InvalidatePatch()
	afterContainer, _, err := w.Patch(context.Background(), 1024)
	if err != nil || !strings.Contains(string(afterContainer), "+docker result") {
		t.Fatalf("patch after external workspace mutation = %q, err=%v", afterContainer, err)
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

func TestPatchRegenerationStartsFromSnapshotBaseline(t *testing.T) {
	repositoryPath, commit := newSnapshotRepo(t, func(repoPath string) {
		writeRepoFile(t, repoPath, "restore.txt", "base\n")
	})
	w, err := NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, commit, Policy{
		ReadPaths: []string{"."}, WritePaths: []string{"."}, MaxWrite: 1024,
	}, 4096, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.WriteFile("restore.txt", []byte("changed\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteFile("first.txt", []byte("first\n")); err != nil {
		t.Fatal(err)
	}
	firstPatch, _, err := w.Patch(context.Background(), 4096)
	if err != nil || !strings.Contains(string(firstPatch), "+changed") || !strings.Contains(string(firstPatch), "+first") {
		t.Fatalf("initial patch = %q, err=%v", firstPatch, err)
	}
	w.InvalidatePatch()
	repeatedPatch, _, err := w.Patch(context.Background(), 4096)
	if err != nil || string(repeatedPatch) != string(firstPatch) {
		t.Fatalf("unchanged regenerated patch = %q, err=%v; want %q", repeatedPatch, err, firstPatch)
	}
	if err := w.WriteFile("restore.txt", []byte("base\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteFile("second.txt", []byte("second\n")); err != nil {
		t.Fatal(err)
	}
	w.InvalidatePatch()
	if _, _, err := w.Patch(context.Background(), 1); err == nil {
		t.Fatal("Patch() ignored a restrictive output limit")
	}
	w.InvalidatePatch()
	updatedPatch, _, err := w.Patch(context.Background(), 4096)
	if err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{"+first", "+second"} {
		if !strings.Contains(string(updatedPatch), token) {
			t.Errorf("regenerated patch missing %q: %s", token, updatedPatch)
		}
	}
	if strings.Contains(string(updatedPatch), "+changed") {
		t.Fatalf("regenerated patch retained reverted file change: %s", updatedPatch)
	}
}

func TestWorkspacePatchExportsDeletionAndNoopState(t *testing.T) {
	repositoryPath, commit := newSnapshotRepo(t, func(repoPath string) {
		writeRepoFile(t, repoPath, "gone.txt", "baseline\n")
	})
	w, err := NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, commit, Policy{
		ReadPaths: []string{"."}, WritePaths: []string{"."},
	}, 4096, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if !w.HasSnapshot() {
		t.Fatal("Git snapshot workspace reports no patch baseline")
	}
	patch, digest, err := w.Patch(context.Background(), 4096)
	if err != nil || len(patch) != 0 || len(digest) != 64 {
		t.Fatalf("unchanged patch = %q, %q, %v; want empty patch and digest", patch, digest, err)
	}
	if err := os.Remove(filepath.Join(w.Dir(), "gone.txt")); err != nil {
		t.Fatal(err)
	}
	w.InvalidatePatch()
	patch, _, err = w.Patch(context.Background(), 4096)
	if err != nil || !strings.Contains(string(patch), "-baseline") || !strings.Contains(string(patch), "gone.txt") {
		t.Fatalf("deletion patch = %q, err=%v; want removed baseline contents", patch, err)
	}
}

func TestWorkspacePatchRejectsCanceledAndUnsupportedCurrentTree(t *testing.T) {
	repositoryPath, commit := newSnapshotRepo(t, func(repoPath string) {
		writeRepoFile(t, repoPath, "base.txt", "baseline")
	})
	t.Run("canceled", func(t *testing.T) {
		w, err := NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, commit, Policy{}, 4096, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, _, err := w.Patch(ctx, 4096); !errors.Is(err, context.Canceled) {
			t.Fatalf("Patch with canceled context = %v; want context.Canceled", err)
		}
	})
	t.Run("symlink", func(t *testing.T) {
		w, err := NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, commit, Policy{}, 4096, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := os.Symlink("base.txt", filepath.Join(w.Dir(), "link.txt")); err != nil {
			t.Fatal(err)
		}
		if _, _, err := w.Patch(context.Background(), 4096); err == nil || !strings.Contains(err.Error(), "unsupported symlink") {
			t.Fatalf("Patch with workspace symlink = %v; want rejection", err)
		}
	})
	if w, err := NewTemp(t.TempDir(), Policy{}, nil); err != nil {
		t.Fatal(err)
	} else {
		defer w.Close()
		if w.HasSnapshot() {
			t.Fatal("temporary workspace unexpectedly reports a Git baseline")
		}
		if _, _, err := w.Patch(context.Background(), 4096); err == nil || !strings.Contains(err.Error(), "no Git snapshot baseline") {
			t.Fatalf("Patch without snapshot baseline = %v; want an observable error", err)
		}
	}
}

func TestWorkspacePatchRejectsUnauthorizedAndOversizedChanges(t *testing.T) {
	repositoryPath, commit := newSnapshotRepo(t, func(repoPath string) {
		writeRepoFile(t, repoPath, "base.txt", "base")
	})
	t.Run("write policy", func(t *testing.T) {
		w, err := NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, commit, Policy{WritePaths: []string{"allowed"}}, 4096, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := os.WriteFile(filepath.Join(w.Dir(), "outside.txt"), []byte("change"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := w.Patch(context.Background(), 4096); !errors.Is(err, ErrDenied) {
			t.Fatalf("Patch outside write policy = %v; want ErrDenied", err)
		}
	})
	t.Run("file write limit", func(t *testing.T) {
		w, err := NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, commit, Policy{WritePaths: []string{"."}, MaxWrite: 2}, 4096, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := os.WriteFile(filepath.Join(w.Dir(), "base.txt"), []byte("too large"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := w.Patch(context.Background(), 4096); err == nil || !strings.Contains(err.Error(), "exceeds 2 writable bytes") {
			t.Fatalf("Patch beyond per-file write limit = %v; want limit error", err)
		}
	})
}

func TestWorkspacePatchHonorsConfiguredMaximumAndReturnsCopies(t *testing.T) {
	repositoryPath, commit := newSnapshotRepo(t, func(repoPath string) {
		writeRepoFile(t, repoPath, "change.txt", "before")
	})
	w, err := NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, commit, Policy{
		WritePaths: []string{"."}, MaxPatch: 1 << 20,
	}, 4096, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.WriteFile("change.txt", []byte("after")); err != nil {
		t.Fatal(err)
	}
	patch, digest, err := w.Patch(context.Background(), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	patch[0] = 'X'
	copyAgain, digestAgain, err := w.Patch(context.Background(), 1<<20)
	if err != nil || len(copyAgain) == 0 || copyAgain[0] == 'X' || digestAgain != digest {
		t.Fatalf("cached patch copy = %q, %q, %v; want independent bytes and stable digest", copyAgain, digestAgain, err)
	}
	if _, _, err := w.Patch(context.Background(), 1); err == nil || !strings.Contains(err.Error(), "workspace patch exceeds 1 bytes") {
		t.Fatalf("patch beyond requested cached bound = %v; want bound error", err)
	}
}

func TestWorkspacePatchBoundsAggregateCurrentFilesAndConfiguredPatchSize(t *testing.T) {
	repositoryPath, commit := newSnapshotRepo(t, func(repoPath string) {
		writeRepoFile(t, repoPath, "base.txt", "base")
	})
	t.Run("aggregate current files", func(t *testing.T) {
		w, err := NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, commit, Policy{WritePaths: []string{"."}}, 5, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := os.WriteFile(filepath.Join(w.Dir(), "one.txt"), []byte("123"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(w.Dir(), "two.txt"), []byte("456"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := w.Patch(context.Background(), 4096); err == nil || !strings.Contains(err.Error(), "exceeds 5 bytes while collecting patch") {
			t.Fatalf("Patch with too many current bytes = %v; want aggregate limit error", err)
		}
	})
	t.Run("configured patch size", func(t *testing.T) {
		w, err := NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, commit, Policy{WritePaths: []string{"."}, MaxPatch: 1}, 4096, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.WriteFile("base.txt", []byte("changed")); err != nil {
			t.Fatal(err)
		}
		if _, _, err := w.Patch(context.Background(), 4096); err == nil || !strings.Contains(err.Error(), "exceeds 1 bytes") {
			t.Fatalf("Patch above configured MaxPatch = %v; want configured bound error", err)
		}
	})
}

func TestEventDataIsSeparateFromSnapshotAndPatch(t *testing.T) {
	repositoryPath, commit := newSnapshotRepo(t, func(repoPath string) {
		writeRepoFile(t, repoPath, "data", "snapshot file")
	})
	w, err := NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, commit, Policy{
		ReadPaths: []string{"."}, WritePaths: []string{"."}, MaxRead: 1024,
	}, 4096, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	payload := []byte{0x00, 0xff, 0x80, 'P', 'A', 'Y', 'L', 'O', 'A', 'D'}
	if err := w.SetEventData(payload); err != nil {
		t.Fatal(err)
	}
	if err := w.SetPayload([]byte("pipeline payload")); err != nil {
		t.Fatal(err)
	}
	if err := w.WritePayload(w.EventPayloadURI(), []byte("changed pipeline payload")); err != nil {
		t.Fatal(err)
	}
	payload[0] = 0x01

	payloadURI := w.EventDataURI()
	snapshotURI, err := w.VirtualPath("data")
	if err != nil {
		t.Fatal(err)
	}
	if payloadURI == snapshotURI || w.EventPayloadURI() == snapshotURI || w.EventPayloadURI() == payloadURI {
		t.Fatalf("payload and snapshot URIs collide: source=%q mutable=%q snapshot=%q", payloadURI, w.EventPayloadURI(), snapshotURI)
	}
	paths, err := w.ListFiles(w.VirtualRoot())
	if err != nil {
		t.Fatal(err)
	}
	foundPayload, foundCurrentPayload, foundSnapshot := false, false, false
	for _, path := range paths {
		foundPayload = foundPayload || path == payloadURI
		foundCurrentPayload = foundCurrentPayload || path == w.EventPayloadURI()
		foundSnapshot = foundSnapshot || path == snapshotURI
	}
	if !foundPayload || !foundCurrentPayload || !foundSnapshot {
		t.Fatalf("listed paths = %#v; want source payload %q, mutable payload %q, and snapshot file %q", paths, payloadURI, w.EventPayloadURI(), snapshotURI)
	}

	got, err := w.ReadEventData(payloadURI)
	if err != nil || !bytes.Equal(got, []byte{0x00, 0xff, 0x80, 'P', 'A', 'Y', 'L', 'O', 'A', 'D'}) {
		t.Fatalf("ReadEventData() = %v, %v; want exact original bytes", got, err)
	}
	got[0] = 0x02
	got, err = w.ReadEventData(payloadURI)
	if err != nil || got[0] != 0x00 {
		t.Fatalf("ReadEventData() after caller mutation = %v, %v; want immutable stored bytes", got, err)
	}
	if _, err := w.ReadEventData(snapshotURI); !errors.Is(err, ErrDenied) {
		t.Fatalf("reading snapshot URI as event data = %v; want ErrDenied", err)
	}
	if err := w.SetEventData([]byte("replacement")); err == nil {
		t.Fatal("second event payload assignment succeeded")
	}

	snapshotData, err := w.ReadFile("data")
	if err != nil || string(snapshotData) != "snapshot file" {
		t.Fatalf("snapshot data = %q, %v; want unchanged snapshot contents", snapshotData, err)
	}
	patch, _, err := w.Patch(context.Background(), 1024)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(patch, []byte("PAYLOAD")) {
		t.Fatalf("event payload leaked into Git patch: %q", patch)
	}
	if bytes.Contains(patch, []byte("pipeline payload")) {
		t.Fatalf("mutable event payload leaked into Git patch: %q", patch)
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
	t.Run("aggregate size", func(t *testing.T) {
		repositoryPath, commit := newSnapshotRepo(t, func(repoPath string) {
			writeRepoFile(t, repoPath, "first.txt", "123")
			writeRepoFile(t, repoPath, "second.txt", "456")
		})
		_, err := NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, commit, Policy{}, 5, nil)
		if err == nil || !strings.Contains(err.Error(), "snapshot exceeds 5 bytes") {
			t.Fatalf("NewGitSnapshot() aggregate size error = %v; want total tree size rejection", err)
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

func TestGitSnapshotValidatesContextRepositoryAndHash(t *testing.T) {
	repositoryPath, commit := newSnapshotRepo(t, func(repoPath string) { writeRepoFile(t, repoPath, "seed.txt", "seed") })
	valid := func() (*Workspace, error) {
		return NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, commit, Policy{}, 0, nil)
	}
	tests := []struct {
		name string
		call func() (*Workspace, error)
		want string
	}{
		{"nil context", func() (*Workspace, error) {
			return NewGitSnapshot(nil, //nolint:staticcheck // the nil context is the case under test
				t.TempDir(), "repo", repositoryPath, commit, Policy{}, 1024, nil)
		}, "context cannot be nil"},
		{"empty repository ID", func() (*Workspace, error) {
			return NewGitSnapshot(context.Background(), t.TempDir(), "", repositoryPath, commit, Policy{}, 1024, nil)
		}, "repository ID cannot be empty"},
		{"non-hex hash", func() (*Workspace, error) {
			return NewGitSnapshot(context.Background(), t.TempDir(), "repo", repositoryPath, strings.Repeat("z", 40), Policy{}, 1024, nil)
		}, "invalid commit hash"},
		{"repository unavailable", func() (*Workspace, error) {
			return NewGitSnapshot(context.Background(), t.TempDir(), "repo", filepath.Join(t.TempDir(), "missing"), commit, Policy{}, 1024, nil)
		}, "open configured repository"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			workspace, err := test.call()
			if err == nil || !strings.Contains(err.Error(), test.want) {
				if workspace != nil {
					_ = workspace.Close()
				}
				t.Fatalf("NewGitSnapshot error = %v; want %q", err, test.want)
			}
		})
	}
	workspace, err := valid()
	if err != nil {
		t.Fatal(err)
	}
	if err := workspace.Close(); err != nil {
		t.Fatal(err)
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
