package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/utils"
)

const (
	errWriteFile    = "failed to write file: %v"
	errGitAdd       = "failed to git add: %v"
	errGitCommit    = "failed to git commit: %v"
	errCheckTimeout = "checkForChanges did not return in time"

	gitAuthorArg = "--author=Test <test@example.com>"
	gitBranch    = "main"
)

func TestSourceSettlementCapabilities(t *testing.T) {
	got := (&GitSource{}).SettlementCapabilities()
	if got.Ack || got.Nak || got.Reply {
		t.Fatalf("SettlementCapabilities() = %+v, want no supported operations", got)
	}
}

func mustRunGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...) //nolint:gosec // test helper always invokes the "git" binary with controlled arguments
	cmd.Dir = dir
	env := os.Environ()
	env = append(env,
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
	)
	cmd.Env = env
	if err := cmd.Run(); err != nil {
		t.Fatalf("failed to run git %v: %v", args, err)
	}
}

func initBareRepo(t *testing.T, dir string) {
	t.Helper()
	cmd := exec.Command("git", "init", "--bare", "--initial-branch", gitBranch)
	cmd.Dir = dir
	if err := cmd.Run(); err != nil {
		mustRunGit(t, dir, "init", "--bare")
		mustRunGit(t, dir, "symbolic-ref", "HEAD", "refs/heads/"+gitBranch)
	}
}

func initWorkRepo(t *testing.T, dir string) {
	t.Helper()
	cmd := exec.Command("git", "init", "-b", gitBranch)
	cmd.Dir = dir
	if err := cmd.Run(); err != nil {
		mustRunGit(t, dir, "init")
		mustRunGit(t, dir, "checkout", "-B", gitBranch)
	}
}

func TestGitSourceCheckForChangesCloneAndFetch(t *testing.T) {
	remoteDir := t.TempDir()
	initBareRepo(t, remoteDir)

	localParent := t.TempDir()
	localDir := filepath.Join(localParent, "gitsource-local")
	cmd := exec.Command("git", "clone", remoteDir, localDir) // #nosec G204 - test with controlled paths
	if err := cmd.Run(); err != nil {
		t.Fatalf("failed to clone: %v", err)
	}
	filePath := filepath.Join(localDir, "foo.txt")
	// #nosec G306 - test file, not sensitive
	if err := os.WriteFile(filePath, []byte("bar"), 0644); err != nil {
		t.Fatalf(errWriteFile, err)
	}
	mustRunGit(t, localDir, "add", ".")
	mustRunGit(t, localDir, "commit", "-m", "add foo", gitAuthorArg)
	mustRunGit(t, localDir, "push", "origin", gitBranch)

	cfg := &SourceConfig{
		RemoteURL:    remoteDir,
		Branch:       gitBranch,
		Path:         "",
		Remote:       "origin",
		PollInterval: 0,
	}
	src := &GitSource{cfg: cfg, slog: slog.Default()}
	src.c = make(chan *message.RunnerMessage, 1)
	src.lastHash = plumbing.Hash{}

	done := make(chan struct{})
	go func() {
		src.checkForChanges(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Error(errCheckTimeout)
	}
}

func TestGitSourceCheckForChangesSubDirNoMatch(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "gitsource-test-repo-")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer func() {
		if err := os.RemoveAll(tmpDir); err != nil {
			t.Errorf("failed to remove temp dir: %v", err)
		}
	}()
	initWorkRepo(t, tmpDir)
	filePath := filepath.Join(tmpDir, "test.txt")
	// #nosec G306 - test file, not sensitive
	if err := os.WriteFile(filePath, []byte("hello world"), 0644); err != nil {
		t.Fatalf(errWriteFile, err)
	}
	mustRunGit(t, tmpDir, "add", ".")
	mustRunGit(t, tmpDir, "commit", "-m", "initial commit", gitAuthorArg)

	cfg := &SourceConfig{
		RemoteURL:    tmpDir,
		Branch:       gitBranch,
		Path:         tmpDir,
		Remote:       "origin",
		SubDir:       "notfound/",
		PollInterval: 0,
	}
	src := &GitSource{cfg: cfg, slog: slog.Default()}
	src.lastHash = plumbing.Hash{}
	src.c = make(chan *message.RunnerMessage, 1)
	done := make(chan struct{})
	go func() {
		src.checkForChanges(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Error(errCheckTimeout)
	}
}

func TestGitSourceCheckForChangesRealRepo(t *testing.T) {
	// Create a temporary directory for the git repo
	tmpDir, err := os.MkdirTemp("", "gitsource-test-repo-")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer func() {
		if err := os.RemoveAll(tmpDir); err != nil {
			t.Errorf("failed to remove temp dir: %v", err)
		}
	}()

	// Initialize a new git repository
	initWorkRepo(t, tmpDir)

	// Create a file and commit it
	filePath := filepath.Join(tmpDir, "test.txt")
	// #nosec G306 - test file, not sensitive
	if err := os.WriteFile(filePath, []byte("hello world"), 0644); err != nil {
		t.Fatalf(errWriteFile, err)
	}
	mustRunGit(t, tmpDir, "add", ".")
	mustRunGit(t, tmpDir, "commit", "-m", "initial commit", gitAuthorArg)

	// Setup config for local repo
	cfg := &SourceConfig{
		RemoteURL:    tmpDir,
		Branch:       gitBranch,
		Path:         tmpDir,
		Remote:       "origin",
		PollInterval: 0,
	}
	src := &GitSource{cfg: cfg, slog: slog.Default()}
	src.lastHash = plumbing.Hash{} // force detection
	src.c = make(chan *message.RunnerMessage, 1)

	// Should not panic and should process the commit
	done := make(chan struct{})
	go func() {
		src.checkForChanges(context.Background())
		close(done)
	}()
	select {
	case <-done:
		// ok
	case <-time.After(2 * time.Second):
		t.Error(errCheckTimeout)
	}
}

func TestNewSourceInvalidConfig(t *testing.T) {
	cfg := new(SourceConfig)
	err := utils.ParseConfig(map[string]any{
		"remoteUrl": 123,
		"branch":    456,
	}, cfg)
	if err == nil {
		t.Error("expected error when options have invalid types")
	}
}

func TestGitSourceProduceAndClose(t *testing.T) {
	// Create temp directories manually to ensure proper cleanup
	remoteDir, err := os.MkdirTemp("", "git-test-remote-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(remoteDir)

	initBareRepo(t, remoteDir)

	localParent, err := os.MkdirTemp("", "git-test-local-parent-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(localParent)

	localDir := filepath.Join(localParent, "gitsource-local")
	cmd := exec.Command("git", "clone", remoteDir, localDir) // #nosec G204 - test with controlled paths
	if err := cmd.Run(); err != nil {
		t.Fatalf("failed to clone: %v", err)
	}
	filePath := filepath.Join(localDir, "foo.txt")
	// #nosec G306 - test file, not sensitive
	if err := os.WriteFile(filePath, []byte("data"), 0644); err != nil {
		t.Fatalf(errWriteFile, err)
	}
	mustRunGit(t, localDir, "add", ".")
	mustRunGit(t, localDir, "commit", "-m", "seed", gitAuthorArg)
	mustRunGit(t, localDir, "push", "origin", gitBranch)

	cloneParent, err := os.MkdirTemp("", "git-test-clone-parent-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(cloneParent)

	clonePath := filepath.Join(cloneParent, "gitsource-clone")
	cfg := new(SourceConfig)
	if err := utils.ParseConfig(map[string]any{
		"remoteUrl": remoteDir,
		"branch":    gitBranch,
		"path":      clonePath,
		"remote":    "origin",
	}, cfg); err != nil {
		t.Fatalf("failed to parse config: %v", err)
	}
	src, err := NewSource(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	gs, ok := src.(*GitSource)
	if !ok {
		t.Fatal("expected *GitSource type")
	}
	ch, err := gs.Produce(context.Background(), 1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ch == nil {
		t.Error("expected non-nil channel")
	}
	err = gs.Close()
	if err != nil {
		t.Errorf("unexpected error on close: %v", err)
	}
}

func TestGitSourceCheckForChangesNoRepo(t *testing.T) {
	cfg := &SourceConfig{
		RemoteURL: "",
		Branch:    gitBranch,
		Remote:    "origin",
	}
	src := &GitSource{cfg: cfg, slog: slog.Default()}
	src.checkForChanges(context.Background()) // should not panic, just log error
}

func TestGitSourceCheckForChangesSameHash(t *testing.T) {
	cfg := &SourceConfig{
		RemoteURL: "https://github.com/sandrolain/events-bridge.git",
		Branch:    gitBranch,
		Remote:    "origin",
	}
	src := &GitSource{cfg: cfg, slog: slog.Default()}
	src.lastHash = plumbing.NewHash("abc123")
	src.mu.Lock()
	src.lastHash = plumbing.NewHash("abc123")
	src.mu.Unlock()
	// This test is a placeholder: in real tests, use a mock repo
}

func TestGitSourceCheckForChangesTempDirError(t *testing.T) {
	// Simulate error creating temp dir by setting an invalid TMPDIR
	oldTmp := os.Getenv("TMPDIR")
	err := os.Setenv("TMPDIR", "/dev/null/doesnotexist")
	if err != nil {
		t.Fatalf("failed to set TMPDIR: %v", err)
	}
	defer func() {
		if err := os.Setenv("TMPDIR", oldTmp); err != nil {
			t.Errorf("failed to restore TMPDIR: %v", err)
		}
	}()

	cfg := &SourceConfig{
		RemoteURL: "dummy",
		Branch:    gitBranch,
		Remote:    "origin",
		Path:      "", // triggers temp dir creation
	}
	src := &GitSource{cfg: cfg, slog: slog.Default()}
	src.checkForChanges(context.Background()) // Should log error, not panic
}

func TestGitSourceCheckForChangesOpenRepoError(t *testing.T) {
	cfg := &SourceConfig{
		RemoteURL: "dummy",
		Branch:    gitBranch,
		Remote:    "origin",
		Path:      "/dev/null/doesnotexist",
	}
	src := &GitSource{cfg: cfg, slog: slog.Default()}
	src.checkForChanges(context.Background()) // Should log error, not panic
}

func writeGitTestFile(t *testing.T, dir, name string) {
	t.Helper()
	file := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(file), 0750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("content of "+name), 0600); err != nil {
		t.Fatal(err)
	}
}

func gitTestHead(t *testing.T, dir string) plumbing.Hash {
	t.Helper()
	repo, err := git.PlainOpen(dir)
	if err != nil {
		t.Fatal(err)
	}
	head, err := repo.Head()
	if err != nil {
		t.Fatal(err)
	}
	return head.Hash()
}

func TestGitSourceChangedFiles(t *testing.T) {
	dir := t.TempDir()
	initWorkRepo(t, dir)
	writeGitTestFile(t, dir, "apps/site/a.txt")
	writeGitTestFile(t, dir, "apps/site/b.txt")
	mustRunGit(t, dir, "add", ".")
	mustRunGit(t, dir, "commit", "-m", "seed")
	old := gitTestHead(t, dir)
	check := func(subdir string, from, to plumbing.Hash, want ...string) {
		t.Helper()
		src := &GitSource{
			cfg:      &SourceConfig{SubDir: subdir, RemoteURL: dir, Remote: "origin", Branch: gitBranch, Path: filepath.Join(t.TempDir(), "clone")},
			slog:     slog.Default(),
			lastHash: from,
			c:        make(chan *message.RunnerMessage, 1),
		}
		src.checkForChanges(context.Background())
		if src.lastHash != to {
			t.Errorf("lastHash = %s, want %s", src.lastHash, to)
		}
		var got []string
		found := false
		select {
		case msg := <-src.c:
			found = true
			if string(msg.GetID()) != to.String() {
				t.Errorf("event ID = %s, want %s", msg.GetID(), to)
			}
			for _, change := range msg.GetOriginal().(*GitMessage).changes {
				got = append(got, change["file"].(string))
			}
		default:
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) || found != (len(want) > 0) {
			t.Errorf("subdir %q: files = %v, found = %v, want %v", subdir, got, found, want)
		}
	}
	check("/./apps/site/", plumbing.ZeroHash, old, "apps/site/a.txt", "apps/site/b.txt")
	check(".", plumbing.ZeroHash, old, "apps/site/a.txt", "apps/site/b.txt")
	commit := func() plumbing.Hash {
		t.Helper()
		mustRunGit(t, dir, "add", "-A")
		mustRunGit(t, dir, "commit", "-m", "change")
		return gitTestHead(t, dir)
	}
	writeGitTestFile(t, dir, "apps/other/x.txt")
	newHash := commit()
	check("apps/site", old, newHash)
	old = newHash
	writeGitTestFile(t, dir, "apps/site-old/x.txt")
	newHash = commit()
	check("apps/site", old, newHash)
	old = newHash
	if err := os.WriteFile(filepath.Join(dir, "apps/site/a.txt"), []byte("modified"), 0600); err != nil {
		t.Fatal(err)
	}
	writeGitTestFile(t, dir, "apps/site/c.txt")
	newHash = commit()
	check("apps/site", old, newHash, "apps/site/a.txt", "apps/site/c.txt")
	old = newHash
	mustRunGit(t, dir, "mv", "apps/site/a.txt", "apps/other/a.txt")
	newHash = commit()
	repo, err := git.PlainOpen(dir)
	if err != nil {
		t.Fatal(err)
	}
	renamedCommit, err := repo.CommitObject(newHash)
	if err != nil {
		t.Fatal(err)
	}
	changes, err := commitFileChanges(context.Background(), renamedCommit)
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 2 {
		t.Fatalf("rename diff has %d changes, want separate deletion and addition", len(changes))
	}
	check("apps/site", old, newHash, "apps/site/a.txt")
	check("", old, newHash, "apps/site/a.txt", "apps/other/a.txt")
	old = newHash
	mustRunGit(t, dir, "rm", "apps/site/b.txt", "apps/site/c.txt")
	newHash = commit()
	check("apps/site", old, newHash, "apps/site/b.txt", "apps/site/c.txt")
	old = newHash
	if err := os.MkdirAll(filepath.Join(dir, "apps/site"), 0750); err != nil {
		t.Fatal(err)
	}
	mustRunGit(t, dir, "mv", "apps/other/a.txt", "apps/site/a.txt")
	newHash = commit()
	check("apps/site", old, newHash, "apps/site/a.txt")
}

func TestGitSourceRetriesIncompleteObservation(t *testing.T) {
	for _, failure := range []string{"diff error", "interrupted send"} {
		t.Run(failure, func(t *testing.T) {
			dir := t.TempDir()
			initWorkRepo(t, dir)
			writeGitTestFile(t, dir, "seed.txt")
			mustRunGit(t, dir, "add", ".")
			mustRunGit(t, dir, "commit", "-m", "seed")
			oldHash := gitTestHead(t, dir)
			writeGitTestFile(t, dir, "next.txt")
			mustRunGit(t, dir, "add", ".")
			mustRunGit(t, dir, "commit", "-m", "next")
			newHash := gitTestHead(t, dir)
			mustRunGit(t, dir, "update-ref", "refs/remotes/origin/"+gitBranch, newHash.String())
			src := &GitSource{
				cfg:      &SourceConfig{Path: dir, RemoteURL: dir, Remote: "origin", Branch: gitBranch},
				slog:     slog.Default(),
				lastHash: oldHash,
				c:        make(chan *message.RunnerMessage, 1),
			}

			if failure == "diff error" {
				repo, err := git.PlainOpen(dir)
				if err != nil {
					t.Fatal(err)
				}
				commit, err := repo.CommitObject(newHash)
				if err != nil {
					t.Fatal(err)
				}
				treeHash := commit.TreeHash.String()
				treePath := filepath.Join(dir, ".git", "objects", treeHash[:2], treeHash[2:])
				savedPath := filepath.Join(dir, "saved-tree")
				if err := os.Rename(treePath, savedPath); err != nil {
					t.Fatal(err)
				}
				src.checkForChanges(context.Background())
				if err := os.Rename(savedPath, treePath); err != nil {
					t.Fatal(err)
				}
			} else {
				src.c <- nil
				trigger := make(chan struct{}, 2)
				src.slog = slog.New(gitTriggerHandler{Handler: slog.Default().Handler(), trigger: trigger})
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				done := make(chan struct{})
				go func() {
					src.checkForChanges(ctx)
					close(done)
				}()
				select {
				case <-trigger:
				case <-time.After(5 * time.Second):
					t.Fatal("event did not reach send")
				}
				cancel()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Fatal(errCheckTimeout)
				}
				<-src.c
			}

			if src.lastHash != oldHash {
				t.Errorf("lastHash = %s, want %s after failure", src.lastHash, oldHash)
			}
			if len(src.c) != 0 {
				t.Fatal("unexpected event after failure")
			}
			src.checkForChanges(context.Background())
			select {
			case msg := <-src.c:
				changes := msg.GetOriginal().(*GitMessage).changes
				if string(msg.GetID()) != newHash.String() || len(changes) != 1 || changes[0]["file"] != "next.txt" {
					t.Fatalf("unexpected retried event: %s, %v", msg.GetID(), changes)
				}
			default:
				t.Error("retry did not emit missed changes")
			}
			if src.lastHash != newHash {
				t.Errorf("lastHash = %s, want %s after retry", src.lastHash, newHash)
			}
		})
	}
}

type gitTriggerHandler struct {
	slog.Handler
	trigger chan struct{}
	release <-chan struct{}
}

func (h gitTriggerHandler) Handle(ctx context.Context, record slog.Record) error {
	if record.Message == "Git trigger received" {
		h.trigger <- struct{}{}
		if h.release != nil {
			<-h.release
		}
	}
	return h.Handler.Handle(ctx, record)
}

func TestGitSourcePollingLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name        string
		interval    time.Duration
		closeSource bool
		full        bool
	}{
		{"single check", 0, false, false},
		{"cancel", time.Hour, false, false},
		{"close", time.Hour, true, false},
		{"cancel full", 10 * time.Millisecond, false, true},
		{"close full", 10 * time.Millisecond, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remote := t.TempDir()
			initWorkRepo(t, remote)
			writeGitTestFile(t, remote, "seed.txt")
			mustRunGit(t, remote, "add", ".")
			mustRunGit(t, remote, "commit", "-m", "seed")
			src := &GitSource{cfg: &SourceConfig{RemoteURL: remote, Path: filepath.Join(t.TempDir(), "clone"), Remote: "origin", Branch: gitBranch, PollInterval: tc.interval}}
			if err := src.Close(); err != nil {
				t.Fatal(err)
			}
			trigger := make(chan struct{}, 2)
			logger := slog.New(gitTriggerHandler{Handler: slog.Default().Handler(), trigger: trigger})
			ctx, cancel := context.WithCancel(connectors.WithLogger(context.Background(), logger))
			defer cancel()
			ch, err := src.Produce(ctx, 1)
			if err != nil {
				t.Fatal(err)
			}
			deadline := time.After(5 * time.Second)
			if tc.full {
				for len(ch) == 0 {
					select {
					case <-deadline:
						t.Fatal("initial event not buffered")
					case <-time.After(time.Millisecond):
					}
				}
				writeGitTestFile(t, remote, "next.txt")
				mustRunGit(t, remote, "add", ".")
				mustRunGit(t, remote, "commit", "-m", "next")
				// Both sends have reached the trigger log, and the first still fills the buffer.
				for range 2 {
					select {
					case <-trigger:
					case <-deadline:
						t.Fatal("second event did not reach the send")
					}
				}
			} else {
				select {
				case msg := <-ch:
					if msg == nil {
						t.Fatal("missing initial event")
					}
				case <-deadline:
					t.Fatal("initial check timed out")
				}
			}
			if tc.closeSource {
				done := make(chan error, 1)
				go func() { done <- src.Close() }()
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-deadline:
					t.Fatal("Close blocked")
				}
			} else if tc.interval != 0 {
				cancel()
			}
			select {
			case <-src.done:
			case <-deadline:
				t.Fatal("poll loop did not stop")
			}
			if tc.full && len(ch) != 1 {
				t.Fatalf("buffered messages = %d, want 1", len(ch))
			}
			if tc.full {
				<-ch
			}
			if _, ok := <-ch; ok {
				t.Fatal("channel still open after shutdown")
			}
			if err := src.Close(); err != nil {
				t.Fatal(err)
			}
			if err := src.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestGitSourceCloseTimeout(t *testing.T) {
	remote := t.TempDir()
	initWorkRepo(t, remote)
	writeGitTestFile(t, remote, "seed.txt")
	mustRunGit(t, remote, "add", ".")
	mustRunGit(t, remote, "commit", "-m", "seed")
	src := &GitSource{
		cfg:          &SourceConfig{RemoteURL: remote, Path: filepath.Join(t.TempDir(), "clone"), Remote: "origin", Branch: gitBranch},
		closeTimeout: 20 * time.Millisecond,
	}
	trigger := make(chan struct{}, 1)
	release := make(chan struct{})
	defer close(release)
	logger := slog.New(gitTriggerHandler{Handler: slog.Default().Handler(), trigger: trigger, release: release})
	ch, err := src.Produce(connectors.WithLogger(context.Background(), logger), 0)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-trigger:
	case <-time.After(5 * time.Second):
		t.Fatal("poll loop did not reach blocked operation")
	}
	for range 2 {
		result := make(chan error, 1)
		go func() { result <- src.Close() }()
		select {
		case err := <-result:
			if err == nil || !strings.Contains(err.Error(), "timed out") {
				t.Fatalf("Close() = %v, want timeout error", err)
			}
		case <-time.After(time.Second):
			t.Fatal("Close blocked beyond timeout")
		}
	}
	select {
	case <-ch:
		t.Fatal("channel closed before poll loop ended")
	default:
	}
	// Unblock the logger and let the poll loop finish on cancellation.
	release <- struct{}{}
	select {
	case <-src.done:
	case <-time.After(time.Second):
		t.Fatal("poll loop did not stop")
	}
	if _, ok := <-ch; ok {
		t.Fatal("channel still open after shutdown")
	}
	if err := src.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestGitSourceZeroPollIntervalConfig(t *testing.T) {
	for _, value := range []any{0, "0s"} {
		cfg := new(SourceConfig)
		if err := utils.ParseConfig(map[string]any{"path": "repo", "remoteUrl": "repo", "branch": gitBranch, "pollInterval": value}, cfg); err != nil {
			t.Fatal(err)
		}
		if cfg.PollInterval != 0 {
			t.Errorf("pollInterval %v decoded as %v", value, cfg.PollInterval)
		}
	}
}

func TestGitSourceMergeFirstParent(t *testing.T) {
	dir := t.TempDir()
	initWorkRepo(t, dir)
	writeGitTestFile(t, dir, "base.txt")
	mustRunGit(t, dir, "add", ".")
	mustRunGit(t, dir, "commit", "-m", "base")
	mustRunGit(t, dir, "checkout", "-b", "feature")
	writeGitTestFile(t, dir, "feature.txt")
	mustRunGit(t, dir, "add", ".")
	mustRunGit(t, dir, "commit", "-m", "feature")
	mustRunGit(t, dir, "checkout", gitBranch)
	writeGitTestFile(t, dir, "main.txt")
	mustRunGit(t, dir, "add", ".")
	mustRunGit(t, dir, "commit", "-m", "main")
	mustRunGit(t, dir, "merge", "--no-ff", "feature", "-m", "merge")
	repo, err := git.PlainOpen(dir)
	if err != nil {
		t.Fatal(err)
	}
	commit, err := repo.CommitObject(gitTestHead(t, dir))
	if err != nil {
		t.Fatal(err)
	}
	src := &GitSource{cfg: &SourceConfig{}, slog: slog.Default()}
	var changes []map[string]interface{}
	var found bool
	if err := src.processCommitFiles(context.Background(), commit, &changes, &found); err != nil {
		t.Fatal(err)
	}
	if !found || len(changes) != 1 || changes[0]["file"] != "feature.txt" {
		t.Fatalf("merge changes = %v, found = %v", changes, found)
	}
}

func TestGitSourceCollectCommitChangesRange(t *testing.T) {
	for _, scenario := range []string{"second parent", "first parent", "force push", "fast forward", "missing old", "zero old"} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			initWorkRepo(t, dir)
			commit := func(name string) plumbing.Hash {
				t.Helper()
				writeGitTestFile(t, dir, name+".txt")
				mustRunGit(t, dir, "add", ".")
				mustRunGit(t, dir, "commit", "-m", name)
				return gitTestHead(t, dir)
			}
			root := commit("root")
			base := commit("base")
			old := commit("main")
			if scenario != "fast forward" && scenario != "zero old" {
				mustRunGit(t, dir, "checkout", "-b", "feature", base.String())
			}
			first := commit("first")
			second := commit("second")
			newHash := second
			want := []string{second.String(), first.String()}
			switch scenario {
			case "second parent":
				mustRunGit(t, dir, "merge", "--no-ff", gitBranch, "-m", "merge")
				newHash = gitTestHead(t, dir)
				want = append([]string{newHash.String()}, want...)
			case "first parent":
				mustRunGit(t, dir, "checkout", gitBranch)
				mustRunGit(t, dir, "merge", "--no-ff", "feature", "-m", "merge")
				newHash = gitTestHead(t, dir)
				want = append([]string{newHash.String(), newHash.String()}, want...)
			case "missing old":
				hash := old.String()
				if err := os.Remove(filepath.Join(dir, ".git", "objects", hash[:2], hash[2:])); err != nil {
					t.Fatal(err)
				}
				want = []string{newHash.String()}
			case "zero old":
				want = append(want, old.String(), base.String(), root.String())
				old = plumbing.ZeroHash
			}
			repo, err := git.PlainOpen(dir)
			if err != nil {
				t.Fatal(err)
			}
			var logs bytes.Buffer
			src := &GitSource{cfg: &SourceConfig{}, slog: slog.New(slog.NewTextHandler(&logs, nil))}
			changes, found, err := src.collectCommitChanges(context.Background(), repo, old, newHash)
			if err != nil || !found {
				t.Fatalf("collectCommitChanges: found = %v, err = %v", found, err)
			}
			var got []string
			for _, change := range changes {
				got = append(got, change["commit"].(string))
			}
			if !slices.Equal(got, want) {
				t.Errorf("commits = %v, want %v", got, want)
			}
			if scenario == "missing old" && (!strings.Contains(logs.String(), "level=WARN") || !strings.Contains(logs.String(), old.String())) {
				t.Errorf("expected warning about missing old commit %s, got %q", old, logs.String())
			}
		})
	}
}

func TestGitSourceCloneCancellation(t *testing.T) {
	path := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		defer close(release)
		src := &GitSource{
			cfg: &SourceConfig{Path: path, Branch: gitBranch},
			cloneRepo: func(context.Context, string, bool, *git.CloneOptions) (*git.Repository, error) {
				close(started)
				<-release
				return nil, errors.New("late clone error")
			},
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		result := make(chan error, 1)
		go func() {
			_, err := src.openOrCloneRepo(ctx, path, nil)
			result <- err
		}()
		<-started
		cancel()
		select {
		case err := <-result:
			if err != context.Canceled {
				t.Fatalf("openOrCloneRepo() = %v, want context.Canceled", err)
			}
		case <-time.After(time.Second):
			t.Fatal("clone cancellation blocked")
		}
	})
}

func TestGitSourceCloseDuringClone(t *testing.T) {
	path := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		defer close(release)
		src := &GitSource{
			cfg: &SourceConfig{Path: path, Branch: gitBranch, PollInterval: time.Hour},
			cloneRepo: func(context.Context, string, bool, *git.CloneOptions) (*git.Repository, error) {
				close(started)
				<-release
				return nil, errors.New("late clone error")
			},
		}
		ch, err := src.Produce(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		<-started
		result := make(chan error, 1)
		go func() { result <- src.Close() }()
		select {
		case err := <-result:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("Close blocked during clone")
		}
		select {
		case _, ok := <-ch:
			if ok {
				t.Fatal("unexpected message after shutdown")
			}
		default:
			t.Fatal("channel still open after shutdown")
		}
	})
}
