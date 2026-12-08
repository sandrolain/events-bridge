package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/utils"
	"github.com/sandrolain/events-bridge/src/workspace"
)

func TestFilesystemConfigAcceptsExistingDirectoryPaths(t *testing.T) {
	root := t.TempDir()
	if err := utils.ParseConfig(map[string]any{"publishPath": root}, new(RunnerConfig)); err != nil {
		t.Fatalf("parse runner config for existing destination directory: %v", err)
	}
	if err := utils.ParseConfig(map[string]any{"path": root}, new(SourceConfig)); err != nil {
		t.Fatalf("parse source config for existing watch directory: %v", err)
	}
}

func TestFilesystemRunnerPublishesSelectedWorkspaceDirectory(t *testing.T) {
	root := t.TempDir()
	runner, err := NewRunner(&RunnerConfig{PublishPath: filepath.Join(root, "public"), SourcePath: "dist"})
	if err != nil {
		t.Fatal(err)
	}
	input, w := filesystemInput(t, map[string]string{
		"dist/index.html":     "published",
		"dist/assets/app.css": "body{}",
		"private.txt":         "not published",
	})
	defer w.Close()
	input.SetMetadata(map[string]string{"git.import.commit": "0123456789abcdef0123456789abcdef01234567"})
	if err := runner.Process(context.Background(), message.NewRunnerInput(input)); err != nil {
		t.Fatal(err)
	}
	current := filepath.Join(root, "public", "current")
	if got, err := os.Readlink(current); err != nil || got != filepath.Join("releases", "0123456789abcdef0123456789abcdef01234567") {
		t.Fatalf("current symlink = %q, err=%v", got, err)
	}
	// #nosec G304 -- Test reads only under its temporary publication root.
	if got, err := os.ReadFile(filepath.Join(current, "index.html")); err != nil || string(got) != "published" {
		t.Fatalf("published index = %q, err=%v", got, err)
	}
	if _, err := os.Stat(filepath.Join(current, "private.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unselected workspace file stat = %v, want not-exist", err)
	}
	info, err := os.Stat(filepath.Join(current, "index.html"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o644 {
		t.Fatalf("published file mode = %v; want 0644", info.Mode().Perm())
	}
	info, err = os.Stat(current)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o755 {
		t.Fatalf("published release directory mode = %v; want 0755", info.Mode().Perm())
	}
}

func TestFilesystemRunnerUsesGitSourceCommitAsReleaseKey(t *testing.T) {
	root := t.TempDir()
	public := filepath.Join(root, "public")
	runner, err := NewRunner(&RunnerConfig{PublishPath: public, SourcePath: "dist"})
	if err != nil {
		t.Fatal(err)
	}
	const commit = "0123456789abcdef0123456789abcdef01234567"

	first, firstWorkspace := filesystemInput(t, map[string]string{"dist/index.html": "first build"})
	defer firstWorkspace.Close()
	first.SetMetadata(map[string]string{"git.commit": commit})
	if err := runner.Process(context.Background(), message.NewRunnerInput(first)); err != nil {
		t.Fatal(err)
	}

	second, secondWorkspace := filesystemInput(t, map[string]string{"dist/index.html": "retry build"})
	defer secondWorkspace.Close()
	second.SetMetadata(map[string]string{"git.commit": commit})
	if err := runner.Process(context.Background(), message.NewRunnerInput(second)); err != nil {
		t.Fatal(err)
	}

	releases, err := os.ReadDir(filepath.Join(public, "releases"))
	if err != nil {
		t.Fatal(err)
	}
	if len(releases) != 1 || releases[0].Name() != commit {
		t.Fatalf("release directories = %v, want only %q", releases, commit)
	}
	if got, err := os.Readlink(filepath.Join(public, "current")); err != nil || got != filepath.Join("releases", commit) {
		t.Fatalf("current symlink = %q, err=%v", got, err)
	}
	// #nosec G304 -- Test reads only under its temporary publication root.
	if got, err := os.ReadFile(filepath.Join(public, "current", "index.html")); err != nil || string(got) != "first build" {
		t.Fatalf("reused release content = %q, err=%v; want first publication", got, err)
	}
}

func TestFilesystemRunnerPrefersGitImportCommitAndRetainsTimestampFallback(t *testing.T) {
	t.Run("import commit takes precedence", func(t *testing.T) {
		public := filepath.Join(t.TempDir(), "public")
		runner, err := NewRunner(&RunnerConfig{PublishPath: public, SourcePath: "dist"})
		if err != nil {
			t.Fatal(err)
		}
		const imported = "0123456789abcdef0123456789abcdef01234567"
		input, w := filesystemInput(t, map[string]string{"dist/index.html": "site"})
		defer w.Close()
		input.SetMetadata(map[string]string{"git.import.commit": imported, "git.commit": "abcdef0123456789abcdef0123456789abcdef01"})
		if err := runner.Process(context.Background(), message.NewRunnerInput(input)); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(filepath.Join(public, "releases", imported)); err != nil {
			t.Fatalf("import-keyed release missing: %v", err)
		}
	})

	t.Run("timestamp fallback", func(t *testing.T) {
		public := filepath.Join(t.TempDir(), "public")
		runner, err := NewRunner(&RunnerConfig{PublishPath: public, SourcePath: "dist"})
		if err != nil {
			t.Fatal(err)
		}
		input, w := filesystemInput(t, map[string]string{"dist/index.html": "site"})
		defer w.Close()
		if err := runner.Process(context.Background(), message.NewRunnerInput(input)); err != nil {
			t.Fatal(err)
		}
		current, err := os.Readlink(filepath.Join(public, "current"))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(filepath.Base(current), "release-") {
			t.Fatalf("release name = %q, want timestamp fallback", current)
		}
	})

	t.Run("invalid selected commit is rejected", func(t *testing.T) {
		for _, metadata := range []map[string]string{
			{"git.commit": "not-a-commit"},
			{"git.import.commit": "not-a-commit", "git.commit": "0123456789abcdef0123456789abcdef01234567"},
		} {
			runner, err := NewRunner(&RunnerConfig{PublishPath: filepath.Join(t.TempDir(), "public"), SourcePath: "dist"})
			if err != nil {
				t.Fatal(err)
			}
			input, w := filesystemInput(t, map[string]string{"dist/index.html": "site"})
			input.SetMetadata(metadata)
			err = runner.Process(context.Background(), message.NewRunnerInput(input))
			_ = w.Close()
			if err == nil || !strings.Contains(err.Error(), "full lowercase") {
				t.Fatalf("Process error = %v, want invalid Git commit hash", err)
			}
		}
	})
}

func TestFilesystemRunnerLeavesCurrentReleaseOnFailedCopy(t *testing.T) {
	root := t.TempDir()
	public := filepath.Join(root, "public")
	good, err := NewRunner(&RunnerConfig{PublishPath: public, SourcePath: "dist"})
	if err != nil {
		t.Fatal(err)
	}
	first, firstWorkspace := filesystemInput(t, map[string]string{"dist/index.html": "valid"})
	defer firstWorkspace.Close()
	first.SetMetadata(map[string]string{"git.import.commit": "0123456789abcdef0123456789abcdef01234567"})
	if err := good.Process(context.Background(), message.NewRunnerInput(first)); err != nil {
		t.Fatal(err)
	}

	limited, err := NewRunner(&RunnerConfig{PublishPath: public, SourcePath: "dist", MaxFiles: 1})
	if err != nil {
		t.Fatal(err)
	}
	second, secondWorkspace := filesystemInput(t, map[string]string{
		"dist/index.html": "new",
		"dist/extra.txt":  "too many files",
	})
	defer secondWorkspace.Close()
	second.SetMetadata(map[string]string{"git.import.commit": "abcdef0123456789abcdef0123456789abcdef01"})
	if err := limited.Process(context.Background(), message.NewRunnerInput(second)); err == nil {
		t.Fatal("oversized publication succeeded")
	}
	if got, err := os.Readlink(filepath.Join(public, "current")); err != nil || got != filepath.Join("releases", "0123456789abcdef0123456789abcdef01234567") {
		t.Fatalf("current after failed copy = %q, err=%v", got, err)
	}
	// #nosec G304 -- Test reads only under its temporary publication root.
	if got, err := os.ReadFile(filepath.Join(public, "current", "index.html")); err != nil || string(got) != "valid" {
		t.Fatalf("previous release = %q, err=%v", got, err)
	}
}

func TestFilesystemRunnerRejectsSymlinkAndEffectiveByteOverflow(t *testing.T) {
	t.Run("symlink", func(t *testing.T) {
		public := filepath.Join(t.TempDir(), "public")
		runner, err := NewRunner(&RunnerConfig{PublishPath: public, SourcePath: "dist"})
		if err != nil {
			t.Fatal(err)
		}
		input, w := filesystemInput(t, map[string]string{"dist/index.html": "page"})
		defer w.Close()
		if err := os.Symlink("index.html", filepath.Join(w.Dir(), "dist", "alias")); err != nil {
			t.Fatal(err)
		}
		if err := runner.Process(context.Background(), message.NewRunnerInput(input)); err == nil {
			t.Fatal("publication containing a symlink succeeded")
		}
		if _, err := os.Lstat(filepath.Join(public, "current")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("current after rejected symlink = %v, want not-exist", err)
		}
	})

	t.Run("effective bytes", func(t *testing.T) {
		public := filepath.Join(t.TempDir(), "public")
		runner, err := NewRunner(&RunnerConfig{PublishPath: public, SourcePath: "dist", MaxBytes: 3})
		if err != nil {
			t.Fatal(err)
		}
		input, w := filesystemInput(t, map[string]string{"dist/index.html": "four"})
		defer w.Close()
		if err := runner.Process(context.Background(), message.NewRunnerInput(input)); err == nil {
			t.Fatal("publication exceeding maxBytes succeeded")
		}
	})
}

func filesystemInput(t *testing.T, files map[string]string) (*message.RunnerMessage, *workspace.Workspace) {
	t.Helper()
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{WritePaths: []string{"."}, MaxWrite: 1 << 20}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range files {
		if err := w.WriteFile(name, []byte(data)); err != nil {
			_ = w.Close()
			t.Fatal(err)
		}
	}
	input := message.NewRunnerMessage(testutil.NewAdapter(nil, nil))
	input.SetWorkspace(w)
	return input, w
}
