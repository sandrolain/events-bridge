package main

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/utils"
	"github.com/stretchr/testify/require"
)

const (
	commitA = "0123456789abcdef0123456789abcdef01234567"
	commitB = "abcdef0123456789abcdef0123456789abcdef01"
)

type publication struct {
	release string
	changed string
}

func newPublisher(t *testing.T, cfg RunnerConfig) *FilesystemRunner {
	t.Helper()
	if cfg.PublishPath == "" {
		cfg.PublishPath = filepath.Join(t.TempDir(), "public")
	}
	runner, err := NewRunner(&cfg)
	require.NoError(t, err)
	publisher, ok := runner.(*FilesystemRunner)
	require.True(t, ok)
	return publisher
}

func publish(t *testing.T, runner *FilesystemRunner, commit string, files map[string]string) publication {
	t.Helper()
	input, w := filesystemInput(t, files)
	defer func() { require.NoError(t, w.Close()) }()
	if commit != "" {
		input.SetMetadata(map[string]string{"git.import.commit": commit})
	}
	runnerInput := message.NewRunnerInput(input)
	require.NoError(t, runner.Process(context.Background(), runnerInput))
	metadata, err := runnerInput.GetMetadata()
	require.NoError(t, err)
	release := metadata["filesystem.publish.release"]
	active, err := os.Readlink(filepath.Join(runner.cfg.PublishPath, currentLink))
	require.NoError(t, err)
	require.Equal(t, filepath.Join(releasesDir, release), active)
	return publication{release: release, changed: metadata["filesystem.publish.changed"]}
}

func page(content string) map[string]string { return map[string]string{"index.html": content} }

func storedNames(t *testing.T, runner *FilesystemRunner) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(runner.cfg.PublishPath, releasesDir))
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func activePage(t *testing.T, runner *FilesystemRunner) string {
	t.Helper()
	// #nosec G304 -- Test reads only under its temporary publication root.
	data, err := os.ReadFile(filepath.Join(runner.cfg.PublishPath, currentLink, "index.html"))
	require.NoError(t, err)
	return string(data)
}

func setActivationTime(t *testing.T, runner *FilesystemRunner, release string, at time.Time) {
	t.Helper()
	require.NoError(t, os.Chtimes(filepath.Join(runner.cfg.PublishPath, releasesDir, release), at, at))
}

func TestFilesystemReleaseOptions(t *testing.T) {
	parse := func(options map[string]any) (*RunnerConfig, error) {
		cfg := new(RunnerConfig)
		options["publishPath"] = "/srv/site"
		return cfg, utils.ParseConfig(options, cfg)
	}
	cfg, err := parse(map[string]any{})
	require.NoError(t, err)
	require.Equal(t, releaseNameCommit, cfg.ReleaseName)
	require.Zero(t, cfg.KeepReleases)

	cfg, err = parse(map[string]any{"releaseName": "content", "keepReleases": 5})
	require.NoError(t, err)
	require.Equal(t, releaseNameContent, cfg.ReleaseName)
	require.Equal(t, 5, cfg.KeepReleases)

	_, err = parse(map[string]any{"releaseName": "timestamp"})
	require.Error(t, err)
	_, err = parse(map[string]any{"keepReleases": -1})
	require.Error(t, err)

	require.Equal(t, releaseNameCommit, newPublisher(t, RunnerConfig{}).cfg.ReleaseName)
	_, err = NewRunner(&RunnerConfig{PublishPath: "/srv/site", ReleaseName: "timestamp"})
	require.Error(t, err)
	_, err = NewRunner(&RunnerConfig{PublishPath: "/srv/site", KeepReleases: -1})
	require.Error(t, err)
}

func TestFilesystemReleaseNamingAndChangeSignal(t *testing.T) {
	tests := []struct {
		name          string
		mode          string
		commits       [2]string
		pages         [2]string
		wantChanged   string
		wantReleases  int
		wantPublished string
	}{
		{"commit: same commit and output", releaseNameCommit, [2]string{commitA, commitA}, [2]string{"one", "one"}, "false", 1, "one"},
		{"commit: same commit, new output", releaseNameCommit, [2]string{commitA, commitA}, [2]string{"one", "two"}, "false", 1, "one"},
		{"commit: new commit, same output", releaseNameCommit, [2]string{commitA, commitB}, [2]string{"one", "one"}, "true", 2, "one"},
		{"commit: no commit", releaseNameCommit, [2]string{}, [2]string{"one", "one"}, "true", 2, "one"},
		{"content: same commit and output", releaseNameContent, [2]string{commitA, commitA}, [2]string{"one", "one"}, "false", 1, "one"},
		{"content: same commit, new output", releaseNameContent, [2]string{commitA, commitA}, [2]string{"one", "two"}, "true", 2, "two"},
		{"content: new commit, same output", releaseNameContent, [2]string{commitA, commitB}, [2]string{"one", "one"}, "false", 1, "one"},
		{"content: no commit", releaseNameContent, [2]string{}, [2]string{"one", "two"}, "true", 2, "two"},
		{"content: invalid commit", releaseNameContent, [2]string{"not-a-commit", "not-a-commit"}, [2]string{"one", "one"}, "false", 1, "one"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runner := newPublisher(t, RunnerConfig{ReleaseName: tt.mode})
			require.Equal(t, "true", publish(t, runner, tt.commits[0], page(tt.pages[0])).changed)
			second := publish(t, runner, tt.commits[1], page(tt.pages[1]))
			require.Equal(t, tt.wantChanged, second.changed)
			require.Len(t, storedNames(t, runner), tt.wantReleases)
			require.Equal(t, tt.wantPublished, activePage(t, runner))
			require.Regexp(t, releasePattern, second.release)
			require.Equal(t, tt.mode == releaseNameContent, strings.HasPrefix(second.release, contentPrefix))
		})
	}
}

func TestFilesystemContentReleaseReturnsToEarlierOutput(t *testing.T) {
	runner := newPublisher(t, RunnerConfig{ReleaseName: releaseNameContent})
	first := publish(t, runner, commitA, page("one"))
	publish(t, runner, commitA, page("two"))
	require.Equal(t, publication{release: first.release, changed: "true"}, publish(t, runner, commitA, page("one")))
	require.Len(t, storedNames(t, runner), 2)
}

func TestFilesystemTreeDigestIdentifiesPathsAndContent(t *testing.T) {
	digest := func(t *testing.T, build func(root string)) string {
		t.Helper()
		root := t.TempDir()
		require.NoError(t, os.Mkdir(filepath.Join(root, "a"), 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(root, "a", "x"), []byte("12"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(root, "b"), []byte("3"), 0o600))
		build(root)
		sum, err := readTree(context.Background(), root, "", treeOptions{maxFiles: 10, maxBytes: 100})
		require.NoError(t, err)
		return sum
	}
	base := digest(t, func(string) {})
	require.Equal(t, base, digest(t, func(root string) {
		old := time.Unix(1, 0)
		require.NoError(t, os.Chtimes(filepath.Join(root, "b"), old, old))
		require.NoError(t, os.Chmod(filepath.Join(root, "b"), 0o400))
	}), "times and modes do not count")

	changes := map[string]func(root string){
		"byte": func(root string) {
			require.NoError(t, os.WriteFile(filepath.Join(root, "b"), []byte("4"), 0o600))
		},
		"path": func(root string) {
			require.NoError(t, os.Rename(filepath.Join(root, "b"), filepath.Join(root, "c")))
		},
		"file boundary": func(root string) {
			require.NoError(t, os.WriteFile(filepath.Join(root, "a", "x"), []byte("1"), 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(root, "b"), []byte("23"), 0o600))
		},
		"empty directory": func(root string) {
			require.NoError(t, os.Mkdir(filepath.Join(root, "empty"), 0o750))
		},
		"empty file instead of directory": func(root string) {
			require.NoError(t, os.WriteFile(filepath.Join(root, "empty"), nil, 0o600))
		},
	}
	seen := map[string]string{base: "base"}
	for name, change := range changes {
		sum := digest(t, change)
		require.NotContains(t, seen, sum, name)
		seen[sum] = name
	}
}

func TestFilesystemContentReleaseIsNamedAfterCopiedBytes(t *testing.T) {
	runner := newPublisher(t, RunnerConfig{ReleaseName: releaseNameContent})
	source := t.TempDir()
	file := filepath.Join(source, "index.html")
	require.NoError(t, os.WriteFile(file, []byte("one"), 0o600))
	before, err := runner.releaseName(context.Background(), nil, source)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(file, []byte("two"), 0o600))
	after, err := runner.releaseName(context.Background(), nil, source)
	require.NoError(t, err)

	// The second call finds the renamed release only after copying.
	for range 2 {
		stored, err := runner.storeRelease(context.Background(), source, before)
		require.NoError(t, err)
		require.Equal(t, after, stored)
		require.Equal(t, []string{after}, storedNames(t, runner))
	}
}

func TestFilesystemContentReleaseKeepsLimitsAndLinkRejection(t *testing.T) {
	runner := newPublisher(t, RunnerConfig{ReleaseName: releaseNameContent, MaxFiles: 1, MaxBytes: 3})
	publish(t, runner, "", page("one"))
	for name, prepare := range map[string]func(source string) error{
		"files": func(source string) error { return os.WriteFile(filepath.Join(source, "b"), nil, 0o600) },
		"bytes": func(source string) error {
			return os.WriteFile(filepath.Join(source, "index.html"), []byte("four"), 0o600)
		},
		"link": func(source string) error { return os.Symlink("index.html", filepath.Join(source, "alias")) },
	} {
		t.Run(name, func(t *testing.T) {
			input, w := filesystemInput(t, page("two"))
			defer func() { require.NoError(t, w.Close()) }()
			require.NoError(t, prepare(w.Dir()))
			require.Error(t, runner.Process(context.Background(), message.NewRunnerInput(input)))
			require.Equal(t, "one", activePage(t, runner))
			require.Len(t, storedNames(t, runner), 1)
		})
	}
}

func TestFilesystemFailedActivationReportsNoChange(t *testing.T) {
	runner := newPublisher(t, RunnerConfig{ReleaseName: releaseNameContent, KeepReleases: 1})
	// A directory cannot be replaced by the renamed link.
	require.NoError(t, os.MkdirAll(filepath.Join(runner.cfg.PublishPath, currentLink, "kept"), 0o750))
	input, w := filesystemInput(t, page("one"))
	defer func() { require.NoError(t, w.Close()) }()
	runnerInput := message.NewRunnerInput(input)
	require.Error(t, runner.Process(context.Background(), runnerInput))
	metadata, err := runnerInput.GetMetadata()
	require.NoError(t, err)
	require.NotContains(t, metadata, "filesystem.publish.changed")
	require.DirExists(t, filepath.Join(runner.cfg.PublishPath, currentLink, "kept"))
}

func TestFilesystemRetentionKeepsMostRecentlyActivated(t *testing.T) {
	for _, tt := range []struct {
		keep int
		want []string
	}{
		{0, []string{"one", "two", "three", "four"}},
		{1, []string{"four"}},
		{3, []string{"two", "three", "four"}},
		{9, []string{"one", "two", "three", "four"}},
	} {
		runner := newPublisher(t, RunnerConfig{ReleaseName: releaseNameContent, KeepReleases: tt.keep})
		names := map[string]string{}
		for i, content := range []string{"one", "two", "three", "four"} {
			release := publish(t, runner, "", page(content)).release
			names[content] = release
			setActivationTime(t, runner, release, time.Now().Add(time.Duration(i-10)*time.Minute))
		}
		want := make([]string, 0, len(tt.want))
		for _, content := range tt.want {
			want = append(want, names[content])
		}
		require.ElementsMatch(t, want, storedNames(t, runner), "keep %d", tt.keep)
	}
}

func TestFilesystemRetentionOrdersByLastActivation(t *testing.T) {
	runner := newPublisher(t, RunnerConfig{ReleaseName: releaseNameContent, KeepReleases: 2})
	one := publish(t, runner, "", page("one")).release
	setActivationTime(t, runner, one, time.Now().Add(-3*time.Hour))
	two := publish(t, runner, "", page("two")).release
	setActivationTime(t, runner, two, time.Now().Add(-2*time.Hour))
	require.Equal(t, one, publish(t, runner, "", page("one")).release)
	three := publish(t, runner, "", page("three")).release
	require.ElementsMatch(t, []string{one, three}, storedNames(t, runner))
}

func TestFilesystemRetentionNeverRemovesActiveRelease(t *testing.T) {
	runner := newPublisher(t, RunnerConfig{ReleaseName: releaseNameContent})
	publish(t, runner, "", page("one"))
	active := publish(t, runner, "", page("two")).release
	setActivationTime(t, runner, active, time.Unix(1, 0))
	runner.cfg.KeepReleases = 1
	// Retention also runs when nothing changed.
	require.Equal(t, publication{release: active, changed: "false"}, publish(t, runner, "", page("two")))
	require.Equal(t, []string{active}, storedNames(t, runner))
	require.Equal(t, "two", activePage(t, runner))
}

func TestFilesystemRetentionIgnoresUnknownEntries(t *testing.T) {
	runner := newPublisher(t, RunnerConfig{KeepReleases: 1})
	publish(t, runner, commitA, page("one"))
	releases := filepath.Join(runner.cfg.PublishPath, releasesDir)
	outside := filepath.Join(t.TempDir(), "outside")
	require.NoError(t, os.MkdirAll(filepath.Join(outside, "kept"), 0o750))
	require.NoError(t, os.Mkdir(filepath.Join(releases, "manual-backup"), 0o750))
	require.NoError(t, os.Mkdir(filepath.Join(releases, pruningPrefix+"notes"), 0o750))
	link := strings.Repeat("a", 40)
	require.NoError(t, os.Symlink(outside, filepath.Join(releases, link)))
	file := strings.Repeat("b", 40)
	require.NoError(t, os.WriteFile(filepath.Join(releases, file), nil, 0o600))

	publish(t, runner, commitB, page("two"))
	require.ElementsMatch(t, []string{commitB, "manual-backup", pruningPrefix + "notes", link, file}, storedNames(t, runner))
	require.DirExists(t, filepath.Join(outside, "kept"))
}

func TestFilesystemRetentionCompletesInterruptedDeletion(t *testing.T) {
	runner := newPublisher(t, RunnerConfig{ReleaseName: releaseNameContent, KeepReleases: 2})
	complete := map[string]string{"index.html": "one", "asset.css": "body{}"}
	one := publish(t, runner, "", complete).release
	publish(t, runner, "", page("two"))
	releases := filepath.Join(runner.cfg.PublishPath, releasesDir)
	partial := filepath.Join(releases, pruningPrefix+one)
	require.NoError(t, os.Rename(filepath.Join(releases, one), partial))
	require.NoError(t, os.Remove(filepath.Join(partial, "asset.css")))

	require.Equal(t, one, publish(t, runner, "", complete).release)
	require.FileExists(t, filepath.Join(runner.cfg.PublishPath, currentLink, "asset.css"))
	require.NoDirExists(t, partial)
	require.Len(t, storedNames(t, runner), 2)
}

func TestFilesystemRetentionErrorDoesNotFailPublication(t *testing.T) {
	runner := newPublisher(t, RunnerConfig{KeepReleases: 1})
	publish(t, runner, commitA, page("one"))
	// A file at the temporary name makes the rename before deletion fail.
	blocked := filepath.Join(runner.cfg.PublishPath, releasesDir, pruningPrefix+commitA)
	require.NoError(t, os.WriteFile(blocked, nil, 0o600))
	require.Error(t, pruneReleases(context.Background(), runner.cfg.PublishPath, commitB, 1))
	require.Equal(t, "true", publish(t, runner, commitB, page("two")).changed)
	require.Equal(t, "two", activePage(t, runner))
	require.DirExists(t, filepath.Join(runner.cfg.PublishPath, releasesDir, commitA))
}

func TestFilesystemConcurrentPublicationsKeepACompleteActiveRelease(t *testing.T) {
	public := filepath.Join(t.TempDir(), "public")
	pages := []string{"one", "two", "three", "four"}
	var group sync.WaitGroup
	for _, content := range pages {
		runner := newPublisher(t, RunnerConfig{PublishPath: public, ReleaseName: releaseNameContent, KeepReleases: 2})
		input, w := filesystemInput(t, page(content))
		t.Cleanup(func() { _ = w.Close() })
		group.Go(func() {
			for range 5 {
				if err := runner.Process(context.Background(), message.NewRunnerInput(input)); err != nil {
					t.Error(err)
				}
			}
		})
	}
	group.Wait()
	runner := newPublisher(t, RunnerConfig{PublishPath: public})
	require.Len(t, storedNames(t, runner), 2)
	require.True(t, slices.Contains(pages, activePage(t, runner)))
}
