package main

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/workspace"
	"github.com/stretchr/testify/require"
)

func TestRunnerCanRebuildAfterClose(t *testing.T) {
	repositoryPath := t.TempDir()
	repo, err := git.PlainInit(repositoryPath, false)
	require.NoError(t, err)
	filePath := filepath.Join(repositoryPath, "fixture.txt")
	require.NoError(t, os.WriteFile(filePath, []byte("fixture"), 0o600))
	worktree, err := repo.Worktree()
	require.NoError(t, err)
	_, err = worktree.Add("fixture.txt")
	require.NoError(t, err)
	commit, err := worktree.Commit("fixture", &git.CommitOptions{Author: &object.Signature{Name: "test", Email: "test@example.invalid", When: time.Now()}})
	require.NoError(t, err)
	repositoryURL := (&url.URL{Scheme: "file", Path: repositoryPath}).String()
	cfg := &GitRunnerConfig{URIPath: "repository", AllowedRepositories: []string{repositoryURL}, Destination: "source"}
	baseline := runtime.NumGoroutine()
	for i := 0; i < 3; i++ {
		runner, err := NewRunner(cfg)
		require.NoError(t, err)
		w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}}, nil)
		require.NoError(t, err)
		input := message.NewRunnerMessage(testutil.NewAdapter(nil, map[string]string{"repository": repositoryURL + "?ref=" + commit.String()}))
		input.SetWorkspace(w)
		require.NoError(t, runner.Process(context.Background(), message.NewRunnerInput(input)))
		_, err = w.ReadFile("source/fixture.txt")
		require.NoError(t, err)
		require.NoError(t, runner.Close())
		require.NoError(t, w.Close())
	}
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= baseline+1 }, time.Second, 10*time.Millisecond)
}

func TestSourceCanRebuildAfterCloseWithoutDrainingMessages(t *testing.T) {
	remotePath := filepath.Join(t.TempDir(), "remote.git")
	require.NoError(t, os.Mkdir(remotePath, 0o700))
	initBareRepo(t, remotePath)
	workPath := filepath.Join(t.TempDir(), "work")
	require.NoError(t, os.Mkdir(workPath, 0o700))
	initWorkRepo(t, workPath)
	require.NoError(t, os.WriteFile(filepath.Join(workPath, "fixture.txt"), []byte("fixture"), 0o600))
	mustRunGit(t, workPath, "add", ".")
	mustRunGit(t, workPath, "commit", "-m", "seed", gitAuthorArg)
	mustRunGit(t, workPath, "remote", "add", "origin", remotePath)
	mustRunGit(t, workPath, "push", "origin", gitBranch)
	cfg := &SourceConfig{Path: filepath.Join(t.TempDir(), "clone"), RemoteURL: remotePath, Remote: "origin", Branch: gitBranch, StrictBranchValidation: true}
	baseline := runtime.NumGoroutine()
	for i := 0; i < 3; i++ {
		source, err := NewSource(cfg)
		require.NoError(t, err)
		_, err = source.Produce(context.Background(), 0)
		require.NoError(t, err)
		require.NoError(t, source.Close())
	}
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= baseline+1 }, time.Second, 10*time.Millisecond)
}
