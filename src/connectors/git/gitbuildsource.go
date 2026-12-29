package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/config"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/sandrolain/events-bridge/src/buildsource/snapshot"
	"github.com/sandrolain/events-bridge/src/connectors"
	gitshared "github.com/sandrolain/events-bridge/src/connectors/git/shared"
)

type GitBuildSourceConfig struct {
	RepositoryPath    string `mapstructure:"repositoryPath" validate:"required"`
	RemoteURL         string `mapstructure:"remoteUrl" validate:"required"`
	Remote            string `mapstructure:"remote" default:"origin" validate:"required"`
	Branch            string `mapstructure:"branch" validate:"required"`
	SubDir            string `mapstructure:"subdir"`
	Username          string `mapstructure:"username"`
	Password          string `mapstructure:"password"`
	SSHKeyFile        string `mapstructure:"sshKeyFile"`
	SSHKeyPassphrase  string `mapstructure:"sshKeyPassphrase"`
	SSHKnownHostsFile string `mapstructure:"sshKnownHostsFile"`
	// Timeout limits one clone or fetch.
	Timeout  time.Duration `mapstructure:"timeout" default:"10m" validate:"gt=0"`
	MaxFiles int           `mapstructure:"maxFiles" default:"20000" validate:"gt=0"`
	MaxBytes int64         `mapstructure:"maxBytes" default:"268435456" validate:"gt=0"`
}

type GitBuildSource struct {
	cfg       *GitBuildSourceConfig
	remoteURL string
}

func NewBuildSourceConfig() any { return new(GitBuildSourceConfig) }

func NewBuildSource(anyCfg any) (connectors.BuildSource, error) {
	cfg, ok := anyCfg.(*GitBuildSourceConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if err := validateBranchName(cfg.Branch, true); err != nil {
		return nil, fmt.Errorf("invalid build-source branch: %w", err)
	}
	if err := validateBuildSourceSubDir(cfg.SubDir); err != nil {
		return nil, fmt.Errorf("invalid Git build-source subdir: %w", err)
	}
	if (cfg.Username == "") != (cfg.Password == "") {
		return nil, errors.New("git HTTP authentication requires both username and password")
	}
	if cfg.SSHKeyFile == "" && (cfg.SSHKeyPassphrase != "" || cfg.SSHKnownHostsFile != "") {
		return nil, errors.New("git SSH options require sshKeyFile")
	}
	if cfg.SSHKeyFile != "" && cfg.Username != "" {
		return nil, errors.New("git build source accepts either SSH or HTTP credentials, not both")
	}
	if cfg.Remote == "" {
		cfg.Remote = "origin"
	}
	if cfg.MaxFiles <= 0 {
		cfg.MaxFiles = 20000
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = 256 << 20
	}
	if !filepath.IsAbs(cfg.RepositoryPath) || filepath.Clean(cfg.RepositoryPath) != cfg.RepositoryPath {
		return nil, errors.New("repositoryPath must be an absolute, clean path")
	}
	remoteURL, err := canonicalRepository(cfg.RemoteURL)
	if err != nil {
		return nil, fmt.Errorf("invalid Git build-source URL: %w", err)
	}
	if remoteURL != cfg.RemoteURL {
		return nil, errors.New("remoteUrl must be a canonical Git repository URL")
	}
	return &GitBuildSource{cfg: cfg, remoteURL: remoteURL}, nil
}

func validateBuildSourceSubDir(subdir string) error {
	if subdir == "" || subdir == "." {
		return nil
	}
	if strings.Contains(subdir, "\\") || path.IsAbs(subdir) || isWindowsAbsolutePath(subdir) || path.Clean(subdir) != subdir {
		return errors.New("must be a clean repository-relative path")
	}
	for _, segment := range strings.Split(subdir, "/") {
		if segment == ".." || segment == ".git" {
			return fmt.Errorf("contains disallowed path segment %q", segment)
		}
	}
	return nil
}

func isWindowsAbsolutePath(value string) bool {
	return len(value) >= 2 && ((value[0] >= 'a' && value[0] <= 'z') || (value[0] >= 'A' && value[0] <= 'Z')) && value[1] == ':'
}

func (*GitBuildSource) Close() error { return nil }

func (s *GitBuildSource) Snapshot(ctx context.Context, destination string) (connectors.BuildSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return connectors.BuildSnapshot{}, err
	}
	if empty, err := snapshot.IsEmptyDirectory(destination); err != nil {
		return connectors.BuildSnapshot{}, fmt.Errorf("validate Git snapshot destination: %w", err)
	} else if !empty {
		return connectors.BuildSnapshot{}, errors.New("git snapshot destination must be empty")
	}
	repository, err := s.openOrFetch(ctx)
	if err != nil {
		return connectors.BuildSnapshot{}, err
	}
	ref := plumbing.ReferenceName(fmt.Sprintf("refs/remotes/%s/%s", s.cfg.Remote, s.cfg.Branch))
	branch, err := repository.Reference(ref, true)
	if err != nil {
		return connectors.BuildSnapshot{}, fmt.Errorf("resolve Git branch %q: %w", s.cfg.Branch, err)
	}
	commit, err := gitshared.ResolveCommit(repository, branch.Hash().String())
	if err != nil {
		return connectors.BuildSnapshot{}, fmt.Errorf("resolve Git commit %s: %w", branch.Hash(), err)
	}
	if err := s.materialize(ctx, commit, destination); err != nil {
		return connectors.BuildSnapshot{}, errors.Join(err, snapshot.Discard(destination))
	}
	return connectors.BuildSnapshot{Directory: destination, Revision: commit.Hash.String()}, nil
}

// WatchRevisions reports revisions of the configured reference until ctx ends,
// retrying failed callbacks on subsequent polls.
func (s *GitBuildSource) WatchRevisions(ctx context.Context, interval time.Duration, onChange func(string) error, onError func(error)) error {
	return connectors.PollRevisions(ctx, s, interval, onChange, onError)
}

// Revision reports the commit the configured branch points to, after fetching it, without
// materializing the tree.
func (s *GitBuildSource) Revision(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	repository, err := s.openOrFetch(ctx)
	if err != nil {
		return "", err
	}
	ref := plumbing.ReferenceName(fmt.Sprintf("refs/remotes/%s/%s", s.cfg.Remote, s.cfg.Branch))
	branch, err := repository.Reference(ref, true)
	if err != nil {
		return "", fmt.Errorf("resolve Git branch %q: %w", s.cfg.Branch, err)
	}
	commit, err := gitshared.ResolveCommit(repository, branch.Hash().String())
	if err != nil {
		return "", fmt.Errorf("resolve Git commit %s: %w", branch.Hash(), err)
	}
	return commit.Hash.String(), nil
}

func (s *GitBuildSource) openOrFetch(ctx context.Context) (*git.Repository, error) {
	if err := os.MkdirAll(filepath.Dir(s.cfg.RepositoryPath), 0o700); err != nil {
		return nil, fmt.Errorf("create Git repository parent: %w", err)
	}
	if info, err := os.Lstat(s.cfg.RepositoryPath); err == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return nil, errors.New("repositoryPath must be a directory, not a symlink")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("inspect Git repository path: %w", err)
	} else if err := os.Mkdir(s.cfg.RepositoryPath, 0o700); err != nil {
		return nil, fmt.Errorf("create Git repository path: %w", err)
	}

	auth, err := gitshared.BuildAuth(gitshared.AuthConfig{
		SSHKeyFile:        s.cfg.SSHKeyFile,
		SSHKeyPassphrase:  s.cfg.SSHKeyPassphrase,
		SSHKnownHostsFile: s.cfg.SSHKnownHostsFile,
		Username:          s.cfg.Username,
		Password:          s.cfg.Password,
	})
	if err != nil {
		return nil, fmt.Errorf("configure Git authentication: %w", err)
	}
	cloneURL, err := protectedGitURL(s.remoteURL)
	if err != nil {
		return nil, fmt.Errorf("protect Git repository transport: %w", err)
	}
	gitDir := filepath.Join(s.cfg.RepositoryPath, ".git")
	if info, err := os.Lstat(gitDir); errors.Is(err, os.ErrNotExist) {
		if entries, readErr := os.ReadDir(s.cfg.RepositoryPath); readErr != nil {
			return nil, fmt.Errorf("read Git repository path: %w", readErr)
		} else if len(entries) != 0 {
			return nil, errors.New("repositoryPath must be empty before initial clone")
		}
		repository, err := runGitNetwork(ctx, s.cfg.Timeout, func(ctx context.Context) (*git.Repository, error) {
			return git.PlainCloneContext(ctx, s.cfg.RepositoryPath, false, &git.CloneOptions{
				URL:           cloneURL,
				Auth:          auth,
				SingleBranch:  true,
				ReferenceName: plumbing.NewBranchReferenceName(s.cfg.Branch),
			})
		})
		if err != nil {
			return nil, fmt.Errorf("clone Git build source: %w", err)
		}
		return repository, nil
	} else if err != nil {
		return nil, fmt.Errorf("inspect Git repository metadata: %w", err)
	} else if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("git repository metadata must be a directory, not a symlink")
	}
	repository, err := git.PlainOpen(s.cfg.RepositoryPath)
	if err != nil {
		return nil, fmt.Errorf("open Git build-source repository: %w", err)
	}
	remote, err := repository.Remote(s.cfg.Remote)
	if err != nil {
		return nil, fmt.Errorf("find Git remote %q: %w", s.cfg.Remote, err)
	}
	if len(remote.Config().URLs) != 1 || remote.Config().URLs[0] != cloneURL {
		return nil, fmt.Errorf("git remote %q does not match configured remoteUrl", s.cfg.Remote)
	}
	refSpec := config.RefSpec(fmt.Sprintf("+refs/heads/%s:refs/remotes/%s/%s", s.cfg.Branch, s.cfg.Remote, s.cfg.Branch))
	_, err = runGitNetwork(ctx, s.cfg.Timeout, func(ctx context.Context) (*git.Repository, error) {
		return repository, repository.FetchContext(ctx, &git.FetchOptions{
			RemoteName: s.cfg.Remote,
			Auth:       auth,
			RefSpecs:   []config.RefSpec{refSpec},
			Force:      true,
		})
	})
	if err != nil && !errors.Is(err, git.NoErrAlreadyUpToDate) {
		return nil, fmt.Errorf("fetch Git branch %q: %w", s.cfg.Branch, err)
	}
	return repository, nil
}

func (s *GitBuildSource) materialize(ctx context.Context, commit *object.Commit, destination string) (err error) {
	writer, err := snapshot.NewWriter(destination)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, writer.Close()) }()
	tree, err := commit.Tree()
	if err != nil {
		return fmt.Errorf("read Git tree %s: %w", commit.Hash, err)
	}
	if s.cfg.SubDir != "" && s.cfg.SubDir != "." {
		for _, segment := range strings.Split(s.cfg.SubDir, "/") {
			tree, err = tree.Tree(segment)
			if err != nil {
				return fmt.Errorf("subdir %q of Git build source is missing or is not a directory (at %q): %w", s.cfg.SubDir, segment, err)
			}
		}
	}
	if err := gitshared.MaterializeTreeStream(ctx, tree, ".", gitshared.SnapshotLimits{
		MaxFiles: s.cfg.MaxFiles,
		MaxBytes: s.cfg.MaxBytes,
	}, func(ctx context.Context, name string, src io.Reader, mode os.FileMode, maxBytes int64) (int64, error) {
		return writer.WriteStream(ctx, name, src, mode, maxBytes)
	}); err != nil {
		return fmt.Errorf("materialize Git commit %s: %w", commit.Hash, err)
	}
	return nil
}
