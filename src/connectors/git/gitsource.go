package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/go-git/go-git/v5/plumbing/transport/http"
	"github.com/go-git/go-git/v5/plumbing/transport/ssh"
	"github.com/sandrolain/events-bridge/src/connectors"
	gitshared "github.com/sandrolain/events-bridge/src/connectors/git/shared"
	"github.com/sandrolain/events-bridge/src/message"
)

type SourceConfig struct {
	// RepositoryID identifies this source in the top-level workspace.repositories allowlist.
	RepositoryID string `mapstructure:"repositoryId"`

	// Path is the local directory path for the git repository
	Path string `mapstructure:"path" validate:"required"`

	// RemoteURL is the git remote URL (https:// or ssh://)
	RemoteURL string `mapstructure:"remoteUrl" validate:"required"`

	// Remote is the name of the git remote (default: "origin")
	Remote string `mapstructure:"remote" default:"origin" validate:"required"`

	// Branch is the git branch to monitor
	Branch string `mapstructure:"branch" validate:"required"`

	// Username for HTTPS authentication
	Username string `mapstructure:"username"`

	// Password for HTTPS authentication (supports secrets: plain, env:VAR, file:/path)
	Password string `mapstructure:"password"` //nolint:gosec // user-configured credential field

	// SubDir filters changes to a specific subdirectory
	SubDir string `mapstructure:"subdir"`

	// PollInterval is the duration between checks for new commits (0 means no polling)
	PollInterval time.Duration `mapstructure:"pollInterval" default:"10s" validate:"gte=0"`

	// SSH authentication fields

	// SSHKeyFile is the path to the SSH private key for authentication
	SSHKeyFile string `mapstructure:"sshKeyFile"`

	// SSHKeyPassphrase is the passphrase for the SSH private key (supports secrets)
	SSHKeyPassphrase string `mapstructure:"sshKeyPassphrase"`

	// SSHKnownHostsFile is the path to known_hosts file (optional, for host verification)
	SSHKnownHostsFile string `mapstructure:"sshKnownHostsFile"`
	// Timeout limits one clone or fetch.
	Timeout time.Duration `mapstructure:"timeout" default:"10m" validate:"gt=0"`

	// Security settings

	// StrictBranchValidation enables strict branch name validation (default: true)
	StrictBranchValidation bool `mapstructure:"strictBranchValidation" default:"true"`
}

func (*SourceConfig) SettlementCapabilities() connectors.SettlementCapabilities {
	return connectors.SettlementCapabilities{}
}

type GitSource struct {
	connectors.FaultGuard
	cfg          *SourceConfig
	slog         *slog.Logger
	c            chan *message.RunnerMessage
	mu           sync.Mutex
	lastHash     plumbing.Hash
	cancel       context.CancelFunc
	done         chan struct{}
	closeTimeout time.Duration
	cloneRepo    func(context.Context, string, bool, *git.CloneOptions) (*git.Repository, error)
}

func NewSourceConfig() any {
	return new(SourceConfig)
}

// validateBranchName validates a git branch name to prevent command injection
// and path traversal attacks.
// Allows alphanumeric characters, underscores, hyphens, and forward slashes.
func validateBranchName(branch string, strict bool) error {
	if branch == "" {
		return fmt.Errorf("branch name cannot be empty")
	}

	// Check for path traversal attempts
	if strings.Contains(branch, "..") {
		return fmt.Errorf("branch name contains path traversal sequence: %s", branch)
	}

	// Check for dangerous characters that could be used for command injection
	dangerousChars := []string{";", "&", "|", "$", "`", "(", ")", "<", ">", "\n", "\r", "\\", "\"", "'"}
	for _, char := range dangerousChars {
		if strings.Contains(branch, char) {
			return fmt.Errorf("branch name contains dangerous character: %s", char)
		}
	}

	if strict {
		// Strict mode: only allow safe characters
		// Pattern: alphanumeric, underscore, hyphen, forward slash
		matched, err := regexp.MatchString(`^[a-zA-Z0-9/_-]+$`, branch)
		if err != nil {
			return fmt.Errorf("branch name validation regex error: %w", err)
		}
		if !matched {
			return fmt.Errorf("branch name contains invalid characters (strict mode): %s", branch)
		}
	}

	// Additional checks for common injection patterns
	if strings.HasPrefix(branch, "-") {
		return fmt.Errorf("branch name cannot start with hyphen: %s", branch)
	}

	return nil
}

func (s *GitSource) buildAuthMethod() (transport.AuthMethod, error) {
	return gitshared.BuildAuth(gitshared.AuthConfig{
		SSHKeyFile:        s.cfg.SSHKeyFile,
		SSHKeyPassphrase:  s.cfg.SSHKeyPassphrase,
		SSHKnownHostsFile: s.cfg.SSHKnownHostsFile,
		Username:          s.cfg.Username,
		Password:          s.cfg.Password,
	})
}

func NewSource(anyCfg any) (connectors.Source, error) {
	cfg, ok := anyCfg.(*SourceConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}

	// Validate branch name to prevent command injection
	if err := validateBranchName(cfg.Branch, cfg.StrictBranchValidation); err != nil {
		return nil, fmt.Errorf("invalid branch name: %w", err)
	}

	return &GitSource{
		cfg:  cfg,
		slog: slog.Default().With("context", "Git Source"),
	}, nil
}

func (s *GitSource) SettlementCapabilities() connectors.SettlementCapabilities {
	return s.cfg.SettlementCapabilities()
}

func (s *GitSource) Produce(ctx context.Context, buffer int) (<-chan *message.RunnerMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done != nil {
		return nil, fmt.Errorf("git source already started")
	}
	ctx, s.cancel = context.WithCancel(ctx)
	s.done = make(chan struct{})
	s.slog = connectors.LoggerFromContext(ctx)
	s.c = make(chan *message.RunnerMessage, buffer)
	s.slog.Info("starting GIT source", "repo", s.cfg.Path, "remote", s.cfg.Remote, "branch", s.cfg.Branch, "subdir", s.cfg.SubDir)
	go s.pollLoop(ctx)
	return s.c, nil
}

func (s *GitSource) pollLoop(ctx context.Context) {
	defer s.Recover("Git source poll loop")
	defer close(s.done)
	defer close(s.c)
	defer s.cancel()

	if ctx.Err() != nil {
		return
	}
	s.checkForChanges(ctx)
	if ctx.Err() != nil || s.cfg.PollInterval <= 0 {
		return
	}
	ticker := time.NewTicker(s.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if ctx.Err() != nil {
				return
			}
			s.checkForChanges(ctx)
		}
	}
}

// prepareRepoPath ensures a valid repository path exists, creating temp dir if needed
func (s *GitSource) prepareRepoPath() (string, error) {
	repoPath := s.cfg.Path
	if repoPath == "" {
		tmpDir, err := os.MkdirTemp("", "gitsource-*")
		if err != nil {
			return "", fmt.Errorf("failed to create temp dir: %w", err)
		}
		repoPath = tmpDir
	}
	return repoPath, nil
}

// setAuthOnOptions applies authentication method to git options
func (s *GitSource) setAuthOnOptions(authMethod transport.AuthMethod, opts interface{}) {
	if authMethod == nil {
		return
	}

	if sshAuth, ok := authMethod.(*ssh.PublicKeys); ok {
		switch o := opts.(type) {
		case *git.CloneOptions:
			o.Auth = sshAuth
		case *git.FetchOptions:
			o.Auth = sshAuth
		}
	} else if httpAuth, ok := authMethod.(*http.BasicAuth); ok {
		switch o := opts.(type) {
		case *git.CloneOptions:
			o.Auth = httpAuth
		case *git.FetchOptions:
			o.Auth = httpAuth
		}
	}
}

// runGitNetwork limits a network call to timeout, when positive. It returns even when go-git
// ignores cancellation during SSH connection or handshake. An abandoned network goroutine may
// remain blocked until the transport returns. Its result is discarded, and the buffered channel
// lets it exit without a receiver.
func runGitNetwork(ctx context.Context, timeout time.Duration, call func(context.Context) (*git.Repository, error)) (*git.Repository, error) {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	type result struct {
		repo *git.Repository
		err  error
	}
	results := make(chan result, 1)
	go func() {
		repo, err := call(ctx)
		results <- result{repo: repo, err: err}
	}()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case got := <-results:
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return got.repo, got.err
	}
}

// openOrCloneRepo opens existing repository or clones a new one
func (s *GitSource) openOrCloneRepo(ctx context.Context, repoPath string, authMethod transport.AuthMethod) (*git.Repository, error) {
	if _, err := os.Stat(filepath.Join(repoPath, ".git")); os.IsNotExist(err) {
		// Clone if not present
		cloneOpts := &git.CloneOptions{
			URL:           s.cfg.RemoteURL,
			Progress:      nil,
			SingleBranch:  true,
			ReferenceName: plumbing.NewBranchReferenceName(s.cfg.Branch),
		}
		s.setAuthOnOptions(authMethod, cloneOpts)

		cloneRepo := s.cloneRepo
		if cloneRepo == nil {
			cloneRepo = git.PlainCloneContext
		}
		repo, err := runGitNetwork(ctx, s.cfg.Timeout, func(ctx context.Context) (*git.Repository, error) {
			return cloneRepo(ctx, repoPath, false, cloneOpts)
		})
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err != nil {
			return nil, fmt.Errorf("git clone error: %w", err)
		}
		return repo, nil
	}

	// Open existing and fetch
	repo, err := git.PlainOpen(repoPath)
	if err != nil {
		return nil, fmt.Errorf("cannot open repo: %w", err)
	}

	fetchOpts := &git.FetchOptions{
		RemoteName: s.cfg.Remote,
		Progress:   nil,
		Force:      true,
		Tags:       git.AllTags,
	}
	s.setAuthOnOptions(authMethod, fetchOpts)

	_, err = runGitNetwork(ctx, s.cfg.Timeout, func(ctx context.Context) (*git.Repository, error) {
		return repo, repo.FetchContext(ctx, fetchOpts)
	})
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil && err != git.NoErrAlreadyUpToDate {
		s.slog.Warn("failed to fetch repository", "error", err)
	}
	return repo, nil
}

// getNewReference retrieves the remote branch reference
func (s *GitSource) getNewReference(repo *git.Repository) (plumbing.Hash, error) {
	remoteName := s.cfg.Remote
	if remoteName == "" {
		remoteName = "origin"
	}
	refName := fmt.Sprintf("refs/remotes/%s/%s", remoteName, s.cfg.Branch)
	newRef, err := repo.Reference(plumbing.ReferenceName(refName), true)
	if err != nil {
		return plumbing.ZeroHash, fmt.Errorf("cannot get ref: %w", err)
	}
	return newRef.Hash(), nil
}

// commitFileChanges compares a commit with its first parent, or an empty tree for a root commit.
func commitFileChanges(ctx context.Context, c *object.Commit) (object.Changes, error) {
	tree, err := c.Tree()
	if err != nil {
		return nil, err
	}
	parentTree := &object.Tree{}
	if c.NumParents() > 0 {
		parent, err := c.Parent(0)
		if err != nil {
			return nil, err
		}
		parentTree, err = parent.Tree()
		if err != nil {
			return nil, err
		}
	}
	return object.DiffTreeContext(ctx, parentTree, tree)
}

// processCommitFiles extracts file changes from a commit matching the configured subdir.
func (s *GitSource) processCommitFiles(ctx context.Context, c *object.Commit, changes *[]map[string]interface{}, found *bool) error {
	files, err := commitFileChanges(ctx, c)
	if err != nil {
		return fmt.Errorf("failed to diff commit %s: %w", c.Hash, err)
	}

	subdir := path.Clean(strings.Trim(s.cfg.SubDir, "/"))
	appendPath := func(name string) {
		if name == "" || (subdir != "." && name != subdir && !strings.HasPrefix(name, subdir+"/")) {
			return
		}
		*found = true
		*changes = append(*changes, map[string]interface{}{
			"commit":  c.Hash.String(),
			"message": c.Message,
			"author":  c.Author.Name,
			"email":   c.Author.Email,
			"when":    c.Author.When,
			"file":    name,
		})
	}
	for _, file := range files {
		appendPath(file.From.Name)
		if file.To.Name != file.From.Name {
			appendPath(file.To.Name)
		}
	}
	return ctx.Err()
}

// collectCommitChanges iterates commits and collects file changes
func (s *GitSource) collectCommitChanges(ctx context.Context, repo *git.Repository, oldHash, newHash plumbing.Hash) ([]map[string]interface{}, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	newCommit, err := repo.CommitObject(newHash)
	if err != nil {
		return nil, false, fmt.Errorf("cannot get new commit: %w", err)
	}

	var changes []map[string]interface{}
	found := false
	var ignore []plumbing.Hash
	if !oldHash.IsZero() {
		oldIter, err := repo.Log(&git.LogOptions{From: oldHash})
		if err != nil {
			s.slog.Warn("cannot read old commit, processing only new commit", "commit", oldHash.String(), "error", err)
			err = s.processCommitFiles(ctx, newCommit, &changes, &found)
			return changes, found, err
		}
		defer oldIter.Close()
		if err := oldIter.ForEach(func(c *object.Commit) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			ignore = append(ignore, c.Hash)
			return nil
		}); err != nil {
			return nil, false, fmt.Errorf("failed to iterate old commits: %w", err)
		}
	}

	cIter := object.NewCommitPreorderIter(newCommit, nil, ignore)
	defer cIter.Close()

	if err := cIter.ForEach(func(c *object.Commit) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return s.processCommitFiles(ctx, c, &changes, &found)
	}); err != nil {
		return nil, false, fmt.Errorf("failed to iterate commits: %w", err)
	}

	return changes, found, ctx.Err()
}

func (s *GitSource) checkForChanges(ctx context.Context) {
	// Prepare repository path
	repoPath, err := s.prepareRepoPath()
	if err != nil {
		s.slog.Error("failed to prepare repo path", "err", err)
		return
	}

	// Build authentication method
	authMethod, err := s.buildAuthMethod()
	if err != nil {
		s.slog.Error("failed to build authentication", "err", err)
		return
	}

	// Open or clone repository
	repo, err := s.openOrCloneRepo(ctx, repoPath, authMethod)
	if err != nil {
		s.slog.Error("failed to access repository", "err", err)
		return
	}

	if ctx.Err() != nil {
		return
	}

	// Get new reference hash
	newHash, err := s.getNewReference(repo)
	if err != nil {
		s.slog.Error("failed to get reference", "err", err)
		return
	}

	// Check if hash changed
	s.mu.Lock()
	oldHash := s.lastHash
	if oldHash == newHash {
		s.mu.Unlock()
		return // no changes
	}
	s.mu.Unlock()

	// Collect changes from commits
	changes, found, err := s.collectCommitChanges(ctx, repo, oldHash, newHash)
	if err != nil {
		s.slog.Warn("failed to collect commit changes", "error", err)
		return
	}
	if ctx.Err() != nil {
		return
	}
	if found {
		msg := &GitMessage{
			changes:       changes,
			repositoryID:  s.cfg.RepositoryID,
			repositoryURL: s.cfg.RemoteURL,
			commitHash:    newHash.String(),
		}
		s.slog.Info("Git trigger received", "event_id", string(msg.GetID()), "commit", newHash.String(), "change_count", len(changes))
		select {
		case s.c <- message.NewRunnerMessage(msg):
		case <-ctx.Done():
			return
		}
	}
	s.mu.Lock()
	s.lastHash = newHash
	s.mu.Unlock()
}

func (s *GitSource) Close() error {
	s.mu.Lock()
	cancel, done := s.cancel, s.done
	s.mu.Unlock()
	if cancel != nil {
		cancel()
		timeout := s.closeTimeout
		if timeout <= 0 {
			timeout = 5 * time.Second
		}
		select {
		case <-done:
		case <-time.After(timeout):
			return fmt.Errorf("git source close timed out after %s waiting for poll loop", timeout)
		}
	}
	return nil
}

// StableEventID marks GetID as usable for deduplication.
func (*GitSource) StableEventID() {}
