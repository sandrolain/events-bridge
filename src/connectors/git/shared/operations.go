package shared

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"strings"

	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/transport"
	githttp "github.com/go-git/go-git/v5/plumbing/transport/http"
	"github.com/go-git/go-git/v5/plumbing/transport/ssh"
	"github.com/sandrolain/events-bridge/src/common/secrets"
)

type AuthConfig struct {
	SSHKeyFile        string
	SSHKeyPassphrase  string
	SSHKnownHostsFile string
	Username          string
	Password          string
}

// BuildAuth resolves the Git connector's configured SSH or HTTP credentials.
func BuildAuth(cfg AuthConfig) (transport.AuthMethod, error) {
	if cfg.SSHKeyFile != "" {
		passphrase := ""
		if cfg.SSHKeyPassphrase != "" {
			resolved, err := secrets.Resolve(cfg.SSHKeyPassphrase)
			if err != nil {
				return nil, fmt.Errorf("resolve SSH passphrase: %w", err)
			}
			passphrase = resolved
		}
		auth, err := ssh.NewPublicKeysFromFile("git", cfg.SSHKeyFile, passphrase)
		if err != nil {
			return nil, fmt.Errorf("load SSH key: %w", err)
		}
		if cfg.SSHKnownHostsFile != "" {
			auth.HostKeyCallback, err = ssh.NewKnownHostsCallback(cfg.SSHKnownHostsFile)
			if err != nil {
				return nil, fmt.Errorf("load known_hosts: %w", err)
			}
		}
		return auth, nil
	}
	if cfg.Username != "" && cfg.Password != "" {
		password, err := secrets.Resolve(cfg.Password)
		if err != nil {
			return nil, fmt.Errorf("resolve password: %w", err)
		}
		return &githttp.BasicAuth{Username: cfg.Username, Password: password}, nil
	}
	return nil, nil
}

// IsCommitHash reports whether value is a full Git object hash.
func IsCommitHash(value string) bool {
	if len(value) != len(plumbing.ZeroHash.String()) {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

// ResolveCommit returns the exact commit when reference is a full hash, or HEAD
// when the caller has already checked out the requested branch.
func ResolveCommit(repository *git.Repository, reference string) (*object.Commit, error) {
	if IsCommitHash(reference) {
		return repository.CommitObject(plumbing.NewHash(reference))
	}
	head, err := repository.Head()
	if err != nil {
		return nil, err
	}
	return repository.CommitObject(head.Hash())
}

type SnapshotLimits struct {
	MaxFiles int
	MaxBytes int64
}

type SnapshotWriter func(context.Context, string, []byte, os.FileMode) error

// StreamWriter copies one file from src. A positive maxBytes is the most bytes it may write, and it
// returns an error beyond that. It returns the number of bytes written.
type StreamWriter func(ctx context.Context, name string, src io.Reader, mode os.FileMode, maxBytes int64) (int64, error)

// MaterializeTree writes a Git tree through a caller-owned writer, rejecting
// links and submodules and enforcing actual file and byte limits.
func MaterializeTree(ctx context.Context, tree *object.Tree, destination string, limits SnapshotLimits, write SnapshotWriter) error {
	if write == nil {
		return errors.New("git snapshot writer is required")
	}
	// The buffered writer needs the whole file in memory, so the bounded read happens here.
	stream := func(ctx context.Context, name string, src io.Reader, mode os.FileMode, maxBytes int64) (int64, error) {
		reader := src
		if maxBytes > 0 {
			reader = io.LimitReader(src, maxBytes+1)
		}
		data, err := io.ReadAll(reader)
		if err != nil {
			return 0, err
		}
		if maxBytes > 0 && int64(len(data)) > maxBytes {
			return 0, fmt.Errorf("file exceeds %d bytes", maxBytes)
		}
		return int64(len(data)), write(ctx, name, data, mode)
	}
	return MaterializeTreeStream(ctx, tree, destination, limits, stream)
}

// MaterializeTreeStream writes a Git tree through a streaming writer. File contents are never held
// in memory as a whole, so large files stay bounded by the writer's byte budget only.
func MaterializeTreeStream(ctx context.Context, tree *object.Tree, destination string, limits SnapshotLimits, write StreamWriter) error {
	if write == nil {
		return errors.New("git snapshot writer is required")
	}
	state := materializeState{limits: limits, stream: write}
	return state.walk(ctx, tree, "", destination)
}

type materializeState struct {
	limits SnapshotLimits
	stream StreamWriter
	files  int
	bytes  int64
}

func (s *materializeState) walk(ctx context.Context, tree *object.Tree, prefix, destination string) error {
	for _, entry := range tree.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !fs.ValidPath(entry.Name) || strings.Contains(entry.Name, "/") || entry.Name == "." {
			return fmt.Errorf("git tree contains invalid path component %q", entry.Name)
		}
		if err := s.materializeEntry(ctx, tree, entry, path.Join(prefix, entry.Name), destination); err != nil {
			return err
		}
	}
	return nil
}

func (s *materializeState) materializeEntry(ctx context.Context, tree *object.Tree, entry object.TreeEntry, name, destination string) error {
	if entry.Mode == filemode.Dir {
		nested, err := tree.Tree(entry.Name)
		if err != nil {
			return fmt.Errorf("read git directory %q: %w", name, err)
		}
		return s.walk(ctx, nested, name, destination)
	}
	if entry.Mode == filemode.Submodule || entry.Mode == filemode.Symlink {
		return fmt.Errorf("git snapshot contains unsupported entry %q", name)
	}
	return s.materializeFile(ctx, tree, entry, name, destination)
}

func (s *materializeState) materializeFile(ctx context.Context, tree *object.Tree, entry object.TreeEntry, name, destination string) error {
	if s.limits.MaxFiles > 0 && s.files >= s.limits.MaxFiles {
		return fmt.Errorf("git snapshot exceeds %d files at %q", s.limits.MaxFiles, name)
	}
	file, err := tree.File(entry.Name)
	if err != nil {
		return fmt.Errorf("read git file %q: %w", name, err)
	}
	remaining := s.limits.MaxBytes - s.bytes
	if s.limits.MaxBytes > 0 && file.Size > remaining {
		return fmt.Errorf("git snapshot exceeds %d bytes at %q", s.limits.MaxBytes, name)
	}
	reader, err := file.Reader()
	if err != nil {
		return fmt.Errorf("open git file %q: %w", name, err)
	}
	mode := os.FileMode(0o600)
	if entry.Mode == filemode.Executable {
		mode = 0o700
	}
	var maxBytes int64
	if s.limits.MaxBytes > 0 {
		maxBytes = remaining
	}
	written, err := s.stream(ctx, path.Join(destination, name), reader, mode, maxBytes)
	closeErr := reader.Close()
	if err := errors.Join(err, closeErr); err != nil {
		return fmt.Errorf("write git file %q: %w", name, err)
	}
	s.files++
	s.bytes += written
	return nil
}
