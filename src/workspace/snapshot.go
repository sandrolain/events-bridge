package workspace

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
)

const DefaultMaxSnapshotBytes int64 = 128 << 20

// NewGitSnapshot materializes a full commit from an already configured local repository.
func NewGitSnapshot(
	ctx context.Context,
	parent string,
	repositoryID string,
	repositoryPath string,
	commitID string,
	policy Policy,
	maxSnapshotBytes int64,
	audit Auditor,
) (*Workspace, error) {
	if ctx == nil {
		return nil, fmt.Errorf("snapshot context cannot be nil")
	}
	if repositoryID == "" {
		return nil, fmt.Errorf("repository ID cannot be empty")
	}
	hashLength := len(plumbing.ZeroHash.String())
	if len(commitID) != hashLength {
		return nil, fmt.Errorf("commit must be a full %d-character hash", hashLength)
	}
	if _, err := hex.DecodeString(commitID); err != nil {
		return nil, fmt.Errorf("invalid commit hash: %w", err)
	}
	if maxSnapshotBytes <= 0 {
		maxSnapshotBytes = DefaultMaxSnapshotBytes
	}
	repo, err := git.PlainOpen(repositoryPath)
	if err != nil {
		return nil, fmt.Errorf("open configured repository %q: %w", repositoryID, err)
	}
	commit, err := repo.CommitObject(plumbing.NewHash(commitID))
	if err != nil {
		return nil, fmt.Errorf("resolve commit %s in repository %q: %w", commitID, repositoryID, err)
	}
	tree, err := commit.Tree()
	if err != nil {
		return nil, fmt.Errorf("read commit tree %s: %w", commitID, err)
	}
	ref := SnapshotRef{RepositoryID: repositoryID, Commit: commit.Hash.String()}
	w, err := newTemp(parent, policy, audit, ref)
	if err != nil {
		return nil, err
	}
	w.patchDir, err = os.MkdirTemp(parent, "events-bridge-patch-")
	if err != nil {
		return failedSnapshot(w, fmt.Errorf("create patch workspace: %w", err))
	}
	w.patchRepo, err = git.PlainInit(w.patchDir, false)
	if err != nil {
		return failedSnapshot(w, fmt.Errorf("initialize patch workspace: %w", err))
	}
	patchWorktree, err := w.patchRepo.Worktree()
	if err != nil {
		return failedSnapshot(w, fmt.Errorf("open patch worktree: %w", err))
	}
	w.baseFiles = make(map[string]struct{})
	w.maxSnapshotBytes = maxSnapshotBytes
	if err := materializeTree(ctx, tree, "", w, patchWorktree, maxSnapshotBytes, new(int64)); err != nil {
		return failedSnapshot(w, err)
	}
	baseHash, err := patchWorktree.Commit("workspace snapshot base", &git.CommitOptions{
		AllowEmptyCommits: true,
		Author: &object.Signature{
			Name:  "Events Bridge",
			Email: "events-bridge@localhost",
			When:  time.Now(),
		},
	})
	if err != nil {
		return failedSnapshot(w, fmt.Errorf("commit patch baseline: %w", err))
	}
	baseCommit, err := w.patchRepo.CommitObject(baseHash)
	if err != nil {
		return failedSnapshot(w, fmt.Errorf("read patch baseline: %w", err))
	}
	w.patchBaseCommit = baseHash.String()
	w.baseTree, err = baseCommit.Tree()
	if err != nil {
		return failedSnapshot(w, fmt.Errorf("read patch baseline tree: %w", err))
	}
	return w, nil
}

func failedSnapshot(w *Workspace, cause error) (*Workspace, error) {
	return nil, errors.Join(cause, w.Close())
}

//nolint:gocognit // This traversal keeps symlink/submodule rejection and byte accounting explicit.
func materializeTree(ctx context.Context, tree *object.Tree, prefix string, w *Workspace, patchWorktree *git.Worktree, maxBytes int64, total *int64) error {
	for _, entry := range tree.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !fs.ValidPath(entry.Name) || strings.Contains(entry.Name, "/") || entry.Name == "." {
			return fmt.Errorf("snapshot contains invalid path component %q", entry.Name)
		}
		name := entry.Name
		if prefix != "" {
			name = path.Join(prefix, name)
		}
		switch entry.Mode {
		case filemode.Dir:
			nested, err := tree.Tree(entry.Name)
			if err != nil {
				return fmt.Errorf("read snapshot directory %q: %w", name, err)
			}
			if err := materializeTree(ctx, nested, name, w, patchWorktree, maxBytes, total); err != nil {
				return err
			}
		case filemode.Submodule:
			return fmt.Errorf("snapshot contains unsupported submodule %q", name)
		case filemode.Symlink:
			return fmt.Errorf("snapshot contains unsupported symlink %q", name)
		default:
			file, err := tree.File(entry.Name)
			if err != nil {
				return fmt.Errorf("read snapshot file %q: %w", name, err)
			}
			if file.Size > maxBytes-*total {
				return fmt.Errorf("snapshot exceeds %d bytes at %q", maxBytes, name)
			}
			reader, err := file.Reader()
			if err != nil {
				return fmt.Errorf("open snapshot file %q: %w", name, err)
			}
			data, readErr := io.ReadAll(io.LimitReader(reader, maxBytes-*total+1))
			closeErr := reader.Close()
			if readErr != nil {
				return fmt.Errorf("read snapshot file %q: %w", name, readErr)
			}
			if closeErr != nil {
				return fmt.Errorf("close snapshot file %q: %w", name, closeErr)
			}
			if int64(len(data)) > maxBytes-*total {
				return fmt.Errorf("snapshot exceeds %d bytes at %q", maxBytes, name)
			}
			if err := w.materializeFile(name, data); err != nil {
				return fmt.Errorf("materialize snapshot file %q: %w", name, err)
			}
			scratchPath := filepath.Join(w.patchDir, filepath.FromSlash(name))
			if err := os.MkdirAll(filepath.Dir(scratchPath), 0o750); err != nil {
				return fmt.Errorf("create patch directory for %q: %w", name, err)
			}
			if err := os.WriteFile(scratchPath, data, 0o600); err != nil {
				return fmt.Errorf("write patch baseline file %q: %w", name, err)
			}
			if err := patchWorktree.AddWithOptions(&git.AddOptions{Path: name, SkipStatus: true}); err != nil {
				return fmt.Errorf("add patch baseline file %q: %w", name, err)
			}
			w.baseFiles[name] = struct{}{}
			*total += int64(len(data))
		}
	}
	return nil
}
