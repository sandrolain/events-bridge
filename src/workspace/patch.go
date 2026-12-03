package workspace

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"time"

	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
)

// Patch returns a bounded Git diff between the snapshot commit and current workspace files.
func (w *Workspace) Patch(ctx context.Context, maxBytes int64) ([]byte, string, error) {
	w.patchMu.Lock()
	defer w.patchMu.Unlock()
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	if w.policy.MaxPatch > 0 && maxBytes > w.policy.MaxPatch {
		maxBytes = w.policy.MaxPatch
	}
	if w.patchReady {
		if w.patchErr == nil && int64(len(w.patchData)) > maxBytes {
			return nil, "", fmt.Errorf("workspace patch exceeds %d bytes", maxBytes)
		}
		return append([]byte(nil), w.patchData...), w.patchHash, w.patchErr
	}
	w.patchData, w.patchHash, w.patchErr = w.createPatch(ctx, maxBytes)
	w.patchReady = true
	return append([]byte(nil), w.patchData...), w.patchHash, w.patchErr
}

func (w *Workspace) createPatch(ctx context.Context, maxBytes int64) ([]byte, string, error) {
	if ctx == nil {
		return nil, "", fmt.Errorf("patch context cannot be nil")
	}
	if w.patchRepo == nil || w.baseTree == nil {
		return nil, "", fmt.Errorf("workspace has no Git snapshot baseline")
	}
	current, err := w.currentFiles(ctx)
	if err != nil {
		return nil, "", err
	}
	wt, err := w.patchRepo.Worktree()
	if err != nil {
		return nil, "", fmt.Errorf("open patch worktree: %w", err)
	}
	if err := w.resetPatchWorktree(wt); err != nil {
		return nil, "", err
	}
	if err := w.stagePatchDeletions(wt, current); err != nil {
		return nil, "", err
	}
	if err := w.stagePatchFiles(wt, current); err != nil {
		return nil, "", err
	}
	return w.finishPatch(ctx, wt, maxBytes)
}

func (w *Workspace) stagePatchDeletions(wt *git.Worktree, current map[string][]byte) error {
	baseNames := make([]string, 0, len(w.baseFiles))
	for name := range w.baseFiles {
		baseNames = append(baseNames, name)
	}
	sort.Strings(baseNames)
	for _, name := range baseNames {
		if _, ok := current[name]; ok {
			continue
		}
		if err := w.authorize(Write, name); err != nil {
			return fmt.Errorf("cannot export deletion %q: %w", name, err)
		}
		if _, err := wt.Remove(name); err != nil {
			return fmt.Errorf("stage deletion %q: %w", name, err)
		}
	}
	return nil
}

func (w *Workspace) stagePatchFiles(wt *git.Worktree, current map[string][]byte) error {
	currentNames := make([]string, 0, len(current))
	for name := range current {
		currentNames = append(currentNames, name)
	}
	sort.Strings(currentNames)
	for _, name := range currentNames {
		data := current[name]
		baseFile, baseErr := w.baseTree.File(name)
		if baseErr == nil {
			baseData, err := baseFile.Contents()
			if err != nil {
				return fmt.Errorf("read patch baseline %q: %w", name, err)
			}
			if baseData == string(data) {
				continue
			}
		} else if !errors.Is(baseErr, object.ErrFileNotFound) {
			return fmt.Errorf("resolve patch baseline %q: %w", name, baseErr)
		}
		if err := w.authorize(Write, name); err != nil {
			return fmt.Errorf("cannot export change %q: %w", name, err)
		}
		if w.policy.MaxWrite > 0 && int64(len(data)) > w.policy.MaxWrite {
			return fmt.Errorf("changed file %q exceeds %d writable bytes", name, w.policy.MaxWrite)
		}
		scratchPath := filepath.Join(w.patchDir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(scratchPath), 0o750); err != nil {
			return fmt.Errorf("create patch directory for %q: %w", name, err)
		}
		if err := os.WriteFile(scratchPath, data, 0o600); err != nil {
			return fmt.Errorf("write patch file %q: %w", name, err)
		}
		if err := wt.AddWithOptions(&git.AddOptions{Path: name, SkipStatus: true}); err != nil {
			return fmt.Errorf("stage patch file %q: %w", name, err)
		}
	}
	return nil
}

func (w *Workspace) finishPatch(ctx context.Context, wt *git.Worktree, maxBytes int64) ([]byte, string, error) {
	status, err := wt.Status()
	if err != nil {
		return nil, "", fmt.Errorf("inspect workspace patch: %w", err)
	}
	if status.IsClean() {
		return []byte{}, digest(nil), nil
	}
	commitHash, err := wt.Commit("workspace agent changes", &git.CommitOptions{
		Author: &object.Signature{
			Name:  "Events Bridge Agent",
			Email: "events-bridge@localhost",
			When:  time.Now(),
		},
	})
	if err != nil {
		return nil, "", fmt.Errorf("commit patch worktree: %w", err)
	}
	commit, err := w.patchRepo.CommitObject(commitHash)
	if err != nil {
		return nil, "", fmt.Errorf("read patch worktree commit: %w", err)
	}
	finalTree, err := commit.Tree()
	if err != nil {
		return nil, "", fmt.Errorf("read patch worktree tree: %w", err)
	}
	patch, err := w.baseTree.PatchContext(ctx, finalTree)
	if err != nil {
		return nil, "", fmt.Errorf("create workspace diff: %w", err)
	}
	data := []byte(patch.String())
	if int64(len(data)) > maxBytes {
		return nil, "", fmt.Errorf("workspace patch exceeds %d bytes", maxBytes)
	}
	return data, digest(data), nil
}

func (w *Workspace) resetPatchWorktree(wt *git.Worktree) error {
	if w.patchBaseCommit == "" {
		return fmt.Errorf("workspace has no Git snapshot commit")
	}
	if err := wt.Reset(&git.ResetOptions{Mode: git.HardReset, Commit: plumbing.NewHash(w.patchBaseCommit)}); err != nil {
		return fmt.Errorf("reset patch worktree to snapshot baseline: %w", err)
	}
	if err := wt.Clean(&git.CleanOptions{Dir: true}); err != nil {
		return fmt.Errorf("clean patch worktree to snapshot baseline: %w", err)
	}
	return nil
}

func (w *Workspace) currentFiles(ctx context.Context) (map[string][]byte, error) {
	files := make(map[string][]byte)
	var total int64
	err := filepath.WalkDir(w.dir, func(fullPath string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if fullPath == w.dir || entry.IsDir() {
			return nil
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("workspace contains unsupported symlink %q", fullPath)
		}
		if !entry.Type().IsRegular() {
			return fmt.Errorf("workspace contains unsupported file type %q", fullPath)
		}
		rel, err := filepath.Rel(w.dir, fullPath)
		if err != nil {
			return err
		}
		name := filepath.ToSlash(rel)
		if _, err := cleanPath(name); err != nil {
			return err
		}
		f, err := w.root.Open(name)
		if err != nil {
			return err
		}
		limit := w.maxSnapshotBytes
		if limit <= 0 {
			limit = DefaultMaxSnapshotBytes
		}
		data, readErr := io.ReadAll(io.LimitReader(f, limit+1))
		closeErr := f.Close()
		if readErr != nil {
			return readErr
		}
		if closeErr != nil {
			return closeErr
		}
		if int64(len(data)) > limit {
			return fmt.Errorf("workspace file %q exceeds %d bytes", name, limit)
		}
		if int64(len(data)) > limit-total {
			return fmt.Errorf("workspace exceeds %d bytes while collecting patch", limit)
		}
		files[name] = data
		total += int64(len(data))
		return nil
	})
	if err != nil {
		return nil, err
	}
	return files, nil
}

func digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
