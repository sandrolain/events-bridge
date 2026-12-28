package functionmanager

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/sandrolain/events-bridge/src/connectors"
)

// ValidateName checks that name is safe for use in filesystem and Docker names.
func ValidateName(name string) error {
	if len(name) < 1 || len(name) > 63 {
		return fmt.Errorf("function name must be 1–63 characters: %q", name)
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		valid := c >= 'a' && c <= 'z' || c >= '0' && c <= '9'
		if i > 0 && i < len(name)-1 {
			valid = valid || c == '-'
		}
		if !valid {
			return fmt.Errorf("invalid function name %q: use lowercase letters, digits, and interior hyphens", name)
		}
	}
	return nil
}

// SourceConfig adds the per-function repository path when a Git source omits it.
func SourceConfig(cfg connectors.BuildSourceConfig, dataDir, name string) (connectors.BuildSourceConfig, error) {
	if !filepath.IsAbs(dataDir) || filepath.Clean(dataDir) != dataDir {
		return connectors.BuildSourceConfig{}, fmt.Errorf("data directory must be absolute and clean: %q", dataDir)
	}
	if err := ValidateName(name); err != nil {
		return connectors.BuildSourceConfig{}, err
	}
	if cfg.Type != "git" {
		return cfg, nil
	}
	if _, ok := cfg.Options["repositoryPath"]; ok {
		return cfg, nil
	}
	options := make(map[string]any, len(cfg.Options)+1)
	for key, value := range cfg.Options {
		options[key] = value
	}
	remoteURL, ok := cfg.Options["remoteUrl"].(string)
	if !ok {
		remoteURL = ""
	}
	remoteHash := sha256.Sum256([]byte(remoteURL))
	options["repositoryPath"] = filepath.Join(dataDir, name, fmt.Sprintf("repository-%x", remoteHash[:4]))
	cfg.Options = options
	return cfg, nil
}

// PrepareContext validates the Dockerfile and restores Git's usual readable modes.
func PrepareContext(dir, dockerfile string) (resultErr error) {
	if filepath.IsAbs(dockerfile) || strings.Contains(dockerfile, `\`) || !fs.ValidPath(dockerfile) || filepath.ToSlash(filepath.Clean(dockerfile)) != dockerfile {
		return fmt.Errorf("invalid Dockerfile path %q", dockerfile)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("open build context %q: %w", dir, err)
	}
	defer func() { resultErr = errors.Join(resultErr, root.Close()) }()

	info, err := root.Lstat(dockerfile)
	if err != nil {
		return fmt.Errorf("inspect Dockerfile %q: %w", dockerfile, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("dockerfile %q is not a regular file", dockerfile)
	}
	for parent := filepath.ToSlash(filepath.Dir(dockerfile)); parent != "."; parent = filepath.ToSlash(filepath.Dir(parent)) {
		info, err := root.Lstat(parent)
		if err != nil {
			return fmt.Errorf("inspect Dockerfile parent %q: %w", parent, err)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return fmt.Errorf("dockerfile parent %q is not a directory", parent)
		}
	}

	entries, err := contextEntries(root, ".")
	if err != nil {
		return err
	}
	// Build sources write files as 0600; COPY preserves those modes, so a non-root function cannot read its own files.
	for _, entry := range entries {
		mode := fs.FileMode(0o755)
		if !entry.info.IsDir() && entry.info.Mode().Perm()&0o100 == 0 {
			mode = 0o644
		}
		if err := root.Chmod(entry.path, mode); err != nil {
			return fmt.Errorf("set build context permissions for %q: %w", entry.path, err)
		}
	}
	return nil
}

type contextEntry struct {
	path string
	info os.FileInfo
}

func contextEntries(root *os.Root, dir string) ([]contextEntry, error) {
	var entries []contextEntry
	if dir == "." {
		info, err := root.Lstat(".")
		if err != nil {
			return nil, fmt.Errorf("inspect build context: %w", err)
		}
		entries = append(entries, contextEntry{path: ".", info: info})
	}
	file, err := root.Open(dir)
	if err != nil {
		return nil, fmt.Errorf("read build context directory %q: %w", dir, err)
	}
	children, readErr := file.ReadDir(-1)
	closeErr := file.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return nil, fmt.Errorf("read build context directory %q: %w", dir, err)
	}
	for _, child := range children {
		name := child.Name()
		path := name
		if dir != "." {
			path = dir + "/" + name
		}
		info, err := root.Lstat(path)
		if err != nil {
			return nil, fmt.Errorf("inspect build context path %q: %w", path, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("build context contains symbolic link %q", path)
		}
		if !info.IsDir() && !info.Mode().IsRegular() {
			return nil, fmt.Errorf("build context contains special file %q", path)
		}
		entries = append(entries, contextEntry{path: path, info: info})
		if info.IsDir() {
			nested, err := contextEntries(root, path)
			if err != nil {
				return nil, err
			}
			entries = append(entries, nested...)
		}
	}
	return entries, nil
}
