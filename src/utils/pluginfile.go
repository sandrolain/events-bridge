package utils

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

var sha256HexPattern = regexp.MustCompile(`^[a-fA-F0-9]{64}$`)

// VerifyPluginFile is the single file check used before a plugin is loaded or executed. The path must
// be absolute and name a regular file; symbolic links are rejected because they can be replaced after
// the check. The file must not be writable by group or others, so another local user cannot swap it
// between the configuration and the load. When requireExecutable is true the file must have an
// execute bit. When expectedSHA256 is not empty the file content must match that hex digest.
func VerifyPluginFile(path string, requireExecutable bool, expectedSHA256 string) error {
	if !filepath.IsAbs(path) {
		return fmt.Errorf("plugin path must be absolute: %q", path)
	}
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("failed to open plugin: %w", err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("plugin %s is not a regular file (symbolic links are not allowed)", path)
	}
	if info.Mode().Perm()&0o022 != 0 {
		return fmt.Errorf("plugin %s is writable by group or others", path)
	}
	if requireExecutable && info.Mode().Perm()&0o111 == 0 {
		return fmt.Errorf("plugin file is not executable: %s", path)
	}
	if expectedSHA256 == "" {
		return nil
	}
	if !sha256HexPattern.MatchString(expectedSHA256) {
		return fmt.Errorf("invalid hash format, expected 64 hex characters")
	}
	digest, err := FileSHA256(path)
	if err != nil {
		return err
	}
	if !strings.EqualFold(digest, expectedSHA256) {
		return fmt.Errorf("plugin hash mismatch: got %s", digest)
	}
	return nil
}

// FileSHA256 returns the hex SHA-256 digest of a file's content.
func FileSHA256(path string) (string, error) {
	f, err := os.Open(path) // #nosec G304 -- callers validate the path with VerifyPluginFile first.
	if err != nil {
		return "", fmt.Errorf("failed to open plugin executable: %w", err)
	}
	defer func() {
		_ = f.Close() //nolint:errcheck // The digest read result is authoritative; close is best effort.
	}()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("failed to compute hash: %w", err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
