package utils

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writePluginTestFile(t *testing.T, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "plugin")
	if err := os.WriteFile(path, []byte("plugin-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestVerifyPluginFileRules(t *testing.T) {
	regular := writePluginTestFile(t, 0o700)
	if err := VerifyPluginFile(regular, true, ""); err != nil {
		t.Fatalf("regular executable rejected: %v", err)
	}
	if err := VerifyPluginFile("relative/plugin", false, ""); err == nil || !strings.Contains(err.Error(), "absolute") {
		t.Fatalf("relative path accepted: %v", err)
	}
	if err := VerifyPluginFile(writePluginTestFile(t, 0o620), false, ""); err == nil || !strings.Contains(err.Error(), "writable") {
		t.Fatalf("group-writable file accepted: %v", err)
	}
	if err := VerifyPluginFile(writePluginTestFile(t, 0o600), true, ""); err == nil || !strings.Contains(err.Error(), "not executable") {
		t.Fatalf("non-executable file accepted when executable is required: %v", err)
	}
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(regular, link); err != nil {
		t.Fatal(err)
	}
	if err := VerifyPluginFile(link, false, ""); err == nil || !strings.Contains(err.Error(), "symbolic links") {
		t.Fatalf("symbolic link accepted: %v", err)
	}
}

func TestVerifyPluginFileChecksHash(t *testing.T) {
	path := writePluginTestFile(t, 0o700)
	digest, err := FileSHA256(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyPluginFile(path, true, digest); err != nil {
		t.Fatalf("matching hash rejected: %v", err)
	}
	wrong := strings.Repeat("0", 64)
	if err := VerifyPluginFile(path, true, wrong); err == nil || !strings.Contains(err.Error(), "mismatch") {
		t.Fatalf("wrong hash accepted: %v", err)
	}
	if err := VerifyPluginFile(path, true, "not-hex"); err == nil {
		t.Fatal("malformed hash accepted")
	}
}
