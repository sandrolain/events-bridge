//go:build !windows

package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestCopyDirectoryRejectsSpecialFilesAndDiscardsPartialSnapshot(t *testing.T) {
	base := t.TempDir()
	source := filepath.Join(base, "source")
	if err := os.Mkdir(source, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "first"), []byte("copy first"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(filepath.Join(source, "pipe"), 0o600); err != nil {
		t.Skipf("FIFO creation unavailable: %v", err)
	}
	destination := filepath.Join(base, "snapshot")
	if err := os.Mkdir(destination, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := CopyDirectory(context.Background(), source, destination, Limits{MaxFiles: 10, MaxBytes: 100}); err == nil {
		t.Fatal("CopyDirectory() accepted a named pipe")
	}
	empty, err := IsEmptyDirectory(destination)
	if err != nil || !empty {
		t.Fatalf("destination empty = %t, err=%v; partial snapshot must be discarded", empty, err)
	}
}
