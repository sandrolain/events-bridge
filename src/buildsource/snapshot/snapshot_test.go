package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCopyDirectoryCreatesStableContentRevision(t *testing.T) {
	base := t.TempDir()
	source := filepath.Join(base, "source")
	if err := os.Mkdir(source, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "handler.ts"), []byte("return 1"), 0o600); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(base, "snapshot")
	if err := os.Mkdir(destination, 0o700); err != nil {
		t.Fatal(err)
	}
	revision, err := CopyDirectory(context.Background(), source, destination, Limits{MaxFiles: 10, MaxBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(revision, "sha256:") {
		t.Fatalf("revision = %q, want sha256 prefix", revision)
	}
	got, err := os.ReadFile(filepath.Join(destination, "handler.ts")) // #nosec G304 -- destination is created under t.TempDir.
	if err != nil || string(got) != "return 1" {
		t.Fatalf("snapshot content = %q, err=%v", got, err)
	}
	secondDestination := filepath.Join(base, "snapshot-second")
	if err := os.Mkdir(secondDestination, 0o700); err != nil {
		t.Fatal(err)
	}
	secondRevision, err := CopyDirectory(context.Background(), source, secondDestination, Limits{MaxFiles: 10, MaxBytes: 100})
	if err != nil || secondRevision != revision {
		t.Fatalf("same source revision = %q, err=%v; want %q", secondRevision, err, revision)
	}
}

func TestCopyDirectoryDiscardsPartialSnapshotOnUnsafeOrOversizedInput(t *testing.T) {
	tests := []struct {
		name   string
		limits Limits
		link   bool
	}{
		{name: "file count", limits: Limits{MaxFiles: 1, MaxBytes: 100}},
		{name: "actual bytes", limits: Limits{MaxFiles: 10, MaxBytes: 2}},
		{name: "symlink", limits: Limits{MaxFiles: 10, MaxBytes: 100}, link: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			base := t.TempDir()
			source := filepath.Join(base, "source")
			if err := os.Mkdir(source, 0o700); err != nil {
				t.Fatal(err)
			}
			first := []byte("123")
			if test.name == "actual bytes" {
				first = []byte("1")
			}
			if err := os.WriteFile(filepath.Join(source, "one"), first, 0o600); err != nil {
				t.Fatal(err)
			}
			if !test.link {
				if err := os.WriteFile(filepath.Join(source, "two"), []byte("456"), 0o600); err != nil {
					t.Fatal(err)
				}
			} else if err := os.Symlink("one", filepath.Join(source, "two")); err != nil {
				t.Skipf("symlink creation unavailable: %v", err)
			}
			destination := filepath.Join(base, "snapshot")
			if err := os.Mkdir(destination, 0o700); err != nil {
				t.Fatal(err)
			}
			if _, err := CopyDirectory(context.Background(), source, destination, test.limits); err == nil {
				t.Fatal("CopyDirectory() succeeded for invalid input")
			}
			empty, err := IsEmptyDirectory(destination)
			if err != nil || !empty {
				t.Fatalf("destination empty = %t, err=%v; partial snapshot must be discarded", empty, err)
			}
		})
	}
}

func TestCopyDirectoryRejectsSymlinkRoot(t *testing.T) {
	base := t.TempDir()
	actualRoot := filepath.Join(base, "actual")
	if err := os.Mkdir(actualRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	sourceLink := filepath.Join(base, "source-link")
	if err := os.Symlink(actualRoot, sourceLink); err != nil {
		t.Skipf("symlink creation unavailable: %v", err)
	}
	destination := filepath.Join(base, "snapshot")
	if err := os.Mkdir(destination, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := CopyDirectory(context.Background(), sourceLink, destination, Limits{MaxFiles: 10, MaxBytes: 100}); err == nil {
		t.Fatal("CopyDirectory() accepted a symlink root")
	}
}

func TestWriterRejectsTraversalPath(t *testing.T) {
	destination := t.TempDir()
	writer, err := NewWriter(destination)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Close() }()
	if err := writer.WriteFile(context.Background(), "../escape", []byte("bad"), 0o600); err == nil {
		t.Fatal("WriteFile() accepted a path outside the snapshot root")
	}
}

func TestWriteStreamEnforcesByteBudget(t *testing.T) {
	dir := t.TempDir()
	writer, err := NewWriter(dir)
	if err != nil {
		t.Fatalf("NewWriter error: %v", err)
	}
	defer func() { _ = writer.Close() }()

	written, err := writer.WriteStream(context.Background(), "small.txt", strings.NewReader("abc"), 0o600, 10)
	if err != nil || written != 3 {
		t.Fatalf("expected 3 bytes written, got %d, %v", written, err)
	}
	if _, err := writer.WriteStream(context.Background(), "big.txt", strings.NewReader("0123456789ABC"), 0o600, 10); err == nil {
		t.Fatal("expected the byte budget to be enforced")
	}
	if _, statErr := os.Stat(filepath.Join(dir, "big.txt")); !os.IsNotExist(statErr) {
		t.Fatalf("partial file should be removed, stat error: %v", statErr)
	}
}
