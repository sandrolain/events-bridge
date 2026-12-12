package functionrelease

import (
	"os"
	"path/filepath"
	"testing"
)

func TestStorePublishesImmutableReleasesAndPreservesCurrentOnFailure(t *testing.T) {
	root := filepath.Join(t.TempDir(), "functions")
	store, err := OpenStore(root)
	if err != nil {
		t.Fatal(err)
	}
	allowTestRootCleanup(t, root)
	firstStage, err := store.Stage()
	if err != nil {
		t.Fatal(err)
	}
	writeExecutable(t, filepath.Join(firstStage, "function"))
	first, err := store.Publish(firstStage, "release-1", "go", "function", "", "rev-a", "config-a")
	if err != nil {
		t.Fatal(err)
	}
	if got := fileMode(t, filepath.Join(first.Directory, "function")); got&0o111 == 0 || got&0o222 != 0 {
		t.Fatalf("Go executable mode = %v, want executable and immutable", got)
	}
	if got := fileMode(t, first.Directory); got&0o222 != 0 {
		t.Fatalf("release directory mode = %v, want immutable", got)
	}

	failedStage, err := store.Stage()
	if err != nil {
		t.Fatal(err)
	}
	writeExecutable(t, filepath.Join(failedStage, "function"))
	store.createLink = func(string, string) error { return os.ErrPermission }
	if _, err := store.Publish(failedStage, "release-2", "go", "function", "", "rev-b", "config-a"); err == nil {
		t.Fatal("Publish() succeeded when active-link creation failed")
	}
	store.createLink = os.Symlink
	current, err := store.Current()
	if err != nil || current.ID != first.ID {
		t.Fatalf("current release after activation failure = %+v, err=%v; want %q", current, err, first.ID)
	}
}

func TestStoreLoadsPersistedReleaseAndCanRollback(t *testing.T) {
	root := filepath.Join(t.TempDir(), "functions")
	store, err := OpenStore(root)
	if err != nil {
		t.Fatal(err)
	}
	allowTestRootCleanup(t, root)
	var releases []Release
	for _, id := range []string{"release-a", "release-b"} {
		stage, err := store.Stage()
		if err != nil {
			t.Fatal(err)
		}
		writeExecutable(t, filepath.Join(stage, "function"))
		release, err := store.Publish(stage, id, "go", "function", "", "rev-"+id, "config-a")
		if err != nil {
			t.Fatal(err)
		}
		releases = append(releases, release)
	}
	store, err = OpenStore(root)
	if err != nil {
		t.Fatal(err)
	}
	current, err := store.Current()
	if err != nil || current.ID != "release-b" {
		t.Fatalf("persisted current release = %+v, err=%v", current, err)
	}
	if err := store.Activate(releases[0].ID); err != nil {
		t.Fatal(err)
	}
	current, err = store.Current()
	if err != nil || current.ID != "release-a" {
		t.Fatalf("rolled-back release = %+v, err=%v", current, err)
	}
}

func TestStoreRejectsUnsafeReleaseIDsAndCandidates(t *testing.T) {
	store, err := OpenStore(filepath.Join(t.TempDir(), "functions"))
	if err != nil {
		t.Fatal(err)
	}
	stage, err := store.Stage()
	if err != nil {
		t.Fatal(err)
	}
	writeExecutable(t, filepath.Join(stage, "function"))
	if _, err := store.Publish(stage, "../escape", "go", "function", "", "rev", "config"); err == nil {
		t.Fatal("Publish() accepted a traversal release id")
	}
	if _, err := store.Publish(stage, "release", "go", "../escape", "", "rev", "config"); err == nil {
		t.Fatal("Publish() accepted an executable outside the candidate")
	}
}

func writeExecutable(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("function"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o700); err != nil { // #nosec G302 -- test executable needs its execute bit.
		t.Fatal(err)
	}
}

func allowTestRootCleanup(t *testing.T, root string) {
	t.Helper()
	t.Cleanup(func() {
		_ = filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil || entry.Type()&os.ModeSymlink != 0 {
				return walkErr
			}
			mode := os.FileMode(0o600)
			if entry.IsDir() {
				mode = 0o700
			}
			_ = os.Chmod(path, mode) // #nosec G122 -- cleanup root is an isolated t.TempDir tree.
			return nil
		})
	})
}

func fileMode(t *testing.T, path string) os.FileMode {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Mode().Perm()
}
