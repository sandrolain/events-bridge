package broker

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const lockedPathEnv = "BROKER_TEST_LOCKED_PATH"

func TestSecondProcessCannotOpenFile(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if path := os.Getenv(lockedPathEnv); path != "" {
		b, err := Open(ctx, Options{Path: path})
		if err == nil {
			_ = b.Close()
			t.Fatal("second process opened a locked broker file")
		}
		if !strings.Contains(err.Error(), "already locked") {
			t.Fatalf("unexpected error: %v", err)
		}
		return
	}

	path := filepath.Join(t.TempDir(), "events.db")
	b, err := Open(ctx, Options{Path: path, SyncInterval: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	})

	//nolint:gosec // runs this test binary with a fixed filter
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSecondProcessCannotOpenFile$")
	cmd.Env = append(os.Environ(), lockedPathEnv+"="+path)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child process: %v\n%s", err, out)
	}
}
