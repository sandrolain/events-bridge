package main

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func TestTemplateRunnerRejectsSpecialAndOversizedFiles(t *testing.T) {
	dir := t.TempDir()
	if err := syscall.Mkfifo(filepath.Join(dir, "pipe.tpl"), 0o600); err != nil {
		t.Skipf("named pipes unavailable: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "big.tpl"), []byte(strings.Repeat("a", maxTemplateBytes+1)), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"pipe.tpl", "big.tpl"} {
		cfg := NewRunnerConfig().(*RunnerConfig)
		cfg.Path = filepath.Join(dir, name)
		if _, err := NewRunner(cfg); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}
