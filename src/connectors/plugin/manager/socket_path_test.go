package manager

import (
	"os"
	"testing"
)

func TestUnixSocketPathWithLongTempDir(t *testing.T) {
	longDir, err := os.MkdirTemp("", "eb-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(longDir); err != nil {
			t.Error(err)
		}
	})
	t.Setenv("TMPDIR", longDir)
	p := &Plugin{Config: PluginConfig{Protocol: "unix"}}
	address, err := p.setupAddress()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(p.socketDir); err != nil {
			t.Error(err)
		}
	})
	if len(address) >= 104 {
		t.Fatalf("socket path is %d bytes: %s", len(address), address)
	}
}
