//go:build e2e

// Package bridgefixture builds matching binaries and plugins for the E2E suites.
package bridgefixture

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
)

// Version is linked into every bridge that Build compiles.
const Version = "v0.0.0-e2e"

// Build compiles the bridge and its connector plugins into binDir.
func Build(ctx context.Context, root, binDir, tempDir string, connectors ...string) error {
	if err := os.MkdirAll(filepath.Join(binDir, "connectors"), 0o700); err != nil {
		return err
	}
	if err := os.MkdirAll(tempDir, 0o700); err != nil {
		return err
	}

	if err := build(ctx, root, tempDir, "build", "-ldflags", "-X github.com/sandrolain/events-bridge/src/version.version="+Version, "-o", filepath.Join(binDir, "events-bridge"), "./src"); err != nil {
		return fmt.Errorf("build Events Bridge: %w", err)
	}
	for _, connector := range connectors {
		output := filepath.Join(binDir, "connectors", connector+".so")
		if err := build(ctx, root, tempDir, "build", "-buildmode=plugin", "-o", output, "./src/connectors/"+connector); err != nil {
			return fmt.Errorf("build %s connector: %w", connector, err)
		}
	}
	return nil
}

func build(ctx context.Context, root, tempDir string, args ...string) error {
	// #nosec G204 -- Both E2E suites pass fixed Go build targets and private output paths.
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "TMPDIR="+tempDir)
	if output, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%w\n%s", err, output)
	}
	return nil
}
