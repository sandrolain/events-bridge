package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
)

// wasmTestAssets are built from the Go sources in testassets with the wasip1 target, so the tests
// need only the Go toolchain. Missing assets are built before the tests run.
var wasmTestAssets = []string{"testrunner", "errorrunner", "timeoutrunner", "infiniteloop", "floodrunner", "writerunner"}

// ensureWasmTestAssets builds the WASM test assets when they are absent. It returns an error
// when the build is impossible; TestMain then skips the package with that reason.
func ensureWasmTestAssets() error {
	dir := "testassets"
	for _, name := range wasmTestAssets {
		target := filepath.Join(dir, name+".wasm")
		if _, err := os.Stat(target); err == nil {
			continue
		}
		cmd := exec.Command("go", "build", "-o", name+".wasm", name+".go") // #nosec G204 -- fixed test asset names.
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GOOS=wasip1", "GOARCH=wasm")
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("build %s: %w: %s", target, err, out)
		}
	}
	return nil
}
