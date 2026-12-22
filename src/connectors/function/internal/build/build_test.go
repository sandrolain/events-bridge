package build

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBuildGoUsesPrivateCandidateAndLeavesSnapshotUnchanged(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "go.mod"), []byte("module example/function\n\ngo 1.24\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	mainSource := "package main\nfunc main() {}\n"
	if err := os.WriteFile(filepath.Join(source, "main.go"), []byte(mainSource), 0o600); err != nil {
		t.Fatal(err)
	}
	candidate := filepath.Join(root, "candidate")
	if err := os.Mkdir(candidate, 0o700); err != nil {
		t.Fatal(err)
	}
	result, diagnostics, err := Build(context.Background(), BuildSpec{
		CacheDirectory:     filepath.Join(root, "cache"),
		Runtime:            RuntimeGo,
		SourceDirectory:    source,
		CandidateDirectory: candidate,
		Timeout:            2 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Build() error = %v; output=%q", err, diagnostics.Output)
	}
	info, err := os.Stat(result.Executable)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0o100 == 0 {
		t.Fatalf("Go output mode = %v, want executable bit", info.Mode().Perm())
	}
	got, err := os.ReadFile(filepath.Join(source, "main.go")) // #nosec G304 -- source is created under t.TempDir.
	if err != nil || string(got) != mainSource {
		t.Fatalf("source snapshot changed during build: %q, err=%v", got, err)
	}
}

func TestBoundedOutputRetainsOnlyConfiguredBytes(t *testing.T) {
	output := &boundedOutput{limit: 4}
	if _, err := output.Write([]byte("abcdef")); err != nil {
		t.Fatal(err)
	}
	got := diagnostics(output)
	if got.Output != "abcd" || !got.Truncated {
		t.Fatalf("diagnostics = %+v, want four bytes and truncation", got)
	}
}

func TestValidateTypeScriptEntryPointStaysInsideBuildWorkspace(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "dist"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "dist", "index.js"), []byte(""), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := validateEntryPoint(root, "dist/index.js"); err != nil {
		t.Fatalf("valid entry point rejected: %v", err)
	}
	for _, entry := range []string{"../outside.js", filepath.Join(root, "dist", "index.js")} {
		if _, err := validateEntryPoint(root, entry); err == nil {
			t.Errorf("validateEntryPoint(%q) succeeded outside the workspace", entry)
		}
	}
}

func TestBuildTypeScriptUsesNPMBuildAndRemovesExecutableShims(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{
		"package.json":      `{"scripts":{"build":"tsc"}}`,
		"package-lock.json": `{"name":"function","lockfileVersion":3,"packages":{}}`,
	} {
		if err := os.WriteFile(filepath.Join(source, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	tools := filepath.Join(root, "tools")
	if err := os.Mkdir(tools, 0o700); err != nil {
		t.Fatal(err)
	}
	oldPath := os.Getenv("PATH")
	toolPath := tools + string(os.PathListSeparator) + oldPath
	if err := os.Setenv("PATH", toolPath); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Setenv("PATH", oldPath) })
	npm := "#!/bin/sh\nif [ \"$1\" = \"ci\" ]; then mkdir -p node_modules/.bin; ln -s /bin/true node_modules/.bin/tsc; else mkdir -p dist; printf 'compiled' > dist/index.js; fi\n"
	if err := os.WriteFile(filepath.Join(tools, "npm"), []byte(npm), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(tools, "npm"), 0o700); err != nil { // #nosec G302 -- fake npm must be executable in the isolated test directory.
		t.Fatal(err)
	}
	candidate := filepath.Join(root, "candidate")
	if err := os.Mkdir(candidate, 0o700); err != nil {
		t.Fatal(err)
	}
	result, _, err := Build(context.Background(), BuildSpec{
		CacheDirectory: filepath.Join(root, "cache"),
		Runtime:        RuntimeTypeScript, SourceDirectory: source, CandidateDirectory: candidate,
		TypeScriptEntryPoint: "dist/index.js", Timeout: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Executable != "node" || !strings.HasSuffix(result.EntryPoint, filepath.Join("work", "dist", "index.js")) {
		t.Fatalf("TypeScript build result = %+v", result)
	}
	if _, err := os.Lstat(filepath.Join(result.WorkingDirectory, "node_modules", ".bin")); !os.IsNotExist(err) {
		t.Fatalf("npm executable shim directory remains in release candidate: %v", err)
	}
}

func TestBuildTypeScriptEnforcesTimeoutAndBoundsDiagnostics(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{
		"package.json":      `{"scripts":{"build":"tsc"}}`,
		"package-lock.json": `{"name":"function","lockfileVersion":3,"packages":{}}`,
	} {
		if err := os.WriteFile(filepath.Join(source, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	tools := filepath.Join(root, "tools")
	if err := os.Mkdir(tools, 0o700); err != nil {
		t.Fatal(err)
	}
	oldPath := os.Getenv("PATH")
	toolPath := tools + string(os.PathListSeparator) + oldPath
	if err := os.Setenv("PATH", toolPath); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Setenv("PATH", oldPath) })
	npm := "#!/bin/sh\nprintf 'diagnostic-output' >&2\nsleep 30\n"
	if err := os.WriteFile(filepath.Join(tools, "npm"), []byte(npm), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(tools, "npm"), 0o700); err != nil { // #nosec G302 -- fake npm must be executable in the isolated test directory.
		t.Fatal(err)
	}
	candidate := filepath.Join(root, "candidate")
	if err := os.Mkdir(candidate, 0o700); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	_, diagnostics, err := Build(context.Background(), BuildSpec{
		CacheDirectory: filepath.Join(root, "cache"),
		Runtime:        RuntimeTypeScript, SourceDirectory: source, CandidateDirectory: candidate,
		// Long enough for the fake npm to start and write on a loaded machine.
		TypeScriptEntryPoint: "dist/index.js", Timeout: 3 * time.Second, MaxOutputBytes: 4,
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Build() error = %v, want the deadline to be exceeded", err)
	}
	// The fake npm sleeps far longer, so returning well before that proves it was stopped.
	if elapsed := time.Since(started); elapsed > 15*time.Second {
		t.Fatalf("build timeout took %s, want the process group stopped at the deadline", elapsed)
	}
	if diagnostics.Output != "diag" || !diagnostics.Truncated {
		t.Fatalf("build diagnostics = %+v, want four bounded bytes", diagnostics)
	}
}

func TestBuildTypeScriptIgnoresInstallScriptsAndUsesIsolatedHome(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{
		"package.json":      `{"scripts":{"build":"tsc"}}`,
		"package-lock.json": `{"name":"function","lockfileVersion":3,"packages":{}}`,
	} {
		if err := os.WriteFile(filepath.Join(source, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	tools := filepath.Join(root, "tools")
	if err := os.Mkdir(tools, 0o700); err != nil {
		t.Fatal(err)
	}
	argsFile := filepath.Join(root, "npm-args")
	homeFile := filepath.Join(root, "npm-home")
	npm := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"" + argsFile + "\"\nprintf '%s' \"$HOME\" > \"" + homeFile + "\"\nif [ \"$1\" = \"ci\" ]; then mkdir -p node_modules/.bin; else mkdir -p dist; printf 'compiled' > dist/index.js; fi\n"
	if err := os.WriteFile(filepath.Join(tools, "npm"), []byte(npm), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(tools, "npm"), 0o700); err != nil { // #nosec G302 -- fake npm must be executable in the isolated test directory.
		t.Fatal(err)
	}
	t.Setenv("PATH", tools+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("HOME", "/host-home-marker")
	candidate := filepath.Join(root, "candidate")
	if err := os.Mkdir(candidate, 0o700); err != nil {
		t.Fatal(err)
	}
	cache := filepath.Join(root, "cache")
	if _, _, err := Build(context.Background(), BuildSpec{
		CacheDirectory: cache, Runtime: RuntimeTypeScript, SourceDirectory: source, CandidateDirectory: candidate,
		TypeScriptEntryPoint: "dist/index.js", Timeout: time.Minute,
	}); err != nil {
		t.Fatal(err)
	}
	//nolint:gosec // The path is created inside this test's isolated temporary directory.
	args, err := os.ReadFile(argsFile)
	if err != nil || !strings.Contains(string(args), "ci --ignore-scripts") {
		t.Fatalf("npm invocations = %q, err=%v, want ci with --ignore-scripts", args, err)
	}
	//nolint:gosec // The path is created inside this test's isolated temporary directory.
	home, err := os.ReadFile(homeFile)
	if err != nil {
		t.Fatal(err)
	}
	if string(home) != filepath.Join(cache, "home") {
		t.Fatalf("build HOME = %q, want the isolated cache home", home)
	}
}
