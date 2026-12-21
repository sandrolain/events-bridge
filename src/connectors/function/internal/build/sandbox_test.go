package build

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSandboxValidate(t *testing.T) {
	valid := []Sandbox{
		{},
		{Mode: SandboxProcess},
		{Mode: SandboxContainer, Images: map[string]string{RuntimeGo: "golang:1.24"}},
		{Mode: SandboxContainer, Engine: "podman", Images: map[string]string{RuntimeTypeScript: "node:26"}},
	}
	for _, sandbox := range valid {
		if err := sandbox.Validate(); err != nil {
			t.Fatalf("expected %+v to be valid: %v", sandbox, err)
		}
	}
	invalid := []Sandbox{
		{Mode: "vm"},
		{Mode: SandboxContainer, Engine: "nerdctl"},
		{Mode: SandboxContainer, Images: map[string]string{"python": "python:3"}},
		{Mode: SandboxContainer, Images: map[string]string{RuntimeGo: "golang 1.24"}},
		{Mode: SandboxProcess, Images: map[string]string{RuntimeGo: "golang:1.24"}},
	}
	for _, sandbox := range invalid {
		if err := sandbox.Validate(); err == nil {
			t.Fatalf("expected %+v to be rejected", sandbox)
		}
	}
}

// writeFakeEngine writes an engine stand-in that records its arguments, one line per invocation.
func writeFakeEngine(t *testing.T) (binary, log string) {
	t.Helper()
	dir := t.TempDir()
	log = filepath.Join(dir, "args.log")
	binary = filepath.Join(dir, "engine")
	script := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$ENGINE_ARGS_LOG\"\n"
	if err := os.WriteFile(binary, []byte(script), 0o700); err != nil { // #nosec G306 -- test helper must be executable.
		t.Fatal(err)
	}
	t.Setenv("ENGINE_ARGS_LOG", log)
	return binary, log
}

func TestRunInContainerIsolatesCommands(t *testing.T) {
	binary, logPath := writeFakeEngine(t)
	run := containerRun{
		engine: "docker", binary: binary, image: "golang:1.24",
		workDir: "/host/work", cacheDir: "/host/cache", outDir: "/host/out",
		environment: []string{"HOME=/cache/home"}, output: &bytes.Buffer{},
	}
	if err := runInContainer(context.Background(), run, false, "go", "build", "-o", "/out/function", "."); err != nil {
		t.Fatalf("runInContainer error: %v", err)
	}
	if err := runInContainer(context.Background(), run, true, "go", "mod", "download"); err != nil {
		t.Fatalf("runInContainer error: %v", err)
	}
	//nolint:gosec // The path is created inside this test's isolated temporary directory.
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected two engine invocations, got %d", len(lines))
	}
	build, fetch := lines[0], lines[1]
	for _, want := range []string{"--network=none", "--cap-drop=ALL", "--security-opt=no-new-privileges", "--mount type=bind,source=/host/work,target=/work", "-e HOME=/cache/home", "golang:1.24 go build"} {
		if !strings.Contains(build, want) {
			t.Fatalf("compile step missing %q: %s", want, build)
		}
	}
	if !strings.Contains(fetch, "--network=bridge") || strings.Contains(fetch, "--network=none") {
		t.Fatalf("fetch step should have network access only: %s", fetch)
	}
	if strings.Contains(build, "docker.sock") {
		t.Fatalf("the container must not receive the daemon socket: %s", build)
	}
}

func TestRunInContainerReturnsDeadline(t *testing.T) {
	dir := t.TempDir()
	binary := filepath.Join(dir, "engine")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\nsleep 5\n"), 0o700); err != nil { // #nosec G306 -- test helper must be executable.
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err := runInContainer(ctx, containerRun{binary: binary, image: "x", workDir: dir, cacheDir: dir, outDir: dir, output: &bytes.Buffer{}}, false, "true")
	if err == nil || !strings.Contains(err.Error(), "deadline") {
		t.Fatalf("expected a deadline error, got %v", err)
	}
}

// TestContainerBuildGoFunction runs a real container build. It needs a running engine and the
// Go image, so it runs only when EVENTS_BRIDGE_CONTAINER_TESTS=1 is set.
//
// The build directories are bind-mounted, so the engine must be able to see t.TempDir(). Engines
// that run in a VM and share only the home directory (Colima, for example) cannot see macOS's
// default /var/folders, and the container then fails with exit status 125. Point TMPDIR at a
// directory under the home directory when running these tests.
func TestContainerBuildGoFunction(t *testing.T) {
	if os.Getenv("EVENTS_BRIDGE_CONTAINER_TESTS") != "1" {
		t.Skip("set EVENTS_BRIDGE_CONTAINER_TESTS=1 to run container builds")
	}
	source := t.TempDir()
	candidate := t.TempDir()
	cache := t.TempDir()
	if err := os.WriteFile(filepath.Join(source, "go.mod"), []byte("module example.com/fn\n\ngo 1.24\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "main.go"), []byte("package main\n\nfunc main() {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	spec := BuildSpec{
		Runtime:            RuntimeGo,
		SourceDirectory:    source,
		CandidateDirectory: candidate,
		CacheDirectory:     cache,
		Timeout:            10 * time.Minute,
		Sandbox:            Sandbox{Mode: SandboxContainer, Images: map[string]string{RuntimeGo: "golang:1.24"}},
	}
	if _, _, err := Build(context.Background(), spec); err != nil {
		t.Fatalf("container build failed: %v", err)
	}
}

// TestContainerBuildTypeScriptFunction is gated like TestContainerBuildGoFunction, shares its TMPDIR
// requirement, and also needs the npm registry and the node image to be reachable.
func TestContainerBuildTypeScriptFunction(t *testing.T) {
	if os.Getenv("EVENTS_BRIDGE_CONTAINER_TESTS") != "1" {
		t.Skip("set EVENTS_BRIDGE_CONTAINER_TESTS=1 to run container builds")
	}
	source := t.TempDir()
	if err := os.CopyFS(source, os.DirFS(filepath.Join("testdata", "typescript"))); err != nil {
		t.Fatal(err)
	}
	candidate := t.TempDir()
	cache := t.TempDir()
	spec := BuildSpec{
		Runtime:              RuntimeTypeScript,
		SourceDirectory:      source,
		CandidateDirectory:   candidate,
		CacheDirectory:       cache,
		TypeScriptEntryPoint: "dist/index.js",
		Timeout:              10 * time.Minute,
		Sandbox:              Sandbox{Mode: SandboxContainer, Images: map[string]string{RuntimeTypeScript: "node:26-alpine"}},
	}
	result, _, err := Build(context.Background(), spec)
	if err != nil {
		t.Fatalf("container TypeScript build failed: %v", err)
	}
	entry, err := os.ReadFile(filepath.Join(result.WorkingDirectory, "dist", "index.js"))
	if err != nil {
		t.Fatalf("compiled entry point missing: %v", err)
	}
	if !strings.Contains(string(entry), "identity") {
		t.Fatalf("compiled entry point does not contain the fixture code: %q", entry)
	}
	if _, err := os.Lstat(filepath.Join(result.WorkingDirectory, "node_modules", ".bin")); !os.IsNotExist(err) {
		t.Fatalf("npm executable shim directory remains in release candidate: %v", err)
	}
}
