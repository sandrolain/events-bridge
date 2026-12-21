package build

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/src/buildsource/snapshot"
	"github.com/sandrolain/events-bridge/src/subprocess"
)

const (
	RuntimeGo         = "go"
	RuntimeTypeScript = "typescript"
	defaultTimeout    = 5 * time.Minute
	defaultMaxOutput  = int64(1 << 20)
	defaultMaxFiles   = 10000
	defaultMaxBytes   = int64(256 << 20)
)

type BuildSpec struct {
	Runtime              string
	SourceDirectory      string
	CandidateDirectory   string
	TypeScriptEntryPoint string
	Timeout              time.Duration
	MaxOutputBytes       int64
	MaxSourceFiles       int
	MaxSourceBytes       int64
	Environment          map[string]string
	// CacheDirectory holds the toolchain home and caches. It must be outside the candidate
	// directory, so it is never published as part of a release.
	CacheDirectory string
	// Sandbox selects where the toolchain runs. The zero value is the process mode.
	Sandbox Sandbox
}

type BuildResult struct {
	Runtime          string
	Executable       string
	WorkingDirectory string
	EntryPoint       string
}

type Diagnostics struct {
	Output    string
	Truncated bool
}

func Build(ctx context.Context, spec BuildSpec) (BuildResult, Diagnostics, error) {
	if spec.Runtime != RuntimeGo && spec.Runtime != RuntimeTypeScript {
		return BuildResult{}, Diagnostics{}, fmt.Errorf("unsupported function runtime %q", spec.Runtime)
	}
	if spec.Timeout <= 0 {
		spec.Timeout = defaultTimeout
	}
	if spec.MaxOutputBytes <= 0 {
		spec.MaxOutputBytes = defaultMaxOutput
	}
	if spec.MaxSourceFiles <= 0 {
		spec.MaxSourceFiles = defaultMaxFiles
	}
	if spec.MaxSourceBytes <= 0 {
		spec.MaxSourceBytes = defaultMaxBytes
	}
	if !filepath.IsAbs(spec.SourceDirectory) || !filepath.IsAbs(spec.CandidateDirectory) {
		return BuildResult{}, Diagnostics{}, errors.New("build source and candidate paths must be absolute")
	}
	if !filepath.IsAbs(spec.CacheDirectory) || filepath.Clean(spec.CacheDirectory) != spec.CacheDirectory {
		return BuildResult{}, Diagnostics{}, errors.New("build cache directory must be an absolute, clean path")
	}
	if err := requireEmptyDirectory(spec.CandidateDirectory); err != nil {
		return BuildResult{}, Diagnostics{}, err
	}
	workDirectory := filepath.Join(spec.CandidateDirectory, "work")
	if err := os.Mkdir(workDirectory, 0o700); err != nil {
		return BuildResult{}, Diagnostics{}, fmt.Errorf("create isolated build workspace: %w", err)
	}
	if _, err := snapshot.CopyDirectory(ctx, spec.SourceDirectory, workDirectory, snapshot.Limits{MaxFiles: spec.MaxSourceFiles, MaxBytes: spec.MaxSourceBytes}); err != nil {
		return BuildResult{}, Diagnostics{}, fmt.Errorf("copy immutable source snapshot into build workspace: %w", err)
	}
	buildCtx, cancel := context.WithTimeout(ctx, spec.Timeout)
	defer cancel()
	if err := prepareBuildCache(spec.CacheDirectory); err != nil {
		return BuildResult{}, Diagnostics{}, err
	}
	if err := spec.Sandbox.Validate(); err != nil {
		return BuildResult{}, Diagnostics{}, err
	}
	output := &boundedOutput{limit: spec.MaxOutputBytes}
	result := BuildResult{Runtime: spec.Runtime, WorkingDirectory: workDirectory}

	var step stepRunner
	if spec.Sandbox.Mode == SandboxContainer {
		image := spec.Sandbox.Images[spec.Runtime]
		if image == "" {
			return BuildResult{}, Diagnostics{}, fmt.Errorf("container sandbox needs an image for runtime %q", spec.Runtime)
		}
		// Validate the configured variables on the host, then build the container's own environment.
		if _, err := subprocess.Env(spec.Environment); err != nil {
			return BuildResult{}, Diagnostics{}, err
		}
		engine := spec.Sandbox.Engine
		if engine == "" {
			engine = "docker"
		}
		containerEnv := containerEnvironment(buildEnvironment(spec.Environment, containerCacheDir))
		run := containerRun{
			engine: engine, binary: spec.Sandbox.Binary, image: image,
			workDir: workDirectory, cacheDir: spec.CacheDirectory, outDir: spec.CandidateDirectory,
			environment: containerEnv, output: output,
		}
		step = func(ctx context.Context, allowNetwork bool, name string, args ...string) error {
			return runInContainer(ctx, run, allowNetwork, name, args...)
		}
	} else {
		environment, err := subprocess.Env(buildEnvironment(spec.Environment, spec.CacheDirectory))
		if err != nil {
			return BuildResult{}, Diagnostics{}, err
		}
		step = func(ctx context.Context, _ bool, name string, args ...string) error {
			return runCommand(ctx, workDirectory, environment, output, name, args...)
		}
	}

	return buildRuntime(buildCtx, spec, workDirectory, output, result, step)
}

func buildRuntime(buildCtx context.Context, spec BuildSpec, workDirectory string, output *boundedOutput, result BuildResult, step stepRunner) (BuildResult, Diagnostics, error) {
	switch spec.Runtime {
	case RuntimeGo:
		result.Executable = filepath.Join(spec.CandidateDirectory, "function")
		buildOutput := result.Executable
		if spec.Sandbox.Mode == SandboxContainer {
			// Dependencies are fetched with network access; the compile step has none.
			if err := step(buildCtx, true, "go", "mod", "download"); err != nil {
				return BuildResult{}, diagnostics(output), fmt.Errorf("fetch Go function dependencies: %w", err)
			}
			buildOutput = containerOutDir + "/function"
		}
		if err := step(buildCtx, false, "go", "build", "-trimpath", "-o", buildOutput, "."); err != nil {
			return BuildResult{}, diagnostics(output), fmt.Errorf("build Go function: %w", err)
		}
		if err := validateExecutable(result.Executable); err != nil {
			return BuildResult{}, diagnostics(output), err
		}
	case RuntimeTypeScript:
		// Install scripts are not run: dependencies with required install scripts need an explicit allowlist.
		if err := step(buildCtx, true, "npm", "ci", "--ignore-scripts", "--no-audit", "--no-fund"); err != nil {
			return BuildResult{}, diagnostics(output), fmt.Errorf("install TypeScript function dependencies: %w", err)
		}
		if err := step(buildCtx, false, "npm", "run", "build"); err != nil {
			return BuildResult{}, diagnostics(output), fmt.Errorf("build TypeScript function: %w", err)
		}
		if err := removeNPMExecutableShims(workDirectory); err != nil {
			return BuildResult{}, diagnostics(output), err
		}
		entryPoint, err := validateEntryPoint(workDirectory, spec.TypeScriptEntryPoint)
		if err != nil {
			return BuildResult{}, diagnostics(output), err
		}
		result.Executable = "node"
		result.EntryPoint = entryPoint
	}
	return result, diagnostics(output), nil
}

// stepRunner runs one toolchain command. allowNetwork is honored by the container sandbox only.
type stepRunner func(ctx context.Context, allowNetwork bool, name string, args ...string) error

// buildEnvironment gives the toolchains their own home and caches, so they never read the host
// home directory (credentials, tool configuration). These keys override configured values.
func buildEnvironment(configured map[string]string, cacheDirectory string) map[string]string {
	environment := make(map[string]string, len(configured)+7)
	for key, value := range configured {
		environment[key] = value
	}
	environment["HOME"] = filepath.Join(cacheDirectory, "home")
	environment["GOCACHE"] = filepath.Join(cacheDirectory, "go-build")
	environment["GOMODCACHE"] = filepath.Join(cacheDirectory, "go-mod")
	environment["GOPATH"] = filepath.Join(cacheDirectory, "go")
	environment["GOFLAGS"] = "-mod=readonly"
	environment["GOTOOLCHAIN"] = "local"
	environment["npm_config_cache"] = filepath.Join(cacheDirectory, "npm")
	return environment
}

func prepareBuildCache(cacheDirectory string) error {
	for _, name := range []string{"home", "go-build", "go-mod", "go", "npm"} {
		if err := os.MkdirAll(filepath.Join(cacheDirectory, name), 0o700); err != nil {
			return fmt.Errorf("create build cache directory %q: %w", name, err)
		}
	}
	return nil
}

func removeNPMExecutableShims(root string) error {
	nodeModules := filepath.Join(root, "node_modules")
	if _, err := os.Lstat(nodeModules); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("inspect TypeScript dependencies: %w", err)
	}
	var shims []string
	err := filepath.WalkDir(nodeModules, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() && entry.Name() == ".bin" {
			shims = append(shims, path)
			return filepath.SkipDir
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("find TypeScript executable shims: %w", err)
	}
	for _, path := range shims {
		if err := os.RemoveAll(path); err != nil {
			return fmt.Errorf("remove TypeScript executable shims: %w", err)
		}
	}
	return nil
}

func requireEmptyDirectory(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("inspect build candidate: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("build candidate must be a directory, not a symlink")
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return fmt.Errorf("read build candidate: %w", err)
	}
	if len(entries) != 0 {
		return errors.New("build candidate must be empty")
	}
	return nil
}

func validateExecutable(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("inspect Go function executable: %w", err)
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("go function output must be a regular file, not a symlink")
	}
	if err := os.Chmod(path, info.Mode().Perm()|0o100); err != nil {
		return fmt.Errorf("mark Go function executable: %w", err)
	}
	return nil
}

func validateEntryPoint(root, entryPoint string) (string, error) {
	if entryPoint == "" {
		return "", errors.New("TypeScript entryPoint is required")
	}
	clean := filepath.Clean(entryPoint)
	if filepath.IsAbs(clean) || !filepath.IsLocal(clean) {
		return "", errors.New("TypeScript entryPoint must be a clean path inside the build workspace")
	}
	path := filepath.Join(root, clean)
	info, err := os.Lstat(path)
	if err != nil {
		return "", fmt.Errorf("inspect TypeScript entryPoint: %w", err)
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("TypeScript entryPoint must be a regular file, not a symlink")
	}
	return path, nil
}

func runCommand(ctx context.Context, directory string, environment []string, output io.Writer, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...) // #nosec G204 -- only fixed Go/npm toolchain commands are executed without a shell.
	cmd.Dir = directory
	cmd.Env = environment
	cmd.Stdout = output
	cmd.Stderr = output
	subprocess.Configure(cmd)
	runErr := cmd.Run()
	cleanupErr := subprocess.Cleanup(cmd)
	if cleanupErr != nil {
		runErr = errors.Join(runErr, fmt.Errorf("stop function build process group: %w", cleanupErr))
	}
	if runErr != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("command %q ended after its deadline: %w", name, ctx.Err())
		}
		return fmt.Errorf("command %q failed: %w", name, runErr)
	}
	return nil
}

type boundedOutput struct {
	mu        sync.Mutex
	limit     int64
	buffer    strings.Builder
	truncated bool
}

func (b *boundedOutput) Write(value []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	remaining := b.limit - int64(b.buffer.Len())
	if remaining > 0 {
		if int64(len(value)) > remaining {
			_, _ = b.buffer.Write(value[:remaining])
			b.truncated = true
		} else {
			_, _ = b.buffer.Write(value)
		}
	} else if len(value) > 0 {
		b.truncated = true
	}
	return len(value), nil
}

func diagnostics(output *boundedOutput) Diagnostics {
	output.mu.Lock()
	defer output.mu.Unlock()
	return Diagnostics{Output: output.buffer.String(), Truncated: output.truncated}
}
