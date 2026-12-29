package main

import (
	"bytes"
	"context"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/functionmanager"
	"github.com/sandrolain/events-bridge/src/utils"
)

const testSecret = "do-not-show-this"

// secretOptions has secrets in env and, at several depths, in the source options.
func secretOptions(t *testing.T, root string) *RunnerConfig {
	t.Helper()
	return runnerOptions(t, root, map[string]any{
		"env": map[string]any{"B_TOKEN": "env:FNTEST_B", "A_TOKEN": "env:FNTEST_A", "PLAIN": testSecret}, //nolint:gosec // references, not credentials
		"source": map[string]any{"type": "git", "options": map[string]any{
			"remoteUrl": "file:///srv/repository",
			"auth":      map[string]any{"password": "env:FNTEST_PASSWORD", "keys": []any{" env:FNTEST_KEY "}}, //nolint:gosec // references, not credentials
		}},
	})
}

// unset removes variables for one test.
func unset(t *testing.T, names ...string) {
	t.Helper()
	for _, name := range names {
		t.Setenv(name, "")
		if err := os.Unsetenv(name); err != nil {
			t.Fatal(err)
		}
	}
}

// recordingDocker puts a Docker CLI on PATH that records each call, and returns the calls so far.
func recordingDocker(t *testing.T) func() string {
	t.Helper()
	directory := t.TempDir()
	record := filepath.Join(directory, "calls")
	script := "#!/bin/sh\necho \"$@\" >>'" + record + "'\n"
	if err := os.WriteFile(filepath.Join(directory, "docker"), []byte(script), 0o700); err != nil { //nolint:gosec // the test CLI must be executable
		t.Fatal(err)
	}
	t.Setenv("PATH", directory+string(os.PathListSeparator)+os.Getenv("PATH"))
	return func() string {
		data, _ := os.ReadFile(record) //nolint:gosec // test directory
		return string(data)
	}
}

func listTree(t *testing.T, root string) []string {
	t.Helper()
	var entries []string
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		entries = append(entries, path+" "+info.Mode().String())
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return entries
}

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &logs
}

func TestManagerMode(t *testing.T) {
	for value, valid := range map[string]bool{"": true, "external": true, "External": false, "internal": false, " external": false} {
		t.Run(value, func(t *testing.T) {
			t.Setenv(functionmanager.ModeVariable, value)
			root := shortFunctionRoot(t)
			cfg := new(RunnerConfig)
			parseErr := utils.ParseConfig(map[string]any{"name": "sample", "source": map[string]any{"type": "git"}, "socketDir": root}, cfg)
			runner, err := NewRunner(cfg)
			if valid {
				if parseErr != nil || err != nil {
					t.Fatalf("errors = %v, %v", parseErr, err)
				}
				if err := runner.Close(); err != nil {
					t.Fatal(err)
				}
				return
			}
			for _, got := range []error{parseErr, err} {
				if got == nil || !strings.Contains(got.Error(), "EB_FUNCTION_MANAGER") || !strings.Contains(got.Error(), `"external"`) {
					t.Errorf("error = %v", got)
				}
			}
		})
	}
}

func TestExternalRunnerOnlyCalls(t *testing.T) {
	logs := captureLogs(t)
	calls := recordingDocker(t)
	unset(t, "FNTEST_A", "FNTEST_B", "FNTEST_PASSWORD", "FNTEST_KEY")
	t.Setenv(functionmanager.ModeVariable, functionmanager.ExternalMode)
	opened := new(atomic.Int32)
	withSource(t, func(connectors.BuildSourceConfig) (connectors.BuildSource, error) {
		opened.Add(1)
		return idleSource{}, nil
	})
	root := shortFunctionRoot(t)
	functionSocket(t, root, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_, _ = w.Write(append([]byte("answer "), body...))
	})
	before := listTree(t, root)

	cfg := secretOptions(t, root)
	cfg.Timeout = time.Second
	runner, err := NewRunner(cfg)
	if err != nil {
		t.Fatal(err)
	}
	input := functionInput([]byte("event"), nil, []byte("1"))
	if err := runner.Process(context.Background(), input); err != nil {
		t.Fatal(err)
	}
	assertInput(t, input, "answer event", nil)
	for range 2 {
		if err := runner.Close(); err != nil {
			t.Fatal(err)
		}
	}

	if got := calls(); got != "" || opened.Load() != 0 {
		t.Errorf("engine calls = %q, sources opened = %d", got, opened.Load())
	}
	if after := listTree(t, root); !slices.Equal(before, after) {
		t.Errorf("socket directory changed: %v, then %v", before, after)
	}
	if strings.Count(logs.String(), "managed by a separate process") != 1 || strings.Contains(logs.String(), testSecret) {
		t.Errorf("logs = %s", logs)
	}
}

// The control of the test above: the recording CLI sees the calls of a manager.
func TestRecordingDockerSeesAManager(t *testing.T) {
	calls := recordingDocker(t)
	runner, err := NewRunner(runnerOptions(t, shortFunctionRoot(t), nil))
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); calls() == "" && time.Now().Before(deadline); {
		time.Sleep(5 * time.Millisecond)
	}
	if err := runner.Close(); err != nil {
		t.Fatal(err)
	}
	if calls() == "" {
		t.Fatal("no engine call recorded")
	}
}

func TestMissingSecretsStopTheManagingProcess(t *testing.T) {
	constructors := map[string]func(any) (io.Closer, error){
		"built-in": func(cfg any) (io.Closer, error) { return NewRunner(cfg) },
		"separate": func(cfg any) (io.Closer, error) { return NewFunctionManager(cfg) },
	}
	for form, construct := range constructors {
		t.Run(form, func(t *testing.T) {
			logs := captureLogs(t)
			unset(t, "FNTEST_A", "FNTEST_B", "FNTEST_PASSWORD", "FNTEST_KEY")
			root := shortFunctionRoot(t)
			cfg := secretOptions(t, root)
			_, err := construct(cfg)
			want := `function "sample": env.A_TOKEN: environment variable "FNTEST_A" is not set
env.B_TOKEN: environment variable "FNTEST_B" is not set
source.options.auth.keys[0]: environment variable "FNTEST_KEY" is not set
source.options.auth.password: environment variable "FNTEST_PASSWORD" is not set`
			if err == nil || err.Error() != want {
				t.Fatalf("error =\n%v\nwant\n%s", err, want)
			}
			if strings.Contains(logs.String(), testSecret) {
				t.Errorf("logs = %s", logs)
			}
			if entries := listTree(t, root); len(entries) != 1 {
				t.Errorf("created %v", entries)
			}

			// Set but empty is a value.
			for _, name := range []string{"FNTEST_A", "FNTEST_B", "FNTEST_PASSWORD", "FNTEST_KEY"} {
				t.Setenv(name, "")
			}
			closer, err := construct(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := closer.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestMissingSecretFileIsNamed(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent-secret")
	cfg := runnerOptions(t, shortFunctionRoot(t), map[string]any{"env": map[string]any{"TOKEN": "file:" + missing}})
	if _, err := NewFunctionManager(cfg); err == nil || !strings.Contains(err.Error(), missing) || !strings.Contains(err.Error(), `"TOKEN"`) {
		t.Fatalf("error = %v", err)
	}
}

func TestOnlyOneManager(t *testing.T) {
	builtIn := func(cfg *RunnerConfig) (io.Closer, error) { return NewRunner(cfg) }
	separate := func(cfg *RunnerConfig) (io.Closer, error) { return NewFunctionManager(cfg) }
	for name, order := range map[string][2]func(*RunnerConfig) (io.Closer, error){
		"built-in first": {builtIn, separate},
		"separate first": {separate, builtIn},
		"two separate":   {separate, separate},
	} {
		t.Run(name, func(t *testing.T) {
			root := shortFunctionRoot(t)
			first, err := order[0](runnerOptions(t, root, nil))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := order[1](runnerOptions(t, root, nil)); err == nil || !strings.Contains(err.Error(), "EB_FUNCTION_MANAGER=external") {
				t.Errorf("second manager error = %v", err)
			}
			if err := first.Close(); err != nil {
				t.Fatal(err)
			}
			second, err := order[1](runnerOptions(t, root, nil))
			if err != nil {
				t.Fatalf("lock not released: %v", err)
			}
			if err := second.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestFunctionManagerIgnoresTheMode(t *testing.T) {
	for _, value := range []string{"external", "other"} {
		cfg := runnerOptions(t, shortFunctionRoot(t), nil)
		t.Setenv(functionmanager.ModeVariable, value)
		manager, err := NewFunctionManager(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := manager.Close(); err != nil {
			t.Fatal(err)
		}
		t.Setenv(functionmanager.ModeVariable, "")
	}
}

// adoptingDocker puts a Docker CLI on PATH that knows one running container of the function.
func adoptingDocker(t *testing.T) {
	t.Helper()
	container := `{"Name":"/kept","State":{"Running":true},"Config":{"Image":"image","Labels":{` +
		`"events-bridge.function.owner":"events-bridge","events-bridge.function.name":"sample",` +
		`"events-bridge.function.volume":"events-bridge-functions","events-bridge.function.version":"0000000a"}}}`
	directory := t.TempDir()
	script := "#!/bin/sh\ncase \"$1\" in\nps) echo kept ;;\ncontainer) echo '" + container + "' ;;\nesac\n"
	if err := os.WriteFile(filepath.Join(directory, "docker"), []byte(script), 0o700); err != nil { //nolint:gosec // the test CLI must be executable
		t.Fatal(err)
	}
	t.Setenv("PATH", directory+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// Close of the separate manager leaves the adopted function, and the built-in form does not.
func TestCloseOfEachForm(t *testing.T) {
	for name, test := range map[string]struct {
		construct func(any) (io.Closer, error)
		keeps     bool
	}{
		"built-in": {func(cfg any) (io.Closer, error) { return NewRunner(cfg) }, false},
		"separate": {func(cfg any) (io.Closer, error) { return NewFunctionManager(cfg) }, true},
	} {
		t.Run(name, func(t *testing.T) {
			adoptingDocker(t)
			root := shortFunctionRoot(t)
			directory := filepath.Join(root, "sample", "0000000a")
			if err := os.MkdirAll(directory, 0o700); err != nil {
				t.Fatal(err)
			}
			listener, err := net.Listen("unix", filepath.Join(directory, "f.sock"))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = listener.Close() }()
			link := filepath.Join(root, "sample", "active")
			if err := os.Symlink("0000000a/f.sock", link); err != nil {
				t.Fatal(err)
			}
			closer, err := test.construct(runnerOptions(t, root, nil))
			if err != nil {
				t.Fatal(err)
			}
			// The state file is written when the version is adopted.
			state := filepath.Join(root, ".manager", "sample", "state.json")
			for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
				if _, err := os.Stat(state); err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("the version was not adopted")
				}
			}
			if err := closer.Close(); err != nil {
				t.Fatal(err)
			}
			_, linkErr := os.Lstat(link)
			_, dirErr := os.Stat(directory)
			if kept := linkErr == nil && dirErr == nil; kept != test.keeps {
				t.Fatalf("kept = %v: %v, %v", kept, linkErr, dirErr)
			}
		})
	}
}
