package functionmanager

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/common/containerrun"
)

func fakeCLI(t *testing.T, body string) (string, string, string) {
	t.Helper()
	dir := t.TempDir()
	argsPath := filepath.Join(dir, "args")
	envPath := filepath.Join(dir, "environment")
	binary := filepath.Join(dir, "docker-fake")
	script := "#!/bin/sh\nprintf '%s\\n' \"$@\" > " + shellQuote(argsPath) + "\n" +
		"printf '%s' \"${FUNCTION_SECRET-}\" > " + shellQuote(envPath) + "\n" +
		"printf '%s' \"${DOCKER_HOST-}\" > " + shellQuote(envPath+".docker-host") + "\n" + body + "\n"
	if err := os.WriteFile(binary, []byte(script), 0o700); err != nil { //nolint:gosec // the test CLI must be executable
		t.Fatal(err)
	}
	return binary, argsPath, envPath
}

func shellQuote(value string) string { return "'" + strings.ReplaceAll(value, "'", "'\\''") + "'" }

func readArgs(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path) //nolint:gosec // path is supplied by the isolated test helper
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

func TestBuildArgumentsAndDaemonSelection(t *testing.T) {
	binary, argsPath, _ := fakeCLI(t, "exit 0")
	engine := Engine{Binary: binary, Host: "tcp://daemon:2375", Context: "staging"}
	err := engine.Build(context.Background(), BuildRequest{
		ContextDir: "/work/app", Dockerfile: "Dockerfile", Image: "app:latest",
		Labels: map[string]string{"z": "last", "a": "first"},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"--host", "tcp://daemon:2375", "--context", "staging", "build", "--quiet", "--file", "/work/app/Dockerfile", "--tag", "app:latest", "--label", "a=first", "--label", "z=last", "/work/app"}
	if got := readArgs(t, argsPath); !reflect.DeepEqual(got, want) {
		t.Fatalf("args = %#v, want %#v", got, want)
	}
}

func TestStartArgumentsAndSecretEnvironment(t *testing.T) {
	binary, argsPath, envPath := fakeCLI(t, "exit 0")
	engine := Engine{Binary: binary}
	err := engine.Start(context.Background(), StartRequest{
		Name: "fn-1", Image: "fn:latest", Labels: map[string]string{"z": "2", "a": "1"},
		Env:    map[string]string{"FUNCTION_SECRET": "secret-value"},
		Policy: containerrun.Policy{Network: "none"}, Volume: "cache", VolumeSubpath: "deps/v1", Target: "/cache",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"run", "--detach", "--pull=never", "--log-driver=local", "--log-opt", "max-size=10m", "--log-opt", "max-file=3", "--name", "fn-1", "--label", "a=1", "--label", "z=2", "--env", "FUNCTION_SECRET", "--cap-drop=ALL", "--security-opt=no-new-privileges", "--network=none", "--mount", "type=volume,source=cache,volume-subpath=deps/v1,target=/cache", "fn:latest"}
	got := readArgs(t, argsPath)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("args = %#v, want %#v", got, want)
	}
	joined := strings.Join(got, " ")
	if strings.Contains(joined, "secret-value") {
		t.Fatalf("secret appeared in arguments: %s", joined)
	}
	env, err := os.ReadFile(envPath) //nolint:gosec // path is supplied by the isolated test helper
	if err != nil || string(env) != "secret-value" {
		t.Fatalf("environment secret = %q, err = %v", env, err)
	}
}

func TestStartRejectsReservedEnvironmentNames(t *testing.T) {
	reserved := []string{"bad-name", "HOME", "PATH", "DOCKER_HOST", "BUILDX_CONFIG", "BUILDKIT_PROGRESS", "LD_PRELOAD", "GODEBUG"}
	for _, name := range reserved {
		t.Run(name, func(t *testing.T) {
			binary, _, _ := fakeCLI(t, "exit 0")
			err := (Engine{Binary: binary}).Start(context.Background(), StartRequest{
				Name: "fn", Image: "fn", Env: map[string]string{name: "value"},
			})
			if err == nil || strings.Contains(err.Error(), "value") {
				t.Fatalf("Start error = %v", err)
			}
		})
	}
}

func TestStartAcceptsOtherGoEnvironmentNames(t *testing.T) {
	for _, name := range []string{"GOOGLE_API_KEY", "GOMEMLIMIT", "GOFLAGS"} {
		t.Run(name, func(t *testing.T) {
			binary, _, _ := fakeCLI(t, "exit 0")
			if err := (Engine{Binary: binary}).Start(context.Background(), StartRequest{
				Name: "fn", Image: "fn", Env: map[string]string{name: "value"}, Volume: "v", VolumeSubpath: "sub", Target: "/target",
			}); err != nil {
				t.Fatalf("Start rejected %s: %v", name, err)
			}
		})
	}
}

func TestBuildAndStartInheritDockerHost(t *testing.T) {
	t.Setenv("DOCKER_HOST", "tcp://inherited:2375")
	for _, operation := range []string{"build", "start"} {
		t.Run(operation, func(t *testing.T) {
			binary, _, envPath := fakeCLI(t, "exit 0")
			engine := Engine{Binary: binary}
			var err error
			if operation == "build" {
				err = engine.Build(context.Background(), BuildRequest{ContextDir: ".", Dockerfile: "Dockerfile", Image: "fn"})
			} else {
				err = engine.Start(context.Background(), StartRequest{Name: "fn", Image: "fn", Volume: "v", VolumeSubpath: "sub", Target: "/target"})
			}
			if err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(envPath + ".docker-host") //nolint:gosec // path is supplied by the isolated test helper
			if err != nil || string(got) != "tcp://inherited:2375" {
				t.Fatalf("DOCKER_HOST = %q, err = %v", got, err)
			}
		})
	}
}

func TestCommandErrorRedactsSecretAndKeepsTail(t *testing.T) {
	binary, _, _ := fakeCLI(t, "printf '%s' \"$FUNCTION_SECRET\"\nprintf '%17000s' '' | tr ' ' x\nprintf TAIL_MARKER\nexit 1")
	engine := Engine{Binary: binary}
	err := engine.Start(context.Background(), StartRequest{Name: "fn", Image: "fn", Env: map[string]string{"FUNCTION_SECRET": "private-value"}, Volume: "v", VolumeSubpath: "sub", Target: "/target"})
	if err == nil || strings.Contains(err.Error(), "private-value") || !strings.Contains(err.Error(), "TAIL_MARKER") {
		t.Fatalf("Start error does not safely contain output tail: %v", err)
	}
	if len(err.Error()) > outputLimit+256 {
		t.Fatalf("error output exceeds bound: %d bytes", len(err.Error()))
	}
}

func TestCommandRedactsSecretsInRetainedTail(t *testing.T) {
	secret := "private-value"
	binary, _, _ := fakeCLI(t, "printf '%17000s' '' | tr ' ' x\nprintf '%s' \"$FUNCTION_SECRET\"\nexit 1")
	err := (Engine{Binary: binary}).Start(context.Background(), StartRequest{
		Name: "fn", Image: "fn", Env: map[string]string{"FUNCTION_SECRET": secret}, Volume: "v", VolumeSubpath: "sub", Target: "/target",
	})
	if err == nil || strings.Contains(err.Error(), secret) || !strings.Contains(err.Error(), "[REDACTED]") {
		t.Fatalf("retained output was not redacted: %v", err)
	}
}

func TestSuccessfulCommandRedactsSecretInText(t *testing.T) {
	const secret = "private-value"
	binary, _, _ := fakeCLI(t, "printf '%s' \"$FUNCTION_SECRET\"")
	got, err := (Engine{Binary: binary}).run(context.Background(), map[string]string{"FUNCTION_SECRET": secret}, []string{secret}, "logs")
	if err != nil || strings.Contains(got, secret) || got != "[REDACTED]" {
		t.Fatalf("run text = %q, err = %v", got, err)
	}
}

func TestCommandRedactsSecretCrossingOutputLimit(t *testing.T) {
	secret := strings.Repeat("s", 64)
	binary, _, _ := fakeCLI(t, "printf '%16380s' '' | tr ' ' x\nprintf '%s' \"$FUNCTION_SECRET\"\nprintf '%16300s' '' | tr ' ' y\nexit 1")
	err := (Engine{Binary: binary}).Start(context.Background(), StartRequest{
		Name: "fn", Image: "fn", Env: map[string]string{"FUNCTION_SECRET": secret}, Volume: "v", VolumeSubpath: "sub", Target: "/target",
	})
	if err == nil || strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), strings.Repeat("s", 10)) {
		t.Fatalf("secret fragment remained across output limit: %v", err)
	}
}

func TestCommandRedactsContainedSecretsLongestFirst(t *testing.T) {
	binary, _, _ := fakeCLI(t, "printf '%s:%s' \"$FUNCTION_SECRET\" \"$SHORT_SECRET\"\nexit 1")
	err := (Engine{Binary: binary}).Start(context.Background(), StartRequest{
		Name: "fn", Image: "fn", Env: map[string]string{"FUNCTION_SECRET": "secret-long", "SHORT_SECRET": "secret"}, Volume: "v", VolumeSubpath: "sub", Target: "/target",
	})
	if err == nil || strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "-long") {
		t.Fatalf("contained secret remained: %v", err)
	}
}

func TestStartRejectsNULEnvironmentWithoutValue(t *testing.T) {
	const secret = "hidden\x00value"
	binary, _, _ := fakeCLI(t, "exit 0")
	err := (Engine{Binary: binary}).Start(context.Background(), StartRequest{
		Name: "fn", Image: "fn", Env: map[string]string{"FUNCTION_SECRET": secret}, Volume: "v", VolumeSubpath: "sub", Target: "/target",
	})
	if err == nil || strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "hidden") {
		t.Fatalf("NUL environment error exposed its value: %v", err)
	}
}

func TestCommandTimeoutPreservesDeadlineError(t *testing.T) {
	binary, _, _ := fakeCLI(t, "sleep 2")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := (Engine{Binary: binary}).Build(ctx, BuildRequest{ContextDir: ".", Dockerfile: "Dockerfile", Image: "fn"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Build error = %v, want DeadlineExceeded", err)
	}
}

func TestRemoveAbsentContainerIsSuccess(t *testing.T) {
	binary, _, _ := fakeCLI(t, "echo 'Error: No such container: gone' >&2\nexit 1")
	if err := (Engine{Binary: binary}).Remove(context.Background(), "gone"); err != nil {
		t.Fatal(err)
	}
}

func TestRemoveArguments(t *testing.T) {
	binary, argsPath, _ := fakeCLI(t, "exit 0")
	if err := (Engine{Binary: binary}).Remove(context.Background(), "fn"); err != nil {
		t.Fatal(err)
	}
	want := []string{"rm", "--force", "--volumes", "fn"}
	if got := readArgs(t, argsPath); !reflect.DeepEqual(got, want) {
		t.Fatalf("args = %#v, want %#v", got, want)
	}
}

func TestInspectParsesContainer(t *testing.T) {
	binary, argsPath, _ := fakeCLI(t, "printf '%s' '{\"State\":{\"Running\":false,\"ExitCode\":23},\"Config\":{\"Labels\":{\"owner\":\"test\"}}}'\nprintf 'daemon warning' >&2")
	got, err := (Engine{Binary: binary}).Inspect(context.Background(), "fn")
	if err != nil {
		t.Fatal(err)
	}
	want := Container{Running: false, ExitCode: 23, Labels: map[string]string{"owner": "test"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Inspect = %#v, want %#v", got, want)
	}
	args := readArgs(t, argsPath)
	if len(args) < 5 || args[0] != "container" || args[1] != "inspect" || strings.Contains(args[3], ".Config.Env") || !strings.Contains(args[3], ".State.Running") || !strings.Contains(args[3], ".State.ExitCode") || !strings.Contains(args[3], ".Config.Labels") {
		t.Fatalf("Inspect args = %#v", args)
	}
}

func TestInspectMissingContainer(t *testing.T) {
	binary, _, _ := fakeCLI(t, "echo 'No such container: absent' >&2\nexit 1")
	_, err := (Engine{Binary: binary}).Inspect(context.Background(), "absent")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("Inspect error = %v, want ErrNotFound", err)
	}
}

func TestStopArguments(t *testing.T) {
	binary, argsPath, _ := fakeCLI(t, "exit 0")
	if err := (Engine{Binary: binary}).Stop(context.Background(), "fn", 1500*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	want := []string{"stop", "--time", "2", "fn"}
	if got := readArgs(t, argsPath); !reflect.DeepEqual(got, want) {
		t.Fatalf("args = %#v, want %#v", got, want)
	}
}

func TestLogsReturnsTail(t *testing.T) {
	binary, _, _ := fakeCLI(t, "printf 'log-tail'")
	got, err := (Engine{Binary: binary}).Logs(context.Background(), "fn", 8)
	if err != nil || got != "log-tail" {
		t.Fatalf("Logs = %q, %v", got, err)
	}
}

func TestMountValueRejectsCommaAndControl(t *testing.T) {
	for _, value := range []string{"bad,value", "bad\nvalue"} {
		t.Run(fmt.Sprintf("%q", value), func(t *testing.T) {
			if err := validateMountValue("volume", value); err == nil {
				t.Fatalf("accepted mount value %q", value)
			}
		})
	}
}

func TestStartRejectsInvalidMountsBeforeLaunchingCLI(t *testing.T) {
	cases := []struct {
		name string
		set  func(*StartRequest)
	}{
		{"empty volume", func(r *StartRequest) { r.Volume = "" }},
		{"empty subpath", func(r *StartRequest) { r.VolumeSubpath = "" }},
		{"dot subpath", func(r *StartRequest) { r.VolumeSubpath = "." }},
		{"absolute subpath", func(r *StartRequest) { r.VolumeSubpath = "/sub" }},
		{"unclean subpath", func(r *StartRequest) { r.VolumeSubpath = "a/../b" }},
		{"empty target", func(r *StartRequest) { r.Target = "" }},
		{"relative target", func(r *StartRequest) { r.Target = "target" }},
		{"unclean target", func(r *StartRequest) { r.Target = "/a/../b" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			binary, argsPath, _ := fakeCLI(t, "exit 0")
			req := StartRequest{Name: "fn", Image: "fn", Volume: "v", VolumeSubpath: "sub", Target: "/target"}
			tc.set(&req)
			if err := (Engine{Binary: binary}).Start(context.Background(), req); err == nil {
				t.Fatal("Start accepted invalid mount")
			}
			if _, err := os.Stat(argsPath); !os.IsNotExist(err) {
				t.Fatalf("CLI launched for invalid mount: stat error = %v", err)
			}
		})
	}
}

func TestListArgumentsAndDecoding(t *testing.T) {
	binary, argsPath, _ := fakeCLI(t, `case "$1" in
ps) printf 'a\nb\na\n' ;;
container) printf '%s\n' '{"Name":"/one","State":{"Running":true,"ExitCode":0},"Config":{"Image":"i","Labels":{}}}' '{"Name":"/two","State":{"Running":false,"ExitCode":2},"Config":{"Image":"j","Labels":{}}}' ;;
esac`)
	got, err := (Engine{Binary: binary}).Containers(context.Background(), map[string]string{"z": "2", "a": "1"})
	if err != nil || len(got) != 2 || got[0].Name != "one" || !got[0].Running || got[1].Image != "j" || got[1].ExitCode != 2 {
		t.Fatalf("Containers = %#v, %v", got, err)
	}
	args := readArgs(t, argsPath)
	if strings.Contains(strings.Join(args, " "), ".Config.Env") || !reflect.DeepEqual(args[len(args)-2:], []string{"a", "b"}) {
		t.Fatalf("args = %#v", args)
	}
}

func TestImageLabelsOfMissingImage(t *testing.T) {
	binary, _, _ := fakeCLI(t, "echo 'Error: No such image: gone' >&2\nexit 1")
	if _, err := (Engine{Binary: binary}).ImageLabels(context.Background(), "gone"); !errors.Is(err, ErrImageNotFound) {
		t.Fatalf("ImageLabels error = %v, want ErrImageNotFound", err)
	}
}
