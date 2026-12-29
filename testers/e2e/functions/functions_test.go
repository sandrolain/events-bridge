//go:build e2e

// Package functionse2e runs the example of examples/http-function against a real container engine,
// with the built-in and with the separate function manager.
package functionse2e

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/time/rate"
)

const (
	optInVariable = "EVENTS_BRIDGE_FUNCTIONS_E2E"
	// prefixVariable changes the prefix of every resource that the test creates.
	prefixVariable = "EVENTS_BRIDGE_FUNCTIONS_E2E_PREFIX"
	// platformVariable builds and runs the service image and the functions for another platform,
	// for example linux/amd64.
	platformVariable = "EVENTS_BRIDGE_FUNCTIONS_E2E_PLATFORM"

	ownerLabel   = "events-bridge.function.owner"
	nameLabel    = "events-bridge.function.name"
	engineSocket = "/var/run/docker.sock"
	lockMessage  = "is already managed below"
	// compose.yaml needs a group even for the commands that use none; init.sh writes the real one.
	anyGroup = "DOCKER_GID=0"

	builtinFile  = "compose.yaml"
	separateFile = "compose.separate.yaml"

	// Long enough for a build with an empty cache, also under emulation.
	startLimit = 10 * time.Minute
	// A push is visible after one poll (5s), a build and a start.
	deployLimit = 3 * time.Minute
)

var languages = []string{"go", "node", "python"}

func TestFunctionsExample(t *testing.T) {
	if os.Getenv(optInVariable) != "1" {
		t.Skip("run through task test-e2e-functions to enable the functions E2E suite")
	}
	root, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal(err)
	}
	prefix := os.Getenv(prefixVariable)
	if prefix == "" {
		prefix = "eb-fn-e2e"
	}
	suite := &suite{
		root: root, platform: os.Getenv(platformVariable), id: prefix + "-" + randomHex(t, 3),
	}
	suite.bridgeImage, suite.gitImage = suite.id+"-bridge:e2e", suite.id+"-git:e2e"
	// Registered first, so it runs after both forms have removed their containers.
	t.Cleanup(func() { suite.removeImages(t) })

	builder := suite.newStack(t, "build", builtinFile)
	builder.env = append(builder.env, anyGroup)
	started := time.Now()
	builder.compose(t, 30*time.Minute, builtinFile, "build", "git-http", "events-bridge")
	t.Logf("images built in %s", time.Since(started).Round(time.Second))

	for _, form := range []string{"builtin", "separate"} {
		t.Run(form, func(t *testing.T) {
			t.Parallel()
			suite.run(t, form == "separate")
		})
	}
}

type suite struct {
	root, id, platform    string
	bridgeImage, gitImage string
	initMu                sync.Mutex // both forms build the same Git server image
}

func (s *suite) removeImages(t *testing.T) {
	for _, image := range []string{s.bridgeImage, s.gitImage} {
		if _, err := docker(time.Minute, "image", "inspect", image); err != nil {
			continue
		}
		if output, err := docker(time.Minute, "image", "rm", image); err != nil {
			t.Errorf("remove image %s: %v: %s", image, err, output)
		}
	}
}

// stack is one copy of the example with its own project, ports, volume and owner.
type stack struct {
	suite  *suite
	name   string // project, volume and owner
	dir    string
	file   string // the Compose file of the form
	env    []string
	token  string
	secret string
	url    string
	git    string
}

func (s *suite) newStack(t *testing.T, kind, file string) *stack {
	t.Helper()
	st := &stack{
		suite: s, name: s.id + "-" + kind, file: file,
		token: randomHex(t, 16), secret: randomHex(t, 16),
	}
	// Below the repository: the engine of a virtual machine cannot mount the system temporary directory.
	parent := filepath.Join(s.root, "context", ".tmp")
	if err := os.MkdirAll(parent, 0o700); err != nil {
		t.Fatal(err)
	}
	st.dir = filepath.Join(parent, st.name)
	if err := os.CopyFS(st.dir, os.DirFS(filepath.Join(s.root, "examples", "http-function"))); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(st.dir, ".env")); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	// os.CopyFS does not keep the executable bit.
	if err := os.Chmod(filepath.Join(st.dir, "init.sh"), 0o700); err != nil { // #nosec G302 -- a script that the test runs.
		t.Fatal(err)
	}
	httpPort, gitPort := freePort(t), freePort(t)
	st.url = "http://127.0.0.1:" + httpPort
	st.git = "http://127.0.0.1:" + gitPort + "/git/function-demo/"
	st.env = []string{
		"COMPOSE_PROJECT_NAME=" + st.name,
		"EVENTS_BRIDGE_DIR=" + s.root,
		"EVENTS_BRIDGE_IMAGE=" + s.bridgeImage,
		"GIT_HTTP_IMAGE=" + s.gitImage,
		"HTTP_PORT=" + httpPort,
		"GIT_PORT=" + gitPort,
		"FUNCTIONS_VOLUME=" + st.name,
		"FUNCTION_OWNER=" + st.name,
		"BRIDGE_TOKEN=" + st.token,
		"FUNCTION_SECRET=" + st.secret,
	}
	t.Cleanup(func() { st.remove(t) })
	if s.platform != "" {
		for _, name := range []string{builtinFile, separateFile} {
			st.writePlatformOverride(t, name)
		}
	}
	return st
}

// writePlatformOverride builds and runs the service image for the platform, and makes the Docker
// CLI of the manager build and run the functions for it.
func (st *stack) writePlatformOverride(t *testing.T, file string) {
	t.Helper()
	services := []string{"events-bridge"}
	if file == separateFile {
		services = append(services, "function-manager")
	}
	text := "services:\n"
	for _, service := range services {
		text += fmt.Sprintf("  %s:\n    platform: %s\n    environment:\n      DOCKER_DEFAULT_PLATFORM: %s\n",
			service, st.suite.platform, st.suite.platform)
	}
	if err := os.WriteFile(filepath.Join(st.dir, "platform."+file), []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

// environment is that of the test without the variables that the example reads.
func (st *stack) environment() []string {
	used := []string{"COMPOSE_", "DOCKER_GID=", "DOCKER_DEFAULT_PLATFORM=", "EB_"}
	for _, entry := range st.env {
		name, _, _ := strings.Cut(entry, "=")
		used = append(used, name+"=")
	}
	var env []string
	for _, entry := range os.Environ() {
		if !slices.ContainsFunc(used, func(prefix string) bool { return strings.HasPrefix(entry, prefix) }) {
			env = append(env, entry)
		}
	}
	return append(env, st.env...)
}

func (st *stack) command(timeout time.Duration, name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...) // #nosec G204 -- fixed programs of this test.
	cmd.Dir = st.dir
	cmd.Env = st.environment()
	output, err := cmd.CombinedOutput()
	return st.redact(string(output)), errors.Join(err, ctx.Err())
}

func (st *stack) redact(text string) string {
	return strings.NewReplacer(st.token, "[token]", st.secret, "[secret]").Replace(text)
}

func (st *stack) composeArgs(file string, args ...string) []string {
	all := []string{"compose", "-f", file}
	if st.suite.platform != "" {
		all = append(all, "-f", "platform."+file)
	}
	return append(all, args...)
}

func (st *stack) compose(t *testing.T, timeout time.Duration, file string, args ...string) string {
	t.Helper()
	output, err := st.command(timeout, "docker", st.composeArgs(file, args...)...)
	if err != nil {
		t.Fatalf("docker compose %s: %v\n%s", strings.Join(args, " "), err, tail(output))
	}
	return output
}

func (st *stack) logs(service string) string {
	output, err := st.command(time.Minute, "docker", st.composeArgs(st.file, "logs", "--no-color", "--no-log-prefix", service)...)
	if err != nil {
		return output + err.Error()
	}
	return ansi.ReplaceAllString(output, "")
}

var ansi = regexp.MustCompile(`\x1b\[[0-9;]*m`)

// managerService is the service that builds and runs the functions.
func (st *stack) managerService() string {
	if st.file == separateFile {
		return "function-manager"
	}
	return "events-bridge"
}

func (st *stack) functionContainers(t *testing.T) []string {
	t.Helper()
	output, err := docker(time.Minute, "ps", "-aq", "--filter", "label="+ownerLabel+"="+st.name)
	if err != nil {
		t.Fatalf("list function containers: %v: %s", err, output)
	}
	return strings.Fields(output)
}

// remove deletes everything of the stack and fails the test when something remains.
func (st *stack) remove(t *testing.T) {
	if t.Failed() {
		st.dumpLogs(t)
	}
	st.env = append(st.env, anyGroup)
	down := func() (string, error) {
		return st.command(3*time.Minute, "docker", st.composeArgs(st.file, "down", "--volumes", "--remove-orphans")...)
	}
	// The first call stops the manager. Functions of a separate manager keep running, and hold the volume.
	_, _ = down()
	removeListed(t, []string{"ps", "-aq", "--filter", "label=" + ownerLabel + "=" + st.name}, "rm", "-f")
	if output, err := down(); err != nil {
		t.Errorf("compose down of %s: %v: %s", st.name, err, output)
	}
	removeListed(t, []string{"image", "ls", "-q", "--filter", "label=" + ownerLabel + "=" + st.name}, "image", "rm")
	if err := os.RemoveAll(st.dir); err != nil {
		t.Errorf("remove %s: %v", st.dir, err)
	}

	for kind, args := range map[string][]string{
		"function container": {"ps", "-aq", "--filter", "label=" + ownerLabel + "=" + st.name},
		"Compose container":  {"ps", "-aq", "--filter", "label=com.docker.compose.project=" + st.name},
		"function image":     {"image", "ls", "-q", "--filter", "label=" + ownerLabel + "=" + st.name},
		"volume":             {"volume", "ls", "-q", "--filter", "name=" + st.name},
		"network":            {"network", "ls", "-q", "--filter", "name=" + st.name},
	} {
		output, err := docker(time.Minute, args...)
		if err != nil || strings.TrimSpace(output) != "" {
			t.Errorf("a %s of %s remains: %q %v", kind, st.name, strings.TrimSpace(output), err)
		}
	}
	if _, err := os.Stat(st.dir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("directory %s remains: %v", st.dir, err)
	}
}

func removeListed(t *testing.T, list []string, remove ...string) {
	t.Helper()
	output, err := docker(time.Minute, list...)
	if err != nil {
		t.Errorf("docker %s: %v: %s", strings.Join(list, " "), err, output)
		return
	}
	ids := strings.Fields(output)
	if len(ids) == 0 {
		return
	}
	slices.Sort(ids)
	if output, err := docker(3*time.Minute, append(remove, slices.Compact(ids)...)...); err != nil {
		t.Errorf("docker %s: %v: %s", strings.Join(remove, " "), err, output)
	}
}

func (st *stack) dumpLogs(t *testing.T) {
	services := []string{"events-bridge", "git-http"}
	if st.file == separateFile {
		services = append(services, "function-manager")
	}
	for _, service := range services {
		t.Logf("logs of %s %s:\n%s", st.name, service, tail(st.logs(service)))
	}
	output, _ := docker(time.Minute, "ps", "-a", "--filter", "label="+ownerLabel+"="+st.name, "--format", "{{.Names}} {{.Status}}")
	t.Logf("function containers of %s:\n%s", st.name, output)
	for _, id := range strings.Fields(output) {
		if strings.HasPrefix(id, "eb-fn-") {
			logs, _ := docker(time.Minute, "logs", "--tail", "30", id)
			t.Logf("logs of %s:\n%s", id, st.redact(logs))
		}
	}
}

func (suite *suite) run(t *testing.T, separate bool) {
	file, kind := builtinFile, "b"
	if separate {
		file, kind = separateFile, "s"
	}
	st := suite.newStack(t, kind, file)

	suite.initMu.Lock()
	output, err := st.command(10*time.Minute, "./init.sh")
	suite.initMu.Unlock()
	if err != nil {
		t.Fatalf("init.sh: %v\n%s", err, tail(output))
	}
	repos := st.cloneAll(t)
	if !separate {
		// A second run changes nothing.
		if output, err := st.command(10*time.Minute, "./init.sh"); err != nil {
			t.Fatalf("second init.sh: %v\n%s", err, tail(output))
		}
		for lang, repo := range repos {
			if got, want := repo.remoteHead(t), repo.head(t); got != want {
				t.Fatalf("second init.sh changed the %s repository: %s, was %s", lang, got, want)
			}
		}
	}

	started := time.Now()
	st.compose(t, 5*time.Minute, file, "up", "-d")
	load := newLoad(st)
	load.awaitVersion(t, 1, languages, startLimit)
	t.Logf("first answer of the three functions %s after start", time.Since(started).Round(time.Second))

	st.checkContainers(t, separate)

	load.start(t)
	old := st.functionContainers(t)

	// A second revision under load.
	for lang, repo := range repos {
		repo.setVersion(t, lang, 2)
		repo.push(t)
	}
	pushed := time.Now()
	load.awaitVersion(t, 2, languages, deployLimit)
	t.Logf("version 2 of the three functions answers %s after the push", time.Since(pushed).Round(time.Second))

	if separate {
		// The old versions still wait for the call timeout: the next manager has to retire them.
		restarted := time.Now()
		st.compose(t, 3*time.Minute, file, "restart", "function-manager")
		await(t, "the restarted manager adopts the three functions", deployLimit, func() bool {
			return strings.Count(st.logs("function-manager"), "function version adopted") >= len(languages)
		})
		t.Logf("manager restarted and adopted in %s", time.Since(restarted).Round(time.Second))
	}
	await(t, "the old versions are removed", deployLimit, func() bool {
		now := st.functionContainers(t)
		return len(now) == len(languages) && !slices.ContainsFunc(now, func(id string) bool { return slices.Contains(old, id) })
	})

	// A build that fails, and a function that never listens.
	repos["go"].edit(t, "main.go", "func main() {", "func main() {\n\tthis does not compile")
	repos["go"].push(t)
	repos["node"].edit(t, "Dockerfile", `CMD ["node", "server.mjs"]`, `CMD ["node", "-e", "setInterval(() => {}, 1000)"]`)
	repos["node"].push(t)
	broken := []string{"go", "node"}
	await(t, "both broken revisions are rejected", deployLimit, func() bool {
		logs := st.logs(st.managerService())
		return !slices.ContainsFunc(broken, func(lang string) bool { return !rejected(logs, repos[lang].head(t)) })
	})
	rejectedAt := time.Now()
	await(t, "the previous versions keep answering", time.Minute, func() bool {
		return load.answered(broken, rejectedAt, 2) >= 20
	})

	// The fix is deployed.
	repos["go"].edit(t, "main.go", "func main() {\n\tthis does not compile", "func main() {")
	repos["node"].edit(t, "Dockerfile", `CMD ["node", "-e", "setInterval(() => {}, 1000)"]`, `CMD ["node", "server.mjs"]`)
	for _, lang := range broken {
		repos[lang].setVersion(t, lang, 3)
		repos[lang].push(t)
	}
	load.awaitVersion(t, 3, broken, deployLimit)
	// The load runs until the replaced versions are gone, after the call timeout.
	await(t, "one container for each function", deployLimit, func() bool {
		return len(st.functionContainers(t)) == len(languages)
	})
	load.stop()
	load.check(t)

	// The two forms cannot manage the same functions at the same time.
	other, service := separateFile, "function-manager"
	if separate {
		other, service = builtinFile, "events-bridge"
	}
	output, err = st.command(2*time.Minute, "docker", st.composeArgs(other, "run", "--rm", "--no-deps", "-T", service)...)
	if err == nil || errors.Is(err, context.DeadlineExceeded) || !strings.Contains(output, lockMessage) {
		t.Fatalf("a second manager did not stop with the lock message: %v\n%s", err, tail(output))
	}

	// The built-in form stops its functions. A separate manager leaves them running.
	stopping := time.Now()
	st.compose(t, 3*time.Minute, file, "down")
	want := 0
	if separate {
		want = len(languages)
	}
	if got := st.functionContainers(t); len(got) != want {
		t.Fatalf("%d function containers after down, want %d", len(got), want)
	}
	t.Logf("stopped in %s", time.Since(stopping).Round(time.Second))
}

func rejected(logs, revision string) bool {
	return slices.ContainsFunc(strings.Split(logs, "\n"), func(line string) bool {
		return strings.Contains(line, "function revision rejected") && strings.Contains(line, revision)
	})
}

type containerInfo struct {
	Config struct {
		Env    []string
		Labels map[string]string
	}
	HostConfig struct {
		ReadonlyRootfs bool
		CapDrop        []string
		SecurityOpt    []string
	}
	Mounts []struct {
		Name, Source, Destination string
		RW                        bool
	}
	ImageManifestDescriptor struct {
		Platform struct{ Architecture string }
	}
}

func inspect(t *testing.T, id string) containerInfo {
	t.Helper()
	output, err := docker(time.Minute, "inspect", "--type", "container", id)
	if err != nil {
		t.Fatalf("docker inspect: %v", err)
	}
	var result []containerInfo
	if err := json.Unmarshal([]byte(output), &result); err != nil || len(result) != 1 {
		t.Fatalf("decode docker inspect: %v", err)
	}
	return result[0]
}

func (st *stack) service(t *testing.T, name string) containerInfo {
	t.Helper()
	return inspect(t, strings.TrimSpace(st.compose(t, time.Minute, st.file, "ps", "-q", name)))
}

// checkContainers asserts what each container can reach.
func (st *stack) checkContainers(t *testing.T, separate bool) {
	t.Helper()
	bridge := st.service(t, "events-bridge")
	services := map[string]containerInfo{"events-bridge": bridge}
	if separate {
		services["function-manager"] = st.service(t, "function-manager")
	}
	for name, info := range services {
		if !info.HostConfig.ReadonlyRootfs || !slices.Contains(info.HostConfig.CapDrop, "ALL") ||
			!slices.Contains(info.HostConfig.SecurityOpt, "no-new-privileges:true") {
			t.Errorf("%s is not hardened: %+v", name, info.HostConfig)
		}
		t.Logf("%s runs on %s", name, info.ImageManifestDescriptor.Platform.Architecture)
		st.checkArchitecture(t, name, info)
	}
	functions := st.functionContainers(t)
	if len(functions) != len(languages) {
		t.Fatalf("%d function containers, want %d", len(functions), len(languages))
	}
	for _, id := range functions {
		info := inspect(t, id)
		name := info.Config.Labels[nameLabel]
		t.Logf("function %s runs on %s", name, info.ImageManifestDescriptor.Platform.Architecture)
		st.checkArchitecture(t, name, info)
	}
	if !separate {
		return
	}

	manager := services["function-manager"]
	socket := func(info containerInfo) (found bool) {
		for _, mount := range info.Mounts {
			found = found || mount.Destination == engineSocket || mount.Source == engineSocket
		}
		return found
	}
	if socket(bridge) {
		t.Error("the bridge container has the engine socket")
	}
	if !socket(manager) {
		t.Error("the manager container has no engine socket")
	}
	for _, mount := range bridge.Mounts {
		if mount.Name == st.name && mount.RW {
			t.Error("the bridge can write to the socket volume")
		}
	}
	has := func(info containerInfo, value string) bool {
		return slices.ContainsFunc(info.Config.Env, func(entry string) bool { return strings.Contains(entry, value) })
	}
	if has(bridge, st.secret) || has(bridge, "FUNCTION_SECRET") {
		t.Error("the bridge container has the function secret")
	}
	if has(manager, st.token) || has(manager, "BRIDGE_TOKEN") {
		t.Error("the manager container has the token of the bridge")
	}
	if !has(bridge, st.token) || !has(manager, st.secret) {
		t.Error("a container has not its own secret")
	}
}

func (st *stack) checkArchitecture(t *testing.T, name string, info containerInfo) {
	t.Helper()
	_, want, _ := strings.Cut(st.suite.platform, "/")
	if want != "" && info.ImageManifestDescriptor.Platform.Architecture != want {
		t.Errorf("%s runs on %q, want %q", name, info.ImageManifestDescriptor.Platform.Architecture, want)
	}
}

type repository struct {
	stack *stack
	dir   string
}

func (st *stack) cloneAll(t *testing.T) map[string]*repository {
	t.Helper()
	repos := make(map[string]*repository, len(languages))
	for _, lang := range languages {
		repo := &repository{stack: st, dir: filepath.Join(st.dir, "clone-"+lang)}
		repo.git(t, ".", "clone", "--quiet", st.git+lang+".git", repo.dir)
		repos[lang] = repo
	}
	return repos
}

func (r *repository) git(t *testing.T, dir string, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	all := append([]string{"-C", dir, "-c", "user.name=E2E", "-c", "user.email=e2e@example.invalid", "-c", "commit.gpgsign=false"}, args...)
	cmd := exec.CommandContext(ctx, "git", all...) // #nosec G204 -- fixed program of this test.
	cmd.Dir = r.stack.dir
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1", "GIT_TERMINAL_PROMPT=0")
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v: %s", args[0], err, output)
	}
	return strings.TrimSpace(string(output))
}

func (r *repository) head(t *testing.T) string {
	t.Helper()
	return r.git(t, r.dir, "rev-parse", "HEAD")
}

func (r *repository) remoteHead(t *testing.T) string {
	t.Helper()
	head, _, _ := strings.Cut(r.git(t, r.dir, "ls-remote", "origin", "refs/heads/main"), "\t")
	return head
}

func (r *repository) edit(t *testing.T, file, old, replacement string) {
	t.Helper()
	path := filepath.Join(r.dir, file)
	data, err := os.ReadFile(path) // #nosec G304 -- a file of the cloned example.
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(data, []byte(old)) {
		t.Fatalf("%s has no %q", file, old)
	}
	if err := os.WriteFile(path, bytes.Replace(data, []byte(old), []byte(replacement), 1), 0o600); err != nil { // #nosec G703 -- a file of the cloned example.
		t.Fatal(err)
	}
}

// setVersion changes the version text of the function, as the README describes.
func (r *repository) setVersion(t *testing.T, lang string, version int) {
	t.Helper()
	file, line := map[string]string{"go": "main.go", "node": "server.mjs", "python": "main.py"}[lang],
		map[string]string{"go": `const version = "v%s"`, "node": `const version = 'v%s';`, "python": `VERSION = "v%s"`}[lang]
	data, err := os.ReadFile(filepath.Join(r.dir, file)) // #nosec G304 -- a file of the cloned example.
	if err != nil {
		t.Fatal(err)
	}
	pattern := regexp.MustCompile(strings.Replace(regexp.QuoteMeta(line), "%s", `\d+`, 1))
	r.edit(t, file, pattern.FindString(string(data)), fmt.Sprintf(line, strconv.Itoa(version)))
}

func (r *repository) push(t *testing.T) {
	t.Helper()
	r.git(t, r.dir, "commit", "--quiet", "--all", "-m", "Change the function")
	r.git(t, r.dir, "push", "--quiet", "origin", "main")
}

type call struct {
	lang       string
	start, end time.Time
	version    int
	problem    string
}

// load calls the three functions and records every answer.
type load struct {
	stack   *stack
	client  *http.Client
	limiter *rate.Limiter

	mu    sync.Mutex
	calls []call
	seq   int

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func newLoad(st *stack) *load {
	// The HTTP source admits 100 calls a second with bursts of 10 by default. Nine workers at 50 calls a
	// second without a burst stay below it, also when a slow host delivers their calls together.
	return &load{
		stack: st, client: &http.Client{Timeout: 45 * time.Second}, limiter: rate.NewLimiter(50, 1),
	}
}

// start calls the functions from parallel workers until stop.
func (l *load) start(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	l.cancel = cancel
	t.Cleanup(l.stop)
	for _, lang := range languages {
		for range 3 {
			l.wg.Add(1)
			go func() {
				defer l.wg.Done()
				for ctx.Err() == nil {
					if l.limiter.Wait(ctx) != nil {
						return
					}
					l.record(l.call(lang))
				}
			}()
		}
	}
}

func (l *load) stop() {
	if l.cancel != nil {
		l.cancel()
	}
	l.wg.Wait()
}

func (l *load) record(result call) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, result)
}

var answerVersion = regexp.MustCompile(`^Hello \S+ from \S+ v(\d+) `)

// call sends one event with its own name and data, and checks that the whole answer is for it.
func (l *load) call(lang string) (result call) {
	l.mu.Lock()
	l.seq++
	seq := l.seq
	l.mu.Unlock()
	name, data, method := fmt.Sprintf("n%d", seq), "", http.MethodGet
	if seq%2 == 0 {
		data, method = fmt.Sprintf("data-%d è", seq), http.MethodPost
	}
	result = call{lang: lang, start: time.Now()}
	defer func() { result.end = time.Now() }()

	request, err := http.NewRequest(method, l.stack.url+"/"+lang+"?name="+name, strings.NewReader(data))
	if err != nil {
		result.problem = err.Error()
		return result
	}
	request.Header.Set("Authorization", "Bearer "+l.stack.token)
	response, err := l.client.Do(request)
	if err != nil {
		result.problem = err.Error()
		return result
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != http.StatusOK {
		result.problem = fmt.Sprintf("status %d, %v: %q", response.StatusCode, err, body)
		return result
	}
	match := answerVersion.FindSubmatch(body)
	if match == nil {
		result.problem = fmt.Sprintf("unexpected answer %q", body)
		return result
	}
	result.version, err = strconv.Atoi(string(match[1]))
	title := map[string]string{"go": "Go", "node": "Node", "python": "Python"}[lang]
	want := fmt.Sprintf("Hello %s from %s v%d (%s /%s). Data: %s\n", name, title, result.version, method, lang, data)
	if lang == "python" {
		mac := hmac.New(sha256.New, []byte(l.stack.secret))
		_, _ = mac.Write([]byte(strings.TrimSuffix(want, "\n")))
		want += "Signature: " + hex.EncodeToString(mac.Sum(nil))[:16] + "\n"
	}
	if err != nil || string(body) != want {
		result.problem = fmt.Sprintf("wrong answer %q, want %q", body, want)
	}
	return result
}

// awaitVersion waits until each language answers with the version.
func (l *load) awaitVersion(t *testing.T, version int, langs []string, limit time.Duration) {
	t.Helper()
	probing := l.cancel == nil
	seen := map[string]bool{}
	await(t, fmt.Sprintf("version %d of %v", version, langs), limit, func() bool {
		for _, lang := range langs {
			if probing && !seen[lang] {
				// Without load, the answers before the first deployment are errors and are not recorded.
				_ = l.limiter.Wait(context.Background())
				result := l.call(lang)
				seen[lang] = result.version == version && result.problem == ""
			} else if !probing {
				seen[lang] = l.answered([]string{lang}, time.Time{}, version) > 0
			}
		}
		return !slices.ContainsFunc(langs, func(lang string) bool { return !seen[lang] })
	})
}

// answered returns how many calls of the languages, started after since, got the version.
func (l *load) answered(langs []string, since time.Time, version int) (count int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.calls {
		if c.version == version && c.problem == "" && c.start.After(since) && slices.Contains(langs, c.lang) {
			count++
		}
	}
	return count
}

// check fails on a lost or wrong answer, and on an old version after a newer one was visible.
func (l *load) check(t *testing.T) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	var failed []string
	counts := map[string]map[int]int{}
	for _, c := range l.calls {
		if c.problem != "" {
			failed = append(failed, fmt.Sprintf("%s at %s: %s", c.lang, c.start.Format("15:04:05.000"), l.stack.redact(c.problem)))
			continue
		}
		if counts[c.lang] == nil {
			counts[c.lang] = map[int]int{}
		}
		counts[c.lang][c.version]++
	}
	// The first time that each version of each function had answered.
	visible := map[string]map[int]time.Time{}
	for _, c := range l.calls {
		if c.problem != "" {
			continue
		}
		if visible[c.lang] == nil {
			visible[c.lang] = map[int]time.Time{}
		}
		if first, ok := visible[c.lang][c.version]; !ok || c.end.Before(first) {
			visible[c.lang][c.version] = c.end
		}
	}
	stale := 0
	for _, c := range l.calls {
		for version, first := range visible[c.lang] {
			if c.problem == "" && version > c.version && c.start.After(first) {
				stale++
				break
			}
		}
	}
	t.Logf("load: %d calls, %d failed or wrong, %d old answers after a newer one, per version %v", len(l.calls), len(failed), stale, counts)
	if len(failed) > 0 {
		t.Errorf("%d of %d calls failed or were wrong, the first ones:\n%s", len(failed), len(l.calls), strings.Join(failed[:min(len(failed), 5)], "\n"))
	}
	if stale > 0 {
		t.Errorf("an old version answered after a newer one, %d times", stale)
	}
}

// await polls a condition until it holds or the limit passes.
func await(t *testing.T, what string, limit time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("after %s: not reached: %s", limit, what)
		}
		<-ticker.C
	}
}

func docker(timeout time.Duration, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	output, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput() // #nosec G204 -- fixed program of this test.
	return string(output), err
}

func freePort(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	_, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return port
}

func randomHex(t *testing.T, bytes int) string {
	t.Helper()
	value := make([]byte, bytes)
	if _, err := rand.Read(value); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(value)
}

func tail(text string) string {
	const limit = 8 << 10
	if len(text) > limit {
		return text[len(text)-limit:]
	}
	return text
}
