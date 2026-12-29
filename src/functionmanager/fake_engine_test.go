package functionmanager

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

// The fake engine is the test binary itself, run through a small script. Its containers and images are
// files below a control directory, where marker files change its behaviour:
//
//	off      nothing answers
//	down     version and build fail; the engine answers again after its third failed check
//	release  lets "slow" builds and held starts continue
//	flaky    "flaky" builds fail
//	broken   containers exit at once
//	hold     starts of the image with this content wait for release
const fakeEngineVariable = "EB_FAKE_ENGINE"

func TestMain(m *testing.M) {
	if control := os.Getenv(fakeEngineVariable); control != "" {
		os.Exit(fakeEngine{control}.run(os.Args[1:]))
	}
	os.Exit(m.Run())
}

type fakeContainer struct {
	Name, Image string
	Running     bool
	ExitCode    int
	Labels      map[string]string
}

type fakeImage struct {
	Content string
	Labels  map[string]string
}

type fakeEngine struct{ control string }

func (e fakeEngine) path(parts ...string) string {
	return filepath.Join(append([]string{e.control}, parts...)...)
}

func (e fakeEngine) exists(name string) bool {
	_, err := os.Stat(e.path(name))
	return err == nil
}

func (e fakeEngine) read(name string) string {
	data, _ := os.ReadFile(e.path(name)) //nolint:gosec // test directory
	return strings.TrimSpace(string(data))
}

func (e fakeEngine) write(path string, data []byte) {
	file, err := os.CreateTemp(e.control, "tmp-")
	if err == nil {
		_, err = file.Write(data)
		_ = file.Close()
	}
	if err == nil {
		err = os.Rename(file.Name(), path)
	}
	if err != nil {
		panic(err)
	}
}

func load[T any](path string) (value T, ok bool) {
	data, err := os.ReadFile(path) //nolint:gosec // test directory
	return value, err == nil && json.Unmarshal(data, &value) == nil
}

func (e fakeEngine) save(path string, value any) {
	data, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	e.write(path, data)
}

func (e fakeEngine) containerPath(name string) string { return e.path("containers", name) }
func (e fakeEngine) imagePath(ref string) string {
	return e.path("images", url.QueryEscape(ref))
}

func (e fakeEngine) containers() []fakeContainer {
	entries, _ := os.ReadDir(e.path("containers"))
	var found []fakeContainer
	for _, entry := range entries {
		if container, ok := load[fakeContainer](e.containerPath(entry.Name())); ok {
			found = append(found, container)
		}
	}
	return found
}

func (e fakeEngine) images() []string {
	entries, _ := os.ReadDir(e.path("images"))
	var refs []string
	for _, entry := range entries {
		if ref, err := url.QueryUnescape(entry.Name()); err == nil {
			refs = append(refs, ref)
		}
	}
	sort.Strings(refs)
	return refs
}

func matches(labels map[string]string, args []string) bool {
	for i, arg := range args {
		if arg == "--filter" {
			key, value, _ := strings.Cut(strings.TrimPrefix(args[i+1], "label="), "=")
			if labels[key] != value {
				return false
			}
		}
	}
	return true
}

func fail(format string, args ...any) int {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	return 1
}

func (e fakeEngine) run(args []string) int {
	calls, err := os.OpenFile(e.path("calls"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600) //nolint:gosec // test directory
	if err != nil {
		return fail("%v", err)
	}
	_, _ = calls.WriteString(strings.Join(args, " ") + "\n")
	_ = calls.Close()
	if e.exists("off") {
		return fail("cannot connect")
	}
	last := args[len(args)-1]
	switch args[0] {
	case "version":
		return e.version()
	case "build":
		return e.build(args, last)
	case "run":
		return e.start(args, last)
	case "ps":
		for _, container := range e.containers() {
			if matches(container.Labels, args) {
				fmt.Fprintln(os.Stdout, container.Name)
			}
		}
	case "container":
		for _, name := range args[4:] {
			container, ok := load[fakeContainer](e.containerPath(name))
			if !ok {
				return fail("Error: No such container: %s", name)
			}
			data, _ := json.Marshal(map[string]any{
				"Name":   "/" + container.Name,
				"State":  map[string]any{"Running": container.Running, "ExitCode": container.ExitCode},
				"Config": map[string]any{"Image": container.Image, "Labels": container.Labels},
			})
			fmt.Fprintln(os.Stdout, string(data))
		}
	case "image":
		return e.inspectImages(args[4:], strings.Contains(args[3], ".Id"))
	case "images":
		for _, ref := range e.images() {
			if image, ok := load[fakeImage](e.imagePath(ref)); ok && matches(image.Labels, args) {
				fmt.Fprintln(os.Stdout, ref)
			}
		}
	case "rmi":
		for _, container := range e.containers() {
			if container.Image == last {
				return fail("conflict: unable to remove %s, container %s is using it", last, container.Name)
			}
		}
		if err := os.Remove(e.imagePath(last)); err != nil {
			return fail("Error: No such image: %s", last)
		}
	case "stop":
		return e.stop(last, 0)
	case "rm":
		if _, ok := load[fakeContainer](e.containerPath(last)); !ok {
			return fail("Error: No such container: %s", last)
		}
		e.stop(last, 0)
		_ = os.Remove(e.containerPath(last))
	case "logs":
		fmt.Fprintln(os.Stdout, "container output line secret-value")
	}
	return 0
}

func (e fakeEngine) version() int {
	if e.exists("down") {
		calls := e.read("failed-checks") + "x"
		e.write(e.path("failed-checks"), []byte(calls))
		if len(calls) >= 3 {
			_ = os.Remove(e.path("down"))
		}
		return fail("cannot connect")
	}
	fmt.Fprintln(os.Stdout, "29")
	return 0
}

func (e fakeEngine) build(args []string, directory string) int {
	if e.exists("down") {
		return fail("cannot connect")
	}
	data, err := os.ReadFile(filepath.Join(directory, "Dockerfile")) //nolint:gosec // test directory
	if err != nil {
		return fail("%v", err)
	}
	image := fakeImage{Content: strings.TrimSpace(string(data)), Labels: map[string]string{}}
	switch {
	case strings.HasPrefix(image.Content, "fail"), strings.HasPrefix(image.Content, "flaky") && e.exists("flaky"):
		return fail("build output line")
	case strings.HasPrefix(image.Content, "slow"):
		e.await("release")
	}
	tag := ""
	for i, arg := range args {
		switch arg {
		case "--tag":
			tag = args[i+1]
		case "--label":
			key, value, _ := strings.Cut(args[i+1], "=")
			image.Labels[key] = value
		}
	}
	e.save(e.imagePath(tag), image)
	return 0
}

// await waits for a marker, but not forever: a test that fails must not leave processes behind.
func (e fakeEngine) await(marker string) {
	for deadline := time.Now().Add(30 * time.Second); !e.exists(marker) && time.Now().Before(deadline); {
		time.Sleep(5 * time.Millisecond)
	}
}

func (e fakeEngine) start(args []string, ref string) int {
	image, ok := load[fakeImage](e.imagePath(ref))
	if !ok {
		return fail("Error: No such image: %s", ref)
	}
	container := fakeContainer{Image: ref, Running: true, Labels: map[string]string{}}
	for key, value := range image.Labels {
		container.Labels[key] = value
	}
	subpath := ""
	for i, arg := range args {
		switch arg {
		case "--name":
			container.Name = args[i+1]
		case "--label":
			key, value, _ := strings.Cut(args[i+1], "=")
			container.Labels[key] = value
		case "--mount":
			_, rest, _ := strings.Cut(args[i+1], "volume-subpath=")
			subpath, _, _ = strings.Cut(rest, ",")
		}
	}
	if e.read("hold") == image.Content {
		e.await("release")
	}
	if e.exists("broken") {
		container.Running, container.ExitCode = false, 3
	}
	e.save(e.containerPath(container.Name), container)
	if container.Running && !strings.HasPrefix(image.Content, "never") {
		e.write(e.path("ready", filepath.Base(subpath)), []byte(subpath+"\n"))
	}
	return 0
}

func (e fakeEngine) stop(name string, exitCode int) int {
	container, ok := load[fakeContainer](e.containerPath(name))
	if !ok {
		return fail("Error: No such container: %s", name)
	}
	_ = os.Remove(e.path("ready", container.Labels[versionLabel]))
	container.Running, container.ExitCode = false, exitCode
	e.save(e.containerPath(name), container)
	return 0
}

func (e fakeEngine) inspectImages(refs []string, list bool) int {
	for _, ref := range refs {
		image, ok := load[fakeImage](e.imagePath(ref))
		if !ok {
			return fail("Error: No such image: %s", ref)
		}
		var result any = image.Labels
		if list {
			result = map[string]any{"ID": ref, "Tags": []string{ref}, "Labels": image.Labels}
		}
		data, _ := json.Marshal(result)
		fmt.Fprintln(os.Stdout, string(data))
	}
	return 0
}
