package workspace

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWorkspacePolicyBoundsAccessAndClosesAttemptDirectory(t *testing.T) {
	var events []AuditEvent
	w, err := NewTemp(t.TempDir(), Policy{
		ReadPaths:  []string{"input"},
		WritePaths: []string{"output"},
		MaxRead:    4,
		MaxWrite:   8,
	}, func(event AuditEvent) { events = append(events, event) })
	if err != nil {
		t.Fatal(err)
	}
	dir := w.Dir()
	if err := w.WriteFile("output/nested/result.txt", []byte("done")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.ReadFile("output/nested/result.txt"); !errors.Is(err, ErrDenied) {
		t.Fatalf("read outside allowlist = %v, want ErrDenied", err)
	}
	if err := w.WriteFile("../escape", []byte("x")); !errors.Is(err, ErrDenied) {
		t.Fatalf("traversal write = %v, want ErrDenied", err)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(dir), "escape")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("outside file stat = %v, want not-exist", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("workspace directory stat = %v, want not-exist", err)
	}
	if len(events) != 3 || events[1].Err == nil || events[2].Err == nil {
		t.Fatalf("audit events = %#v", events)
	}
}

func TestWorkspaceVirtualPathsRejectInvalidRelativeNames(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{ReadPaths: []string{"."}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for _, name := range []string{".", "../outside", "/absolute"} {
		if uri, err := w.VirtualPath(name); !errors.Is(err, ErrDenied) || uri != "" {
			t.Errorf("VirtualPath(%q) = %q, %v; want ErrDenied", name, uri, err)
		}
	}
	if _, err := w.ResolveVirtualPath(w.VirtualRoot() + "/../outside"); !errors.Is(err, ErrDenied) {
		t.Fatalf("ResolveVirtualPath traversal = %v; want ErrDenied", err)
	}
}

func TestWorkspaceIgnoresInvalidPolicyPaths(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{ReadPaths: []string{"../outside"}, WritePaths: []string{"/absolute"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := w.ReadFile("file.txt"); !errors.Is(err, ErrDenied) {
		t.Fatalf("read under invalid allowlist = %v; want ErrDenied", err)
	}
	if _, err := w.ListFiles(w.VirtualRoot()); !errors.Is(err, ErrDenied) {
		t.Fatalf("list under invalid allowlist = %v; want ErrDenied", err)
	}
}

func TestNewTempRejectsNonDirectoryParent(t *testing.T) {
	parent := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(parent, []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	if workspace, err := NewTemp(parent, Policy{}, nil); err == nil {
		if workspace != nil {
			_ = workspace.Close()
		}
		t.Fatal("NewTemp accepted a regular file as its parent directory")
	}
}

func TestWorkspaceReadAndWriteLimits(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{
		ReadPaths:  []string{"input.txt"},
		WritePaths: []string{"output.txt"},
		MaxRead:    3,
		MaxWrite:   3,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := os.WriteFile(filepath.Join(w.Dir(), "input.txt"), []byte("four"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := w.ReadFile("input.txt"); err == nil {
		t.Fatal("oversized read succeeded")
	}
	if err := w.WriteFile("output.txt", []byte("four")); err == nil {
		t.Fatal("oversized write succeeded")
	}
}

func TestWorkspaceUnavailableAndClosedOperationsReturnErrors(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{ReadPaths: []string{"missing.txt"}, WritePaths: []string{"output.txt"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.ReadFile("missing.txt"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("read allowed missing file = %v; want os.ErrNotExist", err)
	}
	if _, err := w.ReadEventData(w.EventDataURI()); !errors.Is(err, ErrEventDataUnavailable) {
		t.Fatalf("read unavailable event data = %v; want ErrEventDataUnavailable", err)
	}
	if _, err := w.ReadPayload(w.EventPayloadURI()); !errors.Is(err, ErrEventDataUnavailable) {
		t.Fatalf("read unavailable pipeline payload = %v; want ErrEventDataUnavailable", err)
	}
	if data, modified, err := w.ReadWrittenPayload(); err != nil || data != nil || modified {
		t.Fatalf("read unwritten payload = %#v, %t, %v; want absent", data, modified, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.SetEventData([]byte("x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("set event data after close = %v; want ErrClosed", err)
	}
	if err := w.SetPayload([]byte("x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("set payload after close = %v; want ErrClosed", err)
	}
	if err := w.RefreshPayload([]byte("x"), true); !errors.Is(err, ErrClosed) {
		t.Fatalf("refresh payload after close = %v; want ErrClosed", err)
	}
	if _, err := w.ReadFile("missing.txt"); !errors.Is(err, ErrClosed) {
		t.Fatalf("read file after close = %v; want ErrClosed", err)
	}
	if err := w.WriteFile("output.txt", []byte("x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("write file after close = %v; want ErrClosed", err)
	}
	if err := w.ImportFile("output.txt", []byte("x"), 0o600, false); !errors.Is(err, ErrClosed) {
		t.Fatalf("import file after close = %v; want ErrClosed", err)
	}
}

func TestWorkspaceImportFileValidatesPathPolicyAndSize(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{WritePaths: []string{"allowed"}, MaxWrite: 3}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for _, test := range []struct {
		name string
		data []byte
	}{
		{"outside allowlist", []byte("x")},
		{"oversized", []byte("four")},
		{"invalid path", []byte("x")},
	} {
		path := "outside/file"
		if test.name == "oversized" {
			path = "allowed/file"
		}
		if test.name == "invalid path" {
			path = "allowed/../escape"
		}
		if err := w.ImportFile(path, test.data, 0o600, false); err == nil {
			t.Errorf("ImportFile(%q) accepted %s", path, test.name)
		}
	}
	if _, err := os.Stat(filepath.Join(w.Dir(), "escape")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid import created outside file: %v", err)
	}
}

func TestEventDataReadUsesWorkspaceLimitAndCloseState(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{MaxRead: 2}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.SetEventData([]byte("three")); err != nil {
		t.Fatal(err)
	}
	uri := w.EventDataURI()
	if _, err := w.ReadEventData(uri); err == nil {
		t.Fatal("ReadEventData() ignored MaxRead")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := w.ReadEventData(uri); !errors.Is(err, ErrClosed) {
		t.Fatalf("ReadEventData() after Close() = %v; want ErrClosed", err)
	}
}

func TestPipelinePayloadIsBinaryWritableBoundedAndEventScoped(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{MaxRead: 8, MaxWrite: 8}, nil)
	if err != nil {
		t.Fatal(err)
	}
	initial := []byte{0x00, 0xff, 0x80}
	if err := w.SetPayload(initial); err != nil {
		t.Fatal(err)
	}
	initial[0] = 0x01
	got, err := w.ReadPayload(w.EventPayloadURI())
	if err != nil || !bytes.Equal(got, []byte{0x00, 0xff, 0x80}) {
		t.Fatalf("ReadPayload() = %v, %v; want a defensive binary copy", got, err)
	}
	if err := w.WritePayload("event-payload://another/data", []byte("x")); !errors.Is(err, ErrDenied) {
		t.Fatalf("WritePayload() with another event URI = %v; want ErrDenied", err)
	}
	if err := w.WritePayload(w.EventPayloadURI(), []byte("too large!")); err == nil {
		t.Fatal("WritePayload() ignored MaxWrite")
	}
	replacement := []byte{0xfe, 0x00, 0x81, 'x'}
	if err := w.WritePayload(w.EventPayloadURI(), replacement); err != nil {
		t.Fatal(err)
	}
	if !w.PayloadModified() {
		t.Fatal("PayloadModified() = false after successful write")
	}
	got, err = w.ReadPayload(w.EventPayloadURI())
	if err != nil || !bytes.Equal(got, replacement) {
		t.Fatalf("updated payload = %v, %v; want %v", got, err, replacement)
	}
	if _, err := w.ReadPayload(w.EventDataURI()); !errors.Is(err, ErrDenied) {
		t.Fatalf("ReadPayload() with source URI = %v; want ErrDenied", err)
	}
	if err := w.WritePayload(w.EventPayloadURI(), []byte{}); err != nil {
		t.Fatalf("WritePayload() of empty output: %v", err)
	}
	got, err = w.ReadPayload(w.EventPayloadURI())
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("empty updated payload = %#v, %v; want non-nil empty bytes", got, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := w.ReadPayload(w.EventPayloadURI()); !errors.Is(err, ErrClosed) {
		t.Fatalf("ReadPayload() after Close() = %v; want ErrClosed", err)
	}
}

func TestWorkspacePayloadWriteErrorsPreserveCurrentValue(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{MaxWrite: 4}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.SetPayload([]byte("base")); err != nil {
		t.Fatal(err)
	}
	if err := w.SetPayload([]byte("again")); err == nil {
		t.Fatal("second initial payload assignment succeeded")
	}
	if err := w.WritePayload(w.EventPayloadURI(), []byte("large")); err == nil {
		t.Fatal("oversized payload write succeeded")
	}
	if err := w.WritePayload("event-payload://different/data", []byte("x")); !errors.Is(err, ErrDenied) {
		t.Fatalf("foreign event payload write = %v; want ErrDenied", err)
	}
	got, err := w.ReadPayload(w.EventPayloadURI())
	if err != nil || string(got) != "base" {
		t.Fatalf("payload after rejected writes = %q, err=%v; want original bytes", got, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.WritePayload(w.EventPayloadURI(), []byte("x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("payload write after close = %v; want ErrClosed", err)
	}
}

func TestEmptyEventDataRemainsAvailable(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.SetEventData(nil); err != nil {
		t.Fatal(err)
	}
	data, err := w.ReadEventData(w.EventDataURI())
	if err != nil || data == nil || len(data) != 0 {
		t.Fatalf("ReadEventData() = %#v, %v; want an available empty byte sequence", data, err)
	}
}

func TestReadWrittenPayloadBypassesToolReadLimitAndPreservesPresence(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{MaxRead: 2, MaxWrite: 8}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.SetPayload([]byte("old")); err != nil {
		t.Fatal(err)
	}
	written := []byte{0x00, 0xff, 0x80, 'x'}
	if err := w.WritePayload(w.EventPayloadURI(), written); err != nil {
		t.Fatal(err)
	}
	if _, err := w.ReadPayload(w.EventPayloadURI()); err == nil {
		t.Fatal("ReadPayload() ignored the tool MaxRead limit")
	}
	got, changed, err := w.ReadWrittenPayload()
	if err != nil || !changed || !bytes.Equal(got, written) {
		t.Fatalf("ReadWrittenPayload() = %v, %v, %v; want a defensive copy of the write", got, changed, err)
	}
	got[0] = 0x7f
	got, changed, err = w.ReadWrittenPayload()
	if err != nil || !changed || !bytes.Equal(got, written) {
		t.Fatalf("second ReadWrittenPayload() = %v, %v, %v; want unchanged workspace bytes", got, changed, err)
	}
	if err := w.WritePayload(w.EventPayloadURI(), []byte{}); err != nil {
		t.Fatal(err)
	}
	got, changed, err = w.ReadWrittenPayload()
	if err != nil || !changed || len(got) != 0 {
		t.Fatalf("empty ReadWrittenPayload() = %v, %v, %v; want present empty write", got, changed, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.ReadWrittenPayload(); !errors.Is(err, ErrClosed) {
		t.Fatalf("ReadWrittenPayload() after Close() = %v; want ErrClosed", err)
	}
}

func TestRefreshPayloadStartsANewRunnerPass(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{MaxRead: 32, MaxWrite: 32}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.SetPayload([]byte("first")); err != nil {
		t.Fatal(err)
	}
	if err := w.WritePayload(w.EventPayloadURI(), []byte("agent write")); err != nil {
		t.Fatal(err)
	}
	if err := w.RefreshPayload([]byte("transformed"), true); err != nil {
		t.Fatal(err)
	}
	if w.PayloadModified() {
		t.Fatal("RefreshPayload retained previous pass write state")
	}
	got, err := w.ReadPayload(w.EventPayloadURI())
	if err != nil || string(got) != "transformed" {
		t.Fatalf("payload = %q, err=%v", got, err)
	}
	if err := w.RefreshPayload([]byte{}, true); err != nil {
		t.Fatal(err)
	}
	got, err = w.ReadPayload(w.EventPayloadURI())
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("empty payload = %#v, err=%v", got, err)
	}
	if err := w.RefreshPayload(nil, false); err != nil {
		t.Fatal(err)
	}
	if w.HasPayload() {
		t.Fatal("RefreshPayload marked absent payload present")
	}
}

func TestImportFileConflictAndOverwriteRules(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}, MaxWrite: 64}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.WriteFile("existing.txt", []byte("old")); err != nil {
		t.Fatal(err)
	}
	if err := w.ImportFile("existing.txt", []byte("new"), 0o600, false); err == nil {
		t.Fatal("ImportFile overwrote a file when overwrite was false")
	}
	if err := w.ImportFile("existing.txt", []byte("new"), 0o600, true); err != nil {
		t.Fatal(err)
	}
	got, err := w.ReadFile("existing.txt")
	if err != nil || string(got) != "new" {
		t.Fatalf("overwritten content = %q, err=%v", got, err)
	}
	if err := os.Mkdir(filepath.Join(w.Dir(), "directory"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := w.ImportFile("directory", []byte("file"), 0o600, true); err == nil {
		t.Fatal("ImportFile replaced a directory with a file")
	}
}

func TestImportFileOverwriteAppliesNormalizedMode(t *testing.T) {
	for _, test := range []struct {
		name     string
		existing os.FileMode
		imported os.FileMode
		want     os.FileMode
	}{
		{name: "make executable", existing: 0o600, imported: 0o755, want: 0o700},
		{name: "remove executable", existing: 0o700, imported: 0o600, want: 0o600},
	} {
		t.Run(test.name, func(t *testing.T) {
			w, err := NewTemp(t.TempDir(), Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}, MaxWrite: 64}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if err := w.WriteFile("run.sh", []byte("old")); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(filepath.Join(w.Dir(), "run.sh"), test.existing); err != nil {
				t.Fatal(err)
			}
			if err := w.ImportFile("run.sh", []byte("new"), test.imported, true); err != nil {
				t.Fatal(err)
			}
			info, err := os.Stat(filepath.Join(w.Dir(), "run.sh"))
			if err != nil {
				t.Fatal(err)
			}
			if got := info.Mode().Perm(); got != test.want {
				t.Fatalf("imported mode = %#o; want %#o", got, test.want)
			}
			got, err := w.ReadFile("run.sh")
			if err != nil || string(got) != "new" {
				t.Fatalf("imported bytes = %q, err=%v", got, err)
			}
		})
	}
}

func TestWorkspaceListFilesAppliesPolicyAndScopesURIs(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{ReadPaths: []string{"inputs"}, WritePaths: []string{"outputs"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(w.Dir(), "inputs/nested"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(w.Dir(), "inputs/nested/read.txt"), []byte("read"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(w.Dir(), "hidden.txt"), []byte("hidden"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(w.Dir(), "outputs.txt"), []byte("written"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := w.SetEventData([]byte("source")); err != nil {
		t.Fatal(err)
	}
	if err := w.SetPayload([]byte("payload")); err != nil {
		t.Fatal(err)
	}
	paths, err := w.ListFiles(w.VirtualRoot())
	if err != nil {
		t.Fatal(err)
	}
	readURI, err := w.VirtualPath("inputs/nested/read.txt")
	if err != nil {
		t.Fatal(err)
	}
	if !slicesContain(paths, readURI) || !slicesContain(paths, w.EventDataURI()) || !slicesContain(paths, w.EventPayloadURI()) {
		t.Fatalf("policy-visible paths = %#v; want readable file and event payload URIs", paths)
	}
	for _, hidden := range []string{"hidden.txt", "outputs.txt"} {
		uri, err := w.VirtualPath(hidden)
		if err != nil {
			t.Fatal(err)
		}
		if slicesContain(paths, uri) {
			t.Errorf("listing exposed unauthorized path %q: %#v", uri, paths)
		}
	}
	inputsURI, _ := w.VirtualPath("inputs")
	inputs, err := w.ListFiles(inputsURI)
	if err != nil || len(inputs) != 1 || inputs[0] != readURI {
		t.Fatalf("input directory listing = %#v, %v; want nested readable file", inputs, err)
	}
	if _, err := w.ListFiles("event://another-workspace/inputs"); !errors.Is(err, ErrDenied) {
		t.Fatalf("foreign URI listing = %v; want ErrDenied", err)
	}
	if _, err := w.ListFiles(w.VirtualRoot() + "/missing"); err == nil {
		t.Fatal("listing a missing allowed directory succeeded")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := w.ListFiles(w.VirtualRoot()); !errors.Is(err, ErrClosed) {
		t.Fatalf("listing after close = %v; want ErrClosed", err)
	}
}

func TestWorkspaceListFilesRejectsMoreThanOneThousandArtifacts(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{ReadPaths: []string{"."}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for i := 0; i <= 1000; i++ {
		name := filepath.Join(w.Dir(), fmt.Sprintf("artifact-%04d", i))
		if err := os.WriteFile(name, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.ListFiles(w.VirtualRoot()); err == nil || !strings.Contains(err.Error(), "exceeds 1000 artifacts") {
		t.Fatalf("large workspace listing = %v; want bounded listing error", err)
	}
}

func TestWorkspaceListFilesIncludesOnlyPresentEventArtifacts(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{ReadPaths: []string{"."}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.SetEventData([]byte("source")); err != nil {
		t.Fatal(err)
	}
	paths, err := w.ListFiles(w.VirtualRoot())
	if err != nil || len(paths) != 1 || paths[0] != w.EventDataURI() {
		t.Fatalf("event data only listing = %#v, err=%v", paths, err)
	}
}

func TestWritePayloadBase64ValidatesAndReplacesPayload(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{MaxWrite: 5}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.WritePayloadBase64(w.EventPayloadURI(), "AP+Aeg=="); err != nil {
		t.Fatal(err)
	}
	got, err := w.ReadPayload(w.EventPayloadURI())
	if err != nil || !bytes.Equal(got, []byte{0x00, 0xff, 0x80, 0x7a}) {
		t.Fatalf("decoded payload = %v, %v", got, err)
	}
	if !w.PayloadModified() {
		t.Fatal("valid base64 write did not mark payload modified")
	}
	if err := w.WritePayloadBase64(w.EventPayloadURI(), "%%%bad"); err == nil {
		t.Fatal("invalid base64 payload was accepted")
	}
	if err := w.WritePayloadBase64(w.EventPayloadURI(), "MTIzNDU2Nzg="); err == nil {
		t.Fatal("base64 payload larger than MaxWrite was accepted")
	}
	if err := w.WritePayloadBase64("event-payload://another/data", "eA=="); !errors.Is(err, ErrDenied) {
		t.Fatalf("foreign payload URI write = %v; want ErrDenied", err)
	}
}

func TestWritePayloadBase64UsesDefaultBoundWhenPolicyIsUnset(t *testing.T) {
	w, err := NewTemp(t.TempDir(), Policy{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.WritePayloadBase64(w.EventPayloadURI(), "aGk="); err != nil {
		t.Fatal(err)
	}
	got, err := w.ReadPayload(w.EventPayloadURI())
	if err != nil || string(got) != "hi" {
		t.Fatalf("default-bound base64 payload = %q, err=%v", got, err)
	}
}

func slicesContain(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
