package workspace

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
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
