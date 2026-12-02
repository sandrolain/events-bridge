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
