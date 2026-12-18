package message

import (
	"context"
	"errors"
	"os"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/sandrolain/events-bridge/src/workspace"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/trace"
)

func TestW3CTraceHeadersInjectsTraceContextWithoutBaggage(t *testing.T) {
	traceID, err := trace.TraceIDFromHex("01000000000000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	spanID, err := trace.SpanIDFromHex("0100000000000001")
	if err != nil {
		t.Fatal(err)
	}
	spanContext := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), spanContext)
	member, err := baggage.NewMember("tenant", "private")
	if err != nil {
		t.Fatal(err)
	}
	bag, err := baggage.New(member)
	if err != nil {
		t.Fatal(err)
	}
	ctx = baggage.ContextWithBaggage(ctx, bag)
	headers := W3CTraceHeaders(ctx)
	if len(headers) != 1 || headers["traceparent"] == "" {
		t.Fatalf("expected only traceparent, got %#v", headers)
	}
	if _, exists := headers["baggage"]; exists {
		t.Fatalf("baggage was propagated: %#v", headers)
	}
}

func TestRunnerMessageTraceContextIsConcurrentAndFinishesOnce(t *testing.T) {
	msg := NewRunnerMessage(nil)
	var finished atomic.Int64
	msg.SetTraceCompletion(func(string, error) { finished.Add(1) })
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			msg.SetTraceContext(context.Background())
			_ = msg.TraceContext(context.Background())
			msg.FinishTrace("completed", nil)
		}()
	}
	wg.Wait()
	if got := finished.Load(); got != 1 {
		t.Fatalf("pipeline trace completion called %d times, want 1", got)
	}
}

const (
	errMsgExpectedError    = "expected error %v, got %v"
	errMsgUnexpectedError  = "unexpected error: %v"
	errMsgExpectedNilError = "expected error from %s, got nil"
	testValueString        = "value"
)

// stubSourceMessage is a local test stub for SourceMessage.
// Note: this is kept here to avoid import cycles. For tests outside
// the message package, use github.com/sandrolain/events-bridge/src/testutil.StubSourceMessage
type stubSourceMessage struct {
	id          []byte
	metadata    map[string]string
	metadataErr error
	data        []byte
	dataErr     error
	ackErr      error
	ackCalls    int
	nakErr      error
	nakCalls    int
	ackData     *Reply
}

func (s *stubSourceMessage) GetID() []byte {
	return s.id
}

func (s *stubSourceMessage) GetMetadata() (map[string]string, error) {
	if s.metadataErr != nil {
		return nil, s.metadataErr
	}
	return s.metadata, nil
}

func (s *stubSourceMessage) GetData() ([]byte, error) {
	if s.dataErr != nil {
		return nil, s.dataErr
	}
	return s.data, nil
}

func (s *stubSourceMessage) Ack(d *Reply) error {
	s.ackCalls++
	s.ackData = d
	return s.ackErr
}

func (s *stubSourceMessage) Nak() error {
	s.nakCalls++
	return s.nakErr
}

func TestRunnerMessageDataFallback(t *testing.T) {
	t.Parallel()

	original := &stubSourceMessage{data: []byte("origin")}
	msg := NewRunnerMessage(original)

	data, err := msg.GetData()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if string(data) != "origin" {
		t.Fatalf("unexpected data: %q", data)
	}
}

func TestNewDetachedRunnerMessageSnapshotsMutableState(t *testing.T) {
	original := &stubSourceMessage{id: []byte("id"), metadata: map[string]string{"source": "before"}, data: []byte("source")}
	msg := NewRunnerMessage(original)
	msg.SetMetadata(map[string]string{"current": "before"})
	msg.SetData([]byte("current"))
	job, err := NewDetachedRunnerMessage(msg)
	if err != nil {
		t.Fatal(err)
	}
	original.id[0] = 'X'
	original.metadata["source"] = "after"
	original.data[0] = 'X'
	meta, _ := job.GetSourceMetadata()
	data, _ := job.GetSourceData()
	currentMeta, _ := job.GetMetadata()
	currentData, _ := job.GetData()
	if string(job.GetID()) != "id" || meta["source"] != "before" || string(data) != "source" || currentMeta["current"] != "before" || string(currentData) != "current" {
		t.Fatalf("snapshot changed: %q %v %q %v %q", job.GetID(), meta, data, currentMeta, currentData)
	}
	if err := job.Ack(nil); err != nil {
		t.Fatal(err)
	}
	if err := job.Nak(); err != nil {
		t.Fatal(err)
	}
	if original.ackCalls != 0 || original.nakCalls != 0 {
		t.Fatal("detached settlement reached original source")
	}
}

func TestRunnerMessageDataOverride(t *testing.T) {
	t.Parallel()

	original := &stubSourceMessage{data: []byte("origin")}
	msg := NewRunnerMessage(original)
	msg.SetData([]byte("override"))

	data, err := msg.GetData()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if string(data) != "override" {
		t.Fatalf("unexpected data: %q", data)
	}
}

func TestRunnerMessageMetadataPreferredLocal(t *testing.T) {
	t.Parallel()

	original := &stubSourceMessage{metadata: map[string]string{"foo": "bar"}}
	msg := NewRunnerMessage(original)
	msg.AddMetadata("foo", "override")
	msg.AddMetadata("baz", "qux")

	metadata, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if len(metadata) != 2 {
		t.Fatalf("unexpected metadata size: %d", len(metadata))
	}
	if metadata["foo"] != "override" {
		t.Fatalf("expected override for foo, got %q", metadata["foo"])
	}
	if metadata["baz"] != "qux" {
		t.Fatalf("expected qux for baz, got %q", metadata["baz"])
	}
}

func TestRunnerMessageMetadataFallback(t *testing.T) {
	t.Parallel()

	original := &stubSourceMessage{metadata: map[string]string{"foo": "bar"}}
	msg := NewRunnerMessage(original)

	metadata, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if len(metadata) != 1 || metadata["foo"] != "bar" {
		t.Fatalf("unexpected metadata: %#v", metadata)
	}
}

func TestRunnerMessageMergeMetadata(t *testing.T) {
	t.Parallel()

	msg := NewRunnerMessage(&stubSourceMessage{})
	msg.MergeMetadata(map[string]string{"a": "1"})
	msg.MergeMetadata(map[string]string{"b": "2", "a": "3"})

	metadata, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if len(metadata) != 2 {
		t.Fatalf("unexpected metadata size: %d", len(metadata))
	}
	if metadata["a"] != "3" {
		t.Fatalf("expected merged value 3 for key a, got %q", metadata["a"])
	}
	if metadata["b"] != "2" {
		t.Fatalf("expected value 2 for key b, got %q", metadata["b"])
	}
}

func TestRunnerMessageMergeMetadataPreservesLazySourceMetadata(t *testing.T) {
	t.Parallel()

	msg := NewRunnerMessage(&stubSourceMessage{metadata: map[string]string{"source.type": "nats"}})
	msg.MergeMetadata(map[string]string{"function.handled": "true"})
	metadata, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if metadata["source.type"] != "nats" || metadata["function.handled"] != "true" {
		t.Fatalf("metadata after merge = %#v", metadata)
	}
}

// OBSOLETE: Reply/ReplySource removed in Runner architecture - Ack with Reply is used instead
// func TestRunnerMessageReplyDelegates(t *testing.T) {
// 	...
// }

func TestRunnerMessageAckNakDelegate(t *testing.T) {
	t.Parallel()

	ackErr := errors.New("ack")
	nakErr := errors.New("nak")

	original := &stubSourceMessage{ackErr: ackErr, nakErr: nakErr}
	msg := NewRunnerMessage(original)

	if err := msg.Ack(nil); !errors.Is(err, ackErr) {
		t.Fatalf("expected ack error, got %v", err)
	}
	if original.ackCalls != 1 {
		t.Fatalf("unexpected ack call count: %d", original.ackCalls)
	}

	if err := msg.Nak(); !errors.Is(err, nakErr) {
		t.Fatalf("expected nak error, got %v", err)
	}
	if original.nakCalls != 1 {
		t.Fatalf("unexpected nak call count: %d", original.nakCalls)
	}
}

func TestRunnerMessageGetters(t *testing.T) {
	t.Parallel()

	original := &stubSourceMessage{id: []byte("id"), metadata: map[string]string{"foo": "bar"}, data: []byte("src")}
	msg := NewRunnerMessage(original)
	msg.SetData([]byte("dst"))
	msg.AddMetadata("foo", "baz")

	if string(msg.GetID()) != "id" {
		t.Fatalf("unexpected id: %q", msg.GetID())
	}
	data, err := msg.GetData()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	metadata, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if string(data) != "dst" {
		t.Fatalf("unexpected direct data: %q", data)
	}
	if metadata["foo"] != "baz" {
		t.Fatalf("unexpected metadata value: %q", metadata["foo"])
	}
}

func TestRunnerInputForwardsPipelineMutations(t *testing.T) {
	t.Parallel()

	original := &stubSourceMessage{
		id:       []byte("id"),
		metadata: map[string]string{"source": "value"},
		data:     []byte("source-data"),
	}
	msg := NewRunnerMessage(original)
	if err := msg.SetFromSourceMessage(original); err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	input := NewRunnerInput(msg)

	input.SetData([]byte("runner-data"))
	input.AddMetadata("runner", "processed")

	data, err := input.GetData()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	metadata, err := input.GetMetadata()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if string(input.GetID()) != "id" {
		t.Fatalf("unexpected id: %q", input.GetID())
	}
	if string(data) != "runner-data" {
		t.Fatalf("unexpected runner data: %q", data)
	}
	if metadata["runner"] != "processed" || metadata["source"] != "value" {
		t.Fatalf("unexpected runner metadata: %#v", metadata)
	}
}

func TestRunnerInputDoesNotExposeSourceSettlement(t *testing.T) {
	t.Parallel()

	inputType := reflect.TypeOf((*RunnerInput)(nil))
	for _, name := range []string{"Ack", "AckSource", "Nak", "GetOriginal"} {
		if _, ok := inputType.MethodByName(name); ok {
			t.Errorf("RunnerInput unexpectedly exposes %s", name)
		}
	}
}

func TestRunnerMessageAckSourceReplyUsesOriginalValuesWhenUnchanged(t *testing.T) {
	t.Parallel()

	original := &stubSourceMessage{
		metadata: map[string]string{"source": "original"},
		data:     []byte("original payload"),
	}
	msg := NewRunnerMessage(original)

	if err := msg.AckSource(true); err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if original.ackData == nil {
		t.Fatal("AckSource(true) did not pass reply data")
	}
	if string(original.ackData.Data) != "original payload" {
		t.Fatalf("reply data = %q, want original payload", original.ackData.Data)
	}
	if original.ackData.Metadata["source"] != "original" {
		t.Fatalf("reply metadata = %#v, want original source metadata", original.ackData.Metadata)
	}
}

func TestRunnerMessageAckSourceReplyUsesTransformedValues(t *testing.T) {
	t.Parallel()

	original := &stubSourceMessage{
		metadata: map[string]string{"source": "original"},
		data:     []byte("original payload"),
	}
	msg := NewRunnerMessage(original)
	msg.SetData([]byte("transformed payload"))
	msg.AddMetadata("runner", "processed")

	if err := msg.AckSource(true); err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if original.ackData == nil {
		t.Fatal("AckSource(true) did not pass reply data")
	}
	if string(original.ackData.Data) != "transformed payload" {
		t.Fatalf("reply data = %q, want transformed payload", original.ackData.Data)
	}
	if got := original.ackData.Metadata; got["source"] != "original" || got["runner"] != "processed" {
		t.Fatalf("reply metadata = %#v, want merged source and runner metadata", got)
	}
}

// TestRunnerMessageSetMetadata tests the SetMetadata method that replaces all metadata
func TestRunnerMessageSetMetadata(t *testing.T) {
	t.Parallel()

	msg := NewRunnerMessage(&stubSourceMessage{})
	msg.AddMetadata("a", "1")
	msg.AddMetadata("b", "2")

	// Replace with new metadata
	msg.SetMetadata(map[string]string{"c": "3", "d": "4"})

	metadata, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if len(metadata) != 2 {
		t.Fatalf("expected 2 metadata entries after SetMetadata, got %d", len(metadata))
	}
	if metadata["c"] != "3" {
		t.Fatalf("expected value 3 for key c, got %q", metadata["c"])
	}
	if metadata["d"] != "4" {
		t.Fatalf("expected value 4 for key d, got %q", metadata["d"])
	}
	// Verify old metadata was removed
	if _, exists := metadata["a"]; exists {
		t.Fatal("expected old metadata key 'a' to be removed")
	}
}

// TestRunnerMessageGetSourceMetadata tests retrieving the original source metadata
func TestRunnerMessageGetSourceMetadata(t *testing.T) {
	t.Parallel()

	original := &stubSourceMessage{metadata: map[string]string{"source": "original"}}
	msg := NewRunnerMessage(original)
	msg.AddMetadata("local", "added")

	metadata, err := msg.GetSourceMetadata()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if len(metadata) != 1 {
		t.Fatalf("expected 1 source metadata entry, got %d", len(metadata))
	}
	if metadata["source"] != "original" {
		t.Fatalf("expected original source metadata, got %#v", metadata)
	}
}

// TestRunnerMessageGetSourceMetadataError tests error handling when source metadata fails
func TestRunnerMessageGetSourceMetadataError(t *testing.T) {
	t.Parallel()

	expectedErr := errors.New("metadata fetch failed")
	original := &stubSourceMessage{metadataErr: expectedErr}
	msg := NewRunnerMessage(original)

	metadata, err := msg.GetSourceMetadata()
	if err == nil {
		t.Fatalf(errMsgExpectedNilError, "GetSourceMetadata")
	}
	if !errors.Is(err, expectedErr) {
		t.Fatalf(errMsgExpectedError, expectedErr, err)
	}
	if metadata != nil {
		t.Fatalf("expected nil metadata on error, got %#v", metadata)
	}
}

// TestRunnerMessageGetSourceData tests retrieving the original source data
func TestRunnerMessageGetSourceData(t *testing.T) {
	t.Parallel()

	original := &stubSourceMessage{data: []byte("source-data")}
	msg := NewRunnerMessage(original)
	msg.SetData([]byte("local-data"))

	data, err := msg.GetSourceData()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if string(data) != "source-data" {
		t.Fatalf("expected source-data, got %q", string(data))
	}
}

// TestRunnerMessageGetSourceDataError tests error handling when source data fails
func TestRunnerMessageGetSourceDataError(t *testing.T) {
	t.Parallel()

	expectedErr := errors.New("data fetch failed")
	original := &stubSourceMessage{dataErr: expectedErr}
	msg := NewRunnerMessage(original)

	data, err := msg.GetSourceData()
	if err == nil {
		t.Fatalf(errMsgExpectedNilError, "GetSourceData")
	}
	if !errors.Is(err, expectedErr) {
		t.Fatalf(errMsgExpectedError, expectedErr, err)
	}
	if data != nil {
		t.Fatalf("expected nil data on error, got %#v", data)
	}
}

// TestRunnerMessageMetadataError tests error handling when metadata fetch fails
func TestRunnerMessageMetadataError(t *testing.T) {
	t.Parallel()

	expectedErr := errors.New("metadata error")
	original := &stubSourceMessage{metadataErr: expectedErr}
	msg := NewRunnerMessage(original)
	// No local metadata, should fall back to original

	metadata, err := msg.GetMetadata()
	if err == nil {
		t.Fatalf(errMsgExpectedNilError, "GetMetadata")
	}
	if !errors.Is(err, expectedErr) {
		t.Fatalf(errMsgExpectedError, expectedErr, err)
	}
	if metadata != nil {
		t.Fatalf("expected nil metadata on error, got %#v", metadata)
	}
}

// TestRunnerMessageDataError tests error handling when data fetch fails
func TestRunnerMessageDataError(t *testing.T) {
	t.Parallel()

	expectedErr := errors.New("data error")
	original := &stubSourceMessage{dataErr: expectedErr}
	msg := NewRunnerMessage(original)
	// No local data, should fall back to original

	data, err := msg.GetData()
	if err == nil {
		t.Fatalf(errMsgExpectedNilError, "GetData")
	}
	if !errors.Is(err, expectedErr) {
		t.Fatalf(errMsgExpectedError, expectedErr, err)
	}
	if data != nil {
		t.Fatalf("expected nil data on error, got %#v", data)
	}
}

// OBSOLETE: ReplySource and reply-related fields removed in Runner architecture
// func TestRunnerMessageReplyError(t *testing.T) {
// 	...
// }

// TestRunnerMessageConcurrentMetadataAccess tests thread-safe metadata operations
func TestRunnerMessageConcurrentMetadataAccess(t *testing.T) {
	t.Parallel()

	msg := NewRunnerMessage(&stubSourceMessage{})
	var wg sync.WaitGroup
	iterations := 100

	// Concurrent AddMetadata
	wg.Add(iterations)
	for i := 0; i < iterations; i++ {
		go func(idx int) {
			defer wg.Done()
			msg.AddMetadata("concurrent", testValueString)
		}(i)
	}
	wg.Wait()

	// Verify metadata was set (at least once)
	metadata, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if metadata["concurrent"] != testValueString {
		t.Fatalf("expected concurrent metadata to be set")
	}
}

// TestRunnerMessageConcurrentMergeMetadata tests thread-safe MergeMetadata operations
func TestRunnerMessageConcurrentMergeMetadata(t *testing.T) {
	t.Parallel()

	msg := NewRunnerMessage(&stubSourceMessage{})
	var wg sync.WaitGroup
	iterations := 50

	// Concurrent MergeMetadata with different keys
	wg.Add(iterations * 2)
	for i := 0; i < iterations; i++ {
		go func(idx int) {
			defer wg.Done()
			msg.MergeMetadata(map[string]string{"key1": "value1"})
		}(i)
		go func(idx int) {
			defer wg.Done()
			msg.MergeMetadata(map[string]string{"key2": "value2"})
		}(i)
	}
	wg.Wait()

	// Verify both keys exist
	metadata, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if metadata["key1"] != "value1" {
		t.Fatalf("expected key1 to be set, got %#v", metadata)
	}
	if metadata["key2"] != "value2" {
		t.Fatalf("expected key2 to be set, got %#v", metadata)
	}
}

// TestRunnerMessageConcurrentSetMetadata tests thread-safe SetMetadata operations
func TestRunnerMessageConcurrentSetMetadata(t *testing.T) {
	t.Parallel()

	msg := NewRunnerMessage(&stubSourceMessage{})
	var wg sync.WaitGroup
	iterations := 50

	// Concurrent SetMetadata
	wg.Add(iterations)
	for i := 0; i < iterations; i++ {
		go func(idx int) {
			defer wg.Done()
			msg.SetMetadata(map[string]string{"concurrent": "set"})
		}(i)
	}
	wg.Wait()

	// Verify final state is consistent
	metadata, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if len(metadata) != 1 {
		t.Fatalf("expected exactly 1 metadata entry, got %d: %#v", len(metadata), metadata)
	}
	if metadata["concurrent"] != "set" {
		t.Fatalf("expected concurrent=set, got %#v", metadata)
	}
}

// TestRunnerMessageConcurrentReadWrite tests concurrent reads and writes
func TestRunnerMessageConcurrentReadWrite(t *testing.T) {
	t.Parallel()

	msg := NewRunnerMessage(&stubSourceMessage{metadata: map[string]string{"initial": "value"}})
	var wg sync.WaitGroup
	iterations := 100

	// Concurrent reads and writes
	wg.Add(iterations * 2)
	for i := 0; i < iterations; i++ {
		go func() {
			defer wg.Done()
			msg.AddMetadata("writer", "test")
		}()
		go func() {
			defer wg.Done()
			if _, err := msg.GetMetadata(); err != nil {
				t.Logf("failed to get metadata: %v", err)
			}
		}()
	}
	wg.Wait()

	// Should not panic and should have valid state
	metadata, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if metadata == nil {
		t.Fatal("expected metadata to not be nil after concurrent operations")
	}
}

// TestRunnerMessageNilMetadataInitialization tests that metadata is properly initialized
func TestRunnerMessageNilMetadataInitialization(t *testing.T) {
	t.Parallel()

	msg := NewRunnerMessage(&stubSourceMessage{})

	// Metadata should be nil initially
	metadata, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if metadata != nil {
		t.Fatal("expected initial metadata to be nil")
	}

	// AddMetadata should initialize it
	msg.AddMetadata("key", "value")
	if metadata, err = msg.GetMetadata(); err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if metadata == nil {
		t.Fatal("expected metadata to be initialized after AddMetadata")
	}
}

// TestRunnerMessageEmptyData tests handling of empty/nil data
func TestRunnerMessageEmptyData(t *testing.T) {
	t.Parallel()

	original := &stubSourceMessage{data: []byte{}}
	msg := NewRunnerMessage(original)

	data, err := msg.GetData()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if data == nil {
		t.Fatal("expected empty slice, got nil")
	}
	if len(data) != 0 {
		t.Fatalf("expected empty data, got %d bytes", len(data))
	}
}

// TestRunnerMessageNilID tests handling of nil ID
func TestRunnerMessageNilID(t *testing.T) {
	t.Parallel()

	original := &stubSourceMessage{id: nil}
	msg := NewRunnerMessage(original)

	id := msg.GetID()
	if id != nil {
		t.Fatalf("expected nil ID, got %v", id)
	}
}

// OBSOLETE: ReplySource and reply-related fields removed in Runner architecture
// func TestRunnerMessageReplyWithNilData(t *testing.T) {
// 	...
// }

// TestRunnerMessageMultipleAckNakCalls tests that Ack/Nak can be called multiple times
func TestRunnerMessageMultipleAckNakCalls(t *testing.T) {
	t.Parallel()

	original := &stubSourceMessage{}
	msg := NewRunnerMessage(original)

	// Call Ack multiple times
	if err := msg.Ack(nil); err != nil {
		t.Logf("ack error (acceptable): %v", err)
	}
	if err := msg.Ack(nil); err != nil {
		t.Logf("ack error (acceptable): %v", err)
	}
	if original.ackCalls != 2 {
		t.Fatalf("expected 2 Ack calls, got %d", original.ackCalls)
	}

	// Call Nak multiple times
	if err := msg.Nak(); err != nil {
		t.Logf("nak error (acceptable): %v", err)
	}
	if err := msg.Nak(); err != nil {
		t.Logf("nak error (acceptable): %v", err)
	}
	if err := msg.Nak(); err != nil {
		t.Logf("nak error (acceptable): %v", err)
	}
	if original.nakCalls != 3 {
		t.Fatalf("expected 3 Nak calls, got %d", original.nakCalls)
	}
}

func TestRunnerMessageSettlementClosesWorkspace(t *testing.T) {
	for _, settlement := range []string{"ack", "nak"} {
		t.Run(settlement, func(t *testing.T) {
			msg := NewRunnerMessage(&stubSourceMessage{})
			w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{}, nil)
			if err != nil {
				t.Fatal(err)
			}
			dir := w.Dir()
			msg.SetWorkspace(w)
			if settlement == "ack" {
				err = msg.Ack(nil)
			} else {
				err = msg.Nak()
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("workspace directory remains after %s: %v", settlement, err)
			}
		})
	}
}

// TestRunnerMessageMetadataIsolation tests that local metadata doesn't affect source
func TestRunnerMessageMetadataIsolation(t *testing.T) {
	t.Parallel()

	sourceMetadata := map[string]string{"source": "value"}
	original := &stubSourceMessage{metadata: sourceMetadata}
	msg := NewRunnerMessage(original)

	// Modify local metadata
	msg.AddMetadata("local", "value")
	msg.AddMetadata("source", "modified")

	// Source metadata should be unchanged
	srcMeta, err := msg.GetSourceMetadata()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if srcMeta["source"] != "value" {
		t.Fatalf("source metadata was modified: %#v", srcMeta)
	}
	if _, exists := srcMeta["local"]; exists {
		t.Fatal("local metadata leaked into source metadata")
	}

	// Runner metadata should have local changes
	runnerMeta, err := msg.GetMetadata()
	if err != nil {
		t.Fatalf(errMsgUnexpectedError, err)
	}
	if runnerMeta["source"] != "modified" {
		t.Fatalf("expected modified source in runner metadata, got %#v", runnerMeta)
	}
	if runnerMeta["local"] != "value" {
		t.Fatalf("expected local metadata in runner, got %#v", runnerMeta)
	}
}

type httpRequestTestMessage struct {
	*stubSourceMessage
	request *HTTPRequest
}

func (m *httpRequestTestMessage) GetHTTPRequest() *HTTPRequest { return m.request }

func TestRunnerInputOwnsHTTPDataAndExplicitResponse(t *testing.T) {
	request := &HTTPRequest{
		Method:  "POST",
		Path:    "/hook",
		Query:   map[string][]string{"tag": {"one", "two"}},
		Headers: map[string][]string{"content-type": {"application/json"}},
		Body:    []byte{0, 1, 2},
		ID:      []byte("request-1"),
	}
	original := &httpRequestTestMessage{stubSourceMessage: &stubSourceMessage{}, request: request}
	input := NewRunnerInput(NewRunnerMessage(original))
	request.Query["tag"][0] = "mutated"
	request.Body[0] = 9
	gotRequest := input.GetHTTPRequest()
	if gotRequest.Query["tag"][0] != "one" || gotRequest.Body[0] != 0 {
		t.Fatalf("request snapshot shares source memory: %#v", gotRequest)
	}
	gotRequest.Headers["content-type"][0] = "mutated"
	if input.GetHTTPRequest().Headers["content-type"][0] != "application/json" {
		t.Fatal("request accessor did not return a defensive copy")
	}

	input.SetResponse(&Response{StatusCode: 201, Headers: map[string][]string{"set-cookie": {"a=1", "b=2"}}, Body: []byte("created")})
	response := input.GetResponse()
	if response.StatusCode != 201 || len(response.Headers["set-cookie"]) != 2 || string(response.Body) != "created" {
		t.Fatalf("unexpected explicit response: %#v", response)
	}
	response.Body[0] = 'X'
	if string(input.GetResponse().Body) != "created" {
		t.Fatal("response accessor did not return a defensive copy")
	}
}

func TestNewDetachedRunnerMessageKeepsEmptyPayloadAndMetadata(t *testing.T) {
	msg := NewRunnerMessage(&stubSourceMessage{data: []byte("source"), metadata: map[string]string{"k": "v"}})
	msg.SetData([]byte{})
	msg.SetMetadata(map[string]string{})

	job, err := NewDetachedRunnerMessage(msg)
	if err != nil {
		t.Fatal(err)
	}
	data, err := job.GetData()
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := job.GetMetadata()
	if err != nil {
		t.Fatal(err)
	}
	if len(data) != 0 || len(metadata) != 0 {
		t.Fatalf("job saw source values: data=%q metadata=%v", data, metadata)
	}
}

func TestDetachedNilPayloadRemainsNil(t *testing.T) {
	msg := NewRunnerMessage(&stubSourceMessage{})
	job, err := NewDetachedRunnerMessage(msg)
	if err != nil {
		t.Fatal(err)
	}
	data, err := job.GetData()
	if err != nil || data != nil {
		t.Fatalf("data = %v, error = %v; want nil", data, err)
	}
}
