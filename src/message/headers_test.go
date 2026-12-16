package message

import (
	"reflect"
	"testing"
)

func TestIsTraceHeader(t *testing.T) {
	for _, key := range []string{"traceparent", "Traceparent", "TRACESTATE"} {
		if !IsTraceHeader(key) {
			t.Errorf("IsTraceHeader(%q) = false, want true", key)
		}
	}
	for _, key := range []string{"baggage", "trace", "traceparent-x", ""} {
		if IsTraceHeader(key) {
			t.Errorf("IsTraceHeader(%q) = true, want false", key)
		}
	}
}

func TestTraceContextFromMapKeepsOnlyPresentTraceFields(t *testing.T) {
	got := TraceContextFromMap(map[string]string{"traceparent": "tp", "tracestate": "", "baggage": "b"})
	want := map[string]string{"traceparent": "tp"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("TraceContextFromMap = %#v, want %#v", got, want)
	}
}

func TestJoinHeaderValues(t *testing.T) {
	joined, ok := JoinHeaderValues("Accept", []string{"a", "b"})
	if !ok || joined != "a, b" {
		t.Fatalf("JoinHeaderValues(Accept) = %q, %v; want \"a, b\", true", joined, ok)
	}
	if _, ok := JoinHeaderValues("Set-Cookie", []string{"a=1; Path=/", "b=2"}); ok {
		t.Fatal("Set-Cookie must not be joined")
	}
	if _, ok := JoinHeaderValues("set-cookie", []string{"a=1"}); ok {
		t.Fatal("set-cookie must not be joined in any case")
	}
}
