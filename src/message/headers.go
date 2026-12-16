package message

import "strings"

// traceHeaderNames are the W3C trace context headers that sources carry and runners propagate.
var traceHeaderNames = [...]string{"traceparent", "tracestate"}

// IsTraceHeader reports whether key is a W3C trace context header. The match is case-insensitive.
func IsTraceHeader(key string) bool {
	return strings.EqualFold(key, "traceparent") || strings.EqualFold(key, "tracestate")
}

// TraceContextFrom returns the W3C trace fields that lookup reports as present and non-empty.
// No other header is included.
func TraceContextFrom(lookup func(key string) (string, bool)) map[string]string {
	fields := make(map[string]string, len(traceHeaderNames))
	for _, key := range traceHeaderNames {
		if value, ok := lookup(key); ok && value != "" {
			fields[key] = value
		}
	}
	return fields
}

// TraceContextFromMap returns the W3C trace fields found in values. Keys must already be lowercase.
func TraceContextFromMap(values map[string]string) map[string]string {
	return TraceContextFrom(func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	})
}

// JoinHeaderValues joins the repeated values of one header with ", ". Set-Cookie is never joined,
// because its values are not a comma-separated list; for it ok is false and the header must be left out.
func JoinHeaderValues(key string, values []string) (joined string, ok bool) {
	if strings.EqualFold(key, "set-cookie") {
		return "", false
	}
	return strings.Join(values, ", "), true
}
