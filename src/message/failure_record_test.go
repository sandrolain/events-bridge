package message

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// recordSource is a minimal source for failure record tests. testutil cannot be used here
// because it imports this package.
type recordSource struct {
	id   []byte
	meta map[string]string
	data []byte
}

func (s *recordSource) GetID() []byte { return s.id }
func (s *recordSource) GetMetadata() (map[string]string, error) {
	return s.meta, nil
}
func (s *recordSource) GetData() ([]byte, error) { return s.data, nil }
func (*recordSource) Ack(*Reply) error           { return nil }
func (*recordSource) Nak() error                 { return nil }

func TestNewFailureRecordCopiesOnlySourceDataAndMetadata(t *testing.T) {
	source := &httpRecordSource{recordSource{id: []byte("id-1"), meta: map[string]string{"kind": "a"}, data: []byte("original")}}
	msg := NewRunnerMessage(source)
	msg.SetData([]byte("transformed"))
	msg.AddMetadata("step", "1")
	msg.SetResponse(&Response{StatusCode: 202})

	record, err := NewFailureRecord(msg, map[string]string{"eb.error.class": "transient"})
	require.NoError(t, err)

	data, err := record.GetData()
	require.NoError(t, err)
	require.Equal(t, "original", string(data))
	meta, err := record.GetMetadata()
	require.NoError(t, err)
	require.Equal(t, map[string]string{"kind": "a", "eb.error.class": "transient"}, meta)
	require.Nil(t, record.GetWorkspace())
	require.Nil(t, record.GetHTTPRequest())
	require.Nil(t, record.GetResponse())
	require.Equal(t, []byte("id-1"), record.GetID())
}

func TestNewFailureRecordRejectsNilSource(t *testing.T) {
	_, err := NewFailureRecord(nil, nil)
	require.Error(t, err)
}

// httpRecordSource carries an HTTP request, which a failure record must not copy.
type httpRecordSource struct{ recordSource }

func (*httpRecordSource) GetHTTPRequest() *HTTPRequest {
	return &HTTPRequest{Method: "POST", Path: "/events"}
}

// sensitiveRecordSource names its configured credential headers through SensitiveMetadataProvider.
type sensitiveRecordSource struct {
	recordSource
	keys []string
}

func (s *sensitiveRecordSource) SensitiveMetadataKeys() []string { return s.keys }

func TestNewFailureRecordDropsCredentialHeadersInBothViews(t *testing.T) {
	source := &sensitiveRecordSource{
		recordSource: recordSource{
			id: []byte("id-2"),
			meta: map[string]string{
				"authorization":       "Bearer secret",
				"Proxy-Authorization": "Basic c2VjcmV0",
				"COOKIE":              "session=secret",
				"X-Api-Key":           "key-secret",
				"x-request-id":        "req-1",
				"content-type":        "application/json",
			},
			data: []byte(`{"a":1}`),
		},
		keys: []string{"X-API-KEY"},
	}
	msg := NewRunnerMessage(source)

	record, err := NewFailureRecord(msg, map[string]string{"eb.error.class": "transient"})
	require.NoError(t, err)

	want := map[string]string{
		"x-request-id":   "req-1",
		"content-type":   "application/json",
		"eb.error.class": "transient",
	}
	meta, err := record.GetMetadata()
	require.NoError(t, err)
	require.Equal(t, want, meta)

	sourceMeta, err := record.GetSourceMetadata()
	require.NoError(t, err)
	require.Equal(t, map[string]string{"x-request-id": "req-1", "content-type": "application/json"}, sourceMeta)

	// The original source message and the normal pipeline view keep their metadata.
	original, err := msg.GetSourceMetadata()
	require.NoError(t, err)
	require.Equal(t, source.meta, original)
	all, err := msg.GetAllMetadata()
	require.NoError(t, err)
	require.Equal(t, "Bearer secret", all["authorization"])
	require.Equal(t, "key-secret", all["X-Api-Key"])
}

func TestNewFailureRecordDropsCredentialsFromDetachedMessage(t *testing.T) {
	source := &sensitiveRecordSource{
		recordSource: recordSource{
			id:   []byte("id-3"),
			meta: map[string]string{"x-custom-key": "secret", "x-kept": "yes"},
			data: []byte("payload"),
		},
		keys: []string{"X-Custom-Key"},
	}
	detached, err := NewDetachedRunnerMessage(NewRunnerMessage(source))
	require.NoError(t, err)

	record, err := NewFailureRecord(detached, nil)
	require.NoError(t, err)

	meta, err := record.GetMetadata()
	require.NoError(t, err)
	require.Equal(t, map[string]string{"x-kept": "yes"}, meta)
	sourceMeta, err := record.GetSourceMetadata()
	require.NoError(t, err)
	require.Equal(t, map[string]string{"x-kept": "yes"}, sourceMeta)
}

func TestNewFailureRecordWithoutProviderOnlyDropsFixedCredentialNames(t *testing.T) {
	source := &recordSource{
		id:   []byte("id-4"),
		meta: map[string]string{"x-api-key": "kept-here", "Authorization": "drop", "x-other": "kept"},
	}
	record, err := NewFailureRecord(NewRunnerMessage(source), nil)
	require.NoError(t, err)

	meta, err := record.GetMetadata()
	require.NoError(t, err)
	require.Equal(t, map[string]string{"x-api-key": "kept-here", "x-other": "kept"}, meta)
}
