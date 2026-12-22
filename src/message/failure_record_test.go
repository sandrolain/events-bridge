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
