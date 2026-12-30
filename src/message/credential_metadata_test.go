package message

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMetadataWithoutCredentialsDropsCredentialKeys(t *testing.T) {
	source := &sensitiveRecordSource{
		recordSource: recordSource{
			id: []byte("id-cred"),
			meta: map[string]string{
				"Authorization": "Bearer secret",
				"COOKIE":        "session=secret",
				"X-Api-Key":     "key-secret",
				"x-request-id":  "req-1",
			},
			data: []byte("data"),
		},
		keys: []string{"X-API-KEY"},
	}
	input := NewRunnerInput(NewRunnerMessage(source))
	input.AddMetadata("Proxy-Authorization", "Basic c2VjcmV0")
	input.AddMetadata("step", "1")

	got, err := MetadataWithoutCredentials(input)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"x-request-id": "req-1", "step": "1"}, got)
}

func TestMetadataWithoutCredentialsLeavesPipelineMetadataUnchanged(t *testing.T) {
	source := &sensitiveRecordSource{
		recordSource: recordSource{
			id:   []byte("id-pipeline"),
			meta: map[string]string{"authorization": "Bearer secret", "kind": "a"},
			data: []byte("data"),
		},
	}
	input := NewRunnerInput(NewRunnerMessage(source))

	got, err := MetadataWithoutCredentials(input)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"kind": "a"}, got)

	// The returned map is a copy: changing it must not reach the message metadata.
	got["kind"] = "changed"
	got["added"] = "x"

	meta, err := input.GetMetadata()
	require.NoError(t, err)
	require.Equal(t, map[string]string{"authorization": "Bearer secret", "kind": "a"}, meta)
}

func TestMetadataWithoutCredentialsWithoutMetadata(t *testing.T) {
	input := NewRunnerInput(NewRunnerMessage(&recordSource{id: []byte("id-empty"), data: []byte("data")}))

	got, err := MetadataWithoutCredentials(input)
	require.NoError(t, err)
	require.Empty(t, got)
}
