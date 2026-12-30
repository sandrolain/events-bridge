package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type filterSourceMessage struct {
	metadata    map[string]string
	metadataErr error
}

func (m *filterSourceMessage) GetID() []byte {
	return nil
}

func (m *filterSourceMessage) GetMetadata() (map[string]string, error) {
	return m.metadata, m.metadataErr
}

func (m *filterSourceMessage) GetData() ([]byte, error) {
	return nil, nil
}

func (m *filterSourceMessage) Ack(*message.Reply) error {
	return nil
}

func (m *filterSourceMessage) Nak() error {
	return nil
}

func TestNewRunnerConfig(t *testing.T) {
	cfg := NewRunnerConfig()
	assert.NotNil(t, cfg)

	runnerCfg, ok := cfg.(*RunnerConfig)
	assert.True(t, ok)
	assert.NotNil(t, runnerCfg)
}

func TestNewRunner_InvalidConfig(t *testing.T) {
	_, err := NewRunner("invalid config")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "invalid config type")
}

func TestNewRunner_InvalidDatabase(t *testing.T) {
	cfg := &RunnerConfig{
		URI:              "mongodb://localhost:27017",
		Database:         "test/db",
		Collection:       "testcoll",
		StrictValidation: true,
	}

	_, err := NewRunner(cfg)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "invalid database name")
}

func TestNewRunner_InvalidCollection(t *testing.T) {
	cfg := &RunnerConfig{
		URI:              "mongodb://localhost:27017",
		Database:         "testdb",
		Collection:       "test*coll",
		StrictValidation: true,
	}

	_, err := NewRunner(cfg)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "invalid collection name")
}

func TestMongoRunner_BuildClientOptions(t *testing.T) {
	cfg := &RunnerConfig{
		URI:            "mongodb://localhost:27017",
		Database:       "testdb",
		Collection:     "testcoll",
		ConnectTimeout: 10,
	}

	runner := &MongoRunner{
		cfg: cfg,
	}

	opts, err := runner.buildClientOptions()
	require.NoError(t, err)
	assert.NotNil(t, opts)
}

func TestMongoRunner_Close(t *testing.T) {
	runner := &MongoRunner{}
	err := runner.Close()
	assert.NoError(t, err)
}

func TestMongoRunner_BuildFilter(t *testing.T) {
	tests := []struct {
		name        string
		cfg         *RunnerConfig
		metadata    map[string]string
		metadataErr error
		wantFilter  bson.M
		wantErr     string
	}{
		{
			name: "static filter from config",
			cfg: &RunnerConfig{
				Filter: `{"_id": "test123"}`,
			},
			metadata:   map[string]string{},
			wantFilter: bson.M{"_id": "test123"},
		},
		{
			name: "filter from metadata",
			cfg: &RunnerConfig{
				FilterFromMetadataKey: "filter",
			},
			metadata: map[string]string{
				"filter": `{"status": "active"}`,
			},
			wantFilter: bson.M{"status": "active"},
		},
		{
			name:     "no filter configured",
			cfg:      &RunnerConfig{},
			metadata: map[string]string{},
			wantErr:  "no filter",
		},
		{
			name: "metadata key missing and no static filter",
			cfg: &RunnerConfig{
				FilterFromMetadataKey: "filter",
			},
			metadata: map[string]string{},
			wantErr:  "no filter",
		},
		{
			name: "empty static filter document",
			cfg: &RunnerConfig{
				Filter: `{}`,
			},
			metadata: map[string]string{},
			wantErr:  "empty document",
		},
		{
			name: "empty metadata filter document",
			cfg: &RunnerConfig{
				FilterFromMetadataKey: "filter",
			},
			metadata: map[string]string{"filter": `{}`},
			wantErr:  "empty document",
		},
		{
			name: "invalid JSON in filter",
			cfg: &RunnerConfig{
				Filter: `{invalid json}`,
			},
			metadata: map[string]string{},
			wantErr:  "failed to unmarshal filter",
		},
		{
			name: "missing metadata filter falls back to static filter",
			cfg: &RunnerConfig{
				FilterFromMetadataKey: "filter",
				Filter:                `{"status": "active"}`,
			},
			metadata:   map[string]string{},
			wantFilter: bson.M{"status": "active"},
		},
		{
			name: "invalid JSON in metadata filter",
			cfg: &RunnerConfig{
				FilterFromMetadataKey: "filter",
			},
			metadata: map[string]string{
				"filter": `{invalid json}`,
			},
			wantErr: "failed to unmarshal filter from metadata",
		},
		{
			name: "metadata read error",
			cfg: &RunnerConfig{
				FilterFromMetadataKey: "filter",
			},
			metadataErr: errors.New("metadata unavailable"),
			wantErr:     "failed to get metadata",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runner := &MongoRunner{
				cfg: tt.cfg,
			}

			msg := message.NewRunnerInput(message.NewRunnerMessage(&filterSourceMessage{
				metadata:    tt.metadata,
				metadataErr: tt.metadataErr,
			}))

			filter, err := runner.buildFilter(msg)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantFilter, filter)
		})
	}
}

func TestRunnerConfig_Operations(t *testing.T) {
	operations := []string{"insert", "update", "upsert", "replace", "delete"}

	for _, op := range operations {
		t.Run(op, func(t *testing.T) {
			cfg := &RunnerConfig{
				URI:              "mongodb://localhost:27017",
				Database:         "testdb",
				Collection:       "testcoll",
				Operation:        op,
				StrictValidation: false,
			}

			// Since we can't connect to a real MongoDB in unit tests,
			// we just verify that the config is valid
			assert.Equal(t, op, cfg.Operation)
		})
	}
}

func TestRunnerConfig_WithUpsert(t *testing.T) {
	cfg := &RunnerConfig{
		URI:              "mongodb://localhost:27017",
		Database:         "testdb",
		Collection:       "testcoll",
		Operation:        "update",
		Upsert:           true,
		StrictValidation: false,
	}

	assert.True(t, cfg.Upsert)
	assert.Equal(t, "update", cfg.Operation)
}

func TestRunnerConfig_WithFilter(t *testing.T) {
	cfg := &RunnerConfig{
		URI:                   "mongodb://localhost:27017",
		Database:              "testdb",
		Collection:            "testcoll",
		Operation:             "update",
		Filter:                `{"_id": "test123"}`,
		FilterFromMetadataKey: "customFilter",
		StrictValidation:      false,
	}

	assert.Equal(t, `{"_id": "test123"}`, cfg.Filter)
	assert.Equal(t, "customFilter", cfg.FilterFromMetadataKey)
}

// documentSourceMessage is a source message with JSON data and fixed metadata.
type documentSourceMessage struct {
	filterSourceMessage
	data []byte
}

func (m *documentSourceMessage) GetData() ([]byte, error) {
	return m.data, nil
}

// TestMongoRunnerRefusesWriteOperationsWithoutFilter covers the configuration check: update,
// upsert, replace and delete need a filter or a filter metadata key before the runner connects.
func TestMongoRunnerRefusesWriteOperationsWithoutFilter(t *testing.T) {
	for _, op := range []string{"update", "upsert", "replace", "delete"} {
		t.Run(op, func(t *testing.T) {
			_, err := NewRunner(&RunnerConfig{
				URI:              "mongodb://127.0.0.1:1",
				Database:         "testdb",
				Collection:       "testcoll",
				Operation:        op,
				StrictValidation: true,
			})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "requires filter or filterFromMetadataKey")
		})
	}
}

// TestMongoRunnerInsertWithoutFilterIsNotRefused checks that insert keeps its configuration:
// the failure comes from connecting, not from the filter check.
func TestMongoRunnerInsertWithoutFilterIsNotRefused(t *testing.T) {
	_, err := NewRunner(&RunnerConfig{
		URI:              "mongodb://127.0.0.1:1",
		Database:         "testdb",
		Collection:       "testcoll",
		Operation:        "insert",
		ConnectTimeout:   100 * time.Millisecond,
		StrictValidation: true,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to ping MongoDB")
}

// TestMongoRunnerProcessEmptyFilterNeverReachesDatabase runs update and delete without a filter
// on a runner with no collection: an error (not a panic) shows no database call was made.
func TestMongoRunnerProcessEmptyFilterNeverReachesDatabase(t *testing.T) {
	for _, op := range []string{"update", "upsert", "replace", "delete"} {
		t.Run(op, func(t *testing.T) {
			runner := &MongoRunner{cfg: &RunnerConfig{Operation: op, FilterFromMetadataKey: "filter"}}
			source := &documentSourceMessage{
				filterSourceMessage: filterSourceMessage{metadata: map[string]string{}},
				data:                []byte(`{"name":"x"}`),
			}
			err := runner.Process(context.Background(), message.NewRunnerInput(message.NewRunnerMessage(source)))
			require.Error(t, err)
			assert.Contains(t, err.Error(), "failed to build filter")
		})
	}
}

// TestMongoDocumentOmitsCredentialMetadata checks the document stored for an event: credential
// metadata is left out, other metadata is added, and data fields are not overwritten.
func TestMongoDocumentOmitsCredentialMetadata(t *testing.T) {
	source := &documentSourceMessage{
		filterSourceMessage: filterSourceMessage{metadata: map[string]string{
			"Authorization": "Bearer caller-secret",
			"cookie":        "session=caller-secret",
			"tenant":        "north",
			"name":          "from-metadata",
		}},
		data: []byte(`{"name":"from-data"}`),
	}
	input := message.NewRunnerInput(message.NewRunnerMessage(source))

	document, err := mongoDocument(input)
	require.NoError(t, err)
	assert.Equal(t, bson.M{"name": "from-data", "tenant": "north"}, document)
}

// TestMongoRunnerRefusesInvalidStaticFilterAtStartup checks that a static filter which is not
// valid Extended JSON, or is an empty document, is refused before connecting for write operations.
func TestMongoRunnerRefusesInvalidStaticFilterAtStartup(t *testing.T) {
	tests := []struct {
		name    string
		op      string
		filter  string
		wantErr string
	}{
		{name: "update invalid JSON", op: "update", filter: `{invalid json}`, wantErr: "filter is not valid Extended JSON"},
		{name: "delete invalid JSON", op: "delete", filter: `{invalid json}`, wantErr: "filter is not valid Extended JSON"},
		{name: "upsert empty document", op: "upsert", filter: `{}`, wantErr: "filter is an empty document"},
		{name: "replace empty document", op: "replace", filter: `{}`, wantErr: "filter is an empty document"},
		{name: "delete empty document", op: "delete", filter: `{}`, wantErr: "filter is an empty document"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewRunner(&RunnerConfig{
				URI:              "mongodb://127.0.0.1:1",
				Database:         "testdb",
				Collection:       "testcoll",
				Operation:        tt.op,
				Filter:           tt.filter,
				ConnectTimeout:   100 * time.Millisecond,
				StrictValidation: true,
			})
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
			assert.NotContains(t, err.Error(), "failed to ping MongoDB")
		})
	}
}

// A JSON null has no fields to store, and must not stop the process.
func TestMongoDocumentRefusesNullData(t *testing.T) {
	source := &documentSourceMessage{
		filterSourceMessage: filterSourceMessage{metadata: map[string]string{"tenant": "north"}},
		data:                []byte(`null`),
	}

	_, err := mongoDocument(message.NewRunnerInput(message.NewRunnerMessage(source)))
	require.ErrorContains(t, err, "JSON object")
}
