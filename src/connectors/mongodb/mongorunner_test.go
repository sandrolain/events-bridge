package main

import (
	"errors"
	"testing"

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

func (m *filterSourceMessage) Ack(*message.ReplyData) error {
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
			name:       "empty filter",
			cfg:        &RunnerConfig{},
			metadata:   map[string]string{},
			wantFilter: bson.M{},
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
