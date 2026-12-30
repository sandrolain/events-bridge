package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/sandrolain/events-bridge/src/common/secrets"
	"github.com/sandrolain/events-bridge/src/common/tlsconfig"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// RunnerConfig defines the configuration for MongoDB runner connector
type RunnerConfig struct {
	// MongoDB connection URI
	// Format: mongodb://username:password@host:port/database
	// For MongoDB Atlas: mongodb+srv://username:password@cluster.mongodb.net/database
	// For security, use environment variables or secret managers for credentials
	URI string `mapstructure:"uri" validate:"required"`

	// Target database name
	Database string `mapstructure:"database" validate:"required"`

	// Target collection name
	Collection string `mapstructure:"collection" validate:"required"`

	// TLS configuration for encrypted connections
	TLS *tlsconfig.Config `mapstructure:"tls"`

	// Operation type: "insert", "update", "upsert", "replace", "delete"
	Operation string `mapstructure:"operation" default:"insert" validate:"oneof=insert update upsert replace delete"`

	// Filter for update/delete operations (JSON string or metadata key)
	Filter string `mapstructure:"filter"`

	// Metadata key to extract filter dynamically
	FilterFromMetadataKey string `mapstructure:"filterFromMetadataKey"`

	// Upsert option for update operations
	Upsert bool `mapstructure:"upsert" default:"false"`

	// Connection timeout
	ConnectTimeout time.Duration `mapstructure:"connectTimeout" default:"10s" validate:"gt=0"`

	// Operation timeout
	OperationTimeout time.Duration `mapstructure:"operationTimeout" default:"5s" validate:"gt=0"`

	// Enable strict identifier validation (recommended: true)
	StrictValidation bool `mapstructure:"strictValidation" default:"true"`
}

// Runner operation names that change documents; update is also named in the Operation tag.
const runnerOperationUpdate = "update"

type MongoRunner struct {
	cfg        *RunnerConfig
	slog       *slog.Logger
	client     *mongo.Client
	collection *mongo.Collection
}

func NewRunnerConfig() any {
	return new(RunnerConfig)
}

// buildClientOptions creates MongoDB client options with TLS and timeout
func (t *MongoRunner) buildClientOptions() (*options.ClientOptions, error) {
	return buildMongoClientOptions(t.cfg.URI, t.cfg.TLS, t.cfg.ConnectTimeout)
}

func buildMongoClientOptions(uri string, tls *tlsconfig.Config, connectTimeout time.Duration) (*options.ClientOptions, error) {
	resolvedURI, err := secrets.Resolve(uri)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve URI: %w", err)
	}

	clientOpts := options.Client().ApplyURI(resolvedURI)

	// Apply TLS configuration
	tlsConf, err := tlsconfig.BuildClientConfigIfEnabled(tls)
	if err != nil {
		return nil, fmt.Errorf("failed to build TLS config: %w", err)
	}
	if tlsConf != nil {
		clientOpts.SetTLSConfig(tlsConf)
	}

	// Set connect timeout
	clientOpts.SetConnectTimeout(connectTimeout)

	return clientOpts, nil
}

// NewRunner creates a MongoDB runner from configuration
func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*RunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}

	// Validate database and collection names
	if err := validateIdentifier(cfg.Database, cfg.StrictValidation); err != nil {
		return nil, fmt.Errorf("invalid database name: %w", err)
	}
	if err := validateIdentifier(cfg.Collection, cfg.StrictValidation); err != nil {
		return nil, fmt.Errorf("invalid collection name: %w", err)
	}
	if err := validateFilterConfig(cfg); err != nil {
		return nil, err
	}

	target := &MongoRunner{
		cfg:  cfg,
		slog: slog.Default().With("context", "MongoDB Runner"),
	}

	// Build client options
	clientOpts, err := target.buildClientOptions()
	if err != nil {
		return nil, fmt.Errorf("failed to build client options: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), cfg.ConnectTimeout)
	defer cancel()

	// Create MongoDB client
	client, err := mongo.Connect(clientOpts)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to MongoDB: %w", err)
	}

	// Test connection
	if err := client.Ping(ctx, nil); err != nil {
		// Disconnect on error
		if disconnectErr := client.Disconnect(ctx); disconnectErr != nil {
			target.slog.Warn("failed to disconnect MongoDB client after ping error", "err", disconnectErr)
		}
		return nil, fmt.Errorf("failed to ping MongoDB: %w", err)
	}

	target.client = client
	target.collection = client.Database(cfg.Database).Collection(cfg.Collection)

	tlsEnabled := cfg.TLS != nil && cfg.TLS.Enabled

	target.slog.Info("MongoDB runner connected",
		"database", cfg.Database,
		"collection", cfg.Collection,
		"operation", cfg.Operation,
		"tls", tlsEnabled,
		"strictValidation", cfg.StrictValidation,
	)

	return target, nil
}

func (t *MongoRunner) Process(parent context.Context, msg *message.RunnerInput) error {
	logger := connectors.LoggerFromContext(parent)
	if err := parent.Err(); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(parent, t.cfg.OperationTimeout)
	defer cancel()

	document, err := mongoDocument(msg)
	if err != nil {
		return err
	}

	logger.Debug("processing MongoDB operation",
		"operation", t.cfg.Operation,
		"database", t.cfg.Database,
		"collection", t.cfg.Collection,
	)

	switch t.cfg.Operation {
	case "insert":
		return t.insert(ctx, logger, document)
	case runnerOperationUpdate:
		return t.update(ctx, logger, document, msg)
	case "upsert":
		return t.upsert(ctx, logger, document, msg)
	case "replace":
		return t.replace(ctx, logger, document, msg)
	case "delete":
		return t.delete(ctx, logger, msg)
	default:
		return fmt.Errorf("unsupported operation: %s", t.cfg.Operation)
	}
}

// mongoDocument builds the document stored for an event: the JSON data, plus the event metadata
// for keys the data does not set. Credential metadata is left out.
func mongoDocument(msg *message.RunnerInput) (bson.M, error) {
	data, err := msg.GetData()
	if err != nil {
		return nil, fmt.Errorf("failed to get message data: %w", err)
	}

	// Parse data as BSON document
	var document bson.M
	if err := json.Unmarshal(data, &document); err != nil {
		return nil, fmt.Errorf("failed to unmarshal message data: %w", err)
	}
	if document == nil {
		return nil, errors.New("message data must be a JSON object, not null")
	}

	// Credential metadata is not stored in the document.
	metadata, err := message.MetadataWithoutCredentials(msg)
	if err != nil {
		return nil, fmt.Errorf("failed to get message metadata: %w", err)
	}

	// Add metadata to document if not already present
	for k, v := range metadata {
		if _, exists := document[k]; !exists {
			document[k] = v
		}
	}
	return document, nil
}

func (t *MongoRunner) insert(ctx context.Context, logger *slog.Logger, document bson.M) error {
	result, err := t.collection.InsertOne(ctx, document)
	if err != nil {
		return fmt.Errorf("failed to insert document: %w", err)
	}

	logger.Debug("document inserted", "insertedID", result.InsertedID)
	return nil
}

func (t *MongoRunner) update(ctx context.Context, logger *slog.Logger, document bson.M, msg *message.RunnerInput) error {
	filter, err := t.buildFilter(msg)
	if err != nil {
		return fmt.Errorf("failed to build filter: %w", err)
	}

	update := bson.M{"$set": document}

	opts := options.UpdateOne().SetUpsert(t.cfg.Upsert)
	result, err := t.collection.UpdateOne(ctx, filter, update, opts)
	if err != nil {
		return fmt.Errorf("failed to update document: %w", err)
	}

	logger.Debug("document updated",
		"matched", result.MatchedCount,
		"modified", result.ModifiedCount,
		"upserted", result.UpsertedCount,
	)
	return nil
}

func (t *MongoRunner) upsert(ctx context.Context, logger *slog.Logger, document bson.M, msg *message.RunnerInput) error {
	filter, err := t.buildFilter(msg)
	if err != nil {
		return fmt.Errorf("failed to build filter: %w", err)
	}

	opts := options.Replace().SetUpsert(true)
	result, err := t.collection.ReplaceOne(ctx, filter, document, opts)
	if err != nil {
		return fmt.Errorf("failed to upsert document: %w", err)
	}

	logger.Debug("document upserted",
		"matched", result.MatchedCount,
		"modified", result.ModifiedCount,
		"upserted", result.UpsertedCount,
	)
	return nil
}

func (t *MongoRunner) replace(ctx context.Context, logger *slog.Logger, document bson.M, msg *message.RunnerInput) error {
	filter, err := t.buildFilter(msg)
	if err != nil {
		return fmt.Errorf("failed to build filter: %w", err)
	}

	opts := options.Replace().SetUpsert(t.cfg.Upsert)
	result, err := t.collection.ReplaceOne(ctx, filter, document, opts)
	if err != nil {
		return fmt.Errorf("failed to replace document: %w", err)
	}

	logger.Debug("document replaced",
		"matched", result.MatchedCount,
		"modified", result.ModifiedCount,
	)
	return nil
}

func (t *MongoRunner) delete(ctx context.Context, logger *slog.Logger, msg *message.RunnerInput) error {
	filter, err := t.buildFilter(msg)
	if err != nil {
		return fmt.Errorf("failed to build filter: %w", err)
	}

	result, err := t.collection.DeleteOne(ctx, filter)
	if err != nil {
		return fmt.Errorf("failed to delete document: %w", err)
	}

	logger.Debug("document deleted", "deleted", result.DeletedCount)
	return nil
}

// buildFilter resolves the filter of an update, upsert, replace or delete. The filter comes from
// the metadata key when the event carries it, otherwise from the static filter. An empty filter
// is an error, so a write never matches every document.
func (t *MongoRunner) buildFilter(msg *message.RunnerInput) (bson.M, error) {
	// Try to get filter from metadata first
	if t.cfg.FilterFromMetadataKey != "" {
		metadata, err := msg.GetMetadata()
		if err != nil {
			return nil, fmt.Errorf("failed to get metadata: %w", err)
		}

		if filterValue, exists := metadata[t.cfg.FilterFromMetadataKey]; exists {
			// Use UnmarshalExtJSON to properly handle MongoDB Extended JSON (e.g., {"$oid": "..."})
			var filter bson.M
			if err := bson.UnmarshalExtJSON([]byte(filterValue), false, &filter); err != nil {
				return nil, fmt.Errorf("failed to unmarshal filter from metadata: %w", err)
			}
			if len(filter) == 0 {
				return nil, fmt.Errorf("filter from metadata key %q is an empty document", t.cfg.FilterFromMetadataKey)
			}
			return filter, nil
		}
	}

	// Otherwise use static filter from config
	if t.cfg.Filter != "" {
		// Use UnmarshalExtJSON to properly handle MongoDB Extended JSON (e.g., {"$oid": "..."})
		var filter bson.M
		if err := bson.UnmarshalExtJSON([]byte(t.cfg.Filter), false, &filter); err != nil {
			return nil, fmt.Errorf("failed to unmarshal filter: %w", err)
		}
		if len(filter) == 0 {
			return nil, errors.New("static filter is an empty document")
		}
		return filter, nil
	}

	return nil, fmt.Errorf("no filter for %s: the event metadata has no filter key and no static filter is configured", t.cfg.Operation)
}

// validateFilterConfig refuses update, upsert, replace and delete configurations that have
// neither a filter nor a filter metadata key, or a static filter that cannot select documents.
func validateFilterConfig(cfg *RunnerConfig) error {
	switch cfg.Operation {
	case runnerOperationUpdate, "upsert", "replace", "delete":
	default:
		return nil
	}
	if cfg.Filter == "" && cfg.FilterFromMetadataKey == "" {
		return fmt.Errorf("operation %q requires filter or filterFromMetadataKey", cfg.Operation)
	}
	if cfg.Filter != "" {
		// The static filter is the fallback when an event lacks the metadata key, so it must be usable.
		var filter bson.M
		if err := bson.UnmarshalExtJSON([]byte(cfg.Filter), false, &filter); err != nil {
			return fmt.Errorf("filter is not valid Extended JSON: %w", err)
		}
		if len(filter) == 0 {
			return errors.New("filter is an empty document, which would match every document")
		}
	}
	return nil
}

func (t *MongoRunner) Close() error {
	if t.client != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := t.client.Disconnect(ctx); err != nil {
			return fmt.Errorf("error disconnecting MongoDB client: %w", err)
		}
	}
	return nil
}
