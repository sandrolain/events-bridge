package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"regexp"
	"sync"
	"time"

	"github.com/sandrolain/events-bridge/src/common/tlsconfig"
	"github.com/sandrolain/events-bridge/src/connectors"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type ServiceConfig struct {
	URI            string                        `mapstructure:"uri" validate:"required"`
	Database       string                        `mapstructure:"database" validate:"required"`
	TLS            *tlsconfig.Config             `mapstructure:"tls"`
	ConnectTimeout time.Duration                 `mapstructure:"connectTimeout" default:"10s" validate:"gt=0"`
	Timeout        time.Duration                 `mapstructure:"timeout" default:"5s" validate:"gt=0"`
	MaxRows        int                           `mapstructure:"maxRows" default:"1000" validate:"min=1"`
	Queries        map[string]ServiceQueryConfig `mapstructure:"queries"`
}

func mongoServiceError(operation, name string, err error) error {
	prefix := fmt.Sprintf("MongoDB %s %q", operation, name)
	if mongo.IsDuplicateKeyError(err) {
		return fmt.Errorf("%s: duplicate key", prefix)
	}
	var writeErr mongo.WriteException
	if errors.As(err, &writeErr) {
		return fmt.Errorf("%s: write error codes %v", prefix, writeErr.ErrorCodes())
	}
	var commandErr mongo.CommandError
	if errors.As(err, &commandErr) {
		return fmt.Errorf("%s: command error code %d name %q", prefix, commandErr.Code, commandErr.Name)
	}
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || errors.As(err, &netErr) {
		return fmt.Errorf("%s: %w", prefix, err)
	}
	return fmt.Errorf("%s: operation failed", prefix)
}

type ServiceQueryConfig struct {
	Kind       string   `mapstructure:"kind"`
	Collection string   `mapstructure:"collection"`
	Operation  string   `mapstructure:"operation"`
	Params     []string `mapstructure:"params"`
	Filter     any      `mapstructure:"filter"`
	Document   any      `mapstructure:"document"`
	Update     any      `mapstructure:"update"`
	Projection any      `mapstructure:"projection"`
	Sort       any      `mapstructure:"sort"`
	Limit      int      `mapstructure:"limit"`
}

type mongoCollection interface {
	Find(context.Context, any, ...options.Lister[options.FindOptions]) (mongoCursor, error)
	InsertOne(context.Context, any, ...options.Lister[options.InsertOneOptions]) (*mongo.InsertOneResult, error)
	UpdateOne(context.Context, any, any, ...options.Lister[options.UpdateOneOptions]) (*mongo.UpdateResult, error)
	DeleteOne(context.Context, any, ...options.Lister[options.DeleteOneOptions]) (*mongo.DeleteResult, error)
}

type mongoCursor interface {
	All(context.Context, any) error
	Close(context.Context) error
}

type realMongoCollection struct{ collection *mongo.Collection }

func (c realMongoCollection) Find(ctx context.Context, filter any, opts ...options.Lister[options.FindOptions]) (mongoCursor, error) {
	return c.collection.Find(ctx, filter, opts...)
}
func (c realMongoCollection) InsertOne(ctx context.Context, doc any, opts ...options.Lister[options.InsertOneOptions]) (*mongo.InsertOneResult, error) {
	return c.collection.InsertOne(ctx, doc, opts...)
}
func (c realMongoCollection) UpdateOne(ctx context.Context, filter, update any, opts ...options.Lister[options.UpdateOneOptions]) (*mongo.UpdateResult, error) {
	return c.collection.UpdateOne(ctx, filter, update, opts...)
}
func (c realMongoCollection) DeleteOne(ctx context.Context, filter any, opts ...options.Lister[options.DeleteOneOptions]) (*mongo.DeleteResult, error) {
	return c.collection.DeleteOne(ctx, filter, opts...)
}

type MongoService struct {
	client     *mongo.Client
	collection func(string) mongoCollection
	queries    map[string]compiledMongoQuery
	timeout    time.Duration
	maxRows    int
	close      func(context.Context) error
	closeMu    sync.Mutex
}

var _ connectors.Service = (*MongoService)(nil)
var _ connectors.QueryExecutor = (*MongoService)(nil)
var _ connectors.CommandExecutor = (*MongoService)(nil)

var mongoQueryNamePattern = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]*$`)

func NewServiceConfig() any { return new(ServiceConfig) }

func NewService(anyCfg any) (connectors.Service, error) {
	cfg, ok := anyCfg.(*ServiceConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if cfg.URI == "" || cfg.Database == "" || cfg.ConnectTimeout <= 0 || cfg.Timeout <= 0 || cfg.MaxRows < 1 {
		return nil, fmt.Errorf("invalid MongoDB service settings")
	}
	queries, err := compileMongoQueries(cfg.Queries, cfg.MaxRows)
	if err != nil {
		return nil, fmt.Errorf("invalid MongoDB service queries: %w", err)
	}
	opts, err := buildMongoClientOptions(cfg.URI, cfg.TLS, cfg.ConnectTimeout)
	if err != nil {
		return nil, fmt.Errorf("build MongoDB service client options: %w", err)
	}
	client, err := mongo.Connect(opts)
	if err != nil {
		return nil, fmt.Errorf("connect MongoDB service: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.ConnectTimeout)
	defer cancel()
	if err = client.Ping(ctx, nil); err != nil {
		pingErr := fmt.Errorf("ping MongoDB service: %w", err)
		if disconnectErr := client.Disconnect(ctx); disconnectErr != nil {
			return nil, errors.Join(pingErr, fmt.Errorf("disconnect MongoDB service after failed ping: %w", disconnectErr))
		}
		return nil, pingErr
	}
	db := client.Database(cfg.Database)
	return &MongoService{client: client, collection: func(name string) mongoCollection { return realMongoCollection{db.Collection(name)} }, queries: queries, timeout: cfg.Timeout, maxRows: cfg.MaxRows, close: client.Disconnect}, nil
}

func (s *MongoService) Close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	if s.close == nil {
		return nil
	}
	closeFn := s.close
	s.close = nil
	return closeFn(ctx)
}

func (s *MongoService) Query(parent context.Context, name string, params map[string]any) ([]map[string]any, error) {
	q, ok := s.queries[name]
	if !ok {
		return nil, fmt.Errorf("unknown MongoDB query %q", name)
	}
	if q.config.Kind != "read" {
		return nil, fmt.Errorf("MongoDB query %q is not a read query", name)
	}
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	filter, err := bindMongoTemplate(q.filter, q, params)
	if err != nil {
		return nil, err
	}
	limit := min(q.config.LimitOr(s.maxRows), s.maxRows)
	if q.config.Limit == 0 {
		limit++
	}
	opts := options.Find().SetLimit(int64(limit))
	if q.projection != nil {
		v, e := bindMongoTemplate(q.projection, q, params)
		if e != nil {
			return nil, e
		}
		opts.SetProjection(v)
	}
	if q.sort != nil {
		opts.SetSort(q.sort)
	}
	cursor, err := s.collection(q.config.Collection).Find(ctx, filter, opts)
	if err != nil {
		return nil, mongoServiceError("find", name, err)
	}
	defer func() {
		if closeErr := cursor.Close(ctx); closeErr != nil {
			slog.Warn("close MongoDB query cursor", "err", closeErr)
		}
	}()
	var docs []bson.M
	if err = cursor.All(ctx, &docs); err != nil {
		return nil, mongoServiceError("read", name, err)
	}
	if len(docs) > s.maxRows {
		return nil, fmt.Errorf("MongoDB query %q exceeded maxRows", name)
	}
	result := make([]map[string]any, 0, len(docs))
	for _, doc := range docs {
		converted, e := convertMongoValue(doc)
		if e != nil {
			return nil, e
		}
		convertedDoc, ok := converted.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("MongoDB query %q returned a non-document result", name)
		}
		result = append(result, convertedDoc)
	}
	return result, nil
}

func (q ServiceQueryConfig) LimitOr(fallback int) int {
	if q.Limit > 0 {
		return q.Limit
	}
	return fallback
}

func (s *MongoService) Exec(parent context.Context, name string, params map[string]any) (map[string]any, error) {
	q, ok := s.queries[name]
	if !ok {
		return nil, fmt.Errorf("unknown MongoDB command %q", name)
	}
	if q.config.Kind != "write" {
		return nil, fmt.Errorf("MongoDB query %q is not a write query", name)
	}
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	coll := s.collection(q.config.Collection)
	switch q.config.Operation {
	case "insertOne":
		doc, err := bindMongoTemplate(q.document, q, params)
		if err != nil {
			return nil, err
		}
		r, err := coll.InsertOne(ctx, doc)
		if err != nil {
			return nil, mongoServiceError("insertOne", name, err)
		}
		id, err := convertMongoValue(r.InsertedID)
		if err != nil {
			return nil, err
		}
		return map[string]any{"insertedId": id}, nil
	case "updateOne":
		f, err := bindMongoTemplate(q.filter, q, params)
		if err != nil {
			return nil, err
		}
		u, err := bindMongoTemplate(q.update, q, params)
		if err != nil {
			return nil, err
		}
		r, err := coll.UpdateOne(ctx, f, u)
		if err != nil {
			return nil, mongoServiceError("updateOne", name, err)
		}
		return map[string]any{"matchedCount": r.MatchedCount, "modifiedCount": r.ModifiedCount, "upsertedCount": int64(0)}, nil
	case "deleteOne":
		f, err := bindMongoTemplate(q.filter, q, params)
		if err != nil {
			return nil, err
		}
		r, err := coll.DeleteOne(ctx, f)
		if err != nil {
			return nil, mongoServiceError("deleteOne", name, err)
		}
		return map[string]any{"deletedCount": r.DeletedCount}, nil
	default:
		return nil, fmt.Errorf("unsupported MongoDB write operation %q", q.config.Operation)
	}
}
