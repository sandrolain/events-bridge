package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type fakeMongoCursor struct{ docs []bson.M }

func (c fakeMongoCursor) All(_ context.Context, out any) error { *out.(*[]bson.M) = c.docs; return nil }
func (fakeMongoCursor) Close(context.Context) error            { return nil }

type fakeMongoCollection struct {
	docs         []bson.M
	findCalls    int
	findFilter   any
	findOptions  options.FindOptions
	insertResult *mongo.InsertOneResult
	updateResult *mongo.UpdateResult
	deleteResult *mongo.DeleteResult
	writeCalls   int
	updateErr    error
	findErr      error
}

func (c *fakeMongoCollection) Find(_ context.Context, filter any, opts ...options.Lister[options.FindOptions]) (mongoCursor, error) {
	c.findCalls++
	c.findFilter = filter
	for _, opt := range opts {
		for _, apply := range opt.List() {
			apply(&c.findOptions)
		}
	}
	if c.findErr != nil {
		return nil, c.findErr
	}
	return fakeMongoCursor{docs: c.docs}, nil
}

func (c *fakeMongoCollection) InsertOne(context.Context, any, ...options.Lister[options.InsertOneOptions]) (*mongo.InsertOneResult, error) {
	c.writeCalls++
	return c.insertResult, nil
}
func (c *fakeMongoCollection) UpdateOne(context.Context, any, any, ...options.Lister[options.UpdateOneOptions]) (*mongo.UpdateResult, error) {
	c.writeCalls++
	return c.updateResult, c.updateErr
}
func (c *fakeMongoCollection) DeleteOne(context.Context, any, ...options.Lister[options.DeleteOneOptions]) (*mongo.DeleteResult, error) {
	c.writeCalls++
	return c.deleteResult, nil
}

func TestMongoServiceValidation(t *testing.T) {
	cases := []struct {
		name   string
		cfg    ServiceQueryConfig
		params []string
	}{
		{"bad operation", ServiceQueryConfig{Kind: "write", Collection: "items", Operation: "updateMany", Filter: map[string]any{"id": 1}}, nil},
		{"empty update filter", ServiceQueryConfig{Kind: "write", Collection: "items", Operation: "updateOne", Filter: map[string]any{}, Update: map[string]any{"$set": map[string]any{"x": 1}}}, nil},
		{"empty delete filter", ServiceQueryConfig{Kind: "write", Collection: "items", Operation: "deleteOne", Filter: map[string]any{}}, nil},
		{"placeholder key", ServiceQueryConfig{Kind: "read", Collection: "items", Operation: "find", Filter: map[string]any{"${id}": 1}, Params: []string{"id"}}, nil},
		{"partial interpolation", ServiceQueryConfig{Kind: "read", Collection: "items", Operation: "find", Filter: map[string]any{"id": "prefix-${id}"}, Params: []string{"id"}}, nil},
		{"undeclared", ServiceQueryConfig{Kind: "read", Collection: "items", Operation: "find", Filter: map[string]any{"id": "${id}"}}, nil},
		{"unused", ServiceQueryConfig{Kind: "read", Collection: "items", Operation: "find", Filter: map[string]any{}, Params: []string{"id"}}, nil},
		{"bad collection", ServiceQueryConfig{Kind: "read", Collection: "system.users", Operation: "find", Filter: map[string]any{}}, nil},
		{"bad sort", ServiceQueryConfig{Kind: "read", Collection: "items", Operation: "find", Filter: map[string]any{}, Sort: map[string]any{"x": 2}}, nil},
		{"bad limit", ServiceQueryConfig{Kind: "read", Collection: "items", Operation: "find", Filter: map[string]any{}, Limit: 11}, nil},
		{"deep expr placeholder", ServiceQueryConfig{Kind: "read", Collection: "items", Operation: "find", Filter: map[string]any{"$expr": map[string]any{"$and": []any{map[string]any{"$eq": []any{"$field", "${id}"}}}}}, Params: []string{"id"}}, nil},
		{"where operator", ServiceQueryConfig{Kind: "read", Collection: "items", Operation: "find", Filter: map[string]any{"$and": []any{map[string]any{"nested": map[string]any{"$where": "true"}}}}}, nil},
		{"function operator", ServiceQueryConfig{Kind: "read", Collection: "items", Operation: "find", Filter: map[string]any{"$function": map[string]any{}}}, nil},
		{"accumulator operator", ServiceQueryConfig{Kind: "read", Collection: "items", Operation: "find", Filter: map[string]any{"$accumulator": map[string]any{}}}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := compileMongoQueries(map[string]ServiceQueryConfig{"byID": tc.cfg}, 10)
			require.Error(t, err)
		})
	}
}

func TestMongoWriteAndFindTemplatesCompileAndBind(t *testing.T) {
	cases := []struct {
		name     string
		cfg      ServiceQueryConfig
		template string
		args     map[string]any
		want     bson.M
	}{
		{"insert", ServiceQueryConfig{Kind: "write", Collection: "items", Operation: "insertOne", Params: []string{"id", "name"}, Document: map[string]any{"_id": "${id}", "name": "${name}"}}, "document", map[string]any{"id": int64(7), "name": "Ada"}, bson.M{"_id": int64(7), "name": "Ada"}},
		{"update", ServiceQueryConfig{Kind: "write", Collection: "items", Operation: "updateOne", Params: []string{"id", "name"}, Filter: map[string]any{"_id": "${id}"}, Update: map[string]any{"$set": map[string]any{"name": "${name}"}}}, "update", map[string]any{"id": int64(7), "name": "Ada"}, bson.M{"$set": bson.M{"name": "Ada"}}},
		{"delete", ServiceQueryConfig{Kind: "write", Collection: "items", Operation: "deleteOne", Params: []string{"id"}, Filter: map[string]any{"_id": "${id}"}}, "filter", map[string]any{"id": int64(7)}, bson.M{"_id": int64(7)}},
		{"find", ServiceQueryConfig{Kind: "read", Collection: "items", Operation: "find", Params: []string{"id"}, Filter: map[string]any{"_id": "${id}"}}, "filter", map[string]any{"id": int64(7)}, bson.M{"_id": int64(7)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			compiled, err := compileMongoQueries(map[string]ServiceQueryConfig{tc.name: tc.cfg}, 100)
			require.NoError(t, err)
			q := compiled[tc.name]
			var source any
			switch tc.template {
			case "document":
				source = q.document
			case "update":
				source = q.update
			default:
				source = q.filter
			}
			bound, err := bindMongoTemplate(source, q, tc.args)
			require.NoError(t, err)
			require.Equal(t, tc.want, bound)
		})
	}
}

func TestMongoSortPreservesOrderAndAcceptsNumericKinds(t *testing.T) {
	compiled, err := compileMongoQueries(map[string]ServiceQueryConfig{"ordered": {Kind: "read", Collection: "items", Operation: "find", Filter: map[string]any{}, Sort: []any{map[string]any{"a": int64(1)}, map[string]any{"b": float64(-1)}}}}, 10)
	require.NoError(t, err)
	require.Equal(t, bson.D{{Key: "a", Value: 1}, {Key: "b", Value: -1}}, compiled["ordered"].sort)
	_, err = compileMongoQueries(map[string]ServiceQueryConfig{"unordered": {Kind: "read", Collection: "items", Operation: "find", Filter: map[string]any{}, Sort: map[string]any{"a": 1, "b": -1}}}, 10)
	require.ErrorContains(t, err, "use a list of single-field documents")
}

func TestMongoTemplateBindingTypedAndSafe(t *testing.T) {
	cfg := ServiceQueryConfig{Kind: "read", Collection: "items", Operation: "find", Params: []string{"text", "count", "enabled", "empty", "nested"}, Filter: map[string]any{"$and": []any{map[string]any{"name": "${text}", "count": "${count}", "enabled": "${enabled}", "empty": "${empty}", "nested": "${nested}"}}}}
	compiled, err := compileMongoQueries(map[string]ServiceQueryConfig{"read": cfg}, 100)
	require.NoError(t, err)
	values := map[string]any{"text": "secret-value", "count": int64(4), "enabled": true, "empty": nil, "nested": map[string]any{"items": []any{1, "ok"}}}
	got, err := bindMongoTemplate(compiled["read"].filter, compiled["read"], values)
	require.NoError(t, err)
	doc := got.(bson.M)
	and := doc["$and"].(bson.A)[0].(bson.M)
	require.Equal(t, "secret-value", and["name"])
	require.Equal(t, int64(4), and["count"])
	require.Equal(t, true, and["enabled"])
	require.Nil(t, and["empty"])
	for _, bad := range []any{map[string]any{"$ne": nil}, map[string]any{"$where": "1"}, map[string]any{"a.b": 1}, map[string]any{"": 1}} {
		_, err = bindMongoTemplate(compiled["read"].filter, compiled["read"], map[string]any{"text": bad, "count": 1, "enabled": true, "empty": nil, "nested": nil})
		require.Error(t, err)
		require.NotContains(t, err.Error(), "secret-value")
	}
	_, err = bindMongoTemplate(compiled["read"].filter, compiled["read"], map[string]any{"text": "secret-value", "count": 1, "enabled": true, "empty": nil})
	require.Error(t, err)
	require.Contains(t, err.Error(), "nested")
	_, err = bindMongoTemplate(compiled["read"].filter, compiled["read"], map[string]any{"text": "secret-value", "count": 1, "enabled": true, "empty": nil, "nested": nil, "extra": 1})
	require.Error(t, err)
	require.NotContains(t, err.Error(), "secret-value")
	_, err = validateMongoParam(func() {}, "secret", 0)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "secret-value")
	deep := any("leaf")
	for i := 0; i < 10; i++ {
		deep = []any{deep}
	}
	_, err = validateMongoParam(deep, "secret", 0)
	require.Error(t, err)
}

func TestMongoResultConversion(t *testing.T) {
	id := bson.NewObjectID()
	value, err := convertMongoValue(bson.M{"id": id, "when": bson.DateTime(123), "decimal": mustDecimal(t, "12.5"), "binary": bson.Binary{Data: []byte("x")}, "nested": bson.A{int32(2)}})
	require.NoError(t, err)
	result := value.(map[string]any)
	require.Equal(t, id.Hex(), result["id"])
	require.Equal(t, "1970-01-01T00:00:00.123Z", result["when"])
	require.Equal(t, "12.5", result["decimal"])
	require.Equal(t, "eA==", result["binary"])
	require.Equal(t, []any{int32(2)}, result["nested"])
}

func TestMongoQueryDetectsMaxRowsOverflow(t *testing.T) {
	compiled, err := compileMongoQueries(map[string]ServiceQueryConfig{"all": {Kind: "read", Collection: "items", Operation: "find", Filter: map[string]any{}}}, 2)
	require.NoError(t, err)
	svc := &MongoService{collection: func(string) mongoCollection {
		return &fakeMongoCollection{docs: []bson.M{{"n": 1}, {"n": 2}, {"n": 3}}}
	}, queries: compiled, timeout: time.Second, maxRows: 2}
	_, err = svc.Query(context.Background(), "all", nil)
	require.ErrorContains(t, err, "exceeded maxRows")
}

func TestMongoServiceRejectsWrongQueryKindsAndUnknownNames(t *testing.T) {
	compiled, err := compileMongoQueries(map[string]ServiceQueryConfig{
		"write": {Kind: "write", Collection: "items", Operation: "insertOne", Document: map[string]any{"name": "x"}},
		"read":  {Kind: "read", Collection: "items", Operation: "find", Filter: map[string]any{}},
	}, 10)
	require.NoError(t, err)
	svc := &MongoService{queries: compiled, timeout: time.Second}

	_, err = svc.Query(context.Background(), "write", nil)
	require.EqualError(t, err, `MongoDB query "write" is not a read query`)
	require.NotContains(t, err.Error(), "parameter-value")
	_, err = svc.Exec(context.Background(), "read", nil)
	require.EqualError(t, err, `MongoDB query "read" is not a write query`)
	require.NotContains(t, err.Error(), "parameter-value")
	_, err = svc.Query(context.Background(), "missing", nil)
	require.EqualError(t, err, `unknown MongoDB query "missing"`)
	_, err = svc.Exec(context.Background(), "missing", nil)
	require.EqualError(t, err, `unknown MongoDB command "missing"`)
}

func TestMongoExecResultShapes(t *testing.T) {
	id := bson.NewObjectID()
	cases := []struct {
		name string
		cfg  ServiceQueryConfig
		coll *fakeMongoCollection
		want map[string]any
	}{
		{"insertOne", ServiceQueryConfig{Kind: "write", Collection: "items", Operation: "insertOne", Document: map[string]any{"name": "Ada"}}, &fakeMongoCollection{insertResult: &mongo.InsertOneResult{InsertedID: id}}, map[string]any{"insertedId": id.Hex()}},
		{"updateOne", ServiceQueryConfig{Kind: "write", Collection: "items", Operation: "updateOne", Filter: map[string]any{"id": 1}, Update: map[string]any{"$set": map[string]any{"name": "Ada"}}}, &fakeMongoCollection{updateResult: &mongo.UpdateResult{MatchedCount: 2, ModifiedCount: 1}}, map[string]any{"matchedCount": int64(2), "modifiedCount": int64(1), "upsertedCount": int64(0)}},
		{"deleteOne", ServiceQueryConfig{Kind: "write", Collection: "items", Operation: "deleteOne", Filter: map[string]any{"id": 1}}, &fakeMongoCollection{deleteResult: &mongo.DeleteResult{DeletedCount: 3}}, map[string]any{"deletedCount": int64(3)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			compiled, err := compileMongoQueries(map[string]ServiceQueryConfig{"write": tc.cfg}, 10)
			require.NoError(t, err)
			svc := &MongoService{collection: func(string) mongoCollection { return tc.coll }, queries: compiled, timeout: time.Second}
			got, err := svc.Exec(context.Background(), "write", nil)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			require.Equal(t, 1, tc.coll.writeCalls)
		})
	}
}

func TestMongoQueryPassesProjectionSortAndCapsLimit(t *testing.T) {
	compiled, err := compileMongoQueries(map[string]ServiceQueryConfig{"read": {
		Kind: "read", Collection: "items", Operation: "find", Filter: map[string]any{},
		Projection: map[string]any{"name": 1}, Sort: []any{map[string]any{"created": -1}}, Limit: 3,
	}}, 3)
	require.NoError(t, err)
	coll := &fakeMongoCollection{}
	svc := &MongoService{collection: func(string) mongoCollection { return coll }, queries: compiled, timeout: time.Second, maxRows: 3}
	_, err = svc.Query(context.Background(), "read", nil)
	require.NoError(t, err)
	require.Equal(t, 1, coll.findCalls)
	require.Equal(t, bson.M{}, coll.findFilter)
	require.Equal(t, bson.M{"name": 1}, coll.findOptions.Projection)
	require.Equal(t, bson.D{{Key: "created", Value: -1}}, coll.findOptions.Sort)
	require.NotNil(t, coll.findOptions.Limit)
	require.Equal(t, int64(3), *coll.findOptions.Limit)
}

func TestMongoQueryUsesMaxRowsPlusOneOnlyWithoutExplicitLimit(t *testing.T) {
	compiled, err := compileMongoQueries(map[string]ServiceQueryConfig{"read": {Kind: "read", Collection: "items", Operation: "find", Filter: map[string]any{}}}, 3)
	require.NoError(t, err)
	coll := &fakeMongoCollection{}
	svc := &MongoService{collection: func(string) mongoCollection { return coll }, queries: compiled, timeout: time.Second, maxRows: 3}
	_, err = svc.Query(context.Background(), "read", nil)
	require.NoError(t, err)
	require.Equal(t, int64(4), *coll.findOptions.Limit)
}

func TestMongoServiceErrorsDoNotExposeDriverValues(t *testing.T) {
	compiled, err := compileMongoQueries(map[string]ServiceQueryConfig{"update": {Kind: "write", Collection: "items", Operation: "updateOne", Filter: map[string]any{"id": 1}, Update: map[string]any{"$set": map[string]any{"value": 2}}}}, 10)
	require.NoError(t, err)
	coll := &fakeMongoCollection{updateErr: mongo.WriteException{WriteErrors: mongo.WriteErrors{{Code: 11000, Message: "duplicate key value { email: secret@example.test }"}}}}
	svc := &MongoService{collection: func(string) mongoCollection { return coll }, queries: compiled, timeout: time.Second}
	_, err = svc.Exec(context.Background(), "update", nil)
	require.Error(t, err)
	require.EqualError(t, err, `MongoDB updateOne "update": duplicate key`)
	require.NotContains(t, err.Error(), "secret@example.test")

	reads, err := compileMongoQueries(map[string]ServiceQueryConfig{"read": {Kind: "read", Collection: "items", Operation: "find", Filter: map[string]any{}}}, 10)
	require.NoError(t, err)
	coll = &fakeMongoCollection{findErr: fmt.Errorf("server returned indexed value secret@example.test")}
	svc = &MongoService{collection: func(string) mongoCollection { return coll }, queries: reads, timeout: time.Second, maxRows: 10}
	_, err = svc.Query(context.Background(), "read", nil)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "secret@example.test")
}

func TestMongoExecRejectsOperatorInjectionWithoutCallingCollection(t *testing.T) {
	compiled, err := compileMongoQueries(map[string]ServiceQueryConfig{"write": {
		Kind: "write", Collection: "items", Operation: "deleteOne", Params: []string{"filter"}, Filter: map[string]any{"value": "${filter}"},
	}}, 10)
	require.NoError(t, err)
	coll := &fakeMongoCollection{}
	svc := &MongoService{collection: func(string) mongoCollection { return coll }, queries: compiled, timeout: time.Second}
	_, err = svc.Exec(context.Background(), "write", map[string]any{"filter": map[string]any{"$ne": nil}})
	require.Error(t, err)
	require.NotContains(t, err.Error(), "$ne")
	require.Zero(t, coll.writeCalls)
}

func mustDecimal(t *testing.T, s string) bson.Decimal128 {
	t.Helper()
	d, err := bson.ParseDecimal128(s)
	require.NoError(t, err)
	return d
}
