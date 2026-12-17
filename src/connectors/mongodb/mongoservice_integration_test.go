//go:build integration

package main

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMongoServiceNamedOperationsIntegration(t *testing.T) {
	cfg := &ServiceConfig{URI: mongoURI, Database: testDatabase, ConnectTimeout: 30 * time.Second, Timeout: 10 * time.Second, MaxRows: 50, Queries: map[string]ServiceQueryConfig{
		"insert": {Kind: "write", Collection: testCollection, Operation: "insertOne", Params: []string{"name"}, Document: map[string]any{"name": "${name}"}},
		"find":   {Kind: "read", Collection: testCollection, Operation: "find", Params: []string{"name"}, Filter: map[string]any{"name": "${name}"}},
		"update": {Kind: "write", Collection: testCollection, Operation: "updateOne", Params: []string{"name", "value"}, Filter: map[string]any{"name": "${name}"}, Update: map[string]any{"$set": map[string]any{"value": "${value}"}}},
		"delete": {Kind: "write", Collection: testCollection, Operation: "deleteOne", Params: []string{"name"}, Filter: map[string]any{"name": "${name}"}},
		"unsafe": {Kind: "read", Collection: testCollection, Operation: "find", Params: []string{"filter"}, Filter: map[string]any{"name": "${filter}"}},
	}}
	svc, err := NewService(cfg)
	require.NoError(t, err)
	defer svc.Close()
	name := "service-integration-" + time.Now().Format("150405.000000000")
	_, err = svc.(interface {
		Exec(context.Context, string, map[string]any) (map[string]any, error)
	}).Exec(context.Background(), "insert", map[string]any{"name": name})
	require.NoError(t, err)
	rows, err := svc.(interface {
		Query(context.Context, string, map[string]any) ([]map[string]any, error)
	}).Query(context.Background(), "find", map[string]any{"name": name})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	_, err = svc.(interface {
		Exec(context.Context, string, map[string]any) (map[string]any, error)
	}).Exec(context.Background(), "update", map[string]any{"name": name, "value": 7})
	require.NoError(t, err)
	_, err = svc.(interface {
		Query(context.Context, string, map[string]any) ([]map[string]any, error)
	}).Query(context.Background(), "unsafe", map[string]any{"filter": map[string]any{"$ne": nil}})
	require.Error(t, err)
	_, err = svc.(interface {
		Exec(context.Context, string, map[string]any) (map[string]any, error)
	}).Exec(context.Background(), "delete", map[string]any{"name": name})
	require.NoError(t, err)
}
