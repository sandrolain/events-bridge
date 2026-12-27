package main

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoConversionAndReflectionValidationErrors(t *testing.T) {
	converted, err := convertMongoValue([]any{bson.M{"nested": bson.A{int32(2)}}, nil})
	require.NoError(t, err)
	require.Equal(t, []any{map[string]any{"nested": []any{int32(2)}}, nil}, converted)

	validated, err := validateMongoParamReflect(reflect.ValueOf(map[string]any{"safe": []any{1, "two"}}), "filter", 0)
	require.NoError(t, err)
	require.Equal(t, bson.M{"safe": bson.A{1, "two"}}, validated)
	if _, err := validateMongoParamReflect(reflect.ValueOf(map[string]any{"bad.key": 1}), "filter", 0); err == nil {
		t.Fatal("accepted an invalid reflected map key")
	}
	if _, err := validateMongoParamReflect(reflect.ValueOf(42), "filter", 0); err == nil {
		t.Fatal("accepted an unsupported reflected parameter")
	}
}

func TestMongoConstructorsRejectInvalidConfigWithoutConnecting(t *testing.T) {
	if _, err := NewService(struct{}{}); err == nil {
		t.Fatal("NewService accepted an unexpected config type")
	}
	if _, err := NewService(&ServiceConfig{}); err == nil {
		t.Fatal("NewService accepted missing connection settings")
	}
	if _, err := NewRunner(struct{}{}); err == nil {
		t.Fatal("NewRunner accepted an unexpected config type")
	}
	if _, err := NewRunner(&RunnerConfig{Database: "invalid.name", Collection: "items"}); err == nil {
		t.Fatal("NewRunner accepted an invalid database identifier")
	}
}
