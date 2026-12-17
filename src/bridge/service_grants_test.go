package bridge

import (
	"context"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

type grantTestRunner struct {
	bindings map[string]connectors.ServiceBinding
}

func (*grantTestRunner) Process(context.Context, *message.RunnerInput) error { return nil }
func (*grantTestRunner) Close() error                                        { return nil }
func (r *grantTestRunner) ConfigureServices(bindings map[string]connectors.ServiceBinding) error {
	r.bindings = bindings
	return nil
}

type grantReaderService struct{}

func (*grantReaderService) Close() error { return nil }
func (*grantReaderService) Get(context.Context, string) ([]byte, bool, error) {
	return nil, false, nil
}

type grantWriterService struct{ grantReaderService }

func (*grantWriterService) Set(context.Context, string, []byte, time.Duration) error { return nil }
func (*grantWriterService) Delete(context.Context, string) error                     { return nil }

type grantTestQueryService struct{ grantReaderService }

func (*grantTestQueryService) Query(context.Context, string, map[string]any) ([]map[string]any, error) {
	return nil, nil
}

func configureTestGrant(service connectors.Service, operations ...string) (*grantTestRunner, error) {
	runner := &grantTestRunner{}
	bridge := &EventsBridge{services: map[string]connectors.Service{"test": service}}
	err := bridge.configureRunnerServices(3, runner, connectors.RunnerConfig{
		Type: "test-runner",
		Services: map[string]connectors.RunnerServiceGrant{
			"store": {Ref: "test", Operations: operations},
		},
	})
	return runner, err
}

func TestConfigureRunnerServicesRejectsSetOnReaderOnlyService(t *testing.T) {
	_, err := configureTestGrant(&grantReaderService{}, "set")
	if err == nil {
		t.Fatal("expected set grant to fail for reader-only service")
	}
	if got := err.Error(); got != `runner 3 service "store" does not support operation "set"` {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestConfigureRunnerServicesGetGrantStillWorks(t *testing.T) {
	runner, err := configureTestGrant(&grantReaderService{}, "get")
	if err != nil {
		t.Fatalf("configure get grant: %v", err)
	}
	binding := runner.bindings["store"]
	if !binding.Operations["get"] || binding.KeyValue == nil {
		t.Fatalf("get binding not populated: %#v", binding)
	}
	if binding.KeyValueWriter != nil || binding.Query != nil {
		t.Fatalf("ungranted capabilities exposed: %#v", binding)
	}
}

func TestConfigureRunnerServicesGrantsQuery(t *testing.T) {
	runner, err := configureTestGrant(&grantTestQueryService{}, "query")
	if err != nil {
		t.Fatalf("configure query grant: %v", err)
	}
	binding := runner.bindings["store"]
	if !binding.Operations["query"] || binding.Query == nil {
		t.Fatalf("query binding not populated: %#v", binding)
	}
	if binding.KeyValue != nil || binding.KeyValueWriter != nil {
		t.Fatalf("ungranted capabilities exposed: %#v", binding)
	}
}

func TestConfigureRunnerServicesDoesNotExposeUngrantedWriter(t *testing.T) {
	runner, err := configureTestGrant(&grantWriterService{}, "get")
	if err != nil {
		t.Fatalf("configure get grant: %v", err)
	}
	binding := runner.bindings["store"]
	if binding.KeyValueWriter != nil {
		t.Fatalf("ungranted writer exposed: %#v", binding)
	}
}

func TestConfigureRunnerServicesGrantsSetAndDelete(t *testing.T) {
	runner, err := configureTestGrant(&grantWriterService{}, "set", "delete")
	if err != nil {
		t.Fatalf("configure write grants: %v", err)
	}
	binding := runner.bindings["store"]
	if !binding.Operations["set"] || !binding.Operations["delete"] || binding.KeyValueWriter == nil {
		t.Fatalf("write binding not populated: %#v", binding)
	}
	if binding.KeyValue != nil || binding.Query != nil {
		t.Fatalf("ungranted capabilities exposed: %#v", binding)
	}
}

func TestConfigureRunnerServicesRejectsQueryWithoutQueryExecutor(t *testing.T) {
	_, err := configureTestGrant(&grantReaderService{}, "query")
	if err == nil {
		t.Fatal("expected query grant to fail without QueryExecutor")
	}
	if got := err.Error(); got != `runner 3 service "store" does not support operation "query"` {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestConfigureRunnerServicesRejectsUnknownOperation(t *testing.T) {
	_, err := configureTestGrant(&grantReaderService{}, "publish")
	if err == nil {
		t.Fatal("expected unknown operation to fail")
	}
	if got := err.Error(); got != `runner 3 service "store" does not support operation "publish"` {
		t.Fatalf("unexpected error: %v", err)
	}
}
