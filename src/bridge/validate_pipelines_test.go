package bridge

import (
	"strings"
	"testing"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/sandrolain/events-bridge/src/connectors"
)

func TestValidateLabelsErrorsByPipeline(t *testing.T) {
	cfg := &config.Config{Pipelines: []config.PipelineConfig{
		{Name: "orders", Source: connectors.SourceConfig{Type: "missing-orders"}},
		{Name: "invoices", Source: connectors.SourceConfig{Type: "missing-invoices"}},
	}}

	err := Validate(cfg)
	if err == nil {
		t.Fatal("expected validation errors")
	}
	for _, want := range []string{`pipeline "orders"`, `pipeline "invoices"`} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
}
