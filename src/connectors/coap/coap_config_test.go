package main

import (
	"strings"
	"testing"

	"github.com/sandrolain/events-bridge/src/utils"
)

func TestDTLSCertificateConfigParsing(t *testing.T) {
	tests := []struct {
		name string
		base func() any
	}{
		{name: "source", base: func() any { return new(SourceConfig) }},
		{name: "runner", base: func() any { return new(CoAPRunnerConfig) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			valid := map[string]any{
				"protocol": "dtls",
				"address":  testDTLSAddr,
				"path":     "/x",
				"method":   "GET",
				"tls": map[string]any{
					"certFile": testCertFile,
					"keyFile":  testKeyFile,
				},
			}
			if err := utils.ParseConfig(valid, tt.base()); err != nil {
				t.Fatalf("expected TLS certificate config to parse: %v", err)
			}

			for _, field := range []string{"caCertFile", "enabled"} {
				t.Run("reject tls."+field, func(t *testing.T) {
					invalid := map[string]any{
						"protocol": "dtls",
						"address":  testDTLSAddr,
						"path":     "/x",
						"method":   "GET",
						"tls": map[string]any{
							"certFile": testCertFile,
							"keyFile":  testKeyFile,
							field:      "unsupported",
						},
					}
					if err := utils.ParseConfig(invalid, tt.base()); err == nil || !strings.Contains(err.Error(), field) {
						t.Fatalf("expected error naming tls.%s, got %v", field, err)
					}
				})
			}

			t.Run("reject tlsCertFile", func(t *testing.T) {
				invalid := map[string]any{
					"protocol":    "dtls",
					"address":     testDTLSAddr,
					"path":        "/x",
					"method":      "GET",
					"tlsCertFile": testCertFile,
				}
				if err := utils.ParseConfig(invalid, tt.base()); err == nil || !strings.Contains(err.Error(), "tlsCertFile") {
					t.Fatalf("expected error naming tlsCertFile, got %v", err)
				}
			})
		})
	}
}
