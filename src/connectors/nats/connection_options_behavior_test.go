package main

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/common/tlsconfig"
)

func writeNATSTestClientCertificate(t *testing.T) (string, string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "events-bridge-test-client"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certPath, keyPath := filepath.Join(dir, "client.pem"), filepath.Join(dir, "client-key.pem")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certPath, keyPath
}

func TestNATSConnectionOptionsRejectInvalidAuthAndTLS(t *testing.T) {
	t.Run("valid source token and username authentication", func(t *testing.T) {
		for _, cfg := range []*SourceConfig{
			{Token: "test-token"},
			{Username: "test-user", Password: "test-password"},
		} {
			source := &NATSSource{cfg: cfg, slog: slog.Default()}
			if options, err := source.buildConnectionOptions(); err != nil || len(options) == 0 {
				t.Fatalf("source options = %d, %v; want configured auth options", len(options), err)
			}
		}
	})
	t.Run("valid runner token and username authentication", func(t *testing.T) {
		for _, cfg := range []*RunnerConfig{
			{Token: "test-token"},
			{Username: "test-user", Password: "test-password"},
		} {
			if options, err := buildRunnerConnectionOptions(cfg, slog.Default()); err != nil || len(options) == 0 {
				t.Fatalf("runner options = %d, %v; want configured auth options", len(options), err)
			}
		}
	})
	t.Run("source token secret", func(t *testing.T) {
		source := &NATSSource{cfg: &SourceConfig{Token: "file:/missing/nats-token"}, slog: slog.Default()}
		if _, err := source.buildConnectionOptions(); err == nil {
			t.Fatal("buildConnectionOptions accepted an unresolved token")
		}
	})
	t.Run("source TLS certificate", func(t *testing.T) {
		source := &NATSSource{cfg: &SourceConfig{TLS: &tlsconfig.Config{Enabled: true, CertFile: "/missing/cert.pem"}}, slog: slog.Default()}
		if _, err := source.buildConnectionOptions(); err == nil {
			t.Fatal("buildConnectionOptions accepted an incomplete client certificate")
		}
	})
	t.Run("runner NKey", func(t *testing.T) {
		if _, err := buildRunnerConnectionOptions(&RunnerConfig{NKeyFile: "/missing/nkey.seed"}, slog.Default()); err == nil {
			t.Fatal("buildRunnerConnectionOptions accepted a missing NKey")
		}
	})
	t.Run("runner password secret", func(t *testing.T) {
		if _, err := buildRunnerConnectionOptions(&RunnerConfig{Username: "user", Password: "file:/missing/nats-password"}, slog.Default()); err == nil {
			t.Fatal("buildRunnerConnectionOptions accepted an unresolved password")
		}
	})
	t.Run("generated client certificates", func(t *testing.T) {
		certPath, keyPath := writeNATSTestClientCertificate(t)
		source := &NATSSource{cfg: &SourceConfig{TLS: &tlsconfig.Config{Enabled: true, CertFile: certPath, KeyFile: keyPath}}, slog: slog.Default()}
		if _, err := source.buildConnectionOptions(); err != nil {
			t.Fatalf("source TLS options: %v", err)
		}
		if _, err := buildRunnerConnectionOptions(&RunnerConfig{TLS: &tlsconfig.Config{Enabled: true, CertFile: certPath, KeyFile: keyPath}}, slog.Default()); err != nil {
			t.Fatalf("runner TLS options: %v", err)
		}
	})
}
