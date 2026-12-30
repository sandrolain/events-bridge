package main

// DTLS helpers - provide DTLS server/client creation using go-coap/dtls and pion/dtls.
// Keep DTLS-specific dependencies isolated inside the coap connector package.

import (
	"crypto/tls"
	"fmt"
	"log/slog"

	piondtls "github.com/pion/dtls/v3"
	coapdtls "github.com/plgd-dev/go-coap/v3/dtls"
	coapmux "github.com/plgd-dev/go-coap/v3/mux"
	coapnet "github.com/plgd-dev/go-coap/v3/net"
	"github.com/plgd-dev/go-coap/v3/options"
	coapudpclient "github.com/plgd-dev/go-coap/v3/udp/client"
	"github.com/sandrolain/events-bridge/src/common/secrets"
)

// DTLS does not support other TLS fields, so this config accepts only certificate paths.
type DTLSCertConfig struct {
	CertFile string `mapstructure:"certFile"`
	KeyFile  string `mapstructure:"keyFile"`
}

// buildDTLSServer constructs a DTLS server (PSK or cert mode) and starts listening.
func buildDTLSServer(cfg *SourceConfig, router *coapmux.Router, logger *slog.Logger, recoverFault func(string), fault func(string, error)) (func(), <-chan struct{}, error) {
	// Accept only PSK or cert pair, and resolve PSK secret
	psk := cfg.PSK
	if psk != "" {
		resolvedPSK, err := secrets.Resolve(psk)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to resolve PSK secret: %w", err)
		}
		psk = resolvedPSK
	}

	dtlsConfig, err := buildDTLSConfig(cfg.PSKIdentity, psk, cfg.TLS.CertFile, cfg.TLS.KeyFile)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to build DTLS config: %w", err)
	}

	listener, err := coapnet.NewDTLSListener("udp", cfg.Address, dtlsConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to listen for CoAP DTLS: %w", err)
	}
	server := coapdtls.NewServer(options.WithMux(router), cfg.uploadLimit())
	done := make(chan struct{})
	go func() {
		defer recoverFault("CoAP DTLS server")
		defer close(done)
		if err := server.Serve(listener); err != nil {
			logger.Error("DTLS server error", "error", err)
			fault("CoAP DTLS server", err)
		}
	}()
	stop := func() {
		if err := listener.Close(); err != nil {
			logger.Warn("failed to close CoAP DTLS listener", "err", err)
		}
		server.Stop()
	}
	return stop, done, nil
}

// buildDTLSClientPSK creates a DTLS client using PSK authentication.
func buildDTLSClientPSK(identity, psk, address string) (*coapudpclient.Conn, error) {
	// Resolve PSK secret
	resolvedPSK, err := secrets.Resolve(psk)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve PSK: %w", err)
	}

	dtlsConfig := &piondtls.Config{ //nolint:staticcheck // options-based API not yet available for this pion/dtls version
		PSK: func(hint []byte) ([]byte, error) {
			return []byte(resolvedPSK), nil
		},
		PSKIdentityHint: []byte(identity),
		CipherSuites:    []piondtls.CipherSuiteID{piondtls.TLS_PSK_WITH_AES_128_GCM_SHA256},
	}

	conn, err := coapdtls.Dial(address, dtlsConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to dial DTLS PSK: %w", err)
	}
	return conn, nil
}

// buildDTLSClientCert creates a DTLS client using certificate authentication.
func buildDTLSClientCert(certFile, keyFile, address string) (*coapudpclient.Conn, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load certificate: %w", err)
	}

	dtlsConfig := &piondtls.Config{ //nolint:staticcheck // options-based API not yet available for this pion/dtls version
		Certificates: []tls.Certificate{cert},
	}

	conn, err := coapdtls.Dial(address, dtlsConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to dial DTLS cert: %w", err)
	}
	return conn, nil
}

// buildDTLSConfig creates a pion/dtls Config for server use (PSK or cert mode).
//
//nolint:staticcheck // options-based pion/dtls API not yet stable for this version
func buildDTLSConfig(pskIdentity, psk, certFile, keyFile string) (*piondtls.Config, error) { //nolint:staticcheck
	hasPSK := psk != "" && pskIdentity != ""
	hasCert := certFile != "" && keyFile != ""

	if hasPSK {
		return &piondtls.Config{ //nolint:staticcheck
			PSK: func(hint []byte) ([]byte, error) {
				return []byte(psk), nil
			},
			PSKIdentityHint: []byte(pskIdentity),
			CipherSuites:    []piondtls.CipherSuiteID{piondtls.TLS_PSK_WITH_AES_128_GCM_SHA256},
		}, nil
	}

	if hasCert {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("failed to load server certificate: %w", err)
		}
		return &piondtls.Config{ //nolint:staticcheck
			Certificates: []tls.Certificate{cert},
		}, nil
	}

	return nil, fmt.Errorf("neither PSK nor certificate provided for DTLS config")
}
