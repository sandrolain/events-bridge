package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/sandrolain/events-bridge/src/common/secrets"
	"github.com/valyala/fasthttp"
)

const maxWebhookSignatures = 32

const (
	schemeStandard     = "standard"
	schemeGitHub       = "github"
	schemeStripe       = "stripe"
	errSignatureHeader = "missing or duplicate signature header"
)

type SignatureConfig struct {
	Scheme    string        `mapstructure:"scheme" validate:"required,oneof=standard github stripe"`
	Secrets   []string      `mapstructure:"secrets" validate:"required,min=1"`
	Tolerance time.Duration `mapstructure:"tolerance" validate:"gte=0"`
}

// ValidateDecodedOptions rejects a present but null signature block, and credentials that are not enabled.
func (cfg *SourceConfig) ValidateDecodedOptions(opts map[string]any) error {
	for key, value := range opts {
		if strings.EqualFold(key, "signature") && (value == nil || cfg.Signature == nil) {
			return fmt.Errorf("signature configuration must not be null")
		}
	}
	// Without this check, a forgotten enabled: true would accept every request.
	if auth := cfg.Auth; !auth.Enabled && (auth.Type != "" || len(auth.Tokens) > 0 || auth.Username != "" || auth.Password != "") {
		return fmt.Errorf("auth is configured but not enabled: set auth.enabled to true, or remove auth")
	}
	return nil
}

type signatureVerifier struct {
	scheme    string
	secrets   [][]byte
	tolerance time.Duration
	header    string
	now       func() time.Time
}

func newSignatureVerifier(cfg *SignatureConfig) (*signatureVerifier, error) {
	if cfg == nil {
		return nil, nil
	}
	if cfg.Scheme != schemeStandard && cfg.Scheme != schemeGitHub && cfg.Scheme != schemeStripe {
		return nil, fmt.Errorf("scheme must be standard, github, or stripe")
	}
	if len(cfg.Secrets) == 0 {
		return nil, fmt.Errorf("at least one secret is required")
	}
	if cfg.Tolerance == 0 {
		cfg.Tolerance = 5 * time.Minute
	}
	if cfg.Tolerance < 0 {
		return nil, fmt.Errorf("tolerance must be positive")
	}
	v := &signatureVerifier{scheme: cfg.Scheme, tolerance: cfg.Tolerance, now: time.Now}
	switch cfg.Scheme {
	case schemeStandard:
		v.header = "webhook-signature"
	case schemeGitHub:
		v.header = "x-hub-signature-256"
	case schemeStripe:
		v.header = "stripe-signature"
	}
	for _, configured := range cfg.Secrets {
		resolved, err := secrets.Resolve(configured)
		if err != nil {
			return nil, fmt.Errorf("resolve configured signing secret: %w", err)
		}
		if resolved == "" {
			return nil, fmt.Errorf("configured signing secret is empty")
		}
		key := []byte(resolved)
		if cfg.Scheme == schemeStandard {
			encoded := strings.TrimPrefix(resolved, "whsec_")
			key, err = base64.StdEncoding.DecodeString(encoded)
			if err != nil {
				return nil, fmt.Errorf("standard signing secret is not valid base64")
			}
			if len(key) == 0 {
				return nil, fmt.Errorf("standard signing secret decodes to an empty key")
			}
		}
		v.secrets = append(v.secrets, key)
	}
	return v, nil
}

func (v *signatureVerifier) verify(req *fasthttp.Request) string {
	var payload string
	var signatures []string
	var reason string
	switch v.scheme {
	case schemeStandard:
		payload, signatures, reason = v.standardPayload(req)
	case schemeGitHub:
		payload, signatures, reason = v.githubPayload(req)
	case schemeStripe:
		payload, signatures, reason = v.stripePayload(req)
	}
	if reason != "" {
		return reason
	}
	if len(signatures) == 0 {
		return "missing signature value"
	}
	if len(signatures) > maxWebhookSignatures {
		signatures = signatures[:maxWebhookSignatures]
	}
	digests := make([][]byte, 0, len(v.secrets))
	for _, key := range v.secrets {
		mac := hmac.New(sha256.New, key)
		_, _ = mac.Write([]byte(payload))
		digests = append(digests, mac.Sum(nil))
	}
	for _, candidate := range signatures {
		var provided []byte
		var err error
		if v.scheme == schemeStandard {
			provided, err = base64.StdEncoding.DecodeString(candidate)
		} else {
			provided, err = hex.DecodeString(candidate)
		}
		if err != nil {
			continue
		}
		for _, digest := range digests {
			if hmac.Equal(provided, digest) {
				return ""
			}
		}
	}
	return "signature mismatch"
}

func signatureHeader(req *fasthttp.Request, name string) (string, bool) {

	var value string
	count := 0
	for k, val := range req.Header.All() {
		if strings.EqualFold(string(k), name) {
			count++
			value = string(val)
		}
	}
	return value, count == 1

}

func (v *signatureVerifier) standardPayload(req *fasthttp.Request) (string, []string, string) {
	get := func(name string) (string, bool) { return signatureHeader(req, name) }
	var payload string
	var signatures []string
	id, ok := get("webhook-id")
	if !ok || strings.TrimSpace(id) == "" {
		return "", nil, "missing or duplicate webhook-id"
	}
	if strings.Contains(id, ".") {
		return "", nil, "invalid webhook-id"
	}
	ts, ok := get("webhook-timestamp")
	if !ok {
		return "", nil, "missing or duplicate webhook-timestamp"
	}
	unix, err := strconv.ParseInt(ts, 10, 64)
	if err != nil || !v.validTimestamp(unix) {
		return "", nil, "invalid webhook timestamp"
	}
	sig, ok := get(v.header)
	if !ok {
		return "", nil, errSignatureHeader
	}
	for _, part := range strings.Fields(sig) {
		ver, val, found := strings.Cut(part, ",")
		if found && ver == "v1" {
			signatures = append(signatures, val)
		}
	}
	payload = id + "." + ts + "." + string(req.Body())
	return payload, signatures, ""
}

func (v *signatureVerifier) githubPayload(req *fasthttp.Request) (string, []string, string) {
	get := func(name string) (string, bool) { return signatureHeader(req, name) }
	var payload string
	var signatures []string
	sig, ok := get(v.header)
	if !ok {
		return "", nil, errSignatureHeader
	}
	version, value, found := strings.Cut(sig, "=")
	if !found || version != "sha256" {
		return "", nil, "malformed signature header"
	}
	signatures = []string{value}
	payload = string(req.Body())
	return payload, signatures, ""
}

func (v *signatureVerifier) stripePayload(req *fasthttp.Request) (string, []string, string) {
	get := func(name string) (string, bool) { return signatureHeader(req, name) }
	var payload string
	var signatures []string
	sig, ok := get(v.header)
	if !ok {
		return "", nil, errSignatureHeader
	}
	var timestamp string
	seenTimestamp := false
	for _, item := range strings.Split(sig, ",") {
		k, val, found := strings.Cut(strings.TrimSpace(item), "=")
		if !found {
			return "", nil, "malformed signature header"
		}
		switch k {
		case "t":
			if seenTimestamp {
				return "", nil, "duplicate timestamp"
			}
			seenTimestamp = true
			timestamp = val
		case "v1":
			signatures = append(signatures, val)
		}
	}
	unix, err := strconv.ParseInt(timestamp, 10, 64)
	if timestamp == "" || err != nil || !v.validTimestamp(unix) {
		return "", nil, "invalid webhook timestamp"
	}
	payload = timestamp + "." + string(req.Body())
	return payload, signatures, ""
}

func (v *signatureVerifier) validTimestamp(unix int64) bool {
	now := v.now()
	stamp := time.Unix(unix, 0)
	return !stamp.Before(now.Add(-v.tolerance)) && !stamp.After(now.Add(v.tolerance))
}
