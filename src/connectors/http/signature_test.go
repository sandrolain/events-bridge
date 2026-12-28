package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"github.com/sandrolain/events-bridge/src/message"
	"mime/multipart"
	"net/http"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/utils"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// Fixed HMAC-SHA256 vectors were generated with openssl dgst -sha256 -hmac.
const vectorTimestamp = "1700000000"

func TestSignatureVectors(t *testing.T) {
	cases := []struct{ scheme, secret, header, sig string }{
		{"standard", "whsec_" + base64.StdEncoding.EncodeToString([]byte("secret")), "webhook-signature", "v1,uyKhgR4dBF4EcDC5VykjZ7AJ0XCuXWsxsGAMdn1fYhk="},
		{"github", "secret", "x-hub-signature-256", "sha256=88aab3ede8d3adf94d26ab90d3bafd4a2083070c3bcce9c014ee04a443847c0b"},
		{"stripe", "secret", "stripe-signature", "t=" + vectorTimestamp + ",v1=47b1df0ab12338b2685470b0d2b37033add7c3b2bc8172f313e77413f1bb78c8"},
	}
	for _, tc := range cases {
		t.Run(tc.scheme, func(t *testing.T) {
			v, err := newSignatureVerifier(&SignatureConfig{Scheme: tc.scheme, Secrets: []string{tc.secret}, Tolerance: time.Minute})
			require.NoError(t, err)
			v.now = func() time.Time { return time.Unix(1700000000, 0) }
			req := signatureRequest(tc.scheme, tc.sig, "hello")
			require.Empty(t, v.verify(req))
			req.SetBodyString("tampered")
			require.NotEmpty(t, v.verify(req))
			req = signatureRequest(tc.scheme, tc.sig, "hello")
			wrong, _ := newSignatureVerifier(&SignatureConfig{Scheme: tc.scheme, Secrets: []string{func() string {
				if tc.scheme == "standard" {
					return "whsec_" + base64.StdEncoding.EncodeToString([]byte("wrong"))
				}
				return "wrong"
			}()}, Tolerance: time.Minute})
			wrong.now = v.now
			require.NotEmpty(t, wrong.verify(req))
		})
	}
}

func signatureRequest(scheme, sig, body string) *fasthttp.Request {
	r := fasthttp.AcquireRequest()
	r.SetBodyString(body)
	switch scheme {
	case "standard":
		r.Header.Set("webhook-id", "evt_1")
		r.Header.Set("webhook-timestamp", vectorTimestamp)
		r.Header.Set("webhook-signature", sig)
	case "github":
		r.Header.Set("x-hub-signature-256", sig)
	case "stripe":
		r.Header.Set("stripe-signature", sig)
	}
	return r
}

func TestStandardSignatureRejectsEmptyDecodedSecret(t *testing.T) {
	for _, secret := range []string{"whsec_", "whsec_ "} {
		_, err := newSignatureVerifier(&SignatureConfig{Scheme: "standard", Secrets: []string{secret}})
		require.Error(t, err)
	}
}

func TestSignatureTimestampAndHeaderFailures(t *testing.T) {
	v, _ := newSignatureVerifier(&SignatureConfig{Scheme: "stripe", Secrets: []string{"secret"}, Tolerance: time.Minute})
	v.now = func() time.Time { return time.Unix(1700000000, 0) }
	for _, ts := range []string{"1699990000", "1700010000", "999999999999999999999999"} {
		r := signatureRequest("stripe", "t="+ts+",v1=00", "hello")
		require.NotEmpty(t, v.verify(r))
		fasthttp.ReleaseRequest(r)
	}
	r := signatureRequest("stripe", "bad", "hello")
	require.NotEmpty(t, v.verify(r))
	fasthttp.ReleaseRequest(r)
	r = signatureRequest("stripe", "t=1700000000,v1=47b1df0ab12338b2685470b0d2b37033add7c3b2bc8172f313e77413f1bb78c8", "hello")
	require.Empty(t, v.verify(r))
	r.Header.Add("stripe-signature", "t=1700000000,v1=00")
	require.NotEmpty(t, v.verify(r))
	fasthttp.ReleaseRequest(r)
	r = signatureRequest("stripe", "t=1700000000,v1=00", "hello")
	r.Header.Del("stripe-signature")
	require.NotEmpty(t, v.verify(r))
	fasthttp.ReleaseRequest(r)
}

func TestSignatureSecretRotationAndUnsetEnv(t *testing.T) {
	v, err := newSignatureVerifier(&SignatureConfig{Scheme: "github", Secrets: []string{"bad", "secret"}})
	require.NoError(t, err)
	r := signatureRequest("github", "sha256=88aab3ede8d3adf94d26ab90d3bafd4a2083070c3bcce9c014ee04a443847c0b", "hello")
	require.Empty(t, v.verify(r))
	fasthttp.ReleaseRequest(r)
	t.Setenv("EB_TEST_WEBHOOK_SECRET", "")
	_, err = newSignatureVerifier(&SignatureConfig{Scheme: "github", Secrets: []string{"env:EB_TEST_WEBHOOK_SECRET"}})
	require.Error(t, err)
}

func TestStandardSignatureMultipleVersionsAndDuplicateHeaders(t *testing.T) {
	v, err := newSignatureVerifier(&SignatureConfig{Scheme: schemeStandard, Secrets: []string{"whsec_c2VjcmV0"}, Tolerance: time.Minute})
	require.NoError(t, err)
	v.now = func() time.Time { return time.Unix(1700000000, 0) }
	sig := "v2,ignored v1,AAAA v1,uyKhgR4dBF4EcDC5VykjZ7AJ0XCuXWsxsGAMdn1fYhk="
	r := signatureRequest(schemeStandard, sig, "hello")
	require.Empty(t, v.verify(r))
	fasthttp.ReleaseRequest(r)
	for _, header := range []string{"webhook-id", "webhook-timestamp"} {
		r = signatureRequest(schemeStandard, sig, "hello")
		r.Header.Add(header, "duplicate")
		require.NotEmpty(t, v.verify(r))
		fasthttp.ReleaseRequest(r)
	}
}

func TestSignatureTimestampExtremes(t *testing.T) {
	v, err := newSignatureVerifier(&SignatureConfig{Scheme: schemeStripe, Secrets: []string{"secret"}, Tolerance: time.Minute})
	require.NoError(t, err)
	v.now = func() time.Time { return time.Unix(1700000000, 0) }
	for _, ts := range []string{"9223372036854775807", "-9223372036854775808", "1700000061"} {
		r := signatureRequest(schemeStripe, "t="+ts+",v1=00", "hello")
		require.Equal(t, "invalid webhook timestamp", v.verify(r))
		fasthttp.ReleaseRequest(r)
	}
}

func TestSignatureConfigLoading(t *testing.T) {
	opts := map[string]any{"address": httpTestAddr, "signature": map[string]any{"scheme": "github", "secrets": []string{"secret"}}}
	var cfg SourceConfig
	require.NoError(t, utils.ParseConfig(opts, &cfg))
	require.Zero(t, cfg.Signature.Tolerance)
	v, err := newSignatureVerifier(cfg.Signature)
	require.NoError(t, err)
	require.Equal(t, 5*time.Minute, v.tolerance)
	opts["signature"].(map[string]any)["unexpected"] = true
	require.Error(t, utils.ParseConfig(opts, &SourceConfig{}))
}

func TestSignedHTTPSource(t *testing.T) {
	source := mustNewHTTPSource(t, map[string]any{"address": httpTestAddr, "acceptMultipartFiles": true, "requestHeaders": []string{"X-Hub-Signature-256"}, "maxBodyBytes": 1024, "signature": map[string]any{"scheme": "github", "secrets": []string{"secret"}}})
	stream, err := source.Produce(context.Background(), 1)
	require.NoError(t, err)
	defer source.Close()
	send := func(body []byte, contentType, signature string) <-chan int {
		done := make(chan int, 1)
		go func() {
			req, e := http.NewRequest(http.MethodPost, "http://"+source.listener.Addr().String()+"/", bytes.NewReader(body))
			if e != nil {
				done <- 0
				return
			}
			req.Header.Set("Content-Type", contentType)
			req.Header.Set("X-Hub-Signature-256", signature)
			resp, e := http.DefaultClient.Do(req)
			if e != nil {
				done <- 0
				return
			}
			defer resp.Body.Close()
			done <- resp.StatusCode
		}()
		return done
	}
	sign := func(body []byte) string {
		mac := hmac.New(sha256.New, []byte("secret"))
		_, _ = mac.Write(body)
		return "sha256=" + hex.EncodeToString(mac.Sum(nil))
	}
	require.Equal(t, http.StatusUnauthorized, <-send([]byte("hello"), "text/plain", "sha256=00"))
	select {
	case <-stream:
		t.Fatal("invalid signature delivered")
	default:
	}
	done := send([]byte("hello"), "text/plain", sign([]byte("hello")))
	select {
	case msg := <-stream:
		metadata, err := msg.GetMetadata()
		require.NoError(t, err)
		require.NotEmpty(t, metadata["x-hub-signature-256"])
		record, err := message.NewFailureRecord(msg, nil)
		require.NoError(t, err)
		clean, err := record.GetMetadata()
		require.NoError(t, err)
		require.NotContains(t, clean, "x-hub-signature-256")
		require.NoError(t, msg.GetOriginal().Ack(nil))
	case <-time.After(2 * time.Second):
		t.Fatal("no signed message")
	}
	require.Equal(t, http.StatusAccepted, <-done)
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	part, err := writer.CreateFormFile("file", "test.txt")
	require.NoError(t, err)
	_, err = part.Write([]byte("file content"))
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	done = send(buf.Bytes(), writer.FormDataContentType(), sign(buf.Bytes()))
	select {
	case msg := <-stream:
		files := msg.GetOriginal().(message.SourceFilesProvider).GetSourceFiles()
		require.Len(t, files, 1)
		require.Equal(t, "file content", string(files[0].Data))
		require.NoError(t, msg.GetOriginal().Ack(nil))
	case <-time.After(2 * time.Second):
		t.Fatal("no multipart message")
	}
	require.Equal(t, http.StatusAccepted, <-done)
	large := bytes.Repeat([]byte("x"), 1025)
	require.Equal(t, http.StatusRequestEntityTooLarge, <-send(large, "text/plain", sign(large)))
}

func TestSignatureConfigNullAndTolerance(t *testing.T) {
	for _, key := range []string{"signature", "SIGNATURE", "Signature"} {
		require.Error(t, utils.ParseConfig(map[string]any{"address": httpTestAddr, key: nil}, &SourceConfig{}))
		require.Error(t, utils.ParseConfig(map[string]any{"address": httpTestAddr, key: map[string]any{}}, &SourceConfig{}))
	}
	for _, tc := range []struct {
		value   string
		want    time.Duration
		invalid bool
	}{{"2m", 2 * time.Minute, false}, {"0s", 5 * time.Minute, false}, {"-1s", 0, true}} {
		cfg := &SourceConfig{}
		err := utils.ParseConfig(map[string]any{"address": httpTestAddr, "Signature": map[string]any{"scheme": "github", "secrets": []string{"secret"}, "Tolerance": tc.value}}, cfg)
		if tc.invalid {
			require.Error(t, err)
			continue
		}
		require.NoError(t, err)
		v, err := newSignatureVerifier(cfg.Signature)
		require.NoError(t, err)
		require.Equal(t, tc.want, v.tolerance)
	}
}

func TestSignatureRejectsAmbiguousIDAndEmptyDuplicateTimestamp(t *testing.T) {
	v, err := newSignatureVerifier(&SignatureConfig{Scheme: schemeStandard, Secrets: []string{"whsec_c2VjcmV0"}})
	require.NoError(t, err)
	v.now = func() time.Time { return time.Unix(1700000000, 0) }
	r := signatureRequest(schemeStandard, "", "hello")
	r.Header.Set("webhook-id", "evt.1")
	mac := hmac.New(sha256.New, []byte("secret"))
	_, _ = mac.Write([]byte("evt.1.1700000000.hello"))
	r.Header.Set("webhook-signature", "v1,"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	require.Equal(t, "invalid webhook-id", v.verify(r))
	fasthttp.ReleaseRequest(r)
	v, err = newSignatureVerifier(&SignatureConfig{Scheme: schemeStripe, Secrets: []string{"secret"}})
	require.NoError(t, err)
	v.now = func() time.Time { return time.Unix(1700000000, 0) }
	r = signatureRequest(schemeStripe, "t=,t=1700000000,v1=47b1df0ab12338b2685470b0d2b37033add7c3b2bc8172f313e77413f1bb78c8", "hello")
	require.Equal(t, "duplicate timestamp", v.verify(r))
	fasthttp.ReleaseRequest(r)
}
