package main

import (
	"context"
	"testing"

	coapmessage "github.com/plgd-dev/go-coap/v3/message"
)

func TestCoAPContentTypeMapping(t *testing.T) {
	cases := []struct {
		input string
		want  coapmessage.MediaType
	}{
		{"", coapmessage.TextPlain}, {" TEXT/PLAIN; charset=utf-8 ", coapmessage.TextPlain},
		{"application/json", coapmessage.AppJSON}, {"text/json", coapmessage.AppJSON},
		{"application/problem+json", coapmessage.AppJSON}, {"application/senml+json", coapmessage.AppJSON},
		{"application/cbor", coapmessage.AppCBOR}, {"application/senml+cbor", coapmessage.AppCBOR},
		{"application/xml", coapmessage.AppXML}, {"text/xml", coapmessage.AppXML},
		{"application/link-format", coapmessage.AppLinkFormat}, {"application/octet-stream", coapmessage.AppOctets},
		{"application/unknown", coapmessage.TextPlain},
	}
	for _, tc := range cases {
		t.Run(tc.input, func(t *testing.T) {
			if got := coapTypeFromContentType(tc.input); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
	if got := coapTypeFromMetadata(map[string]string{"cOnTeNt-TyPe": "application/json"}); got != coapmessage.AppJSON {
		t.Fatalf("metadata mapping %v", got)
	}
	if got := coapTypeFromMetadata(map[string]string{"content-type": "application/cbor"}); got != coapmessage.AppCBOR {
		t.Fatalf("metadata mapping %v", got)
	}
}

func TestCoAPConfigValidationAndUnsupportedRequestMethod(t *testing.T) {
	if _, err := NewSource(map[string]any{}); err == nil {
		t.Fatal("source accepted wrong config type")
	}
	if _, err := NewRunner(map[string]any{}); err == nil {
		t.Fatal("runner accepted wrong config type")
	}
	client := &recordingCoAPClient{}
	if _, err := sendCoAPRequest(t.Context(), client, "DELETE", "/", coapmessage.TextPlain, nil); err == nil {
		t.Fatal("unsupported method accepted")
	}
	if client.calls != 0 {
		t.Fatalf("unsupported method called client %d times", client.calls)
	}
}

type recordingCoAPClient struct{ calls int }

func (c *recordingCoAPClient) Post(_ context.Context, _ string, _ coapmessage.MediaType, _ []byte) (*CoAPClientResponse, error) {
	c.calls++
	return nil, nil
}
func (c *recordingCoAPClient) Put(_ context.Context, _ string, _ coapmessage.MediaType, _ []byte) (*CoAPClientResponse, error) {
	c.calls++
	return nil, nil
}
func (c *recordingCoAPClient) Get(_ context.Context, _ string) (*CoAPClientResponse, error) {
	c.calls++
	return nil, nil
}
func (c *recordingCoAPClient) Close() error { return nil }
