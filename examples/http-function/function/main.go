// Command function is a Go function for the events-bridge function runner. It reads one EVBF
// request frame from standard input and writes the HTTP response as an EVBF frame on file descriptor 3.
package main

import (
	"os"

	"github.com/sandrolain/events-bridge/sdk/evbf"
)

func main() {
	request, err := evbf.ReadFrame(os.Stdin, evbf.Limits{})
	if err != nil || request.Envelope.Type != "request" {
		os.Exit(1)
	}
	response := evbf.Frame{
		Envelope: evbf.Envelope{
			Type:    "response",
			Status:  200,
			Headers: map[string][]string{"Content-Type": {"text/plain; charset=utf-8"}},
		},
		Body: []byte("Hello from the local function runner"),
	}
	if err := evbf.WriteFrame(os.NewFile(3, "events-bridge-response"), response, evbf.Limits{}); err != nil {
		os.Exit(1)
	}
}
