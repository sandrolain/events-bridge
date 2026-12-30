//go:build ignore

package main

import (
	"log"
	"os"

	"github.com/sandrolain/events-bridge/sdk/evbf"
)

// writerunner writes the file named by the input data under the mount root and reports the outcome.
func main() {
	_, data, err := evbf.ReadMessage(os.Stdin)
	if err != nil {
		log.Fatalf("decode error: %v", err)
	}

	result := "ok"
	if err := os.WriteFile("/"+string(data), []byte("written by wasm"), 0o600); err != nil {
		result = "denied"
	}

	out, err := evbf.EncodeMessage(map[string]string{"write": result}, nil)
	if err != nil {
		log.Fatalf("encode error: %v", err)
	}
	if _, err := os.Stdout.Write(out); err != nil {
		log.Fatalf("write error: %v", err)
	}
}
