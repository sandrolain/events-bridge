//go:build ignore

package main

import (
	"log"
	"os"

	"github.com/sandrolain/events-bridge/sdk/evbf"
)

func main() {
	_, data, err := evbf.ReadMessage(os.Stdin)
	if err != nil {
		log.Fatalf("decode error: %v", err)
	}

	// The input "loop" never returns, so the runner must stop it at the timeout.
	if string(data) == "loop" {
		for {
		}
	}

	out, err := evbf.EncodeMessage(map[string]string{"handled": "true"}, data)
	if err != nil {
		log.Fatalf("encode error: %v", err)
	}
	if _, err := os.Stdout.Write(out); err != nil {
		log.Fatalf("write error: %v", err)
	}
}
