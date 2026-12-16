//go:build ignore

package main

import (
	"log"
	"os"

	"github.com/sandrolain/events-bridge/sdk/evbf"
)

func main() {
	// Read from stdin
	_, _, err := evbf.ReadMessage(os.Stdin)
	if err != nil {
		log.Fatalf("decode error: %v", err)
	}

	// Infinite loop to trigger timeout
	for {
		// This will cause the WASM runtime to timeout
	}
}
