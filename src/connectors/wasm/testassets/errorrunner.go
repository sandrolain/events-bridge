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

	// Deliberately exit with error
	log.Fatal("intentional error for testing")
}
