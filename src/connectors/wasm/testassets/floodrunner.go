//go:build ignore

package main

import (
	"os"
)

// floodrunner writes 300 MiB to stdout, in 64 KiB chunks, and exits when a write fails.
func main() {
	chunk := make([]byte, 64<<10)
	for i := 0; i < 300<<4; i++ {
		if _, err := os.Stdout.Write(chunk); err != nil {
			os.Exit(3)
		}
	}
}
