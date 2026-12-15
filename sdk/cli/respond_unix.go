//go:build !windows

package cli

import (
	"os"
)

const responseFD = 3

func respond(msg Message) error {
	out := os.NewFile(responseFD, "events-bridge-response")
	if out == nil {
		return errUnsupported
	}
	defer func() { _ = out.Close() }()
	return WriteMessage(out, msg)
}
