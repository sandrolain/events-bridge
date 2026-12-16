//go:build !windows

package cli

import (
	"os"
	"sync"
)

const responseFD = 3

var (
	streamOnce sync.Once
	stream     *os.File
)

// streamFile returns file descriptor 3, shared by every Emit and Respond call in this process.
func streamFile() *os.File {
	streamOnce.Do(func() {
		stream = os.NewFile(responseFD, "events-bridge-response")
	})
	return stream
}

func respond(msg Message) error {
	out := streamFile()
	if out == nil {
		return errUnsupported
	}
	return WriteMessage(out, msg)
}
