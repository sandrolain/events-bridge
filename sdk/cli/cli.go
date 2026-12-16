// Package cli is the public SDK for programs run by the events-bridge CLI runner and source.
//
// Both sides use EVBF message frames (see package sdk/evbf), a compact binary encoding of metadata
// and data. The CLI runner writes one message frame to standard input and reads the result from
// file descriptor 3. A CLI source writes its messages to file descriptor 3 with Emit. Standard
// output and standard error are not part of the protocol: the runner logs them.
//
// Configure the runner and source with format "evbf" (the default).
package cli

import (
	"fmt"
	"io"
	"log/slog"
	"os"

	"github.com/sandrolain/events-bridge/sdk/evbf"
)

// Message is the event exchanged with the runner.
type Message struct {
	Metadata map[string]string
	Data     []byte
}

// ReadMessage reads the next message frame, typically from os.Stdin. It returns io.EOF when the
// input has no more messages.
func ReadMessage(r io.Reader) (Message, error) {
	metadata, data, err := evbf.ReadMessage(r)
	if err != nil {
		return Message{}, fmt.Errorf("read message: %w", err)
	}
	return Message{Metadata: metadata, Data: data}, nil
}

// WriteMessage writes one message frame to w.
func WriteMessage(w io.Writer, msg Message) error {
	if err := evbf.WriteMessage(w, msg.Metadata, msg.Data); err != nil {
		return fmt.Errorf("write message: %w", err)
	}
	return nil
}

// Respond writes the result of a runner invocation to file descriptor 3, where the runner reads it.
// Call it once per invocation. It fails on platforms without file descriptor 3.
func Respond(msg Message) error {
	return respond(msg)
}

// Emit writes one message to file descriptor 3 for a CLI source. Call it once per message, in order,
// and return from main to end the stream.
func Emit(msg Message) error {
	return respond(msg)
}

// Logger returns a text logger on standard error. Standard output and standard error are logged
// by the runner, so use them freely for diagnostics.
func Logger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, nil))
}
