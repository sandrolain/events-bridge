// Package cli is the public SDK for programs run by the events-bridge CLI runner.
//
// The CLI runner writes one JSON message to standard input, with the "metadata" and "data" keys
// (data is base64), and reads the result from file descriptor 3 in the same shape. A CLI source
// writes its messages to file descriptor 3 with Emit. Standard output and standard error are not
// part of the protocol: the runner logs them.
//
// Configure the runner with format "json" (the default metadataKey and dataKey are "metadata" and "data").
package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
)

// MaxInputBytes bounds the message ReadMessage accepts from standard input.
const MaxInputBytes = 1 << 20

// Message is the event exchanged with the runner.
type Message struct {
	Metadata map[string]string `json:"metadata"`
	Data     []byte            `json:"data"`
}

// ReadMessage decodes one message, typically from os.Stdin.
func ReadMessage(r io.Reader) (Message, error) {
	var msg Message
	if err := json.NewDecoder(io.LimitReader(r, MaxInputBytes)).Decode(&msg); err != nil {
		return Message{}, fmt.Errorf("decode message: %w", err)
	}
	return msg, nil
}

// WriteMessage encodes one message as a single JSON line.
func WriteMessage(w io.Writer, msg Message) error {
	if err := json.NewEncoder(w).Encode(msg); err != nil {
		return fmt.Errorf("encode message: %w", err)
	}
	return nil
}

// Respond writes the result of a runner invocation to file descriptor 3, where the runner reads it.
// Call it once per invocation. It fails on platforms without file descriptor 3.
func Respond(msg Message) error {
	return respond(msg)
}

// Emit writes one message to file descriptor 3 for a CLI source. Call it once per message, in order,
// and return from main to end the stream. Messages are JSON values written one after another.
func Emit(msg Message) error {
	return respond(msg)
}

// Logger returns a text logger on standard error. Standard output and standard error are
// logged by the runner, so use them freely for diagnostics.
func Logger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, nil))
}

var errUnsupported = errors.New("the CLI runner response needs file descriptor 3, which this platform does not provide")
