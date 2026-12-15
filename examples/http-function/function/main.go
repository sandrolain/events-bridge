package main

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"io"
	"os"
)

type envelope struct {
	Version int                 `json:"version"`
	Type    string              `json:"type"`
	Method  string              `json:"method,omitempty"`
	Path    string              `json:"path,omitempty"`
	Headers map[string][]string `json:"headers,omitempty"`
	Status  int                 `json:"status,omitempty"`
	BodyLen uint64              `json:"bodyLength"`
}

func main() {
	stdin := bufio.NewReader(os.Stdin)
	marker := make([]byte, 4)
	if _, err := io.ReadFull(stdin, marker); err != nil || string(marker) != "EBF2" {
		os.Exit(1)
	}
	var length [4]byte
	if _, err := io.ReadFull(stdin, length[:]); err != nil {
		os.Exit(1)
	}
	headerSize := binary.BigEndian.Uint32(length[:])
	if headerSize == 0 || headerSize > 1<<20 {
		os.Exit(1)
	}
	encoded := make([]byte, headerSize)
	if _, err := io.ReadFull(stdin, encoded); err != nil {
		os.Exit(1)
	}
	var request envelope
	if json.Unmarshal(encoded, &request) != nil || request.Version != 1 || request.Type != "request" || request.BodyLen > 10<<20 {
		os.Exit(1)
	}
	if _, err := io.CopyN(io.Discard, stdin, int64(request.BodyLen)); err != nil {
		os.Exit(1)
	}
	if _, err := stdin.Read(make([]byte, 1)); err != io.EOF {
		os.Exit(1)
	}
	body := []byte("Hello from the local function runner")
	response := envelope{Version: 1, Type: "response", Status: 200, BodyLen: uint64(len(body)), Headers: map[string][]string{"Content-Type": {"text/plain; charset=utf-8"}}}
	encoded, err := json.Marshal(response)
	if err != nil {
		os.Exit(1)
	}
	writer := bufio.NewWriter(os.NewFile(3, "events-bridge-response"))
	if _, err := writer.Write([]byte("EBF2")); err != nil {
		os.Exit(1)
	}
	binary.BigEndian.PutUint32(length[:], uint32(len(encoded)))
	if _, err := writer.Write(length[:]); err != nil {
		os.Exit(1)
	}
	if _, err := writer.Write(encoded); err != nil {
		os.Exit(1)
	}
	if _, err := writer.Write(body); err != nil || writer.Flush() != nil {
		os.Exit(1)
	}
}
