// Command server is the Go function of the example.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// Edit, commit and push to deploy a new version.
const version = "v1"

func handle(w http.ResponseWriter, r *http.Request) {
	// Eb-Metadata is a JSON object. For an HTTP event it has the method and path of the request.
	// The header is missing when an event has no metadata.
	var metadata map[string]string
	if header := r.Header.Get("Eb-Metadata"); header != "" {
		if err := json.Unmarshal([]byte(header), &metadata); err != nil {
			http.Error(w, "invalid Eb-Metadata", http.StatusBadRequest)
			return
		}
	}
	data, err := io.ReadAll(r.Body) // the event data
	if err != nil {
		http.Error(w, "cannot read the event", http.StatusInternalServerError)
		return
	}
	name := r.URL.Query().Get("name")
	if name == "" {
		name = "world"
	}
	// The answer becomes the new event data.
	_, err = fmt.Fprintf(w, "Hello %s from Go %s (%s %s). Data: %s\n",
		name, version, metadata["method"], metadata["path"], data)
	if err != nil {
		log.Print(err)
	}
}

func main() {
	listener, err := net.Listen("unix", os.Getenv("SOCKET"))
	if err != nil {
		log.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /{$}", handle)
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}

	// The process is PID 1, which ignores SIGTERM unless it handles it.
	stop, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer cancel()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-stop.Done()
		// Finishes the running requests.
		if err := server.Shutdown(context.Background()); err != nil {
			log.Print(err)
		}
	}()

	if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		log.Print(err)
		return
	}
	<-stopped
}
