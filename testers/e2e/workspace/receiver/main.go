package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type capture struct {
	Sequence uint64 `json:"sequence"`
	Scenario string `json:"scenario"`
	SHA256   string `json:"sha256"`
	Body     []byte `json:"body"`
}

type captureStore struct {
	mu       sync.RWMutex
	sequence uint64
	items    []capture
}

func (s *captureStore) add(scenario string, body []byte) capture {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sequence++
	sum := sha256.Sum256(body)
	item := capture{Sequence: s.sequence, Scenario: scenario, SHA256: hex.EncodeToString(sum[:]), Body: append([]byte(nil), body...)}
	s.items = append(s.items, item)
	return item
}

func (s *captureStore) list(scenario string) []capture {
	s.mu.RLock()
	defer s.mu.RUnlock()
	items := make([]capture, 0)
	for _, item := range s.items {
		if scenario == "" || item.Scenario == scenario {
			item.Body = append([]byte(nil), item.Body...)
			items = append(items, item)
		}
	}
	return items
}

func newHandler(store *captureStore, maxBodyBytes int64) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /capture", func(w http.ResponseWriter, r *http.Request) {
		scenario := r.Header.Get("X-E2E-Scenario")
		if scenario == "" {
			http.Error(w, "X-E2E-Scenario header is required", http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
		if err != nil {
			http.Error(w, "read request body", http.StatusBadRequest)
			return
		}
		if int64(len(body)) > maxBodyBytes {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		item := store.add(scenario, body)
		log.Printf("captured scenario=%s sequence=%d bytes=%d sha256=%s", item.Scenario, item.Sequence, len(item.Body), item.SHA256)
		w.WriteHeader(http.StatusAccepted)
	})
	mux.HandleFunc("GET /captures", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		items := store.list(r.URL.Query().Get("scenario"))
		if prefix := r.URL.Query().Get("prefix"); prefix != "" {
			items = store.listPrefix(prefix)
		}
		log.Printf("queried captures scenario=%s prefix=%s count=%d", r.URL.Query().Get("scenario"), r.URL.Query().Get("prefix"), len(items))
		if err := json.NewEncoder(w).Encode(items); err != nil {
			http.Error(w, "encode captures", http.StatusInternalServerError)
		}
	})
	return mux
}

func (s *captureStore) listPrefix(prefix string) []capture {
	s.mu.RLock()
	defer s.mu.RUnlock()
	items := make([]capture, 0)
	for _, item := range s.items {
		if strings.HasPrefix(item.Scenario, prefix) {
			item.Body = append([]byte(nil), item.Body...)
			items = append(items, item)
		}
	}
	return items
}

func main() {
	address := os.Getenv("EB_E2E_RECEIVER_ADDRESS")
	if address == "" {
		address = "127.0.0.1:8080"
	}
	maxBodyBytes := int64(16 << 20)
	if raw := os.Getenv("EB_E2E_RECEIVER_MAX_BODY_BYTES"); raw != "" {
		parsed, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || parsed <= 0 {
			log.Fatal("EB_E2E_RECEIVER_MAX_BODY_BYTES must be a positive integer")
		}
		maxBodyBytes = parsed
	}
	if maxBodyBytes == int64(^uint64(0)>>1) {
		log.Fatal(errors.New("receiver body limit is too large"))
	}
	server := &http.Server{Addr: address, Handler: newHandler(new(captureStore), maxBodyBytes), ReadHeaderTimeout: 5 * time.Second}
	fmt.Printf("receiver listening on %s\n", address)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
