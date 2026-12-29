package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/textproto"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/utils"
	"go.opentelemetry.io/otel/trace"
)

type functionTestSource struct {
	*testutil.Adapter
	request   *message.HTTPRequest
	sensitive []string
}

func (s *functionTestSource) GetHTTPRequest() *message.HTTPRequest { return s.request }
func (s *functionTestSource) SensitiveMetadataKeys() []string      { return s.sensitive }

func shortFunctionRoot(t *testing.T) string {
	t.Helper()
	root, err := os.MkdirTemp("/tmp", "fn")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	return root
}

func functionTestRunner(t *testing.T, root string, options map[string]any) *FunctionRunner {
	t.Helper()
	if options == nil {
		options = map[string]any{}
	}
	options["name"] = "sample"
	options["source"] = map[string]any{"type": "git"}
	options["socketDir"] = root
	if _, ok := options["timeout"]; !ok {
		options["timeout"] = "500ms"
	}
	cfg := new(RunnerConfig)
	if err := utils.ParseConfig(options, cfg); err != nil {
		t.Fatal(err)
	}
	runner, err := NewRunner(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runner.Close() })
	return runner.(*FunctionRunner)
}

func functionSocket(t *testing.T, root string, handler http.HandlerFunc) {
	t.Helper()
	dir := filepath.Join(root, "sample", "v1")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", filepath.Join(dir, "f.sock"))
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second}
	go func() { _ = server.Serve(listener) }()
	if err := os.Symlink("v1/f.sock", filepath.Join(root, "sample", "active")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close(); _ = listener.Close() })
}

// rawFunctionSocket answers one call with the given bytes, so that no server rewrites the headers.
func rawFunctionSocket(t *testing.T, root, response string) {
	t.Helper()
	dir := filepath.Join(root, "sample", "v1")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", filepath.Join(dir, "f.sock"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("v1/f.sock", filepath.Join(root, "sample", "active")); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close() //nolint:errcheck // Test connection.
		request, err := http.ReadRequest(bufio.NewReader(conn))
		if err != nil {
			t.Error(err)
			return
		}
		_, _ = io.Copy(io.Discard, request.Body)
		if _, err := io.WriteString(conn, response); err != nil {
			t.Error(err)
		}
	}()
	t.Cleanup(func() { _ = listener.Close(); <-done })
}

func functionInput(data []byte, metadata map[string]string, id []byte) *message.RunnerInput {
	s := &functionTestSource{Adapter: testutil.NewAdapter(data, metadata)}
	s.ID = id
	return message.NewRunnerInput(message.NewRunnerMessage(s))
}

func assertInput(t *testing.T, input *message.RunnerInput, data string, metadata map[string]string) {
	t.Helper()
	gotMetadata, gotData, err := input.GetMetadataAndData()
	if err != nil {
		t.Fatal(err)
	}
	if string(gotData) != data || !reflect.DeepEqual(gotMetadata, metadata) {
		t.Fatalf("event data=%q metadata=%v, want %q %v", gotData, gotMetadata, data, metadata)
	}
}

func TestFunctionRunnerRequestAndMetadata(t *testing.T) {
	t.Run("request fields", func(t *testing.T) {
		root := shortFunctionRoot(t)
		body := []byte{0, 0xff, 1, 0x80}
		got := make(chan *http.Request, 1)
		gotBody := make(chan []byte, 1)
		functionSocket(t, root, func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			got <- r.Clone(context.Background())
			gotBody <- b
			w.WriteHeader(204)
		})
		source := &functionTestSource{Adapter: testutil.NewAdapter(body, nil), request: &message.HTTPRequest{Query: map[string][]string{"q": {"a b"}, "x": {"1", "2"}}}}
		source.ID = []byte("readable-id")
		ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled}))
		if err := functionTestRunner(t, root, nil).Process(ctx, message.NewRunnerInput(message.NewRunnerMessage(source))); err != nil {
			t.Fatal(err)
		}
		r := <-got
		if r.URL.RawQuery != "q=a+b&x=1&x=2" || r.Header.Get("Eb-Event-Id") != "readable-id" || r.Header.Get("Traceparent") == "" {
			t.Fatalf("request = %s headers=%v", r.URL, r.Header)
		}
		if !bytes.Equal(<-gotBody, body) {
			t.Fatal("binary request body changed")
		}
	})
	for _, tc := range []struct {
		name string
		id   []byte
		want string
	}{{"printable", []byte("abc"), "abc"}, {"binary", []byte{0, 0xff}, "00ff"}, {"space", []byte("a b"), "612062"}, {"long", bytes.Repeat([]byte{0xff}, 129), hex.EncodeToString(sha256Bytes(bytes.Repeat([]byte{0xff}, 129)))}, {"empty", nil, ""}} {
		t.Run("id "+tc.name, func(t *testing.T) {
			root := shortFunctionRoot(t)
			got := make(chan string, 1)
			functionSocket(t, root, func(w http.ResponseWriter, r *http.Request) { got <- r.Header.Get("Eb-Event-Id"); w.WriteHeader(204) })
			in := functionInput(nil, nil, tc.id)
			if err := functionTestRunner(t, root, nil).Process(context.Background(), in); err != nil {
				t.Fatal(err)
			}
			if v := <-got; v != tc.want {
				t.Fatalf("id=%q want %q", v, tc.want)
			}
		})
	}
	t.Run("metadata ASCII escapes round trip", func(t *testing.T) {
		root := shortFunctionRoot(t)
		got := make(chan string, 1)
		functionSocket(t, root, func(w http.ResponseWriter, r *http.Request) {
			v := r.Header.Get("Eb-Metadata")
			for _, c := range v {
				if c >= 0x7f {
					t.Errorf("non-ASCII header byte %x", c)
				}
			}
			got <- v
			w.WriteHeader(204)
		})
		want := map[string]string{"accent": "café", "ideogram": "東京", "emoji": "🌍"}
		in := functionInput(nil, want, []byte("id"))
		if err := functionTestRunner(t, root, nil).Process(context.Background(), in); err != nil {
			t.Fatal(err)
		}
		var decoded map[string]string
		if err := json.Unmarshal([]byte(<-got), &decoded); err != nil || !reflect.DeepEqual(decoded, want) {
			t.Fatalf("decoded=%v err=%v", decoded, err)
		}
	})
}

func sha256Bytes(data []byte) []byte { sum := sha256.Sum256(data); return sum[:] }

func TestFunctionRunnerCredentialsAndForwardMetadata(t *testing.T) {
	credentials := []string{"Authorization", "cookie", "X-API-Key", "Set-Cookie", "custom-secret"}
	cases := []struct {
		name  string
		allow []string
		want  map[string]string
	}{
		{"all", nil, map[string]string{"keep": "yes", "other": "two"}},
		{"none", []string{}, nil},
		{"selected", []string{"KEEP"}, map[string]string{"keep": "yes"}},
		{"credentials named", append([]string{"keep"}, credentials...), map[string]string{"keep": "yes"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := shortFunctionRoot(t)
			got := make(chan http.Header, 1)
			functionSocket(t, root, func(w http.ResponseWriter, r *http.Request) {
				got <- r.Header.Clone()
				w.WriteHeader(204)
			})
			metadata := map[string]string{"keep": "yes", "other": "two", "traceparent": "trace"}
			for _, key := range credentials {
				metadata[key] = "hidden-value"
			}
			source := &functionTestSource{Adapter: testutil.NewAdapter(nil, metadata), sensitive: []string{"Custom-Secret"}}
			options := map[string]any{}
			if tc.allow != nil {
				options["forwardMetadata"] = tc.allow
			}
			if err := functionTestRunner(t, root, options).Process(context.Background(), message.NewRunnerInput(message.NewRunnerMessage(source))); err != nil {
				t.Fatal(err)
			}
			header := <-got
			if sent := fmt.Sprint(header); strings.Contains(sent, "hidden-value") {
				t.Fatalf("credential sent: %s", sent)
			}
			var sent map[string]string
			if value := header.Get("Eb-Metadata"); value != "" {
				if err := json.Unmarshal([]byte(value), &sent); err != nil {
					t.Fatal(err)
				}
			}
			if !reflect.DeepEqual(sent, tc.want) {
				t.Fatalf("metadata=%v want %v", sent, tc.want)
			}
		})
	}
}

func TestFunctionRunnerMetadataLimit(t *testing.T) {
	for _, size := range []int{8184, 8185} {
		t.Run(fmt.Sprint(size+8), func(t *testing.T) {
			root := shortFunctionRoot(t)
			called := make(chan bool, 1)
			functionSocket(t, root, func(w http.ResponseWriter, r *http.Request) { called <- true; w.WriteHeader(204) })
			in := functionInput(nil, map[string]string{"k": strings.Repeat("x", size)}, []byte("id"))
			err := functionTestRunner(t, root, nil).Process(context.Background(), in)
			if size == 8184 {
				if err != nil {
					t.Fatal(err)
				}
				select {
				case <-called:
				case <-time.After(time.Second):
					t.Fatal("function not called")
				}
			} else {
				if err == nil || !message.IsPermanent(err) || !strings.Contains(err.Error(), "forwardMetadata") {
					t.Fatalf("error=%v", err)
				}
				select {
				case <-called:
					t.Fatal("function received oversized metadata")
				default:
				}
			}
		})
	}
}

func TestFunctionRunnerStatuses(t *testing.T) {
	for _, tc := range []struct {
		status  int
		outcome string
	}{{200, "ok"}, {204, "ok"}, {299, "ok"}, {302, "permanent"}, {400, "permanent"}, {404, "permanent"}, {408, "temporary"}, {429, "temporary"}, {500, "temporary"}, {503, "temporary"}} {
		t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
			root := shortFunctionRoot(t)
			functionSocket(t, root, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Eb-Metadata", `{"keep":"changed","added":"yes"}`)
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, "secret response body")
			})
			in := functionInput([]byte("original"), map[string]string{"keep": "value"}, []byte("id"))
			err := functionTestRunner(t, root, nil).Process(context.Background(), in)
			if in.GetResponse() != nil {
				t.Fatalf("unexpected reply: %#v", in.GetResponse())
			}
			if tc.outcome == "ok" {
				if err != nil {
					t.Fatal(err)
				}
				body := "secret response body"
				if tc.status == http.StatusNoContent {
					body = ""
				}
				assertInput(t, in, body, map[string]string{"keep": "changed", "added": "yes"})
				return
			}
			if err == nil || message.IsPermanent(err) != (tc.outcome == "permanent") || strings.Contains(err.Error(), "secret response body") {
				t.Fatalf("error=%v, want %s without the body", err, tc.outcome)
			}
			assertInput(t, in, "original", map[string]string{"keep": "value"})
		})
	}
}

func TestFunctionRunnerExplicitReply(t *testing.T) {
	for _, status := range []int{200, 404, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			root := shortFunctionRoot(t)
			rawFunctionSocket(t, root, fmt.Sprintf("HTTP/1.1 %d %s\r\n", status, http.StatusText(status))+
				"Eb-Reply: true\r\nEb-Other: drop\r\nX-Multi: one\r\nX-Multi: two\r\n"+
				"Connection: X-Secret, keep-alive\r\nX-Secret: drop\r\nKeep-Alive: drop\r\n"+
				"Date: yesterday\r\nContent-Length: 4\r\n\r\nbody")
			in := functionInput([]byte("unchanged"), map[string]string{"k": "v"}, []byte("id"))
			if err := functionTestRunner(t, root, nil).Process(context.Background(), in); err != nil {
				t.Fatal(err)
			}
			reply := in.GetResponse()
			if reply == nil || reply.StatusCode != status || string(reply.Body) != "body" {
				t.Fatalf("reply=%#v", reply)
			}
			want := map[string][]string{textproto.CanonicalMIMEHeaderKey("X-Multi"): {"one", "two"}}
			if !reflect.DeepEqual(reply.Headers, want) {
				t.Fatalf("reply headers=%v, want %v", reply.Headers, want)
			}
			assertInput(t, in, "unchanged", map[string]string{"k": "v"})
		})
	}
}

func TestFunctionRunnerResponseMetadata(t *testing.T) {
	for _, explicit := range []bool{false, true} {
		for _, header := range []string{`{"new":"café 東京 🌍"}`, `[]`, `null`, `{"n":1}`, `{"n":null}`, `not json`} {
			t.Run(fmt.Sprintf("explicit=%t/%s", explicit, header), func(t *testing.T) {
				root := shortFunctionRoot(t)
				functionSocket(t, root, func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Eb-Metadata", header)
					if explicit {
						w.Header().Set("Eb-Reply", "true")
					}
					w.WriteHeader(200)
					_, _ = io.WriteString(w, "reply")
				})
				in := functionInput([]byte("original"), map[string]string{"old": "value"}, []byte("id"))
				err := functionTestRunner(t, root, nil).Process(context.Background(), in)
				if strings.Contains(header, `"new"`) {
					if err != nil {
						t.Fatal(err)
					}
					data := "reply"
					if explicit {
						data = "original"
					}
					if (in.GetResponse() != nil) != explicit {
						t.Fatalf("reply=%#v", in.GetResponse())
					}
					assertInput(t, in, data, map[string]string{"old": "value", "new": "café 東京 🌍"})
					return
				}
				if err == nil || !message.IsPermanent(err) || in.GetResponse() != nil {
					t.Fatalf("error=%v reply=%#v", err, in.GetResponse())
				}
				assertInput(t, in, "original", map[string]string{"old": "value"})
			})
		}
	}
}

func TestFunctionRunnerWaitsForFunction(t *testing.T) {
	root := shortFunctionRoot(t)
	runner := functionTestRunner(t, root, map[string]any{"timeout": "220ms"})
	in := functionInput([]byte("original"), map[string]string{"k": "v"}, []byte("id"))
	start := time.Now()
	err := runner.Process(context.Background(), in)
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) || message.IsPermanent(err) || elapsed < 220*time.Millisecond {
		t.Fatalf("missing function error=%v duration=%s", err, elapsed)
	}
	assertInput(t, in, "original", map[string]string{"k": "v"})
	functionSocket(t, root, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) })
	if err := runner.Process(context.Background(), in); err != nil {
		t.Fatal(err)
	}
}

// idleSource never reports a revision, so the manager of a runner never calls the engine.
type idleSource struct{ closed *atomic.Int32 }

func (idleSource) Revision(ctx context.Context) (string, error) {
	<-ctx.Done()
	return "", ctx.Err()
}

func (idleSource) Snapshot(context.Context, string) (connectors.BuildSnapshot, error) {
	return connectors.BuildSnapshot{}, errors.New("idle source has no snapshot")
}

func (s idleSource) Close() error {
	if s.closed != nil {
		s.closed.Add(1)
	}
	return nil
}

// The managers of the runners in these tests use an engine that has nothing, never the real one.
func TestMain(m *testing.M) {
	openSource = func(connectors.BuildSourceConfig) (connectors.BuildSource, error) { return idleSource{}, nil }
	os.Exit(runWithEmptyEngine(m))
}

func runWithEmptyEngine(m *testing.M) int {
	directory, err := os.MkdirTemp("", "fn-docker-")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(directory) }()
	if err := os.WriteFile(filepath.Join(directory, "docker"), []byte("#!/bin/sh\n"), 0o700); err != nil { //nolint:gosec // the test CLI must be executable
		panic(err)
	}
	if err := os.Setenv("PATH", directory+string(os.PathListSeparator)+os.Getenv("PATH")); err != nil {
		panic(err)
	}
	return m.Run()
}

func runnerOptions(t *testing.T, root string, extra map[string]any) *RunnerConfig {
	t.Helper()
	options := map[string]any{"name": "sample", "source": map[string]any{"type": "git"}, "socketDir": root}
	for key, value := range extra {
		options[key] = value
	}
	cfg := new(RunnerConfig)
	if err := utils.ParseConfig(options, cfg); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func withSource(t *testing.T, open func(connectors.BuildSourceConfig) (connectors.BuildSource, error)) {
	t.Helper()
	previous := openSource
	openSource = open
	t.Cleanup(func() { openSource = previous })
}

func TestNewRunnerLocksTheFunctionName(t *testing.T) {
	root := shortFunctionRoot(t)
	closed := new(atomic.Int32)
	var opened connectors.BuildSourceConfig
	withSource(t, func(cfg connectors.BuildSourceConfig) (connectors.BuildSource, error) {
		opened = cfg
		return idleSource{closed: closed}, nil
	})
	first, err := NewRunner(runnerOptions(t, root, nil))
	if err != nil {
		t.Fatal(err)
	}
	path, ok := opened.Options["repositoryPath"].(string)
	if !ok || !strings.HasPrefix(path, filepath.Join(root, ".manager", "sample", "repository-")) {
		t.Fatalf("repositoryPath = %q", path)
	}
	info, err := os.Stat(filepath.Join(root, ".manager", "sample"))
	if err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("manager directory: %v, %v", info, err)
	}
	if _, err := NewRunner(runnerOptions(t, root, nil)); err == nil || !strings.Contains(err.Error(), `"sample"`) || !strings.Contains(err.Error(), "unique") {
		t.Fatalf("second runner error = %v", err)
	}
	for range 2 {
		if err := first.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if closed.Load() != 1 {
		t.Fatalf("source closed %d times", closed.Load())
	}
	second, err := NewRunner(runnerOptions(t, root, nil))
	if err != nil {
		t.Fatalf("lock not released by Close: %v", err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestNewRunnerFailureReleasesLock(t *testing.T) {
	root := shortFunctionRoot(t)
	withSource(t, func(connectors.BuildSourceConfig) (connectors.BuildSource, error) {
		return nil, errors.New("plugin not found")
	})
	if _, err := NewRunner(runnerOptions(t, root, nil)); err == nil {
		t.Fatal("NewRunner() succeeded without a source")
	}
	withSource(t, func(connectors.BuildSourceConfig) (connectors.BuildSource, error) { return idleSource{}, nil })
	runner, err := NewRunner(runnerOptions(t, root, nil))
	if err != nil {
		t.Fatalf("lock not released by a failed NewRunner: %v", err)
	}
	if err := runner.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestResolveEnv(t *testing.T) {
	t.Setenv("FUNCTION_TEST_SECRET", "resolved-value")
	configured := map[string]string{"A": "env:FUNCTION_TEST_SECRET", "B": "plain"}
	env, err := resolveEnv(configured)
	if err != nil || env["A"] != "resolved-value" || env["B"] != "plain" || configured["A"] != "env:FUNCTION_TEST_SECRET" {
		t.Fatalf("resolveEnv() = %v, %v; configured %v", env, err, configured)
	}
	if _, err := resolveEnv(map[string]string{"A": "file:relative"}); err == nil {
		t.Fatal("resolveEnv() accepted a relative secret file")
	}
}

func TestNestedSourceHasRepositoryPath(t *testing.T) {
	cfg := runnerOptions(t, shortFunctionRoot(t), map[string]any{
		"source": map[string]any{"type": "git", "options": map[string]any{"remoteUrl": "https://example.test/f.git", "branch": "main"}},
	})
	options := cfg.NestedPlugins()[0].Options
	if options["repositoryPath"] == nil || options["branch"] != "main" || cfg.Source.Options["repositoryPath"] != nil {
		t.Fatalf("nested options = %v, configured = %v", options, cfg.Source.Options)
	}
}
