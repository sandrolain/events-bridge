package invoke

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
)

const testFunction = "sample"

type testFunctionServer struct {
	root     string
	name     string
	listener net.Listener
	server   *http.Server
}

func newTestFunctionServer(t *testing.T, root, function, version string, handler http.Handler) *testFunctionServer {
	t.Helper()
	dir := filepath.Join(root, function, version)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", filepath.Join(dir, "f.sock"))
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
	})
	return &testFunctionServer{root: root, name: function, listener: listener, server: server}
}

func newTestRoot(t *testing.T) string {
	t.Helper()
	root, err := os.MkdirTemp("/tmp", "fn")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	return root
}

func setActive(t *testing.T, root, name, target string) {
	t.Helper()
	active := filepath.Join(root, name, "active")
	tmp := filepath.Join(root, name, fmt.Sprintf("active-%d", time.Now().UnixNano()))
	if err := os.Symlink(target, tmp); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, active); err != nil {
		_ = os.Remove(tmp)
		t.Fatal(err)
	}
}

func newTestClient(root string, options ...func(*Config)) *Client {
	config := Config{SocketDir: root, Name: testFunction, MaxResponseBytes: 1 << 20}
	for _, option := range options {
		option(&config)
	}
	return New(config)
}

func invokeOK(t *testing.T, client *Client, request Request) Response {
	t.Helper()
	response, err := client.Invoke(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	return response
}

func TestInvokeRequest(t *testing.T) {
	root := newTestRoot(t)
	got := make(chan *http.Request, 1)
	body := make(chan []byte, 1)
	newTestFunctionServer(t, root, testFunction, "v1", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		got <- r.Clone(context.Background())
		body <- data
		w.WriteHeader(http.StatusNoContent)
	}))
	setActive(t, root, testFunction, "v1/f.sock")

	requestBody := []byte{0, 0xff, 1, 0x80}
	response := invokeOK(t, newTestClient(root), Request{
		EventID: "event-7", Metadata: "kind=test", Query: url.Values{"a": {"x y"}, "z": {"1", "2"}},
		Trace: map[string]string{"Traceparent": "00-trace", "X-Trace-State": "state"}, Body: requestBody,
	})
	if response.Status != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", response.Status)
	}
	r := <-got
	if r.Method != http.MethodPost || r.URL.Path != "/" || r.URL.RawQuery != "a=x+y&z=1&z=2" {
		t.Fatalf("request line = %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
	}
	for key, want := range map[string]string{"Eb-Event-Id": "event-7", "Eb-Metadata": "kind=test", "Traceparent": "00-trace", "X-Trace-State": "state"} {
		if got := r.Header.Get(key); got != want {
			t.Errorf("header %s = %q, want %q", key, got, want)
		}
	}
	if r.Header.Get("Accept-Encoding") != "" {
		t.Errorf("Accept-Encoding = %q", r.Header.Get("Accept-Encoding"))
	}
	if got := <-body; string(got) != string(requestBody) {
		t.Fatalf("body = %v, want %v", got, requestBody)
	}

	newTestFunctionServer(t, root, "empty", "v1", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Eb-Event-Id") != "" || r.Header.Get("Eb-Metadata") != "" || r.Header.Get("X-Trace") != "" || r.URL.RawQuery != "" {
			t.Errorf("unexpected optional request fields: %#v", r)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	setActive(t, root, "empty", "v1/f.sock")
	if _, err := New(Config{SocketDir: root, Name: "empty"}).Invoke(context.Background(), Request{}); err != nil {
		t.Fatal(err)
	}
}

func TestInvokeResponseAndRedirect(t *testing.T) {
	root := newTestRoot(t)
	var redirected atomic.Int32
	newTestFunctionServer(t, root, testFunction, "v1", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			http.Redirect(w, r, "/next", http.StatusFound)
			return
		}
		redirected.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	setActive(t, root, testFunction, "v1/f.sock")
	response := invokeOK(t, newTestClient(root), Request{})
	if response.Status != http.StatusFound || response.Header.Get("Location") != "/next" || len(response.Body) != 0 {
		t.Fatalf("response = %#v", response)
	}
	if got := redirected.Load(); got != 0 {
		t.Fatalf("redirect target received %d requests", got)
	}

}

func TestInvokeResponseBodyAndHeaders(t *testing.T) {
	root := newTestRoot(t)
	newTestFunctionServer(t, root, testFunction, "v1", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Reply", "yes")
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, "answer")
	}))
	setActive(t, root, testFunction, "v1/f.sock")
	response := invokeOK(t, newTestClient(root), Request{})
	if response.Status != http.StatusAccepted || response.Header.Get("X-Reply") != "yes" || string(response.Body) != "answer" {
		t.Fatalf("response = %#v", response)
	}
}

func TestInvokeWaitsForFunctionAndDeadline(t *testing.T) {
	t.Run("appears", func(t *testing.T) {
		root := newTestRoot(t)
		newTestFunctionServer(t, root, testFunction, "v1", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }))
		go func() {
			time.Sleep(150 * time.Millisecond)
			atomicSetActive(root, testFunction, "v1/f.sock")
		}()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if _, err := newTestClient(root).Invoke(ctx, Request{}); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("never appears", func(t *testing.T) {
		root := newTestRoot(t)
		ctx, cancel := context.WithTimeout(context.Background(), 110*time.Millisecond)
		defer cancel()
		_, err := newTestClient(root).Invoke(ctx, Request{})
		if err == nil || !strings.Contains(err.Error(), testFunction) || !strings.Contains(err.Error(), "active") || !errors.Is(err, context.DeadlineExceeded) || message.IsPermanent(err) {
			t.Fatalf("error = %v", err)
		}
	})

	t.Run("socket process changes", func(t *testing.T) {
		root := newTestRoot(t)
		server := newTestFunctionServer(t, root, testFunction, "v1", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "ready") }))
		setActive(t, root, testFunction, "v1/f.sock")
		// A killed function leaves its socket file behind, and connections to it are refused.
		server.listener.(*net.UnixListener).SetUnlinkOnClose(false)
		_ = server.server.Close()
		// Close does not close a listener that Serve has not registered yet.
		_ = server.listener.Close()
		if _, err := os.Lstat(filepath.Join(root, testFunction, "v1", "f.sock")); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		newTestFunctionServer(t, root, testFunction, "replacement", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "replacement") }))
		go func() {
			time.Sleep(80 * time.Millisecond)
			atomicSetActive(root, testFunction, "replacement/f.sock")
		}()
		response, err := newTestClient(root).Invoke(ctx, Request{})
		if err != nil || string(response.Body) != "replacement" {
			t.Fatalf("response = %#v, error = %v", response, err)
		}
	})
}

func TestInvokeRejectsInvalidActiveLinks(t *testing.T) {
	cases := []struct {
		name   string
		target string
		setup  func(*testing.T, string)
	}{
		{name: "absolute", target: "/tmp/outside/f.sock"},
		{name: "parent", target: "../x/f.sock"},
		{name: "nested", target: "a/b/f.sock"},
		{name: "wrong filename", target: "id/other"},
		{name: "release symlink", target: "alias/f.sock", setup: func(t *testing.T, root string) {
			if err := os.Mkdir(filepath.Join(root, "other-release"), 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(filepath.Join(root, "other-release"), filepath.Join(root, testFunction, "alias")); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "socket symlink", target: "sample/f.sock", setup: func(t *testing.T, root string) {
			other := newTestFunctionServer(t, root, "other", "v1", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("other function received request") }))
			path := filepath.Join(root, testFunction, "sample", "f.sock")
			if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(other.listener.Addr().String(), path); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "regular file", target: "sample/f.sock", setup: func(t *testing.T, root string) {
			path := filepath.Join(root, testFunction, "sample", "f.sock")
			if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte("not a socket"), 0o600); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := newTestRoot(t)
			if err := os.MkdirAll(filepath.Join(root, testFunction), 0o750); err != nil {
				t.Fatal(err)
			}
			if tc.setup != nil {
				tc.setup(t, root)
			}
			setActive(t, root, testFunction, tc.target)
			_, err := newTestClient(root).Invoke(context.Background(), Request{})
			if err == nil {
				t.Fatal("expected immediate link error")
			}
			if errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("unexpected wait: %v", err)
			}
		})
	}
}

func TestInvokeConnectionCloseIsTemporaryAndNotRetried(t *testing.T) {
	for _, body := range [][]byte{nil, []byte("payload")} {
		t.Run(fmt.Sprintf("body-%t", len(body) != 0), func(t *testing.T) {
			root := newTestRoot(t)
			var received atomic.Int32
			newTestFunctionServer(t, root, testFunction, "v1", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				received.Add(1)
				hj, ok := w.(http.Hijacker)
				if ok {
					conn, _, _ := hj.Hijack()
					_ = conn.Close()
				}
			}))
			setActive(t, root, testFunction, "v1/f.sock")
			_, err := newTestClient(root).Invoke(context.Background(), Request{Body: body})
			if err == nil || message.IsPermanent(err) {
				t.Fatalf("error = %v", err)
			}
			if got := received.Load(); got != 1 {
				t.Fatalf("received %d requests, want 1", got)
			}
		})
	}
}

func TestInvokeDeadlinesAndCancellation(t *testing.T) {
	for _, phase := range []string{"header", "body"} {
		t.Run(phase, func(t *testing.T) {
			root := newTestRoot(t)
			newTestFunctionServer(t, root, testFunction, "v1", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if phase == "header" {
					conn, rw, err := w.(http.Hijacker).Hijack()
					if err != nil {
						return
					}
					_, _ = rw.WriteString("HTTP/1.1 200 OK\r\nX-Wait: ")
					_ = rw.Flush()
					select {
					case <-r.Context().Done():
					case <-time.After(300 * time.Millisecond):
					}
					_ = conn.Close()
					return
				}
				w.Header().Set("Content-Length", "100")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "partial")
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				<-r.Context().Done()
			}))
			setActive(t, root, testFunction, "v1/f.sock")
			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Millisecond)
			defer cancel()
			_, err := newTestClient(root).Invoke(ctx, Request{})
			if !errors.Is(err, context.DeadlineExceeded) || message.IsPermanent(err) {
				t.Fatalf("error = %v", err)
			}
		})
	}

	t.Run("canceled", func(t *testing.T) {
		root := newTestRoot(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := newTestClient(root).Invoke(ctx, Request{})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v", err)
		}
	})

	t.Run("shorter of context and client timeout", func(t *testing.T) {
		root := newTestRoot(t)
		ctx, cancel := context.WithTimeout(context.Background(), 70*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, err := newTestClient(root, func(c *Config) { c.Timeout = 300 * time.Millisecond }).Invoke(ctx, Request{})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("error = %v", err)
		}
		if elapsed := time.Since(start); elapsed > 220*time.Millisecond {
			t.Fatalf("used longer deadline: %s", elapsed)
		}

		ctx2, cancel2 := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel2()
		start = time.Now()
		_, err = newTestClient(root, func(c *Config) { c.Timeout = 70 * time.Millisecond }).Invoke(ctx2, Request{})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("error = %v", err)
		}
		if elapsed := time.Since(start); elapsed > 220*time.Millisecond {
			t.Fatalf("client timeout took %s", elapsed)
		}
	})
}

func TestInvokeResponseSizeLimits(t *testing.T) {
	for _, chunked := range []bool{false, true} {
		t.Run(fmt.Sprintf("chunked-%t", chunked), func(t *testing.T) {
			for _, size := range []int{4, 5} {
				t.Run(fmt.Sprintf("size-%d", size), func(t *testing.T) {
					root := newTestRoot(t)
					newTestFunctionServer(t, root, testFunction, "v1", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if chunked {
							w.Header().Set("Transfer-Encoding", "chunked")
						}
						_, _ = io.WriteString(w, strings.Repeat("x", size))
					}))
					setActive(t, root, testFunction, "v1/f.sock")
					response, err := newTestClient(root, func(c *Config) { c.MaxResponseBytes = 4 }).Invoke(context.Background(), Request{})
					if size == 4 && (err != nil || len(response.Body) != 4) {
						t.Fatalf("response=%#v error=%v", response, err)
					}
					if size == 5 && (err == nil || !message.IsPermanent(err)) {
						t.Fatalf("error = %v", err)
					}
				})
			}
		})
	}

	root := newTestRoot(t)
	newTestFunctionServer(t, root, testFunction, "v1", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Oversized", strings.Repeat("a", maxResponseHeaderBytes+1))
		w.WriteHeader(http.StatusOK)
	}))
	setActive(t, root, testFunction, "v1/f.sock")
	if _, err := newTestClient(root).Invoke(context.Background(), Request{}); err == nil {
		t.Fatal("expected oversized response header error")
	}
}

func TestInvokeConcurrentDuringActiveSwitches(t *testing.T) {
	root := newTestRoot(t)
	for _, version := range []string{"v1", "v2"} {
		value := version
		newTestFunctionServer(t, root, testFunction, version, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			_, _ = io.WriteString(w, value+":"+string(body))
		}))
	}
	setActive(t, root, testFunction, "v1/f.sock")
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
			}
			if activeTarget(root, testFunction) == "v1/f.sock" {
				atomicSetActive(root, testFunction, "v2/f.sock")
			} else {
				atomicSetActive(root, testFunction, "v1/f.sock")
			}
		}
	}()
	defer close(stop)

	var wait sync.WaitGroup
	errs := make(chan error, 200)
	for i := 0; i < 200; i++ {
		i := i
		wait.Add(1)
		go func() {
			defer wait.Done()
			payload := fmt.Sprintf("request-%03d", i)
			response, err := newTestClient(root).Invoke(context.Background(), Request{Body: []byte(payload)})
			if err != nil {
				errs <- err
				return
			}
			text := string(response.Body)
			if !strings.HasSuffix(text, ":"+payload) || (!strings.HasPrefix(text, "v1:") && !strings.HasPrefix(text, "v2:")) {
				errs <- fmt.Errorf("response %q does not match %q", text, payload)
			}
		}()
		if i%20 == 19 {
			wait.Wait()
		}
	}
	wait.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func activeTarget(root, name string) string {
	target, _ := os.Readlink(filepath.Join(root, name, "active"))
	return target
}

func atomicSetActive(root, name, target string) {
	tmp := filepath.Join(root, name, fmt.Sprintf("active-%d", time.Now().UnixNano()))
	if os.Symlink(target, tmp) == nil {
		_ = os.Rename(tmp, filepath.Join(root, name, "active"))
	}
}
