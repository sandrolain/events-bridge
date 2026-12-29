package invoke

import (
	"bytes"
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
	"syscall"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
)

const (
	maxResponseHeaderBytes = 64 << 10
	retryInterval          = 50 * time.Millisecond
)

// Config selects one function and bounds its calls.
type Config struct {
	SocketDir        string
	Name             string
	Timeout          time.Duration
	MaxResponseBytes int64
}

// Request is one event for the function. Metadata must be an ASCII header value.
type Request struct {
	EventID  string
	Metadata string
	Query    url.Values
	Trace    map[string]string
	Body     []byte
}

// Response is the answer of the function; the caller interprets its status.
type Response struct {
	Status int
	Header http.Header
	Body   []byte
}

// Client calls one function through its Unix socket. It is safe for concurrent use.
type Client struct {
	name             string
	timeout          time.Duration
	maxResponseBytes int64
	activePath       string
}

// New returns a client. It does not connect.
func New(config Config) *Client {
	return &Client{
		name:             config.Name,
		timeout:          config.Timeout,
		maxResponseBytes: config.MaxResponseBytes,
		activePath:       filepath.Join(config.SocketDir, config.Name, "active"),
	}
}

// Invoke waits for the function socket and sends the request once.
func (c *Client) Invoke(ctx context.Context, request Request) (Response, error) {
	if c.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.timeout)
		defer cancel()
	}

	endpoint := "http://function/"
	if len(request.Query) != 0 {
		endpoint += "?" + request.Query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(request.Body))
	if err != nil {
		return Response{}, fmt.Errorf("create function %q request: %w", c.name, err)
	}
	req.GetBody = nil
	// An empty body must remain present so Transport cannot replay it as a bodyless request.
	req.Body = io.NopCloser(bytes.NewReader(request.Body))
	if request.EventID != "" {
		req.Header.Set("Eb-Event-Id", request.EventID)
	}
	if request.Metadata != "" {
		req.Header.Set("Eb-Metadata", request.Metadata)
	}
	for key, value := range request.Trace {
		req.Header.Set(key, value)
	}
	// Connecting first keeps the reason of a failed connection, which Transport replaces with the
	// context error, and binds the request to one connection.
	conn, err := c.connect(ctx)
	if err != nil {
		return Response{}, err
	}
	defer conn.Close() //nolint:errcheck // Transport already closes the connection after the response.
	client := &http.Client{
		Transport: &http.Transport{
			DisableKeepAlives:      true,
			DisableCompression:     true,
			MaxResponseHeaderBytes: maxResponseHeaderBytes,
			DialContext:            func(context.Context, string, string) (net.Conn, error) { return conn, nil },
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		return Response{}, fmt.Errorf("invoke function %q: %w", c.name, err)
	}
	defer resp.Body.Close() //nolint:errcheck // Response body teardown is best effort.

	limit := c.maxResponseBytes
	if limit < 0 {
		limit = 0
	}
	var body []byte
	if limit == int64(^uint64(0)>>1) {
		body, err = io.ReadAll(resp.Body)
	} else {
		body, err = io.ReadAll(io.LimitReader(resp.Body, limit+1))
	}
	if err != nil {
		return Response{}, fmt.Errorf("read function %q response: %w", c.name, err)
	}
	if int64(len(body)) > limit {
		return Response{}, message.Permanent(fmt.Errorf("function %q response exceeds maxResponseBytes (%d)", c.name, limit))
	}
	return Response{Status: resp.StatusCode, Header: resp.Header.Clone(), Body: body}, nil
}

func (c *Client) connect(ctx context.Context) (net.Conn, error) {
	var lastErr error
	for {
		socketPath, retry, err := resolveSocketPath(c.activePath)
		if err == nil {
			var conn net.Conn
			if conn, err = connectSocket(ctx, socketPath); err == nil {
				return conn, nil
			}
			// Linux reports a full backlog of a Unix socket as EAGAIN.
			retry = errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EAGAIN)
		}
		if ctx.Err() == nil {
			lastErr = err
			if !retry {
				return nil, fmt.Errorf("connect to function %q: %w", c.name, err)
			}
		}

		timer := time.NewTimer(retryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, fmt.Errorf("connect to function %q: %w", c.name, errors.Join(lastErr, ctx.Err()))
		case <-timer.C:
		}
	}
}

func resolveSocketPath(activePath string) (string, bool, error) {
	linkTarget, err := os.Readlink(activePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", true, err
		}
		return "", false, fmt.Errorf("read active socket link: %w", err)
	}

	parts := strings.Split(linkTarget, "/")
	if len(parts) != 2 || parts[0] == "" || parts[0] == "." || parts[0] == ".." || parts[1] != "f.sock" {
		return "", false, fmt.Errorf("invalid active socket link target %q", linkTarget)
	}

	directory := filepath.Join(filepath.Dir(activePath), parts[0])
	info, err := os.Lstat(directory)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", true, err
		}
		return "", false, fmt.Errorf("inspect release directory: %w", err)
	}
	if !info.IsDir() {
		return "", false, errors.New("active socket release is not a directory")
	}
	return filepath.Join(directory, "f.sock"), false, nil
}
