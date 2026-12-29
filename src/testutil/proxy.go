package testutil

import (
	"net"
	"sync"
	"testing"
	"time"
)

// Proxy is a TCP proxy that simulates the outage of a server at a fixed address.
type Proxy struct {
	Address string
	target  string

	mu       sync.Mutex
	listener net.Listener
	conns    map[net.Conn]struct{}
	frozen   bool
	resumed  *sync.Cond
}

// NewProxy starts a proxy to target, a host:port address.
func NewProxy(t testing.TB, target string) *Proxy {
	t.Helper()
	p := &Proxy{Address: "127.0.0.1:0", target: target, conns: map[net.Conn]struct{}{}}
	p.resumed = sync.NewCond(&p.mu)
	p.Start(t)
	t.Cleanup(p.Stop)
	return p
}

// Start accepts connections again after Stop, at the same address.
func (p *Proxy) Start(t testing.TB) {
	t.Helper()
	var listener net.Listener
	var err error
	for range 50 { // the address can stay busy for a moment after Stop
		if listener, err = net.Listen("tcp", p.Address); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("start proxy: %v", err)
	}
	p.mu.Lock()
	p.listener, p.Address = listener, listener.Addr().String()
	p.mu.Unlock()
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			go p.serve(client)
		}
	}()
}

// Stop closes every connection and refuses new ones, like a stopped server.
func (p *Proxy) Stop() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.frozen = false
	p.resumed.Broadcast()
	if p.listener != nil {
		_ = p.listener.Close() //nolint:errcheck // Stop can run twice
	}
	for conn := range p.conns {
		_ = conn.Close() //nolint:errcheck // the peer may have closed it already
	}
	p.conns = map[net.Conn]struct{}{}
}

// Freeze keeps the connections open and accepts new ones, but transfers nothing until Resume.
func (p *Proxy) Freeze() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.frozen = true
}

// Resume ends Freeze.
func (p *Proxy) Resume() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.frozen = false
	p.resumed.Broadcast()
}

func (p *Proxy) serve(client net.Conn) {
	server, err := net.DialTimeout("tcp", p.target, 5*time.Second)
	if err != nil {
		_ = client.Close() //nolint:errcheck // nothing to report to
		return
	}
	p.mu.Lock()
	p.conns[client], p.conns[server] = struct{}{}, struct{}{}
	p.mu.Unlock()
	go p.copy(server, client)
	p.copy(client, server)
}

func (p *Proxy) copy(dst, src net.Conn) {
	buffer := make([]byte, 32<<10)
	for {
		n, err := src.Read(buffer)
		p.mu.Lock()
		for p.frozen {
			p.resumed.Wait()
		}
		p.mu.Unlock()
		if n > 0 {
			if _, writeErr := dst.Write(buffer[:n]); writeErr != nil {
				err = writeErr
			}
		}
		if err != nil {
			_ = dst.Close() //nolint:errcheck // both directions end together
			_ = src.Close() //nolint:errcheck // both directions end together
			return
		}
	}
}

// SilentServer accepts TCP connections and never answers.
func SilentServer(t testing.TB) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("start silent server: %v", err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	t.Cleanup(func() {
		_ = listener.Close() //nolint:errcheck // the test is over
		mu.Lock()
		defer mu.Unlock()
		for _, conn := range conns {
			_ = conn.Close() //nolint:errcheck // the peer may have closed it already
		}
	})
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
		}
	}()
	return listener.Addr().String()
}
