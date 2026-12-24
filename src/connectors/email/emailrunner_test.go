package main

import (
	"bufio"
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/workspace"
)

// fakeSMTP is a minimal plaintext SMTP server.
type fakeSMTP struct {
	mu       sync.Mutex
	rcpt     []string
	data     string
	rcptCode string
	dropQuit bool
}

func (f *fakeSMTP) start(t *testing.T) (string, int) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go f.serve(conn)
		}
	}()
	host, port, _ := net.SplitHostPort(listener.Addr().String())
	number, _ := strconv.Atoi(port)
	return host, number
}

func (f *fakeSMTP) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	reader := bufio.NewReader(conn)
	reply := func(line string) { _, _ = conn.Write([]byte(line + "\r\n")) }
	reply("220 fake")
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return
		}
		command := strings.ToUpper(line)
		switch {
		case strings.HasPrefix(command, "RCPT"):
			if f.rcptCode != "" {
				reply(f.rcptCode + " refused")
				continue
			}
			f.mu.Lock()
			f.rcpt = append(f.rcpt, strings.TrimSpace(line))
			f.mu.Unlock()
			reply("250 ok")
		case strings.HasPrefix(command, "DATA"):
			reply("354 go")
			var body strings.Builder
			for {
				part, err := reader.ReadString('\n')
				if err != nil {
					return
				}
				if part == ".\r\n" {
					break
				}
				body.WriteString(part)
			}
			f.mu.Lock()
			f.data = body.String()
			f.mu.Unlock()
			reply("250 queued")
		case strings.HasPrefix(command, "QUIT"):
			if !f.dropQuit {
				reply("221 bye")
			}
			return
		default:
			reply("250 ok")
		}
	}
}

func testConfig(host string, port int) *RunnerConfig {
	cfg := NewRunnerConfig().(*RunnerConfig)
	cfg.Host, cfg.Port, cfg.TLSMode, cfg.Timeout = host, port, tlsModeNone, 3*time.Second
	cfg.From, cfg.To, cfg.Subject = "bridge@example.com", []string{"ops@example.com"}, "Alert"
	return cfg
}

func process(t *testing.T, cfg *RunnerConfig, metadata map[string]string, w *workspace.Workspace) error {
	t.Helper()
	runner, err := NewRunner(cfg)
	if err != nil {
		t.Fatal(err)
	}
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("<b>hello</b>"), metadata))
	if w != nil {
		msg.SetWorkspace(w)
	}
	return runner.Process(context.Background(), message.NewRunnerInput(msg))
}

func TestSendWithMetadataRecipientAndSubject(t *testing.T) {
	server := &fakeSMTP{dropQuit: true}
	cfg := testConfig(server.start(t))
	cfg.ContentType = "text/html"
	cfg.ToFromMetadataKey, cfg.SubjectFromMetadataKey = "to", "subject"
	cfg.AllowedRecipients = []string{"@customer.example"}
	if err := process(t, cfg, map[string]string{"to": "Ann <ann@customer.example>", "subject": "Order 7"}, nil); err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if len(server.rcpt) != 1 || !strings.Contains(server.rcpt[0], "ann@customer.example") {
		t.Fatalf("recipients = %v", server.rcpt)
	}
	for _, want := range []string{"Subject: Order 7", "text/html", "<b>hello</b>"} {
		if !strings.Contains(server.data, want) {
			t.Errorf("message lacks %q:\n%s", want, server.data)
		}
	}
}

func TestSendAttachment(t *testing.T) {
	server := &fakeSMTP{}
	cfg := testConfig(server.start(t))
	cfg.Attachments = []string{"report.txt"}
	dir := t.TempDir()
	w, err := workspace.NewTemp(dir, workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(w.Dir(), "report.txt"), []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := process(t, cfg, nil, w); err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if !strings.Contains(server.data, `filename="report.txt"`) {
		t.Fatalf("attachment missing:\n%s", server.data)
	}
}

func TestRejectedMetadata(t *testing.T) {
	server := &fakeSMTP{}
	host, port := server.start(t)
	for name, metadata := range map[string]map[string]string{
		"other domain":     {"to": "a@evil.example"},
		"suffix domain":    {"to": "a@evilcustomer.example"},
		"one of two":       {"to": "a@customer.example, b@evil.example"},
		"look-alike":       {"to": "a@cu\u017ftomer.example"},
		"source routing":   {"to": "a%evil.example@customer.example"},
		"quoted at":        {"to": `"a@evil.example"@customer.example`},
		"injected header":  {"to": "a@customer.example\r\nBcc: b@evil.example"},
		"subject newlines": {"subject": "x\r\nBcc: b@evil.example"},
	} {
		cfg := testConfig(host, port)
		cfg.ToFromMetadataKey, cfg.SubjectFromMetadataKey = "to", "subject"
		cfg.AllowedRecipients = []string{"@customer.example"}
		if err := process(t, cfg, metadata, nil); !message.IsPermanent(err) {
			t.Errorf("%s: error = %v, want permanent", name, err)
		}
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.data != "" {
		t.Fatalf("a rejected message was sent:\n%s", server.data)
	}
}

func TestRecipientLimitAndMissingAttachment(t *testing.T) {
	server := &fakeSMTP{}
	cfg := testConfig(server.start(t))
	cfg.ToFromMetadataKey, cfg.AllowedRecipients, cfg.MaxRecipients = "to", []string{"@customer.example"}, 1
	err := process(t, cfg, map[string]string{"to": "a@customer.example, b@customer.example"}, nil)
	if !message.IsPermanent(err) {
		t.Errorf("too many recipients: %v", err)
	}
	cfg.Attachments = []string{"missing.txt"}
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{ReadPaths: []string{"."}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := process(t, cfg, nil, w); !message.IsPermanent(err) {
		t.Errorf("missing attachment: %v", err)
	}
}

func TestTransactionTimeoutGrowsWithTheMessage(t *testing.T) {
	runner := &EmailRunner{cfg: RunnerConfig{Timeout: time.Second}}
	if got := runner.transactionTimeout(10, 2*minBytesPerSecond); got != 8*time.Second {
		t.Fatalf("timeout = %s", got)
	}
}

func TestErrorClassification(t *testing.T) {
	for code, permanent := range map[string]bool{"550": true, "451": false} {
		server := &fakeSMTP{rcptCode: code}
		err := process(t, testConfig(server.start(t)), nil, nil)
		if err == nil || message.IsPermanent(err) != permanent {
			t.Errorf("%s: error = %v, permanent = %v", code, err, message.IsPermanent(err))
		}
	}
	err := process(t, testConfig("127.0.0.1", 1), nil, nil)
	if err == nil || message.IsPermanent(err) {
		t.Errorf("unreachable server: %v", err)
	}
}

func TestStartTLSIsMandatoryByDefault(t *testing.T) {
	server := &fakeSMTP{}
	cfg := testConfig(server.start(t))
	cfg.TLSMode = ""
	if err := process(t, cfg, nil, nil); err == nil {
		t.Fatal("sent without STARTTLS")
	}
}

func TestInvalidConfig(t *testing.T) {
	for name, change := range map[string]func(*RunnerConfig){
		"credentials without TLS": func(c *RunnerConfig) { c.Username, c.Password = "u", "p" },
		"password only":           func(c *RunnerConfig) { c.TLSMode, c.Password = "", "p" },
		"no recipient":            func(c *RunnerConfig) { c.To = nil },
		"no allow list":           func(c *RunnerConfig) { c.ToFromMetadataKey = "to" },
		"bad address":             func(c *RunnerConfig) { c.From = "nope" },
		"unresolved secret": func(c *RunnerConfig) {
			c.TLSMode, c.Username, c.Password = "", "u", "env:EB_TEST_MISSING_PASSWORD"
		},
	} {
		cfg := testConfig("localhost", 25)
		change(cfg)
		if _, err := NewRunner(cfg); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}
