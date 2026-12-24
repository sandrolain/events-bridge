package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/workspace"
)

const testToken = "123:secret-token_X"

func fakeAPI(t *testing.T, status int, body string, seen *[]string) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		content, _ := io.ReadAll(r.Body)
		*seen = append(*seen, r.URL.Path+"\n"+string(content))
		w.WriteHeader(status)
		_, _ = fmt.Fprint(w, body)
	}))
	t.Cleanup(server.Close)
	return server.URL
}

const okBody = `{"ok":true,"result":{"message_id":1}}`

func config(apiURL string) *RunnerConfig {
	cfg := NewRunnerConfig().(*RunnerConfig)
	cfg.Token, cfg.ChatID, cfg.APIURL = testToken, "42", apiURL
	return cfg
}

func process(t *testing.T, cfg *RunnerConfig, payload string, metadata map[string]string, w *workspace.Workspace) error {
	t.Helper()
	runner, err := NewRunner(cfg)
	if err != nil {
		t.Fatal(err)
	}
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte(payload), metadata))
	if w != nil {
		msg.SetWorkspace(w)
	}
	return runner.Process(context.Background(), message.NewRunnerInput(msg))
}

func TestSendMessage(t *testing.T) {
	var seen []string
	cfg := config(fakeAPI(t, 200, okBody, &seen))
	cfg.ParseMode, cfg.ChatIDFromMetadataKey, cfg.AllowedChatIDs = "HTML", "chat", []string{"99"}
	if err := process(t, cfg, "<b>hello</b>", map[string]string{"chat": "99"}, nil); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"/bot" + testToken + "/sendMessage", "99", "<b>hello</b>", "HTML"} {
		if len(seen) != 1 || !strings.Contains(seen[0], want) {
			t.Errorf("request lacks %q: %v", want, seen)
		}
	}
}

func TestSendDocument(t *testing.T) {
	var seen []string
	cfg := config(fakeAPI(t, 200, okBody, &seen))
	cfg.DocumentPath = "report.txt"
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{ReadPaths: []string{"."}, WritePaths: []string{"."}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(w.Dir(), "report.txt"), []byte("file-content"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := process(t, cfg, "caption", nil, w); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"/sendDocument", "report.txt", "file-content", "caption"} {
		if len(seen) != 1 || !strings.Contains(seen[0], want) {
			t.Errorf("request lacks %q", want)
		}
	}
}

func TestRejectedBeforeSending(t *testing.T) {
	var seen []string
	cfg := config(fakeAPI(t, 200, okBody, &seen))
	cfg.ChatIDFromMetadataKey, cfg.AllowedChatIDs = "chat", []string{"99"}
	for name, err := range map[string]error{
		"disallowed chat": process(t, cfg, "x", map[string]string{"chat": "7"}, nil),
		"long text":       process(t, cfg, strings.Repeat("é", 4097), nil, nil),
		"empty text":      process(t, cfg, "", nil, nil),
	} {
		if !message.IsPermanent(err) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if len(seen) != 0 {
		t.Fatalf("requests sent: %d", len(seen))
	}
	if err := process(t, cfg, strings.Repeat("é", 4096), nil, nil); err != nil {
		t.Fatalf("4096 characters rejected: %v", err)
	}
}

func TestErrorClassification(t *testing.T) {
	for status, permanent := range map[int]bool{400: true, 401: true, 403: true, 404: true, 429: false, 500: false} {
		var seen []string
		body := fmt.Sprintf(`{"ok":false,"error_code":%d,"description":"echo %s","parameters":{"retry_after":3}}`, status, testToken)
		err := process(t, config(fakeAPI(t, status, body, &seen)), "x", nil, nil)
		if err == nil || message.IsPermanent(err) != permanent {
			t.Errorf("%d: error = %v", status, err)
		}
		if err != nil && strings.Contains(err.Error(), testToken) {
			t.Errorf("%d: token in error: %v", status, err)
		}
	}
	err := process(t, config("http://127.0.0.1:1"), "x", nil, nil)
	if err == nil || message.IsPermanent(err) || strings.Contains(err.Error(), testToken) {
		t.Errorf("unreachable: %v", err)
	}
}

func TestRedirectIsNotFollowed(t *testing.T) {
	var seen []string
	target := fakeAPI(t, 200, okBody, &seen)
	redirect := httptest.NewServer(http.RedirectHandler(target, http.StatusTemporaryRedirect))
	defer redirect.Close()
	if err := process(t, config(redirect.URL), "x", nil, nil); err == nil || len(seen) != 0 {
		t.Fatalf("redirect followed: %v, %d requests", err, len(seen))
	}
}

func TestRefusedStatusAndErrorText(t *testing.T) {
	var seen []string
	for status, permanent := range map[int]bool{413: true, 307: true, 502: false} {
		body := "<html>/bot123%3Asecret-token_X/ " + strings.Repeat("x", 5000)
		err := process(t, config(fakeAPI(t, status, body, &seen)), "x", nil, nil)
		if err == nil || message.IsPermanent(err) != permanent {
			t.Errorf("%d: error = %v", status, err)
			continue
		}
		if strings.Contains(err.Error(), "secret-token_X") || len(err.Error()) > 600 {
			t.Errorf("%d: unsafe error text: %d bytes", status, len(err.Error()))
		}
	}
}

func TestMissingDocumentIsPermanent(t *testing.T) {
	var seen []string
	cfg := config(fakeAPI(t, 200, okBody, &seen))
	cfg.DocumentPath = "missing.txt"
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{ReadPaths: []string{"."}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := process(t, cfg, "x", nil, w); !message.IsPermanent(err) {
		t.Errorf("error = %v", err)
	}
}

func TestInvalidConfig(t *testing.T) {
	for name, change := range map[string]func(*RunnerConfig){
		"plain http":     func(c *RunnerConfig) { c.APIURL = "http://api.example.com" },
		"other scheme":   func(c *RunnerConfig) { c.APIURL = "ftp://localhost" },
		"no chat":        func(c *RunnerConfig) { c.ChatID = "" },
		"no allow list":  func(c *RunnerConfig) { c.ChatIDFromMetadataKey = "chat" },
		"missing secret": func(c *RunnerConfig) { c.Token = "env:EB_TEST_MISSING_TOKEN" },
		"path in token":  func(c *RunnerConfig) { c.Token = "1:a/../b" },
		"bad parse mode": func(c *RunnerConfig) { c.ParseMode = "Markdown" },
	} {
		cfg := config("https://api.telegram.org")
		change(cfg)
		if _, err := NewRunner(cfg); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}
