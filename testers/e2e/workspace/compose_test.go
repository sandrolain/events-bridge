//go:build e2e

package workspacee2e

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	git "github.com/go-git/go-git/v5"
	gitconfig "github.com/go-git/go-git/v5/config"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	httpauth "github.com/go-git/go-git/v5/plumbing/transport/http"
)

//go:embed fixtures/**
var fixtureFiles embed.FS

const (
	fixtureUser     = "eb-e2e"
	fixturePassword = "events-bridge-e2e-local-only"
	fixtureEmail    = "events-bridge-e2e@example.invalid"
	giteaImage      = "gitea/gitea:1.24.6"
	dockerImage     = "alpine:3.24.4"
)

type capture struct {
	Sequence uint64 `json:"sequence"`
	Scenario string `json:"scenario"`
	SHA256   string `json:"sha256"`
	Body     []byte `json:"body"`
}

type expectedCapture struct {
	scenario string
	body     []byte
}

type uploadFile struct {
	name string
	body []byte
}

type e2eScenario struct {
	name             string
	body             []byte
	contentType      string
	headers          map[string]string
	files            []uploadFile
	runners          []map[string]any
	wantStatus       int
	wantCaptures     []expectedCapture
	wantError        string
	legacyRepository string
}

func TestWorkspaceComposeE2E(t *testing.T) {
	if os.Getenv("EVENTS_BRIDGE_WORKSPACE_E2E") != "1" {
		t.Skip("run through task test-e2e-workspace to enable the Docker Compose E2E suite")
	}

	root, err := repositoryRoot()
	if err != nil {
		t.Fatal(err)
	}
	composePath := filepath.Join(root, "localtest", "workspace-e2e", "compose.yaml")
	compose, err := exec.LookPath("docker")
	if err != nil {
		t.Fatalf("Docker CLI is required for the explicitly requested E2E suite: %v", err)
	}
	if err := requireCommand(compose, "compose", "version"); err != nil {
		t.Fatalf("Docker Compose prerequisite: %v", err)
	}
	if err := requireCommand(compose, "info"); err != nil {
		t.Fatalf("Docker daemon prerequisite: %v", err)
	}
	if err := requireCommand(compose, "image", "inspect", giteaImage); err != nil {
		t.Fatalf("required image %s is unavailable; pull it before rerunning: %v", giteaImage, err)
	}
	if err := requireCommand(compose, "image", "inspect", dockerImage); err != nil {
		t.Fatalf("required image %s is unavailable; pull it before rerunning: %v", dockerImage, err)
	}
	if err := os.MkdirAll(filepath.Join(root, "context", "tmp"), 0o700); err != nil {
		t.Fatal(err)
	}
	runDir, err := os.MkdirTemp(filepath.Join(root, "context", "tmp"), "workspace-e2e-")
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"bin/connectors", "logs", "configs", "workspaces", "fixtures", "tmp"} {
		if err := os.MkdirAll(filepath.Join(runDir, dir), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	project := fmt.Sprintf("eb-workspace-%d-%d", os.Getpid(), time.Now().UnixNano()%1_000_000_000)
	giteaPort, err := freeTCPPort()
	if err != nil {
		t.Fatal(err)
	}
	receiverPort, err := freeTCPPort()
	if err != nil {
		t.Fatal(err)
	}
	composeEnv := []string{
		"EB_E2E_GITEA_PORT=" + strconv.Itoa(giteaPort),
		"EB_E2E_RECEIVER_PORT=" + strconv.Itoa(receiverPort),
		"EB_E2E_RUNTIME_DIR=" + runDir,
	}
	composeEnvFile := filepath.Join(runDir, "compose.env")
	composeEnvContents := strings.Join(append([]string{"COMPOSE_PROJECT_NAME=" + project}, composeEnv...), "\n") + "\n"
	if err := os.WriteFile(composeEnvFile, []byte(composeEnvContents), 0o600); err != nil {
		t.Fatal(err)
	}
	composeArgs := []string{"compose", "--project-name", project, "--file", composePath}
	composeCall := func(ctx context.Context, args ...string) ([]byte, error) {
		allArgs := append(append([]string(nil), composeArgs...), args...)
		cmd := exec.CommandContext(ctx, compose, allArgs...)
		cmd.Dir = root
		cmd.Env = append(filteredEnvironment(), composeEnv...)
		return cmd.CombinedOutput()
	}
	composeStarted := false
	composeLogsPath := filepath.Join(runDir, "logs", "compose.log")
	defer func() {
		if composeStarted {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if output, err := composeCall(ctx, "logs", "--no-color"); err == nil {
				_ = os.WriteFile(composeLogsPath, output, 0o600)
			}
			if output, err := composeCall(ctx, "down", "--volumes", "--remove-orphans"); err != nil {
				t.Errorf("compose teardown failed for project %s: %v: %s (evidence: %s)", project, err, output, runDir)
			}
		}
	}()

	if output, err := composeCall(context.Background(), "config", "--quiet"); err != nil {
		t.Fatalf("docker compose config failed: %v: %s", err, output)
	}
	t.Logf("E2E project=%s evidence=%s", project, runDir)
	if output, err := buildArtifacts(root, runDir, composeImageArchitecture(compose)); err != nil {
		t.Fatalf("build E2E artifacts: %v: %s (evidence: %s)", err, output, runDir)
	}
	composeStarted = true
	if output, err := composeCall(context.Background(), "up", "--detach", "--wait", "--wait-timeout", "180"); err != nil {
		t.Fatalf("start Compose project %s: %v: %s (evidence: %s)", project, err, output, runDir)
	}

	giteaURL := fmt.Sprintf("http://127.0.0.1:%d", giteaPort)
	receiverURL := fmt.Sprintf("http://127.0.0.1:%d", receiverPort)
	if err := waitHTTP(context.Background(), giteaURL+"/api/v1/version", 180*time.Second); err != nil {
		t.Fatalf("Gitea readiness failed: %v (evidence: %s)", err, runDir)
	}
	if err := waitHTTP(context.Background(), receiverURL+"/healthz", 30*time.Second); err != nil {
		t.Fatalf("receiver readiness failed: %v (evidence: %s)", err, runDir)
	}
	if err := ensureGiteaUser(composeCall, giteaURL); err != nil {
		t.Fatalf("seed Gitea account: %v (evidence: %s)", err, runDir)
	}
	if err := ensureGiteaUser(composeCall, giteaURL); err != nil {
		t.Fatalf("repeat Gitea account seed: %v (evidence: %s)", err, runDir)
	}
	allowedRepo, refs, err := seedRepository(root, runDir, giteaURL, "events", false)
	if err != nil {
		t.Fatalf("seed allowed Gitea repository: %v (evidence: %s)", err, runDir)
	}
	excludedRepo, _, err := seedRepository(root, runDir, giteaURL, "excluded", true)
	if err != nil {
		t.Fatalf("seed excluded Gitea repository: %v (evidence: %s)", err, runDir)
	}
	secondAllowed, secondRefs, err := seedRepository(root, runDir, giteaURL, "events", false)
	if err != nil {
		t.Fatalf("repeat repository seed: %v (evidence: %s)", err, runDir)
	}
	if allowedRepo != secondAllowed || refs != secondRefs {
		t.Fatalf("second seed changed repository identity or commits: first=%s/%+v second=%s/%+v", allowedRepo, refs, secondAllowed, secondRefs)
	}
	if output, err := cloneProbe(root, runDir, allowedRepo); err != nil {
		t.Fatalf("host HTTP clone probe failed: %v: %s", err, output)
	}

	bridgePath := filepath.Join(runDir, "bin", "events-bridge")
	dockerWrapper, err := installDockerWrapper(runDir)
	if err != nil {
		t.Fatal(err)
	}
	mainBytes := fixture(t, "fixtures/expected/main.txt")
	featureBytes := fixture(t, "fixtures/expected/feature.txt")
	multipartBytes := fixture(t, "fixtures/expected/multipart.txt")
	executableBytes := bytes.TrimSuffix(fixture(t, "fixtures/expected/executable.txt"), []byte("\n"))
	handledBytes := bytes.TrimSuffix(fixture(t, "fixtures/expected/handled-error.txt"), []byte("\n"))
	mainRepoPath := filepath.Join(runDir, "fixtures", "events")

	baseRunners := func(source, refPath, dockerCommand string) []map[string]any {
		return []map[string]any{
			{"type": "git", "options": map[string]any{
				"referenceFrom": source, "repositoryPath": "git.repository", "refPath": refPath,
				"allowedRepositories": []string{allowedRepo}, "destination": ".", "overwrite": true,
				"maxBytes": 1 << 20, "username": fixtureUser, "password": fixturePassword,
			}},
			dockerRunner(dockerWrapper, []string{"sh", "-c", dockerCommand}, "2m"),
			httpRunner(receiverURL, "result.bin", "scenario"),
		}
	}

	scenarios := []e2eScenario{
		{
			name: "git-payload-main", body: gitPayload(allowedRepo, "main"), contentType: "application/json", wantStatus: http.StatusAccepted,
			runners:      baseRunners("payload", "git.commit", "test -f old.txt && test -f remove.txt && test ! -e new.txt && cat app.txt > result.bin"),
			wantCaptures: []expectedCapture{{"git-payload-main", mainBytes}},
		},
		{
			name: "git-metadata-feature", body: []byte("metadata-only"), contentType: "application/octet-stream",
			headers: map[string]string{"git.repository": allowedRepo, "git.commit": "feature"}, wantStatus: http.StatusAccepted,
			runners:      baseRunners("metadata", "git.commit", "test -f renamed.txt && test -f new.txt && test ! -e old.txt && test ! -e remove.txt && cat app.txt > result.bin"),
			wantCaptures: []expectedCapture{{"git-metadata-feature", featureBytes}},
		},
		{
			name: "git-payload-precedes-legacy-metadata", body: gitPayload(allowedRepo, "feature"), contentType: "application/json",
			headers: map[string]string{"git.repository": "events", "git.commit": refs.Main}, wantStatus: http.StatusAccepted,
			runners:          baseRunners("payload", "git.commit", "test -f renamed.txt && test -f new.txt && cat app.txt > result.bin"),
			wantCaptures:     []expectedCapture{{"git-payload-precedes-legacy-metadata", featureBytes}},
			legacyRepository: mainRepoPath,
		},
		{
			name: "git-repository-outside-allowlist", body: gitPayload(excludedRepo, "main"),
			contentType: "application/json", wantStatus: http.StatusInternalServerError, wantError: "is not allowed",
			runners: []map[string]any{
				{"type": "git", "options": map[string]any{
					"referenceFrom": "payload", "repositoryPath": "git.repository", "refPath": "git.commit",
					"allowedRepositories": []string{allowedRepo}, "destination": ".", "maxBytes": 1 << 20,
					"username": fixtureUser, "password": fixturePassword,
				}},
				dockerRunner(dockerWrapper, []string{"sh", "-c", "printf 'must-not-run' > result.bin"}, "2m"),
				httpRunner(receiverURL, "result.bin", "scenario"),
			},
		},
		{
			name: "multipart-docker-http", contentType: "multipart/form-data", wantStatus: http.StatusAccepted,
			files: []uploadFile{{"input.bin", fixture(t, "fixtures/multipart/input.bin")}, {"remove.txt", fixture(t, "fixtures/multipart/remove.txt")}},
			runners: []map[string]any{
				dockerRunner(dockerWrapper, []string{"sh", "-c", "mv input.bin renamed.bin && cat renamed.bin > result.bin && rm renamed.bin remove.txt && test ! -e remove.txt"}, "2m"),
				httpRunner(receiverURL, "result.bin", "scenario"),
			}, wantCaptures: []expectedCapture{{"multipart-docker-http", multipartBytes}},
		},
		{
			name: "git-overwrites-multipart-executable", contentType: "multipart/form-data", wantStatus: http.StatusAccepted,
			files:   []uploadFile{{"run.sh", []byte("not executable\n")}},
			headers: map[string]string{"git.repository": allowedRepo, "git.commit": "main"},
			runners: []map[string]any{
				{"type": "git", "options": map[string]any{
					"referenceFrom": "metadata", "repositoryPath": "git.repository", "refPath": "git.commit",
					"allowedRepositories": []string{allowedRepo}, "destination": ".", "overwrite": true,
					"maxBytes": 1 << 20, "username": fixtureUser, "password": fixturePassword,
				}},
				dockerRunner(dockerWrapper, []string{"./run.sh"}, "2m"),
				httpRunner(receiverURL, "report.bin", "scenario"),
			}, wantCaptures: []expectedCapture{{"git-overwrites-multipart-executable", executableBytes}},
		},
		{
			name: "docker-handled-error", body: []byte("event"), contentType: "application/octet-stream", wantStatus: http.StatusAccepted,
			runners: []map[string]any{
				dockerRunner(dockerWrapper, []string{"sh", "-c", "if test -e missing.txt; then cat missing.txt > result.bin; else printf 'handled-error' > result.bin; fi"}, "2m"),
				httpRunner(receiverURL, "result.bin", "scenario"),
			}, wantCaptures: []expectedCapture{{"docker-handled-error", handledBytes}},
		},
		{
			name: "docker-exit-nonzero", body: []byte("event"), contentType: "application/octet-stream", wantStatus: http.StatusInternalServerError,
			wantError: "exit status 7",
			runners: []map[string]any{
				dockerRunner(dockerWrapper, []string{"sh", "-c", "exit 7"}, "2m"),
				httpRunner(receiverURL, "result.bin", "scenario"),
			},
		},
		{
			name: "docker-timeout", body: []byte("event"), contentType: "application/octet-stream", wantStatus: http.StatusInternalServerError,
			wantError: "context deadline exceeded",
			runners: []map[string]any{
				dockerRunner(dockerWrapper, []string{"sh", "-c", "sleep 5"}, "500ms"),
				httpRunner(receiverURL, "result.bin", "scenario"),
			},
		},
		{
			name: "intermediate-post-before-error", body: []byte("event"), contentType: "application/octet-stream", wantStatus: http.StatusInternalServerError,
			wantError: "exit status 9",
			runners: []map[string]any{
				dockerRunner(dockerWrapper, []string{"sh", "-c", "printf 'first' > first.bin"}, "2m"),
				httpRunner(receiverURL, "first.bin", "intermediate"),
				dockerRunner(dockerWrapper, []string{"sh", "-c", "exit 9"}, "2m"),
				httpRunner(receiverURL, "result.bin", "final"),
			}, wantCaptures: []expectedCapture{{"intermediate-post-before-error-intermediate", []byte("first")}},
		},
	}

	results := make([]scenarioResult, 0, len(scenarios))
	for _, scenario := range scenarios {
		scenario := scenario
		t.Run(scenario.name, func(t *testing.T) {
			result := executeScenario(t, root, runDir, bridgePath, compose, dockerWrapper, receiverURL, scenario)
			results = append(results, result)
		})
	}
	if err := writeJSON(filepath.Join(runDir, "results.json"), results); err != nil {
		t.Errorf("write E2E evidence: %v", err)
	}
	t.Logf("E2E evidence and logs: %s", runDir)
}

type scenarioResult struct {
	Scenario         string    `json:"scenario"`
	ExpectedStatus   int       `json:"expectedStatus"`
	ObservedStatus   int       `json:"observedStatus"`
	ExpectedCaptures int       `json:"expectedCaptures"`
	ObservedCaptures []capture `json:"observedCaptures"`
	Error            string    `json:"error,omitempty"`
	BridgeLog        string    `json:"bridgeLog"`
	Containers       []string  `json:"containers"`
	WorkspaceEmpty   bool      `json:"workspaceEmpty"`
}

type gitRefs struct {
	Main    string `json:"main"`
	Feature string `json:"feature"`
}

func executeScenario(t *testing.T, root, runDir, bridgePath, docker, dockerWrapper, receiverURL string, scenario e2eScenario) scenarioResult {
	t.Helper()
	result := scenarioResult{Scenario: scenario.name, ExpectedStatus: scenario.wantStatus, ExpectedCaptures: len(scenario.wantCaptures)}
	config, sourcePort, err := scenarioConfig(runDir, receiverURL, dockerWrapper, scenario)
	if err != nil {
		t.Fatalf("generate config: %v", err)
	}
	configPath := filepath.Join(runDir, "configs", scenario.name+".json")
	if err := writeJSON(configPath, config); err != nil {
		t.Fatalf("write config: %v", err)
	}
	bridgeLog := filepath.Join(runDir, "logs", scenario.name+".log")
	result.BridgeLog = bridgeLog
	logFile, err := os.OpenFile(bridgeLog, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatalf("open bridge log: %v", err)
	}
	workspaceDir := filepath.Join(runDir, "workspaces", scenario.name)
	if err := os.MkdirAll(workspaceDir, 0o700); err != nil {
		t.Fatalf("create workspace parent: %v", err)
	}
	containerLogPath := filepath.Join(runDir, "docker-names.log")
	containerLogOffset := fileSize(containerLogPath)
	cmd := exec.Command(bridgePath)
	cmd.Dir = filepath.Dir(bridgePath)
	cmd.Env = append(filteredEnvironment(), "EB_CONFIG_FILE_PATH="+configPath, "TMPDIR="+filepath.Join(runDir, "tmp"),
		"EB_E2E_DOCKER_BIN="+docker, "EB_E2E_CONTAINER_LOG="+containerLogPath)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		t.Fatalf("start bridge: %v", err)
	}
	waitDone := make(chan error, 1)
	go func() { waitDone <- cmd.Wait() }()
	stopped := false
	t.Cleanup(func() {
		if !stopped {
			_ = stopProcess(cmd, waitDone, 10*time.Second)
			_ = logFile.Close()
		}
	})
	exited, waitErr := waitTCP(waitDone, sourcePort, 30*time.Second)
	if waitErr != nil {
		if !exited {
			_ = stopProcess(cmd, waitDone, 5*time.Second)
		}
		stopped = true
		_ = logFile.Close()
		result.Error = waitErr.Error()
		t.Fatalf("bridge did not become ready: %v (log: %s)", waitErr, bridgeLog)
	}

	body, contentType, err := requestBody(scenario)
	if err != nil {
		_ = stopProcess(cmd, waitDone, 5*time.Second)
		stopped = true
		_ = logFile.Close()
		t.Fatalf("build request body: %v", err)
	}
	request, err := http.NewRequest(http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d/events", sourcePort), bytes.NewReader(body))
	if err != nil {
		t.Fatalf("create source request: %v", err)
	}
	request.Header.Set("Content-Type", contentType)
	for key, value := range scenario.headers {
		request.Header.Set(key, value)
	}
	client := &http.Client{Timeout: 45 * time.Second}
	response, requestErr := client.Do(request)
	if requestErr != nil {
		result.Error = requestErr.Error()
	} else {
		result.ObservedStatus = response.StatusCode
		_, _ = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
	}
	stopErr := stopProcess(cmd, waitDone, 10*time.Second)
	stopped = true
	if closeErr := logFile.Close(); closeErr != nil {
		t.Errorf("close bridge log: %v", closeErr)
	}
	if stopErr != nil {
		result.Error = appendError(result.Error, "bridge shutdown failed: "+stopErr.Error())
	}
	if requestErr != nil {
		t.Errorf("send event: %v (log: %s)", requestErr, bridgeLog)
	}
	if stopErr != nil {
		t.Errorf("stop bridge: %v (log: %s)", stopErr, bridgeLog)
	}
	if result.ObservedStatus != scenario.wantStatus {
		result.Error = appendError(result.Error, fmt.Sprintf("source status = %d; want %d", result.ObservedStatus, scenario.wantStatus))
		t.Errorf("source status = %d; want %d (log: %s)", result.ObservedStatus, scenario.wantStatus, bridgeLog)
	}
	if scenario.wantError != "" {
		logBytes, err := os.ReadFile(bridgeLog)
		if err != nil {
			result.Error = appendError(result.Error, "read bridge error log: "+err.Error())
			t.Errorf("read bridge log: %v", err)
		} else if !strings.Contains(string(logBytes), scenario.wantError) {
			result.Error = appendError(result.Error, "bridge log missing expected product error: "+scenario.wantError)
			t.Errorf("bridge log does not contain expected error %q (log: %s)", scenario.wantError, bridgeLog)
		}
	}

	result.ObservedCaptures = fetchCaptures(t, receiverURL, scenario.name)
	if len(result.ObservedCaptures) != len(scenario.wantCaptures) {
		result.Error = appendError(result.Error, fmt.Sprintf("receiver captured %d requests; want %d", len(result.ObservedCaptures), len(scenario.wantCaptures)))
		t.Errorf("receiver captured %d requests; want %d: %+v", len(result.ObservedCaptures), len(scenario.wantCaptures), result.ObservedCaptures)
	}
	for i, expected := range scenario.wantCaptures {
		if i >= len(result.ObservedCaptures) {
			break
		}
		got := result.ObservedCaptures[i]
		if got.Scenario != expected.scenario || !bytes.Equal(got.Body, expected.body) {
			result.Error = appendError(result.Error, fmt.Sprintf("capture %d mismatch", i))
			t.Errorf("capture %d = scenario %q body %x; want scenario %q body %x", i, got.Scenario, got.Body, expected.scenario, expected.body)
		}
	}
	result.WorkspaceEmpty = emptyDirectory(workspaceDir)
	if !result.WorkspaceEmpty {
		result.Error = appendError(result.Error, "workspace still contains attempt data")
		t.Errorf("workspace path still contains attempt data: %s", workspaceDir)
	}
	result.Containers = containerNamesSince(containerLogPath, containerLogOffset)
	leaked, output, err := verifyAndRemoveContainers(docker, result.Containers)
	if err != nil {
		result.Error = appendError(result.Error, "runner container cleanup failed: "+err.Error())
		t.Errorf("remove runner containers created in this scenario: %v: %s", err, output)
	}
	if len(leaked) > 0 {
		result.Error = appendError(result.Error, fmt.Sprintf("runner containers remained: %v", leaked))
		t.Errorf("runner containers remained after the Docker command: %v", leaked)
	}
	return result
}

func appendError(current, next string) string {
	if current == "" {
		return next
	}
	return current + "; " + next
}

func scenarioConfig(runDir, receiverURL, dockerBinary string, scenario e2eScenario) (map[string]any, int, error) {
	sourcePort, err := freeTCPPort()
	if err != nil {
		return nil, 0, err
	}
	workspace := map[string]any{
		"tempDir":   filepath.Join(runDir, "workspaces", scenario.name),
		"readPaths": []string{"."}, "writePaths": []string{"."},
		"maxSnapshotBytes": 1 << 20, "maxReadBytes": 1 << 20, "maxWriteBytes": 1 << 20,
	}
	if scenario.legacyRepository != "" {
		workspace["repositories"] = map[string]string{"events": scenario.legacyRepository}
	}
	runners := make([]map[string]any, 0, len(scenario.runners))
	for _, runner := range scenario.runners {
		copyRunner := make(map[string]any, len(runner))
		for key, value := range runner {
			copyRunner[key] = value
		}
		if options, ok := copyRunner["options"].(map[string]any); ok {
			copyOptions := make(map[string]any, len(options))
			for key, value := range options {
				copyOptions[key] = value
			}
			if copyOptions["dockerBinary"] != nil {
				copyOptions["dockerBinary"] = dockerBinary
			}
			if _, ok := copyOptions["dockerBinary"]; ok || copyRunner["type"] == "docker" {
				copyOptions["dockerBinary"] = dockerBinary
			}
			if copyRunner["type"] == "http" {
				headers, _ := copyOptions["headers"].(map[string]string)
				scenarioHeaders := make(map[string]string, len(headers))
				for key, value := range headers {
					if value == "scenario" {
						value = scenario.name
					} else {
						value = scenario.name + "-" + value
					}
					scenarioHeaders[key] = value
				}
				copyOptions["headers"] = scenarioHeaders
			}
			copyRunner["options"] = copyOptions
		}
		runners = append(runners, copyRunner)
	}
	return map[string]any{
		"workspace": workspace,
		"source": map[string]any{"type": "http", "options": map[string]any{
			"address": fmt.Sprintf("127.0.0.1:%d", sourcePort), "method": "POST", "path": "/events",
			"acceptMultipartFiles": true, "maxBodySize": 1 << 20, "timeout": "30s",
		}},
		"runners": runners,
	}, sourcePort, nil
}

func dockerRunner(binary string, command []string, timeout string) map[string]any {
	return map[string]any{"type": "docker", "options": map[string]any{
		"image": dockerImage, "command": command, "dockerBinary": binary, "timeout": timeout, "workingDir": "/workspace",
	}}
}

func httpRunner(receiverURL, filePath, scenarioHeader string) map[string]any {
	return map[string]any{"type": "http", "options": map[string]any{
		"method": "POST", "url": receiverURL + "/capture", "filePath": filePath, "timeout": "15s",
		"headers": map[string]string{"X-E2E-Scenario": scenarioHeader},
	}}
}

func gitPayload(repository, ref string) []byte {
	data, _ := json.Marshal(map[string]any{"git": map[string]string{"repository": repository, "commit": ref}})
	return data
}

func requestBody(scenario e2eScenario) ([]byte, string, error) {
	if len(scenario.files) == 0 {
		return scenario.body, scenario.contentType, nil
	}
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	for _, file := range scenario.files {
		part, err := writer.CreateFormFile("files", file.name)
		if err != nil {
			return nil, "", err
		}
		if _, err := part.Write(file.body); err != nil {
			return nil, "", err
		}
	}
	if err := writer.Close(); err != nil {
		return nil, "", err
	}
	return body.Bytes(), writer.FormDataContentType(), nil
}

func fetchCaptures(t *testing.T, receiverURL, scenario string) []capture {
	t.Helper()
	requestURL := receiverURL + "/captures"
	response, err := http.Get(requestURL)
	if err != nil {
		t.Errorf("read receiver captures: %v", err)
		return nil
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Errorf("capture query status = %d; want 200", response.StatusCode)
		return nil
	}
	var items []capture
	if err := json.NewDecoder(response.Body).Decode(&items); err != nil {
		t.Errorf("decode receiver captures: %v", err)
	}
	filtered := make([]capture, 0, len(items))
	for _, item := range items {
		if strings.HasPrefix(item.Scenario, scenario) {
			filtered = append(filtered, item)
		}
	}
	return filtered
}

func buildArtifacts(root, runDir, architecture string) ([]byte, error) {
	if architecture == "" {
		return nil, errors.New("could not determine Docker daemon architecture")
	}
	if err := os.MkdirAll(filepath.Join(runDir, "bin", "connectors"), 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(runDir, "tmp"), 0o700); err != nil {
		return nil, err
	}
	goEnv := []string{"TMPDIR=" + filepath.Join(runDir, "tmp")}
	for _, output := range []struct {
		path string
		args []string
	}{
		{filepath.Join(runDir, "bin", "events-bridge"), []string{"build", "-o", filepath.Join(runDir, "bin", "events-bridge"), "./src"}},
		{filepath.Join(runDir, "bin", "connectors", "git.so"), []string{"build", "-buildmode=plugin", "-o", filepath.Join(runDir, "bin", "connectors", "git.so"), "./src/connectors/git"}},
		{filepath.Join(runDir, "bin", "connectors", "docker.so"), []string{"build", "-buildmode=plugin", "-o", filepath.Join(runDir, "bin", "connectors", "docker.so"), "./src/connectors/docker"}},
		{filepath.Join(runDir, "bin", "connectors", "http.so"), []string{"build", "-buildmode=plugin", "-o", filepath.Join(runDir, "bin", "connectors", "http.so"), "./src/connectors/http"}},
	} {
		cmd := exec.Command("go", output.args...)
		cmd.Dir = root
		cmd.Env = append(os.Environ(), goEnv...)
		combined, err := cmd.CombinedOutput()
		if err != nil {
			return combined, fmt.Errorf("%s: %w", strings.Join(output.args, " "), err)
		}
	}
	cmd := exec.Command("go", "build", "-o", filepath.Join(runDir, "receiver"), "./testers/e2e/workspace/receiver")
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "TMPDIR="+filepath.Join(runDir, "tmp"), "GOOS=linux", "GOARCH="+architecture, "CGO_ENABLED=0")
	output, err := cmd.CombinedOutput()
	if err != nil {
		return output, fmt.Errorf("build Linux receiver: %w", err)
	}
	if err := os.Chmod(filepath.Join(runDir, "receiver"), 0o755); err != nil {
		return output, err
	}
	return nil, nil
}

func composeImageArchitecture(docker string) string {
	output, err := exec.Command(docker, "info", "--format", "{{.Architecture}}").CombinedOutput()
	if err != nil {
		return ""
	}
	switch strings.TrimSpace(string(output)) {
	case "aarch64", "arm64":
		return "arm64"
	case "x86_64", "amd64":
		return "amd64"
	default:
		return ""
	}
}

func ensureGiteaUser(composeCall func(context.Context, ...string) ([]byte, error), giteaURL string) error {
	request, err := http.NewRequest(http.MethodGet, giteaURL+"/api/v1/users/"+fixtureUser, nil)
	if err != nil {
		return err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	_ = response.Body.Close()
	if response.StatusCode == http.StatusOK {
		return nil
	}
	if response.StatusCode != http.StatusNotFound {
		return fmt.Errorf("Gitea user lookup returned %d", response.StatusCode)
	}
	args := []string{"exec", "--no-TTY", "--user", "git", "gitea", "gitea", "--work-path", "/data/gitea", "--config", "/data/gitea/conf/app.ini", "admin", "user", "create", "--username", fixtureUser, "--password", fixturePassword, "--email", fixtureEmail, "--admin", "--must-change-password=false"}
	output, err := composeCall(context.Background(), args...)
	if err != nil {
		return fmt.Errorf("create Gitea user: %w: %s", err, output)
	}
	return nil
}

func seedRepository(root, runDir, giteaURL, name string, excluded bool) (string, gitRefs, error) {
	repositoryPath := filepath.Join(runDir, "fixtures", name)
	if err := os.MkdirAll(repositoryPath, 0o700); err != nil {
		return "", gitRefs{}, err
	}
	if repo, err := git.PlainOpen(repositoryPath); err == nil {
		refs := gitRefs{}
		main, err := repo.Reference(plumbing.NewBranchReferenceName("main"), true)
		if err != nil {
			return "", gitRefs{}, err
		}
		refs.Main = main.Hash().String()
		if !excluded {
			feature, err := repo.Reference(plumbing.NewBranchReferenceName("feature"), true)
			if err != nil {
				return "", gitRefs{}, err
			}
			refs.Feature = feature.Hash().String()
		}
		return ensureRemoteRepository(root, runDir, giteaURL, name, repositoryPath, repo, refs)
	} else if !errors.Is(err, git.ErrRepositoryNotExists) {
		return "", gitRefs{}, err
	}
	repo, err := git.PlainInitWithOptions(repositoryPath, &git.PlainInitOptions{
		InitOptions: git.InitOptions{DefaultBranch: plumbing.NewBranchReferenceName("main")},
	})
	if err != nil {
		return "", gitRefs{}, err
	}
	if excluded {
		if err := writeFixture(repo, repositoryPath, "private.txt", []byte("excluded-repository\n"), false); err != nil {
			return "", gitRefs{}, err
		}
		mainHash, err := commitFixture(repo, repositoryPath, "excluded repository")
		if err != nil {
			return "", gitRefs{}, err
		}
		return ensureRemoteRepository(root, runDir, giteaURL, name, repositoryPath, repo, gitRefs{Main: mainHash})
	}
	worktree, err := repo.Worktree()
	if err != nil {
		return "", gitRefs{}, err
	}
	for _, filename := range []string{"app.txt", "old.txt", "remove.txt", "run.sh"} {
		data, err := fixtureFiles.ReadFile("fixtures/main/" + filename)
		if err != nil {
			return "", gitRefs{}, err
		}
		if err := writeFixture(repo, repositoryPath, filename, data, filename == "run.sh"); err != nil {
			return "", gitRefs{}, err
		}
	}
	mainHash, err := commitFixture(repo, repositoryPath, "workspace fixture main")
	if err != nil {
		return "", gitRefs{}, err
	}
	if err := worktree.Checkout(&git.CheckoutOptions{Create: true, Branch: plumbing.NewBranchReferenceName("feature"), Hash: plumbing.NewHash(mainHash)}); err != nil {
		return "", gitRefs{}, err
	}
	if err := os.Remove(filepath.Join(repositoryPath, "old.txt")); err != nil {
		return "", gitRefs{}, err
	}
	if err := os.Remove(filepath.Join(repositoryPath, "remove.txt")); err != nil {
		return "", gitRefs{}, err
	}
	feature, err := fixtureFiles.ReadFile("fixtures/feature/app.txt")
	if err != nil {
		return "", gitRefs{}, err
	}
	if err := os.WriteFile(filepath.Join(repositoryPath, "app.txt"), feature, 0o600); err != nil {
		return "", gitRefs{}, err
	}
	renamed, err := fixtureFiles.ReadFile("fixtures/feature/renamed.txt")
	if err != nil {
		return "", gitRefs{}, err
	}
	if err := os.WriteFile(filepath.Join(repositoryPath, "renamed.txt"), renamed, 0o600); err != nil {
		return "", gitRefs{}, err
	}
	newData, err := fixtureFiles.ReadFile("fixtures/feature/new.txt")
	if err != nil {
		return "", gitRefs{}, err
	}
	if err := os.WriteFile(filepath.Join(repositoryPath, "new.txt"), newData, 0o600); err != nil {
		return "", gitRefs{}, err
	}
	for _, filename := range []string{"app.txt", "renamed.txt", "new.txt"} {
		if _, err := worktree.Add(filename); err != nil {
			return "", gitRefs{}, err
		}
	}
	if _, err := worktree.Remove("old.txt"); err != nil {
		return "", gitRefs{}, err
	}
	if _, err := worktree.Remove("remove.txt"); err != nil {
		return "", gitRefs{}, err
	}
	featureHash, err := worktree.Commit("workspace fixture feature", &git.CommitOptions{Author: fixtureSignature()})
	if err != nil {
		return "", gitRefs{}, err
	}
	refs := gitRefs{Main: mainHash, Feature: featureHash.String()}
	return ensureRemoteRepository(root, runDir, giteaURL, name, repositoryPath, repo, refs)
}

func ensureRemoteRepository(root, runDir, giteaURL, name, localPath string, repo *git.Repository, refs gitRefs) (string, gitRefs, error) {
	repositoryURL := fmt.Sprintf("%s/%s/%s.git", giteaURL, fixtureUser, name)
	if err := ensureGiteaRepository(giteaURL, name); err != nil {
		return "", gitRefs{}, err
	}
	remote, err := repo.CreateRemote(&gitconfig.RemoteConfig{Name: "e2e", URLs: []string{repositoryURL}})
	if err != nil && !errors.Is(err, git.ErrRemoteExists) {
		return "", gitRefs{}, err
	}
	if remote == nil {
		remote, err = repo.Remote("e2e")
		if err != nil {
			return "", gitRefs{}, err
		}
	}
	pushCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pushErr := remote.PushContext(pushCtx, &git.PushOptions{
		RemoteName: "e2e", Auth: &httpauth.BasicAuth{Username: fixtureUser, Password: fixturePassword}, Force: true,
		RefSpecs: []gitconfig.RefSpec{gitconfig.RefSpec("+refs/heads/main:refs/heads/main"), gitconfig.RefSpec("+refs/heads/feature:refs/heads/feature")},
	})
	if name == "excluded" {
		pushErr = remote.PushContext(pushCtx, &git.PushOptions{RemoteName: "e2e", Auth: &httpauth.BasicAuth{Username: fixtureUser, Password: fixturePassword}, Force: true, RefSpecs: []gitconfig.RefSpec{gitconfig.RefSpec("+refs/heads/main:refs/heads/main")}})
	}
	if pushErr != nil && !errors.Is(pushErr, git.NoErrAlreadyUpToDate) {
		return "", gitRefs{}, fmt.Errorf("push fixture branches: %w", pushErr)
	}
	if output, err := cloneProbe(root, runDir, repositoryURL); err != nil {
		return "", gitRefs{}, fmt.Errorf("verify seeded repository with host clone: %w: %s", err, output)
	}
	return repositoryURL, refs, nil
}

func ensureGiteaRepository(giteaURL, name string) error {
	apiURL := giteaURL + "/api/v1/repos/" + fixtureUser + "/" + name
	request, err := http.NewRequest(http.MethodGet, apiURL, nil)
	if err != nil {
		return err
	}
	request.SetBasicAuth(fixtureUser, fixturePassword)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	_ = response.Body.Close()
	if response.StatusCode == http.StatusOK {
		return nil
	}
	if response.StatusCode != http.StatusNotFound {
		return fmt.Errorf("Gitea repository lookup for %s returned %d", name, response.StatusCode)
	}
	payload, _ := json.Marshal(map[string]any{"name": name, "private": true, "auto_init": false, "default_branch": "main"})
	request, err = http.NewRequest(http.MethodPost, giteaURL+"/api/v1/user/repos", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	request.SetBasicAuth(fixtureUser, fixturePassword)
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		return fmt.Errorf("create Gitea repository %s returned %d: %s", name, response.StatusCode, body)
	}
	return nil
}

func writeFixture(repo *git.Repository, root, name string, data []byte, executable bool) error {
	mode := os.FileMode(0o600)
	if executable {
		mode = 0o700
	}
	if err := os.WriteFile(filepath.Join(root, name), data, mode); err != nil {
		return err
	}
	if executable {
		if err := os.Chmod(filepath.Join(root, name), mode); err != nil {
			return err
		}
	}
	_, err := repo.Worktree()
	if err != nil {
		return err
	}
	return nil
}

func commitFixture(repo *git.Repository, root, message string) (string, error) {
	worktree, err := repo.Worktree()
	if err != nil {
		return "", err
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return "", err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if _, err := worktree.Add(entry.Name()); err != nil {
			return "", err
		}
	}
	hash, err := worktree.Commit(message, &git.CommitOptions{Author: fixtureSignature()})
	if err != nil {
		return "", err
	}
	return hash.String(), nil
}

func fixtureSignature() *object.Signature {
	return &object.Signature{Name: "Events Bridge E2E", Email: fixtureEmail, When: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
}

func cloneProbe(root, runDir, repositoryURL string) ([]byte, error) {
	dest := filepath.Join(runDir, "tmp", "clone-probe-"+strconv.FormatInt(time.Now().UnixNano(), 10))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	repo, err := git.PlainCloneContext(ctx, dest, false, &git.CloneOptions{URL: repositoryURL, Auth: &httpauth.BasicAuth{Username: fixtureUser, Password: fixturePassword}})
	if err != nil {
		return nil, err
	}
	ref, err := repo.Head()
	if err != nil {
		return nil, err
	}
	return []byte(ref.Hash().String()), nil
}

func installDockerWrapper(runDir string) (string, error) {
	path := filepath.Join(runDir, "docker-wrapper.sh")
	script := "#!/bin/sh\n" +
		"if [ \"$1\" = run ]; then previous=; for arg do if [ \"$previous\" = --name ]; then printf '%s\\n' \"$arg\" >> \"$EB_E2E_CONTAINER_LOG\"; break; fi; previous=\"$arg\"; done; fi\n" +
		"exec \"$EB_E2E_DOCKER_BIN\" \"$@\"\n"
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil {
		return "", err
	}
	return path, nil
}

func freeTCPPort() (int, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port, nil
}

func waitHTTP(ctx context.Context, endpoint string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: 2 * time.Second}
	var lastErr error
	for time.Now().Before(deadline) {
		request, _ := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		response, err := client.Do(request)
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode >= 200 && response.StatusCode < 400 {
				return nil
			}
			lastErr = fmt.Errorf("GET %s returned %d", endpoint, response.StatusCode)
		} else {
			lastErr = err
		}
		time.Sleep(250 * time.Millisecond)
	}
	return fmt.Errorf("readiness deadline exceeded: %w", lastErr)
}

func waitTCP(done <-chan error, port int, timeout time.Duration) (bool, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		select {
		case err := <-done:
			return true, fmt.Errorf("bridge exited before readiness: %v", err)
		default:
		}
		conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 250*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return false, nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return false, fmt.Errorf("source port %d did not accept connections before deadline", port)
}

func stopProcess(cmd *exec.Cmd, done <-chan error, timeout time.Duration) error {
	if cmd.Process == nil {
		return nil
	}
	select {
	case err := <-done:
		return err
	default:
	}
	if err := cmd.Process.Signal(os.Interrupt); err != nil && !errors.Is(err, os.ErrProcessDone) {
		_ = cmd.Process.Kill()
		return err
	}
	select {
	case err := <-done:
		if err != nil {
			var exit *exec.ExitError
			if errors.As(err, &exit) && exit.ExitCode() == 0 {
				return nil
			}
		}
		return err
	case <-time.After(timeout):
		_ = cmd.Process.Kill()
		return fmt.Errorf("bridge did not stop within %s", timeout)
	}
}

func emptyDirectory(path string) bool {
	entries, err := os.ReadDir(path)
	return errors.Is(err, os.ErrNotExist) || (err == nil && len(entries) == 0)
}

func containerNamesSince(path string, offset int64) []string {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	if offset > int64(len(data)) {
		return nil
	}
	lines := strings.Fields(string(data[offset:]))
	return lines
}

func fileSize(path string) int64 {
	info, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return info.Size()
}

func verifyAndRemoveContainers(docker string, names []string) ([]string, []byte, error) {
	var outputs bytes.Buffer
	var joined error
	var leaked []string
	for _, name := range names {
		if !strings.HasPrefix(name, "events-bridge-") {
			joined = errors.Join(joined, fmt.Errorf("refuse to remove non-runner container %q", name))
			continue
		}
		inspect := exec.Command(docker, "inspect", name)
		if output, err := inspect.CombinedOutput(); err == nil {
			leaked = append(leaked, name)
			outputs.Write(output)
			rm := exec.Command(docker, "rm", "--force", name)
			rmOutput, rmErr := rm.CombinedOutput()
			outputs.Write(rmOutput)
			joined = errors.Join(joined, rmErr)
		}
	}
	return leaked, outputs.Bytes(), joined
}

func repositoryRoot() (string, error) {
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		return "", errors.New("resolve E2E package path")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(filename), "../../..")), nil
}

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := fixtureFiles.ReadFile(name)
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return data
}

func requireCommand(binary string, args ...string) error {
	cmd := exec.Command(binary, args...)
	if output, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%s %s: %w: %s", binary, strings.Join(args, " "), err, output)
	}
	return nil
}

func filteredEnvironment() []string {
	var env []string
	for _, item := range os.Environ() {
		if !strings.HasPrefix(item, "EB_") {
			env = append(env, item)
		}
	}
	return env
}

func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o600)
}
