package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"

	acp "github.com/coder/acp-go-sdk"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/workspace"
)

func TestNewRunnerExecutionModeDefaults(t *testing.T) {
	dockerRunner, err := NewRunner(&RunnerConfig{Prompt: "work"})
	if err != nil {
		t.Fatal(err)
	}
	docker := dockerRunner.(*ACPRunner).cfg
	if docker.Mode != "docker" || docker.DockerBinary != "docker" || !strings.HasPrefix(docker.Image, "ghcr.io/github/copilot-cli:") {
		t.Fatalf("default ACP config = %+v; want Docker mode and Copilot image", docker)
	}
	localRunner, err := NewRunner(&RunnerConfig{Mode: "local", Prompt: "work"})
	if err != nil {
		t.Fatal(err)
	}
	local := localRunner.(*ACPRunner).cfg
	wantLocalArgs := []string{"--acp", "--disable-builtin-mcps", "--deny-tool=read", "--deny-tool=write", "--deny-tool=shell", "--allow-tool=event-artifacts"}
	if local.Command != "copilot" || !reflect.DeepEqual(local.Args, wantLocalArgs) {
		t.Fatalf("default local ACP config = %+v; want Copilot ACP with host-file and shell tools denied", local)
	}
	if _, err := NewRunner(&RunnerConfig{Mode: "host", Prompt: "work"}); err == nil {
		t.Fatal("unsupported ACP mode was accepted")
	}
}

func TestFinalizeACPOutputModes(t *testing.T) {
	for _, test := range []struct {
		name  string
		mode  string
		write []byte
		want  []byte
	}{
		{name: "explicit preserves payload", mode: "explicit", want: []byte("current")},
		{name: "legacy falls back to response", mode: "legacy", want: []byte("summary")},
		{name: "explicit payload write", mode: "explicit", write: []byte{0, 0xff}, want: []byte{0, 0xff}},
	} {
		t.Run(test.name, func(t *testing.T) {
			w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{MaxRead: 64, MaxWrite: 64}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if err := w.SetPayload([]byte("current")); err != nil {
				t.Fatal(err)
			}
			msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("current"), nil))
			msg.SetData([]byte("current"))
			msg.SetWorkspace(w)
			if test.write != nil {
				if err := w.WritePayload(w.EventPayloadURI(), test.write); err != nil {
					t.Fatal(err)
				}
			}
			if err := finalizeACPOutput(context.Background(), w, message.NewRunnerInput(msg), []byte("summary"), 1024, test.mode); err != nil {
				t.Fatal(err)
			}
			_, got, err := msg.GetMetadataAndData()
			if err != nil || !bytes.Equal(got, test.want) {
				t.Fatalf("payload = %v, err=%v; want %v", got, err, test.want)
			}
			metadata, err := msg.GetMetadata()
			if err != nil || metadata["agent.output"] != "summary" {
				t.Fatalf("agent.output metadata = %v, err=%v", metadata, err)
			}
		})
	}
}

func TestFinalizeACPOutputPropagatesAcceptedPayloadBeyondReadLimit(t *testing.T) {
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{MaxRead: 2, MaxWrite: 16}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.SetEventData([]byte("original source")); err != nil {
		t.Fatal(err)
	}
	if err := w.SetPayload([]byte("old")); err != nil {
		t.Fatal(err)
	}
	written := []byte{0x00, 0xff, 0x80, 'x'}
	if err := w.WritePayload(w.EventPayloadURI(), written); err != nil {
		t.Fatal(err)
	}
	if _, err := w.ReadPayload(w.EventPayloadURI()); err == nil {
		t.Fatal("tool payload read ignored MaxRead")
	}
	msg := message.NewRunnerMessage(testutil.NewAdapter([]byte("old"), nil))
	msg.SetData([]byte("old"))
	msg.SetWorkspace(w)
	if err := finalizeACPOutput(context.Background(), w, message.NewRunnerInput(msg), []byte("summary"), 1024, "explicit"); err != nil {
		t.Fatal(err)
	}
	got, err := msg.GetData()
	if err != nil || !bytes.Equal(got, written) {
		t.Fatalf("propagated payload = %v, err=%v; want accepted bytes %v", got, err, written)
	}
}

func TestWorkspaceMCPUsesVirtualPathsAndWorkspacePolicy(t *testing.T) {
	var audit []workspace.AuditEvent
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{
		ReadPaths: []string{"input"}, WritePaths: []string{"output"}, MaxRead: 32, MaxWrite: 32,
	}, func(event workspace.AuditEvent) { audit = append(audit, event) })
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.WriteFile("output/result.txt", []byte("old")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(w.Dir(), "input"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(w.Dir(), "input/context.txt"), []byte("event text"), 0o600); err != nil {
		t.Fatal(err)
	}

	server := newWorkspaceMCPServer(w)
	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil)
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	serverSession, err := server.Connect(t.Context(), serverTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer serverSession.Close()
	session, err := client.Connect(t.Context(), clientTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	listed, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "list_event_files", Arguments: map[string]any{}})
	if err != nil {
		t.Fatal(err)
	}
	var list listArtifactsOutput
	if err := decodeStructured(listed.StructuredContent, &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Paths) != 2 || strings.Contains(strings.Join(list.Paths, " "), w.Dir()) {
		t.Fatalf("list output = %#v, content=%#v, structured=%#v, isError=%v; want two event URIs with no physical path", list.Paths, listed.Content, listed.StructuredContent, listed.IsError)
	}

	inputURI, _ := w.VirtualPath("input/context.txt")
	read, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "read_event_file", Arguments: map[string]any{"path": inputURI}})
	if err != nil {
		t.Fatal(err)
	}
	var readOutput readArtifactOutput
	if err := decodeStructured(read.StructuredContent, &readOutput); err != nil {
		t.Fatal(err)
	}
	if readOutput.Content != "event text" {
		t.Fatalf("read content = %q", readOutput.Content)
	}

	outputURI, _ := w.VirtualPath("output/result.txt")
	denied, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "read_event_file", Arguments: map[string]any{"path": outputURI}})
	if err != nil {
		t.Fatal(err)
	}
	if !denied.IsError {
		t.Fatal("read outside read policy was not denied")
	}
	foreign := strings.Replace(inputURI, w.VirtualRoot(), "event://another-event", 1)
	denied, err = session.CallTool(t.Context(), &mcp.CallToolParams{Name: "read_event_file", Arguments: map[string]any{"path": foreign}})
	if err != nil {
		t.Fatal(err)
	}
	if !denied.IsError {
		t.Fatal("foreign event URI was not denied")
	}

	written, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "write_event_file", Arguments: map[string]any{"path": outputURI, "content": "new"}})
	if err != nil {
		t.Fatal(err)
	}
	if written.IsError {
		t.Fatal("authorized event write was denied")
	}
	data, err := os.ReadFile(filepath.Join(w.Dir(), "output/result.txt"))
	if err != nil || string(data) != "new" {
		t.Fatalf("backing file after MCP write = %q, %v; want new", data, err)
	}
	if len(audit) < 5 {
		t.Fatalf("audit events = %d; expected list/read/denials/write", len(audit))
	}
}

func TestWorkspaceMCPExposesBinaryEventDataSeparately(t *testing.T) {
	var audit []workspace.AuditEvent
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{
		ReadPaths: []string{"data"}, WritePaths: []string{"data"}, MaxRead: 32, MaxWrite: 32,
	}, func(event workspace.AuditEvent) { audit = append(audit, event) })
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.WriteFile("data", []byte("snapshot data")); err != nil {
		t.Fatal(err)
	}
	eventData := []byte{0x00, 0xff, 0x80}
	if err := w.SetEventData(eventData); err != nil {
		t.Fatal(err)
	}
	currentPayload := []byte{0x10, 0x20, 0xfe}
	if err := w.SetPayload(currentPayload); err != nil {
		t.Fatal(err)
	}

	server := newWorkspaceMCPServer(w)
	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil)
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	serverSession, err := server.Connect(t.Context(), serverTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer serverSession.Close()
	session, err := client.Connect(t.Context(), clientTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	snapshotURI := assertListedWorkspaceArtifacts(t, session, w)
	assertWorkspaceMCPFileRead(t, session, snapshotURI)
	assertWorkspaceMCPPayloadReadWrite(t, session, w, eventData, currentPayload)
	assertWorkspaceMCPSourceIsReadOnly(t, session, w)
	if len(audit) < 6 {
		t.Fatalf("audit events = %d; expected list/read/source payload/current payload write and denial", len(audit))
	}
}

func assertListedWorkspaceArtifacts(t *testing.T, session *mcp.ClientSession, w *workspace.Workspace) string {
	t.Helper()
	listed, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "list_event_files", Arguments: map[string]any{}})
	if err != nil {
		t.Fatal(err)
	}
	var list listArtifactsOutput
	if err := decodeStructured(listed.StructuredContent, &list); err != nil {
		t.Fatal(err)
	}
	snapshotURI, err := w.VirtualPath("data")
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Paths) != 3 || snapshotURI == w.EventDataURI() || snapshotURI == w.EventPayloadURI() || !slices.Contains(list.Paths, snapshotURI) || !slices.Contains(list.Paths, w.EventDataURI()) || !slices.Contains(list.Paths, w.EventPayloadURI()) {
		t.Fatalf("listed paths = %#v; want distinct snapshot, source data, and mutable payload URIs", list.Paths)
	}
	return snapshotURI
}

func assertWorkspaceMCPFileRead(t *testing.T, session *mcp.ClientSession, snapshotURI string) {
	t.Helper()
	result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "read_event_file", Arguments: map[string]any{"path": snapshotURI}})
	if err != nil {
		t.Fatal(err)
	}
	var output readArtifactOutput
	if err := decodeStructured(result.StructuredContent, &output); err != nil || output.Content != "snapshot data" {
		t.Fatalf("snapshot data output = %+v, err %v", output, err)
	}
}

func assertWorkspaceMCPPayloadReadWrite(t *testing.T, session *mcp.ClientSession, w *workspace.Workspace, sourceData, currentPayload []byte) {
	t.Helper()
	result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "read_event_data", Arguments: map[string]any{"uri": w.EventDataURI()}})
	if err != nil {
		t.Fatal(err)
	}
	var sourceOutput readEventDataOutput
	if err := decodeStructured(result.StructuredContent, &sourceOutput); err != nil {
		t.Fatal(err)
	}
	sourceBytes, err := base64.StdEncoding.DecodeString(sourceOutput.Data)
	if err != nil || sourceOutput.URI != w.EventDataURI() || sourceOutput.Encoding != eventPayloadEncoding || !bytes.Equal(sourceBytes, sourceData) {
		t.Fatalf("read_event_data output = %+v, decoded %v, err %v; want exact source bytes", sourceOutput, sourceBytes, err)
	}
	result, err = session.CallTool(t.Context(), &mcp.CallToolParams{Name: "read_event_payload", Arguments: map[string]any{"uri": w.EventPayloadURI()}})
	if err != nil {
		t.Fatal(err)
	}
	var payloadOutput readEventPayloadOutput
	if err := decodeStructured(result.StructuredContent, &payloadOutput); err != nil {
		t.Fatal(err)
	}
	payloadBytes, err := base64.StdEncoding.DecodeString(payloadOutput.Data)
	if err != nil || payloadOutput.URI != w.EventPayloadURI() || !bytes.Equal(payloadBytes, currentPayload) {
		t.Fatalf("read_event_payload output = %+v, decoded %v, err %v; want exact current payload", payloadOutput, payloadBytes, err)
	}
	replacement := []byte{0xff, 0x00, 0x81, 'x'}
	result, err = session.CallTool(t.Context(), &mcp.CallToolParams{Name: "write_event_payload", Arguments: map[string]any{
		"uri": w.EventPayloadURI(), "encoding": eventPayloadEncoding, "data": base64.StdEncoding.EncodeToString(replacement),
	}})
	if err != nil || result.IsError || !w.PayloadModified() {
		t.Fatalf("write_event_payload = %+v, %v; want accepted binary payload update", result, err)
	}
	payloadBytes, err = w.ReadPayload(w.EventPayloadURI())
	if err != nil || !bytes.Equal(payloadBytes, replacement) {
		t.Fatalf("updated payload = %v, %v; want %v", payloadBytes, err, replacement)
	}
}

func assertWorkspaceMCPSourceIsReadOnly(t *testing.T, session *mcp.ClientSession, w *workspace.Workspace) {
	t.Helper()
	denied, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "write_event_file", Arguments: map[string]any{"path": w.EventDataURI(), "content": "overwrite"}})
	if err != nil {
		t.Fatal(err)
	}
	if !denied.IsError {
		t.Fatal("source payload write was not denied")
	}
}

func TestWorkspaceMCPServesPayloadAsBinaryResource(t *testing.T) {
	w, err := workspace.NewTemp(t.TempDir(), workspace.Policy{MaxRead: 32}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	eventData := []byte{0x00, 0xff, 0x80}
	if err := w.SetEventData(eventData); err != nil {
		t.Fatal(err)
	}

	server := newWorkspaceMCPServer(w)
	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil)
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	serverSession, err := server.Connect(t.Context(), serverTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer serverSession.Close()
	session, err := client.Connect(t.Context(), clientTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	resources, err := session.ListResources(t.Context(), nil)
	if err != nil || len(resources.Resources) != 1 || resources.Resources[0].URI != w.EventDataURI() {
		t.Fatalf("MCP resources = %+v, %v; want the read-only event data resource", resources, err)
	}
	resource, err := session.ReadResource(t.Context(), &mcp.ReadResourceParams{URI: w.EventDataURI()})
	if err != nil || len(resource.Contents) != 1 || !bytes.Equal(resource.Contents[0].Blob, eventData) || resource.Contents[0].MIMEType != "application/octet-stream" {
		t.Fatalf("event data resource = %+v, %v; want exact binary blob", resource, err)
	}
}

func TestWorkspaceMCPRejectsMissingBearerToken(t *testing.T) {
	handler := bearerHandler("secret", http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("unauthenticated request reached MCP") }))
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{}`))
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	if resp.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d; want 401", resp.Code)
	}
}

func TestACPFilesystemCallbacksAreDisabled(t *testing.T) {
	client := &fileClient{}
	if _, err := client.ReadTextFile(t.Context(), acp.ReadTextFileRequest{Path: "/etc/passwd"}); err == nil {
		t.Fatal("ACP read callback was accepted")
	}
	if _, err := client.WriteTextFile(t.Context(), acp.WriteTextFileRequest{Path: "/tmp/out", Content: "x"}); err == nil {
		t.Fatal("ACP write callback was accepted")
	}
}

func TestCopilotContainerHasNoHostMountOrSocket(t *testing.T) {
	args := copilotDockerArgs("colima", "ghcr.io/github/copilot-cli:1.0.117@sha256:b0c9fef096b841c0ed1ad121b8d389b09eaf1f7995b40b0383668f523cc09146", "linux", "events-bridge-ac-test", "linux/arm64")
	joined := strings.Join(args, " ")
	for _, forbidden := range []string{"--volume", "-v", "/var/run/docker.sock", "--privileged"} {
		if strings.Contains(joined, forbidden) {
			t.Fatalf("Docker args contain %q: %s", forbidden, joined)
		}
	}
	for _, required := range []string{"--context colima", "--platform linux/arm64", "--read-only", "--cap-drop=ALL", "no-new-privileges", "host.docker.internal:host-gateway", "--env GH_TOKEN", "--entrypoint copilot"} {
		if !strings.Contains(joined, required) {
			t.Fatalf("Docker args missing %q: %s", required, joined)
		}
	}
}

func TestMCPHostUsesColimaHostAliasOnMacOS(t *testing.T) {
	if got := mcpHostForDockerContext("colima", "darwin"); got != "host.lima.internal" {
		t.Fatalf("Colima MCP host = %q", got)
	}
	if got := mcpHostForDockerContext("desktop-linux", "darwin"); got != "host.docker.internal" {
		t.Fatalf("Docker Desktop MCP host = %q", got)
	}
	if got := mcpHostForDockerContext("default", "linux"); got != "host.docker.internal" {
		t.Fatalf("Linux MCP host = %q", got)
	}
}

func TestACPEnvironmentKeepsDockerRuntimeConfigAndExcludesSecrets(t *testing.T) {
	got, err := acpEnvironment([]string{
		"HOME=/Users/test", "PATH=/usr/bin", "DOCKER_CONTEXT=colima", "DOCKER_CONFIG=/Users/test/.docker",
		"OPENAI_API_KEY=secret", "TEMP_VAR=discard",
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"DOCKER_CONFIG=/Users/test/.docker", "DOCKER_CONTEXT=colima", "HOME=/Users/test", "PATH=/usr/bin"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("acpEnvironment() = %#v; want %#v", got, want)
	}
}

func TestDockerContextResolutionUsesExplicitOrActiveContext(t *testing.T) {
	binary := fakeDocker(t, `#!/bin/sh
case "$*" in
  "context show") echo active; exit 0 ;;
  "context inspect --format {{.Name}} active") echo active; exit 0 ;;
  "context inspect --format {{.Name}} explicit") echo explicit; exit 0 ;;
  "--context active info --format {{.ServerVersion}}") echo 28.0; exit 0 ;;
esac
echo "bad args: $*" >&2
exit 2
`)
	active, err := resolveDockerContext(t.Context(), binary, "", nil)
	if err != nil || active != "active" {
		t.Fatalf("active context = %q, %v", active, err)
	}
	explicit, err := resolveDockerContext(t.Context(), binary, "explicit", nil)
	if err != nil || explicit != "explicit" {
		t.Fatalf("explicit context = %q, %v", explicit, err)
	}
	if err := checkDockerDaemon(t.Context(), binary, active, nil); err != nil {
		t.Fatalf("active daemon check: %v", err)
	}
}

func TestDockerContextAndDaemonFailuresAreFailClosed(t *testing.T) {
	binary := fakeDocker(t, `#!/bin/sh
case "$*" in
  "context inspect --format {{.Name}} active") exit 1 ;;
  "--context offline info --format {{.ServerVersion}}") echo "daemon unavailable" >&2; exit 1 ;;
esac
exit 2
`)
	if _, err := resolveDockerContext(t.Context(), binary, "active", nil); err == nil {
		t.Fatal("unresolved context accepted")
	}
	if err := checkDockerDaemon(t.Context(), binary, "offline", nil); err == nil {
		t.Fatal("unavailable daemon accepted")
	}
}

func TestDockerArchitectureMapsToOCIPlatform(t *testing.T) {
	binary := fakeDocker(t, `#!/bin/sh
echo aarch64
`)
	got, err := resolveDockerPlatform(t.Context(), binary, "active", nil)
	if err != nil || got != "linux/arm64" {
		t.Fatalf("platform = %q, %v", got, err)
	}
}

func TestACPOutputLimit(t *testing.T) {
	buffer := limitedBuffer{limit: 5}
	if _, err := buffer.Write([]byte("1234")); err != nil {
		t.Fatal(err)
	}
	if _, err := buffer.Write([]byte("56")); err == nil || !strings.Contains(err.Error(), "exceeds 5 bytes") {
		t.Fatalf("overflow error = %v", err)
	}
	if string(buffer.Bytes()) != "1234" || buffer.Err() == nil {
		t.Fatal("output buffer did not retain only bounded contents")
	}
}

func TestFindModelOptionSupportsIDsAndNamesInGroupedAndUngroupedOptions(t *testing.T) {
	ungrouped := acp.SessionConfigSelectOptionsUngrouped{{Value: "mai-code-2-flash", Name: "MAI Code 2 Flash"}}
	flat := acp.SessionConfigSelectOptions{Ungrouped: &ungrouped}
	if got := findModelOption(flat, "mai-code-2-flash"); got != "mai-code-2-flash" {
		t.Fatalf("model ID selection = %q", got)
	}
	if got := findModelOption(flat, "mai code 2 flash"); got != "mai-code-2-flash" {
		t.Fatalf("model name selection = %q", got)
	}
	grouped := acp.SessionConfigSelectOptionsGrouped{{Options: []acp.SessionConfigSelectOption{{Value: "github-copilot/claude-sonnet-4.5", Name: "Claude Sonnet 4.5"}}}}
	if got := findModelOption(acp.SessionConfigSelectOptions{Grouped: &grouped}, "Claude Sonnet 4.5"); got != "github-copilot/claude-sonnet-4.5" {
		t.Fatalf("grouped model name selection = %q", got)
	}
}

func decodeStructured(value any, out any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, out)
}

func fakeDocker(t *testing.T, script string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("fake Docker shell command requires Unix")
	}
	path := filepath.Join(t.TempDir(), "docker-fake")
	if err := os.WriteFile(path, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o700); err != nil { // #nosec G302 -- test script needs execute permission
		t.Fatal(err)
	}
	return path
}
