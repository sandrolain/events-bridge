package bridge

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/pem"
	"go/ast"
	"go/parser"
	"go/token"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/testutil"
	"github.com/sandrolain/events-bridge/src/utils"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"
)

// silentLimit is longer than the longest fixed connection limit of a connector.
const silentLimit = 20 * time.Second

// withoutNetwork lists the connectors that call no remote server, with their reason.
var withoutNetwork = map[string]string{
	"runner acp": "local process", "runner cli": "local process", "runner docker": "local Docker client",
	"runner function": "local Unix socket", "runner plugin": "local process",
	"runner es5": "in memory", "runner expr": "in memory", "runner jsonata": "in memory", "runner jsonlogic": "in memory",
	"runner jsonschema": "in memory", "runner template": "in memory", "runner wasm": "in memory", "runner filesystem": "local files",
	"service sqlite": "local file",
	"source cli":     "local process", "source plugin": "local process", "source filesystem": "local files", "source scheduler": "in memory",
	"source coap": "listens", "source grpc": "listens", "source http": "listens", "source mcp": "listens",
}

func startSilentServers(t *testing.T) (tcp, udp string) {
	t.Helper()
	packets, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, packets.Close()) })
	return testutil.SilentServer(t), packets.LocalAddr().String()
}

// requireCovered fails when a new connector has neither a case nor a reason to have none.
func requireCovered(t *testing.T, kind, constructor string, cases map[string]map[string]any) {
	t.Helper()
	covered := map[string]bool{}
	for name := range cases {
		connector, _, _ := strings.Cut(name, " ")
		covered[connector] = true
	}
	files, err := filepath.Glob("../connectors/*/*.go")
	require.NoError(t, err)
	found := 0
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") || !declaresFunction(t, file, constructor) {
			continue
		}
		found++
		name := filepath.Base(filepath.Dir(file))
		if !covered[name] && withoutNetwork[kind+" "+name] == "" {
			t.Errorf("%s %s needs a silent server case, or a reason in withoutNetwork", kind, name)
		}
	}
	require.NotZero(t, found)
}

// TestNetworkRunnersStopWaitingForSilentServer checks that a server that accepts connections
// and never answers cannot block a pipeline.
func TestNetworkRunnersStopWaitingForSilentServer(t *testing.T) {
	useConnectorPlugins(t)
	tcp, udp := startSilentServers(t)
	host, portText, err := net.SplitHostPort(tcp)
	require.NoError(t, err)
	port, err := strconv.Atoi(portText)
	require.NoError(t, err)
	t.Setenv("PUBSUB_EMULATOR_HOST", tcp)
	const timeout = "300ms"
	sshKey, knownHosts := filepath.Join(t.TempDir(), "key"), filepath.Join(t.TempDir(), "known_hosts")
	_, private, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	block, err := ssh.MarshalPrivateKey(private, "")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(sshKey, pem.EncodeToMemory(block), 0o600))
	require.NoError(t, os.WriteFile(knownHosts, nil, 0o600))
	cases := map[string]map[string]any{
		"coap udp":      {"protocol": "udp", "address": udp, "path": "/e", "method": "POST", "timeout": timeout},
		"coap tcp":      {"protocol": "tcp", "address": tcp, "path": "/e", "method": "POST", "timeout": timeout},
		"coap dtls":     {"protocol": "dtls", "address": udp, "path": "/e", "method": "POST", "timeout": timeout, "psk": "key", "pskIdentity": "id"},
		"email smtp":    {"host": host, "port": port, "from": "a@example.com", "to": []string{"b@example.com"}, "subject": "s", "tlsMode": "none", "timeout": timeout},
		"email tls":     {"host": host, "port": port, "from": "a@example.com", "to": []string{"b@example.com"}, "subject": "s", "tlsMode": "tls", "timeout": timeout},
		"git https":     {"allowedRepositories": []string{"https://" + tcp + "/r.git"}, "repositoryPath": "repository", "refPath": "ref", "timeout": timeout},
		"git ssh":       {"allowedRepositories": []string{"ssh://git@" + tcp + "/r.git"}, "repositoryPath": "repository", "refPath": "ref", "sshKeyFile": sshKey, "sshKnownHostsFile": knownHosts, "timeout": timeout},
		"gpt":           {"apiUrl": "http://" + tcp, "apiKey": "k", "prompt": "p", "model": "m", "timeout": timeout, "retries": 0},
		"http":          {"url": "http://" + tcp, "timeout": timeout},
		"http tls":      {"url": "https://" + tcp, "timeout": timeout},
		"jwt":           {"enabled": true, "jwksUrl": "http://" + tcp, "issuer": "i", "audience": "a"},
		"kafka":         {"brokers": []string{tcp}, "topic": "t", "partitions": 1, "replicationFactor": 1, "writeTimeout": timeout},
		"mongodb":       {"uri": "mongodb://" + tcp + "/?directConnection=true", "database": "d", "collection": "c", "connectTimeout": timeout, "operationTimeout": timeout},
		"mqtt":          {"address": tcp, "topic": "t", "timeout": timeout},
		"nats":          {"address": "nats://" + tcp, "subject": "s", "timeout": timeout},
		"pgsql":         {"connString": "postgres://u:p@" + tcp + "/d?sslmode=disable", "table": "t", "timeout": timeout},
		"pubsub":        {"projectId": "test-project", "topic": "topic", "publishTimeout": timeout},
		"redis channel": {"address": tcp, "channel": "c", "timeout": timeout},
		"redis stream":  {"address": tcp, "stream": "s", "timeout": timeout},
		"telegram":      {"apiUrl": "http://" + tcp, "token": "123456:" + strings.Repeat("a", 35), "chatId": "1", "timeout": timeout},
	}
	requireCovered(t, "runner", "NewRunner", cases)
	runSilentCases(t, cases, func(ctx context.Context, connector string, options map[string]any) error {
		runner, err := utils.LoadPluginAndConfig[connectors.Runner](connectorPlugin(t, connector), connectors.NewRunnerMethodName, connectors.NewRunnerConfigName, options)
		if err != nil {
			return err
		}
		repository := ""
		if allowed, ok := options["allowedRepositories"].([]string); ok {
			repository = allowed[0]
		}
		return runner.Process(ctx, message.NewRunnerInput(message.NewRunnerMessage(testutil.NewAdapter([]byte(`{"a":1}`), map[string]string{
			"repository": repository, "ref": "main", "authorization": "Bearer x",
		}))))
	})
}

// TestNetworkSourcesStopWaitingForSilentServer checks that a source which connects while its
// server is silent fails, so that the restart policy can continue.
func TestNetworkSourcesStopWaitingForSilentServer(t *testing.T) {
	useConnectorPlugins(t)
	tcp, _ := startSilentServers(t)
	cases := map[string]map[string]any{
		"kafka":         {"brokers": []string{tcp}, "topic": "t", "partitions": 1, "replicationFactor": 1},
		"mongodb":       {"uri": "mongodb://" + tcp + "/?directConnection=true", "database": "d", "collection": "c", "connectTimeout": "300ms"},
		"mqtt":          {"address": tcp, "topic": "t"},
		"nats":          {"address": "nats://" + tcp, "subject": "s"},
		"pgsql":         {"connString": "postgres://u:p@" + tcp + "/d?sslmode=disable", "table": "t"},
		"redis channel": {"address": tcp, "channel": "c"},
		"redis stream":  {"address": tcp, "stream": "s", "consumerGroup": "g", "consumerName": "n"},
	}
	// These sources connect in the background after they start.
	cases["git background"], cases["pubsub background"] = nil, nil
	requireCovered(t, "source", "NewSource", cases)
	delete(cases, "git background")
	delete(cases, "pubsub background")
	runSilentCases(t, cases, func(ctx context.Context, connector string, options map[string]any) error {
		source, err := utils.LoadPluginAndConfig[connectors.Source](connectorPlugin(t, connector), connectors.NewSourceMethodName, connectors.NewSourceConfigName, options)
		if err != nil {
			return err
		}
		_, err = source.Produce(ctx, 1)
		return err
	})
}

// TestNetworkServicesStopWaitingForSilentServer does the same for services.
func TestNetworkServicesStopWaitingForSilentServer(t *testing.T) {
	useConnectorPlugins(t)
	tcp, _ := startSilentServers(t)
	cases := map[string]map[string]any{
		"mongodb": {"uri": "mongodb://" + tcp + "/?directConnection=true", "database": "d", "connectTimeout": "300ms", "timeout": "300ms"},
		"nats":    {"address": "nats://" + tcp, "bucket": "b"},
		"pgsql":   {"connString": "postgres://u:p@" + tcp + "/d?sslmode=disable", "timeout": "300ms"},
		"redis":   {"address": tcp, "timeout": "300ms"},
	}
	requireCovered(t, "service", "NewService", cases)
	runSilentCases(t, cases, func(ctx context.Context, connector string, options map[string]any) error {
		service, err := utils.LoadPluginAndConfig[connectors.Service](connectorPlugin(t, connector), connectors.NewServiceMethodName, connectors.NewServiceConfigName, options)
		if err != nil {
			return err
		}
		// The Redis service connects with its first request.
		kv, ok := service.(interface {
			Get(ctx context.Context, key string) ([]byte, bool, error)
		})
		if !ok {
			return nil
		}
		_, _, err = kv.Get(ctx, "key")
		return err
	})
}

func runSilentCases(t *testing.T, cases map[string]map[string]any, run func(context.Context, string, map[string]any) error) {
	t.Helper()
	// The group waits for the parallel cases before the silent servers close.
	t.Run("silent", func(t *testing.T) {
		for name, options := range cases {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				connector, _, _ := strings.Cut(name, " ")
				done := make(chan error, 1)
				started := time.Now()
				go func() { done <- run(context.Background(), connector, options) }()
				select {
				case err := <-done:
					require.Error(t, err)
					require.NotContains(t, err.Error(), "invalid keys")
					t.Logf("failed after %s: %v", time.Since(started).Round(time.Millisecond), err)
				case <-time.After(silentLimit):
					t.Fatalf("still waiting after %s", silentLimit)
				}
			})
		}
	})
}

func declaresFunction(t *testing.T, path, name string) bool {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
	require.NoError(t, err)
	for _, declaration := range file.Decls {
		if function, ok := declaration.(*ast.FuncDecl); ok && function.Recv == nil && function.Name.Name == name {
			return true
		}
	}
	return false
}
