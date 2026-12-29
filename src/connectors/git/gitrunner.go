package main

import (
	"context"
	"errors"
	"fmt"
	stdhttp "net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"time"

	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/go-git/go-git/v5/plumbing/transport/client"
	githttp "github.com/go-git/go-git/v5/plumbing/transport/http"
	"github.com/sandrolain/events-bridge/src/connectors"
	gitshared "github.com/sandrolain/events-bridge/src/connectors/git/shared"
	"github.com/sandrolain/events-bridge/src/message"
	"github.com/sandrolain/events-bridge/src/workspace"
	"github.com/tidwall/gjson"
)

const (
	gitSchemeHTTP    = "http"
	gitSchemeHTTPS   = "https"
	gitSchemeSSH     = "ssh"
	gitSchemeFile    = "file"
	gitProtocolHTTP  = "eb-http"
	gitProtocolHTTPS = "eb-https"
)

type GitRunnerConfig struct {
	ReferenceFrom       string   `mapstructure:"referenceFrom" validate:"omitempty,oneof=metadata payload"`
	URIPath             string   `mapstructure:"uriPath"`
	RepositoryPath      string   `mapstructure:"repositoryPath"`
	RefPath             string   `mapstructure:"refPath"`
	AllowedRepositories []string `mapstructure:"allowedRepositories" validate:"required,min=1,dive,required"`
	Destination         string   `mapstructure:"destination" default:"."`
	MaxBytes            int64    `mapstructure:"maxBytes" default:"134217728" validate:"gt=0"`
	Overwrite           bool     `mapstructure:"overwrite"`
	Username            string   `mapstructure:"username"`
	Password            string   `mapstructure:"password"`
	SSHKeyFile          string   `mapstructure:"sshKeyFile"`
	SSHKeyPassphrase    string   `mapstructure:"sshKeyPassphrase"`
	SSHKnownHostsFile   string   `mapstructure:"sshKnownHostsFile"`
	// Timeout limits one clone or fetch.
	Timeout time.Duration `mapstructure:"timeout" default:"10m" validate:"gt=0"`
}

type GitRunner struct {
	cfg             *GitRunnerConfig
	cloneRepository func(context.Context, string, *git.CloneOptions) (*git.Repository, error)
}

func init() {
	httpClient := &stdhttp.Client{
		Transport: stdhttp.DefaultTransport,
		CheckRedirect: func(*stdhttp.Request, []*stdhttp.Request) error {
			return errors.New("git HTTP redirects are not allowed")
		},
	}
	transportClient := githttp.NewClient(httpClient)
	client.InstallProtocol(gitProtocolHTTPS, &strictGitTransport{inner: transportClient, protocol: gitSchemeHTTPS})
	client.InstallProtocol(gitProtocolHTTP, &strictGitTransport{inner: transportClient, protocol: gitSchemeHTTP})
}

type strictGitTransport struct {
	inner    transport.Transport
	protocol string
}

func (t *strictGitTransport) endpoint(endpoint *transport.Endpoint) *transport.Endpoint {
	copy := *endpoint
	copy.Protocol = t.protocol
	return &copy
}

func (t *strictGitTransport) NewUploadPackSession(endpoint *transport.Endpoint, auth transport.AuthMethod) (transport.UploadPackSession, error) {
	return t.inner.NewUploadPackSession(t.endpoint(endpoint), auth)
}

func (t *strictGitTransport) NewReceivePackSession(endpoint *transport.Endpoint, auth transport.AuthMethod) (transport.ReceivePackSession, error) {
	return t.inner.NewReceivePackSession(t.endpoint(endpoint), auth)
}

func (r *GitRunner) Close() error { return nil }

func NewRunnerConfig() any { return new(GitRunnerConfig) }

func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*GitRunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if cfg.URIPath == "" && (cfg.RepositoryPath == "" || cfg.RefPath == "") {
		return nil, errors.New("git runner requires uriPath or both repositoryPath and refPath")
	}
	if len(cfg.AllowedRepositories) == 0 {
		return nil, errors.New("git runner requires at least one allowed repository")
	}
	if cfg.URIPath != "" && (cfg.RepositoryPath != "" || cfg.RefPath != "") {
		return nil, errors.New("git runner uriPath cannot be combined with repositoryPath/refPath")
	}
	if cfg.ReferenceFrom == "" {
		cfg.ReferenceFrom = "metadata"
	}
	if cfg.Destination == "" {
		cfg.Destination = "."
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = 128 << 20
	}
	if (cfg.Username == "") != (cfg.Password == "") {
		return nil, errors.New("git HTTP authentication requires both username and password")
	}
	if cfg.SSHKeyFile == "" && (cfg.SSHKeyPassphrase != "" || cfg.SSHKnownHostsFile != "") {
		return nil, errors.New("git SSH options require sshKeyFile")
	}
	if cfg.SSHKeyFile != "" && cfg.Username != "" {
		return nil, errors.New("git runner accepts either SSH or HTTP credentials, not both")
	}
	if _, err := canonicalRepository("https://example.invalid/repository"); err != nil {
		return nil, err
	}
	for i, repository := range cfg.AllowedRepositories {
		canonical, err := canonicalRepository(repository)
		if err != nil || canonical != repository {
			return nil, fmt.Errorf("allowedRepositories[%d] must be a canonical repository URL", i)
		}
	}
	return &GitRunner{cfg: cfg}, nil
}

func (r *GitRunner) RequiresWorkspace() bool { return true }

func (r *GitRunner) RequiresNeutralWorkspace() bool { return true }

type gitReference struct {
	repository string
	ref        string
}

func (r *GitRunner) Process(ctx context.Context, input *message.RunnerInput) (runErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	metadata, err := input.GetMetadata()
	if err != nil {
		return fmt.Errorf("read Git reference metadata: %w", err)
	}
	payload, err := input.GetData()
	if err != nil {
		return fmt.Errorf("read Git reference payload: %w", err)
	}
	ref, err := r.resolveReference(metadata, payload)
	if err != nil {
		return err
	}
	canonical, err := canonicalRepository(ref.repository)
	if err != nil {
		return fmt.Errorf("invalid Git repository reference: %w", err)
	}
	allowed := false
	for _, repository := range r.cfg.AllowedRepositories {
		if canonical == repository {
			allowed = true
			break
		}
	}
	if !allowed {
		return fmt.Errorf("git repository %q is not allowed", canonical)
	}

	auth, err := r.auth()
	if err != nil {
		return fmt.Errorf("configure Git authentication: %w", err)
	}
	cloneDir, err := os.MkdirTemp("", "events-bridge-git-")
	if err != nil {
		return fmt.Errorf("create temporary Git checkout: %w", err)
	}
	defer func() {
		if cleanupErr := os.RemoveAll(cloneDir); cleanupErr != nil {
			runErr = errors.Join(runErr, fmt.Errorf("remove temporary Git checkout: %w", cleanupErr))
		}
	}()
	cloneURL, err := protectedGitURL(canonical)
	if err != nil {
		return fmt.Errorf("protect Git repository transport: %w", err)
	}
	options := &git.CloneOptions{URL: cloneURL, Auth: auth, Tags: git.AllTags}
	if ref.ref != "" && !gitshared.IsCommitHash(ref.ref) {
		options.ReferenceName = plumbing.NewBranchReferenceName(ref.ref)
		options.SingleBranch = true
	}
	repository, err := runGitNetwork(ctx, r.cfg.Timeout, func(ctx context.Context) (*git.Repository, error) {
		if r.cloneRepository != nil {
			return r.cloneRepository(ctx, cloneDir, options)
		}
		return git.PlainCloneContext(ctx, cloneDir, false, options)
	})
	if err != nil {
		return fmt.Errorf("clone allowed Git repository %q: %w", canonical, err)
	}
	commit, err := gitshared.ResolveCommit(repository, ref.ref)
	if err != nil {
		return fmt.Errorf("resolve Git ref %q in %q: %w", ref.ref, canonical, err)
	}
	tree, err := commit.Tree()
	if err != nil {
		return fmt.Errorf("read Git tree %s: %w", commit.Hash, err)
	}
	w := input.GetWorkspace()
	if w == nil {
		return errors.New("git runner requires an attached workspace")
	}
	if err := importGitTree(ctx, tree, "", r.cfg.Destination, w, r.cfg.Overwrite, r.cfg.MaxBytes, new(int64)); err != nil {
		return err
	}
	input.AddMetadata("git.import.repository", canonical)
	input.AddMetadata("git.import.commit", commit.Hash.String())
	return nil
}

func (r *GitRunner) resolveReference(metadata map[string]string, payload []byte) (gitReference, error) {
	if r.cfg.ReferenceFrom == "metadata" {
		if r.cfg.URIPath != "" {
			return parseGitURI(metadata[r.cfg.URIPath])
		}
		return gitReference{repository: metadata[r.cfg.RepositoryPath], ref: metadata[r.cfg.RefPath]}, nil
	}
	if r.cfg.URIPath != "" {
		return parseGitURI(jsonStringAt(payload, r.cfg.URIPath))
	}
	return gitReference{repository: jsonStringAt(payload, r.cfg.RepositoryPath), ref: jsonStringAt(payload, r.cfg.RefPath)}, nil
}

func parseGitURI(value string) (gitReference, error) {
	parsed, err := url.Parse(strings.TrimSpace(value))
	if err != nil || parsed.Scheme == "" || (parsed.Scheme != gitSchemeFile && parsed.Host == "") || (parsed.Scheme == gitSchemeFile && !path.IsAbs(parsed.Path)) || (parsed.User != nil && parsed.User.Username() == "") || (parsed.User != nil && parsed.User.String() != parsed.User.Username()) || parsed.Fragment != "" {
		return gitReference{}, errors.New("git URI must be an absolute repository URL without credentials, query, or fragment")
	}
	query := parsed.Query()
	for key := range query {
		if key != "ref" {
			return gitReference{}, fmt.Errorf("unsupported Git URI query parameter %q", key)
		}
	}
	ref := query.Get("ref")
	if ref != "" && !gitshared.IsCommitHash(ref) {
		if err := validateBranchName(ref, true); err != nil {
			return gitReference{}, fmt.Errorf("invalid Git URI ref: %w", err)
		}
	}
	parsed.RawQuery = ""
	return gitReference{repository: parsed.String(), ref: ref}, nil
}

func canonicalRepository(value string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(value))
	if err != nil || (parsed.Scheme != gitSchemeFile && parsed.Host == "") || (parsed.Scheme == gitSchemeFile && !path.IsAbs(parsed.Path)) || (parsed.User != nil && parsed.User.Username() == "") || (parsed.User != nil && parsed.User.String() != parsed.User.Username()) || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", errors.New("repository must be an absolute URL without passwords, query, or fragment")
	}
	parsed.Scheme = strings.ToLower(parsed.Scheme)
	parsed.Host = strings.ToLower(parsed.Host)
	if (parsed.Scheme == gitSchemeHTTP || parsed.Scheme == gitSchemeHTTPS) && parsed.User != nil {
		return "", errors.New("HTTP Git repository URL cannot contain user information")
	}
	if parsed.Scheme != gitSchemeHTTPS && parsed.Scheme != gitSchemeHTTP && parsed.Scheme != gitSchemeSSH && parsed.Scheme != gitSchemeFile {
		return "", fmt.Errorf("unsupported Git URL scheme %q", parsed.Scheme)
	}
	parsed.Path = strings.TrimSuffix(path.Clean("/"+parsed.Path), "/")
	if parsed.Path == "/" {
		return "", errors.New("git repository URL has no path")
	}
	return parsed.String(), nil
}

func protectedGitURL(value string) (string, error) {
	parsed, err := url.Parse(value)
	if err != nil {
		return "", err
	}
	switch parsed.Scheme {
	case gitSchemeHTTP:
		parsed.Scheme = gitProtocolHTTP
	case gitSchemeHTTPS:
		parsed.Scheme = gitProtocolHTTPS
	}
	return parsed.String(), nil
}

func (r *GitRunner) auth() (transport.AuthMethod, error) {
	return gitshared.BuildAuth(gitshared.AuthConfig{
		SSHKeyFile:        r.cfg.SSHKeyFile,
		SSHKeyPassphrase:  r.cfg.SSHKeyPassphrase,
		SSHKnownHostsFile: r.cfg.SSHKnownHostsFile,
		Username:          r.cfg.Username,
		Password:          r.cfg.Password,
	})
}

func jsonStringAt(data []byte, key string) string {
	if len(data) == 0 || key == "" {
		return ""
	}
	return gjson.GetBytes(data, key).String()
}

func importGitTree(ctx context.Context, tree *object.Tree, prefix, destination string, w *workspace.Workspace, overwrite bool, maxBytes int64, total *int64) error {
	return gitshared.MaterializeTree(ctx, tree, path.Join(destination, prefix), gitshared.SnapshotLimits{MaxBytes: maxBytes}, func(_ context.Context, name string, data []byte, mode os.FileMode) error {
		if err := w.ImportFile(name, data, mode, overwrite); err != nil {
			return fmt.Errorf("import Git file %q: %w", name, err)
		}
		*total += int64(len(data))
		return nil
	})
}
