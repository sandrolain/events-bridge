package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	stdhttp "net/http"
	"net/url"
	"os"
	"path"
	"strings"

	git "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/go-git/go-git/v5/plumbing/transport/client"
	githttp "github.com/go-git/go-git/v5/plumbing/transport/http"
	"github.com/go-git/go-git/v5/plumbing/transport/ssh"
	"github.com/sandrolain/events-bridge/src/common/secrets"
	"github.com/sandrolain/events-bridge/src/connectors"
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
	if ref.ref != "" && !isCommitHash(ref.ref) {
		options.ReferenceName = plumbing.NewBranchReferenceName(ref.ref)
		options.SingleBranch = true
	}
	var repository *git.Repository
	if r.cloneRepository != nil {
		repository, err = r.cloneRepository(ctx, cloneDir, options)
	} else {
		repository, err = git.PlainCloneContext(ctx, cloneDir, false, options)
	}
	if err != nil {
		return fmt.Errorf("clone allowed Git repository %q: %w", canonical, err)
	}
	commitID := ref.ref
	var commit *object.Commit
	if commitID != "" && isCommitHash(commitID) {
		commit, err = repository.CommitObject(plumbing.NewHash(commitID))
	} else {
		var head *plumbing.Reference
		head, err = repository.Head()
		if err == nil {
			commit, err = repository.CommitObject(head.Hash())
		}
	}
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
	if ref != "" && !isCommitHash(ref) {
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
	if r.cfg.SSHKeyFile != "" {
		passphrase := ""
		if r.cfg.SSHKeyPassphrase != "" {
			var err error
			passphrase, err = secrets.Resolve(r.cfg.SSHKeyPassphrase)
			if err != nil {
				return nil, err
			}
		}
		key, err := ssh.NewPublicKeysFromFile("git", r.cfg.SSHKeyFile, passphrase)
		if err != nil {
			return nil, err
		}
		if r.cfg.SSHKnownHostsFile != "" {
			key.HostKeyCallback, err = ssh.NewKnownHostsCallback(r.cfg.SSHKnownHostsFile)
			if err != nil {
				return nil, err
			}
		}
		return key, nil
	}
	if r.cfg.Username != "" && r.cfg.Password != "" {
		password, err := secrets.Resolve(r.cfg.Password)
		if err != nil {
			return nil, err
		}
		return &githttp.BasicAuth{Username: r.cfg.Username, Password: password}, nil
	}
	return nil, nil
}

func isCommitHash(value string) bool {
	if len(value) != len(plumbing.ZeroHash.String()) {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func jsonStringAt(data []byte, key string) string {
	if len(data) == 0 || key == "" {
		return ""
	}
	return gjson.GetBytes(data, key).String()
}

func importGitTree(ctx context.Context, tree *object.Tree, prefix, destination string, w *workspace.Workspace, overwrite bool, maxBytes int64, total *int64) error {
	for _, entry := range tree.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !fs.ValidPath(entry.Name) || strings.Contains(entry.Name, "/") || entry.Name == "." {
			return fmt.Errorf("git tree contains invalid path component %q", entry.Name)
		}
		if err := importGitEntry(ctx, tree, entry, prefix, destination, w, overwrite, maxBytes, total); err != nil {
			return err
		}
	}
	return nil
}

func importGitEntry(ctx context.Context, tree *object.Tree, entry object.TreeEntry, prefix, destination string, w *workspace.Workspace, overwrite bool, maxBytes int64, total *int64) error {
	name := path.Join(prefix, entry.Name)
	switch entry.Mode {
	case filemode.Dir:
		nested, err := tree.Tree(entry.Name)
		if err != nil {
			return fmt.Errorf("read Git directory %q: %w", name, err)
		}
		return importGitTree(ctx, nested, name, destination, w, overwrite, maxBytes, total)
	case filemode.Submodule, filemode.Symlink:
		return fmt.Errorf("git snapshot contains unsupported entry %q", name)
	default:
		return importGitFile(tree, entry, name, destination, w, overwrite, maxBytes, total)
	}
}

func importGitFile(tree *object.Tree, entry object.TreeEntry, name, destination string, w *workspace.Workspace, overwrite bool, maxBytes int64, total *int64) error {
	file, err := tree.File(entry.Name)
	if err != nil {
		return fmt.Errorf("read Git file %q: %w", name, err)
	}
	remaining := maxBytes - *total
	if file.Size > remaining {
		return fmt.Errorf("git snapshot exceeds %d bytes at %q", maxBytes, name)
	}
	reader, err := file.Reader()
	if err != nil {
		return fmt.Errorf("open Git file %q: %w", name, err)
	}
	data, readErr := io.ReadAll(io.LimitReader(reader, remaining+1))
	closeErr := reader.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return fmt.Errorf("read Git file %q: %w", name, err)
	}
	if int64(len(data)) > remaining {
		return fmt.Errorf("git snapshot exceeds %d bytes at %q", maxBytes, name)
	}
	target := path.Join(destination, name)
	mode := os.FileMode(0o600)
	if entry.Mode == filemode.Executable {
		mode = 0o700
	}
	if err := w.ImportFile(target, data, mode, overwrite); err != nil {
		return fmt.Errorf("import Git file %q: %w", target, err)
	}
	*total += int64(len(data))
	return nil
}
