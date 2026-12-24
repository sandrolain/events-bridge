package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/flosch/pongo2/v8"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

var _ connectors.Runner = (*TemplateRunner)(nil)

const formatJSON = "json"

// maxTemplateBytes bounds each template file, which is read whole before pongo2 applies its limits.
const maxTemplateBytes = 1 << 20

type RunnerConfig struct {
	Template       string `mapstructure:"template"`
	Path           string `mapstructure:"path"`
	InputFormat    string `mapstructure:"inputFormat" default:"json"`
	MetadataKey    string `mapstructure:"metadataKey"`
	Autoescape     bool   `mapstructure:"autoescape" default:"false"`
	MaxSteps       int    `mapstructure:"maxSteps" default:"100000"`
	MaxOutputBytes int    `mapstructure:"maxOutputBytes" default:"1048576"`
	MaxValueBytes  int    `mapstructure:"maxValueBytes" default:"65536"`
}

func (c *RunnerConfig) validate() error {
	if (c.Template == "") == (c.Path == "") {
		return fmt.Errorf("exactly one of template or path must be configured")
	}
	if c.InputFormat != "" && c.InputFormat != formatJSON && c.InputFormat != "text" {
		return fmt.Errorf("inputFormat must be json or text")
	}
	if c.MaxSteps <= 0 || c.MaxOutputBytes <= 0 || c.MaxValueBytes <= 0 {
		return fmt.Errorf("maxSteps, maxOutputBytes, and maxValueBytes must be greater than zero")
	}
	return nil
}

func NewRunnerConfig() any {
	return &RunnerConfig{InputFormat: formatJSON, MaxSteps: 100000, MaxOutputBytes: 1048576, MaxValueBytes: 65536}
}

type TemplateRunner struct {
	template *pongo2.Template
	cfg      RunnerConfig
	root     *os.Root
}

func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*RunnerConfig)
	if !ok || cfg == nil {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.InputFormat == "" {
		cfg.InputFormat = formatJSON
	}
	runner := &TemplateRunner{cfg: *cfg}
	var tpl *pongo2.Template
	var err error
	var set *pongo2.TemplateSet
	fileMode := cfg.Path != ""
	if cfg.Path != "" {
		abs, absErr := filepath.Abs(cfg.Path)
		if absErr != nil {
			return nil, fmt.Errorf("resolve template path: %w", absErr)
		}
		runner.root, err = os.OpenRoot(filepath.Dir(abs))
		if err != nil {
			return nil, fmt.Errorf("open template directory: %w", err)
		}
		set = pongo2.NewSet("events-bridge-template", rootedTemplateLoader{root: runner.root})
	} else {
		// Inline templates cannot load files: the file tags are banned and the loader is empty.
		set = pongo2.NewSet("events-bridge-template", pongo2.NewFSLoader(noFiles{}))
	}
	// Configure every sandbox control before creating the first template.
	if err = configureSet(set, cfg, fileMode); err != nil {
		if runner.root != nil {
			runner.closeRoot()
		}
		return nil, err
	}
	if fileMode {
		tpl, err = set.FromFile(filepath.Base(cfg.Path))
	} else {
		tpl, err = set.FromString(cfg.Template)
	}
	if err != nil {
		if runner.root != nil {
			runner.closeRoot()
		}
		return nil, fmt.Errorf("compile template: %w", err)
	}
	runner.template = tpl
	return runner, nil
}

// closeRoot releases the template directory when the runner cannot be built.
func (r *TemplateRunner) closeRoot() {
	if err := r.root.Close(); err != nil {
		slog.Warn("failed to close template directory", "error", err)
	}
}

func configureSet(set *pongo2.TemplateSet, cfg *RunnerConfig, fileMode bool) error {
	if err := set.BanTag("ssi"); err != nil {
		return err
	}
	if !fileMode {
		for _, tag := range []string{"include", "extends", "import"} {
			if err := set.BanTag(tag); err != nil {
				return err
			}
		}
	}
	if err := set.BanMethodCalls(); err != nil {
		return err
	}
	if err := set.SetLimits(pongo2.Limits{MaxSteps: cfg.MaxSteps, MaxOutputBytes: cfg.MaxOutputBytes, MaxValueBytes: cfg.MaxValueBytes}); err != nil {
		return err
	}
	set.SetAutoescape(cfg.Autoescape)
	return nil
}

type rootedTemplateLoader struct{ root *os.Root }

func (l rootedTemplateLoader) Abs(base, name string) string {
	if filepath.IsAbs(name) || strings.Contains(name, `\`) || hasParentTraversal(name) {
		return "../invalid-template-path"
	}
	joined := path.Clean(path.Join(path.Dir(filepath.ToSlash(base)), name))
	if joined == ".." || strings.HasPrefix(joined, "../") || strings.HasPrefix(joined, "/") {
		return "../invalid-template-path"
	}
	return joined
}

func hasParentTraversal(name string) bool {
	for _, part := range strings.Split(filepath.ToSlash(name), "/") {
		if part == ".." {
			return true
		}
	}
	return false
}

func (l rootedTemplateLoader) Get(name string) (io.Reader, error) {
	if name == "" || path.IsAbs(name) || hasParentTraversal(name) {
		return nil, fmt.Errorf("template path must stay inside configured directory")
	}
	// Opening a FIFO or device could block the runner, so only regular files are read.
	info, err := l.root.Stat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("template %q is not a regular file", name)
	}
	f, err := l.root.Open(name)
	if err != nil {
		return nil, err
	}
	content, readErr := io.ReadAll(io.LimitReader(f, maxTemplateBytes+1))
	if err := errors.Join(readErr, f.Close()); err != nil {
		return nil, err
	}
	if len(content) > maxTemplateBytes {
		return nil, fmt.Errorf("template %q exceeds %d bytes", name, maxTemplateBytes)
	}
	return bytes.NewReader(content), nil
}

// noFiles is the file system of inline templates.
type noFiles struct{}

func (noFiles) Open(name string) (fs.File, error) {
	return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
}

func (r *TemplateRunner) Process(ctx context.Context, msg *message.RunnerInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	metadata, raw, err := msg.GetMetadataAndData()
	if err != nil {
		return fmt.Errorf("read message: %w", err)
	}
	var data any
	if r.cfg.InputFormat == "text" {
		data = string(raw)
	} else {
		decoder := json.NewDecoder(strings.NewReader(string(raw)))
		decoder.UseNumber()
		if err := decoder.Decode(&data); err != nil {
			return message.Permanent(fmt.Errorf("decode JSON input: %w", err))
		}
		if decoder.Decode(new(any)) != io.EOF {
			return message.Permanent(fmt.Errorf("decode JSON input: trailing data"))
		}
		data = numbers(data)
	}
	credentials := make(map[string]struct{})
	for _, key := range msg.CredentialMetadataKeys() {
		credentials[strings.ToLower(key)] = struct{}{}
	}
	for _, key := range []string{"set-cookie", "x-api-key"} {
		credentials[key] = struct{}{}
	}
	visible := make(map[string]string, len(metadata))
	for key, value := range metadata {
		if _, secret := credentials[strings.ToLower(key)]; !secret {
			visible[key] = value
		}
	}
	// Pongo2's Execute API has no context parameter, so cancellation is checked
	// immediately before and after the synchronous render.
	output, err := r.template.Execute(pongo2.Context{"data": data, "metadata": visible})
	if err != nil {
		return fmt.Errorf("render template: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.cfg.MetadataKey != "" {
		msg.AddMetadata(r.cfg.MetadataKey, output)
	} else {
		msg.SetData([]byte(output))
	}
	return nil
}

// numbers turns decoded JSON numbers into Go numbers, so that templates can compare and add them.
// Integers that do not fit in int64 stay as their decimal text to keep every digit.
func numbers(value any) any {
	switch v := value.(type) {
	case json.Number:
		if i, err := v.Int64(); err == nil {
			return i
		}
		if strings.ContainsAny(v.String(), ".eE") {
			if f, err := v.Float64(); err == nil {
				return f
			}
		}
		return v.String()
	case map[string]any:
		for key, item := range v {
			v[key] = numbers(item)
		}
	case []any:
		for i, item := range v {
			v[i] = numbers(item)
		}
	}
	return value
}

func (r *TemplateRunner) Close() error {
	if r.root != nil {
		return r.root.Close()
	}
	return nil
}
