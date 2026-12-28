package main

import (
	"context"
	"fmt"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/connectors/function/internal/invoke"
	"github.com/sandrolain/events-bridge/src/message"
)

var _ connectors.Runner = (*FunctionRunner)(nil)

// FunctionRunner calls one function. A missing function does not stop the bridge: its calls fail with
// a temporary error until it exists.
type FunctionRunner struct {
	cfg    *RunnerConfig
	client *invoke.Client
}

func NewRunnerConfig() any { return new(RunnerConfig) }

func NewRunner(anyCfg any) (connectors.Runner, error) {
	cfg, ok := anyCfg.(*RunnerConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}
	if err := validateRunnerConfig(cfg); err != nil {
		return nil, err
	}
	return &FunctionRunner{
		cfg: cfg,
		client: invoke.New(invoke.Config{
			SocketDir: cfg.SocketDir, Name: cfg.Name, Timeout: cfg.Timeout,
			MaxResponseBytes: cfg.MaxResponseBytes,
		}),
	}, nil
}

func (r *FunctionRunner) Process(ctx context.Context, input *message.RunnerInput) error {
	metadata, data, err := input.GetMetadataAndData()
	if err != nil {
		return fmt.Errorf("read event for function %q: %w", r.cfg.Name, err)
	}
	header, err := encodeMetadata(selectMetadata(metadata, input.CredentialMetadataKeys(), r.cfg.ForwardMetadata))
	if err != nil {
		return message.Permanent(fmt.Errorf("function %q: %w", r.cfg.Name, err))
	}
	request := invoke.Request{
		EventID: eventID(input.GetID()), Metadata: header, Body: data, Trace: message.W3CTraceHeaders(ctx),
	}
	if original := input.GetHTTPRequest(); original != nil {
		request.Query = original.Query
	}
	response, err := r.client.Invoke(ctx, request)
	if err != nil {
		return err
	}
	return r.applyResponse(input, response)
}

func (r *FunctionRunner) applyResponse(input *message.RunnerInput, response invoke.Response) error {
	reply := response.Header.Get("Eb-Reply") == "true"
	if !reply {
		if err := statusError(r.cfg.Name, response.Status); err != nil {
			return err
		}
	} else if response.Status < 200 || response.Status > 599 {
		return message.Permanent(fmt.Errorf("function %q replied with invalid status %d", r.cfg.Name, response.Status))
	}
	metadata, err := decodeMetadata(response.Header.Get("Eb-Metadata"))
	if err != nil {
		return message.Permanent(fmt.Errorf("function %q returned status %d: %w", r.cfg.Name, response.Status, err))
	}
	if reply {
		input.SetResponse(&message.Response{
			StatusCode: response.Status, Headers: replyHeaders(response.Header), Body: response.Body,
		})
	} else {
		input.SetData(response.Body)
	}
	if len(metadata) > 0 {
		input.MergeMetadata(metadata)
	}
	return nil
}

// Close has nothing to release: every call uses its own connection.
func (*FunctionRunner) Close() error { return nil }
