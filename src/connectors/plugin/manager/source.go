package manager

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/sandrolain/events-bridge/sdk/plugin/proto"
)

// Source opens the event stream of the plugin. The returned channel closes when the stream ends or
// the returned function is called. A gRPC stream cannot recover from an error: onError is called at
// most once, before the channel closes, if the stream fails without having been closed by the caller.
func (p *Plugin) Source(buffer int, config map[string]string, onError func(error)) (<-chan *PluginMessage, func(), error) {
	cfg := []*proto.Config{}
	for k, v := range config {
		cfg = append(cfg, &proto.Config{
			Name:  k,
			Value: v,
		})
	}

	ctx, cancel := context.WithCancel(context.Background())

	stream, e := p.client.Source(ctx, &proto.SourceReq{
		Configs: cfg,
	})
	if e != nil {
		cancel()
		return nil, nil, fmt.Errorf("failed to execute input: %w", e)
	}

	resChan := make(chan *PluginMessage, buffer)
	stopChan := make(chan struct{})

	var closeOnce sync.Once
	closeFn := func() {
		closeOnce.Do(func() {
			close(stopChan)
			cancel()
		})
	}

	go func() {
		defer close(resChan)
		for {
			select {
			case <-stopChan:
				return
			default:
				streamRes, e := stream.Recv()
				if e != nil {
					if !errors.Is(e, io.EOF) && ctx.Err() == nil {
						p.slog.Error("failed to receive input, stopping source", "error", e)
						onError(e)
					}
					closeFn()
					return
				}
				msg := &PluginMessage{
					res:     streamRes,
					client:  p.client,
					timeout: p.timeout,
				}
				select {
				case resChan <- msg:
				case <-stopChan:
					return
				}
			}
		}
	}()

	return resChan, closeFn, nil
}
