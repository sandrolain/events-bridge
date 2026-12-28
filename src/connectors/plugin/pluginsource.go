package main

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/connectors/plugin/manager"
	"github.com/sandrolain/events-bridge/src/message"
)

var _ connectors.Source = &PluginSource{}

type SourceConfig struct {
	Plugin manager.PluginConfig `mapstructure:"plugin" validate:"required"`
	Config map[string]string    `mapstructure:"config"`
}

func (c *SourceConfig) SetScope(scope string) { c.Plugin.Scope = scope }

type PluginSource struct {
	connectors.FaultGuard
	cfg       *SourceConfig
	slog      *slog.Logger
	plg       *manager.Plugin
	mgr       *manager.PluginManager
	close     func()
	done      chan struct{}
	closeOnce sync.Once
}

func NewSourceConfig() any {
	return new(SourceConfig)
}

func NewSource(anyCfg any) (connectors.Source, error) {
	cfg, ok := anyCfg.(*SourceConfig)
	if !ok {
		return nil, fmt.Errorf("invalid config type: %T", anyCfg)
	}

	mgr, err := manager.GetPluginManager()
	if err != nil {
		return nil, fmt.Errorf("cannot get plugin manager: %w", err)
	}

	plg, err := mgr.GetOrCreatePlugin(cfg.Plugin, true)
	if err != nil {
		return nil, fmt.Errorf("cannot get plugin %s: %w", cfg.Plugin.Name, err)
	}

	ps := &PluginSource{
		cfg:  cfg,
		slog: slog.Default().With("context", "Plugin Source", "id", cfg.Plugin.Name),
		plg:  plg,
		mgr:  mgr,
	}
	return ps, nil
}

func (s *PluginSource) Produce(ctx context.Context, buffer int) (<-chan *message.RunnerMessage, error) {
	s.slog = connectors.LoggerFromContext(ctx)
	s.slog.Info("starting plugin source", "id", s.cfg.Plugin.Name, "exec", s.cfg.Plugin.Exec)

	c, closeSource, err := s.plg.Source(buffer, s.cfg.Config, func(err error) {
		s.Fail("plugin source stream", err)
	})
	s.close = closeSource

	if err != nil {
		return nil, fmt.Errorf("failed to start plugin source: %w", err)
	}

	res := make(chan *message.RunnerMessage, buffer)
	s.done = make(chan struct{})
	go func() {
		defer s.Recover("plugin source receiver")
		defer close(res)
		for m := range c {
			select {
			case res <- message.NewRunnerMessage(m):
			case <-s.done:
				return
			}
		}
	}()

	return res, nil
}

func (s *PluginSource) Close() error {
	s.closeOnce.Do(func() {
		if s.close != nil {
			s.close()
		}
		if s.done != nil {
			close(s.done)
		}
		if s.plg != nil {
			s.mgr.ReleasePlugin(s.plg)
		}
	})
	return nil
}

// StableEventID marks GetID as usable for deduplication.
func (*PluginSource) StableEventID() {}
