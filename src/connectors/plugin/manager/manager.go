package manager

import (
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
)

var (
	globManagerMu sync.Mutex
	globManager   *PluginManager
)

func GetPluginManager() (res *PluginManager, err error) {
	globManagerMu.Lock()
	defer globManagerMu.Unlock()
	if globManager != nil {
		return globManager, nil
	}
	globManager, err = NewPluginManager()
	if err != nil {
		return nil, fmt.Errorf("cannot create plugin manager: %w", err)
	}
	return globManager, nil
}

func NewPluginManager() (res *PluginManager, err error) {
	l := slog.Default().With("context", "Plugin Manager")
	l.Info("starting plugin manager")
	return &PluginManager{slog: l, plugins: make(map[string]*Plugin), refs: make(map[*Plugin]int)}, nil
}

var DefaultTimeout = 5 * time.Second

type PluginManager struct {
	slog    *slog.Logger
	mu      sync.Mutex
	plugins map[string]*Plugin
	refs    map[*Plugin]int
	server  *grpc.Server
}

func pluginKey(cfg PluginConfig) string { return cfg.Scope + "\x00" + cfg.Name }

func (p *PluginManager) Stop() error {
	p.mu.Lock()
	plugins := make([]*Plugin, 0, len(p.plugins))
	for _, plugin := range p.plugins {
		plugins = append(plugins, plugin)
	}
	p.plugins = make(map[string]*Plugin)
	p.refs = make(map[*Plugin]int)
	p.mu.Unlock()
	for _, plugin := range plugins {
		plugin.Stop()
	}
	if p.server != nil {
		p.server.Stop()
	}
	return nil
}

func (p *PluginManager) GetOrCreatePlugin(cfg PluginConfig, start bool) (plg *Plugin, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ensureMapsLocked()
	key := pluginKey(cfg)
	plg = p.plugins[key]
	if plg == nil {
		plg, err = p.createPluginLocked(cfg)
		if err != nil {
			return nil, err
		}
		if start {
			if err = plg.Start(); err != nil {
				delete(p.plugins, key)
				delete(p.refs, plg)
				plg.Stop()
				return nil, err
			}
		}
	}
	p.refs[plg]++
	return plg, nil
}

func (p *PluginManager) CreatePlugin(cfg PluginConfig) (plg *Plugin, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ensureMapsLocked()
	return p.createPluginLocked(cfg)
}

func (p *PluginManager) ensureMapsLocked() {
	if p.plugins == nil {
		p.plugins = make(map[string]*Plugin)
	}
	if p.refs == nil {
		p.refs = make(map[*Plugin]int)
	}
}

func (p *PluginManager) createPluginLocked(cfg PluginConfig) (*Plugin, error) {
	key := pluginKey(cfg)
	p.slog.Info("creating plugin", "id", cfg.Name)
	if _, ok := p.plugins[key]; ok {
		return nil, fmt.Errorf("plugin with ID %s already exists", cfg.Name)
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	id := uuid.New().String()
	p.slog.Info("creating plugin", "id", id, "protocol", cfg.Protocol)
	plg := &Plugin{Config: cfg, ID: id, slog: p.slog.With("plugin", cfg.Name, "id", id), timeout: timeout}
	p.plugins[key] = plg
	return plg, nil
}

func (p *PluginManager) ReleasePlugin(plugin *Plugin) {
	if plugin == nil {
		return
	}
	p.mu.Lock()
	refs, ok := p.refs[plugin]
	if !ok {
		p.mu.Unlock()
		return
	}
	if refs > 1 {
		p.refs[plugin] = refs - 1
		p.mu.Unlock()
		return
	}
	delete(p.refs, plugin)
	delete(p.plugins, pluginKey(plugin.Config))
	p.mu.Unlock()
	plugin.Stop()
}

func (p *PluginManager) GetPlugin(id string) (res *Plugin, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	res = p.plugins["\x00"+id]
	if res == nil {
		err = fmt.Errorf("plugin not found")
	}
	return
}
