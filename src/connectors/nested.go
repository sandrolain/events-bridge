package connectors

// NestedPlugin describes another connector configuration contained in plugin options.
type NestedPlugin struct {
	Name         string
	Type         string
	Options      map[string]any
	Method       string
	ConfigMethod string
}

// NestedPluginProvider is implemented by plugin configurations that reference other plugins.
type NestedPluginProvider interface {
	NestedPlugins() []NestedPlugin
}
