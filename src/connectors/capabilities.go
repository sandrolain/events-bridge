package connectors

// RunnerCapabilities describes optional behavior that a configured runner supports. The bridge
// checks it before it wires a feature, instead of asserting each optional interface by hand.
type RunnerCapabilities struct {
	// TracePropagation is true when the runner injects W3C Trace Context into its carrier.
	TracePropagation bool
	// Services is true when the runner accepts per-runner service grants.
	Services bool
}

// RunnerCapabilitiesProvider is implemented by runners that report their capabilities directly.
type RunnerCapabilitiesProvider interface {
	RunnerCapabilities() RunnerCapabilities
}

// RunnerCapabilitiesOf returns the capabilities of a runner. A runner that does not implement
// RunnerCapabilitiesProvider is described by the optional interfaces it does implement.
func RunnerCapabilitiesOf(runner Runner) RunnerCapabilities {
	if provider, ok := runner.(RunnerCapabilitiesProvider); ok {
		return provider.RunnerCapabilities()
	}
	var capabilities RunnerCapabilities
	if provider, ok := runner.(TracePropagationProvider); ok {
		capabilities.TracePropagation = provider.TracePropagationSupported()
	}
	if _, ok := runner.(ServiceConsumer); ok {
		capabilities.Services = true
	}
	return capabilities
}
