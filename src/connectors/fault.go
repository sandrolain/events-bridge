package connectors

import (
	"fmt"
	"log/slog"
	"runtime"
	"runtime/debug"
	"sync"
)

// FaultGuard reports fatal connector faults to the bridge without exposing their values.
// Embed it in connectors that need to report failures from their own goroutines.
type FaultGuard struct {
	mu      sync.RWMutex
	handler func(error)
}

// FaultAware is optionally implemented by connectors that can report asynchronous faults.
type FaultAware interface {
	SetFaultHandler(func(error))
}

// SetFaultHandler sets the callback used for fatal faults. It is safe to call concurrently.
func (g *FaultGuard) SetFaultHandler(handler func(error)) {
	g.mu.Lock()
	g.handler = handler
	g.mu.Unlock()
}

// Recover reports a panic to the configured handler when deferred directly.
// Without a handler, the original panic is raised again.
func (g *FaultGuard) Recover(operation string, beforeReport ...func()) {
	value := recover()
	if value == nil {
		return
	}
	for _, callback := range beforeReport {
		callback()
	}
	logFaultPanic(operation, value)
	if handler := g.faultHandler(); handler != nil {
		handler(fmt.Errorf("connector fault during %s", operation))
		return
	}
	panic(value)
}

// Fail reports a fatal non-panic error. Without a handler, it only logs the fault.
func (g *FaultGuard) Fail(operation string, err error) {
	if err == nil {
		return
	}
	slog.Default().Error("connector fault", "operation", operation, "error_type", fmt.Sprintf("%T", err))
	if handler := g.faultHandler(); handler != nil {
		handler(fmt.Errorf("connector fault during %s", operation))
	}
}

func (g *FaultGuard) faultHandler() func(error) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.handler
}

func logFaultPanic(operation string, value any) {
	fields := []any{"operation", operation, "panic_type", fmt.Sprintf("%T", value), "stack", string(debug.Stack())}
	if runtimeErr, ok := value.(runtime.Error); ok {
		fields = append(fields, "panic_message", runtimeErr.Error())
	}
	slog.Default().Error("recovered connector panic", fields...)
}
