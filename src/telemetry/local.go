package telemetry

import (
	"fmt"
	"os"
	"reflect"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/shirou/gopsutil/v4/process"
)

const (
	localOutcomeFailed  = "failed"
	localOutcomeUnknown = "unknown"
)

type BoundaryObserver interface {
	EventAdmitted()
	Publication(outcome string)
}

type CompositeObserver struct {
	observers []Observer
}

func NewCompositeObserver(observers ...Observer) Observer {
	active := make([]Observer, 0, len(observers))
	for _, observer := range observers {
		if observer == nil {
			continue
		}
		value := reflect.ValueOf(observer)
		switch value.Kind() {
		case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
			if value.IsNil() {
				continue
			}
		}
		active = append(active, observer)
	}
	if len(active) == 0 {
		return NoopObserver()
	}
	return CompositeObserver{observers: active}
}

// ForPipeline returns an observer scoped to one pipeline while reusing its instruments.
func ForPipeline(observer Observer, name string) Observer {
	if name == "" {
		return observer
	}
	switch current := observer.(type) {
	case *metrics:
		return current.ForPipeline(name)
	case *LocalMetrics:
		return current.ForPipeline(name)
	case CompositeObserver:
		observers := make([]Observer, len(current.observers))
		for i, child := range current.observers {
			observers[i] = ForPipeline(child, name)
		}
		return CompositeObserver{observers: observers}
	default:
		return observer
	}
}

func (c CompositeObserver) Enabled() bool {
	for _, observer := range c.observers {
		if observer.Enabled() {
			return true
		}
	}
	return false
}

func (c CompositeObserver) ShutdownTimeout() time.Duration {
	var timeout time.Duration
	for _, observer := range c.observers {
		if candidate := observer.ShutdownTimeout(); candidate > timeout {
			timeout = candidate
		}
	}
	return timeout
}

func (c CompositeObserver) RunnerCall(index int, runnerType string, duration time.Duration) {
	for _, observer := range c.observers {
		observer.RunnerCall(index, runnerType, duration)
	}
}

func (c CompositeObserver) RunnerInFlight(index int, runnerType string, delta int64) {
	for _, observer := range c.observers {
		observer.RunnerInFlight(index, runnerType, delta)
	}
}

func (c CompositeObserver) RunnerWaiting(index int, runnerType string, delta int64) {
	for _, observer := range c.observers {
		if o, ok := observer.(RunnerWaitObserver); ok {
			o.RunnerWaiting(index, runnerType, delta)
		}
	}
}

func (c CompositeObserver) RunnerOutcome(index int, runnerType, outcome string) {
	for _, observer := range c.observers {
		observer.RunnerOutcome(index, runnerType, outcome)
	}
}

func (c CompositeObserver) PipelineDuration(outcome string, duration time.Duration) {
	for _, observer := range c.observers {
		observer.PipelineDuration(outcome, duration)
	}
}

func (c CompositeObserver) Settlement(sourceType, operation, capability, result string) {
	for _, observer := range c.observers {
		observer.Settlement(sourceType, operation, capability, result)
	}
}

func (c CompositeObserver) PipelineRestart(name string) {
	for _, observer := range c.observers {
		if lifecycle, ok := observer.(PipelineLifecycleObserver); ok {
			lifecycle.PipelineRestart(name)
		}
	}
}

func (c CompositeObserver) PipelineState(name, state string) {
	for _, observer := range c.observers {
		if lifecycle, ok := observer.(PipelineLifecycleObserver); ok {
			lifecycle.PipelineState(name, state)
		}
	}
}

func (c CompositeObserver) EventAdmitted() {
	for _, observer := range c.observers {
		if boundary, ok := observer.(BoundaryObserver); ok {
			boundary.EventAdmitted()
		}
	}
}

func (c CompositeObserver) Publication(outcome string) {
	for _, observer := range c.observers {
		if boundary, ok := observer.(BoundaryObserver); ok {
			boundary.Publication(outcome)
		}
	}
}

func (c CompositeObserver) HTTPRequestQueue(duration time.Duration) {
	for _, observer := range c.observers {
		if requestObserver, ok := observer.(RequestMetricsObserver); ok {
			requestObserver.HTTPRequestQueue(duration)
		}
	}
}

func (c CompositeObserver) HTTPRequestOutcome(outcome string) {
	for _, observer := range c.observers {
		if requestObserver, ok := observer.(RequestMetricsObserver); ok {
			requestObserver.HTTPRequestOutcome(outcome)
		}
	}
}

func (c CompositeObserver) HTTPRequestSaturation(reason string) {
	for _, observer := range c.observers {
		if requestObserver, ok := observer.(RequestMetricsObserver); ok {
			requestObserver.HTTPRequestSaturation(reason)
		}
	}
}

type LocalMetrics struct {
	mu               sync.Mutex
	window           time.Duration
	interval         time.Duration
	maxSamples       int
	process          *process.Process
	current          metricDelta
	afterReplyDepth  int64
	inFlight         map[string]int64
	samples          []MetricSample
	stop             chan struct{}
	done             chan struct{}
	stopOnce         sync.Once
	pipelineStates   map[string]string
	pipelineRestarts map[string]int64
	pipeline         string
	root             *LocalMetrics
	children         map[string]*LocalMetrics
	brokerReader     func() BrokerStats
	brokerReaderMu   sync.RWMutex
}

type PipelineSnapshot struct {
	Pipeline string `json:"pipeline"`
	State    string `json:"state"`
	Restarts int64  `json:"restarts"`
}

type metricDelta struct {
	afterReplyOutcomes map[string]int64
	onFailureOutcomes  map[string]int64
	dedupOutcomes      map[string]int64
	admitted           int64
	pipelineOutcomes   map[string]int64
	runnerMetrics      map[string]*RunnerMetricSample
	publications       map[string]int64
	eventEmits         map[string]int64
	settlements        map[string]int64
	pipelineDurations  int64
	pipelineTotal      time.Duration
	httpQueueCount     int64
	httpQueueTotal     time.Duration
	httpOutcomes       map[string]int64
	httpSaturation     map[string]int64
}

type MetricSample struct {
	Pipeline                 string                        `json:"pipeline,omitempty"`
	AfterReplyOutcomes       map[string]int64              `json:"afterReplyOutcomes"`
	AfterReplyQueueDepth     int64                         `json:"afterReplyQueueDepth"`
	OnFailureOutcomes        map[string]int64              `json:"onFailureOutcomes"`
	DeduplicationOutcomes    map[string]int64              `json:"deduplicationOutcomes"`
	At                       time.Time                     `json:"at"`
	Admitted                 int64                         `json:"admitted"`
	PipelineOutcomes         map[string]int64              `json:"pipelineOutcomes"`
	Runners                  map[string]RunnerMetricSample `json:"runners"`
	Publications             map[string]int64              `json:"publications"`
	EventEmits               map[string]int64              `json:"eventEmits"`
	BrokerQueues             map[string]BrokerQueueStats   `json:"brokerQueues"`
	BrokerCommits            uint64                        `json:"brokerCommits"`
	BrokerCommitErrors       uint64                        `json:"brokerCommitErrors"`
	BrokerCheckpointFailures uint64                        `json:"brokerCheckpointFailures"`
	Settlements              map[string]int64              `json:"settlements"`
	PipelineDurationCount    int64                         `json:"pipelineDurationCount"`
	PipelineDurationTotalMS  float64                       `json:"pipelineDurationTotalMs"`
	HTTPRequestQueueCount    int64                         `json:"httpRequestQueueCount"`
	HTTPRequestQueueTotalMS  float64                       `json:"httpRequestQueueTotalMs"`
	HTTPRequestOutcomes      map[string]int64              `json:"httpRequestOutcomes"`
	HTTPSaturation           map[string]int64              `json:"httpSaturation"`
	HeapAllocBytes           uint64                        `json:"heapAllocBytes"`
	ProcessRSSBytes          uint64                        `json:"processRssBytes"`
	RSSAvailable             bool                          `json:"rssAvailable"`
}

type RunnerMetricSample struct {
	Calls           int64            `json:"calls"`
	DurationCount   int64            `json:"durationCount"`
	DurationTotalMS float64          `json:"durationTotalMs"`
	DurationMaxMS   float64          `json:"durationMaxMs"`
	InFlight        int64            `json:"inFlight"`
	Outcomes        map[string]int64 `json:"outcomes"`
}

type MetricsSnapshot struct {
	WindowMS         int64          `json:"windowMs"`
	SampleIntervalMS int64          `json:"sampleIntervalMs"`
	Samples          []MetricSample `json:"samples"`
}

func NewLocalMetrics(window, interval time.Duration) (*LocalMetrics, error) {
	if window <= 0 || interval <= 0 || interval > window {
		return nil, fmt.Errorf("local metrics interval and window must be positive, with interval no larger than window")
	}
	pid := os.Getpid()
	if pid < 1 || uint64(pid) > uint64(1<<31-1) {
		return nil, fmt.Errorf("process id %d is outside the supported range", pid)
	}
	proc, err := process.NewProcess(int32(pid))
	if err != nil {
		return nil, fmt.Errorf("create process metrics reader: %w", err)
	}
	maxSamples := int((window + interval - 1) / interval)
	metrics := &LocalMetrics{
		window:           window,
		interval:         interval,
		maxSamples:       maxSamples,
		process:          proc,
		inFlight:         make(map[string]int64),
		pipelineStates:   make(map[string]string),
		pipelineRestarts: make(map[string]int64),
		children:         make(map[string]*LocalMetrics),
		stop:             make(chan struct{}),
		done:             make(chan struct{}),
	}
	metrics.start()
	return metrics, nil
}

func (m *LocalMetrics) Enabled() bool { return true }

func (m *LocalMetrics) ShutdownTimeout() time.Duration { return 5 * time.Second }

func (m *LocalMetrics) EventAdmitted() {
	m.mu.Lock()
	m.current.admitted++
	m.mu.Unlock()
}

func (m *LocalMetrics) Publication(outcome string) {
	if outcome != afterReplySucceeded && outcome != localOutcomeFailed {
		outcome = localOutcomeUnknown
	}
	m.mu.Lock()
	if m.current.publications == nil {
		m.current.publications = make(map[string]int64)
	}
	m.current.publications[outcome]++
	m.mu.Unlock()
}

func (m *LocalMetrics) EventEmit(outcome string) {
	outcome = normalizeEventEmitOutcome(outcome)
	m.mu.Lock()
	if m.current.eventEmits == nil {
		m.current.eventEmits = make(map[string]int64)
	}
	m.current.eventEmits[outcome]++
	m.mu.Unlock()
}

func (m *LocalMetrics) RunnerCall(index int, runnerType string, duration time.Duration) {
	m.mu.Lock()
	metric := m.runner(index, runnerType)
	metric.Calls++
	metric.DurationCount++
	metric.DurationTotalMS += float64(duration) / float64(time.Millisecond)
	if duration > time.Duration(metric.DurationMaxMS*float64(time.Millisecond)) {
		metric.DurationMaxMS = float64(duration) / float64(time.Millisecond)
	}
	m.mu.Unlock()
}

func (m *LocalMetrics) RunnerInFlight(index int, runnerType string, delta int64) {
	m.mu.Lock()
	m.inFlight[runnerKey(index, runnerType)] += delta
	m.mu.Unlock()
}

func (m *LocalMetrics) RunnerOutcome(index int, runnerType, outcome string) {
	m.mu.Lock()
	metric := m.runner(index, runnerType)
	metric.Outcomes[outcome]++
	m.mu.Unlock()
}

func (m *LocalMetrics) PipelineDuration(outcome string, duration time.Duration) {
	m.mu.Lock()
	if m.current.pipelineOutcomes == nil {
		m.current.pipelineOutcomes = make(map[string]int64)
	}
	m.current.pipelineOutcomes[outcome]++
	m.current.pipelineDurations++
	m.current.pipelineTotal += duration
	m.mu.Unlock()
}

func (m *LocalMetrics) HTTPRequestQueue(duration time.Duration) {
	m.mu.Lock()
	m.current.httpQueueCount++
	m.current.httpQueueTotal += duration
	m.mu.Unlock()
}

func (m *LocalMetrics) HTTPRequestOutcome(outcome string) {
	outcome = normalizeRequestOutcome(outcome)
	m.mu.Lock()
	if m.current.httpOutcomes == nil {
		m.current.httpOutcomes = make(map[string]int64)
	}
	m.current.httpOutcomes[outcome]++
	m.mu.Unlock()
}

func (m *LocalMetrics) HTTPRequestSaturation(reason string) {
	reason = normalizeSaturationReason(reason)
	m.mu.Lock()
	if m.current.httpSaturation == nil {
		m.current.httpSaturation = make(map[string]int64)
	}
	m.current.httpSaturation[reason]++
	m.mu.Unlock()
}

func (m *LocalMetrics) Settlement(sourceType, operation, capability, result string) {
	key := sourceType + "/" + operation + "/" + capability + "/" + result
	m.mu.Lock()
	if m.current.settlements == nil {
		m.current.settlements = make(map[string]int64)
	}
	m.current.settlements[key]++
	m.mu.Unlock()
}

func (m *LocalMetrics) Snapshot() MetricsSnapshot {
	m.mu.Lock()
	samples := make([]MetricSample, len(m.samples))
	for i, sample := range m.samples {
		samples[i] = cloneMetricSample(sample)
	}
	children := make([]*LocalMetrics, 0, len(m.children))
	for _, child := range m.children {
		children = append(children, child)
	}
	m.mu.Unlock()
	for _, child := range children {
		child.mu.Lock()
		for _, sample := range child.samples {
			samples = append(samples, cloneMetricSample(sample))
		}
		child.mu.Unlock()
	}
	sort.Slice(samples, func(i, j int) bool {
		if samples[i].At.Equal(samples[j].At) {
			return samples[i].Pipeline < samples[j].Pipeline
		}
		return samples[i].At.Before(samples[j].At)
	})
	return MetricsSnapshot{
		WindowMS:         m.window.Milliseconds(),
		SampleIntervalMS: m.interval.Milliseconds(),
		Samples:          samples,
	}
}

func (m *LocalMetrics) Shutdown() error {
	m.stopOnce.Do(func() { close(m.stop) })
	select {
	case <-m.done:
		return nil
	case <-time.After(m.ShutdownTimeout()):
		return fmt.Errorf("local metrics sampler did not stop within %s", m.ShutdownTimeout())
	}
}

func (m *LocalMetrics) PipelineState(name, state string) {
	if m.root != nil {
		m.root.PipelineState(name, state)
		return
	}
	m.mu.Lock()
	m.pipelineStates[name] = state
	m.mu.Unlock()
}

func (m *LocalMetrics) PipelineRestart(name string) {
	if m.root != nil {
		m.root.PipelineRestart(name)
		return
	}
	m.mu.Lock()
	m.pipelineRestarts[name]++
	m.mu.Unlock()
}

func (m *LocalMetrics) Pipelines() []PipelineSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make([]PipelineSnapshot, 0, len(m.pipelineStates))
	for name, state := range m.pipelineStates {
		result = append(result, PipelineSnapshot{Pipeline: name, State: state, Restarts: m.pipelineRestarts[name]})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Pipeline < result[j].Pipeline })
	return result
}

func (m *LocalMetrics) ForPipeline(name string) *LocalMetrics {
	if name == "" {
		return m
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if child := m.children[name]; child != nil {
		return child
	}
	child := &LocalMetrics{window: m.window, interval: m.interval, maxSamples: m.maxSamples, process: m.process,
		inFlight: make(map[string]int64), stop: m.stop, done: m.done, pipeline: name,
		root: m, children: make(map[string]*LocalMetrics)}
	m.children[name] = child
	return child
}

func (m *LocalMetrics) start() {
	go func() {
		defer close(m.done)
		ticker := time.NewTicker(m.interval)
		defer ticker.Stop()
		for {
			select {
			case <-m.stop:
				return
			case at := <-ticker.C:
				m.sample(at)
			}
		}
	}()
}

func (m *LocalMetrics) sample(at time.Time) {
	var brokerStats BrokerStats
	if m.root == nil {
		m.brokerReaderMu.RLock()
		reader := m.brokerReader
		m.brokerReaderMu.RUnlock()
		if reader != nil {
			brokerStats = reader()
		}
	}
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	processMemory, err := m.process.MemoryInfo()

	m.mu.Lock()
	defer m.mu.Unlock()
	sample := MetricSample{
		Pipeline:                m.pipeline,
		At:                      at.UTC(),
		AfterReplyOutcomes:      cloneInt64Map(m.current.afterReplyOutcomes),
		AfterReplyQueueDepth:    m.afterReplyDepth,
		OnFailureOutcomes:       cloneInt64Map(m.current.onFailureOutcomes),
		DeduplicationOutcomes:   cloneInt64Map(m.current.dedupOutcomes),
		Admitted:                m.current.admitted,
		PipelineOutcomes:        cloneInt64Map(m.current.pipelineOutcomes),
		Runners:                 make(map[string]RunnerMetricSample, len(m.current.runnerMetrics)),
		Publications:            cloneInt64Map(m.current.publications),
		EventEmits:              cloneInt64Map(m.current.eventEmits),
		Settlements:             cloneInt64Map(m.current.settlements),
		PipelineDurationCount:   m.current.pipelineDurations,
		PipelineDurationTotalMS: float64(m.current.pipelineTotal) / float64(time.Millisecond),
		HTTPRequestQueueCount:   m.current.httpQueueCount,
		HTTPRequestQueueTotalMS: float64(m.current.httpQueueTotal) / float64(time.Millisecond),
		HTTPRequestOutcomes:     cloneInt64Map(m.current.httpOutcomes),
		HTTPSaturation:          cloneInt64Map(m.current.httpSaturation),
		HeapAllocBytes:          memory.HeapAlloc,
		RSSAvailable:            err == nil && processMemory != nil,
	}
	if m.root == nil && brokerStats.Queues != nil {
		sample.BrokerQueues = cloneBrokerQueues(brokerStats.Queues)
		sample.BrokerCommits = brokerStats.Commits
		sample.BrokerCommitErrors = brokerStats.CommitErrors
		sample.BrokerCheckpointFailures = brokerStats.CheckpointFailures
	}
	if sample.RSSAvailable {
		sample.ProcessRSSBytes = processMemory.RSS
	}
	for key, value := range m.current.runnerMetrics {
		copy := *value
		copy.InFlight = m.inFlight[key]
		copy.Outcomes = cloneInt64Map(value.Outcomes)
		sample.Runners[key] = copy
	}
	for key, value := range m.inFlight {
		if _, ok := sample.Runners[key]; !ok {
			sample.Runners[key] = RunnerMetricSample{InFlight: value, Outcomes: map[string]int64{}}
		}
	}
	m.samples = append(m.samples, sample)
	if len(m.samples) > m.maxSamples {
		m.samples = append([]MetricSample(nil), m.samples[len(m.samples)-m.maxSamples:]...)
	}
	m.current = metricDelta{}
	if m.pipeline == "" {
		for _, child := range m.children {
			child.sample(at)
		}
	}
}

func (m *LocalMetrics) runner(index int, runnerType string) *RunnerMetricSample {
	if m.current.runnerMetrics == nil {
		m.current.runnerMetrics = make(map[string]*RunnerMetricSample)
	}
	key := runnerKey(index, runnerType)
	metric := m.current.runnerMetrics[key]
	if metric == nil {
		metric = &RunnerMetricSample{Outcomes: make(map[string]int64)}
		m.current.runnerMetrics[key] = metric
	}
	return metric
}

func runnerKey(index int, runnerType string) string { return fmt.Sprintf("%d:%s", index, runnerType) }

func cloneInt64Map(source map[string]int64) map[string]int64 {
	copy := make(map[string]int64, len(source))
	for key, value := range source {
		copy[key] = value
	}
	return copy
}

func cloneMetricSample(sample MetricSample) MetricSample {
	copy := sample
	copy.AfterReplyOutcomes = cloneInt64Map(sample.AfterReplyOutcomes)
	copy.OnFailureOutcomes = cloneInt64Map(sample.OnFailureOutcomes)
	copy.DeduplicationOutcomes = cloneInt64Map(sample.DeduplicationOutcomes)
	copy.PipelineOutcomes = cloneInt64Map(sample.PipelineOutcomes)
	copy.Publications = cloneInt64Map(sample.Publications)
	copy.Settlements = cloneInt64Map(sample.Settlements)
	copy.EventEmits = cloneInt64Map(sample.EventEmits)
	// A nil map means that the sample has no broker figures.
	if sample.BrokerQueues != nil {
		copy.BrokerQueues = cloneBrokerQueues(sample.BrokerQueues)
	}
	copy.HTTPRequestOutcomes = cloneInt64Map(sample.HTTPRequestOutcomes)
	copy.HTTPSaturation = cloneInt64Map(sample.HTTPSaturation)
	copy.Runners = make(map[string]RunnerMetricSample, len(sample.Runners))
	for key, runner := range sample.Runners {
		runner.Outcomes = cloneInt64Map(runner.Outcomes)
		copy.Runners[key] = runner
	}
	return copy
}

var _ Observer = (*LocalMetrics)(nil)
var _ RequestMetricsObserver = (*LocalMetrics)(nil)
var _ BoundaryObserver = (*LocalMetrics)(nil)
var _ Observer = CompositeObserver{}
var _ RequestMetricsObserver = CompositeObserver{}
var _ BoundaryObserver = CompositeObserver{}

func (c CompositeObserver) AfterReplyOutcome(outcome string) {
	for _, observer := range c.observers {
		if o, ok := observer.(AfterReplyObserver); ok {
			o.AfterReplyOutcome(normalizeAfterReplyOutcome(outcome))
		}
	}
}
func (c CompositeObserver) AfterReplyQueueDepth(delta int64) {
	for _, observer := range c.observers {
		if o, ok := observer.(AfterReplyObserver); ok {
			o.AfterReplyQueueDepth(delta)
		}
	}
}
func (m *LocalMetrics) AfterReplyOutcome(outcome string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.current.afterReplyOutcomes == nil {
		m.current.afterReplyOutcomes = make(map[string]int64)
	}
	m.current.afterReplyOutcomes[normalizeAfterReplyOutcome(outcome)]++
}
func (c CompositeObserver) OnFailureOutcome(outcome string) {
	for _, observer := range c.observers {
		if o, ok := observer.(OnFailureObserver); ok {
			o.OnFailureOutcome(normalizeOnFailureOutcome(outcome))
		}
	}
}
func (m *LocalMetrics) OnFailureOutcome(outcome string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.current.onFailureOutcomes == nil {
		m.current.onFailureOutcomes = make(map[string]int64)
	}
	m.current.onFailureOutcomes[normalizeOnFailureOutcome(outcome)]++
}
func (m *LocalMetrics) AfterReplyQueueDepth(delta int64) {
	m.mu.Lock()
	m.afterReplyDepth += delta
	m.mu.Unlock()
}

// DeduplicationOutcome forwards to observers that count deduplication outcomes.
func (c CompositeObserver) DeduplicationOutcome(outcome string) {
	for _, observer := range c.observers {
		if o, ok := observer.(DeduplicationObserver); ok {
			o.DeduplicationOutcome(normalizeDeduplicationOutcome(outcome))
		}
	}
}

// DeduplicationOutcome counts one deduplication outcome.
func (m *LocalMetrics) DeduplicationOutcome(outcome string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.current.dedupOutcomes == nil {
		m.current.dedupOutcomes = make(map[string]int64)
	}
	m.current.dedupOutcomes[normalizeDeduplicationOutcome(outcome)]++
}

func cloneBrokerQueues(source map[string]BrokerQueueStats) map[string]BrokerQueueStats {
	copy := make(map[string]BrokerQueueStats, len(source))
	for key, value := range source {
		copy[key] = value
	}
	return copy
}

func (m *LocalMetrics) RegisterBrokerStatsReader(reader func() BrokerStats) func() {
	m.brokerReaderMu.Lock()
	m.brokerReader = reader
	m.brokerReaderMu.Unlock()
	return func() {
		m.brokerReaderMu.Lock()
		m.brokerReader = nil
		m.brokerReaderMu.Unlock()
	}
}

func (c CompositeObserver) EventEmit(outcome string) {
	for _, observer := range c.observers {
		if o, ok := observer.(EventEmitObserver); ok {
			o.EventEmit(outcome)
		}
	}
}

func (c CompositeObserver) RegisterBrokerStatsReader(reader func() BrokerStats) func() {
	var deregister []func()
	for _, observer := range c.observers {
		if o, ok := observer.(BrokerStatsObserver); ok {
			deregister = append(deregister, o.RegisterBrokerStatsReader(reader))
		}
	}
	return func() {
		for _, stop := range deregister {
			stop()
		}
	}
}

var _ EventEmitObserver = (*LocalMetrics)(nil)
var _ EventEmitObserver = (*metrics)(nil)
var _ BrokerStatsObserver = (*LocalMetrics)(nil)
var _ BrokerStatsObserver = (*metrics)(nil)
