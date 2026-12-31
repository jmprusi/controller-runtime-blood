package main

import (
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
)

// Use run-local providers unless the one-shot priority oracle has claimed
// the default registry. Empty names disable all driver metrics.
func builtinQueue[K comparable](name string, mode ConcurrentQueueMode, metrics *controllerMetrics) workqueue.TypedRateLimitingInterface[K] {
	var provider workqueue.MetricsProvider
	if metrics != nil && metrics.queue != nil {
		if mode == ConcurrentPriority && metrics.queue.registryName != "" {
			q := priorityqueue.New[K](metrics.queue.registryName)
			metrics.queue.mu.Lock()
			metrics.queue.priorityLen = q.Len
			metrics.queue.mu.Unlock()
			return q
		}
		provider = concurrentProvider{metrics.queue}
	} else {
		name = ""
	}
	if mode == ConcurrentPriority {
		return priorityqueue.New[K](name, func(o *priorityqueue.Opts[K]) { o.MetricProvider = provider })
	}
	return workqueue.NewTypedRateLimitingQueueWithConfig(workqueue.DefaultTypedControllerRateLimiter[K](),
		workqueue.TypedRateLimitingQueueConfig[K]{Name: name, MetricsProvider: provider})
}

func newConcurrentMetrics() *queueMetrics {
	// The public client-go provider exposes aggregate depth only. The
	// controller-runtime priority provider extension is an internal type.
	return &queueMetrics{s: queueSnapshot{aggregate: true, classes: 1}}
}

type concurrentProvider struct{ meter *queueMetrics }
type metricStep struct{ inc, dec func() }
type metricSet func(float64)

func (step metricStep) Inc()                { step.inc() }
func (step metricStep) Dec()                { step.dec() }
func (set metricSet) Set(value float64)     { set(value) }
func (set metricSet) Observe(value float64) { set(value) }

// Go's periodic unfinished-work sampler can race shutdown. Freeze the
// final counters and cleared gauges once all workers have joined.
func (p concurrentProvider) update(apply func(*queueSnapshot)) {
	m := p.meter
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.retired {
		apply(&m.s)
	}
}

func (p concurrentProvider) NewDepthMetric(string) workqueue.GaugeMetric {
	return metricStep{
		inc: func() { p.update(func(s *queueSnapshot) { s.depth[0]++ }) },
		dec: func() { p.update(func(s *queueSnapshot) { s.depth[0]-- }) },
	}
}
func (p concurrentProvider) NewAddsMetric(string) workqueue.CounterMetric {
	return metricStep{inc: func() { p.update(func(s *queueSnapshot) { s.adds++ }) }}
}
func (p concurrentProvider) NewRetriesMetric(string) workqueue.CounterMetric {
	return metricStep{inc: func() { p.update(func(s *queueSnapshot) { s.retries++ }) }}
}
func (p concurrentProvider) NewLatencyMetric(string) workqueue.HistogramMetric {
	return metricSet(func(value float64) { p.update(func(s *queueSnapshot) { s.wait.observeSeconds(value) }) })
}
func (p concurrentProvider) NewWorkDurationMetric(string) workqueue.HistogramMetric {
	return metricSet(func(value float64) { p.update(func(s *queueSnapshot) { s.work.observeSeconds(value) }) })
}
func (p concurrentProvider) NewUnfinishedWorkSecondsMetric(string) workqueue.SettableGaugeMetric {
	return metricSet(func(value float64) { p.update(func(s *queueSnapshot) { s.unfinished = value }) })
}
func (p concurrentProvider) NewLongestRunningProcessorSecondsMetric(string) workqueue.SettableGaugeMetric {
	return metricSet(func(value float64) { p.update(func(s *queueSnapshot) { s.longest = value }) })
}
