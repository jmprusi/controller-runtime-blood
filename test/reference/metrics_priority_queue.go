package main

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"

	dto "github.com/prometheus/client_model/go"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// The priority-aware provider is internal to controller-runtime. Its default
// provider is observable through the public registry but its series outlive
// shutdown. Only the explicit CLI oracle can take this one-way process claim.
// The ordinary manager option continues to use private aggregate providers.
var priorityProcessUsed atomic.Bool

func (m *Manager) concurrentMetricsFlag(arg string) error {
	if m.ConcurrentQueueMetrics || (arg != "--concurrent-queue-metrics" && arg != "--concurrent-queue-metrics=priority") {
		return errors.New("invalid or duplicate --concurrent-queue-metrics")
	}
	m.ConcurrentQueueMetrics = true
	m.priorityQueueMetrics = arg == "--concurrent-queue-metrics=priority"
	return nil
}

func (m Manager) claimPriorityMetrics(used *atomic.Bool) error {
	selected := prioritySamples{}
	for _, r := range m.controllers {
		if r.policy.BuiltinConcurrent == ConcurrentPriority {
			selected[r.name] = nil
		}
		if r.builtinTypedQueue == ConcurrentPriority {
			selected[r.name+"/typed"] = nil
		}
	}
	if len(selected) == 0 || m.MetricsBindAddress == "" || m.MetricsBindAddress == "0" {
		return errors.New("--concurrent-queue-metrics=priority requires a metrics listener and a built-in concurrent priority queue")
	}
	if err := selected.gather(); err != nil {
		return err
	}
	for name, row := range selected {
		if row != nil {
			return fmt.Errorf("priority metrics already exist for %q", name)
		}
	}
	if !used.CompareAndSwap(false, true) {
		return errors.New("priority metrics require a fresh reference process")
	}
	return nil
}

func (m Manager) concurrentMeter(name string, mode ConcurrentQueueMode) *queueMetrics {
	if m.priorityQueueMetrics && mode == ConcurrentPriority {
		return &queueMetrics{registryName: name}
	}
	return newConcurrentMetrics()
}

// Capture local projections first. A completed projection must not be
// paired with an older snapshot of the downstream priority queue.
func (l *lifecycle) queueSnapshots() ([]queueSnapshot, error) {
	rows := make([]queueSnapshot, len(l.controllers))
	var live prioritySamples
	for i := range l.controllers {
		q := l.controllers[i].queue
		if q == nil || q.registryName == "" {
			rows[i] = q.snapshot()
			continue
		}
		if live == nil {
			live = make(prioritySamples)
		}
		live[q.registryName] = nil
	}
	if len(live) == 0 {
		return rows, nil
	}
	for i := range l.controllers {
		if q := l.controllers[i].queue; q != nil && q.registryName != "" {
			q.flushPriority()
		}
	}
	if err := live.stableGather(prioritySamples.gather); err != nil {
		return nil, err
	}
	for i := range l.controllers {
		if q := l.controllers[i].queue; q != nil && q.registryName != "" {
			rows[i] = q.snapshotFrom(live[q.registryName])
		}
	}
	return rows, nil
}

// Len flushes the pinned driver's asynchronous add buffer. Only call it
// for built-in priority queues, outside the meter and registry locks.
func (m *queueMetrics) flushPriority() {
	m.mu.Lock()
	flush := m.priorityLen
	m.mu.Unlock()
	if flush != nil {
		flush()
	}
}

func (s *queueSnapshot) consistentPriority() bool {
	var depth int64
	for _, d := range s.depth {
		depth += d
	}
	var taken, done uint64
	for i := range s.wait.counts {
		taken += s.wait.counts[i]
		done += s.work.counts[i]
	}
	return done <= taken && taken <= s.adds && (s.adds == 0 || s.classes > 0) &&
		depth >= 0 && uint64(depth) == s.adds-taken && s.longest <= s.unfinished
}

// The default provider increments adds before depth, moves promotions
// between gauges, and decrements depth before recording a wait. Prometheus
// gathers these vectors independently. Prefer consecutive identical rows;
// under sustained traffic keep the last consistent observation per queue.
// A missing row falls back to the last published sample in snapshotFrom.
type prioritySamples map[string]*queueSnapshot

const maxPriorityGathers = 4

func (live prioritySamples) stableGather(read func(prioritySamples) error) error {
	var previous prioritySamples
	for range maxPriorityGathers {
		current := make(prioritySamples, len(live))
		for name := range live {
			current[name] = nil
		}
		if err := read(current); err != nil {
			return err
		}
		stable := true
		for name, row := range current {
			if row == nil {
				continue // queue not yet constructed
			}
			if !row.consistentPriority() {
				stable = false
				continue
			}
			live[name] = row
			if prior := previous[name]; prior == nil || *prior != *row {
				stable = false
			}
		}
		if stable {
			break
		}
		previous = current
	}
	return nil
}

func (m *queueMetrics) registrySnapshot() *queueSnapshot {
	if m.registryName == "" {
		return nil
	}
	live := prioritySamples{m.registryName: nil}
	m.flushPriority()
	_ = live.stableGather(prioritySamples.gather)
	return live[m.registryName]
}

func (live prioritySamples) gather() error {
	if len(live) == 0 {
		return nil
	}
	families, err := metrics.Registry.Gather()
	var overflow []*queueSnapshot
	for _, family := range families {
		key, ok := strings.CutPrefix(family.GetName(), metrics.WorkQueueSubsystem+"_")
		if !ok {
			continue
		}
		for _, sample := range family.Metric {
			var name, controller, rank string
			for _, label := range sample.Label {
				switch label.GetName() {
				case "name":
					name = label.GetValue()
				case "controller":
					controller = label.GetValue()
				case "priority":
					rank = label.GetValue()
				}
			}
			row, selected := live[name]
			if !selected || name != controller {
				continue
			}
			if row == nil {
				row = &queueSnapshot{}
				live[name] = row
			}
			switch key {
			case metrics.DepthKey:
				// In v0.25.3 the overflow label receives all later
				// decrements, even for ranks counted before overflow.
				// Preserve the actual signed gauge from the registry.
				depth := int64(sample.GetGauge().GetValue())
				if rank == "exceeded_cardinality_limit" {
					overflow = append(overflow, row)
					row.depth[prioritySeries] = depth
				} else {
					priority, parseErr := strconv.ParseInt(rank, 10, 32)
					if parseErr != nil {
						return fmt.Errorf("invalid priority metric for %q", name)
					}
					row.depth[row.class(int32(priority))] = depth
				}
			case metrics.AddsKey:
				row.adds = uint64(sample.GetCounter().GetValue())
			case metrics.RetriesKey:
				row.retries = uint64(sample.GetCounter().GetValue())
			case metrics.UnfinishedWorkKey:
				row.unfinished = sample.GetGauge().GetValue()
			case metrics.LongestRunningProcessorKey:
				row.longest = sample.GetGauge().GetValue()
			case metrics.QueueLatencyKey:
				row.wait = priorityHistogram(sample.GetHistogram())
			case metrics.WorkDurationKey:
				row.work = priorityHistogram(sample.GetHistogram())
			}
		}
	}
	// The gatherer does not promise a particular label order.
	for _, row := range overflow {
		if row.classes != prioritySeries {
			return errors.New("incomplete priority metric labels")
		}
		row.classes++
	}
	return err
}

// The default provider exports classic cumulative buckets alongside its
// native histogram. The reference renderer takes disjoint counts.
func priorityHistogram(h *dto.Histogram) queueHistogram {
	out := queueHistogram{sum: h.GetSampleSum()}
	var previous uint64
	for i, bucket := range h.GetBucket() {
		if i >= len(queueBounds) {
			break
		}
		out.counts[i] = bucket.GetCumulativeCount() - previous
		previous = bucket.GetCumulativeCount()
	}
	out.counts[len(queueBounds)] = h.GetSampleCount() - previous
	return out
}
