package main

import (
	"fmt"
	"io"
	"strconv"
	"sync"
	"time"
)

// The dispatcher or concurrent driver reports transitions. Scrapes snapshot under
// the same lock, then releases it before formatting or sending any bytes.
type queueMetrics struct {
	priorityLen  func() int // public flush for the reference priority queue only
	registryName string     // immutable, only on the one-shot priority oracle
	mu           sync.Mutex
	s            queueSnapshot
	started      [32]time.Time // maximum configured workers
	retired      bool          // ignore late provider samples after shutdown
}

const prioritySeries = 25

type queueSnapshot struct {
	adds, retries       uint64
	aggregate           bool
	classes             int
	priorities          [prioritySeries]int32
	depth               [prioritySeries + 1]int64
	wait, work          queueHistogram
	unfinished, longest float64
}

type queueHistogram struct {
	counts [13]uint64
	sum    float64
}

// Match prometheus.ExponentialBuckets(10e-9, 10, 12) including its rounding.
var queueBounds = func() [12]float64 {
	var bounds [12]float64
	v := 1e-8
	for i := range bounds {
		bounds[i] = v
		v *= 10
	}
	return bounds
}()

func (h *queueHistogram) observe(elapsed time.Duration) {
	h.observeSeconds(max(elapsed, 0).Seconds())
}

func (h *queueHistogram) observeSeconds(seconds float64) {
	i := 0
	for i < len(queueBounds) && seconds > queueBounds[i] {
		i++
	}
	h.counts[i]++
	h.sum += seconds
}

func (q *workQueue) queueStats() *queueMetrics {
	if q.metrics == nil {
		return nil
	}
	return q.metrics.queue
}

// Keep each existing priority stable even when the remaining labels overflow.
func (s *queueSnapshot) class(priority int32) int {
	for i := 0; i < min(prioritySeries, s.classes); i++ {
		if s.priorities[i] == priority {
			return i
		}
	}
	if s.classes >= prioritySeries {
		s.classes = prioritySeries + 1
		return prioritySeries
	}
	i := s.classes
	s.classes++
	s.priorities[i] = priority
	return i
}

func (m *queueMetrics) add(k *keyState, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k.metricSlot = uint8(m.s.class(k.priority))
	k.due = now // Ready and delayed membership are mutually exclusive.
	m.s.depth[k.metricSlot]++
	m.s.adds++
}

func (m *queueMetrics) raise(k *keyState) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.s.depth[k.metricSlot]--
	k.metricSlot = uint8(m.s.class(k.priority))
	m.s.depth[k.metricSlot]++
}

func (m *queueMetrics) get(k *keyState, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.s.depth[k.metricSlot]--
	m.s.wait.observe(now.Sub(k.due))
	for slot, t := range m.started {
		if t.IsZero() {
			m.started[slot] = now
			k.metricSlot = uint8(slot)
			return
		}
	}
	panic("queue exceeded worker limit")
}

func (m *queueMetrics) done(k *keyState, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.s.work.observe(now.Sub(m.started[k.metricSlot]))
	m.started[k.metricSlot] = time.Time{}
}

func (m *queueMetrics) retry() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.s.retries++
}

func (m *queueMetrics) discardReady() {
	m.mu.Lock()
	defer m.mu.Unlock()
	clear(m.s.depth[:])
}

// After all workers join, the dispatcher may have left queued requests and
// unread completions behind. Keep every observed counter and histogram.
func (m *queueMetrics) retire() {
	if m == nil {
		return
	}
	live := m.registrySnapshot()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.retired {
		return
	}
	if live != nil {
		m.s = *live
	}
	clear(m.s.depth[:])
	clear(m.started[:])
	m.s.unfinished, m.s.longest = 0, 0
	m.priorityLen = nil
	m.retired = true
}

func (m *queueMetrics) snapshot() queueSnapshot {
	if m == nil {
		return queueSnapshot{}
	}
	return m.snapshotFrom(m.registrySnapshot())
}

func (m *queueMetrics) snapshotFrom(live *queueSnapshot) queueSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.retired && live != nil {
		m.s = *live
	}
	s := m.s
	now := time.Now()
	for _, t := range m.started {
		if !t.IsZero() {
			age := max(now.Sub(t), 0).Seconds()
			s.unfinished += age
			s.longest = max(s.longest, age)
		}
	}
	return s
}

func (l *lifecycle) workqueueMetrics(w io.Writer, family func(string, string, string), samples []queueSnapshot) {
	rows := make([]queueSnapshot, 0, len(l.controllers))
	labels := make([]string, 0, len(l.controllers))
	for i := range l.controllers {
		c := &l.controllers[i]
		// Externally scheduled queues own their own instrumentation.
		if c.queue == nil {
			continue
		}
		rows = append(rows, samples[i])
		labels = append(labels, fmt.Sprintf("controller=%q,name=%q", c.name, c.name))
	}
	family("workqueue_depth", "gauge", "Current depth of workqueue by workqueue and priority")
	for i := range rows {
		s := &rows[i]
		for j := 0; j < s.classes; j++ {
			priority := "exceeded_cardinality_limit"
			if s.aggregate {
				priority = ""
			} else if j < prioritySeries {
				priority = strconv.Itoa(int(s.priorities[j]))
			}
			fmt.Fprintf(w, "workqueue_depth{%s,priority=%q} %d\n", labels[i], priority, s.depth[j])
		}
	}
	family("workqueue_adds_total", "counter", "Total number of adds handled by workqueue")
	for i := range rows {
		fmt.Fprintf(w, "workqueue_adds_total{%s} %d\n", labels[i], rows[i].adds)
	}
	family("workqueue_retries_total", "counter", "Total number of items added to the workqueue with a non-zero delay (rate-limited requeues, explicit RequeueAfter or AddAfter calls)")
	for i := range rows {
		fmt.Fprintf(w, "workqueue_retries_total{%s} %d\n", labels[i], rows[i].retries)
	}
	family("workqueue_unfinished_work_seconds", "gauge", "Seconds of work in progress that have not yet been observed by work_duration.")
	for i := range rows {
		fmt.Fprintf(w, "workqueue_unfinished_work_seconds{%s} %g\n", labels[i], rows[i].unfinished)
	}
	family("workqueue_longest_running_processor_seconds", "gauge", "How many seconds has the longest running processor for workqueue been running.")
	for i := range rows {
		fmt.Fprintf(w, "workqueue_longest_running_processor_seconds{%s} %g\n", labels[i], rows[i].longest)
	}
	histogram := func(name, help string, pick func(*queueSnapshot) *queueHistogram) {
		family(name, "histogram", help)
		for i := range rows {
			h := pick(&rows[i])
			h.write(w, name, labels[i])
		}
	}
	histogram("workqueue_queue_duration_seconds", "How long in seconds an item stays in workqueue before being requested", func(s *queueSnapshot) *queueHistogram { return &s.wait })
	histogram("workqueue_work_duration_seconds", "How long in seconds processing an item from workqueue takes.", func(s *queueSnapshot) *queueHistogram { return &s.work })
}

func (h *queueHistogram) write(w io.Writer, name, labels string) {
	var count uint64
	for j, n := range h.counts {
		count += n
		le := "+Inf"
		if j < len(queueBounds) {
			le = strconv.FormatFloat(queueBounds[j], 'g', -1, 64)
		}
		fmt.Fprintf(w, "%s_bucket{%s,le=%q} %d\n", name, labels, le, count)
	}
	fmt.Fprintf(w, "%s_sum{%s} %g\n%s_count{%s} %d\n", name, labels, h.sum, name, labels, count)
}
