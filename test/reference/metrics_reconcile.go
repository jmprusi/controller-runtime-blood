package main

import (
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Millisecond boundaries from controller-runtime v0.25.3's ReconcileTime.
// Store one non-cumulative count per attempt. Convert to cumulative buckets
// only at scrape time, including a final overflow bucket.
var reconcileBounds = [...]int{
	5, 10, 25, 50, 100, 150, 200, 250, 300, 350, 400, 450, 500, 600, 700, 800, 900, 1000,
	1250, 1500, 1750, 2000, 2500, 3000, 3500, 4000, 4500, 5000, 6000, 7000, 8000, 9000,
	10000, 15000, 20000, 25000, 30000, 40000, 50000, 60000,
}

type reconcileSnapshot struct {
	active                                                       uint64
	success, failures, terminal, timeouts, requeueAfter, requeue uint64
	seconds                                                      float64
	buckets                                                      [len(reconcileBounds) + 1]uint64
}

type reconcileMetrics struct {
	workers int
	mu      sync.Mutex
	values  reconcileSnapshot
}

func (c *controllerMetrics) start() time.Time {
	if c != nil {
		c.active.Add(1)
		if c.runtime != nil || c.logger != nil {
			return time.Now()
		}
	}
	return time.Time{}
}

func (c *controllerMetrics) finish(start time.Time, result reconcile.Result, err error, timedOut bool) {
	if c == nil {
		return
	}
	if c.runtime != nil {
		c.runtime.observe(time.Since(start), result, err, timedOut)
	}
	if err == nil {
		c.success.Add(1)
	} else {
		c.failures.Add(1)
	}
	c.active.Add(-1)
}

func (m *reconcileMetrics) observe(elapsed time.Duration, result reconcile.Result, err error, timedOut bool) {
	index := 0
	for index < len(reconcileBounds) && elapsed > time.Duration(reconcileBounds[index])*time.Millisecond {
		index++
	}
	terminal := err != nil && errors.Is(err, reconcile.TerminalError(nil))
	m.mu.Lock()
	v := &m.values
	if timedOut {
		v.timeouts++
	}
	switch {
	case err != nil:
		v.failures++
		if terminal {
			v.terminal++
		}
	case result.RequeueAfter > 0:
		v.requeueAfter++
	case result.Requeue:
		v.requeue++
	default:
		v.success++
	}
	v.seconds += elapsed.Seconds()
	v.buckets[index]++
	m.mu.Unlock()
}

func (m *reconcileMetrics) snapshot() reconcileSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.values
}

// Copy each controller's counters and histogram together. Never hold a
// worker lock while formatting text or writing to a slow scrape client.
func (l *lifecycle) snapshots() []reconcileSnapshot {
	snapshots := make([]reconcileSnapshot, len(l.controllers))
	for i := range l.controllers {
		c := &l.controllers[i]
		if c.runtime != nil {
			snapshots[i] = c.runtime.snapshot()
		} else {
			snapshots[i].success = c.success.Load()
			snapshots[i].failures = c.failures.Load()
		}
		snapshots[i].active = uint64(c.active.Load())
	}
	return snapshots
}

func (l *lifecycle) reconcileMetrics(w io.Writer, family func(string, string, string), snapshots []reconcileSnapshot) {
	if len(l.controllers) == 0 || l.controllers[0].runtime == nil {
		return
	}
	family("controller_runtime_reconcile_total", "counter", "Total number of reconciliations per controller")
	for i, v := range snapshots {
		name := l.controllers[i].name
		for j, label := range [...]string{"success", "error", "requeue_after", "requeue"} {
			value := [...]uint64{v.success, v.failures, v.requeueAfter, v.requeue}[j]
			fmt.Fprintf(w, "controller_runtime_reconcile_total{controller=%q,result=%q} %d\n", name, label, value)
		}
	}
	family("controller_runtime_reconcile_errors_total", "counter", "Total number of reconciliation errors per controller")
	for i, v := range snapshots {
		fmt.Fprintf(w, "controller_runtime_reconcile_errors_total{controller=%q} %d\n", l.controllers[i].name, v.failures)
	}
	family("controller_runtime_terminal_reconcile_errors_total", "counter", "Total number of terminal reconciliation errors per controller")
	for i, v := range snapshots {
		fmt.Fprintf(w, "controller_runtime_terminal_reconcile_errors_total{controller=%q} %d\n", l.controllers[i].name, v.terminal)
	}
	family("controller_runtime_reconcile_timeouts_total", "counter", "Total number of reconciliation timeouts per controller")
	for i, v := range snapshots {
		fmt.Fprintf(w, "controller_runtime_reconcile_timeouts_total{controller=%q} %d\n", l.controllers[i].name, v.timeouts)
	}
	family("controller_runtime_active_workers", "gauge", "Number of currently used workers per controller")
	for i := range l.controllers {
		c := &l.controllers[i]
		fmt.Fprintf(w, "controller_runtime_active_workers{controller=%q} %d\n", c.name, snapshots[i].active)
	}
	family("controller_runtime_max_concurrent_reconciles", "gauge", "Maximum number of concurrent reconciles per controller")
	for i := range l.controllers {
		c := &l.controllers[i]
		fmt.Fprintf(w, "controller_runtime_max_concurrent_reconciles{controller=%q} %d\n", c.name, c.runtime.workers)
	}
	const histogram = "controller_runtime_reconcile_time_seconds"
	family(histogram, "histogram", "Length of time per reconciliation per controller")
	for i, v := range snapshots {
		var count uint64
		name := l.controllers[i].name
		for j, bound := range reconcileBounds {
			count += v.buckets[j]
			fmt.Fprintf(w, histogram+"_bucket{controller=%q,le=\"%g\"} %d\n", name, float64(bound)/1000, count)
		}
		count += v.buckets[len(reconcileBounds)]
		fmt.Fprintf(w, histogram+"_bucket{controller=%q,le=\"+Inf\"} %d\n", name, count)
		fmt.Fprintf(w, histogram+"_sum{controller=%q} %g\n", name, v.seconds)
		fmt.Fprintf(w, histogram+"_count{controller=%q} %d\n", name, count)
	}
}
