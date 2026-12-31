package main

import (
	"fmt"
	"io"
	"sync/atomic"
)

// A fixed set of series per registration. Neither object data nor arbitrary
// server errors become labels.
type controllerMetrics struct {
	logger                *reconcileLogger
	runtime               *reconcileMetrics
	queue                 *queueMetrics
	name                  string
	active                atomic.Int64
	success, failures     atomic.Uint64
	retries, patches      atomic.Uint64
	sent, failed, dropped atomic.Uint64
}

func (l *lifecycle) metrics(w io.Writer) error {
	queues, err := l.queueSnapshots()
	if err != nil {
		return err
	}
	snapshots := l.snapshots()
	family := func(name, kind, help string) {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
	}
	series := func(name string, result string, value func(int, *controllerMetrics) uint64) {
		if result != "" {
			result = `,result="` + result + `"`
		}
		for i := range l.registrations() {
			c := &l.controllers[i]
			fmt.Fprintf(w, "%s{controller=%q%s} %d\n", name, c.name, result, value(i, c))
		}
	}
	family("mirror_manager_leader", "gauge", "Whether the manager can run controllers.")
	leader := l.leader.Load()
	fmt.Fprintf(w, "mirror_manager_leader %d\n", leader)
	if l.electionID != "" {
		family("leader_election_master_status", "gauge", "Gauge of if the reporting system is master of the relevant lease, 0 indicates backup, 1 indicates master. 'name' is the string used to identify the lease. Please make sure to group by name.")
		fmt.Fprintf(w, "leader_election_master_status{name=%q} %d\n", l.electionID, leader)
	}
	ready := l.readyMask()
	family("mirror_controller_ready", "gauge", "Whether the controller has synced its initial list.")
	series("mirror_controller_ready", "", func(i int, _ *controllerMetrics) uint64 { return (ready >> i) & 1 })
	family("mirror_reconcile_total", "counter", "Completed reconciliation attempts.")
	series("mirror_reconcile_total", "success", func(i int, _ *controllerMetrics) uint64 {
		v := snapshots[i]
		return v.success + v.requeueAfter + v.requeue
	})
	series("mirror_reconcile_total", "error", func(i int, _ *controllerMetrics) uint64 { return snapshots[i].failures })
	family("mirror_active_workers", "gauge", "Workers currently reconciling objects.")
	series("mirror_active_workers", "", func(i int, _ *controllerMetrics) uint64 { return snapshots[i].active })
	family("mirror_retries_total", "counter", "Scheduled reconciliation retries.")
	series("mirror_retries_total", "", func(_ int, c *controllerMetrics) uint64 { return c.retries.Load() })
	family("mirror_patches_total", "counter", "Successful object patches.")
	series("mirror_patches_total", "", func(_ int, c *controllerMetrics) uint64 { return c.patches.Load() })
	family("mirror_events_total", "counter", "Kubernetes Event recording outcomes.")
	series("mirror_events_total", "sent", func(_ int, c *controllerMetrics) uint64 { return c.sent.Load() })
	series("mirror_events_total", "failed", func(_ int, c *controllerMetrics) uint64 { return c.failed.Load() })
	series("mirror_events_total", "dropped", func(_ int, c *controllerMetrics) uint64 { return c.dropped.Load() })
	l.reconcileMetrics(w, family, snapshots)
	l.workqueueMetrics(w, family, queues)
	l.webhooks.write(w, family)
	l.certificates.write(w, family)
	l.consistency.write(w, family)
	l.rest.write(w, family)
	writeProcessMetrics(w, family)
	return nil
}
