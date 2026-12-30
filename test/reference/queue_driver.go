package main

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

// QueueFactory receives only registration and retry data. The queue lives on
// one dispatcher from initial population through relists and leadership.
type QueueFactory func(name, scope string, policy QueuePolicy) ObjectQueue

type QueuePolicy struct {
	Attempts, FastAttempts, RetryQPS, RetryBurst int
	Base, Max                                    time.Duration
}

type QueueCounts struct {
	Ready, Running, Delayed int
	Next                    time.Time // zero if no timer is pending
}

type QueueOutcome uint8

const (
	QueueDone QueueOutcome = iota // includes terminal, exhausted and skipped work
	QueueRetry
	QueuePoll
	QueueAfter
)

// ObjectQueue is a synchronous, non-priority scheduler for shared watches.
// Offer runs on every enqueue. Deduplicate pending keys, mark a running key
// dirty, and preempt only QueueAfter. Take moves one ready key to running.
// Complete must keep dirty work, schedule retries and polls at or after the
// given floor, or forget completed work. Return the actual deadline (zero
// for ready or forgotten work). Promote moves one earliest due key to ready.
// The dispatcher validates transitions, enforces retry limits and retains UID
// pins independently. False or inconsistent state stops the manager. Shutdown
// runs once, after workers join. Hooks must not block or retain client data.
type ObjectQueue interface {
	Capacity() int
	Offer(client.ObjectKey) bool
	Take() (client.ObjectKey, bool)
	Complete(client.ObjectKey, QueueOutcome, time.Time) (time.Time, bool)
	Promote(time.Time) (client.ObjectKey, bool)
	Inspect() QueueCounts
	Shutdown()
}

const maxDriverCapacity = 100000

var errQueueDriver = errors.New("workqueue rejected work or returned invalid state")

type checkedObjectQueue struct {
	impl              ObjectQueue
	capacity, running int
	broken            bool
}

func (q *workQueue) installDriver(factory QueueFactory, name, scope string) error {
	o := q.options
	impl := factory(name, scope, QueuePolicy{Attempts: o.MaxAttempts, FastAttempts: o.RetryFastAttempts, RetryQPS: o.RetryQPS, RetryBurst: o.RetryBurst, Base: o.RetryBase, Max: o.RetryMax})
	if impl == nil {
		return errQueueDriver
	}
	capacity := impl.Capacity()
	if capacity < 1 || capacity > maxDriverCapacity || impl.Inspect() != (QueueCounts{}) {
		impl.Shutdown()
		return errQueueDriver
	}
	q.driver = &checkedObjectQueue{impl: impl, capacity: capacity}
	return nil
}

// The default queue's key table and indexed timers serve as a small ledger
// for UIDs, deadlines and metrics. Only the custom queue owns ready order.
func (q *workQueue) checkDriver() {
	d := q.driver
	if d == nil || d.broken {
		return
	}
	state := d.impl.Inspect()
	first := time.Time{}
	if len(q.delayed) != 0 {
		first = q.delayed[0].due
	}
	d.broken = state.Running != d.running || state.Delayed != len(q.delayed) ||
		state.Ready != len(q.keys)-len(q.delayed)-d.running || !first.Equal(state.Next)
}

func (q *workQueue) driverError() error {
	if q.driver != nil && q.driver.broken {
		return errQueueDriver
	}
	return nil
}

func (q *workQueue) finishDriver(key client.ObjectKey, outcome QueueOutcome, floor time.Time) time.Time {
	d := q.driver
	if d == nil || d.broken {
		return floor
	}
	actual, ok := d.impl.Complete(key, outcome, floor)
	d.running--
	if !ok || floor.IsZero() != actual.IsZero() || actual.Before(floor) {
		d.broken = true
		return floor
	}
	return actual
}

func (m *Manager) configureQueueDrivers(flags []string) error {
	for _, flag := range flags {
		fields := strings.Split(flag, ",")
		if len(fields) != 3 || fields[1] != "bounded-fifo" {
			return fmt.Errorf("expected --queue-driver=NAME,bounded-fifo,CAPACITY")
		}
		n, err := strconv.ParseUint(fields[2], 10, 32)
		if err != nil || n < 1 || n > maxDriverCapacity {
			return fmt.Errorf("workqueue capacity must be between 1 and 100000")
		}
		found := false
		for i := range m.controllers {
			entry := &m.controllers[i]
			if entry.name != fields[0] {
				continue
			}
			if entry.policy.NewQueue != nil {
				return fmt.Errorf("duplicate controller workqueue")
			}
			entry.policy.NewQueue = BoundedFIFO(int(n))
			found = true
			break
		}
		if !found {
			return fmt.Errorf("unknown controller for workqueue")
		}
	}
	return nil
}
