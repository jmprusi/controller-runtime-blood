package main

import (
	"context"
	"errors"
	"math"
	"reflect"
	"sync"
	"time"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// ConcurrentQueueFactory returns a fresh, empty queue for this registration
// and run. The controller owns ShutDown. Add must accept initial population
// and warm standby events before any workers start. Get may block; ShutDown
// must wake all callers without waiting for Done. Other calls must be bounded.
// Equal namespace/name pairs must never run simultaneously.
//
// The queue owns deduplication, capacity, timers, rate history and any
// workqueue instrumentation. It receives ordinary Add calls without priority.
// Each admitted resync is also an Add, even if work is running or delayed.
// The driver's usual dirty-key and delayed-offer semantics apply.
// Retry-After hints cannot be combined with AddRateLimited. Controller metrics,
// logs, per-attempt timeouts and the worker limit still apply.
type ConcurrentQueueFactory func(name string) workqueue.TypedRateLimitingInterface[client.ObjectKey]

// ConcurrentPriorityQueueFactory has the same lifetime and concurrency
// contract, but offers and receipts carry signed 32-bit priorities.
type ConcurrentPriorityQueueFactory func(name string) priorityqueue.PriorityQueue[client.ObjectKey]

// ConcurrentQueueMode selects a built-in driver. Zero leaves scheduling unchanged.
type ConcurrentQueueMode uint8

const (
	ConcurrentFIFO ConcurrentQueueMode = iota + 1
	ConcurrentPriority
)

func (mode ConcurrentQueueMode) valid() bool {
	return mode == ConcurrentFIFO || mode == ConcurrentPriority
}

func (c Controller) hasConcurrentQueue() bool {
	return c.BuiltinConcurrent != 0 || c.NewConcurrentQueue != nil || c.NewConcurrentPriorityQueue != nil
}

func (c Controller) concurrentRanked() bool {
	return c.BuiltinConcurrent == ConcurrentPriority || c.NewConcurrentPriorityQueue != nil
}

func (c *Controller) useConcurrentQueue(priority bool) {
	c.BuiltinConcurrent = ConcurrentFIFO
	if priority {
		c.BuiltinConcurrent = ConcurrentPriority
	}
}

func (q *workQueue) concurrentFactory(c Controller) ConcurrentQueueFactory {
	if c.BuiltinConcurrent != 0 {
		return func(name string) workqueue.TypedRateLimitingInterface[client.ObjectKey] {
			driver := builtinQueue[client.ObjectKey](name, c.BuiltinConcurrent, q.metrics)
			q.concurrentPriority, _ = driver.(priorityqueue.PriorityQueue[client.ObjectKey])
			return driver
		}
	}
	if factory := c.NewConcurrentPriorityQueue; factory != nil {
		return func(name string) workqueue.TypedRateLimitingInterface[client.ObjectKey] {
			q.concurrentPriority = factory(name)
			return q.concurrentPriority
		}
	}
	return c.NewConcurrentQueue
}

func (q *workQueue) concurrentOffer(key client.ObjectKey, priority int, delay time.Duration, retry bool) {
	switch {
	case q.concurrentPriority != nil:
		q.concurrentPriority.AddWithOpts(priorityqueue.AddOpts{Priority: &priority, After: delay, RateLimited: retry}, key)
	case retry:
		q.concurrent.AddRateLimited(key)
	case delay > 0:
		q.concurrent.AddAfter(key, delay)
	default:
		q.concurrent.Add(key)
	}
}

func (q *workQueue) concurrentGet() (client.ObjectKey, int, bool) {
	if q.concurrentPriority != nil {
		return q.concurrentPriority.GetWithPriority()
	}
	key, stopped := q.concurrent.Get()
	return key, 0, stopped
}

// As in controller-runtime, a non-nil error supersedes the requested
// delay but retains a result's explicit priority for the retry.
func (q *workQueue) requeuePriority(call *completion) (int, error) {
	if q.concurrentPriority != nil && call.result.Priority != nil && !errors.Is(call.err, reconcile.TerminalError(nil)) &&
		(call.err != nil || call.result.Requeue || call.result.RequeueAfter > 0) {
		p := *call.result.Priority
		if p < math.MinInt32 || p > math.MaxInt32 {
			return 0, errors.New("concurrent requeue priority out of range")
		}
		return p, nil
	}
	return int(call.priority), nil
}

func concurrentRequestFIFO(_ string) workqueue.TypedRateLimitingInterface[client.ObjectKey] {
	return workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[client.ObjectKey]())
}

func validateConcurrentQueue(policy Controller, raw RunOptions, shared bool) error {
	if err := policy.validate(); err != nil {
		return err
	}
	if !shared || !raw.Cache || !raw.Watch {
		return errors.New("concurrent queues require shared watched caches")
	}
	if raw.PriorityAnnotation != "" && !policy.concurrentRanked() || raw.ReconcileQPS != 0 ||
		raw.MaxAttempts != 0 || raw.RetryBase != 0 || raw.RetryMax != 0 || raw.RetryFastAttempts != 0 || raw.RetryQPS != 0 {
		return errors.New("concurrent queues cannot use priority, dispatch rate, attempt or retry options")
	}
	return nil
}

var errConcurrentQueueStopped = errors.New("concurrent request queue stopped while running")

func (q *workQueue) installConcurrent(ctx context.Context, name string, factory ConcurrentQueueFactory) (func(), error) {
	impl := factory(name)
	if impl == nil || reflect.ValueOf(impl).Kind() == reflect.Pointer && reflect.ValueOf(impl).IsNil() || impl.ShuttingDown() {
		return nil, errors.New("concurrent requests require a live queue")
	}
	if impl.Len() != 0 {
		impl.ShutDown()
		return nil, errors.New("concurrent request queue must start empty")
	}
	q.concurrent = impl
	stop := sync.OnceFunc(impl.ShutDown)
	// Cover cancellation during initial population as well as parked Gets.
	unregister := context.AfterFunc(ctx, stop)
	return func() {
		unregister()
		stop()
	}, nil
}

// Start only after shared cache sync and leader activation. The dispatcher
// alone updates stores and routing indexes. Workers access the synchronized
// reader for keys or object snapshots and never read the dispatcher's store.
func (q *workQueue) runConcurrentRequests(parent context.Context, s source, workers int, updates <-chan informerUpdate,
	process func(informerUpdate) (bool, error), stop func()) error {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	var group sync.WaitGroup
	group.Go(func() {
		// Run sweeps on the one informer dispatcher. A nil tick disables
		// this path without a timer or a separate producer task.
		var timer *time.Timer
		var tick <-chan time.Time
		if q.resync != nil {
			timer = time.NewTimer(time.Until(q.resync.next))
			defer timer.Stop()
			tick = timer.C
		}
		for ctx.Err() == nil {
			select {
			case <-ctx.Done():
				return
			case <-tick:
				if err := q.resync.tick(ctx, q, time.Now()); err != nil {
					cancel(err)
					return
				}
				timer.Reset(time.Until(q.resync.next))
			case event, open := <-updates:
				if !open {
					cancel(errors.New("concurrent request input closed"))
					return
				}
				keep, err := process(event)
				if err != nil {
					cancel(err)
					return
				}
				if !keep {
					cancel(errors.New("concurrent request input ended"))
					return
				}
			}
		}
	})
	var running sync.Map
	for range workers {
		group.Go(func() {
			for ctx.Err() == nil {
				key, priority, stopped := q.concurrentGet()
				if stopped {
					cancel(errConcurrentQueueStopped)
					return
				}
				if err := q.concurrentAttempt(ctx, s, key, priority, &running); err != nil {
					cancel(err)
					return
				}
			}
		})
	}
	<-ctx.Done()
	stop()
	group.Wait()
	return context.Cause(ctx)
}

func (q *workQueue) concurrentAttempt(ctx context.Context, s source, key client.ObjectKey, priority int, running *sync.Map) error {
	driver := q.concurrent
	defer driver.Done(key) // including every successful Get racing cancellation
	if ctx.Err() != nil {
		return nil
	}
	if driver.ShuttingDown() {
		return errConcurrentQueueStopped
	}
	if priority < math.MinInt32 || priority > math.MaxInt32 {
		return errors.New("concurrent queue returned invalid priority")
	}
	if !s.binding.resource.acceptsNamespace(key.Namespace) || !validObjectName(key.Name) {
		return errors.New("concurrent queue returned invalid request key")
	}
	if _, duplicate := running.LoadOrStore(key, struct{}{}); duplicate {
		return errors.New("concurrent queue delivered an already running request")
	}
	defer running.Delete(key)
	if q.snapshots != nil {
		return q.snapshotAttempt(ctx, s, key, int32(priority))
	}
	call := completion{key: key, priority: int32(priority)}
	call.execute(ctx, s.prepare(key, false, ""), q.options.ReconciliationTimeout, q.metrics)
	if ctx.Err() != nil || driver.ShuttingDown() {
		return nil
	}
	priority, err := q.requeuePriority(&call)
	if err != nil {
		return err
	}
	switch {
	case errors.Is(call.err, reconcile.TerminalError(nil)):
		// controller-runtime leaves prior rate history intact on terminal errors.
	case call.err != nil:
		q.concurrentOffer(key, priority, 0, true)
		if q.metrics != nil {
			q.metrics.retries.Add(1)
		}
	case call.result.RequeueAfter > 0:
		driver.Forget(key)
		q.concurrentOffer(key, priority, call.result.RequeueAfter, false)
	case call.result.Requeue:
		q.concurrentOffer(key, priority, 0, true)
	default:
		driver.Forget(key)
	}
	return nil
}
