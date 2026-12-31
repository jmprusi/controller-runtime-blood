package main

import (
	"errors"
	"strconv"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// TypedQueue adapts the single-dispatcher scheduler to values with stable,
// reflexive Go map equality. No part of a caller's key is encoded in the
// internal work item. One dispatcher owns the queue and all its methods.
// Workers may receive TypedItems and send them back to that dispatcher.
//
//	q := NewTypedQueue[string]()
//	q.Add("builds/weekly")
//	if item, ok := q.Take(time.Now()); ok {
//		q.FinishAfter(item, time.Now(), time.Minute)
//	}
type TypedQueue[K comparable] struct {
	queue   workQueue
	next    uint64
	ids     map[K]client.ObjectKey
	keys    map[client.ObjectKey]K
	running map[client.ObjectKey]*typedReceipt
}

// TypedItem authorizes exactly one completion on its originating queue.
// Passing a copy is fine. An old receipt or a changed key is rejected.
type TypedItem[K comparable] struct {
	Key K
	// RequeuePriority applies only to a scheduled retry, poll or positive
	// delay. Nil inherits the running rank. Dirty work keeps the higher rank.
	RequeuePriority *int32
	receipt         *typedReceipt
}

// Each dispatch allocates a fresh identity, independent of the lifetime
// of the scheduled key. Holding a receipt never retains the queue itself.
type typedReceipt struct{ id client.ObjectKey }

// NewTypedQueue uses 100ms exponential backoff capped at one minute, with
// three attempts including the first one.
func NewTypedQueue[K comparable]() *TypedQueue[K] {
	return NewTypedQueueWithPolicy[K](RunOptions{MaxAttempts: 3})
}

// NewTypedQueueWithPolicy uses only RetryBase, RetryMax, MaxAttempts,
// RetryFastAttempts and the optional RetryQPS/RetryBurst pair. Zero attempts
// means unlimited retries. Use positive durations or zero for defaults.
func NewTypedQueueWithPolicy[K comparable](opts RunOptions) *TypedQueue[K] {
	if opts.RetryBase <= 0 {
		opts.RetryBase = 100 * time.Millisecond
	}
	if opts.RetryMax <= 0 {
		opts.RetryMax = time.Minute
	}
	policy := RunOptions{
		RetryBase: opts.RetryBase, RetryMax: opts.RetryMax, MaxAttempts: opts.MaxAttempts,
		RetryFastAttempts: opts.RetryFastAttempts,
		// Isolate exhausted keys and allow polling with no Kubernetes binding.
		Watch: true, requestController: "typed", IsolateErrors: true,
	}
	if opts.RetryQPS > 0 && opts.RetryBurst > 0 {
		policy.RetryQPS, policy.RetryBurst = opts.RetryQPS, opts.RetryBurst
	}
	return &TypedQueue[K]{
		queue:   workQueue{options: policy},
		ids:     make(map[K]client.ObjectKey),
		keys:    make(map[client.ObjectKey]K),
		running: make(map[client.ObjectKey]*typedReceipt),
	}
}

func (q *TypedQueue[K]) Add(key K) { q.AddPriority(key, 0) }

func (q *TypedQueue[K]) AddPriority(key K, priority int32) {
	id, ok := q.ids[key]
	if !ok {
		id = client.ObjectKey{Name: strconv.FormatUint(q.next, 10)}
		q.next++
		q.ids[key], q.keys[id] = id, key
	}
	q.queue.addPriority(id, priority)
}

// Promote places due keys in the ready queue before later arrivals, even
// while every worker is busy. Take also promotes before dispatch.
func (q *TypedQueue[K]) Promote(now time.Time) { q.queue.promote(now) }

// Take promotes due keys first. Use a single monotonic timeline for all
// scheduling calls on a queue.
func (q *TypedQueue[K]) Take(now time.Time) (TypedItem[K], bool) {
	q.Promote(now)
	if !q.queue.hasReady() {
		return TypedItem[K]{}, false
	}
	state := q.queue.popReady()
	state.running = true
	state.verify = false
	receipt := &typedReceipt{id: state.key}
	q.running[state.key] = receipt
	return TypedItem[K]{Key: q.keys[state.key], receipt: receipt}, true
}

func (q *TypedQueue[K]) Pending() int { return len(q.queue.keys) }
func (q *TypedQueue[K]) Running() int { return len(q.running) }

func (q *TypedQueue[K]) NextDeadline() (time.Time, bool) {
	if len(q.queue.delayed) == 0 {
		return time.Time{}, false
	}
	return q.queue.delayed[0].due, true
}

func (q *TypedQueue[K]) NumRequeues(key K) int {
	if id, ok := q.ids[key]; ok {
		return q.queue.keys[id].limited
	}
	return 0
}

func (q *TypedQueue[K]) Finish(item TypedItem[K]) bool {
	return q.FinishAfter(item, time.Time{}, 0)
}

// FinishAfter resets the limiter. A new notification supersedes this delay.
func (q *TypedQueue[K]) FinishAfter(item TypedItem[K], now time.Time, delay time.Duration) bool {
	return q.complete(item, now, completion{result: reconcile.Result{RequeueAfter: delay}})
}

// Poll uses the limiter without consuming a failed attempt.
func (q *TypedQueue[K]) Poll(item TypedItem[K], now time.Time) bool {
	return q.complete(item, now, completion{result: reconcile.Result{Requeue: true}})
}

var errTypedRetry = errors.New("retry requested")

// Retry schedules another attempt subject to both the limiter and floor.
// False means stale receipt or exhaustion. A dirty notification survives
// exhaustion with a fresh budget.
func (q *TypedQueue[K]) Retry(item TypedItem[K], now time.Time, floor time.Duration) bool {
	return q.complete(item, now, completion{err: errTypedRetry, retryAfter: floor})
}

func (q *TypedQueue[K]) complete(item TypedItem[K], now time.Time, done completion) bool {
	receipt := item.receipt
	if receipt == nil || q.running[receipt.id] != receipt || q.keys[receipt.id] != item.Key {
		return false
	}
	delete(q.running, receipt.id)
	done.key = receipt.id
	if p := item.RequeuePriority; p != nil {
		done.result.Priority = new(int(*p))
	}
	if q.queue.metrics != nil && now.IsZero() {
		// Finish has no deadline argument, but work duration needs a timestamp.
		now = time.Now()
	}
	err := q.queue.complete(done, now)
	state := q.queue.keys[receipt.id]
	if state == nil {
		delete(q.ids, item.Key)
		delete(q.keys, receipt.id)
	}
	return err == nil && (done.err == nil || state != nil && state.failures > 0)
}
