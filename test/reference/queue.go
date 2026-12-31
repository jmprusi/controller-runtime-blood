package main

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// A single dispatcher owns all state, including one removable timer per key.
type workQueue struct {
	driver             *checkedObjectQueue
	snapshots          *snapshotPermits
	concurrent         workqueue.TypedRateLimitingInterface[client.ObjectKey]
	concurrentPriority priorityqueue.PriorityQueue[client.ObjectKey]
	defaultPriority    int32 // low only during initial or synthetic notifications
	resync             *resyncPlan
	metrics            *controllerMetrics
	options            RunOptions
	ready              readyHeap
	ranked             bool
	sequence           uint64
	nextStart          time.Time
	retries            retryBucket
	keys               map[client.ObjectKey]*keyState
	delayed            deadlines
	scheduled          int // successful requeues waiting for their deadline
}

type keyState struct {
	key                    client.ObjectKey
	liveUID                types.UID
	running, dirty, verify bool
	metricSlot             uint8 // depth class while ready, worker slot while running
	failures               int   // consecutive real errors for MaxAttempts
	limited                int   // limiter sequence across errors and explicit Requeue results
	due                    time.Time
	index                  int
	readyIndex             int // one-based position in the optional ready heap
	priority, followup     int32
	sequence               uint64
}
type deadlines []*keyState

func (d deadlines) Len() int           { return len(d) }
func (d deadlines) Less(i, j int) bool { return d[i].due.Before(d[j].due) }
func (d deadlines) Swap(i, j int)      { d[i], d[j] = d[j], d[i]; d[i].index = i; d[j].index = j }
func (d *deadlines) Push(x any)        { s := x.(*keyState); s.index = len(*d); *d = append(*d, s) }
func (d *deadlines) Pop() any {
	n := len(*d) - 1
	s := (*d)[n]
	(*d)[n] = nil
	*d = (*d)[:n]
	s.index = -1
	return s
}

func (q *workQueue) add(key client.ObjectKey) {
	if !q.coveredTick(key, q.defaultPriority) {
		q.addPriority(key, q.defaultPriority)
	}
}

func (q *workQueue) addPriority(key client.ObjectKey, priority int32) {
	if q.concurrent != nil {
		q.concurrentOffer(key, int(priority), 0, false)
		return
	}
	if d := q.driver; d != nil {
		if d.broken || q.keys[key] == nil && len(q.keys) >= d.capacity || !d.impl.Offer(key) {
			d.broken = true
			return
		}
		priority = 0
		defer q.checkDriver()
	}
	if q.keys == nil {
		q.keys = map[client.ObjectKey]*keyState{}
	}
	if s := q.keys[key]; s != nil {
		if s.running {
			if !s.dirty || priority > s.followup {
				s.followup = priority
			}
			s.dirty = true
			return
		}
		q.raise(key, priority)
		if s.verify {
			// A new event supersedes a successful delay, never a backoff.
			if s.index >= 0 {
				heap.Remove(&q.delayed, s.index)
				q.scheduled--
				q.pushReady(s)
			}
			s.verify = false
			s.liveUID = ""
		}
		return
	}
	s := &keyState{key: key, index: -1, priority: priority}
	q.keys[key] = s
	q.pushReady(s)
}

type completionKey struct{}
type completion struct {
	priority    int32
	observedUID types.UID
	liveUID     types.UID
	key         client.ObjectKey
	err         error
	result      reconcile.Result
	retryAfter  time.Duration
}

func retryable(err error) bool {
	if err == errReconciliationTimeout {
		return true
	}
	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		return false
	}
	code := status.Status().Code
	return code == 409 || code == 429 || code >= 500 && code <= 599
}

// RetryDelay runs synchronously on the dispatcher. The first retry is 1.
// The queue clamps the result to [0, RetryMax] before applying Retry-After.
// It forgets the count on ordinary success, RequeueAfter, terminal failure or exhaustion.
type RetryDelay func(key client.ObjectKey, retry int) time.Duration

// RateLimiter accepts client-go limiters directly. Give each controller its
// own instance. When and Forget run on its dispatcher and must not block.
// NumRequeues is for inspection; bucket limiters can report zero, so the
// queue always enforces the attempt budget from its own failure count.
type RateLimiter = workqueue.TypedRateLimiter[client.ObjectKey]

func (o RunOptions) backoff(key client.ObjectKey, retry int) time.Duration {
	if o.rateLimiter != nil {
		return min(o.RetryMax, max(0, o.rateLimiter.When(key)))
	}
	if o.retryDelay != nil {
		return min(o.RetryMax, max(0, o.retryDelay(key, retry)))
	}
	if o.RetryFastAttempts > 0 {
		if retry > o.RetryFastAttempts {
			return o.RetryMax
		}
		return o.RetryBase
	}
	delay := o.RetryBase
	for i := 1; i < retry && delay > 0 && delay < o.RetryMax; i++ {
		if delay > o.RetryMax-delay {
			return o.RetryMax
		}
		delay *= 2
	}
	return delay
}

func (q *workQueue) forget(s *keyState) {
	if limiter := q.options.rateLimiter; limiter != nil {
		limiter.Forget(s.key)
	}
	s.failures = 0
	s.limited = 0
}

// A caller can retain a limiter across runs. Release delayed, ready and
// in-flight retries when the dispatcher exits on shutdown or failure.
func (q *workQueue) forgetRetries() {
	if q.options.rateLimiter != nil {
		for _, s := range q.keys {
			if s.limited > 0 {
				q.forget(s)
			}
		}
	}
}

// A successful Requeue reserves rate-limit credit but never consumes an
// error attempt. Preserve the same limiter sequence until Forget, including
// when callbacks alternate between polling and retryable failures.
func (q *workQueue) rateLimited(s *keyState, done completion, now time.Time, floor time.Duration) {
	if s.limited < math.MaxInt {
		s.limited++
	}
	s.limited = max(s.limited, s.failures)
	bucket := q.retries.reserve(now, q.options.RetryQPS, q.options.RetryBurst)
	delay := max(q.options.backoff(done.key, s.limited), floor, bucket)
	s.verify = false
	if s.dirty {
		s.priority = max(s.priority, s.followup)
	}
	s.dirty = false
	if s.liveUID == "" {
		s.liveUID = done.liveUID
	}
	if m := q.queueStats(); m != nil && delay > 0 {
		m.retry()
	}
	s.due = now.Add(delay)
	if q.driver != nil {
		outcome := QueueRetry
		if s.failures == 0 {
			outcome = QueuePoll
		}
		s.due = q.finishDriver(s.key, outcome, s.due)
	}
	heap.Push(&q.delayed, s)
}

// Use an explicit priority only when this completion schedules another
// attempt. A fresh event is independent, so never lower its pending rank.
func (q *workQueue) overrideRequeue(s *keyState, result reconcile.Result) error {
	if q.driver != nil || result.Priority == nil {
		return nil
	}
	p := *result.Priority
	if p < math.MinInt32 || p > math.MaxInt32 {
		return fmt.Errorf("requeue priority out of range")
	}
	s.priority = int32(p)
	if s.dirty {
		s.followup = max(s.followup, s.priority)
	}
	return nil
}

func (q *workQueue) complete(done completion, now time.Time) error {
	s := q.keys[done.key]
	if m := q.queueStats(); m != nil {
		m.done(s, now)
	}
	s.running = false
	if done.err != nil {
		terminal := errors.Is(done.err, reconcile.TerminalError(nil))
		keyed := q.options.requestController != ""
		unlimited := keyed && q.options.MaxAttempts == 0
		if !terminal && (keyed || retryable(done.err)) && (unlimited || s.failures < q.options.MaxAttempts-1) {
			if err := q.overrideRequeue(s, done.result); err != nil {
				return err
			}
			if s.failures < math.MaxInt {
				s.failures++
			}
			// A handled response (e.g. GET 404 followed by POST) cannot
			// dictate the delay of an independent failure in the same attempt.
			var status *APIError
			if errors.As(done.err, &status) {
				done.retryAfter = max(done.retryAfter, status.RetryAfter)
			}
			q.rateLimited(s, done, now, done.retryAfter)
			if q.metrics != nil {
				q.metrics.retries.Add(1)
			}
			return nil
		}
		q.forget(s)
		if !terminal && !q.options.IsolateErrors {
			return fmt.Errorf("%s: %w", done.key, done.err)
		}
	} else if done.result.Requeue && done.result.RequeueAfter <= 0 {
		if !q.options.Watch {
			q.forget(s)
			return fmt.Errorf("%s: rate-limited Requeue requires a watch", done.key)
		}
		if err := q.overrideRequeue(s, done.result); err != nil {
			return err
		}
		s.failures = 0
		q.rateLimited(s, done, now, time.Millisecond)
		q.scheduled++
		return nil
	} else {
		q.forget(s)
		if done.result.RequeueAfter > 0 {
			if err := q.overrideRequeue(s, done.result); err != nil {
				return err
			}
		}
		if !s.dirty && done.result.RequeueAfter > 0 {
			s.liveUID = done.liveUID
			s.verify = true
			if m := q.queueStats(); m != nil {
				m.retry()
			}
			s.due = now.Add(done.result.RequeueAfter)
			s.due = q.finishDriver(s.key, QueueAfter, s.due)
			heap.Push(&q.delayed, s)
			q.scheduled++
			return nil
		}
	}
	if q.driver != nil {
		outcome := QueueDone
		if done.err == nil && done.result.RequeueAfter > 0 {
			outcome = QueueAfter
		}
		q.finishDriver(s.key, outcome, time.Time{})
	}
	if s.dirty {
		*s = keyState{key: done.key, index: -1, priority: s.followup, liveUID: s.liveUID}
		q.pushReady(s)
	} else {
		delete(q.keys, done.key)
	}
	return nil
}

func (q *workQueue) promote(now time.Time) {
	for len(q.delayed) > 0 && !q.delayed[0].due.After(now) {
		var s *keyState
		if d := q.driver; d != nil {
			if d.broken {
				return
			}
			key, ok := d.impl.Promote(now)
			s = q.keys[key]
			if !ok || s == nil || s.index < 0 || !s.due.Equal(q.delayed[0].due) {
				d.broken = true
				return
			}
			heap.Remove(&q.delayed, s.index)
		} else {
			s = heap.Pop(&q.delayed).(*keyState)
		}
		if s.verify || s.limited > 0 && s.failures == 0 {
			q.scheduled--
		}
		q.pushReady(s)
		q.checkDriver()
	}
}

var errReconciliationTimeout = errors.New("reconciliation timeout")

// The attempt owns its deadline. A canceled manager or a shorter socket
// timeout must never count as a controller timeout.
func (done *completion) execute(ctx context.Context, run attemptFunc, limit time.Duration, metrics *controllerMetrics) {
	if limit <= 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
	}
	done.executeAttempt(ctx, run, limit, metrics)
}

// Standalone typed workers don't have the object dispatcher's default
// request deadline. Both worker types use the same explicit deadline policy.
func (done *completion) executeAttempt(ctx context.Context, run attemptFunc, limit time.Duration, metrics *controllerMetrics) {
	done.executeWithLogPlan(ctx, run, limit, metrics, nil)
}

func (done *completion) executeWithLogPlan(ctx context.Context, run attemptFunc, limit time.Duration, metrics *controllerMetrics, plan func() ReconcileLogPlan) {
	ctx = context.WithValue(ctx, retryDelayKey{}, &done.retryAfter)
	ctx = context.WithValue(ctx, completionKey{}, done)
	start := metrics.start()
	var attempt *attemptLog
	if metrics != nil && metrics.logger != nil {
		attempt = metrics.logger.startWithPlan(metrics.name, done.key, plan)
		ctx = context.WithValue(ctx, attemptLogKey{}, attempt)
	}
	// Like controller-runtime, include log construction in elapsed metrics
	// but start the callback deadline only after constructing its logger.
	if limit > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, limit, errReconciliationTimeout)
		defer cancel()
	}
	done.result, done.err = run(ctx)
	timedOut := limit > 0 && ctx.Err() == context.DeadlineExceeded && context.Cause(ctx) == errReconciliationTimeout
	// A callback can handle its deadline and return a valid result. Only
	// normalize errors from the interrupted request, preserving explicit
	// success (including a side effect) and terminal policy decisions.
	if timedOut && done.err != nil && !errors.Is(done.err, reconcile.TerminalError(nil)) &&
		(errors.Is(done.err, context.DeadlineExceeded) || errors.Is(done.err, context.Canceled) || errors.Is(done.err, errReconciliationTimeout)) {
		done.err = errReconciliationTimeout
		if done.observedUID != "" {
			done.liveUID = done.observedUID
		}
	}
	metrics.finish(start, done.result, done.err, timedOut)
	if attempt != nil {
		attempt.finish(time.Since(start), done.result, done.err, timedOut)
	}
}

// One-shot runs drain everything. Watches can start or resume as soon as
// the only pending work consists of successful delayed requeues.
func runQueue[T any](ctx context.Context, q *workQueue, prepare func(client.ObjectKey, bool, types.UID) attemptFunc, workers int, events <-chan T, handle func(T) (bool, error)) error {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait(); q.forgetRetries() }()
	results := make(chan completion, workers)
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	active := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if events == nil && (len(q.keys) == 0 || q.options.Watch && len(q.keys) == q.scheduled) {
			return nil
		}
		now := time.Now()
		q.promote(now)
		if q.resync != nil && events != nil && !now.Before(q.resync.next) {
			if err := q.resync.tick(ctx, q, now); err != nil {
				return err
			}
		}
		if err := q.driverError(); err != nil {
			return err
		}
		for active < workers && q.hasReady() {
			if q.options.ReconcileQPS != 0 && q.earliestStart().After(time.Now()) {
				break
			}
			s := q.popReady()
			if err := q.driverError(); err != nil {
				return err
			}
			key := s.key
			uid := s.liveUID
			run := prepare(key, s.limited > 0 || s.verify, uid)
			if run == nil {
				if m := q.queueStats(); m != nil {
					m.done(s, time.Now())
				}
				q.forget(s)
				q.finishDriver(key, QueueDone, time.Time{})
				delete(q.keys, key)
				q.checkDriver()
				if err := q.driverError(); err != nil {
					return err
				}
				continue
			}
			s.liveUID = ""
			q.dispatched(time.Now())
			s.verify = false
			s.running = true
			active++
			priority := s.priority
			wg.Go(func() {
				if ctx.Err() != nil {
					return
				}
				result := completion{key: key, liveUID: uid, priority: priority}
				result.execute(ctx, run, q.options.ReconciliationTimeout, q.metrics)
				results <- result
			})
		}
		if events == nil && (len(q.keys) == 0 || q.options.Watch && len(q.keys) == q.scheduled) {
			return nil
		}
		var due <-chan time.Time
		var at time.Time
		if active < workers {
			at = q.nextWake()
		}
		// Expired driver timers join the ready queue even while all workers
		// are occupied or the dispatch gate is closed.
		if q.driver != nil && len(q.delayed) != 0 && (at.IsZero() || q.delayed[0].due.Before(at)) {
			at = q.delayed[0].due
		}
		if q.resync != nil && events != nil && (at.IsZero() || q.resync.next.Before(at)) {
			at = q.resync.next
		}
		if !at.IsZero() {
			timer.Reset(time.Until(at))
			due = timer.C
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-due:
		case ev, ok := <-events:
			if !ok {
				events = nil
				continue
			}
			keep, err := handle(ev)
			if err != nil {
				return err
			}
			if !keep {
				events = nil
			}
		case result := <-results:
			active--
			if err := q.complete(result, time.Now()); err != nil {
				return err
			}
			q.checkDriver()
		}
	}
}
