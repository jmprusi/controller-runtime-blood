//go:build offline || envtest

package integration

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// Replace only client-go's delaying layer, retaining its processing and
// dirty sets and rate limiter. This particular policy rounds deadlines up
// to the next tick. Fresh events cancel fixed requeues but cannot shorten
// error backoff. The latter is a property of this driver, not client-go's
// default Add implementation.
type objectDelays struct {
	workqueue.TypedInterface[reconcile.Request]
	limiter      workqueue.TypedRateLimiter[reconcile.Request]
	mu           sync.Mutex
	waiting      map[reconcile.Request]*time.Timer
	reservations []time.Duration
	hold         time.Duration
}

func (q *objectDelays) Add(key reconcile.Request) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if pending := q.waiting[key]; pending != nil {
		if q.limiter.NumRequeues(key) > 0 {
			return
		}
		pending.Stop()
		delete(q.waiting, key)
	}
	q.TypedInterface.Add(key)
}

func (q *objectDelays) AddAfter(key reconcile.Request, delay time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.ShuttingDown() {
		return
	}
	if old := q.waiting[key]; old != nil {
		old.Stop()
	}
	q.reservations = append(q.reservations, delay)
	const tick = 10 * time.Millisecond
	deadline := time.Now().Add(delay + q.hold)
	if rem := deadline.UnixNano() % int64(tick); rem != 0 {
		deadline = deadline.Add(tick - time.Duration(rem))
	}
	var timer *time.Timer
	timer = time.AfterFunc(time.Until(deadline), func() {
		q.mu.Lock()
		defer q.mu.Unlock()
		if q.waiting[key] != timer {
			return
		}
		delete(q.waiting, key)
		q.TypedInterface.Add(key)
	})
	q.waiting[key] = timer
}

func (q *objectDelays) ShutDown() {
	q.mu.Lock()
	defer q.mu.Unlock()
	for key, timer := range q.waiting {
		timer.Stop()
		delete(q.waiting, key)
	}
	q.TypedInterface.ShutDown()
}

func TestObjectDelays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var q *objectDelays
		key := func(ns, name string) reconcile.Request {
			return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: name}}
		}
		fixed, retry, other := key("dev", "app"), key("qa", "app"), key("dev", "other")
		limiter := workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](12*time.Millisecond, time.Second)
		var seen []reconcile.Request
		var dispatch []time.Duration
		start := time.Now()
		opts := controller.Options{
			MaxConcurrentReconciles: 1, SkipNameValidation: new(true), RateLimiter: limiter,
			NewQueue: func(name string, actual workqueue.TypedRateLimiter[reconcile.Request]) standardQueue {
				if name != "object-delays" || actual != limiter {
					t.Errorf("wrong factory arguments: %q, %T", name, actual)
				}
				q = &objectDelays{
					TypedInterface: workqueue.NewTyped[reconcile.Request](),
					limiter:        actual, waiting: make(map[reconcile.Request]*time.Timer),
				}
				return workqueue.NewTypedRateLimitingQueueWithConfig(actual, workqueue.TypedRateLimitingQueueConfig[reconcile.Request]{DelayingQueue: q})
			},
			Reconciler: reconcile.Func(func(_ context.Context, req reconcile.Request) (reconcile.Result, error) {
				seen = append(seen, req)
				dispatch = append(dispatch, time.Since(start))
				switch req {
				case fixed:
					if len(seen) == 1 {
						return reconcile.Result{RequeueAfter: 87 * time.Millisecond}, nil
					}
				case retry:
					if n := limiter.NumRequeues(req); n < 2 {
						return reconcile.Result{}, errors.New("retry")
					}
					return reconcile.Result{RequeueAfter: time.Hour}, nil
				case other:
					if len(seen) == 3 {
						return reconcile.Result{RequeueAfter: 21 * time.Millisecond}, nil
					}
				}
				return reconcile.Result{}, nil
			}),
		}
		ctl, err := controller.NewUnmanaged("object-delays", opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := ctl.Watch(source.Func(func(_ context.Context, queue standardQueue) error {
			queue.Add(fixed)
			queue.Add(retry)
			queue.Add(other)
			return nil
		})); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- ctl.Start(ctx) }()
		synctest.Wait()
		if q == nil || len(q.waiting) != 3 {
			t.Fatal("missing scheduled work")
		}
		time.Sleep(5 * time.Millisecond)
		q.Add(fixed)
		q.Add(retry)
		synctest.Wait()
		time.Sleep(95 * time.Millisecond)
		synctest.Wait()
		if !slices.Equal(seen, []reconcile.Request{fixed, retry, other, fixed, retry, other, retry}) ||
			!slices.Equal(dispatch, []time.Duration{0, 0, 0, 5 * time.Millisecond, 20 * time.Millisecond, 30 * time.Millisecond, 50 * time.Millisecond}) {
			t.Fatalf("dispatch %v at %v", seen, dispatch)
		}
		if !slices.Equal(q.reservations, []time.Duration{87 * time.Millisecond, 12 * time.Millisecond, 21 * time.Millisecond, 24 * time.Millisecond, time.Hour}) ||
			len(q.waiting) != 1 || q.waiting[retry] == nil || limiter.NumRequeues(retry) != 0 {
			t.Fatalf("reservations %v, timers %v", q.reservations, q.waiting)
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if !q.ShuttingDown() || len(q.waiting) != 0 {
			t.Fatal("shutdown retained a timer")
		}
	})
}
