//go:build offline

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
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// Unlike a custom workqueue.Queue storage layer, this queue owns the
// processing and dirty state too. Dispatch the greatest namespace/name
// first. Delegate only the timer and rate-limiter adapters to client-go.
type primaryDriver struct {
	changed *sync.Cond
	ready   map[reconcile.Request]bool
	active  map[reconcile.Request]bool // value is dirty while running
	offered []reconcile.Request
	done    []reconcile.Request
	stops   int
}

func (q *primaryDriver) Add(k reconcile.Request) {
	q.changed.L.Lock()
	defer q.changed.L.Unlock()
	if q.stops != 0 {
		return
	}
	q.offered = append(q.offered, k)
	if _, running := q.active[k]; running {
		q.active[k] = true
		return
	}
	q.ready[k] = true
	q.changed.Signal()
}

func (q *primaryDriver) Get() (reconcile.Request, bool) {
	q.changed.L.Lock()
	defer q.changed.L.Unlock()
	for len(q.ready) == 0 && q.stops == 0 {
		q.changed.Wait()
	}
	if len(q.ready) == 0 {
		return reconcile.Request{}, true
	}
	var next reconcile.Request
	for k := range q.ready {
		if k.String() > next.String() {
			next = k
		}
	}
	delete(q.ready, next)
	q.active[next] = false
	return next, false
}

func (q *primaryDriver) Done(k reconcile.Request) {
	q.changed.L.Lock()
	defer q.changed.L.Unlock()
	q.done = append(q.done, k)
	if q.active[k] {
		q.ready[k] = true
	}
	delete(q.active, k)
	q.changed.Broadcast()
}

func (q *primaryDriver) Len() int {
	q.changed.L.Lock()
	defer q.changed.L.Unlock()
	return len(q.ready)
}

func (q *primaryDriver) ShuttingDown() bool {
	q.changed.L.Lock()
	defer q.changed.L.Unlock()
	return q.stops != 0
}

func (q *primaryDriver) ShutDown() {
	q.changed.L.Lock()
	defer q.changed.L.Unlock()
	q.stops++
	q.changed.Broadcast()
}

func (q *primaryDriver) ShutDownWithDrain() {
	q.ShutDown()
	q.changed.L.Lock()
	defer q.changed.L.Unlock()
	for len(q.active) != 0 {
		q.changed.Wait()
	}
}

func TestPrimaryQueueDriver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		key := func(ns, name string) reconcile.Request {
			return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: name}}
		}
		first, retry, other := key("qa", "app"), key("dev", "worker"), key("dev", "app")
		last := key("qa", "stop")
		limiter := workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](time.Second, time.Minute)
		var queue *primaryDriver
		var builds int
		var seen []reconcile.Request
		var at []time.Duration
		start := time.Now()
		release := make(chan struct{})
		const name = "offline-primary-driver"
		ctl, err := controller.NewUnmanaged(name, controller.Options{
			MaxConcurrentReconciles: 1, EnableWarmup: new(true), SkipNameValidation: new(true), RateLimiter: limiter,
			NewQueue: func(controllerName string, l workqueue.TypedRateLimiter[reconcile.Request]) standardQueue {
				if controllerName != name || l != limiter {
					t.Errorf("unexpected factory inputs %q, %T", controllerName, l)
				}
				builds++
				queue = &primaryDriver{
					changed: sync.NewCond(&sync.Mutex{}),
					ready:   make(map[reconcile.Request]bool),
					active:  make(map[reconcile.Request]bool),
				}
				timers := workqueue.NewTypedDelayingQueueWithConfig(workqueue.TypedDelayingQueueConfig[reconcile.Request]{Queue: queue})
				return workqueue.NewTypedRateLimitingQueueWithConfig(l, workqueue.TypedRateLimitingQueueConfig[reconcile.Request]{DelayingQueue: timers})
			},
			Reconciler: reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
				seen = append(seen, req)
				at = append(at, time.Since(start))
				switch {
				case req == first && len(seen) == 1:
					select {
					case <-release:
					case <-ctx.Done():
					}
				case req == retry && limiter.NumRequeues(req) == 0:
					return reconcile.Result{}, errors.New("transient")
				case req == last:
					<-ctx.Done()
				}
				return reconcile.Result{}, nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		var send standardQueue
		if err := ctl.Watch(source.Func(func(_ context.Context, w standardQueue) error {
			send = w
			// The priority wrapper strips these hints for a non-priority
			// NewQueue. Neither FIFO nor LIFO would pick first initially.
			p := w.(priorityqueue.PriorityQueue[reconcile.Request])
			p.AddWithOpts(priorityqueue.AddOpts{Priority: new(100)}, other)
			p.AddWithOpts(priorityqueue.AddOpts{Priority: new(-100)}, first, first)
			w.Add(retry)
			return nil
		})); err != nil {
			t.Fatal(err)
		}
		if builds != 0 {
			t.Fatal("NewQueue ran before warmup")
		}
		if err := ctl.(interface{ Warmup(context.Context) error }).Warmup(ctx); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if builds != 1 || len(seen) != 0 || queue.Len() != 3 || !slices.Equal(queue.offered, []reconcile.Request{other, first, first, retry}) {
			t.Fatalf("warmup builds %d, attempts %v, queue %+v", builds, seen, queue)
		}

		done := make(chan error, 1)
		go func() { done <- ctl.Start(ctx) }()
		synctest.Wait()
		send.Add(first)
		send.Add(first)
		if !slices.Equal(seen, []reconcile.Request{first}) || queue.Len() != 2 || !queue.active[first] || len(queue.done) != 0 {
			t.Fatalf("before Done: attempts %v, queue %+v", seen, queue)
		}
		close(release)
		synctest.Wait()
		want := []reconcile.Request{first, first, retry, other}
		if !slices.Equal(seen, want) || !slices.Equal(queue.done, want) || limiter.NumRequeues(retry) != 1 || queue.Len() != 0 {
			t.Fatalf("dirty redelivery and retry: attempts %v, queue %+v", seen, queue)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		want = append(want, retry)
		if !slices.Equal(seen, want) || !slices.Equal(at, []time.Duration{0, 0, 0, 0, time.Second}) || limiter.NumRequeues(retry) != 0 {
			t.Fatalf("retry attempts %v at %v, limiter %d", seen, at, limiter.NumRequeues(retry))
		}

		// v0.25.3 signals queue shutdown concurrently with worker
		// cancellation. Both shutdown and final Done must have happened
		// by quiescence. No relative order is assumed between them.
		send.Add(last)
		synctest.Wait()
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		want = append(want, last)
		if builds != 1 || queue.stops != 1 || len(queue.active) != 0 || queue.Len() != 0 ||
			!slices.Equal(seen, want) || !slices.Equal(queue.done, want) {
			t.Fatalf("shutdown builds %d, attempts %v, queue %+v", builds, seen, queue)
		}
	})
}
