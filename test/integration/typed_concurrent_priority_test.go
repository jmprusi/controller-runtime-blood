//go:build offline

package integration

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

type rankedAssignment struct {
	namespace, target string
	shard             int64
}

type rankedDispatch struct {
	key      rankedAssignment
	priority int
	at       time.Time
}

// Observe what the upstream worker takes, including the priority chosen
// by the controller when it re-enqueues the result. The single worker owns
// the trace until it has stopped.
type rankedAssignmentQueue struct {
	priorityqueue.PriorityQueue[rankedAssignment]
	trace []rankedDispatch
}

func (q *rankedAssignmentQueue) GetWithPriority() (rankedAssignment, int, bool) {
	key, priority, stop := q.PriorityQueue.GetWithPriority()
	if !stop {
		q.trace = append(q.trace, rankedDispatch{key, priority, time.Now()})
	}
	return key, priority, stop
}

func TestTypedConcurrentPriorityOracle(t *testing.T) {
	const retry = 5 * time.Millisecond
	for _, tc := range []struct {
		name     string
		result   reconcile.Result
		fail     bool
		delay    time.Duration
		priority int
	}{
		{"error-inherits", reconcile.Result{}, true, retry, -100},
		{"error-zero-overrides", reconcile.Result{Priority: new(0), RequeueAfter: time.Minute}, true, retry, 0},
		{"poll-promoted", reconcile.Result{Priority: new(23), Requeue: true}, false, retry, 23},
		{"after-inherits", reconcile.Result{RequeueAfter: time.Second}, false, time.Second, -100},
		{"after-zero-overrides", reconcile.Result{Priority: new(0), RequeueAfter: time.Second}, false, time.Second, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				start := time.Now()
				a := rankedAssignment{"dev", "same", 1 << 53}
				b := rankedAssignment{"dev", "same", 1<<53 + 1}
				q := &rankedAssignmentQueue{PriorityQueue: priorityqueue.New[rankedAssignment]("")}
				var attempts atomic.Int32
				ctl, err := controller.NewTypedUnmanaged("typed-priority", controller.TypedOptions[rankedAssignment]{
					SkipNameValidation: new(true), MaxConcurrentReconciles: 1,
					NewQueue: func(string, workqueue.TypedRateLimiter[rankedAssignment]) workqueue.TypedRateLimitingInterface[rankedAssignment] {
						return q
					},
					Reconciler: reconcile.TypedFunc[rankedAssignment](func(_ context.Context, key rankedAssignment) (reconcile.Result, error) {
						attempt := attempts.Add(1)
						if key == a && attempt == 2 {
							if tc.fail {
								return tc.result, errors.New("temporary")
							}
							return tc.result, nil
						}
						return reconcile.Result{}, nil
					}),
				})
				if err != nil {
					t.Fatal(err)
				}
				err = ctl.Watch(source.TypedFunc[rankedAssignment](func(_ context.Context, w workqueue.TypedRateLimitingInterface[rankedAssignment]) error {
					offered := w.(priorityqueue.PriorityQueue[rankedAssignment])
					offered.AddWithOpts(priorityqueue.AddOpts{Priority: new(-100)}, a, b)
					offered.Add(b) // promote only the second shard, preserving a's initial class
					return nil
				}))
				if err != nil {
					t.Fatal(err)
				}
				done := make(chan error, 1)
				go func() { done <- ctl.Start(ctx) }()
				synctest.Wait()
				time.Sleep(tc.delay - time.Nanosecond)
				synctest.Wait()
				if attempts.Load() != 2 {
					t.Fatalf("before due time: got %d attempts, want 2", attempts.Load())
				}
				time.Sleep(time.Nanosecond)
				synctest.Wait()
				cancel()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				want := []rankedDispatch{{b, 0, start}, {a, -100, start}, {a, tc.priority, start.Add(tc.delay)}}
				if attempts.Load() != 3 || !slices.Equal(q.trace, want) || q.NumRequeues(a) != 0 || !q.ShuttingDown() {
					t.Fatalf("attempts=%d, dispatches=%+v, want %+v; retries=%d, shutdown=%t", attempts.Load(), q.trace, want, q.NumRequeues(a), q.ShuttingDown())
				}
			})
		})
	}
}
