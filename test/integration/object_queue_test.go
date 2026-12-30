//go:build offline || envtest

package integration

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// client-go's Queue[T] replaces the storage under the dirty and processing
// sets. This policy chooses the most recently notified request, including
// a repeated Add for a request that has not been dispatched yet.
type recentObjects struct {
	rows    []reconcile.Request
	touches int
}

func (q *recentObjects) Len() int                 { return len(q.rows) }
func (q *recentObjects) Push(k reconcile.Request) { q.rows = append(q.rows, k) }
func (q *recentObjects) Pop() reconcile.Request {
	i := len(q.rows) - 1
	k := q.rows[i]
	q.rows = q.rows[:i]
	return k
}
func (q *recentObjects) Touch(k reconcile.Request) {
	i := slices.Index(q.rows, k)
	q.rows = slices.Delete(q.rows, i, i+1)
	q.Push(k)
	q.touches++
}

type standardQueue = workqueue.TypedRateLimitingInterface[reconcile.Request]

func primaryQueueOptions(storage *recentObjects) controller.Options {
	return controller.Options{
		MaxConcurrentReconciles: 1, SkipNameValidation: new(true),
		RateLimiter: workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](50*time.Millisecond, time.Second),
		NewQueue: func(_ string, l workqueue.TypedRateLimiter[reconcile.Request]) standardQueue {
			ready := workqueue.NewTypedWithConfig(workqueue.TypedQueueConfig[reconcile.Request]{Queue: storage})
			delays := workqueue.NewTypedDelayingQueueWithConfig(workqueue.TypedDelayingQueueConfig[reconcile.Request]{Queue: ready})
			return workqueue.NewTypedRateLimitingQueueWithConfig(l, workqueue.TypedRateLimitingQueueConfig[reconcile.Request]{DelayingQueue: delays})
		},
	}
}

func enqueueObjects(ns string, q standardQueue) {
	for _, name := range []string{"a", "b", "a", "c"} {
		q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: name}})
	}
}

func TestObjectQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var storage recentObjects
		var q standardQueue
		var seen []string
		var attempts []time.Time
		opts := primaryQueueOptions(&storage)
		opts.Reconciler = reconcile.Func(func(_ context.Context, req reconcile.Request) (reconcile.Result, error) {
			if req.Namespace != "team" {
				t.Errorf("wrong scope: %v", req)
			}
			seen = append(seen, req.Name)
			attempts = append(attempts, time.Now())
			switch len(seen) {
			case 1:
				// A running key becomes dirty, but Touch only applies to
				// ready keys. Exactly one follow-up competes at completion.
				q.Add(req)
				q.Add(req)
			case 3:
				return reconcile.Result{RequeueAfter: 200 * time.Millisecond}, nil
			case 4:
				return reconcile.Result{}, errors.New("retry")
			}
			return reconcile.Result{}, nil
		})
		ctl, err := controller.NewUnmanaged("object-queue", opts)
		if err != nil {
			t.Fatal(err)
		}
		if err = ctl.Watch(source.Func(func(_ context.Context, queue standardQueue) error {
			q = queue
			enqueueObjects("team", q)
			return nil
		})); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- ctl.Start(ctx) }()
		synctest.Wait()
		time.Sleep(250 * time.Millisecond)
		synctest.Wait()
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(seen, []string{"c", "c", "a", "b", "b", "a"}) || attempts[4].Sub(attempts[3]) != 50*time.Millisecond ||
			attempts[5].Sub(attempts[2]) != 200*time.Millisecond || !attempts[0].Equal(attempts[3]) ||
			storage.touches != 1 || storage.Len() != 0 || !q.ShuttingDown() {
			t.Fatalf("dispatch %v at %v, remaining %v", seen, attempts, storage.rows)
		}
	})
}
