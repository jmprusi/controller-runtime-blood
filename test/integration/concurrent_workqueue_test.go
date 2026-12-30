//go:build typedqueue

package integration

import (
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/client-go/util/workqueue"
)

// Pin the public worker-facing interface directly against client-go. The
// standalone Blood tests deliberately exercise this separately from the
// manager's dispatcher-owned queue, whose retry outcomes already imply Done.
func TestConcurrentWorkqueue(t *testing.T) {
	type key struct {
		Group string
		ID    uint64
	}
	a, b := key{"a", 1<<62 + 7}, key{"b", 1<<62 + 7}
	type queue = workqueue.TypedRateLimitingInterface[key]
	run := func(name string, body func(*testing.T, queue)) {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := workqueue.NewTypedRateLimitingQueue(workqueue.NewTypedItemExponentialFailureRateLimiter[key](time.Second, 4*time.Second))
				defer q.ShutDown()
				body(t, q)
			})
		})
	}
	get := func(t *testing.T, q queue, want key) {
		t.Helper()
		if x, closed := q.Get(); closed || x != want {
			t.Fatalf("Get() = %v, %v, want %v", x, closed, want)
		}
	}
	run("dirty once and FIFO", func(t *testing.T, q queue) {
		q.Add(a)
		q.Add(a)
		get(t, q, a)
		for range 20 {
			go q.Add(a)
		}
		synctest.Wait()
		q.Add(b)
		if q.Len() != 1 {
			t.Fatal("in-flight or dirty key counted as ready")
		}
		q.Done(a)
		get(t, q, b)
		get(t, q, a)
		q.Done(b)
		q.Done(a)
		if q.Len() != 0 {
			t.Fatal("duplicates were not coalesced")
		}
	})
	run("earliest delay survives an immediate add", func(t *testing.T, q queue) {
		q.AddAfter(a, 5*time.Second)
		q.AddAfter(a, 2*time.Second)
		q.AddAfter(a, 4*time.Second)
		q.AddAfter(a, 0)
		get(t, q, a)
		q.Done(a)
		synctest.Wait()
		if q.Len() != 0 {
			t.Fatal("future items counted in Len")
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		q.Add(b)
		get(t, q, a)
		get(t, q, b)
		q.Done(a)
		q.Done(b)
		time.Sleep(6 * time.Second)
		synctest.Wait()
		if q.Len() != 0 {
			t.Fatal("obsolete deadline survived")
		}
	})
	run("forget resets limiter without unscheduling", func(t *testing.T, q queue) {
		q.Add(a)
		get(t, q, a)
		q.AddRateLimited(a)
		q.Done(a)
		if q.NumRequeues(a) != 1 {
			t.Fatal("Done forgot rate history")
		}
		get(t, q, a)
		q.AddRateLimited(a)
		q.AddRateLimited(a)
		if q.NumRequeues(a) != 3 || q.NumRequeues(b) != 0 {
			t.Fatal("per-key history mismatch")
		}
		q.Forget(a)
		if q.NumRequeues(a) != 0 {
			t.Fatal("Forget retained rate history")
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if q.Len() != 0 {
			t.Fatal("delayed key raced the worker")
		}
		q.Done(a)
		if q.Len() != 1 {
			t.Fatal("Forget removed delayed work")
		}
		get(t, q, a)
		q.Done(a)
	})
	run("shutdown ignores offers and returns buffered keys", func(t *testing.T, q queue) {
		q.Add(a)
		get(t, q, a)
		q.Add(a)
		q.Add(b)
		q.ShutDown()
		q.Add(b)
		q.Done(a)
		get(t, q, b)
		q.Done(b)
		get(t, q, a)
		q.Done(a)
		q.Add(b)
		q.AddAfter(a, time.Second)
		if _, ok := q.Get(); !ok || !q.ShuttingDown() {
			t.Fatal("queue accepted work after shutdown")
		}
	})
	for _, force := range []bool{false, true} {
		name := "drain waits for Done"
		if force {
			name = "shutdown interrupts drain"
		}
		run(name, func(t *testing.T, q queue) {
			q.Add(a)
			get(t, q, a)
			stopped := make(chan bool, 1)
			go func() { _, down := q.Get(); stopped <- down }()
			synctest.Wait()
			drained := make(chan struct{})
			go func() { q.ShutDownWithDrain(); close(drained) }()
			synctest.Wait()
			if !q.ShuttingDown() || !<-stopped {
				t.Fatal("waiting worker did not stop")
			}
			select {
			case <-drained:
				t.Fatal("drain ignored active worker")
			default:
			}
			if force {
				q.ShutDown()
			} else {
				q.Done(a)
			}
			<-drained
			if force {
				q.Done(a)
			}
		})
	}
}
