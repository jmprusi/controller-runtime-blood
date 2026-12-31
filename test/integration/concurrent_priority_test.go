//go:build offline

package integration

import (
	"testing"
	"testing/synctest"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
)

// Pin queue behavior independently of informer and reconciliation timing.
// The shared controller tests observe the corresponding GET and PATCH order.
func TestConcurrentPriorityOracle(t *testing.T) {
	type queue = priorityqueue.PriorityQueue[string]
	type opts = priorityqueue.AddOpts
	run := func(name string, body func(*testing.T, queue)) {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := priorityqueue.New[string]("")
				defer func() {
					if !q.ShuttingDown() {
						q.ShutDown()
					}
				}()
				body(t, q)
			})
		})
	}
	ready := func(t *testing.T, q queue, n int) {
		t.Helper()
		synctest.Wait()
		if got := q.Len(); got != n {
			t.Fatalf("ready = %d, want %d", got, n)
		}
	}
	take := func(t *testing.T, q queue, key string, rank int) {
		t.Helper()
		if q.Len() == 0 {
			t.Fatalf("missing ready key %s", key)
		}
		k, p, stop := q.GetWithPriority()
		if stop || k != key || p != rank {
			t.Fatalf("GetWithPriority returned (%q,%d,%t), want (%q,%d,false)", k, p, stop, key, rank)
		}
	}
	run("promote-to-class-tail", func(t *testing.T, q queue) {
		q.AddWithOpts(opts{Priority: new(-100)}, "initial", "promote")
		q.Add("peer")
		q.Add("promote")
		q.Add("tail")
		q.AddWithOpts(opts{Priority: new(-25)}, "promote")
		q.Add("peer")
		ready(t, q, 4)
		for _, key := range []string{"peer", "promote", "tail"} {
			take(t, q, key, 0)
			q.Done(key)
		}
		take(t, q, "initial", -100)
		q.Done("initial")
		ready(t, q, 0)
	})
	run("locked-dirty-key-retains-offer-order", func(t *testing.T, q queue) {
		q.AddWithOpts(opts{Priority: new(70)}, "busy")
		take(t, q, "busy", 70)
		q.AddWithOpts(opts{Priority: new(5)}, "busy", "peer", "busy", "tail")
		q.AddWithOpts(opts{Priority: new(-4)}, "busy")
		ready(t, q, 3)
		take(t, q, "peer", 5)
		q.Done("peer")
		q.Done("busy")
		take(t, q, "busy", 5)
		q.Done("busy")
		take(t, q, "tail", 5)
		q.Done("tail")
		ready(t, q, 0)
	})
	run("earliest-delay-and-highest-rank", func(t *testing.T, q queue) {
		q.AddWithOpts(opts{Priority: new(12), After: 5 * time.Second}, "timer")
		q.AddWithOpts(opts{Priority: new(1), After: 2 * time.Second}, "timer")
		q.AddWithOpts(opts{Priority: new(20), After: 4 * time.Second}, "timer")
		ready(t, q, 0)
		time.Sleep(time.Second)
		q.AddWithOpts(opts{Priority: new(20)}, "peer")
		ready(t, q, 1)
		time.Sleep(time.Second)
		ready(t, q, 2)
		// Timer joins this class when it becomes ready, after peer.
		take(t, q, "peer", 20)
		q.Done("peer")
		take(t, q, "timer", 20)
		q.Done("timer")
		time.Sleep(4 * time.Second)
		ready(t, q, 0)
	})
	run("immediate-add-consumes-alarm", func(t *testing.T, q queue) {
		q.AddWithOpts(opts{After: time.Minute, Priority: new(10)}, "timer")
		ready(t, q, 0)
		q.AddWithOpts(opts{Priority: new(5)}, "medium")
		q.AddWithOpts(opts{Priority: new(-1)}, "timer")
		ready(t, q, 2)
		take(t, q, "timer", 10)
		q.Forget("timer")
		q.Done("timer")
		take(t, q, "medium", 5)
		q.Done("medium")
		time.Sleep(time.Minute)
		ready(t, q, 0)
	})
	run("rate-delay-and-forget", func(t *testing.T, q queue) {
		for i, delay := range []time.Duration{5 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond} {
			q.AddWithOpts(opts{RateLimited: true, Priority: new(12)}, "retry")
			ready(t, q, 0)
			if q.NumRequeues("retry") != i+1 {
				t.Fatal("wrong limiter history")
			}
			time.Sleep(delay - time.Nanosecond)
			ready(t, q, 0)
			time.Sleep(time.Nanosecond)
			ready(t, q, 1)
			take(t, q, "retry", 12)
			q.Done("retry")
		}
		q.Forget("retry")
		if q.NumRequeues("retry") != 0 {
			t.Fatal("limiter history survived Forget")
		}
	})
	run("shutdown-wakes-blocked-workers", func(t *testing.T, q queue) {
		q.AddAfter("later", time.Hour)
		ready(t, q, 0)
		done := make(chan bool, 2)
		for range 2 {
			go func() { _, _, stop := q.GetWithPriority(); done <- stop }()
		}
		synctest.Wait()
		start := time.Now()
		q.ShutDown()
		if !<-done || !<-done || !time.Now().Equal(start) {
			t.Fatal("shutdown must release both workers without waiting for the deadline")
		}
		q.Add("ignored")
		ready(t, q, 0)
	})
}
