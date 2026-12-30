package main

import (
	"context"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestPollingUsesLimiterIndependentOfFailureBudget(t *testing.T) {
	q, l := statefulQueue()
	q.options.Watch = true
	q.options.MaxAttempts = 2
	q.metrics = &controllerMetrics{}
	key := client.ObjectKey{Namespace: "dev", Name: "app"}
	q.addPriority(key, 3)
	now := time.Unix(1, 0)
	poll := reconcile.Result{Requeue: true}
	for i := 1; i <= 5; i++ {
		s := q.popReady()
		s.running = true
		if i == 1 {
			q.addPriority(key, 8)
		}
		done := completion{key: key, liveUID: "first", result: poll}
		if i == 2 || i == 4 {
			done.err = &APIError{Code: 409}
		}
		if err := q.complete(done, now); err != nil {
			t.Fatal(err)
		}
		if s.liveUID != "first" || s.priority != 8 || l.NumRequeues(key) != i || s.limited != i {
			t.Fatalf("reservation %d lost state: %+v", i, s)
		}
		if (done.err == nil) != (q.scheduled == 1) {
			t.Fatalf("attempt %d accounted as wrong timer type", i)
		}
		q.addPriority(key, 5)
		q.promote(s.due.Add(-time.Nanosecond))
		if q.hasReady() {
			t.Fatal("overrode backoff on update")
		}
		now = s.due
		q.promote(now)
		if !q.hasReady() || q.scheduled != 0 {
			t.Fatal("poll not promoted")
		}
	}
	if q.metrics.retries.Load() != 2 {
		t.Fatal("poll counted as a failure retry")
	}
	q.popReady().running = true
	if err := q.complete(completion{key: key, result: reconcile.Result{Requeue: true, RequeueAfter: time.Minute}}, now); err != nil {
		t.Fatal(err)
	}
	if l.NumRequeues(key) != 0 || !q.keys[key].verify || q.keys[key].due.Sub(now) != time.Minute {
		t.Fatal("RequeueAfter did not forget and take priority")
	}
	q.add(key)
	q.popReady().running = true
	if err := q.complete(completion{key: key, result: poll}, now); err != nil {
		t.Fatal(err)
	}
	if l.NumRequeues(key) != 1 {
		t.Fatal("requeue failed to reserve again")
	}
	q.forgetRetries()
	if l.NumRequeues(key) != 0 {
		t.Fatal("shutdown leaked a reservation")
	}
}

func TestPollingWatchOnlyAndCallbackPrecedence(t *testing.T) {
	r := Mirror{controllers: []Controller{{After: func(*Object, bool) (reconcile.Result, error) { return reconcile.Result{Requeue: true}, nil }}}}
	state := completion{}
	ctx := context.WithValue(t.Context(), completionKey{}, &state)
	original := &Object{}
	original.UID = "old"
	result, err := r.after(ctx, original, false)
	if err != nil || !result.Requeue || state.liveUID != "old" {
		t.Fatal("polling annotation callback lost UID or request")
	}
	key := client.ObjectKey{Name: "app"}
	q := workQueue{}
	q.add(key)
	q.popReady().running = true
	if q.complete(completion{key: key, result: result}, time.Now()) == nil {
		t.Fatal("one-shot polling would not terminate")
	}
	q.options.Watch = true
	q.options.RetryMax = time.Second
	q.options.retryDelay = func(client.ObjectKey, int) time.Duration { return 0 }
	now := time.Now()
	if err := q.complete(completion{key: key, result: result}, now); err != nil || q.keys[key].due.Sub(now) != time.Millisecond {
		t.Fatal("zero-delay poll may loop without yielding")
	}
	q.promote(now.Add(time.Millisecond))
	q.popReady().running = true
	if err := q.complete(completion{key: key}, now); err != nil || len(q.keys) != 0 {
		t.Fatal("normal success did not reset the key")
	}
}
