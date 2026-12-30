package main

import (
	"context"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestMaxRetryDelay(t *testing.T) {
	q := workQueue{options: RunOptions{RetryBase: time.Hour, RetryMax: time.Hour, MaxAttempts: 32}}
	key := client.ObjectKey{Name: "key"}
	q.add(key)
	start := time.Now()
	for attempt := 1; attempt <= 32; attempt++ {
		state := q.keys[key]
		q.ready = nil
		state.running = true
		err := q.complete(completion{key: key, err: &APIError{Code: 503}}, start)
		if attempt == 32 {
			if err == nil {
				t.Fatal("missing terminal failure")
			}
			return
		}
		if err != nil || state.due.Sub(start) != time.Hour {
			t.Fatalf("attempt %d, delay %s, error %v", attempt, state.due.Sub(start), err)
		}
		start = state.due
		q.promote(start)
	}
}

func TestExplicitTerminalAndRequeue(t *testing.T) {
	opts, _ := (RunOptions{}).normalized()
	q := workQueue{options: opts}
	key := client.ObjectKey{Name: "key"}
	q.add(key)
	now := time.Now()
	q.ready = nil
	if err := q.complete(completion{key: key, err: reconcile.TerminalError(&APIError{Code: 503})}, now); err != nil || len(q.keys) != 0 {
		t.Fatal("explicit terminal status should retire only its key")
	}
	policy := func(d time.Duration) Controller {
		return Controller{After: func(*Object, bool) (reconcile.Result, error) { return reconcile.Result{RequeueAfter: d}, nil }}
	}
	r := Mirror{controllers: []Controller{policy(time.Minute), policy(time.Second)}}
	result, err := r.after(context.Background(), &Object{}, false)
	if err != nil || result.RequeueAfter != time.Second {
		t.Fatal("expected earliest requested delay on a no-op")
	}
	q.add(key)
	q.ready = nil
	if err = q.complete(completion{key: key, result: result}, now); err != nil {
		t.Fatal(err)
	}
	q.add(key)
	q.promote(now.Add(time.Hour))
	if len(q.ready) != 1 || len(q.delayed) != 0 || q.scheduled != 0 {
		t.Fatal("stale verification timer survived an event")
	}
}
