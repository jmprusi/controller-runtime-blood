package main

import (
	"math"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestFastSlowMatchesClientGo(t *testing.T) {
	opts := RunOptions{RetryBase: 7 * time.Millisecond, RetryMax: time.Second, RetryFastAttempts: 2, MaxAttempts: 8}
	want := workqueue.NewTypedItemFastSlowRateLimiter[client.ObjectKey](opts.RetryBase, opts.RetryMax, opts.RetryFastAttempts)
	q := workQueue{options: opts}
	now := time.Now()
	first := client.ObjectKey{Namespace: "dev", Name: "same"}
	second := client.ObjectKey{Namespace: "qa", Name: "same"}
	// Interleave equal names across namespaces, then forget only the first.
	for _, key := range []client.ObjectKey{first, first, second, first, second, first, first, second, first} {
		if q.keys[key] == nil {
			q.add(key)
			q.popReady().running = true
		}
		s := q.keys[key]
		if err := q.complete(completion{key: key, err: &APIError{Code: 503}}, now); err != nil {
			t.Fatal(err)
		}
		if d := want.When(key); s.due.Sub(now) != d || s.failures != want.NumRequeues(key) {
			t.Fatalf("key %v retry %d delay %v, client-go %v", key, s.failures, s.due.Sub(now), d)
		}
		now = s.due
		// Hold each dispatched key until its next simulated worker result.
		q.promote(now)
		q.popReady().running = true
		if key == first && s.failures == 4 {
			if err := q.complete(completion{key: key}, now); err != nil {
				t.Fatal(err)
			}
			want.Forget(key)
		}
	}
}

func TestCustomRetryDelayLifecycle(t *testing.T) {
	key := client.ObjectKey{Namespace: "dev", Name: "flaky"}
	q := workQueue{options: RunOptions{RetryMax: time.Second, requestController: "keys", IsolateErrors: true}}
	q.options.retryDelay = func(k client.ObjectKey, retry int) time.Duration {
		if k != key {
			t.Fatalf("unexpected key %s", k)
		}
		switch retry {
		case 1:
			return 12 * time.Millisecond
		case 2:
			return -time.Second
		case 3:
			return time.Duration(math.MaxInt64)
		case math.MaxInt:
			return 17 * time.Millisecond
		default:
			t.Fatalf("unexpected retry %d", retry)
			return 0
		}
	}
	now := time.Now()
	q.add(key)
	fail := func(floor, delay time.Duration, dirty bool) {
		t.Helper()
		s := q.popReady()
		s.running = true
		if dirty {
			q.addPriority(key, 7)
		}
		if err := q.complete(completion{key: key, err: &APIError{Code: 503}, retryAfter: floor}, now); err != nil {
			t.Fatal(err)
		}
		q.add(key)
		if got := s.due.Sub(now); got != delay || s.dirty || q.hasReady() || len(q.delayed) != 1 {
			t.Fatalf("retry %d delay %v, want %v, state %+v", s.failures, got, delay, s)
		}
		now = s.due
		q.promote(now)
	}
	fail(0, 12*time.Millisecond, true)
	fail(0, 0, false)
	fail(0, time.Second, false)
	q.keys[key].failures = math.MaxInt
	fail(0, 17*time.Millisecond, false)
	q.popReady().running = true
	if err := q.complete(completion{key: key, result: reconcile.Result{RequeueAfter: time.Minute}}, now); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	q.promote(now)
	fail(2*time.Second, 2*time.Second, false)
	q.popReady().running = true
	q.add(key)
	if err := q.complete(completion{key: key, err: reconcile.TerminalError(&APIError{Code: 503})}, now); err != nil {
		t.Fatal(err)
	}
	fail(0, 12*time.Millisecond, false)
}

func TestRetryPolicyConflictBeforeDiscovery(t *testing.T) {
	for _, n := range []int{-1, 100001} {
		if _, err := (RunOptions{RetryFastAttempts: n}).normalized(); err == nil {
			t.Fatalf("accepted %d", n)
		}
	}
	m := Manager{Options: RunOptions{RetryFastAttempts: 1}}
	policy := Controller{Name: "keys", Request: readKey(0), RetryDelay: func(client.ObjectKey, int) time.Duration { return 0 }}
	if err := m.Register("example", Resource{Version: "v1", Kind: "ConfigMap", Namespace: "dev"}, policy); err != nil {
		t.Fatal(err)
	}
	if err := m.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "mutually exclusive") {
		t.Fatalf("conflicting retry settings: %v", err)
	}
}
