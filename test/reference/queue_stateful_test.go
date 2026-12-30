package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type observedLimiter struct {
	RateLimiter
	reservations, resets int
}

func (l *observedLimiter) When(key client.ObjectKey) time.Duration {
	l.reservations++
	return l.RateLimiter.When(key)
}

func (l *observedLimiter) Forget(key client.ObjectKey) {
	l.resets++
	l.RateLimiter.Forget(key)
}

func statefulQueue() (*workQueue, *observedLimiter) {
	l := &observedLimiter{RateLimiter: workqueue.NewTypedItemExponentialFailureRateLimiter[client.ObjectKey](25*time.Millisecond, time.Minute)}
	return &workQueue{options: RunOptions{RetryMax: 30 * time.Millisecond, MaxAttempts: 3, IsolateErrors: true, rateLimiter: l}}, l
}

func TestStatefulLimiterIsolationAndDirtyRetry(t *testing.T) {
	dev, qa := client.ObjectKey{Namespace: "dev", Name: "same"}, client.ObjectKey{Namespace: "qa", Name: "same"}
	q, l := statefulQueue()
	other, second := statefulQueue()
	q.options.RetryQPS, q.options.RetryBurst = 1, 1
	start := time.Unix(10, 0)
	complete := func(q *workQueue, key client.ObjectKey, after, delay time.Duration, dirty bool, err error) {
		t.Helper()
		now := start.Add(after)
		if q.keys[key] == nil {
			q.add(key)
		}
		q.promote(now)
		s := q.popReady()
		if s.key != key {
			t.Fatalf("got %v, want %v", s.key, key)
		}
		s.running = true
		if dirty {
			q.addPriority(key, 7)
		}
		if got := q.complete(completion{key: key, err: err, result: reconcile.Result{RequeueAfter: time.Minute}}, now); got != nil {
			t.Fatal(got)
		}
		if delay > 0 && s.due.Sub(now) != delay {
			t.Fatalf("delay %v want %v for %v", s.due.Sub(now), delay, key)
		}
	}
	fail := &APIError{Code: 503}
	complete(q, dev, 0, 100*time.Millisecond, true, &APIError{Code: 429, RetryAfter: 100 * time.Millisecond})
	complete(q, qa, 0, time.Second, false, fail)
	complete(q, dev, 100*time.Millisecond, 1900*time.Millisecond, true, fail)
	if l.NumRequeues(dev) != 2 || l.NumRequeues(qa) != 1 || second.NumRequeues(dev) != 0 || q.keys[dev].priority != 7 {
		t.Fatal("merged registrations, keys or dirty retries")
	}
	complete(other, dev, 0, 25*time.Millisecond, false, fail)
	complete(other, dev, 25*time.Millisecond, 30*time.Millisecond, false, fail)
	complete(q, qa, time.Second, time.Minute, false, nil)
	if l.NumRequeues(qa) != 0 || l.NumRequeues(dev) != 2 {
		t.Fatal("successful requeue leaked state")
	}
	complete(q, dev, 2*time.Second, 0, true, fail)
	if l.reservations != 3 || l.resets != 2 || l.NumRequeues(dev) != 0 || second.NumRequeues(dev) != 2 || !q.hasReady() {
		t.Fatal("exhausted retry consumed reservation or lost dirty key")
	}
	complete(q, dev, 2*time.Second, 0, false, reconcile.TerminalError(fail))
	if l.reservations != 3 || l.resets != 3 || q.keys[dev] != nil {
		t.Fatal("terminal error retained retry state")
	}
	complete(other, dev, 55*time.Millisecond, 0, true, nil)
	if second.NumRequeues(dev) != 0 || !other.hasReady() {
		t.Fatal("dirty success did not reset budget")
	}
}

func TestStatefulLimiterForgetsPendingOnShutdown(t *testing.T) {
	key := client.ObjectKey{Namespace: "dev", Name: "same"}
	for _, mode := range []string{"canceled", "dropped", "fatal"} {
		t.Run(mode, func(t *testing.T) {
			q, l := statefulQueue()
			q.add(key)
			q.popReady().running = true
			now := time.Now().Add(time.Hour)
			if mode != "canceled" {
				now = time.Now().Add(-time.Hour)
			}
			if err := q.complete(completion{key: key, err: &APIError{Code: 503}}, now); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if mode == "canceled" {
				cancel()
			}
			q.options.IsolateErrors = false
			fatal := errors.New("stop")
			err := runQueue[struct{}](ctx, q, func(client.ObjectKey, bool, types.UID) attemptFunc {
				if mode == "dropped" {
					return nil
				}
				return func(context.Context) (reconcile.Result, error) { return reconcile.Result{}, fatal }
			}, 1, nil, nil)
			want := map[string]error{"canceled": context.Canceled, "dropped": nil, "fatal": fatal}[mode]
			if !errors.Is(err, want) || l.NumRequeues(key) != 0 || l.resets != 1 {
				t.Fatalf("err %v, resets %d", err, l.resets)
			}
		})
	}
}

func TestStatefulLimiterConflictsBeforeDiscovery(t *testing.T) {
	_, l := statefulQueue()
	p := Controller{Name: "keys", Request: readKey(0), RateLimiter: l}
	resource := Resource{Version: "v1", Kind: "ConfigMap", Namespace: "dev"}
	m := Manager{Options: RunOptions{RetryFastAttempts: 1}}
	if err := m.Register("keys", resource, p); err != nil {
		t.Fatal(err)
	}
	if err := m.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "mutually exclusive") {
		t.Fatalf("expected fast/slow conflict: %v", err)
	}
	p.RetryDelay = func(client.ObjectKey, int) time.Duration { return 0 }
	if err := m.Register("mixed", resource, p); err == nil {
		t.Fatal("allowed multiple rate limiters")
	}
}
