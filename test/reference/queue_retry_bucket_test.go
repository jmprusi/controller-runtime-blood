package main

import (
	"testing"
	"time"

	"golang.org/x/time/rate"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Use the pinned client-go bucket with its Reserve/Delay calls made at
// the same instant as the dispatcher. No sleeps or wall-clock tolerance.
type clockedBucket struct {
	workqueue.TypedBucketRateLimiter[client.ObjectKey]
	now time.Time
}

func (b *clockedBucket) When(client.ObjectKey) time.Duration {
	return b.Limiter.ReserveN(b.now, 1).DelayFrom(b.now)
}

func TestRetryBucketMatchesClientGoMaxOf(t *testing.T) {
	opts := RunOptions{RetryQPS: 3, RetryBurst: 2, RetryBase: 10 * time.Millisecond, RetryMax: time.Second, MaxAttempts: 6}
	q := workQueue{options: opts}
	clock := &clockedBucket{}
	clock.Limiter = rate.NewLimiter(rate.Limit(opts.RetryQPS), opts.RetryBurst)
	want := workqueue.NewTypedMaxOfRateLimiter[client.ObjectKey](clock,
		workqueue.NewTypedItemExponentialFailureRateLimiter[client.ObjectKey](opts.RetryBase, opts.RetryMax))
	start := time.Unix(100, 0)
	for i, elapsed := range []time.Duration{0, 0, 0, 0, 0, time.Second, 4 * time.Second, 4 * time.Second, 4 * time.Second} {
		clock.now = start.Add(elapsed)
		key := client.ObjectKey{Name: string(rune('a' + i))}
		q.add(key)
		s := q.popReady()
		s.running = true
		if err := q.complete(completion{key: key, err: &APIError{Code: 503}}, clock.now); err != nil {
			t.Fatal(err)
		}
		// x/time truncates fractional nanoseconds. Our integer bucket
		// rounds up, preserving the exact three-per-second boundary.
		expected := want.When(key)
		if delta := s.due.Sub(clock.now) - expected; delta < 0 || delta > time.Nanosecond {
			t.Fatalf("reservation %d: got %v, client-go %v", i, s.due.Sub(clock.now), expected)
		}
	}
}

func TestRetryBucketConsumesOnlyScheduledRetries(t *testing.T) {
	now := time.Unix(100, 0)
	opts := RunOptions{RetryQPS: 2, RetryBurst: 1, MaxAttempts: 2, RetryMax: 300 * time.Millisecond, IsolateErrors: true}
	calls := 0
	opts.retryDelay = func(key client.ObjectKey, retry int) time.Duration {
		calls++
		if retry != 1 {
			t.Fatalf("unexpected callback for %s attempt %d", key, retry)
		}
		return time.Second
	}
	q, other := workQueue{options: opts}, workQueue{options: opts}
	finish := func(queue *workQueue, key string, failures int, done completion) time.Duration {
		t.Helper()
		done.key = client.ObjectKey{Name: key}
		queue.add(done.key)
		s := queue.popReady()
		s.running, s.failures = true, failures
		if err := queue.complete(done, now); err != nil {
			t.Fatal(err)
		}
		if s.due.IsZero() {
			return 0
		}
		return s.due.Sub(now)
	}
	failed := completion{err: &APIError{Code: 503}}
	finish(&q, "terminal", 0, completion{err: reconcile.TerminalError(failed.err)})
	finish(&q, "forbidden", 0, completion{err: &APIError{Code: 403}})
	finish(&q, "exhausted", 1, failed)
	finish(&q, "success", 0, completion{})
	finish(&q, "verify", 0, completion{result: reconcile.Result{RequeueAfter: time.Second}})
	if calls != 0 || q.retries.debt != 0 {
		t.Fatal("terminal, exhausted or successful work reserved a retry")
	}
	if got := finish(&q, "first", 0, failed); got != opts.RetryMax {
		t.Fatalf("first callback delay %v", got)
	}
	if got := finish(&q, "hint", 0, completion{err: failed.err, retryAfter: 2 * time.Second}); got != 2*time.Second {
		t.Fatalf("server floor %v", got)
	}
	if got := finish(&q, "third", 0, failed); got != time.Second {
		t.Fatalf("reservation lost behind server floor or capped by retry max: %v", got)
	}
	if got := finish(&other, "third", 0, failed); got != opts.RetryMax || calls != 4 {
		t.Fatalf("controller isolation: %v, %d calls", got, calls)
	}
}

func TestRetryBucketFractionalRefill(t *testing.T) {
	var b retryBucket
	now := time.Unix(123, 0)
	for i, expected := range []time.Duration{0, 0, 333333334, 666666667, time.Second} {
		if got := b.reserve(now, 3, 2); got != expected {
			t.Fatalf("reservation %d = %v, want %v", i, got, expected)
		}
	}
	if got := b.reserve(now.Add(1500*time.Millisecond), 3, 2); got != 0 {
		t.Fatal(got)
	}
	if got := b.reserve(now.Add(1500*time.Millisecond), 3, 2); got != 166666667 {
		t.Fatalf("partial refill: %v", got)
	}
	if got := b.reserve(now.Add(24*time.Hour), 3, 2); got != 0 {
		t.Fatalf("idle refill: %v", got)
	}
}
