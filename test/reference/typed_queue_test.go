package main

import (
	"testing"
	"time"
)

type tenantKey struct {
	Tenant string
	Path   string
	Shard  uint64
}

func takeTyped[K comparable](t *testing.T, q *TypedQueue[K], now time.Time, key K) TypedItem[K] {
	t.Helper()
	item, ok := q.Take(now)
	if !ok || item.Key != key {
		t.Fatalf("got %v, %v; wanted %v", item.Key, ok, key)
	}
	return item
}

func emptyTyped[K comparable](t *testing.T, q *TypedQueue[K]) {
	t.Helper()
	_, timer := q.NextDeadline()
	if q.Pending() != 0 || q.Running() != 0 || timer || len(q.ids) != 0 || len(q.keys) != 0 || q.queue.hasReady() {
		t.Fatalf("retained %d pending %d running %d forward and %d reverse identities, timer=%v", q.Pending(), q.Running(), len(q.ids), len(q.keys), timer)
	}
}

func TestTypedQueueIdentityAndPriority(t *testing.T) {
	now := time.Unix(1, 0)
	q := NewTypedQueue[tenantKey]()
	a := tenantKey{"dev/a", "b", 7}
	b := tenantKey{"dev", "a/b", 7}
	c := tenantKey{"dev", "a/b", 8}
	for _, k := range []tenantKey{a, b, a, {}, b, c} {
		q.Add(k)
	}
	if q.Pending() != 4 {
		t.Fatal("equal composite keys must coalesce")
	}
	q.AddPriority(c, 9)
	q.AddPriority(b, 9)
	q.AddPriority(c, 2)
	one := takeTyped(t, q, now, b)
	q.AddPriority(b, 12)
	q.Add(b)
	two := takeTyped(t, q, now, c)
	if q.Running() != 2 || !q.FinishAfter(one, now, time.Hour) || !q.Finish(two) {
		t.Fatal("failed to complete running keys")
	}
	if _, ok := q.NextDeadline(); ok {
		t.Fatal("dirty follow-up must preempt successful delay")
	}
	for _, k := range []tenantKey{b, a, {}} {
		if !q.Finish(takeTyped(t, q, now, k)) {
			t.Fatal("expected current dispatch")
		}
	}
	emptyTyped(t, q)
}

func TestTypedQueueReceipts(t *testing.T) {
	now := time.Unix(1, 0)
	q, other := NewTypedQueue[string](), NewTypedQueue[string]()
	for _, target := range []*TypedQueue[string]{q, other} {
		target.Add("a/b")
		target.Add("/b")
	}
	old := takeTyped(t, q, now, "a/b")
	b := takeTyped(t, q, now, "/b")
	foreign := takeTyped(t, other, now, "a/b")
	mutated := old
	mutated.Key = b.Key
	if q.Finish(mutated) || q.Finish(foreign) || q.Finish(TypedItem[string]{Key: old.Key}) || q.Running() != 2 {
		t.Fatal("forged, mutated or foreign receipt accepted")
	}
	q.Add(old.Key)
	q.Add(old.Key)
	if _, ok := q.Take(now); ok {
		t.Fatal("running key dispatched twice")
	}
	if !q.Finish(old) || !q.Finish(b) {
		t.Fatal("rejected original receipt")
	}
	current := takeTyped(t, q, now, old.Key)
	if q.Finish(old) || q.FinishAfter(old, now, time.Second) || q.Retry(old, now, 0) || q.Poll(old, now) || !q.Finish(current) {
		t.Fatal("stale receipt affected a later dispatch")
	}
	emptyTyped(t, q)
	q.Add(old.Key)
	readded := takeTyped(t, q, now, old.Key)
	if q.Finish(current) || !q.Finish(readded) {
		t.Fatal("stale receipt affected a new lifetime")
	}
	emptyTyped(t, q)
	if !other.Finish(foreign) || !other.Finish(takeTyped(t, other, now, "/b")) {
		t.Fatal("cross-queue receipt changed other queue")
	}
	emptyTyped(t, other)
}

func TestTypedQueueRetryAndPolling(t *testing.T) {
	now := time.Unix(1, 0)
	q := NewTypedQueueWithPolicy[string](RunOptions{RetryBase: 10 * time.Millisecond, RetryMax: 20 * time.Millisecond, MaxAttempts: 2})
	for _, key := range []string{"", "/", "//", ""} {
		q.Add(key)
	}
	first := takeTyped(t, q, now, "")
	if !q.Retry(first, now, 40*time.Millisecond) || q.NumRequeues("") != 1 {
		t.Fatal("missing initial retry")
	}
	q.AddPriority("", 99)
	second := takeTyped(t, q, now, "/")
	if !q.Poll(second, now) || q.NumRequeues("/") != 1 {
		t.Fatal("missing poll")
	}
	if !q.FinishAfter(takeTyped(t, q, now, "//"), now, time.Hour) {
		t.Fatal("missing delayed success")
	}
	q.Add("//")
	if !q.Finish(takeTyped(t, q, now, "//")) {
		t.Fatal("fresh notification did not supersede delay")
	}
	if due, ok := q.NextDeadline(); !ok || !due.Equal(now.Add(10*time.Millisecond)) {
		t.Fatalf("first deadline %v", due)
	}
	if _, ok := q.Take(now.Add(10*time.Millisecond - 1)); ok {
		t.Fatal("backoff preempted")
	}
	polled := takeTyped(t, q, now.Add(10*time.Millisecond), "/")
	if !q.Retry(polled, now.Add(10*time.Millisecond), 0) || q.NumRequeues("/") != 2 {
		t.Fatal("poll consumed error budget or reset limiter")
	}
	retry := takeTyped(t, q, now.Add(30*time.Millisecond), "/")
	if q.Retry(retry, now.Add(30*time.Millisecond), 0) || q.NumRequeues("/") != 0 {
		t.Fatal("exhausted key not removed")
	}
	if _, ok := q.Take(now.Add(40*time.Millisecond - 1)); ok {
		t.Fatal("minimum delay was ignored")
	}
	last := takeTyped(t, q, now.Add(40*time.Millisecond), "")
	q.Add("")
	if q.Retry(last, now.Add(40*time.Millisecond), 0) || q.NumRequeues("") != 0 {
		t.Fatal("dirty exhaustion did not reset budget")
	}
	next := takeTyped(t, q, now.Add(40*time.Millisecond), "")
	if !q.Retry(next, now.Add(40*time.Millisecond), 0) {
		t.Fatal("dirty notification lost")
	}
	fresh := takeTyped(t, q, now.Add(50*time.Millisecond), "")
	if !q.FinishAfter(fresh, now.Add(50*time.Millisecond), 5*time.Millisecond) || q.NumRequeues("") != 0 {
		t.Fatal("successful delay did not reset limiter")
	}
	if !q.Finish(takeTyped(t, q, now.Add(55*time.Millisecond), "")) {
		t.Fatal("final completion")
	}
	emptyTyped(t, q)
}

func TestTypedQueueRetiresIdentities(t *testing.T) {
	now := time.Unix(1, 0)
	q := NewTypedQueueWithPolicy[int](RunOptions{MaxAttempts: 1})
	for k := range 4096 {
		q.Add(k)
		work := takeTyped(t, q, now, k)
		if k%2 == 0 {
			if !q.Finish(work) {
				t.Fatal("success refused")
			}
		} else if q.Retry(work, now, 0) {
			t.Fatal("exhausted retry accepted")
		}
	}
	emptyTyped(t, q)
	unlimited := NewTypedQueueWithPolicy[int](RunOptions{RetryBase: time.Millisecond, RetryMax: time.Millisecond})
	unlimited.Add(0)
	for range 10 {
		if !unlimited.Retry(takeTyped(t, unlimited, now, 0), now, 0) {
			t.Fatal("zero attempts must permit unlimited retry")
		}
		now = now.Add(time.Millisecond)
	}
	if !unlimited.Finish(takeTyped(t, unlimited, now, 0)) {
		t.Fatal("failed to finish unlimited key")
	}
	emptyTyped(t, unlimited)
}
