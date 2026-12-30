package main

import (
	"context"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestResyncDeadline(t *testing.T) {
	start := time.Unix(1, 0)
	r := cacheResync{next: start.Add(time.Second)}
	r.advance(start.Add(8500*time.Millisecond), time.Second)
	if want := start.Add(9 * time.Second); !r.next.Equal(want) {
		t.Fatalf("missed intervals must collapse to the next tick, got %v want %v", r.next, want)
	}
	r.advance(r.next, time.Second)
	if !r.next.Equal(start.Add(10 * time.Second)) {
		t.Fatalf("tick did not advance: %v", r.next)
	}
	for _, opts := range []RunOptions{
		{Cache: true, SyncPeriod: time.Second},
		{Watch: true, Cache: true, SyncPeriod: -time.Second},
		{Watch: true, Cache: true, SyncPeriod: 24*time.Hour + 1},
	} {
		if _, err := opts.normalized(); err == nil {
			t.Fatalf("accepted invalid options: %+v", opts)
		}
	}
}

func TestResyncCurrentEligibleRootsOnly(t *testing.T) {
	root := readerObject("key", "1", "null")
	root.Labels = map[string]string{enabled: "true"}
	inactive := readerObject("disabled", "2", "null")
	inactive.Labels = nil
	key := client.ObjectKeyFromObject(root)
	c := ownerChain{
		expired: map[int]bool{1: true},
		source: source{
			store: map[client.ObjectKey]*Object{key: root, client.ObjectKeyFromObject(inactive): inactive},
			Mirror: Mirror{controllers: []Controller{{
				Filter: func(e ObjectEvent) bool {
					if e.Kind != EventUpdated || e.Old != root || e.New != root {
						t.Fatalf("unexpected synthetic event %+v", e)
					}
					return true
				},
				Priority: func(*Object) int32 { return 7 },
			}}},
		},
	}
	q := &workQueue{}
	c.resync(t.Context(), q)
	if q.hasReady() {
		t.Fatal("resynced during secondary expiry")
	}
	delete(c.expired, 1)
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	c.resync(cancelled, q)
	if q.hasReady() {
		t.Fatal("resynced after cancellation")
	}
	c.resync(t.Context(), q)
	c.resync(t.Context(), q)
	if !q.hasReady() {
		t.Fatal("eligible root missing")
	}
	state := q.popReady()
	if state.key != key || state.priority != 7 || q.hasReady() {
		t.Fatal("missing priority or duplicate enqueue")
	}
	state.running = true
	c.resync(t.Context(), q)
	if state.dirty {
		t.Fatal("resync dirtied an active attempt")
	}
	now := time.Unix(1, 0)
	if err := q.complete(completion{key: key, result: reconcile.Result{RequeueAfter: time.Second}}, now); err != nil {
		t.Fatal(err)
	}
	c.resync(t.Context(), q)
	if q.hasReady() || !q.nextWake().Equal(now.Add(time.Second)) || !state.verify {
		t.Fatal("resync cancelled a scheduled check")
	}
	delete(c.store, key)
	q = &workQueue{}
	c.resync(t.Context(), q)
	if q.hasReady() {
		t.Fatal("resync revived an evicted key")
	}
}
