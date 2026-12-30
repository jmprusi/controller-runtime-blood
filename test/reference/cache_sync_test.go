package main

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestCacheSyncOptions(t *testing.T) {
	m := Manager{controllers: []registration{{name: "a"}, {name: "b"}}}
	for _, s := range []string{"", "0", "01.0", "-1", "+1", "86400001", ",100", "a,1,2", "6ms", "1_000", "b,+2", "a,0"} {
		if err := m.cacheSyncFlag(s); err == nil {
			t.Errorf("accepted %q", s)
		}
	}
	for _, s := range []string{"86400000", "a,1", "b,3000"} {
		if err := m.cacheSyncFlag(s); err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range []string{"1000", "a,1000", "b,1"} {
		if err := m.cacheSyncFlag(s); err == nil {
			t.Errorf("accepted duplicate %q", s)
		}
	}
	if m.CacheSyncTimeout != 24*time.Hour || m.syncTimeouts["a"] != time.Millisecond || m.syncTimeouts["b"] != 3*time.Second {
		t.Fatal("incorrect cache sync duration")
	}
	for _, opts := range []RunOptions{{}, {Cache: true}, {Watch: true}} {
		if err := m.validateCacheSync(opts); err == nil {
			t.Errorf("accepted without a watched cache: %+v", opts)
		}
	}
	opts := RunOptions{Watch: true, Cache: true}
	if err := m.validateCacheSync(opts); err != nil {
		t.Fatal(err)
	}
	if err := m.SetCacheSyncTimeout("missing", time.Second); err != nil {
		t.Fatal(err)
	}
	if err := m.validateCacheSync(opts); err == nil {
		t.Fatal("accepted unknown controller")
	}
}

func TestCacheSyncPhysicalFeeds(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	m := Manager{controllers: []registration{{name: "short"}, {name: "slow"}}, CacheSyncTimeout: 75 * time.Millisecond}
	if err := m.SetCacheSyncTimeout("short", 25*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	short := m.startCacheSync(0, 1, cancel)
	defer short.stop()
	slow := m.startCacheSync(1, 2, cancel)
	defer slow.stop()
	shared := sharedFeed{syncLimits: []*cacheSyncLimit{short, slow}}
	shared.initialSync()
	if short.remaining.Load() != 0 || slow.remaining.Load() != 1 {
		t.Fatal("wrong number of outstanding feeds")
	}
	select {
	case <-ctx.Done():
		if !strings.Contains(context.Cause(ctx).Error(), "controller slow: timed out waiting for cache sync") {
			t.Fatal(context.Cause(ctx))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second feed did not time out")
	}
}

func TestCacheSyncFirstSnapshotOnly(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	m := Manager{controllers: []registration{{name: "a"}}, CacheSyncTimeout: 20 * time.Millisecond}
	l := m.startCacheSync(0, 1, cancel)
	defer l.stop()
	health := lifecycle{initial: []*cacheSyncLimit{l}}
	health.initialSync(0) // Warmed the cache while waiting for election.
	health.setReady(0, true)
	health.setReady(0, false) // Later 410s must not restart startup timers.
	select {
	case <-ctx.Done():
		t.Fatalf("timer rearmed: %v", context.Cause(ctx))
	case <-time.After(55 * time.Millisecond):
	}
	if l.remaining.Load() != 0 {
		t.Fatal("first sync was counted more than once")
	}
}
