package main

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestOrderedShutdownRegistration(t *testing.T) {
	m := Manager{}
	m.Options.Watch = true
	noop := func(context.Context, *OperatorClient) error { return nil }
	if m.AddShutdownHook("cleanup", false, noop) != nil || m.AddRunnable("cleanup", true, noop) == nil ||
		m.AddShutdownHook("empty", true, nil) == nil || m.AddShutdownHook("a/b", false, noop) == nil {
		t.Fatal("invalid cross-registration or hook accepted")
	}
	if m.validateGracefulShutdown() == nil {
		t.Fatal("unbounded hook")
	}
	m.GracefulShutdownTimeout = time.Second
	if err := m.validateGracefulShutdown(); err != nil {
		t.Fatal(err)
	}
}

func TestOrderedShutdownPhaseJoin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type key struct{}
		m := Manager{GracefulShutdownTimeout: time.Second}
		parent, stop := context.WithCancel(context.Background())
		budget, _ := m.shutdownBudget(parent, 0, nil)
		manager, fail := context.WithCancelCause(parent)
		defer fail(nil)
		all := make(chan struct{})
		leader := make(chan struct{})
		unblock := make(chan struct{})
		var group sync.WaitGroup
		base := &apiClient{base: "local", discovered: &discoveryCache{}}
		if err := m.AddShutdownHook("cleanup", false, func(ctx context.Context, api *OperatorClient) error {
			if api.api == base || api.api.discovered == base.discovered || ctx.Value(key{}) != "preserved" || ctx.Err() != nil {
				t.Error("wrong cleanup context or client")
			}
			close(all)
			<-unblock
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := m.AddShutdownHook("owner", true, func(ctx context.Context, api *OperatorClient) error {
			close(leader)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		ctx := m.orderedWork(context.WithValue(manager, key{}, "preserved"), parent, budget, base, &group)
		order := orderFor(ctx)
		a, aDone := order.begin(ctx, false)
		b, bDone := order.begin(ctx, true)
		stop()
		<-all
		if a.Err() == nil || b.Err() != nil || order.caches.Err() != nil {
			t.Fatal("first phase lost isolation")
		}
		if late, _ := order.begin(ctx, true); late != nil {
			t.Fatal("accepted late work")
		}
		close(unblock)
		synctest.Wait()
		if b.Err() != nil {
			t.Fatal("leader stopped before ordinary callback joined")
		}
		aDone()
		<-leader
		if b.Err() == nil || order.caches.Err() != nil {
			t.Fatal("second phase lost isolation")
		}
		bDone()
		group.Wait()
		if order.caches.Err() == nil || budget.finish(parent.Err()) != context.Canceled {
			t.Fatal("missing cache stop or bad result")
		}
	})
}

func TestOrderedShutdownCutoff(t *testing.T) {
	for _, mode := range []string{"deadline", "hook", "standby", "failure", "lease"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := Manager{GracefulShutdownTimeout: time.Second, Election: &LeaderElection{}}
				parent, stop := context.WithCancel(context.Background())
				defer stop()
				budget, _ := m.shutdownBudget(parent, 0, nil)
				manager, fail := context.WithCancelCause(parent)
				defer fail(nil)
				var group sync.WaitGroup
				var started bool
				expected := errors.New("stop incident")
				if err := m.AddShutdownHook("cleanup", false, func(ctx context.Context, api *OperatorClient) error {
					started = true
					switch mode {
					case "deadline":
						<-ctx.Done()
					case "lease":
						budget.abort(expected)
					case "hook":
						return context.Canceled
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := m.AddShutdownHook("owner", true, func(context.Context, *OperatorClient) error {
					t.Error("unexpected leader cleanup")
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				ctx := m.orderedWork(manager, parent, budget, &apiClient{}, &group)
				if mode != "standby" {
					orderFor(ctx).acquired(ctx)
				}
				if mode == "failure" {
					fail(expected)
				} else {
					stop()
				}
				group.Wait()
				if started == (mode == "failure") {
					t.Fatal("wrong all-hook state")
				}
				err := budget.finish(context.Cause(manager))
				switch mode {
				case "deadline":
					if err != errGracefulShutdownTimeout {
						t.Fatal(err)
					}
				case "hook":
					if errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "shutdown hook cleanup") {
						t.Fatal(err)
					}
				case "standby":
					if err != context.Canceled {
						t.Fatal(err)
					}
				default:
					if err != expected {
						t.Fatal(err)
					}
				}
			})
		})
	}
}

func TestOrderedShutdownRetainedError(t *testing.T) {
	for _, from := range []string{"leader", "cache", "canceled-worker"} {
		t.Run(from, func(t *testing.T) {
			parent, stop := context.WithCancel(context.Background())
			manager, cancel := context.WithCancelCause(parent)
			defer cancel(nil)
			m := Manager{GracefulShutdownTimeout: time.Minute}
			budget, _ := m.shutdownBudget(parent, 0, nil)
			var tasks sync.WaitGroup
			ctx := m.orderedWork(manager, parent, budget, &apiClient{}, &tasks)
			order := orderFor(ctx)
			all, done := order.begin(ctx, false)
			stop()
			want := errors.New(from)
			live := map[string]context.Context{"leader": order.leader, "cache": order.caches, "canceled-worker": all}[from]
			order.report(live, cancel, want)
			done()
			tasks.Wait()
			if from == "canceled-worker" {
				want = context.Canceled
			}
			if got := budget.finish(context.Cause(manager)); got != want {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
	}
}

func TestOrderedShutdownQueueMetrics(t *testing.T) {
	var stats, other queueMetrics
	now := time.Now().Add(-time.Second)
	var key keyState
	stats.add(&key, now)
	stats.get(&key, now.Add(time.Millisecond))
	stats.done(&key, now.Add(2*time.Millisecond))
	stats.retry()
	stats.add(&key, now)
	stats.get(&key, now)
	stats.add(&keyState{priority: 2}, now)
	other.add(&keyState{}, now)
	want := stats.snapshot()
	if want.longest == 0 || want.unfinished == 0 || want.depth[1] == 0 {
		t.Fatal("expected queued and active work")
	}
	stats.retire()
	want.longest, want.unfinished, want.depth[1] = 0, 0, 0
	if got := stats.snapshot(); got != want || other.snapshot().depth[0] != 1 {
		t.Fatal("queue shutdown changed counters, histogram, labels or unrelated registration")
	}
}
