package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRunnableRegistration(t *testing.T) {
	m := Manager{}
	noop := func(context.Context, *OperatorClient) error { return nil }
	if m.AddRunnable("bad/name", false, noop) == nil || m.AddRunnable("empty", true, nil) == nil {
		t.Fatal("invalid task registered")
	}
	for i := range 32 {
		if err := m.AddRunnable(fmt.Sprintf("task-%d", i), i%2 == 0, noop); err != nil {
			t.Fatal(err)
		}
		if m.AddRunnable("task-0", false, noop) == nil {
			t.Fatal("duplicate name accepted")
		}
	}
	if m.AddRunnable("extra", false, noop) == nil {
		t.Fatal("accepted a 33rd task")
	}
}

func TestRunnablesShareCancellationAndIsolateDiscovery(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var group sync.WaitGroup
	base := &apiClient{base: "http://fixture", discovered: &discoveryCache{}}
	m := Manager{}
	started := make(chan *OperatorClient, 3)
	stopped := make(chan struct{})
	want := errors.New("lost required dependency")
	register := func(name string, leader bool, run Runnable) {
		t.Helper()
		if err := m.AddRunnable(name, leader, run); err != nil {
			t.Fatal(err)
		}
	}
	register("watchdog", false, func(ctx context.Context, api *OperatorClient) error {
		defer close(stopped)
		started <- api
		<-ctx.Done()
		return ctx.Err()
	})
	register("once", false, func(_ context.Context, api *OperatorClient) error {
		started <- api
		return nil
	})
	register("leader-check", true, func(_ context.Context, api *OperatorClient) error {
		started <- api
		return want
	})
	m.startRunnables(ctx, base, false, &group, cancel)
	seen := map[*discoveryCache]bool{base.discovered: true}
	check := func() {
		t.Helper()
		select {
		case client := <-started:
			api := client.api
			if api.base != base.base || api.discovered == nil || seen[api.discovered] {
				t.Fatal("unexpected runnable client")
			}
			seen[api.discovered] = true
		case <-ctx.Done():
			t.Fatalf("premature cancellation: %v", context.Cause(ctx))
		}
	}
	check()
	check()
	m.startRunnables(ctx, base, true, &group, cancel)
	group.Wait()
	if cause := context.Cause(ctx); !errors.Is(cause, want) || !strings.Contains(cause.Error(), "leader-check") {
		t.Fatalf("lost original runnable error: %v", cause)
	}
	if len(started) != 1 || seen[(<-started).api.discovered] {
		t.Fatal("expected one independent leader task")
	}
	select {
	case <-stopped:
	default:
		t.Fatal("manager did not join the cancelled watchdog")
	}
}
