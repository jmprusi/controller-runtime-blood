package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Race a full set of registrations with each other. A blocked leader task
// must never prevent an ordinary task being admitted or run.
func TestManagerHandle(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	h, err := NewManagerHandle(31)
	if err != nil {
		t.Fatal(err)
	}
	var count atomic.Int32
	var started sync.WaitGroup
	started.Add(15)
	run := func(context.Context, *OperatorClient) error { count.Add(1); return nil }
	if h.AddRunnable("early", false, run) == nil || h.claim() != nil || h.claim() == nil {
		t.Fatal("handle lifecycle")
	}
	var group sync.WaitGroup
	h.start(ctx, []runnable{{name: "static"}}, &apiClient{}, &group, stop, true)
	select {
	case <-h.Started():
	default:
		t.Fatal("startup not visible")
	}
	if h.AddRunnable("static", false, run) == nil || h.AddRunnable("no.callback", false, nil) == nil || h.AddRunnable("bad/name", false, run) == nil {
		t.Fatal("invalid task accepted")
	}
	var submit sync.WaitGroup
	for i := range 31 {
		submit.Go(func() {
			name := fmt.Sprintf("job-%d", i)
			err := h.AddRunnable(name, i%2 == 0, func(ctx context.Context, api *OperatorClient) error {
				if i%2 == 1 {
					defer started.Done()
				}
				return run(ctx, api)
			})
			if err != nil || h.AddRunnable(name, false, run) == nil {
				t.Errorf("%s: duplicate or missing registration: %v", name, err)
			}
		})
	}
	submit.Wait()
	ready := make(chan struct{})
	go func() { started.Wait(); close(ready) }()
	select {
	case <-ctx.Done():
		t.Fatal("ordinary jobs did not start")
	case <-ready:
	}
	if count.Load() != 15 || h.AddRunnable("extra", false, run) == nil {
		t.Fatalf("ran %d before election or overfilled slots", count.Load())
	}
	close(h.elected)
	group.Wait()
	if count.Load() != 31 {
		t.Fatal(count.Load())
	}
	stop(nil)
	h.finish()
	select {
	case <-h.Done():
	default:
		t.Fatal("shutdown not signalled")
	}
	if h.AddRunnable("late", false, run) == nil {
		t.Fatal("accepted after shutdown")
	}
}

func TestManagerHandleValidation(t *testing.T) {
	for _, limit := range []int{-1, 33} {
		if _, err := NewManagerHandle(limit); err == nil {
			t.Errorf("accepted limit %d", limit)
		}
	}
	h, err := NewManagerHandle(32)
	if err != nil {
		t.Fatal(err)
	}
	m := Manager{Handle: h}
	if err := m.AddRunnable("first", false, func(context.Context, *OperatorClient) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if m.Run(t.Context()) == nil {
		t.Fatal("exceeded combined task limit")
	}
	select {
	case <-h.Done():
	default:
		t.Fatal("failed startup left a waiter blocked")
	}
	select {
	case <-h.Started():
		t.Fatal("reported startup")
	case <-h.Elected():
		t.Fatal("reported election")
	default:
	}
}

func TestManagerStopBeforeStart(t *testing.T) {
	h, err := NewManagerHandle(0)
	if err != nil {
		t.Fatal(err)
	}
	if !h.Stop() || h.Stop() {
		t.Fatal("only the first stop should be accepted")
	}
	select {
	case <-h.Stopping():
	default:
		t.Fatal("stop request not visible")
	}
	select {
	case <-h.Done():
		t.Fatal("request alone isn't completion")
	default:
	}
	manager := Manager{Handle: h}
	if err := manager.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-h.Done():
	default:
		t.Fatal("pre-stopped manager left waiters behind")
	}
	select {
	case <-h.Started():
		t.Fatal("pre-stopped manager started")
	case <-h.Elected():
		t.Fatal("pre-stopped manager acquired leadership")
	default:
	}
	if h.Stop() || manager.Run(t.Context()) == nil {
		t.Fatal("consumed handle reused")
	}
}

func TestManagerStopInsideRunnable(t *testing.T) {
	h, err := NewManagerHandle(1)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err = h.run(ctx, func(parent context.Context) error {
		ctx, cancel := context.WithCancelCause(parent)
		defer cancel(nil)
		var group sync.WaitGroup
		h.start(ctx, nil, &apiClient{}, &group, cancel, true)
		if err := h.AddRunnable("exit", false, func(inner context.Context, _ *OperatorClient) error {
			var concurrent sync.WaitGroup
			for range 32 {
				concurrent.Go(func() {
					if h.Stop() {
						calls.Add(1)
					}
				})
			}
			concurrent.Wait()
			if inner.Err() != context.Canceled {
				t.Error("callback context not cancelled")
			}
			select {
			case <-h.Done():
				t.Error("Done closed before task exit")
			default:
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		group.Wait()
		h.elect()
		select {
		case <-h.Elected():
			t.Error("late election recorded")
		case <-h.Done():
			t.Error("premature completion signal")
		default:
		}
		return context.Cause(ctx)
	})
	if err != nil || calls.Load() != 1 || h.Stop() {
		t.Fatalf("stop requests accepted = %d, err = %v", calls.Load(), err)
	}
}

func TestManagerStopKeepsOriginalCause(t *testing.T) {
	h, _ := NewManagerHandle(0)
	fatal := fmt.Errorf("fatal discovery")
	err := h.run(t.Context(), func(ctx context.Context) error {
		inner, cancel := context.WithCancelCause(ctx)
		cancel(fatal)
		h.Stop()
		return context.Cause(inner)
	})
	if err != fatal {
		t.Fatalf("lost fatal error: %v", err)
	}
	h, _ = NewManagerHandle(0)
	external, cancel := context.WithCancel(t.Context())
	cancel()
	err = h.run(external, func(ctx context.Context) error { return context.Cause(ctx) })
	if err != context.Canceled {
		t.Fatalf("lost caller cancellation: %v", err)
	}
}

func TestManagerStopWakesUnelectedTaskOnPeerFailure(t *testing.T) {
	h, err := NewManagerHandle(0)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	var group sync.WaitGroup
	h.start(ctx, nil, &apiClient{}, &group, cancel, true)
	cancel(fmt.Errorf("another task failed"))
	select {
	case <-h.Elected():
		t.Fatal("standby reported an election")
	case <-h.Stopping():
	case <-time.After(time.Second):
		t.Fatal("election waiter stalled shutdown")
	}
	if h.Stop() {
		t.Fatal("application stop replaced peer cancellation")
	}
	h.finish()
}
