package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestTypedControllerDrainsClosedInput(t *testing.T) {
	input := make(chan TypedEvent[string], 5)
	for _, k := range []string{"later", "poll", "transient", "terminal", "exhaust"} {
		input <- TypedEvent[string]{Key: k}
	}
	close(input)
	calls := map[string]int{}
	handler := reconcile.TypedFunc[string](func(ctx context.Context, key string) (reconcile.Result, error) {
		calls[key]++
		if calls[key] == 1 {
			switch key {
			case "later":
				return reconcile.Result{Requeue: true, RequeueAfter: time.Millisecond}, nil
			case "poll":
				return reconcile.Result{Requeue: true}, nil
			case "transient":
				return reconcile.Result{RequeueAfter: time.Hour}, fmt.Errorf("updating: %w", &APIError{Code: 429, RetryAfter: 5 * time.Millisecond})
			case "terminal":
				return reconcile.Result{}, reconcile.TerminalError(errors.New("stop"))
			}
		}
		if key == "exhaust" {
			return reconcile.Result{}, errors.New("retry")
		}
		return reconcile.Result{}, nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	cfg := TypedController{Retry: RunOptions{RetryBase: time.Millisecond, RetryMax: time.Millisecond, MaxAttempts: 2}}
	report, err := RunTyped(ctx, cfg, input, handler)
	want := TypedReport{Attempts: 9, Successes: 5, Errors: 4, Retries: 2, Terminal: 1, Exhausted: 1}
	if err != nil || report != want || calls["terminal"] != 1 || calls["transient"] != 2 || calls["exhaust"] != 2 {
		t.Fatalf("report %+v, calls %v, error %v", report, calls, err)
	}
}

func TestTypedControllerServerRetryFloor(t *testing.T) {
	now := time.Unix(1, 0)
	q := NewTypedQueue[int]()
	q.Add(1)
	var report TypedReport
	for i, err := range []error{&APIError{RetryAfter: 5 * time.Second}, apierrors.NewTooManyRequests("busy", 5)} {
		job := takeTyped(t, q, now, 1)
		typedCompletion[int]{item: job, err: err}.apply(q, &report, now)
		now = now.Add(5 * time.Second)
		if due, ok := q.NextDeadline(); !ok || !due.Equal(now) {
			t.Fatalf("attempt %d deadline %v", i, due)
		}
	}
	if report.Retries != 2 || report.Errors != 2 {
		t.Fatal(report)
	}
}

func TestTypedControllerBoundAndCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	input := make(chan TypedEvent[int], 2)
	input <- TypedEvent[int]{Key: 1}
	input <- TypedEvent[int]{Key: 2}
	started := make(chan int, 2)
	exited := make(chan int, 2)
	run := make(chan error, 1)
	go func() {
		_, err := RunTyped(ctx, TypedController{Workers: 4, MaxPending: 1}, input, reconcile.TypedFunc[int](func(ctx context.Context, k int) (reconcile.Result, error) {
			started <- k
			defer func() { exited <- k }()
			<-ctx.Done()
			return reconcile.Result{}, ctx.Err()
		}))
		run <- err
	}()
	select {
	case key := <-started:
		if key != 1 || len(input) != 1 {
			t.Fatalf("started %d, buffered %d", key, len(input))
		}
	case <-ctx.Done():
		t.Fatal("no worker started")
	}
	cancel()
	select {
	case err := <-run:
		if !errors.Is(err, context.Canceled) || len(exited) != 1 || len(input) != 1 {
			t.Fatalf("error %v, exits %d, buffered %d", err, len(exited), len(input))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("worker never joined")
	}
	input <- TypedEvent[int]{Key: 3}
	close(input)
}

func TestTypedControllerConcurrentlyCoalesces(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	input := make(chan TypedEvent[tenantKey])
	a, b := tenantKey{Tenant: "a/b", Path: "c"}, tenantKey{Tenant: "a", Path: "b/c"}
	started := make(chan tenantKey, 4)
	release := make(chan struct{})
	var seen, active atomic.Int32
	var overlaps atomic.Bool
	type outcome struct {
		report TypedReport
		err    error
	}
	finished := make(chan outcome, 1)
	go func() {
		report, err := RunTyped(ctx, TypedController{Workers: 2}, input, reconcile.TypedFunc[tenantKey](func(ctx context.Context, k tenantKey) (reconcile.Result, error) {
			if k == a {
				if active.Add(1) > 1 {
					overlaps.Store(true)
				}
				defer active.Add(-1)
				seen.Add(1)
			}
			started <- k
			select {
			case <-release:
			case <-ctx.Done():
			}
			return reconcile.Result{}, nil
		}))
		finished <- outcome{report, err}
	}()
	for _, key := range []tenantKey{a, a, a, b} {
		select {
		case input <- TypedEvent[tenantKey]{Key: key}:
		case <-ctx.Done():
			t.Fatal("input blocked")
		}
	}
	close(input)
	keys := []tenantKey{}
	for range 2 {
		select {
		case k := <-started:
			keys = append(keys, k)
		case <-ctx.Done():
			t.Fatal("independent keys did not run concurrently")
		}
	}
	close(release)
	out := <-finished
	if out.err != nil || !slices.Contains(keys, a) || !slices.Contains(keys, b) || overlaps.Load() || seen.Load() != 2 || out.report != (TypedReport{Attempts: 3, Successes: 3}) {
		t.Fatalf("keys %v, overlap %v, report %+v", keys, overlaps.Load(), out)
	}
}

func TestTypedControllerValidatesBeforeReceiving(t *testing.T) {
	input := make(chan TypedEvent[string], 1)
	input <- TypedEvent[string]{Key: "untouched"}
	close(input)
	handler := reconcile.TypedFunc[string](func(context.Context, string) (reconcile.Result, error) { return reconcile.Result{}, nil })
	if _, err := RunTyped(t.Context(), TypedController{}, nil, handler); err == nil {
		t.Fatal("nil channel accepted")
	}
	if _, err := RunTyped(t.Context(), TypedController{}, input, nil); err == nil {
		t.Fatal("nil reconciler accepted")
	}
	for _, cfg := range []TypedController{{Workers: -1}, {Workers: 33}, {MaxPending: -1}, {Retry: RunOptions{RetryQPS: 1}}, {Retry: RunOptions{MaxAttempts: 33}}, {ReconciliationTimeout: -1}, {ReconciliationTimeout: time.Hour + 1}} {
		if _, err := RunTyped(t.Context(), cfg, input, handler); err == nil || len(input) != 1 {
			t.Fatalf("invalid config %+v accepted", cfg)
		}
	}
}

func TestTypedAttemptTimeoutAndLateResults(t *testing.T) {
	input := make(chan TypedEvent[string], 3)
	for _, key := range []string{"handled", "retry", "terminal"} {
		input <- TypedEvent[string]{Key: key}
	}
	close(input)
	cfg := TypedController{ReconciliationTimeout: 10 * time.Millisecond, Retry: RunOptions{RetryBase: time.Millisecond, MaxAttempts: 2}}
	metrics := &controllerMetrics{runtime: &reconcileMetrics{workers: 1}, queue: &queueMetrics{}}
	calls := map[string]int{}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	report, err := runTyped(ctx, cfg, input, reconcile.TypedFunc[string](func(ctx context.Context, key string) (reconcile.Result, error) {
		calls[key]++
		if calls[key] == 2 {
			return reconcile.Result{}, nil
		}
		<-ctx.Done()
		if context.Cause(ctx) != errReconciliationTimeout {
			t.Errorf("unexpected cause: %v", context.Cause(ctx))
		}
		switch key {
		case "handled":
			return reconcile.Result{}, nil
		case "terminal":
			return reconcile.Result{}, reconcile.TerminalError(ctx.Err())
		default:
			return reconcile.Result{}, ctx.Err()
		}
	}), metrics)
	want := TypedReport{Attempts: 4, Successes: 2, Errors: 2, Retries: 1, Terminal: 1}
	if err != nil || report != want || calls["retry"] != 2 || calls["handled"] != 1 {
		t.Fatalf("report %+v calls %v err %v", report, calls, err)
	}
	v := metrics.runtime.snapshot()
	q := metrics.queue.snapshot()
	if v.timeouts != 3 || v.terminal != 1 || v.failures != 2 || v.success != 2 || metrics.active.Load() != 0 ||
		q.adds != 4 || q.retries != 1 || q.unfinished != 0 || q.work.sum < .025 {
		t.Fatalf("runtime %+v, queue %+v", v, q)
	}
}

func TestTypedControllerPromotesBeforeNewArrival(t *testing.T) {
	// All workers are busy as a scheduled key becomes due. A later source
	// arrival of equal priority must join the FIFO behind that key.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	input := make(chan TypedEvent[string])
	started, release := make(chan struct{}), make(chan struct{})
	order := make(chan string, 5)
	finished := make(chan error, 1)
	go func() {
		first := true
		_, err := RunTyped(ctx, TypedController{}, input, reconcile.TypedFunc[string](func(ctx context.Context, key string) (reconcile.Result, error) {
			order <- key
			if key == "later" && first {
				first = false
				return reconcile.Result{RequeueAfter: 10 * time.Millisecond}, nil
			}
			if key == "busy" {
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			return reconcile.Result{}, nil
		}))
		finished <- err
	}()
	for _, key := range []string{"later", "busy", "tail", "barrier"} {
		if key == "tail" {
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("no worker started")
			}
			time.Sleep(25 * time.Millisecond)
		}
		select {
		case input <- TypedEvent[string]{Key: key}:
		case <-ctx.Done():
			t.Fatal("blocked source")
		}
	}
	close(input)
	close(release)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	close(order)
	for _, want := range []string{"later", "busy", "later", "tail", "barrier"} {
		if got := <-order; got != want {
			t.Fatalf("got %q before %q", got, want)
		}
	}
}
