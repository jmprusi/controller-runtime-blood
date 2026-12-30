package main

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestAttemptTimeoutKeepsHandledResults(t *testing.T) {
	c := &controllerMetrics{runtime: &reconcileMetrics{workers: 1}}
	for _, outcome := range []error{nil, reconcile.TerminalError(errors.New("handled")), context.DeadlineExceeded, context.Canceled} {
		var result completion
		result.execute(t.Context(), func(ctx context.Context) (reconcile.Result, error) {
			<-ctx.Done()
			if !errors.Is(context.Cause(ctx), errReconciliationTimeout) {
				t.Fatal("wrong context cause")
			}
			ctx.Value(completionKey{}).(*completion).observedUID = "first"
			if outcome == context.DeadlineExceeded {
				return reconcile.Result{}, fmt.Errorf("read failed: %w", ctx.Err())
			}
			return reconcile.Result{RequeueAfter: time.Minute}, outcome
		}, time.Millisecond, c)
		if outcome == context.DeadlineExceeded || outcome == context.Canceled {
			if !retryable(result.err) || result.liveUID != "first" {
				t.Fatalf("unhandled deadline was not pinned and retryable: %+v", result)
			}
		} else if result.err != outcome || result.result.RequeueAfter != time.Minute {
			t.Fatalf("explicit result discarded: %+v", result)
		}
	}
	v := c.runtime.snapshot()
	if v.timeouts != 4 || v.requeueAfter != 1 || v.terminal != 1 || v.failures != 3 {
		t.Fatalf("wrong timeout accounting: %+v", v)
	}
}

func TestAttemptTimeoutIgnoresParentAndNestedDeadlines(t *testing.T) {
	c := &controllerMetrics{runtime: &reconcileMetrics{workers: 1}}
	for _, limit := range []time.Duration{0, time.Millisecond} {
		parent, cancel := context.WithCancel(t.Context())
		cancel()
		var done completion
		done.execute(parent, func(ctx context.Context) (reconcile.Result, error) { return reconcile.Result{}, ctx.Err() }, limit, c)
		if done.err != context.Canceled {
			t.Fatalf("parent cancellation became %v", done.err)
		}
	}
	var done completion
	done.execute(t.Context(), func(context.Context) (reconcile.Result, error) { return reconcile.Result{}, context.DeadlineExceeded }, time.Minute, c)
	if done.err != context.DeadlineExceeded || c.runtime.snapshot().timeouts != 0 {
		t.Fatal("nested deadline counted as controller timeout")
	}
}
