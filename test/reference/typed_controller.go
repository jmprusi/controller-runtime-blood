package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// TypedController runs a single queue owner and up to Workers callbacks.
// Zero values select one worker, 1024 pending keys and three attempts.
// Setting a retry duration with MaxAttempts zero requests unlimited retries.
type TypedController struct {
	Workers, MaxPending int
	Retry               RunOptions
	// Each typed attempt has its own cooperative deadline, independent
	// of the projection or queue wait. Zero leaves it unbounded.
	ReconciliationTimeout time.Duration
}

// TypedEvent contains an application key. Higher priorities run first.
type TypedEvent[K comparable] struct {
	Key      K
	Priority int32
	// Managed routes inherit the projection's priority by default. A
	// nonzero Priority always overrides it. Set this flag to override with zero.
	OverridePriority bool
}

// TypedReport counts completed attempts. Successes include delayed results
// and polls. Retries count only errors for which another attempt was queued.
type TypedReport struct {
	Attempts, Successes, Errors, Retries, Terminal, Exhausted uint64
}

func (cfg TypedController) settings() (workers, limit int, retry RunOptions, err error) {
	workers, limit = cfg.Workers, cfg.MaxPending
	if workers == 0 {
		workers = 1
	}
	if limit == 0 {
		limit = 1024
	}
	if workers < 1 || workers > 32 || limit < 1 {
		return 0, 0, retry, fmt.Errorf("expected 1 to 32 typed workers and positive max pending")
	}
	if cfg.ReconciliationTimeout < 0 || cfg.ReconciliationTimeout > time.Hour {
		return 0, 0, retry, fmt.Errorf("invalid typed reconciliation timeout")
	}
	r := cfg.Retry
	// Copy only queue policy. A stream has no discovery or client options.
	retry, err = (RunOptions{RetryBase: r.RetryBase, RetryMax: r.RetryMax, RetryFastAttempts: r.RetryFastAttempts,
		RetryQPS: r.RetryQPS, RetryBurst: r.RetryBurst, MaxAttempts: r.MaxAttempts}).normalized()
	if r.MaxAttempts == 0 && (r.RetryBase != 0 || r.RetryMax != 0 || r.RetryFastAttempts != 0 || r.RetryQPS != 0 || r.RetryBurst != 0) {
		retry.MaxAttempts = 0
	}
	return min(workers, limit), limit, retry, err
}

type typedCompletion[K comparable] struct {
	item   TypedItem[K]
	result reconcile.Result
	err    error
}

func (done typedCompletion[K]) apply(q *TypedQueue[K], report *TypedReport, now time.Time) {
	report.Attempts++
	if done.err != nil {
		report.Errors++
		if errors.Is(done.err, reconcile.TerminalError(nil)) {
			q.Finish(done.item)
			report.Terminal++
			return
		}
		var floor time.Duration
		var api *APIError
		if errors.As(done.err, &api) {
			floor = api.RetryAfter
		}
		if seconds, ok := apierrors.SuggestsClientDelay(done.err); ok {
			floor = max(floor, time.Duration(seconds)*time.Second)
		}
		if q.Retry(done.item, now, floor) {
			report.Retries++
		} else {
			report.Exhausted++
		}
		return
	}
	report.Successes++
	switch {
	case done.result.RequeueAfter > 0:
		q.FinishAfter(done.item, now, done.result.RequeueAfter)
	case done.result.Requeue:
		q.Poll(done.item, now)
	default:
		q.Finish(done.item)
	}
}

// RunTyped borrows input. The caller owns its producers and closes it to
// drain accepted keys, including retries, delayed work and rate-limited polls.
// A continuously polling key needs explicit cancellation to stop. Canceling
// wakes dispatch and joins all workers; handlers must cooperate with ctx.
// MaxPending includes running and delayed keys. When full, all input pauses.
func RunTyped[K comparable](ctx context.Context, cfg TypedController, input <-chan TypedEvent[K], handler reconcile.TypedReconciler[K]) (TypedReport, error) {
	return runTyped(ctx, cfg, input, handler, nil)
}

func runTyped[K comparable](ctx context.Context, cfg TypedController, input <-chan TypedEvent[K], handler reconcile.TypedReconciler[K], metrics *controllerMetrics) (TypedReport, error) {
	var report TypedReport
	if input == nil || handler == nil {
		return report, errors.New("typed controller requires a source and reconciler")
	}
	workers, limit, policy, err := cfg.settings()
	if err != nil {
		return report, err
	}
	q := NewTypedQueueWithPolicy[K](policy)
	q.queue.metrics = metrics
	// At most workers items are outstanding, including buffered jobs and
	// results. Workers can therefore report completion even as we shut down.
	jobs := make(chan TypedItem[K], workers)
	results := make(chan typedCompletion[K], workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for item := range jobs {
				if ctx.Err() != nil {
					return
				}
				// Leave the object key empty. Application-defined keys can contain
				// confidential fields and belong only to the callback and queue.
				var attempt completion
				attempt.executeAttempt(ctx, func(ctx context.Context) (reconcile.Result, error) {
					return handler.Reconcile(ctx, item.Key)
				}, cfg.ReconciliationTimeout, metrics)
				results <- typedCompletion[K]{item, attempt.result, attempt.err}
			}
		})
	}
	defer func() { close(jobs); wg.Wait() }()
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		if input == nil && q.Pending() == 0 {
			return report, nil
		}
		now := time.Now()
		for q.Running() < workers {
			item, ok := q.Take(now)
			if !ok {
				break
			}
			jobs <- item
		}
		source := input
		if q.Pending() >= limit {
			source = nil
		}
		var due <-chan time.Time
		if at, ok := q.NextDeadline(); ok && q.Running() < workers {
			timer.Reset(time.Until(at))
			due = timer.C
		}
		select {
		case <-ctx.Done():
			return report, ctx.Err()
		case <-due:
		case done := <-results:
			at := time.Now()
			q.Promote(at)
			done.apply(q, &report, at)
		case event, ok := <-source:
			if ok {
				q.Promote(time.Now())
				q.AddPriority(event.Key, event.Priority)
			} else {
				input = nil
			}
		}
	}
}
