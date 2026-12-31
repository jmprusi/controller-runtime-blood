package main

import (
	"context"
	"errors"
	"sync"
	"time"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// A concurrent queue supplies its own capacity, scheduling and rate policy.
// In particular, MaxPending must not silently reduce the pool's concurrency.
func concurrentTypedConfig(cfg TypedController) TypedController {
	return TypedController{Workers: cfg.Workers, ReconciliationTimeout: cfg.ReconciliationTimeout}
}

// RegisterTypedConcurrent uses the same cached projection and leader lifetime
// as RegisterTyped. The factory supplies a fresh, live queue once per started
// runnable. It may be invoked concurrently for independent manager runs.
// RunTypedConcurrent describes the queue contract and applicable options.
// The optional per-key log constructor has the same precedence and privacy
// rules as RegisterTyped, independently of queue scheduling or retries.
func RegisterTypedConcurrent[K comparable](m *Manager, name string, resource Resource, cfg TypedController,
	factory func(string) workqueue.TypedRateLimitingInterface[K],
	project func(Request, *Object) (TypedEvent[K], bool, error),
	handler func(context.Context, K, *OperatorClient) (reconcile.Result, error),
	logs ...func(K) ReconcileLogPlan) error {
	if factory == nil {
		return errors.New("typed registration requires a queue factory")
	}
	dispatch := func(ctx context.Context, cfg TypedController, input <-chan TypedEvent[K], h reconcile.TypedReconciler[K], metrics *controllerMetrics) (TypedReport, error) {
		return runTypedConcurrent(ctx, cfg, input, factory(name), h, metrics)
	}
	if err := registerTyped(m, name, resource, concurrentTypedConfig(cfg), project, handler, dispatch, logs...); err != nil {
		return err
	}
	m.controllers[len(m.controllers)-1].externalTypedQueue = true
	return nil
}

// RegisterTypedBuiltinConcurrent selects a fresh driver per managed run.
// Enabling ConcurrentQueueMetrics observes this stage separately from its
// projection. RegisterTypedConcurrent leaves instrumentation to the factory.
func RegisterTypedBuiltinConcurrent[K comparable](m *Manager, name string, resource Resource, cfg TypedController,
	mode ConcurrentQueueMode,
	project func(Request, *Object) (TypedEvent[K], bool, error),
	handler func(context.Context, K, *OperatorClient) (reconcile.Result, error),
	logs ...func(K) ReconcileLogPlan) error {
	if !mode.valid() {
		return errors.New("unknown built-in typed concurrent queue")
	}
	dispatch := func(ctx context.Context, cfg TypedController, input <-chan TypedEvent[K], h reconcile.TypedReconciler[K], metrics *controllerMetrics) (TypedReport, error) {
		return runTypedConcurrent(ctx, cfg, input, builtinQueue[K](name+"/typed", mode, metrics), h, metrics)
	}
	if err := registerTyped(m, name, resource, concurrentTypedConfig(cfg), project, handler, dispatch, logs...); err != nil {
		return err
	}
	m.controllers[len(m.controllers)-1].builtinTypedQueue = mode
	return nil
}

// RunTypedConcurrent borrows input and takes shutdown responsibility for q
// after validation. The source calls Add concurrently with the workers' Get,
// rate and Done calls. The queue must serialize equal keys, coalesce dirty
// offers, and unblock waiting calls on ShutDown. It controls delay, rate
// history, retries and capacity. Retry hints, cfg.Retry and cfg.MaxPending
// are ignored. Workers and ReconciliationTimeout apply.
//
// A priorityqueue.PriorityQueue receives event priorities. Requeues inherit
// the receipt priority unless Result.Priority is supplied (including zero,
// even alongside a retryable error). Ordinary queues ignore all priorities.
//
// Keep input open until cancellation. A closed input or early queue stop is
// an error because this interface cannot guarantee draining delayed offers.
// Cancellation discards pending work, wakes workers and joins the source and
// active callbacks before returning ctx.Err(). Callbacks must honor ctx.
func RunTypedConcurrent[K comparable](ctx context.Context, cfg TypedController, input <-chan TypedEvent[K],
	q workqueue.TypedRateLimitingInterface[K], handler reconcile.TypedReconciler[K]) (TypedReport, error) {
	return runTypedConcurrent(ctx, concurrentTypedConfig(cfg), input, q, handler, nil)
}

// Select the protocol once. Keep the same worker loop, deadlines, logging
// and Done pairing for both queue contracts.
type concurrentTypedDriver[K comparable] struct {
	workqueue.TypedRateLimitingInterface[K]
	ranked priorityqueue.PriorityQueue[K]
}

func (d concurrentTypedDriver[K]) take() (K, int, bool) {
	if d.ranked != nil {
		return d.ranked.GetWithPriority()
	}
	key, stopped := d.Get()
	return key, 0, stopped
}

func (d concurrentTypedDriver[K]) offer(key K, priority int, delay time.Duration, retry bool) {
	switch {
	case d.ranked != nil:
		d.ranked.AddWithOpts(priorityqueue.AddOpts{Priority: &priority, After: delay, RateLimited: retry}, key)
	case retry:
		d.AddRateLimited(key)
	case delay > 0:
		d.AddAfter(key, delay)
	default:
		d.Add(key)
	}
}

func runTypedConcurrent[K comparable](parent context.Context, cfg TypedController, input <-chan TypedEvent[K],
	q workqueue.TypedRateLimitingInterface[K], handler reconcile.TypedReconciler[K], metrics *controllerMetrics) (TypedReport, error) {
	if input == nil || handler == nil || q == nil || q.ShuttingDown() {
		return TypedReport{}, errors.New("typed controller requires a source, live queue and reconciler")
	}
	workers, _, _, err := cfg.settings()
	if err != nil {
		return TypedReport{}, err
	}
	ranked, _ := q.(priorityqueue.PriorityQueue[K])
	driver := concurrentTypedDriver[K]{q, ranked}
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	var group sync.WaitGroup
	group.Go(func() {
		for {
			select {
			case <-ctx.Done():
				return
			case event, open := <-input:
				if !open {
					cancel(errors.New("typed input closed while running"))
					return
				}
				if ctx.Err() != nil {
					return
				}
				driver.offer(event.Key, int(event.Priority), 0, false)
			}
		}
	})
	// Each worker has a private report. No dispatcher lock is held across
	// third-party calls, including a blocking Get or Add.
	reports := make([]TypedReport, workers)
	for i := range reports {
		group.Go(func() {
			for ctx.Err() == nil {
				key, priority, stopped := driver.take()
				if stopped {
					cancel(errors.New("typed queue stopped while running"))
					return
				}
				runConcurrentKey(ctx, cfg, driver, key, priority, handler, metrics, &reports[i])
			}
		})
	}
	<-ctx.Done()
	if !q.ShuttingDown() {
		q.ShutDown()
	}
	group.Wait()
	var report TypedReport
	for _, r := range reports {
		report.Attempts += r.Attempts
		report.Successes += r.Successes
		report.Errors += r.Errors
		report.Retries += r.Retries
		report.Terminal += r.Terminal
	}
	if parent.Err() != nil {
		return report, parent.Err()
	}
	return report, context.Cause(ctx)
}

func runConcurrentKey[K comparable](ctx context.Context, cfg TypedController, q concurrentTypedDriver[K],
	key K, priority int, handler reconcile.TypedReconciler[K], metrics *controllerMetrics, report *TypedReport) {
	// Even a successful Get racing cancellation must be paired with Done.
	defer q.Done(key)
	if ctx.Err() != nil || q.ShuttingDown() {
		return
	}
	call := typedAttempt(ctx, cfg, key, handler, metrics)
	if call.result.Priority != nil {
		priority = *call.result.Priority
	}
	report.Attempts++
	if call.err != nil {
		report.Errors++
		if errors.Is(call.err, reconcile.TerminalError(nil)) {
			// The v0.25.3 controller leaves prior rate history intact.
			report.Terminal++
		} else if ctx.Err() == nil && !q.ShuttingDown() {
			q.offer(key, priority, 0, true)
			report.Retries++
		}
		return
	}
	report.Successes++
	switch {
	case call.result.RequeueAfter > 0:
		q.Forget(key)
		q.offer(key, priority, call.result.RequeueAfter, false)
	case call.result.Requeue:
		q.offer(key, priority, 0, true)
	default:
		q.Forget(key)
	}
}
