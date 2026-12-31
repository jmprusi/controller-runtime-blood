package main

import (
	"context"
	"errors"
	"slices"

	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// A copied manager can have independent concurrent runs. Neither closures
// nor manager registrations retain pending keys or the previous run's input.
type typedInputKey[K comparable] struct{ name string }
type typedMetricsKey struct{ name string }

func (event TypedEvent[K]) projected(ctx context.Context) TypedEvent[K] {
	if event.Priority == 0 && !event.OverridePriority {
		if state, ok := ctx.Value(completionKey{}).(*completion); ok {
			event.Priority = state.priority
		}
	}
	return event
}

// RegisterTyped bridges a watched request root to a leader-only typed queue.
// Project receives a private copy of the latest cached object, or nil if it
// has disappeared. It should be fast and idempotent. Return false to skip a
// key. Projection errors follow the manager's request retry policy.
//
// The handler gets a concurrent operator client with this run's credentials
// and its own discovery cache. Typed retries belong to cfg, independently of
// the request queue. Both callbacks may run concurrently. Handlers must honor
// cancellation: shutdown discards pending events and joins active callbacks
// before any optional Lease release.
//
// Optionally supply one concurrent-safe, fast log constructor. It runs once
// per logged attempt, including retries, unless SetLogConstructor has a fixed
// stage policy. Only the explicitly returned public fields are logged, never
// the key itself. A disabled or invalid plan suppresses logging only.
func RegisterTyped[K comparable](m *Manager, name string, resource Resource, cfg TypedController,
	project func(Request, *Object) (TypedEvent[K], bool, error),
	handler func(context.Context, K, *OperatorClient) (reconcile.Result, error),
	logs ...func(K) ReconcileLogPlan) error {
	return registerTyped(m, name, resource, cfg, project, handler, runTyped[K], logs...)
}

func registerTyped[K comparable](m *Manager, name string, resource Resource, cfg TypedController,
	project func(Request, *Object) (TypedEvent[K], bool, error),
	handler func(context.Context, K, *OperatorClient) (reconcile.Result, error),
	dispatch func(context.Context, TypedController, <-chan TypedEvent[K], reconcile.TypedReconciler[K], *controllerMetrics) (TypedReport, error),
	logs ...func(K) ReconcileLogPlan) error {
	if len(logs) > 1 || len(logs) == 1 && logs[0] == nil {
		return errors.New("expected at most one non-nil typed log constructor")
	}
	var construct func(K) ReconcileLogPlan
	if len(logs) == 1 {
		construct = logs[0]
	}
	if m == nil || !m.ShareInformers || !m.Options.Watch || !m.Options.Cache {
		return errors.New("typed registration requires shared watched caches")
	}
	if project == nil || handler == nil {
		return errors.New("typed registration requires a projector and reconciler")
	}
	workers, _, _, err := cfg.settings()
	if err != nil {
		return err
	}
	key := typedInputKey[K]{name}
	forward := func(ctx context.Context, req Request, _ *OperatorClient, reader *CacheReader) (reconcile.Result, error) {
		var done reconcile.Result
		obj, err := reader.Get(req.Resource, req.Name)
		if err != nil {
			return done, err
		}
		// The root may have been replaced between request dispatch and Get.
		req.ObservedUID = ""
		if obj != nil {
			req.ObservedUID = obj.UID
		}
		event, send, err := project(req, obj)
		if err != nil || !send {
			return done, err
		}
		// A full typed queue pauses handoff. Never block shutdown or close
		// the channel while other request workers might still be sending.
		select {
		case ctx.Value(key).(chan TypedEvent[K]) <- event.projected(ctx):
			return done, nil
		case <-ctx.Done():
			return done, ctx.Err()
		}
	}
	run := func(ctx context.Context, api *OperatorClient) error {
		var reconciler reconcile.TypedReconciler[K] = reconcile.TypedFunc[K](func(ctx context.Context, key K) (reconcile.Result, error) {
			return handler(ctx, key, api)
		})
		if construct != nil {
			reconciler = typedLoggingHandler[K]{reconciler, construct}
		}
		metrics, _ := ctx.Value(typedMetricsKey{name}).(*controllerMetrics)
		if metrics != nil {
			defer metrics.queue.retire()
		}
		_, err := dispatch(ctx, cfg, ctx.Value(key).(chan TypedEvent[K]), reconciler, metrics)
		return err
	}

	// Stage both registrations. Even a failed second validation leaves the
	// original manager and any copies sharing its slice storage unchanged.
	next := *m
	next.controllers = slices.Clip(m.controllers)
	next.runnables = slices.Clip(m.runnables)
	if err := next.Register(name, resource, Controller{Name: name, Request: forward}); err != nil {
		return err
	}
	if err := next.AddRunnable(name, true, run); err != nil {
		return err
	}
	next.controllers[len(next.controllers)-1].typedWorkers = workers
	next.typedInputs = append(slices.Clip(m.typedInputs), func(ctx context.Context) context.Context {
		return context.WithValue(ctx, key, make(chan TypedEvent[K]))
	})
	*m = next
	return nil
}
