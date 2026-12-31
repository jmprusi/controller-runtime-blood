package main

import (
	"context"

	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Keep the key and constructor in the worker. The logger receives only
// the constructed plan, never the typed key or its string representation.
type typedLoggingHandler[K comparable] struct {
	reconcile.TypedReconciler[K]
	construct func(K) ReconcileLogPlan
}

func typedAttempt[K comparable](ctx context.Context, cfg TypedController, key K, handler reconcile.TypedReconciler[K], metrics *controllerMetrics) completion {
	var build func() ReconcileLogPlan
	if h, ok := handler.(typedLoggingHandler[K]); ok {
		build = func() ReconcileLogPlan { return h.construct(key) }
	}
	var done completion
	done.executeWithLogPlan(ctx, func(ctx context.Context) (reconcile.Result, error) {
		return handler.Reconcile(ctx, key)
	}, cfg.ReconciliationTimeout, metrics, build)
	return done
}
