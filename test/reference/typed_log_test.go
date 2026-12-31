package main

import (
	"context"
	"errors"
	"maps"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestTypedLogConstructorManaged(t *testing.T) {
	for _, queue := range []string{"default", "concurrent"} {
		t.Run(queue, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				main := make(chan ReconcileLog, 8)
				side := make(chan ReconcileLog, 8)
				m := Manager{Options: RunOptions{Watch: true, Cache: true}, ShareInformers: true, ReconcileLogSink: main, LogFields: map[string]string{"app": "public"}}
				if err := m.AddLogSink("custom", side); err != nil {
					t.Fatal(err)
				}
				const key = "private/key"
				constructCalls, attempts := 0, 0
				plan := func(k string) ReconcileLogPlan {
					constructCalls++
					if k != key {
						t.Error("wrong constructor key")
					}
					return ReconcileLogPlan{Destination: "custom", Fields: map[string]string{"shard": "23"}}
				}
				project := func(Request, *Object) (TypedEvent[string], bool, error) {
					return TypedEvent[string]{Key: key}, true, nil
				}
				handle := func(ctx context.Context, k string, _ *OperatorClient) (reconcile.Result, error) {
					attempts++
					if k != key || !LogReconcile(ctx, "run", nil) {
						t.Error("wrong key or missing log context")
					}
					if attempts == 1 {
						return reconcile.Result{}, errors.New("retry")
					}
					return reconcile.Result{}, nil
				}
				cfg := TypedController{Retry: RunOptions{RetryBase: time.Millisecond, RetryMax: time.Millisecond, MaxAttempts: 2}}
				register := func(logs ...func(string) ReconcileLogPlan) error {
					if queue == "default" {
						return RegisterTyped(&m, "work", readerResource, cfg, project, handle, logs...)
					}
					return RegisterTypedConcurrent(&m, "work", readerResource, cfg,
						func(string) workqueue.TypedRateLimitingInterface[string] { return newConcurrentProbe() }, project, handle, logs...)
				}
				if register(nil) == nil || register(plan, plan) == nil || len(m.controllers)+len(m.typedInputs)+len(m.runnables) != 0 {
					t.Fatal("invalid log constructor changed registration")
				}
				if err := register(plan); err != nil {
					t.Fatal(err)
				}
				for _, fixed := range []bool{false, true} {
					if fixed {
						if err := m.SetLogConstructor("work/typed", resourceLogPlan); err != nil {
							t.Fatal(err)
						}
					}
					logger, err := m.reconcileLogger(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					metrics := &controllerMetrics{name: "work/typed", logger: logger, runtime: &reconcileMetrics{workers: 1}}
					ctx, cancel := context.WithCancel(t.Context())
					ctx = m.typedInputs[0](context.WithValue(ctx, typedMetricsKey{"work"}, metrics))
					joined := make(chan error, 1)
					go func() { joined <- m.runnables[0].run(ctx, &OperatorClient{}) }()
					ctx.Value(typedInputKey[string]{"work"}).(chan TypedEvent[string]) <- TypedEvent[string]{Key: key}
					synctest.Wait()
					time.Sleep(time.Second)
					synctest.Wait()
					cancel()
					if err := <-joined; !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
					sink := side
					want := map[string]string{"app": "public", "shard": "23"}
					if fixed {
						sink = main
						want = map[string]string{"app": "public", "controllerGroup": "core", "controllerKind": "Pod"}
					}
					if len(sink) != 6 || constructCalls != 2 || attempts != 2 {
						t.Fatalf("logs=%d calls=%d attempts=%d", len(sink), constructCalls, attempts)
					}
					attempts = 0
					previous := ""
					for _, outcome := range []string{"error", "success"} {
						id := ""
						for _, kind := range []string{"start", "application", "finish"} {
							record := <-sink
							if id == "" {
								id = record.ReconcileID
							}
							if record.Controller != "work/typed" || record.Name != "" || record.Namespace != "" || record.Event != kind ||
								id == "" || id == previous || record.ReconcileID != id || !maps.Equal(record.Fields, want) || kind == "finish" && record.Result != outcome {
								t.Fatal("incorrect typed record", record)
							}
						}
						previous = id
					}
					if len(side)+len(main) != 0 {
						t.Fatal("leaked log on another sink")
					}
				}
			})
		})
	}
}

func TestTypedLogConstructorSuppression(t *testing.T) {
	sink := make(chan ReconcileLog, 8)
	metrics := &controllerMetrics{name: "work/typed"}
	attempts, calls := 0, 0
	run := reconcile.TypedFunc[string](func(ctx context.Context, k string) (reconcile.Result, error) {
		attempts++
		if _, ok := ReconcileContextFrom(ctx); ok || LogReconcile(ctx, "run", nil) {
			t.Error("suppressed attempt received a logger")
		}
		return reconcile.Result{}, nil
	})
	for _, plan := range []ReconcileLogPlan{{Disabled: true}, {Destination: "unknown"}, {Fields: map[string]string{"app": "shadow"}}} {
		h := typedLoggingHandler[string]{run, func(string) ReconcileLogPlan { calls++; return plan }}
		for _, logger := range []*reconcileLogger{nil, {sink: sink, fields: map[string]string{"app": "base"}}} {
			metrics.logger = logger
			c := typedAttempt(t.Context(), TypedController{}, "private", h, metrics)
			if c.err != nil {
				t.Fatal(c.err)
			}
		}
	}
	if attempts != 6 || calls != 3 || len(sink) != 0 {
		t.Fatal("wrong suppression behavior", attempts, calls, len(sink))
	}
}

func TestTypedLogConstructorPrecedesTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sink := make(chan ReconcileLog, 4)
		metrics := &controllerMetrics{name: "work/typed", logger: &reconcileLogger{sink: sink}, runtime: &reconcileMetrics{workers: 1}}
		cfg := TypedController{ReconciliationTimeout: time.Second}
		parent, cancel := context.WithCancel(t.Context())
		defer cancel()
		handler := typedLoggingHandler[string]{
			construct: func(key string) ReconcileLogPlan {
				time.Sleep(2 * time.Second)
				if key == "stop" {
					cancel()
				}
				return ReconcileLogPlan{}
			},
			TypedReconciler: reconcile.TypedFunc[string](func(ctx context.Context, key string) (reconcile.Result, error) {
				if key == "run" {
					deadline, ok := ctx.Deadline()
					if !ok || time.Until(deadline) != cfg.ReconciliationTimeout {
						t.Errorf("remaining callback budget %v, want %v", time.Until(deadline), cfg.ReconciliationTimeout)
					}
					time.Sleep(500 * time.Millisecond)
				}
				return reconcile.Result{}, ctx.Err()
			}),
		}
		c := typedAttempt(parent, cfg, "run", handler, metrics)
		if c.err != nil || metrics.runtime.values.seconds != 2.5 || metrics.runtime.values.timeouts != 0 {
			t.Fatalf("constructor consumed callback budget or escaped metrics: result=%v metrics=%+v", c.err, metrics.runtime.values)
		}
		<-sink // start
		finish := <-sink
		if finish.Event != "finish" || finish.Result != "success" || finish.TimedOut == nil || *finish.TimedOut || finish.ElapsedNanos == nil || *finish.ElapsedNanos != (2500*time.Millisecond).Nanoseconds() {
			t.Fatalf("unexpected finish: %+v", finish)
		}
		c = typedAttempt(parent, cfg, "stop", handler, metrics)
		if !errors.Is(c.err, context.Canceled) || metrics.runtime.values.timeouts != 0 {
			t.Fatalf("lost parent cancellation during constructor: %v", c.err)
		}
	})
}
