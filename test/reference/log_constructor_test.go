package main

import (
	"context"
	"errors"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func logManager(t *testing.T) Manager {
	t.Helper()
	m := Manager{LogFields: map[string]string{"component": "public"}}
	root := Resource{Version: "lab.example/v1", Kind: "Item", Namespace: "*"}
	if err := m.Register("jobs", root, Controller{Name: "jobs", Request: func(context.Context, Request, *OperatorClient, *CacheReader) (reconcile.Result, error) {
		return reconcile.Result{}, nil
	}}); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestLogConstructorAttemptAndChildren(t *testing.T) {
	m := logManager(t)
	sinks := map[string]chan ReconcileLog{"dev": make(chan ReconcileLog, 10), "prod": make(chan ReconcileLog, 10)}
	for name, sink := range sinks {
		if err := m.AddLogSink(name, sink); err != nil {
			t.Fatal(err)
		}
	}
	var calls atomic.Int32
	if err := m.SetLogConstructor("jobs", func(req LogRequest) ReconcileLogPlan {
		calls.Add(1)
		if req.Controller != "jobs" || req.APIVersion != "lab.example/v1" || req.Kind != "Item" || req.Name != "same" {
			t.Errorf("wrong scope %+v", req)
		}
		return ReconcileLogPlan{Destination: req.Namespace, Fields: map[string]string{"scope": req.Namespace}}
	}); err != nil {
		t.Fatal(err)
	}
	logger, err := m.reconcileLogger(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	metrics := &controllerMetrics{name: "jobs", logger: logger}
	var wg sync.WaitGroup
	for ns := range sinks {
		wg.Go(func() {
			for attempt := 0; attempt < 2; attempt++ {
				c := completion{key: client.ObjectKey{Namespace: ns, Name: "same"}}
				var later ReconcileLogger
				c.executeAttempt(t.Context(), func(ctx context.Context) (reconcile.Result, error) {
					root, ok := ReconcileLoggerFrom(ctx)
					if !ok {
						t.Error("missing logger")
					}
					opts := map[string]string{"step": "read"}
					left, ok := root.WithValues(opts)
					opts["step"] = "tampered"
					right, other := root.WithValues(map[string]string{"step": "write"})
					if !ok || !other || !left.LogReconcile("observed", map[string]string{"item": "valid"}) ||
						!right.LogReconcile("updated", nil) || !LogReconcile(ctx, "complete", nil) {
						t.Error("valid fields dropped")
					}
					if _, ok := left.WithValues(map[string]string{"step": "shadow"}); ok ||
						left.LogReconcile("collision", map[string]string{"component": "private"}) ||
						right.LogReconcile("collision", map[string]string{"scope": "other"}) {
						t.Error("accepted shadowed fields")
					}
					later = left
					if attempt == 0 {
						<-ctx.Done()
						return reconcile.Result{}, ctx.Err()
					}
					return reconcile.Result{}, reconcile.TerminalError(errors.New("private"))
				}, 10*time.Millisecond, metrics)
				if later.LogReconcile("late", nil) {
					t.Error("logger escaped callback")
				}
			}
		})
	}
	wg.Wait()
	if calls.Load() != 4 {
		t.Fatalf("constructor called %d times", calls.Load())
	}
	ids := map[string]bool{}
	for ns, sink := range sinks {
		if len(sink) != 10 {
			t.Fatalf("%s received %d records", ns, len(sink))
		}
		for i := 0; i < 2; i++ {
			id := ""
			for _, event := range []string{"start", "observed", "updated", "complete", "finish"} {
				record := <-sink
				if event == "start" {
					id = record.ReconcileID
					if id == "" || ids[id] {
						t.Errorf("attempt ID reused %q", id)
					}
					ids[id] = true
				}
				want := map[string]string{"component": "public", "scope": ns}
				switch event {
				case "observed":
					want["step"] = "read"
					want["item"] = "valid"
				case "updated":
					want["step"] = "write"
				}
				if !maps.Equal(record.Fields, want) || record.Namespace != ns || record.ReconcileID != id ||
					(record.Event != event && (record.Event != "application" || record.Message != event)) {
					t.Fatalf("%s %s: %+v", ns, event, record)
				}
				if event == "finish" && (record.Result != "error" || *record.TimedOut != (i == 0) || *record.Terminal != (i == 1)) {
					t.Fatalf("wrong finish %+v", record)
				}
				record.Fields["scope"] = "tampered"
			}
		}
	}
}

func TestLogConstructorSuppressesWithoutFallback(t *testing.T) {
	m := logManager(t)
	defaultSink := make(chan ReconcileLog, 16)
	m.ReconcileLogSink = defaultSink
	full := make(chan ReconcileLog, 1)
	full <- ReconcileLog{}
	closed := make(chan ReconcileLog)
	close(closed)
	if m.AddLogSink("invalid!", closed) == nil || m.AddLogSink("disabled", nil) == nil || m.AddLogSink("full", full) != nil ||
		m.AddLogSink("full", closed) == nil || m.AddLogSink("closed", closed) != nil {
		t.Fatal("invalid destination registration")
	}
	build := func(req LogRequest) ReconcileLogPlan {
		switch req.Name {
		case "off":
			return ReconcileLogPlan{Disabled: true}
		case "collision":
			return ReconcileLogPlan{Fields: map[string]string{"component": "bad"}}
		case "malformed":
			return ReconcileLogPlan{Fields: map[string]string{"invalid key": "bad"}}
		default:
			return ReconcileLogPlan{Destination: req.Name}
		}
	}
	if m.SetLogConstructor("jobs/typed", build) == nil || m.SetLogConstructor("jobs", nil) == nil ||
		m.SetLogConstructor("jobs", build) != nil || m.SetLogConstructor("jobs", build) == nil {
		t.Fatal("invalid constructor registration")
	}
	logger, err := m.reconcileLogger(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	metrics := &controllerMetrics{name: "jobs", logger: logger}
	for _, key := range []string{"off", "collision", "malformed", "unknown", "full", "closed"} {
		c := completion{key: client.ObjectKey{Name: key}}
		c.executeAttempt(t.Context(), func(ctx context.Context) (reconcile.Result, error) {
			if _, ok := ReconcileContextFrom(ctx); ok != (key == "full" || key == "closed") || LogReconcile(ctx, "private", nil) {
				t.Fatalf("unexpected logger for %s", key)
			}
			return reconcile.Result{}, nil
		}, 0, metrics)
	}
	if metrics.success.Load() != 6 || len(defaultSink) != 0 || len(full) != 1 {
		t.Fatal("suppression changed work or leaked records")
	}
}

func TestLogConstructorTypedKeyIsPrivate(t *testing.T) {
	m := Manager{ShareInformers: true, Options: RunOptions{Watch: true, Cache: true}}
	sink := make(chan ReconcileLog, 2)
	m.ReconcileLogSink = sink
	if err := RegisterTyped(&m, "partition", readerResource, TypedController{},
		func(Request, *Object) (TypedEvent[string], bool, error) { return TypedEvent[string]{}, false, nil },
		func(context.Context, string, *OperatorClient) (reconcile.Result, error) {
			return reconcile.Result{}, nil
		}); err != nil {
		t.Fatal(err)
	}
	if err := m.SetLogConstructor("partition/typed", func(req LogRequest) ReconcileLogPlan {
		if req.Namespace != "" || req.Name != "" || req.Controller != "partition/typed" || req.Kind != "Pod" {
			t.Fatal(req)
		}
		return resourceLogPlan(req)
	}); err != nil {
		t.Fatal(err)
	}
	logger, err := m.reconcileLogger(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	a := logger.start("partition/typed", client.ObjectKey{Namespace: "hidden", Name: "opaque"})
	a.finish(0, reconcile.Result{}, nil, false)
	for range 2 {
		r := <-sink
		if r.Namespace != "" || r.Name != "" || r.Fields["controllerGroup"] != "core" || r.Fields["controllerKind"] != "Pod" {
			t.Fatal(r)
		}
	}
}
