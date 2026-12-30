package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestAttemptLogContext(t *testing.T) {
	sink := make(chan ReconcileLog, 3)
	m := Manager{ReconcileLogSink: sink, LogFields: map[string]string{"component": "test"}}
	log, err := m.reconcileLogger(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	m.LogFields["component"] = "corrupted"
	metrics := &controllerMetrics{name: "worker", logger: log}
	var ctx context.Context
	var prev string
	for i := 0; i < 2; i++ {
		attempt := completion{key: client.ObjectKey{Namespace: "dev", Name: "sample"}}
		attempt.execute(t.Context(), func(c context.Context) (reconcile.Result, error) {
			ctx = c
			meta, ok := ReconcileContextFrom(ctx)
			if !ok || meta.Controller != "worker" || meta.Namespace != "dev" || meta.Name != "sample" || meta.ReconcileID == prev {
				t.Fatal("missing or reused context")
			}
			prev = meta.ReconcileID
			if !LogReconcile(c, "begin-test", map[string]string{"task": "send"}) || LogReconcile(c, "invalid message", nil) || LogReconcile(c, "override", map[string]string{"component": "rewrite"}) {
				t.Fatal("application tag validation")
			}
			return reconcile.Result{Requeue: true}, reconcile.TerminalError(errors.New("sensitive-data"))
		}, 0, metrics)
		if _, ok := ReconcileContextFrom(ctx); ok || LogReconcile(ctx, "late", nil) {
			t.Fatal("expired context accepted")
		}
		for _, kind := range []string{"start", "application", "finish"} {
			if len(sink) == 0 {
				t.Fatal("missing record")
			}
			line := <-sink
			if line.Event != kind || line.ReconcileID != prev || line.Fields["component"] != "test" {
				t.Fatal("inconsistent records")
			}
			if kind == "application" && line.Fields["task"] != "send" {
				t.Fatal("missing application tag")
			}
			if kind == "finish" && (line.Result != "error" || !*line.Terminal || *line.TimedOut || *line.ElapsedNanos < 0) {
				t.Fatal("unexpected observation")
			}
			wire, _ := json.Marshal(line)
			if strings.Contains(string(wire), "sensitive-data") {
				t.Fatal("record contains raw error")
			}
			line.Fields["component"] = "tampered"
		}
	}
}

func TestAttemptLogUnavailableSink(t *testing.T) {
	if _, ok := ReconcileContextFrom(t.Context()); ok {
		t.Fatal("unexpected active logger")
	}
	sink := make(chan ReconcileLog)
	log := &reconcileLogger{sink: sink}
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		log.start("test", client.ObjectKey{})
		close(sink)
		log.start("test", client.ObjectKey{})
	}()
	select {
	case <-exited:
	case <-time.After(time.Second):
		t.Fatal("sink stalled worker")
	}
}

func TestTypedAttemptLogPrivacy(t *testing.T) {
	sink := make(chan ReconcileLog, 6)
	logger := &reconcileLogger{sink: sink, fields: map[string]string{"component": "partition"}}
	target := &controllerMetrics{name: "partition/typed", logger: logger}
	const privateKey = "private-application-key"
	source := make(chan TypedEvent[string], 1)
	source <- TypedEvent[string]{Key: privateKey}
	close(source)
	var contexts []context.Context
	handler := reconcile.TypedFunc[string](func(ctx context.Context, key string) (reconcile.Result, error) {
		contexts = append(contexts, ctx)
		meta, ok := ReconcileContextFrom(ctx)
		if !ok || meta.Controller != target.name || meta.Namespace != "" || meta.Name != "" || key != privateKey || !LogReconcile(ctx, "partition-work", nil) {
			t.Error("typed context missing or includes key")
		}
		if len(contexts) == 1 {
			return reconcile.Result{RequeueAfter: time.Millisecond}, nil
		}
		return reconcile.Result{}, reconcile.TerminalError(errors.New(privateKey))
	})
	report, err := runTyped(t.Context(), TypedController{}, source, handler, target)
	if err != nil || report.Attempts != 2 || report.Terminal != 1 || len(sink) != 6 || len(contexts) != 2 {
		t.Fatalf("unexpected report %+v, %v, %d records", report, err, len(sink))
	}
	var id string
	for i, ctx := range contexts {
		if _, ok := ReconcileContextFrom(ctx); ok || LogReconcile(ctx, "late", nil) {
			t.Error("typed context escaped callback")
		}
		for _, kind := range []string{"start", "application", "finish"} {
			line := <-sink
			if kind == "start" {
				if line.ReconcileID == id || line.ReconcileID == "" {
					t.Fatal("no fresh typed ID")
				}
				id = line.ReconcileID
			}
			wire, _ := json.Marshal(line)
			if line.Event != kind || line.ReconcileID != id || line.Fields["component"] != "partition" || strings.Contains(string(wire), privateKey) {
				t.Fatalf("unexpected %s record", kind)
			}
			if kind == "finish" && (line.Result != []string{"requeue_after", "error"}[i] || *line.Terminal != (i == 1) || *line.TimedOut || *line.ElapsedNanos < 0) {
				t.Fatal("unexpected typed finish")
			}
		}
	}
}
