package main

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestReconcileObservations(t *testing.T) {
	var c controllerMetrics
	if !c.start().IsZero() {
		t.Fatal("disabled metrics started timer")
	}
	c.finish(time.Time{}, reconcile.Result{}, nil, false)
	if c.success.Load() != 1 || c.active.Load() != 0 {
		t.Fatal("disabled metrics must still support probes")
	}
	l := lifecycle{controllers: []controllerMetrics{{name: "fixture", runtime: &reconcileMetrics{workers: 3}}}}
	m := l.controllers[0].runtime
	m.observe(5*time.Millisecond, reconcile.Result{}, nil, false)
	m.observe(5*time.Millisecond+1, reconcile.Result{Requeue: true}, nil, false)
	m.observe(10*time.Millisecond, reconcile.Result{RequeueAfter: time.Minute, Requeue: true}, nil, false)
	m.observe(time.Minute, reconcile.Result{RequeueAfter: time.Minute}, errors.New("retry"), false)
	m.observe(time.Minute+1, reconcile.Result{}, fmt.Errorf("wrapped: %w", reconcile.TerminalError(errors.New("terminal"))), false)
	v := m.snapshot()
	if v.success != 1 || v.requeue != 1 || v.requeueAfter != 1 || v.failures != 2 || v.terminal != 1 ||
		v.buckets[0] != 1 || v.buckets[1] != 2 || v.buckets[39] != 1 || v.buckets[40] != 1 {
		t.Fatalf("bad histogram: %+v", v)
	}
	var out strings.Builder
	l.metrics(&out)
	for _, line := range []string{
		`mirror_reconcile_total{controller="fixture",result="success"} 3`,
		`controller_runtime_reconcile_time_seconds_bucket{controller="fixture",le="0.01"} 3`,
		`controller_runtime_reconcile_time_seconds_bucket{controller="fixture",le="+Inf"} 5`,
		`controller_runtime_reconcile_time_seconds_count{controller="fixture"} 5`,
		`controller_runtime_max_concurrent_reconciles{controller="fixture"} 3`,
	} {
		if !strings.Contains(out.String(), line+"\n") {
			t.Fatal(line)
		}
	}
}

func TestConcurrentReconcileSnapshots(t *testing.T) {
	m := &reconcileMetrics{}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Go(func() {
			for range 1000 {
				m.observe(time.Second, reconcile.Result{}, nil, false)
			}
		})
	}
	for range 1000 {
		v := m.snapshot()
		if v.seconds != float64(v.success) || v.buckets[17] != v.success {
			t.Fatal("torn histogram")
		}
	}
	wg.Wait()
	if m.snapshot().success != 8000 {
		t.Fatal("lost observation")
	}
}
