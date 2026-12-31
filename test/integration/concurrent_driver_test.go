//go:build offline

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os/exec"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// Keep the order of operations on each key without prescribing an interleaving
// between workers. A second run of a key before Done is visible in its trace.
type concurrentDriverReport struct {
	PeakGets      int                 `json:"peakGets"`
	WaitingAtStop int                 `json:"waitingAtStop"`
	StoppedGets   int                 `json:"stoppedGets"`
	Shutdowns     int                 `json:"shutdowns"`
	PeakActive    int                 `json:"peakActive"`
	Traces        map[string][]string `json:"traces"`
}

type concurrentDriverQueue struct {
	workqueue.TypedRateLimitingInterface[string]
	mu              sync.Mutex
	waiting, active int
	runs            map[string]int
	report          concurrentDriverReport
	release         chan struct{}
}

func (q *concurrentDriverQueue) Get() (string, bool) {
	q.mu.Lock()
	q.waiting++
	q.report.PeakGets = max(q.report.PeakGets, q.waiting)
	q.mu.Unlock()
	key, down := q.TypedRateLimitingInterface.Get()
	q.mu.Lock()
	q.waiting--
	if down {
		q.report.StoppedGets++
	}
	q.mu.Unlock()
	return key, down
}

func (q *concurrentDriverQueue) ShutDown() {
	q.mu.Lock()
	q.report.Shutdowns++
	q.report.WaitingAtStop = q.waiting
	q.mu.Unlock()
	q.TypedRateLimitingInterface.ShutDown()
}

func (q *concurrentDriverQueue) record(key, event string) {
	q.mu.Lock()
	q.report.Traces[key] = append(q.report.Traces[key], event)
	q.mu.Unlock()
}

func (q *concurrentDriverQueue) AddRateLimited(key string) {
	q.record(key, "rate")
	q.TypedRateLimitingInterface.AddRateLimited(key)
}

func (q *concurrentDriverQueue) AddAfter(key string, delay time.Duration) {
	q.record(key, fmt.Sprintf("after:%d", delay.Milliseconds()))
	q.TypedRateLimitingInterface.AddAfter(key, delay)
}

func (q *concurrentDriverQueue) Forget(key string) {
	q.record(key, "forget")
	q.TypedRateLimitingInterface.Forget(key)
}

func (q *concurrentDriverQueue) Done(key string) {
	q.record(key, "done")
	q.TypedRateLimitingInterface.Done(key)
}

func (q *concurrentDriverQueue) reconcile(ctx context.Context, key string) (reconcile.Result, error) {
	q.mu.Lock()
	q.runs[key]++
	first := q.runs[key] == 1
	q.active++
	q.report.PeakActive = max(q.report.PeakActive, q.active)
	q.report.Traces[key] = append(q.report.Traces[key], fmt.Sprintf("run:%d", q.NumRequeues(key)))
	q.mu.Unlock()
	defer func() {
		q.mu.Lock()
		q.active--
		q.mu.Unlock()
	}()
	if first {
		switch key {
		case "hold":
			select {
			case <-q.release:
			case <-ctx.Done():
			}
		case "retry":
			return reconcile.Result{}, errors.New("transient")
		case "poll":
			return reconcile.Result{Requeue: true}, nil
		case "after":
			return reconcile.Result{RequeueAfter: 250 * time.Millisecond}, nil
		case "terminal":
			return reconcile.Result{}, reconcile.TerminalError(errors.New("terminal"))
		}
	}
	return reconcile.Result{}, nil
}

func upstreamConcurrentDriver(t *testing.T) (report concurrentDriverReport) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		const name = "offline-concurrent-driver"
		q := &concurrentDriverQueue{
			runs:    make(map[string]int),
			report:  concurrentDriverReport{Traces: make(map[string][]string)},
			release: make(chan struct{}),
		}
		var add func(string)
		limiter := workqueue.NewTypedItemExponentialFailureRateLimiter[string](100*time.Millisecond, time.Second)
		ctl, err := controller.NewTypedUnmanaged(name, controller.TypedOptions[string]{
			SkipNameValidation: new(true), MaxConcurrentReconciles: 2, RateLimiter: limiter,
			NewQueue: func(n string, l workqueue.TypedRateLimiter[string]) workqueue.TypedRateLimitingInterface[string] {
				if n != name || l != limiter || q.TypedRateLimitingInterface != nil {
					t.Error("unexpected queue factory invocation")
				}
				q.TypedRateLimitingInterface = workqueue.NewTypedRateLimitingQueue(l)
				return q
			},
			Reconciler: reconcile.TypedFunc[string](q.reconcile),
		})
		if err != nil {
			t.Fatal(err)
		}
		err = ctl.Watch(source.TypedFunc[string](func(_ context.Context, w workqueue.TypedRateLimitingInterface[string]) error {
			add = w.Add
			return nil
		}))
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- ctl.Start(ctx) }()
		// Advance the virtual clock only after all workers are blocked.
		check := func(waiting int, runs map[string]int) {
			t.Helper()
			synctest.Wait()
			q.mu.Lock()
			defer q.mu.Unlock()
			if q.waiting != waiting || q.active != 2-waiting || !maps.Equal(q.runs, runs) {
				t.Fatalf("waiting=%d active=%d runs=%v; expected %d waiting with runs=%v", q.waiting, q.active, q.runs, waiting, runs)
			}
		}
		check(2, nil)
		if add == nil {
			t.Fatal("missing source")
		}
		add("hold")
		check(1, map[string]int{"hold": 1})
		for _, key := range []string{"hold", "hold", "hold", "retry", "poll", "after", "terminal"} {
			add(key)
		}
		runs := map[string]int{"hold": 1, "retry": 1, "after": 1, "terminal": 1, "poll": 1}
		check(1, runs)
		if q.NumRequeues("retry") != 1 || q.NumRequeues("poll") != 1 || q.NumRequeues("after") != 0 {
			t.Fatal("incorrect rate history while waiting")
		}
		time.Sleep(100 * time.Millisecond)
		runs["retry"], runs["poll"] = 2, 2
		check(1, runs)
		if q.NumRequeues("retry") != 0 || q.NumRequeues("poll") != 0 {
			t.Fatal("successful retries retained rate history")
		}
		time.Sleep(150 * time.Millisecond)
		runs["after"] = 2
		check(1, runs)
		close(q.release)
		runs["hold"] = 2
		check(2, runs)
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		report = q.report
	})
	return report
}

func TestConcurrentDriver(t *testing.T) {
	want := concurrentDriverReport{
		PeakGets: 2, WaitingAtStop: 2, StoppedGets: 2, Shutdowns: 1, PeakActive: 2,
		Traces: map[string][]string{
			"hold":     {"run:0", "forget", "done", "run:0", "forget", "done"},
			"retry":    {"run:0", "rate", "done", "run:1", "forget", "done"},
			"poll":     {"run:0", "rate", "done", "run:1", "forget", "done"},
			"after":    {"run:0", "forget", "after:250", "done", "run:0", "forget", "done"},
			"terminal": {"run:0", "done"},
		},
	}
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			var got concurrentDriverReport
			if binary == "upstream" {
				got = upstreamConcurrentDriver(t)
			} else {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--concurrent-driver")
				cmd.Env = []string{"PATH=", "HOME=" + t.TempDir(), "KUBECONFIG="}
				out, err := cmd.Output()
				if err != nil {
					t.Fatalf("concurrent driver: %v (context: %v)", err, ctx.Err())
				}
				if err := json.Unmarshal(out, &got); err != nil {
					t.Fatal(err)
				}
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("concurrent queue trace: got %+v, want %+v", got, want)
			}
		})
	}
}
