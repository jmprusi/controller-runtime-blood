package main

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Observe only public queue calls. The underlying client-go queue provides
// all deduplication, delayed delivery and per-item rate limiting.
type concurrentProbe struct {
	workqueue.TypedRateLimitingInterface[string]
	mu                                               sync.Mutex
	trace                                            map[string][]string
	waiting, peak, waitingAtStop, stopped, shutdowns int
}

func newConcurrentProbe() *concurrentProbe {
	limiter := workqueue.NewTypedItemExponentialFailureRateLimiter[string](100*time.Millisecond, time.Second)
	return &concurrentProbe{TypedRateLimitingInterface: workqueue.NewTypedRateLimitingQueue(limiter), trace: map[string][]string{}}
}

func (q *concurrentProbe) record(k, event string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.trace[k] = append(q.trace[k], event)
}

func (q *concurrentProbe) Get() (string, bool) {
	q.mu.Lock()
	q.waiting++
	q.peak = max(q.peak, q.waiting)
	q.mu.Unlock()
	k, stopped := q.TypedRateLimitingInterface.Get()
	q.mu.Lock()
	q.waiting--
	if stopped {
		q.stopped++
	}
	q.mu.Unlock()
	return k, stopped
}

func (q *concurrentProbe) AddRateLimited(k string) {
	q.record(k, "rate")
	q.TypedRateLimitingInterface.AddRateLimited(k)
}

func (q *concurrentProbe) AddAfter(k string, d time.Duration) {
	q.record(k, fmt.Sprintf("after:%d", d.Milliseconds()))
	q.TypedRateLimitingInterface.AddAfter(k, d)
}

func (q *concurrentProbe) Forget(k string) {
	q.record(k, "forget")
	q.TypedRateLimitingInterface.Forget(k)
}

func (q *concurrentProbe) Done(k string) {
	q.record(k, "done")
	q.TypedRateLimitingInterface.Done(k)
}

func (q *concurrentProbe) ShutDown() {
	q.mu.Lock()
	q.waitingAtStop = q.waiting
	q.shutdowns++
	q.mu.Unlock()
	q.TypedRateLimitingInterface.ShutDown()
}

func TestTypedConcurrentQueueTrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		q := newConcurrentProbe()
		input := make(chan TypedEvent[string])
		release := make(chan struct{})
		var mu sync.Mutex
		calls := map[string]int{}
		count := func(key string) int {
			mu.Lock()
			defer mu.Unlock()
			return calls[key]
		}
		var peak, active int
		handler := reconcile.TypedFunc[string](func(ctx context.Context, k string) (reconcile.Result, error) {
			mu.Lock()
			active++
			peak = max(peak, active)
			calls[k]++
			first := calls[k] == 1
			mu.Unlock()
			defer func() { mu.Lock(); active--; mu.Unlock() }()
			q.record(k, fmt.Sprintf("run:%d", q.NumRequeues(k)))
			if first {
				switch k {
				case "hold":
					select {
					case <-release:
					case <-ctx.Done():
					}
				case "retry":
					return reconcile.Result{RequeueAfter: time.Hour}, errors.New("retry")
				case "poll":
					return reconcile.Result{Requeue: true}, nil
				case "after":
					return reconcile.Result{Requeue: true, RequeueAfter: 250 * time.Millisecond}, nil
				case "terminal":
					return reconcile.Result{Requeue: true}, reconcile.TerminalError(errors.New("stop"))
				}
			}
			return reconcile.Result{}, nil
		})
		// A serial scheduler would stall with hold active at MaxPending=1.
		cfg := TypedController{Workers: 2, MaxPending: 1, Retry: RunOptions{MaxAttempts: 1}}
		var report TypedReport
		var err error
		joined := make(chan struct{})
		go func() {
			defer close(joined)
			report, err = RunTypedConcurrent(ctx, cfg, input, q, handler)
		}()
		synctest.Wait()
		if q.waiting != 2 {
			t.Fatalf("waiting before Add: %d", q.waiting)
		}
		input <- TypedEvent[string]{Key: "hold"}
		synctest.Wait()
		for _, k := range []string{"hold", "hold", "hold", "retry", "poll", "after", "terminal"} {
			input <- TypedEvent[string]{Key: k}
		}
		synctest.Wait()
		if count("hold") != 1 || q.NumRequeues("retry") != 1 || q.NumRequeues("poll") != 1 {
			t.Fatal("duplicate processed concurrently or rate history missing", q.trace)
		}
		time.Sleep(249 * time.Millisecond)
		synctest.Wait()
		if count("after") != 1 || count("poll") != 2 || count("retry") != 2 {
			t.Fatal("wrong delivery times", q.trace)
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		close(release)
		synctest.Wait()
		cancel()
		<-joined
		want := map[string][]string{
			"hold":     {"run:0", "forget", "done", "run:0", "forget", "done"},
			"retry":    {"run:0", "rate", "done", "run:1", "forget", "done"},
			"poll":     {"run:0", "rate", "done", "run:1", "forget", "done"},
			"after":    {"run:0", "forget", "after:250", "done", "run:0", "forget", "done"},
			"terminal": {"run:0", "done"},
		}
		if !reflect.DeepEqual(q.trace, want) || q.NumRequeues("retry") != 0 || q.NumRequeues("poll") != 0 {
			t.Fatalf("unexpected queue actions: %v", q.trace)
		}
		if !errors.Is(err, context.Canceled) || report != (TypedReport{Attempts: 9, Successes: 7, Errors: 2, Retries: 1, Terminal: 1}) {
			t.Fatalf("report %+v, error %v", report, err)
		}
		if q.peak != 2 || q.waitingAtStop != 2 || q.shutdowns != 1 || q.stopped != 2 || peak != 2 || active != 0 {
			t.Fatalf("peak Gets %d, waiting at stop %d, shutdowns %d, stopped %d, peak calls %d, active %d", q.peak, q.waitingAtStop, q.shutdowns, q.stopped, peak, active)
		}
	})
}

func TestTypedConcurrentQueueManaged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := Manager{Options: RunOptions{Watch: true, Cache: true}, ShareInformers: true}
		const name = "managed"
		cfg := TypedController{Workers: 2, MaxPending: 1, ReconciliationTimeout: 50 * time.Millisecond}
		client := &OperatorClient{}
		_, reader := readerFixture(t, readerObject("item", "7", "null"))
		project := func(req Request, obj *Object) (TypedEvent[string], bool, error) {
			if obj == nil || req.ObservedUID != obj.UID {
				t.Fatal("projection did not use the current object")
			}
			return TypedEvent[string]{Key: req.Name}, true, nil
		}
		handle := func(ctx context.Context, key string, api *OperatorClient) (reconcile.Result, error) {
			if api != client || key != "item" {
				t.Errorf("wrong callback client or key: %p %q", api, key)
			}
			<-ctx.Done()
			return reconcile.Result{}, ctx.Err()
		}
		var queues []*concurrentProbe
		factory := func(got string) workqueue.TypedRateLimitingInterface[string] {
			if got != name {
				t.Errorf("queue name = %q", got)
			}
			q := newConcurrentProbe()
			queues = append(queues, q)
			return q
		}
		if err := RegisterTypedConcurrent(&m, name, readerResource, cfg, nil, project, handle); err == nil || len(m.controllers) != 0 {
			t.Fatal("invalid registration mutated manager")
		}
		if err := RegisterTypedConcurrent(&m, name, readerResource, cfg, factory, project, handle); err != nil {
			t.Fatal(err)
		}
		if len(queues) != 0 || !m.runnables[0].needsLeader || m.controllers[0].typedWorkers != 2 {
			t.Fatal("eager factory, non-leader runnable, or wrong worker count")
		}
		for run := 0; run < 2; run++ {
			metrics := &controllerMetrics{runtime: &reconcileMetrics{workers: 2}}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx = m.typedInputs[0](context.WithValue(ctx, typedMetricsKey{name}, metrics))
			joined := make(chan error, 1)
			go func() { joined <- m.runnables[0].run(ctx, client) }()
			synctest.Wait()
			if len(queues) != run+1 {
				t.Fatal("missing or duplicate queue factory invocation")
			}
			req := Request{Resource: readerResource, Name: "item"}
			if _, err := m.controllers[0].policy.Request(ctx, req, client, reader); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			// One timeout (50ms) and one rate-limited requeue (100ms).
			time.Sleep(150 * time.Millisecond)
			synctest.Wait()
			if metrics.active.Load() != 1 || metrics.runtime.snapshot().timeouts != 1 {
				t.Fatal("reconciler deadline, retry, or metrics missing")
			}
			cancel()
			if err := <-joined; !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			q := queues[run]
			if q.shutdowns != 1 || q.stopped != 1 || metrics.active.Load() != 0 || metrics.runtime.snapshot().timeouts != 1 ||
				!reflect.DeepEqual(q.trace["item"], []string{"rate", "done", "done"}) {
				t.Fatalf("run %d: unexpected cancellation trace %v, stops %d, blocked %d", run, q.trace, q.shutdowns, q.stopped)
			}
		}
	})
}

func TestTypedConcurrentQueueEarlyStop(t *testing.T) {
	for _, bySource := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			q := newConcurrentProbe()
			input := make(chan TypedEvent[string])
			handler := reconcile.TypedFunc[string](func(context.Context, string) (reconcile.Result, error) {
				t.Error("unexpected reconciliation")
				return reconcile.Result{}, nil
			})
			ctx := context.Background()
			if _, err := RunTypedConcurrent(ctx, TypedController{Workers: 33}, input, q, handler); err == nil || q.ShuttingDown() {
				t.Fatal("invalid controller took ownership of queue")
			}
			done := make(chan error, 1)
			go func() {
				_, err := RunTypedConcurrent(ctx, TypedController{}, input, q, handler)
				done <- err
			}()
			synctest.Wait()
			if bySource {
				close(input)
			} else {
				q.ShutDown()
			}
			if err := <-done; err == nil || errors.Is(err, context.Canceled) || q.shutdowns != 1 || q.stopped != 1 {
				t.Fatalf("early stop: error %v, shutdowns %d, stopped %d", err, q.shutdowns, q.stopped)
			}
		})
	}
}
