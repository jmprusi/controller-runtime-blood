package main

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type primaryQueueProbe struct {
	workqueue.TypedRateLimitingInterface[client.ObjectKey]
	gets, done, shutdowns, waiting atomic.Int32
}

func (p *primaryQueueProbe) Get() (client.ObjectKey, bool) {
	p.waiting.Add(1)
	defer p.waiting.Add(-1)
	key, stop := p.TypedRateLimitingInterface.Get()
	if !stop {
		p.gets.Add(1)
	}
	return key, stop
}

func (p *primaryQueueProbe) Done(key client.ObjectKey) {
	p.done.Add(1)
	p.TypedRateLimitingInterface.Done(key)
}

func (p *primaryQueueProbe) ShutDown() {
	p.shutdowns.Add(1)
	p.TypedRateLimitingInterface.ShutDown()
}

func TestPrimaryConcurrentActivationAndIdentity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		store, reader, dev, prod := wildcardReaderFixture(t)
		d := newDynamicRegistry(ctx, []sourceKey{{resource: store.resource}}, &atomic.Int64{})
		reader = reader.withDynamic(d, 0)
		b := &Binding{resource: store.resource, operator: &OperatorClient{}, metadataOnly: true}
		q := &primaryQueueProbe{TypedRateLimitingInterface: concurrentRequestFIFO("keys")}
		activate := make(chan struct{})
		logs := make(chan ReconcileLog, 16)
		health := &lifecycle{warming: 1, activation: activate}
		metrics := &controllerMetrics{name: "keys", runtime: &reconcileMetrics{workers: 2}, logger: &reconcileLogger{sink: logs}}
		feed := &subscription{initial: [][]*Object{{dev, prod}}, updates: make(chan informerUpdate, 8), reader: reader}
		devCalls, prodCalls := atomic.Int32{}, atomic.Int32{}
		release := make(chan struct{})
		policy := Controller{Name: "policy", NewConcurrentQueue: func(name string) workqueue.TypedRateLimitingInterface[client.ObjectKey] {
			if name != "keys" {
				t.Errorf("factory called with %q", name)
			}
			return q
		}, Request: func(ctx context.Context, req Request, api *OperatorClient, cache *CacheReader) (reconcile.Result, error) {
			log, ok := ReconcileContextFrom(ctx)
			if !ok || log.Name != req.Name || log.Namespace != req.Resource.Namespace || log.Controller != "keys" ||
				api != b.operator || !req.MetadataOnly || cache == nil || req.Name != "same" {
				t.Errorf("unexpected attempt context %+v, request %+v", log, req)
			}
			switch req.Resource.Namespace {
			case "dev":
				switch devCalls.Add(1) {
				case 1:
					if req.ObservedUID != dev.UID {
						t.Error("missing original UID")
					}
					select {
					case <-release:
					case <-ctx.Done():
					}
				case 2:
					if req.ObservedUID != "same2" {
						t.Error("dirty follow-up retained stale UID")
					}
				case 3:
					if req.ObservedUID != "" {
						t.Error("absent key borrowed old UID")
					}
					<-ctx.Done()
				}
			case "prod":
				prodCalls.Add(1)
				if req.ObservedUID != prod.UID {
					t.Error("wrong namespace")
				}
			default:
				t.Errorf("unexpected key: %+v", req)
			}
			return reconcile.Result{}, nil
		}}
		m := Manager{ShareInformers: true, Options: RunOptions{Cache: true, Watch: true}}
		if err := m.Register("keys", store.resource, policy); err != nil {
			t.Fatal(err)
		}
		r := Mirror{binding: b, reader: reader, health: health, controllers: []Controller{policy}, metrics: metrics,
			options: RunOptions{Watch: true, Cache: true, requestController: "keys"}}
		end := make(chan error, 1)
		go func() { end <- r.runInformers(ctx, []*Binding{b}, 2, &m.controllers[0], feed) }()
		synctest.Wait()
		if q.Len() != 2 || q.waiting.Load() != 0 || q.gets.Load() != 0 || health.readyMask() != 0 {
			t.Fatal("queue consumed before leader activation")
		}
		close(activate)
		synctest.Wait()
		if devCalls.Load() != 1 || prodCalls.Load() != 1 || metrics.active.Load() != 1 || health.readyMask() != 1 {
			t.Fatal("independent namespace keys did not run")
		}
		fresh := readerObject("same", "2", "[]")
		if err := store.change(fresh, false); err != nil {
			t.Fatal(err)
		}
		add := informerUpdate{request: &emittedRequest{key: client.ObjectKeyFromObject(dev)}}
		for range 4 {
			feed.updates <- add
		}
		synctest.Wait()
		if devCalls.Load() != 1 {
			t.Fatal("same key ran concurrently")
		}
		close(release)
		synctest.Wait()
		if devCalls.Load() != 2 || q.waiting.Load() != 2 {
			t.Fatal("missing or duplicate dirty follow-up")
		}
		if err := store.change(fresh, true); err != nil {
			t.Fatal(err)
		}
		feed.updates <- add
		synctest.Wait()
		cancel()
		if err := <-end; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if q.gets.Load() != 4 || q.done.Load() != 4 || q.shutdowns.Load() != 1 || q.waiting.Load() != 0 ||
			metrics.active.Load() != 0 || metrics.success.Load() != 4 || len(logs) != 8 {
			t.Fatal("shutdown lost an attempt, Done, or a worker")
		}
	})
}

func TestPrimaryConcurrentRetryAndTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		driver := &primaryQueueProbe{TypedRateLimitingInterface: concurrentRequestFIFO("keys")}
		key := client.ObjectKey{Namespace: "dev", Name: "task"}
		var calls atomic.Int32
		policy := Controller{Request: func(ctx context.Context, _ Request, _ *OperatorClient, _ *CacheReader) (reconcile.Result, error) {
			switch calls.Add(1) {
			case 1:
				<-ctx.Done()
				return reconcile.Result{}, ctx.Err()
			case 2:
				return reconcile.Result{Requeue: true}, nil
			case 3:
				return reconcile.Result{RequeueAfter: time.Hour}, reconcile.TerminalError(errors.New("terminal"))
			case 4:
				return reconcile.Result{RequeueAfter: 500 * time.Millisecond}, nil
			}
			return reconcile.Result{}, nil
		}}
		metrics := &controllerMetrics{name: "keys", runtime: &reconcileMetrics{workers: 1}}
		opts := RunOptions{Cache: true, Watch: true, requestController: "keys", ReconciliationTimeout: 100 * time.Millisecond}
		s := source{Mirror: Mirror{binding: &Binding{resource: readerResource}, controllers: []Controller{policy}, options: opts}}
		q := workQueue{concurrent: driver, metrics: metrics, options: opts}
		end := make(chan error, 1)
		go func() { end <- q.runConcurrentRequests(ctx, s, 1, nil, nil, driver.ShutDown) }()
		driver.Add(key)
		synctest.Wait()
		for _, delay := range []time.Duration{100 * time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond} {
			time.Sleep(delay)
			synctest.Wait()
		}
		if calls.Load() != 3 || driver.NumRequeues(key) != 2 || metrics.retries.Load() != 1 ||
			metrics.runtime.values.timeouts != 1 || metrics.runtime.values.terminal != 1 || metrics.runtime.values.requeue != 1 {
			t.Fatalf("unexpected accounting: calls=%d, history=%d, metrics=%+v", calls.Load(), driver.NumRequeues(key), metrics.runtime.values)
		}
		driver.Add(key)
		synctest.Wait()
		if driver.NumRequeues(key) != 0 {
			t.Fatal("fixed delay retained rate history")
		}
		time.Sleep(499 * time.Millisecond)
		synctest.Wait()
		if calls.Load() != 4 {
			t.Fatal("early delayed check")
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		cancel()
		if err := <-end; !errors.Is(err, context.Canceled) || calls.Load() != 5 || driver.done.Load() != 5 || driver.shutdowns.Load() != 1 {
			t.Fatal("missed delayed check or shutdown", err)
		}
	})
}

func TestPrimaryConcurrentValidation(t *testing.T) {
	policy := Controller{Name: "policy", Request: readKey(0), NewConcurrentQueue: concurrentRequestFIFO}
	for _, modify := range []func(*Controller){
		func(p *Controller) { p.Request = nil },
		func(p *Controller) { p.Priority = func(*Object) int32 { return 1 } },
		func(p *Controller) { p.NewQueue = BoundedFIFO(4) },
		func(p *Controller) { p.RetryDelay = func(client.ObjectKey, int) time.Duration { return time.Second } },
		func(p *Controller) { p.RateLimiter = workqueue.DefaultTypedControllerRateLimiter[client.ObjectKey]() },
	} {
		m := Manager{}
		bad := policy
		modify(&bad)
		if err := m.Register("keys", readerResource, bad); err == nil || len(m.controllers) != 0 {
			t.Fatal("registered conflicting queue")
		}
	}
	for _, modify := range []func(*RunOptions){
		func(o *RunOptions) { o.Cache = false },
		func(o *RunOptions) { o.Watch = false },
		func(o *RunOptions) { o.SyncPeriod = time.Minute },
		func(o *RunOptions) { o.ReconcileQPS = 10 },
		func(o *RunOptions) { o.MaxAttempts = 3 },
		func(o *RunOptions) { o.RetryBase = 100 * time.Millisecond },
		func(o *RunOptions) { o.RetryMax = time.Minute },
		func(o *RunOptions) { o.RetryFastAttempts = 1 },
		func(o *RunOptions) { o.RetryQPS, o.RetryBurst = 10, 100 },
		func(o *RunOptions) { o.PriorityAnnotation = "weight" },
	} {
		m := Manager{ShareInformers: true, Options: RunOptions{Watch: true, Cache: true}}
		if err := m.Register("keys", readerResource, policy); err != nil {
			t.Fatal(err)
		}
		modify(&m.Options)
		if err := m.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "concurrent queues") {
			t.Fatal("wrong preflight error", err)
		}
	}
}

func TestPrimaryConcurrentQueueRefusal(t *testing.T) {
	var q workQueue
	for _, impl := range []workqueue.TypedRateLimitingInterface[client.ObjectKey]{nil, (*primaryQueueProbe)(nil)} {
		if _, err := q.installConcurrent(t.Context(), "a", func(string) workqueue.TypedRateLimitingInterface[client.ObjectKey] { return impl }); err == nil {
			t.Fatal("accepted nil queue")
		}
	}
	driver := &primaryQueueProbe{TypedRateLimitingInterface: concurrentRequestFIFO("a")}
	driver.Add(client.ObjectKey{Name: "foreign"})
	if _, err := q.installConcurrent(t.Context(), "a", func(string) workqueue.TypedRateLimitingInterface[client.ObjectKey] { return driver }); err == nil || driver.shutdowns.Load() != 1 {
		t.Fatal("accepted nonempty queue or missing cleanup")
	}
	if _, err := q.installConcurrent(t.Context(), "a", func(string) workqueue.TypedRateLimitingInterface[client.ObjectKey] { return driver }); err == nil {
		t.Fatal("accepted stopped queue")
	}
}

func TestPrimaryConcurrentRefusesForeignKeysAndStopsOnSeedFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		binding := &Binding{resource: Resource{"v1", "Pod", "dev+qa"}}
		policy := Controller{Name: "primary", Request: func(context.Context, Request, *OperatorClient, *CacheReader) (reconcile.Result, error) {
			t.Error("attempted to reconcile a key outside the registered scope")
			return reconcile.Result{}, nil
		}}
		mirror := Mirror{binding: binding, controllers: []Controller{policy}, options: RunOptions{Watch: true, Cache: true, requestController: "primary"}}
		driver := &primaryQueueProbe{TypedRateLimitingInterface: concurrentRequestFIFO("primary")}
		q := workQueue{concurrent: driver, options: mirror.options}
		key := client.ObjectKey{Namespace: "prod", Name: "foreign"}
		driver.Add(key)
		if err := q.runConcurrentRequests(t.Context(), source{Mirror: mirror}, 2, nil, nil, driver.ShutDown); err == nil ||
			driver.gets.Load() != 1 || driver.done.Load() != 1 || driver.shutdowns.Load() != 1 {
			t.Fatalf("out-of-scope receipt or shutdown lost: %v", err)
		}

		seed := readerObject("foreign", "1", "[]")
		seed.Namespace = "prod"
		second := &primaryQueueProbe{TypedRateLimitingInterface: concurrentRequestFIFO("primary")}
		policy.NewConcurrentQueue = func(string) workqueue.TypedRateLimitingInterface[client.ObjectKey] { return second }
		entry := registration{name: "primary", policy: policy}
		feed := &subscription{initial: [][]*Object{{seed}}}
		if err := mirror.runInformers(t.Context(), []*Binding{binding}, 2, &entry, feed); err == nil ||
			second.gets.Load() != 0 || second.shutdowns.Load() != 1 {
			t.Fatalf("bad initial cache did not close the unstarted queue: %v", err)
		}
	})
}
