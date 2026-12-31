package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestConcurrentQueueResync(t *testing.T) {
	for _, mode := range []string{"requests", "snapshots"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				root := readerObject("seed", "1", "[]")
				store, reader := readerFixture(t, root)
				driver := &primaryQueueProbe{TypedRateLimitingInterface: concurrentRequestFIFO(mode)}
				var notifications, calls atomic.Int32
				policy := Controller{Name: mode, NewConcurrentQueue: func(string) workqueue.TypedRateLimitingInterface[client.ObjectKey] { return driver },
					Filter: func(event ObjectEvent) bool {
						if event.Kind != EventUpdated || event.Old != event.New {
							return false
						}
						if event.New != root {
							t.Error("unexpected synthetic update")
						}
						notifications.Add(1)
						return true
					},
				}
				hold := make(chan struct{})
				invoke := func(ctx context.Context) (reconcile.Result, error) {
					calls.Add(1)
					if calls.Load() == 1 {
						select {
						case <-ctx.Done():
						case <-hold:
						}
					}
					return reconcile.Result{}, nil
				}
				options := RunOptions{Watch: true, Cache: true, SyncPeriod: time.Second}
				if mode == "requests" {
					options.requestController = mode
					policy.Request = func(ctx context.Context, req Request, _ *OperatorClient, _ *CacheReader) (reconcile.Result, error) {
						if req.Name != root.Name || req.Resource != readerResource {
							t.Error("wrong request")
						}
						return invoke(ctx)
					}
				} else {
					policy.Operator = func(ctx context.Context, obj *Object, _ *OperatorClient, _ *CacheReader) (reconcile.Result, error) {
						if obj.UID != root.UID || obj.ResourceVersion != root.ResourceVersion {
							t.Error("stale snapshot")
						}
						return invoke(ctx)
					}
				}
				if err := validateConcurrentQueue(policy, options, true); err != nil {
					t.Fatal(err)
				}
				activation := make(chan struct{})
				health := &lifecycle{warming: 1, activation: activation}
				b := &Binding{resource: readerResource, operator: &OperatorClient{}}
				r := Mirror{binding: b, controllers: []Controller{policy}, reader: reader, health: health, options: options}
				feed := &subscription{initial: [][]*Object{{root}}, updates: make(chan informerUpdate, 8), reader: reader}
				end := make(chan error, 1)
				go func() { end <- r.runInformers(ctx, []*Binding{b}, 2, &registration{name: mode, policy: policy}, feed) }()
				advance := func(d time.Duration) { synctest.Wait(); time.Sleep(d); synctest.Wait() }
				advance(5 * time.Second)
				close(activation)
				advance(time.Second - time.Millisecond)
				if notifications.Load() != 0 || driver.gets.Load() != 0 || calls.Load() != 0 {
					t.Fatal("resynced before first active deadline")
				}
				advance(2100 * time.Millisecond)
				if notifications.Load() != 3 || driver.gets.Load() != 1 || calls.Load() != 1 {
					t.Fatal("failed to hold same key while busy")
				}
				close(hold)
				synctest.Wait()
				if calls.Load() != 2 || driver.done.Load() != 2 {
					t.Fatal("expected one coalesced follow-up")
				}
				feed.updates <- informerUpdate{expired: true}
				advance(3 * time.Second)
				if notifications.Load() != 3 || calls.Load() != 2 {
					t.Fatal("scheduled work during resync gap")
				}
				feed.updates <- informerUpdate{items: []*Object{root}}
				advance(time.Second)
				if notifications.Load() != 4 || calls.Load() != 3 {
					t.Fatal("no local resync after relist")
				}
				if err := store.replace(nil); err != nil {
					t.Fatal(err)
				}
				feed.updates <- informerUpdate{items: []*Object{}}
				advance(3 * time.Second)
				if notifications.Load() != 4 || calls.Load() != 3 {
					t.Fatal("resynced deleted root")
				}
				cancel()
				if err := <-end; !errors.Is(err, context.Canceled) || driver.done.Load() != 3 || driver.shutdowns.Load() != 1 {
					t.Fatalf("unbalanced stop: %v", err)
				}
			})
		})
	}
}
