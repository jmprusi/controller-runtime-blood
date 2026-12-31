package main

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestConcurrentSnapshotsBusyReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		store, reader, dev, prod := wildcardReaderFixture(t)
		driver := &primaryQueueProbe{TypedRateLimitingInterface: concurrentRequestFIFO("objects")}
		started := make(chan string, 5)
		release := make(chan struct{})
		policy := Controller{Name: "objects", NewConcurrentQueue: func(string) workqueue.TypedRateLimitingInterface[client.ObjectKey] { return driver },
			Operator: func(ctx context.Context, obj *Object, _ *OperatorClient, _ *CacheReader) (reconcile.Result, error) {
				started <- obj.Namespace + "/" + obj.ResourceVersion
				if obj.Namespace == "dev" {
					if obj.UID == dev.UID {
						select {
						case <-ctx.Done():
						case <-release:
						}
						return reconcile.Result{}, apierrors.NewTooManyRequests("retry", 0)
					}
					<-ctx.Done()
				}
				return reconcile.Result{}, nil
			},
		}
		m := Manager{ShareInformers: true, Options: RunOptions{Watch: true, Cache: true}}
		if err := m.Register("objects", store.resource, policy); err != nil {
			t.Fatal(err)
		}
		activation := make(chan struct{})
		health := &lifecycle{warming: 1, activation: activation}
		b := &Binding{resource: store.resource, operator: &OperatorClient{}}
		r := Mirror{binding: b, controllers: []Controller{policy}, reader: reader, health: health, options: m.Options}
		feed := &subscription{initial: [][]*Object{{dev, prod}}, updates: make(chan informerUpdate, 8), reader: reader}
		end := make(chan error, 1)
		go func() { end <- r.runInformers(ctx, []*Binding{b}, 2, &m.controllers[0], feed) }()
		synctest.Wait()
		if driver.Len() != 2 || driver.gets.Load() != 0 {
			t.Fatal("workers started before activation")
		}
		close(activation)
		synctest.Wait()
		if len(started) != 2 || <-started == <-started || driver.done.Load() != 1 {
			t.Fatal("independent namespace keys did not run")
		}
		update := func(obj *Object, kind watch.EventType) {
			if err := store.change(obj, kind == watch.Deleted); err != nil {
				t.Fatal(err)
			}
			feed.updates <- informerUpdate{event: watch.Event{Type: kind, Object: obj}}
		}
		update(dev, watch.Deleted)
		replacement := readerObject("same", "2", "[]")
		update(replacement, watch.Added)
		fresh := readerObject("same", "3", "[]")
		fresh.UID = replacement.UID
		update(fresh, watch.Modified)
		update(dev, watch.Deleted) // stray tombstone for the old incarnation
		synctest.Wait()
		if len(started) != 0 {
			t.Fatal("same key ran concurrently")
		}
		close(release)
		synctest.Wait()
		if len(started) != 1 || <-started != "dev/3" || driver.NumRequeues(client.ObjectKeyFromObject(dev)) != 0 {
			t.Fatal("dirty replacement lost, stale or charged a retry")
		}
		cancel()
		if err := <-end; !errors.Is(err, context.Canceled) || driver.gets.Load() != 3 || driver.done.Load() != 3 || driver.shutdowns.Load() != 1 {
			t.Fatal("unbalanced stop", err)
		}
	})
}

func TestConcurrentSnapshotsTimerAndAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj := readerObject("row", "1", "[]")
		store, reader := readerFixture(t, obj)
		driver := &primaryQueueProbe{TypedRateLimitingInterface: concurrentRequestFIFO("objects")}
		defer driver.ShutDown()
		q := workQueue{concurrent: driver, snapshots: &snapshotPermits{pending: make(map[client.ObjectKey]snapshotPermit)}}
		var seen []string
		policy := Controller{Operator: func(ctx context.Context, obj *Object, _ *OperatorClient, _ *CacheReader) (reconcile.Result, error) {
			seen = append(seen, obj.ResourceVersion)
			return reconcile.Result{RequeueAfter: time.Second}, nil
		}}
		s := source{Mirror: Mirror{binding: &Binding{resource: readerResource, operator: &OperatorClient{}}, reader: reader, controllers: []Controller{policy}}}
		key := client.ObjectKeyFromObject(obj)
		wake := func() {
			t.Helper()
			synctest.Wait()
			if driver.Len() != 1 {
				t.Fatal("expected a single wakeup")
			}
			item, stop := driver.Get()
			if stop || item != key {
				t.Fatal("unexpected key")
			}
			if err := q.snapshotAttempt(t.Context(), s, item, 0); err != nil {
				t.Fatal(err)
			}
			driver.Done(item)
		}
		q.offerObject(obj, 0, false)
		latest := readerObject("row", "2", "[]")
		latest.UID = obj.UID
		if err := store.change(latest, false); err != nil {
			t.Fatal(err)
		}
		wake() // Silent same-UID refresh must still reach a pending worker.
		time.Sleep(500 * time.Millisecond)
		replacement := readerObject("row", "3", "[]")
		if err := store.change(replacement, false); err != nil {
			t.Fatal(err)
		}
		q.offerObject(replacement, 0, false)
		wake()
		time.Sleep(500 * time.Millisecond)
		wake() // Stale deadline cannot trigger the later verification early.
		if err := store.change(replacement, true); err != nil {
			t.Fatal(err)
		}
		time.Sleep(500 * time.Millisecond)
		wake() // No GET after deletion.
		driver.Add(key)
		wake() // An unsolicited Get does not grant permission to reconcile.
		q.offerObject(obj, 0, false)
		if err := store.change(replacement, false); err != nil {
			t.Fatal(err)
		}
		wake() // A filtered replacement was never admitted.
		if len(seen) != 2 || seen[0] != "2" || seen[1] != "3" || len(q.snapshots.pending) != 0 || driver.gets.Load() != driver.done.Load() {
			t.Fatalf("unexpected reconciliations or stale permissions: %v", seen)
		}
	})
}

func TestConcurrentSnapshotsRequireUID(t *testing.T) {
	driver := &primaryQueueProbe{TypedRateLimitingInterface: concurrentRequestFIFO("objects")}
	policy := Controller{Name: "objects", NewConcurrentQueue: func(string) workqueue.TypedRateLimitingInterface[client.ObjectKey] { return driver },
		Operator: func(context.Context, *Object, *OperatorClient, *CacheReader) (reconcile.Result, error) {
			t.Error("dispatched an unguarded object")
			return reconcile.Result{}, nil
		},
	}
	seed := readerObject("unguarded", "1", "[]")
	seed.UID = ""
	b := &Binding{resource: readerResource, operator: &OperatorClient{}}
	r := Mirror{binding: b, controllers: []Controller{policy}, options: RunOptions{Watch: true, Cache: true}}
	feed := &subscription{initial: [][]*Object{{seed}}}
	err := r.runInformers(t.Context(), []*Binding{b}, 2, &registration{name: "objects", policy: policy}, feed)
	if err == nil || err.Error() != "concurrent snapshot requires a UID" || driver.gets.Load() != 0 || driver.shutdowns.Load() != 1 {
		t.Fatalf("unexpected startup: %v", err)
	}
}
