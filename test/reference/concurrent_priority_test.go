package main

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestConcurrentPriorityReceiptAndResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var observed []int32
		policy := Controller{Name: "ranked", Priority: func(*Object) int32 { return 73 },
			Request: func(_ context.Context, req Request, _ *OperatorClient, _ *CacheReader) (reconcile.Result, error) {
				observed = append(observed, req.Priority)
				switch len(observed) {
				case 1:
					return reconcile.Result{}, errors.New("retry")
				case 2:
					return reconcile.Result{Requeue: true, Priority: new(-4)}, nil
				case 3:
					return reconcile.Result{RequeueAfter: time.Second, Priority: new(0)}, nil
				case 4:
					return reconcile.Result{RequeueAfter: time.Second}, nil
				}
				return reconcile.Result{}, nil
			},
		}
		policy.useConcurrentQueue(true)
		opts := RunOptions{Watch: true, Cache: true, PriorityAnnotation: "weight", requestController: "ranked"}
		if err := validateConcurrentQueue(policy, opts, true); err != nil {
			t.Fatal(err)
		}
		q := workQueue{options: opts}
		stop, err := q.installConcurrent(t.Context(), policy.Name, q.concurrentFactory(policy))
		if err != nil {
			t.Fatal(err)
		}
		defer stop()
		obj := readerObject("key", "1", "[]")
		obj.Annotations = map[string]string{"weight": "-2"}
		s := source{Mirror: Mirror{options: opts, controllers: []Controller{policy}, binding: &Binding{resource: readerResource}}}
		q.offerObject(obj, s.priority(&q, obj), false)
		var running sync.Map
		for i, delay := range []time.Duration{0, 5 * time.Millisecond, 10 * time.Millisecond, time.Second, time.Second} {
			synctest.Wait()
			if delay > 0 {
				time.Sleep(delay - time.Nanosecond)
				if q.concurrent.Len() != 0 {
					t.Fatal("early receipt", i)
				}
				time.Sleep(time.Nanosecond)
				synctest.Wait()
			}
			if q.concurrent.Len() != 1 {
				t.Fatal("missing receipt", i)
			}
			key, priority, stopped := q.concurrentGet()
			if stopped || key != client.ObjectKeyFromObject(obj) {
				t.Fatal("bad receipt", i)
			}
			if err := q.concurrentAttempt(t.Context(), s, key, priority, &running); err != nil {
				t.Fatal(err)
			}
		}
		if !slices.Equal(observed, []int32{73, 73, -4, 0, 0}) || q.concurrent.NumRequeues(client.ObjectKeyFromObject(obj)) != 0 {
			t.Fatalf("unexpected attempts %v", observed)
		}
	})
}

func TestConcurrentPrioritySnapshotPromotion(t *testing.T) {
	policy := Controller{}
	policy.useConcurrentQueue(true)
	q := workQueue{snapshots: &snapshotPermits{pending: map[client.ObjectKey]snapshotPermit{}}}
	stop, err := q.installConcurrent(t.Context(), "annotations", q.concurrentFactory(policy))
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	one := readerObject("one", "1", "[]")
	two := readerObject("two", "2", "[]")
	q.offerObject(one, -100, false)
	q.offerObject(two, 0, false)
	a := client.ObjectKeyFromObject(one)
	b := client.ObjectKeyFromObject(two)
	q.raiseSnapshot(a, "stale", 100)
	q.raiseSnapshot(a, one.UID, 0)
	q.raiseSnapshot(a, one.UID, -8)
	for _, want := range []client.ObjectKey{b, a} {
		key, p, closed := q.concurrentGet()
		if closed || key != want || p != 0 {
			t.Fatalf("got %v %v %v, want %v", key, p, closed, want)
		}
		q.snapshots.take(key)
		q.concurrent.Done(key)
	}
	q.raiseSnapshot(a, one.UID, 100)
	q.offerObject(two, 7, true)
	q.raiseSnapshot(b, two.UID, 100)
	if q.concurrent.Len() != 1 {
		t.Fatal("idle key unexpectedly enqueued")
	}
	if key, p, closed := q.concurrentGet(); closed || key != b || p != 7 {
		t.Fatal("live retry promoted by unrelated metadata")
	}
	q.concurrent.Done(b)
}
