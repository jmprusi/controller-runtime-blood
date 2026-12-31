package main

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestDefaultRequeuePriority(t *testing.T) {
	key := client.ObjectKey{Namespace: "dev", Name: "row"}
	now := time.Unix(100, 0)
	for _, keyed := range []bool{false, true} {
		for _, tt := range []struct {
			name   string
			result reconcile.Result
			err    error
			dirty  *int
			want   int32
			delay  time.Duration
		}{
			{"retry", reconcile.Result{Priority: new(-7), RequeueAfter: time.Hour}, &APIError{Code: 429, RetryAfter: time.Second}, nil, -7, time.Second},
			{"poll", reconcile.Result{Priority: new(0), Requeue: true}, nil, nil, 0, time.Millisecond},
			{"after", reconcile.Result{Priority: new(-20), RequeueAfter: 2 * time.Second}, nil, nil, -20, 2 * time.Second},
			{"dirty-retry", reconcile.Result{Priority: new(-8)}, &APIError{Code: 409}, new(23), 23, time.Millisecond},
			{"dirty-poll", reconcile.Result{Priority: new(0), Requeue: true}, nil, new(-5), 0, time.Millisecond},
			{"dirty-after-promote", reconcile.Result{Priority: new(27), RequeueAfter: time.Hour}, nil, new(1), 27, 0},
			{"dirty-after-same", reconcile.Result{Priority: new(-9), RequeueAfter: time.Hour}, nil, new(2), 2, 0},
			{"dirty-after-unset", reconcile.Result{RequeueAfter: time.Hour}, nil, new(-8), -8, 0},
			{"unrequested", reconcile.Result{Priority: new(100)}, nil, new(-5), -5, 0},
			{"unset", reconcile.Result{Requeue: true}, nil, nil, 10, time.Millisecond},
		} {
			kind := "snapshot"
			if keyed {
				kind = "keyed"
			}
			t.Run(kind+"/"+tt.name, func(t *testing.T) {
				opts := RunOptions{Watch: true, RetryBase: time.Millisecond, RetryMax: time.Second, MaxAttempts: 5}
				if keyed {
					opts.requestController = "requests"
				}
				q := workQueue{options: opts}
				q.addPriority(key, 10)
				q.popReady().running = true
				if tt.dirty != nil {
					q.addPriority(key, int32(*tt.dirty))
				}
				if err := q.complete(completion{key: key, priority: 10, result: tt.result, err: tt.err}, now); err != nil {
					t.Fatal(err)
				}
				if tt.delay != 0 {
					q.promote(now.Add(tt.delay - time.Nanosecond))
					if q.hasReady() {
						t.Fatal("overrode delay")
					}
				}
				q.promote(now.Add(tt.delay))
				if !q.hasReady() {
					t.Fatal("missing requeue")
				}
				row := q.popReady()
				if row.priority != tt.want || row.key != key {
					t.Fatalf("got %s priority %d, want %d", row.key, row.priority, tt.want)
				}
				if tt.err != nil && (row.failures != 1 || row.limited != 1) {
					t.Fatalf("lost error history: %#v", row)
				}
			})
		}
	}
}

func TestConcurrentPrioritySnapshotResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj := readerObject("row", "1", "[]")
		_, reader := readerFixture(t, obj)
		key := client.ObjectKeyFromObject(obj)
		for _, tc := range []struct {
			rank  int
			err   error
			delay time.Duration
			poll  bool
		}{
			{-22, apierrors.NewTooManyRequests("retry", 0), 0, false},
			{0, nil, time.Second, false},
			{17, nil, 0, true},
		} {
			policy := Controller{Operator: func(context.Context, *Object, *OperatorClient, *CacheReader) (reconcile.Result, error) {
				return reconcile.Result{Priority: &tc.rank, RequeueAfter: tc.delay, Requeue: tc.poll}, tc.err
			}}
			policy.useConcurrentQueue(true)
			q := workQueue{snapshots: &snapshotPermits{pending: make(map[client.ObjectKey]snapshotPermit)}}
			stop, err := q.installConcurrent(t.Context(), "objects", q.concurrentFactory(policy))
			if err != nil {
				t.Fatal(err)
			}
			defer stop()
			s := source{Mirror: Mirror{binding: &Binding{resource: readerResource, operator: &OperatorClient{}}, reader: reader, controllers: []Controller{policy}}}
			q.offerObject(obj, 83, false)
			first, p, closed := q.concurrentGet()
			if closed || first != key || p != 83 {
				t.Fatal("first receipt")
			}
			if err := q.snapshotAttempt(t.Context(), s, key, int32(p)); err != nil {
				t.Fatal(err)
			}
			q.concurrent.Done(key)
			synctest.Wait()
			time.Sleep(max(tc.delay, 5*time.Millisecond))
			synctest.Wait()
			if q.concurrent.Len() != 1 {
				t.Fatal("missing retry")
			}
			item, rank, closed := q.concurrentGet()
			q.concurrent.Done(item)
			if closed || item != key || rank != tc.rank {
				t.Fatalf("got %v %d, want %v %d", item, rank, key, tc.rank)
			}
		}
	})
}

func TestRequeuePriorityScope(t *testing.T) {
	now := time.Unix(100, 0)
	key := client.ObjectKey{Namespace: "dev", Name: "row"}
	t.Run("unranked object driver", func(t *testing.T) {
		q := workQueue{}
		if err := q.installDriver(BoundedFIFO(4), "work", "dev"); err != nil {
			t.Fatal(err)
		}
		defer q.driver.impl.Shutdown()
		q.addPriority(key, 100)
		q.popReady().running = true
		if err := q.complete(completion{key: key, result: reconcile.Result{RequeueAfter: time.Second, Priority: new(-42)}}, now); err != nil {
			t.Fatal(err)
		}
		q.promote(now.Add(time.Second))
		if s := q.popReady(); s == nil || s.priority != 0 {
			t.Fatal("unranked driver received priority")
		}
	})
	t.Run("unranked concurrent driver", func(t *testing.T) {
		q := workQueue{concurrent: concurrentRequestFIFO("work")}
		defer q.concurrent.ShutDown()
		rank, err := q.requeuePriority(&completion{err: &APIError{Code: 409}, result: reconcile.Result{Priority: new(49)}})
		if rank != 0 || err != nil {
			t.Fatal("unranked driver received priority")
		}
	})
	t.Run("exhausted", func(t *testing.T) {
		q := workQueue{options: RunOptions{Watch: true, MaxAttempts: 1, IsolateErrors: true}}
		q.addPriority(key, 22)
		q.popReady().running = true
		q.addPriority(key, -3)
		if err := q.complete(completion{key: key, err: &APIError{Code: 429}, result: reconcile.Result{Priority: new(80)}}, now); err != nil {
			t.Fatal(err)
		}
		if s := q.popReady(); s == nil || s.priority != -3 || s.failures != 0 {
			t.Fatal("exhausted request changed fresh notification")
		}
	})
}
