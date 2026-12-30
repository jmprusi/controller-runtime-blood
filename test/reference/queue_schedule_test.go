package main

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestRankedQueuePromotionAndDelays(t *testing.T) {
	opts, _ := (RunOptions{}).normalized()
	q := workQueue{options: opts}
	key := func(n string) client.ObjectKey { return client.ObjectKey{Name: n} }
	now := time.Unix(100, 0)
	take := func(name string, priority int32) {
		t.Helper()
		if !q.hasReady() {
			t.Fatalf("expected %q eligible", name)
		}
		s := q.popReady()
		if s.key.Name != name || s.priority != priority {
			t.Fatalf("got %s priority %d, want %s %d", s.key, s.priority, name, priority)
		}
		s.running = true
	}
	for _, n := range []string{"a", "b", "c", "d"} {
		q.add(key(n))
	}
	q.addPriority(key("negative"), -10)
	q.addPriority(key("c"), 3)
	q.addPriority(key("d"), 3)
	q.raise(key("idle"), 100)
	q.addPriority(key("c"), 1)
	take("c", 3)
	q.addPriority(key("c"), -5)
	q.raise(key("c"), 8)
	q.addPriority(key("c"), 2)
	if err := q.complete(completion{key: key("c"), err: &APIError{Code: 429}}, now); err != nil {
		t.Fatal(err)
	}
	q.raise(key("c"), 9)
	// Ranking a retry cannot bypass its deadline.
	take("d", 3)
	if err := q.complete(completion{key: key("d"), result: reconcile.Result{RequeueAfter: time.Hour}}, now); err != nil {
		t.Fatal(err)
	}
	q.addPriority(key("d"), 1)
	take("d", 3)
	q.addPriority(key("d"), -2)
	if err := q.complete(completion{key: key("d")}, now); err != nil {
		t.Fatal(err)
	}
	q.promote(now.Add(100 * time.Millisecond))
	take("c", 9)
	take("a", 0)
	take("b", 0)
	take("d", -2)
	take("negative", -10)
	if q.hasReady() || len(q.delayed) != 0 {
		t.Fatal("duplicate key or stale timer retained")
	}
}

func TestDispatchBudget(t *testing.T) {
	opts, err := (RunOptions{ReconcileQPS: 3, ReconcileBurst: 2, PriorityAnnotation: "ops.example/level"}).normalized()
	if err != nil {
		t.Fatal(err)
	}
	q := workQueue{options: opts}
	now := time.Unix(1, 0)
	q.add(client.ObjectKey{Name: "queued"})
	q.dispatched(now)
	if q.earliestStart().After(now) {
		t.Fatal("first token consumed burst capacity")
	}
	q.dispatched(now)
	if q.nextWake().Sub(now) != 333333334*time.Nanosecond {
		t.Fatal("third dispatch did not wait for one token")
	}
	idle := now.Add(time.Hour)
	q.dispatched(idle)
	q.dispatched(idle)
	if q.nextWake().Sub(idle) != 333333334*time.Nanosecond {
		t.Fatal("capacity grew beyond burst during idle time")
	}
	for raw, priority := range map[string]int32{"-2147483648": -2147483648, "2147483647": 2147483647, "2147483648": 0, "-2147483649": 0, "+5": 0, " 8": 0, "-007": -7, "": 0} {
		obj := &Object{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"ops.example/level": raw}}}
		if q.priority(obj) != priority {
			t.Errorf("%q: got %d want %d", raw, q.priority(obj), priority)
		}
	}
}
