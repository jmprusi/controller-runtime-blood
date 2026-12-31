package main

import (
	"context"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestQueueMetricPriorityCardinality(t *testing.T) {
	var m queueMetrics
	q := workQueue{metrics: &controllerMetrics{queue: &m}}
	for i := 0; i < 80; i++ {
		q.addPriority(client.ObjectKey{Name: string(rune(64 + i))}, int32(i))
	}
	q.addPriority(client.ObjectKey{Name: "early"}, 5)
	q.addPriority(client.ObjectKey{Name: "early"}, 80)
	s := m.snapshot()
	if s.classes != 26 || s.adds != 81 || s.depth[25] != 56 || s.depth[5] != 1 {
		t.Fatalf("incorrect class assignment: %+v", s)
	}
	for q.hasReady() {
		k := q.popReady()
		m.done(k, time.Now())
	}
	if s := m.snapshot(); s.depth != [26]int64{} || s.unfinished != 0 || s.longest != 0 {
		t.Fatalf("underflow or unfinished: %+v", s)
	}
}

func TestQueueMetricTimeline(t *testing.T) {
	var m queueMetrics
	k := keyState{priority: -100}
	start := time.Now().Add(-time.Second)
	m.add(&k, start)
	k.priority = 5
	m.raise(&k)
	m.get(&k, start.Add(10*time.Microsecond))
	s := m.snapshot()
	if s.depth != [26]int64{} || s.adds != 1 || s.wait.counts[4] != 1 || s.unfinished < .99 || s.longest != s.unfinished {
		t.Fatalf("queue timing: %+v", s)
	}
	m.done(&k, start.Add(110*time.Microsecond))
	s = m.snapshot()
	if s.work.counts[5] != 1 || s.unfinished != 0 || s.longest != 0 {
		t.Fatalf("worker timing: %+v", s)
	}
}

func TestQueueMetricAdmissionAndSkip(t *testing.T) {
	var m queueMetrics
	key := client.ObjectKey{Name: "key"}
	q := workQueue{metrics: &controllerMetrics{queue: &m}}
	q.add(key)
	q.add(key)
	k := q.popReady()
	k.running = true
	q.add(key)
	if s := m.snapshot(); s.adds != 1 || s.depth[0] != 0 {
		t.Fatalf("duplicate/in-flight add: %+v", s)
	}
	now := time.Now()
	for _, want := range []uint64{0, 1} {
		if err := q.complete(completion{key: key, result: reconcile.Result{RequeueAfter: time.Second}}, now); err != nil {
			t.Fatal(err)
		}
		if s := m.snapshot(); s.retries != want || s.adds != 2 || s.depth[0] != int64(1-want) {
			t.Fatalf("ready vs delayed: %+v", s)
		}
		if want == 0 {
			q.popReady().running = true
		}
	}
	q.promote(now.Add(time.Second))
	if err := runQueue[struct{}](context.Background(), &q, func(client.ObjectKey, bool, types.UID) attemptFunc { return nil }, 1, nil, nil); err != nil {
		t.Fatal(err)
	}
	if s := m.snapshot(); s.unfinished != 0 || s.depth[0] != 0 || s.adds != 3 {
		t.Fatalf("stale skip: %+v", s)
	}
}
