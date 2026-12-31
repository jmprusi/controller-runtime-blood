package main

import (
	"bytes"
	"fmt"
	"maps"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
)

// Each real upstream queue keeps its labels for the life of the test
// process, including go test -count runs. Never clear another test's data.
var priorityFixtureID atomic.Uint64

func priorityFixtureName() string {
	return fmt.Sprintf("reference-priority-%d", priorityFixtureID.Add(1))
}

func TestConcurrentQueueMetricPriorityClaim(t *testing.T) {
	const bare = "--concurrent-queue-metrics"
	const ranked = bare + "=priority"
	for _, args := range [][]string{{bare + "="}, {bare + "=aggregate"}, {bare + "=Priority"}, {ranked, bare}, {bare, ranked}, {ranked, ranked}} {
		if _, err := managerFlags(&Manager{}, args); err == nil {
			t.Fatalf("accepted %q", args)
		}
	}
	var m Manager
	if _, err := managerFlags(&m, []string{ranked}); err != nil {
		t.Fatal(err)
	}
	var used atomic.Bool
	name := priorityFixtureName()
	m.controllers = []registration{{name: name, policy: Controller{BuiltinConcurrent: ConcurrentFIFO}}}
	m.MetricsBindAddress = "127.0.0.1:0"
	if err := m.claimPriorityMetrics(&used); err == nil || used.Load() {
		t.Fatal("FIFO-only manager accepted a priority claim")
	}
	m.controllers[0].builtinTypedQueue = ConcurrentPriority
	m.MetricsBindAddress = "0"
	if err := m.claimPriorityMetrics(&used); err == nil || used.Load() {
		t.Fatal("claim without a metrics listener")
	}
	m.MetricsBindAddress = "127.0.0.1:0"
	if err := m.claimPriorityMetrics(&used); err != nil {
		t.Fatal(err)
	}
	m.controllers[0].name = priorityFixtureName()
	if err := m.claimPriorityMetrics(&used); err == nil {
		t.Fatal("second manager claimed the registry with a different name")
	}
	stale := priorityqueue.New[string](name + "/typed")
	stale.ShutDown()
	m.controllers[0].name = name
	if err := m.claimPriorityMetrics(&atomic.Bool{}); err == nil {
		t.Fatal("existing typed-stage metrics accepted")
	}
	var ordinary Manager
	if _, err := managerFlags(&ordinary, []string{bare}); err != nil || ordinary.priorityQueueMetrics ||
		!ordinary.concurrentMeter(name+"/typed", ConcurrentPriority).snapshot().aggregate {
		t.Fatal("plain option did not select the isolated aggregate provider")
	}
}

func TestConcurrentQueueMetricPriorityTransitions(t *testing.T) {
	first, second := priorityFixtureName(), priorityFixtureName()
	m := Manager{MetricsBindAddress: "127.0.0.1:0", controllers: []registration{
		{name: first, policy: Controller{BuiltinConcurrent: ConcurrentPriority}},
		{name: second, policy: Controller{BuiltinConcurrent: ConcurrentFIFO}, builtinTypedQueue: ConcurrentPriority},
	}}
	if err := m.concurrentMetricsFlag("--concurrent-queue-metrics=priority"); err != nil {
		t.Fatal(err)
	}
	if err := m.claimPriorityMetrics(&atomic.Bool{}); err != nil {
		t.Fatal(err)
	}
	l := lifecycle{typedStages: 1, controllers: []controllerMetrics{
		{name: first, queue: m.concurrentMeter(first, ConcurrentPriority)},
		{name: second, queue: m.concurrentMeter(second, ConcurrentFIFO)},
		{name: second + "/typed", queue: m.concurrentMeter(second+"/typed", ConcurrentPriority)},
	}}
	fifo := builtinQueue[string](second, ConcurrentFIFO, &l.controllers[1])
	defer fifo.ShutDown()
	fifo.Add("x")
	typed := builtinQueue[string](second+"/typed", ConcurrentPriority, &l.controllers[2])
	defer typed.ShutDown()
	typed.Add("x")
	if typed.Len() != 1 {
		t.Fatal("missing typed queue item")
	}
	driver := &l.controllers[0]
	q := builtinQueue[string](first, ConcurrentPriority, driver).(priorityqueue.PriorityQueue[string])
	defer func() {
		if !q.ShuttingDown() {
			q.ShutDown()
		}
	}()
	offer := func(key string, rank int, after time.Duration) {
		q.AddWithOpts(priorityqueue.AddOpts{Priority: &rank, After: after}, key)
	}
	count := func(h queueHistogram) uint64 {
		var n uint64
		for _, x := range h.counts {
			n += x
		}
		return n
	}
	check := func(want map[int32]int64, adds, retries, taken, done uint64) queueSnapshot {
		t.Helper()
		_ = q.Len() // flush public queue's asynchronous add buffer
		s := driver.queue.snapshot()
		got := make(map[int32]int64)
		for i := 0; i < s.classes; i++ {
			got[s.priorities[i]] = s.depth[i]
		}
		if s.aggregate || !maps.Equal(got, want) || s.adds != adds || s.retries != retries ||
			count(s.wait) != taken || count(s.work) != done {
			t.Fatalf("depth %v want %v, samples %+v", got, want, s)
		}
		return s
	}
	take := func(key string, rank int) {
		t.Helper()
		if got, priority, stop := q.GetWithPriority(); stop || got != key || priority != rank {
			t.Fatalf("got %q at %d, stopped %t", got, priority, stop)
		}
	}
	check(nil, 0, 0, 0, 0)
	offer("x", -100, 0)
	offer("peer", -100, 0)
	check(map[int32]int64{-100: 2}, 2, 0, 0, 0)
	offer("x", 0, 0)
	offer("x", -5, 0)
	check(map[int32]int64{-100: 1, 0: 1}, 2, 0, 0, 0)
	take("x", 0)
	offer("x", 1, 0)
	offer("x", 7, 0)
	offer("peer", 4, 0)
	offer("later", 10, time.Hour)
	check(map[int32]int64{-100: 0, 0: 0, 1: 0, 7: 1, 4: 1}, 3, 1, 1, 0)
	// The pinned driver samples active work every 500 ms.
	deadline := time.Now().Add(5 * time.Second)
	for {
		current := driver.queue.snapshot()
		if current.longest > 0 && current.longest == current.unfinished {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no active-work sample: %+v", current)
		}
		time.Sleep(10 * time.Millisecond)
	}
	q.Done("x")
	take("x", 7)
	q.Done("x")
	offer("later", 8, time.Millisecond)
	deadline = time.Now().Add(5 * time.Second)
	for q.Len() != 2 {
		if time.Now().After(deadline) {
			t.Fatal("delayed item did not mature")
		}
		time.Sleep(time.Millisecond)
	}
	take("later", 10)
	q.Done("later")
	before := check(map[int32]int64{-100: 0, 0: 0, 1: 0, 7: 0, 4: 1, 10: 0}, 4, 2, 3, 3)
	if before.work.sum <= 0 || before.wait.sum <= 0 {
		t.Fatal("missing duration sums")
	}
	var out bytes.Buffer
	if err := l.metrics(&out); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{{first, "4"}, {second, ""}, {second + "/typed", "0"}} {
		want := fmt.Sprintf("workqueue_depth{controller=%q,name=%q,priority=%q} 1\n", pair[0], pair[0], pair[1])
		if !strings.Contains(out.String(), want) {
			t.Fatalf("missing mixed queue sample %q", want)
		}
	}
	q.ShutDown()
	driver.queue.retire()
	clear(before.depth[:])
	before.unfinished, before.longest = 0, 0
	if got := driver.queue.snapshot(); got != before {
		t.Fatalf("retirement changed completed samples: %+v, want %+v", got, before)
	}
	if l.controllers[1].queue.snapshot().depth[0] != 1 || l.controllers[2].queue.snapshot().depth[0] != 1 {
		t.Fatal("retirement cleared a different queue")
	}
}

func TestConcurrentQueueMetricPriorityOverflow(t *testing.T) {
	name := priorityFixtureName()
	m := Manager{priorityQueueMetrics: true}
	meter := m.concurrentMeter(name, ConcurrentPriority)
	q := builtinQueue[int](name, ConcurrentPriority, &controllerMetrics{queue: meter}).(priorityqueue.PriorityQueue[int])
	defer q.ShutDown()
	for i := range prioritySeries + 2 {
		q.AddWithOpts(priorityqueue.AddOpts{Priority: &i}, i)
	}
	if q.Len() != prioritySeries+2 {
		t.Fatal("missing offers")
	}
	if s := meter.snapshot(); s.classes != prioritySeries+1 || s.depth[prioritySeries] != 2 {
		t.Fatalf("unbounded labels or incorrect overflow: %+v", s)
	}
	for i := prioritySeries + 1; i >= 0; i-- {
		key, priority, stop := q.GetWithPriority()
		if stop || key != i || priority != i {
			t.Fatal("wrong overflow receipt")
		}
		q.Done(key)
	}
	// In the pinned driver every decrement after the overflow goes to
	// that label, including those for the initial 25 distinct classes.
	s := meter.snapshot()
	if s.depth[prioritySeries] != -prioritySeries {
		t.Fatalf("expected signed upstream overflow: %+v", s)
	}
	for _, depth := range s.depth[:prioritySeries] {
		if depth != 1 {
			t.Fatalf("unexpected original class depth: %+v", s)
		}
	}
}

func TestConcurrentQueueMetricPriorityReadBarrier(t *testing.T) {
	// Reproduce a Gather that saw the second add but read the new
	// rank's gauge just before it was incremented.
	partial := queueSnapshot{adds: 2, classes: 2}
	partial.priorities[0], partial.priorities[1] = 30, -4
	partial.wait.counts[0] = 1
	ready := partial
	ready.depth[1] = 1
	promoting := ready
	promoting.depth[1] = 0
	promoting.classes = 3
	promoting.priorities[2] = 10
	promoted := promoting
	promoted.depth[2] = 1
	tornCheckout := promoted
	tornCheckout.wait.counts[1] = 1
	const key = "test/typed"
	for _, tc := range []struct {
		name   string
		series []queueSnapshot
		want   queueSnapshot
	}{
		{"add", []queueSnapshot{partial, ready, ready}, ready},
		{"raise", []queueSnapshot{ready, promoting, promoted, promoted}, promoted},
		{"checkout", []queueSnapshot{tornCheckout, promoted, promoted}, promoted},
		{"changing", []queueSnapshot{ready, promoted, partial, promoted}, promoted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := 0
			got := prioritySamples{key: nil}
			if err := got.stableGather(func(sample prioritySamples) error {
				if reads == len(tc.series) {
					t.Fatal("unexpected extra gather")
				}
				sample[key] = &tc.series[reads]
				reads++
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if reads != len(tc.series) || got[key] == nil || *got[key] != tc.want {
				t.Fatalf("read count %d, sample %+v, want %+v", reads, got[key], tc.want)
			}
		})
	}
	// A continuously torn source must neither spin nor invent a row.
	m := &queueMetrics{registryName: key}
	m.snapshotFrom(&ready)
	reads := 0
	got := prioritySamples{key: nil}
	if err := got.stableGather(func(sample prioritySamples) error {
		reads++
		sample[key] = &partial
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if reads != maxPriorityGathers || got[key] != nil || m.snapshotFrom(got[key]) != ready {
		t.Fatal("unstable gather replaced the last coherent observation")
	}
}

func TestConcurrentQueueMetricPriorityProjectionOrder(t *testing.T) {
	projection := newConcurrentMetrics()
	// Simulate the projector finishing its current item while the
	// downstream queue is flushing, before registration metrics render.
	downstream := &queueMetrics{registryName: priorityFixtureName()}
	downstream.priorityLen = func() int {
		concurrentProvider{projection}.NewAddsMetric("projection").Inc()
		return 0
	}
	l := lifecycle{controllers: []controllerMetrics{{queue: projection}, {queue: downstream}}}
	got, err := l.queueSnapshots()
	if err != nil {
		t.Fatal(err)
	}
	if got[0].adds != 0 || projection.snapshot().adds != 1 {
		t.Fatal("captured projection after downstream queue flush")
	}
}
