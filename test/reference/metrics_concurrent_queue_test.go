package main

import (
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
)

func TestConcurrentQueueMetricTransitions(t *testing.T) {
	observations := func(h queueHistogram) uint64 {
		var n uint64
		for _, count := range h.counts {
			n += count
		}
		return n
	}
	for name, mode := range map[string]ConcurrentQueueMode{"fifo": ConcurrentFIFO, "priority": ConcurrentPriority} {
		t.Run(name, func(t *testing.T) {
			m := newConcurrentMetrics()
			q := builtinQueue[string]("same", mode, &controllerMetrics{queue: m})
			defer q.ShutDown()
			// A second run sharing the name must have independent state.
			other := newConcurrentMetrics()
			peer := builtinQueue[string]("same", mode, &controllerMetrics{queue: other})
			defer peer.ShutDown()
			check := func(adds, retries, depth, gets, done uint64) {
				t.Helper()
				_ = q.Len() // flush priorityqueue's asynchronous offer buffer
				s := m.snapshot()
				if !s.aggregate || s.classes != 1 || s.adds != adds || s.retries != retries || s.depth[0] != int64(depth) ||
					observations(s.wait) != gets || observations(s.work) != done {
					t.Fatalf("unexpected queue samples: %+v", s)
				}
			}
			check(0, 0, 0, 0, 0)
			q.AddAfter("x", time.Hour)
			q.AddAfter("x", 2*time.Hour)
			check(0, 2, 0, 0, 0)
			q.Add("x")
			q.Add("x")
			check(1, 2, 1, 0, 0)
			if key, stop := q.Get(); stop || key != "x" {
				t.Fatal("missing initial receipt")
			}
			check(1, 2, 0, 1, 0)
			q.Add("x")
			q.Add("x")
			if ranked, ok := q.(priorityqueue.PriorityQueue[string]); ok {
				p := 9
				ranked.AddWithOpts(priorityqueue.AddOpts{Priority: &p}, "x")
			}
			check(2, 2, 1, 1, 0)
			q.Done("x")
			check(2, 2, 1, 1, 1)
			if key, stop := q.Get(); stop || key != "x" {
				t.Fatal("missing dirty receipt")
			}
			q.Done("x")
			check(2, 2, 0, 2, 2)
			if s := other.snapshot(); s.adds != 0 || s.retries != 0 || s.depth[0] != 0 {
				t.Fatal("cross-run samples")
			}
		})
	}
}

func TestConcurrentQueueMetricRetirement(t *testing.T) {
	m := newConcurrentMetrics()
	provider := concurrentProvider{m}
	depth := provider.NewDepthMetric("test")
	ages := provider.NewUnfinishedWorkSecondsMetric("test")
	longest := provider.NewLongestRunningProcessorSecondsMetric("test")
	depth.Inc()
	ages.Set(3)
	longest.Set(2)
	provider.NewAddsMetric("test").Inc()
	if s := m.snapshot(); s.depth[0] != 1 || s.unfinished != 3 || s.longest != 2 {
		t.Fatalf("unexpected samples: %+v", s)
	}
	m.retire()
	// An in-flight sampling tick cannot resurrect gauges.
	depth.Dec()
	longest.Set(4)
	ages.Set(5)
	if s := m.snapshot(); s.depth[0] != 0 || s.unfinished != 0 || s.longest != 0 || s.adds != 1 {
		t.Fatalf("unexpected retired samples: %+v", s)
	}
}

func TestConcurrentQueueMetricBufferedFIFOAfterRetirement(t *testing.T) {
	m := newConcurrentMetrics()
	q := builtinQueue[string]("retire", ConcurrentFIFO, &controllerMetrics{queue: m})
	defer q.ShutDown()
	q.Add("x")
	if s := m.snapshot(); s.adds != 1 || s.depth[0] != 1 {
		t.Fatalf("unexpected buffered samples: %+v", s)
	}
	q.ShutDown()
	m.retire()
	frozen := m.snapshot()
	if frozen.adds != 1 || frozen.depth[0] != 0 {
		t.Fatalf("unexpected retired samples: %+v", frozen)
	}
	// The client-go FIFO permits draining a buffered key after shutdown.
	key, stop := q.Get()
	if stop || key != "x" {
		t.Fatal("buffered key lost on shutdown")
	}
	if got := m.snapshot(); got != frozen {
		t.Fatalf("Get changed retired samples: %+v", got)
	}
	q.Done(key)
	if got := m.snapshot(); got != frozen {
		t.Fatalf("Done changed retired samples: %+v", got)
	}
	if _, stop = q.Get(); !stop {
		t.Fatal("expected drained queue to stop")
	}
}
