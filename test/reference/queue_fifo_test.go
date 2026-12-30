package main

import (
	"strconv"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestQueueUniformPromotionKeepsAge(t *testing.T) {
	q := NewTypedQueue[string]()
	now := time.Unix(1, 0)
	take := func(want string) TypedItem[string] {
		t.Helper()
		item, ok := q.Take(now)
		if !ok || item.Key != want {
			t.Fatalf("got %q ok=%v, want %q", item.Key, ok, want)
		}
		return item
	}
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		q.AddPriority(k, -100)
	}
	q.AddPriority("d", -101)
	if q.queue.ranked {
		t.Fatal("uniform negative priorities should stay FIFO")
	}
	first := take("a")
	q.AddPriority("a", -100)
	q.Finish(first)
	// Promote in reverse order after partially draining a homogeneous
	// burst. Both keys keep their age relative to new arrivals.
	q.AddPriority("d", 0)
	q.AddPriority("b", 0)
	q.AddPriority("new", 0)
	for _, k := range []string{"b", "d", "new", "c", "e", "a"} {
		q.Finish(take(k))
	}
	if q.Pending() != 0 || q.queue.ranked || q.queue.ready != nil {
		t.Fatal("drained heap retained ready state")
	}
	q.AddPriority("solo", -100)
	q.AddPriority("solo", 9)
	q.AddPriority("peer", 9)
	q.FinishAfter(take("solo"), now, 10*time.Millisecond)
	q.AddPriority("solo", 7)
	q.AddPriority("later", 9)
	if q.queue.ranked {
		t.Fatal("same-priority requeue should stay FIFO after a mixed burst")
	}
	for _, k := range []string{"peer", "solo", "later"} {
		q.Finish(take(k))
	}
	if q.Pending() != 0 || q.queue.ready != nil {
		t.Fatal("drained FIFO retained ready state")
	}
}

func BenchmarkQueueInitialBurst(b *testing.B) {
	keys := make([]client.ObjectKey, 10_000)
	for i := range keys {
		keys[i] = client.ObjectKey{Namespace: "dev", Name: strconv.Itoa(i)}
	}
	for _, priority := range []int32{0, -100} {
		b.Run(strconv.Itoa(int(priority)), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				q := workQueue{keys: make(map[client.ObjectKey]*keyState, len(keys))}
				for _, key := range keys {
					q.addPriority(key, priority)
				}
				for q.hasReady() {
					q.popReady()
				}
			}
		})
	}
}
