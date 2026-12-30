package main

import (
	"container/heap"
	"strconv"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

// One pointer slice doubles as a FIFO while all arrivals have equal
// priority and as a stable heap once priorities diverge.
type readyHeap []*keyState

func (h readyHeap) Len() int { return len(h) }
func (h readyHeap) Less(i, j int) bool {
	if h[i].priority != h[j].priority {
		return h[i].priority > h[j].priority
	}
	return h[i].sequence < h[j].sequence
}
func (h readyHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].readyIndex = i + 1
	h[j].readyIndex = j + 1
}
func (h *readyHeap) Push(x any) {
	s := x.(*keyState)
	*h = append(*h, s)
	s.readyIndex = len(*h)
}
func (h *readyHeap) Pop() any {
	i := len(*h) - 1
	s := (*h)[i]
	(*h)[i] = nil
	*h = (*h)[:i]
	s.readyIndex = 0
	return s
}

func (q *workQueue) priority(obj *Object) int32 {
	if q.options.PriorityAnnotation == "" {
		return q.defaultPriority
	}
	raw := obj.Annotations[q.options.PriorityAnnotation]
	if len(raw) == 0 || raw[0] == '+' {
		return 0
	}
	n, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		return 0
	}
	return int32(n)
}

func (q *workQueue) rankReady() {
	// Before the first unequal push or raise, FIFO order already
	// satisfies the heap invariant. Only that one key needs sifting.
	q.ranked = true
	for i, s := range q.ready {
		s.sequence = uint64(i)
		s.readyIndex = i + 1
	}
	q.sequence = uint64(len(q.ready))
}

func (q *workQueue) raise(key client.ObjectKey, priority int32) {
	if q.driver != nil {
		return
	}
	s := q.keys[key]
	if s == nil {
		return
	}
	if s.running {
		if s.dirty {
			s.followup = max(s.followup, priority)
		}
		return
	}
	if priority <= s.priority {
		return
	}
	s.priority = priority
	if s.index >= 0 {
		return
	} // a raise never bypasses error backoff
	if m := q.queueStats(); m != nil {
		m.raise(s)
	}
	if !q.ranked {
		if len(q.ready) < 2 {
			return
		}
		q.rankReady()
	}
	if s.readyIndex > 0 {
		heap.Fix(&q.ready, s.readyIndex-1)
	}
}

func (q *workQueue) pushReady(s *keyState) {
	if m := q.queueStats(); m != nil {
		m.add(s, time.Now())
	}
	if q.driver != nil {
		return
	}
	if !q.ranked {
		if len(q.ready) == 0 || q.ready[0].priority == s.priority {
			q.ready = append(q.ready, s)
			return
		}
		q.rankReady()
	}
	s.sequence = q.sequence
	q.sequence++
	heap.Push(&q.ready, s)
}
func (q *workQueue) hasReady() bool {
	if d := q.driver; d != nil {
		return !d.broken && len(q.keys) > len(q.delayed)+d.running
	}
	return len(q.ready) > 0
}

func (q *workQueue) popReady() *keyState {
	var s *keyState
	if d := q.driver; d != nil {
		key, ok := d.impl.Take()
		s = q.keys[key]
		if !ok || s == nil || s.running || s.index >= 0 {
			d.broken = true
			return nil
		}
		d.running++
		q.checkDriver()
	} else if q.ranked {
		s = heap.Pop(&q.ready).(*keyState)
	} else {
		s = q.ready[0]
		q.ready[0] = nil
		q.ready = q.ready[1:]
	}
	if len(q.ready) == 0 {
		q.ready = nil
		q.ranked = false
		q.sequence = 0
	}
	if m := q.queueStats(); m != nil {
		m.get(s, time.Now())
	}
	return s
}

// Virtual time implements a token bucket with no goroutines, polling or
// reservations for keys that might be deleted while they are pending.
func (q *workQueue) interval() time.Duration {
	n := time.Duration(q.options.ReconcileQPS)
	return (time.Second + n - 1) / n
}

func (q *workQueue) earliestStart() time.Time {
	if q.options.ReconcileQPS == 0 || q.nextStart.IsZero() {
		return time.Time{}
	}
	return q.nextStart.Add(-time.Duration(max(0, q.options.ReconcileBurst-1)) * q.interval())
}

func (q *workQueue) dispatched(now time.Time) {
	if q.options.ReconcileQPS == 0 {
		return
	}
	if now.After(q.nextStart) {
		q.nextStart = now
	}
	q.nextStart = q.nextStart.Add(q.interval())
}

// A key is actionable only after both its backoff and the dispatch gate.
// Newly arrived higher priorities may still preempt a waiting ready key.
func (q *workQueue) nextWake() time.Time {
	if q.hasReady() {
		return q.earliestStart()
	}
	if len(q.delayed) == 0 {
		return time.Time{}
	}
	at := q.delayed[0].due
	if gate := q.earliestStart(); gate.After(at) {
		return gate
	}
	return at
}
