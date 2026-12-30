package main

import (
	"container/heap"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

// BoundedFIFO admits at most capacity distinct keys, including processors
// and timers. It does not silently discard work under memory pressure.
func BoundedFIFO(capacity int) QueueFactory {
	return func(_, _ string, _ QueuePolicy) ObjectQueue {
		return &boundedFIFO{limit: capacity, entries: map[client.ObjectKey]*fifoEntry{}}
	}
}

type fifoEntry struct {
	key                           client.ObjectKey
	running, dirty, interruptible bool
	due                           time.Time
	index                         int
}
type boundedFIFO struct {
	limit, running int
	entries        map[client.ObjectKey]*fifoEntry
	ready          []*fifoEntry
	waiting        fifoTimers
}
type fifoTimers []*fifoEntry

func (d fifoTimers) Len() int { return len(d) }
func (d fifoTimers) Less(i, j int) bool {
	if !d[i].due.Equal(d[j].due) {
		return d[i].due.Before(d[j].due)
	}
	return d[i].key.String() < d[j].key.String()
}
func (d fifoTimers) Swap(i, j int) { d[i], d[j] = d[j], d[i]; d[i].index = i; d[j].index = j }
func (d *fifoTimers) Push(value any) {
	item := value.(*fifoEntry)
	item.index = len(*d)
	*d = append(*d, item)
}
func (d *fifoTimers) Pop() any {
	i := len(*d) - 1
	item := (*d)[i]
	(*d)[i] = nil
	*d = (*d)[:i]
	item.index = -1
	return item
}
func (f *boundedFIFO) Capacity() int { return f.limit }
func (f *boundedFIFO) Offer(key client.ObjectKey) bool {
	if item := f.entries[key]; item != nil {
		if item.running {
			item.dirty = true
		} else if item.interruptible && item.index >= 0 {
			heap.Remove(&f.waiting, item.index)
			f.ready = append(f.ready, item)
		}
		return true
	}
	if len(f.entries) >= f.limit {
		return false
	}
	item := &fifoEntry{key: key, index: -1}
	f.entries[key] = item
	f.ready = append(f.ready, item)
	return true
}
func (f *boundedFIFO) Take() (client.ObjectKey, bool) {
	if len(f.ready) == 0 {
		return client.ObjectKey{}, false
	}
	item := f.ready[0]
	f.ready[0] = nil
	f.ready = f.ready[1:]
	item.running = true
	f.running++
	return item.key, true
}
func (f *boundedFIFO) Complete(key client.ObjectKey, outcome QueueOutcome, floor time.Time) (time.Time, bool) {
	item := f.entries[key]
	if item == nil || !item.running {
		return time.Time{}, false
	}
	f.running--
	item.running = false
	if outcome == QueueDone || outcome == QueueAfter && item.dirty {
		if item.dirty {
			item.dirty = false
			f.ready = append(f.ready, item)
		} else {
			delete(f.entries, key)
		}
		return time.Time{}, true
	}
	item.dirty = false
	item.interruptible = outcome == QueueAfter
	item.due = floor
	heap.Push(&f.waiting, item)
	return floor, true
}
func (f *boundedFIFO) Promote(now time.Time) (client.ObjectKey, bool) {
	if len(f.waiting) == 0 || f.waiting[0].due.After(now) {
		return client.ObjectKey{}, false
	}
	item := heap.Pop(&f.waiting).(*fifoEntry)
	f.ready = append(f.ready, item)
	return item.key, true
}
func (f *boundedFIFO) Inspect() QueueCounts {
	s := QueueCounts{Ready: len(f.ready), Running: f.running, Delayed: len(f.waiting)}
	if s.Delayed > 0 {
		s.Next = f.waiting[0].due
	}
	return s
}
func (f *boundedFIFO) Shutdown() { *f = boundedFIFO{} }
