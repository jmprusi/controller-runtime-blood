package main

import (
	"cmp"
	"context"
	"maps"
	"slices"
)

const dynamicBatch = 32

// The registry lock protects both the subscription and its pending edge.
// Only a wake travels on the shared channel, so a busy controller cannot
// block another controller or the upstream watch.
type dynamicInbox struct {
	order    []dynamicTrigger
	head     int
	pending  map[dynamicTrigger]int
	notified bool
}

func (b *dynamicInbox) add(t dynamicTrigger) {
	key := t.ticket()
	if i, ok := b.pending[key]; ok {
		queued := &b.order[i]
		if t.slots == nil {
			if queued.slots != nil && (*queued.slots)[""] == 0 {
				(*queued.slots)[""] = t.revision
			}
		} else {
			if queued.slots == nil {
				queued.slots = &slotRevisions{"": queued.revision}
			}
			for name, rev := range *t.slots {
				(*queued.slots)[name] = max(rev, (*queued.slots)[name])
			}
		}
		return
	}
	if b.pending == nil {
		b.pending = make(map[dynamicTrigger]int)
	}
	if t.slots != nil {
		revisions := maps.Clone(*t.slots)
		t.slots = &revisions
	}
	b.pending[key] = len(b.order)
	b.order = append(b.order, t)
}

func (b *dynamicInbox) removeSlot(key dynamicTrigger, slot string) {
	i, ok := b.pending[key]
	if !ok {
		return
	}
	if revisions := b.order[i].slots; revisions != nil {
		delete(*revisions, slot)
		if len(*revisions) > 0 {
			return
		}
	} else if slot != "" {
		return
	}
	b.remove(key)
}

func (b *dynamicInbox) remove(key dynamicTrigger) {
	if i, ok := b.pending[key]; ok {
		delete(b.pending, key)
		b.order[i] = dynamicTrigger{}
		b.compact()
	}
}

// A rebind invalidates its old revision permanently. Amortize removal of
// stale entries without retaining an unbounded history of deleted roots.
func (b *dynamicInbox) compact() {
	if len(b.pending) == 0 {
		clear(b.order)
		b.order = b.order[:0]
		b.head = 0
	} else if len(b.order) > 2*len(b.pending)+dynamicBatch {
		old := b.order
		b.order = old[:0]
		for _, t := range old[b.head:] {
			if t.generation != 0 {
				b.pending[t.ticket()] = len(b.order)
				b.order = append(b.order, t)
			}
		}
		clear(old[len(b.order):])
		b.head = 0
	}
}

func (b *dynamicInbox) notify(updates chan<- informerUpdate) {
	if b.notified || len(b.pending) == 0 {
		return
	}
	select {
	case updates <- informerUpdate{dynamic: true}:
		b.notified = true
	default:
		// A full channel guarantees an ordinary update will be received.
		// Its consumer checks for a missed wake under this same lock.
	}
}

// Each frame is published in wire order. Interleave controller runs in
// small chunks so a single popular selector cannot monopolize delivery.
func (d *dynamicRegistry) fanout(ctx context.Context, subs []*subscription, triggers []dynamicTrigger) bool {
	var groups [64][]dynamicTrigger
	n := 0
	for len(triggers) != 0 {
		end, _ := slices.BinarySearchFunc(triggers, triggers[0].id+1, func(t dynamicTrigger, id int) int {
			return cmp.Compare(t.id, id)
		})
		groups[n], triggers = triggers[:end], triggers[end:]
		n++
	}
	for n != 0 {
		remaining := 0
		for _, group := range groups[:n] {
			if ctx.Err() != nil {
				return false
			}
			id := group[0].id
			count := min(len(group), dynamicBatch)
			d.mu.Lock()
			box := &d.inboxes[id]
			for _, t := range group[:count] {
				if d.validLocked(t) {
					box.add(t)
				}
			}
			box.notify(subs[id].updates)
			d.mu.Unlock()
			if len(group) > count {
				groups[remaining] = group[count:]
				remaining++
			}
		}
		n = remaining
	}
	return ctx.Err() == nil
}

// Remove before queueing work. A later watch event can now wake this root
// again, including while its previous reconciliation is still running.
func (d *dynamicRegistry) drain(id int, updates chan<- informerUpdate, wake bool, out *[dynamicBatch]dynamicTrigger) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	b := &d.inboxes[id]
	if !wake && b.notified {
		return 0
	}
	b.notified = false
	n := 0
	for end := min(len(b.order), b.head+dynamicBatch); b.head < end; b.head++ {
		t := b.order[b.head]
		if t.generation != 0 {
			delete(b.pending, t.ticket())
			if d.validLocked(t) {
				out[n] = t
				n++
			}
		}
	}
	b.compact()
	b.notify(updates)
	return n
}

func (c *ownerChain) drainDynamic(q *workQueue, updates chan<- informerUpdate, wake bool) {
	var batch [dynamicBatch]dynamicTrigger
	n := c.dynamic.drain(c.id, updates, wake, &batch)
	for _, t := range batch[:n] {
		// The live GET checks the UID again before permitting a repair.
		if obj := c.stores[0].Get(t.name); obj != nil && obj.UID != "" && obj.UID == t.uid {
			c.route(q, 0, obj)
		}
	}
}
