package main

import (
	"context"
	"time"
)

// The dispatcher owns this deadline alongside per-key delays. A slow sweep
// skips missed ticks, keeping the cadence anchored to initial cache sync.
type cacheResync struct {
	next    time.Time
	enqueue func(context.Context, *workQueue)
}

func (r *cacheResync) advance(now time.Time, period time.Duration) {
	r.next = now.Add(period - now.Sub(r.next)%period)
}

// A resync is a local notification. It never writes to the store or touches
// the watch cursor. Normal filtering and priority see the same cached object
// on both sides of the synthetic update.
func (c *ownerChain) resync(ctx context.Context, q *workQueue) {
	if len(c.expired) != 0 {
		return
	}
	q.defaultPriority = c.initialPriority()
	defer func() { q.defaultPriority = 0 }()
	for key, obj := range c.store {
		if ctx.Err() != nil {
			return
		}
		if !c.accepts(obj) || !c.matches(ObjectEvent{Kind: EventUpdated, Old: obj, New: obj}) {
			continue
		}
		if q.concurrent != nil {
			// A client-go queue accepts an Add for every admitted event.
			// A snapshot offer supersedes an old verification permission.
			q.offerObject(obj, c.priority(q, obj), false)
			continue
		}
		priority := c.priority(q, obj)
		if q.keys[key] != nil {
			// Active or scheduled work satisfies this tick. Preserve retry
			// and verification deadlines and any independent dirty event.
			q.raise(key, priority)
		} else {
			q.addPriority(key, priority)
		}
	}
}
