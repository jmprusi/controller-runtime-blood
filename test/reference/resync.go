package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

// The dispatcher owns this deadline alongside per-key delays. A slow sweep
// skips missed ticks, keeping the cadence anchored to initial cache sync.
type cacheResync struct {
	next   time.Time
	level  int
	period time.Duration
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

// WatchSyncPeriod selects one logical static secondary watch on a cached
// controller. All of its namespaces share a local clock. The root period,
// any other consumers of the feed, and the watch cursor are unaffected.
func (m *Manager) WatchSyncPeriod(name, version, kind string, period time.Duration) error {
	if !m.Options.Watch || !m.Options.Cache || period < time.Millisecond || period > 24*time.Hour || period%time.Millisecond != 0 {
		return fmt.Errorf("secondary sync requires a cached watch and 1..86400000 whole milliseconds")
	}
	rule, err := m.secondaryFilter(name, version, kind)
	if err != nil {
		return err
	}
	if rule.syncPeriod != 0 {
		return fmt.Errorf("duplicate watch sync period")
	}
	rule.syncPeriod = period
	return nil
}

func (m *Manager) selectWatchPeriods(specs []string) error {
	for _, spec := range specs {
		parts := strings.Split(spec, ",")
		if len(parts) != 4 {
			return fmt.Errorf("expected --watch-sync-period-ms=CONTROLLER,API_VERSION,KIND,MS")
		}
		n, err := strconv.ParseUint(parts[3], 10, 32)
		if err != nil {
			return fmt.Errorf("invalid watch sync period")
		}
		if err := m.WatchSyncPeriod(parts[0], parts[1], parts[2], time.Duration(n)*time.Millisecond); err != nil {
			return err
		}
	}
	return nil
}

// One dispatcher timer covers all levels. Begin only after activation,
// coalesce missed ticks, and use the cache already owned by this dispatcher.
type resyncPlan struct {
	chain   *ownerChain
	clocks  []cacheResync
	next    time.Time
	ticking bool
}

func (c *ownerChain) resyncPlan() *resyncPlan {
	var clocks []cacheResync
	for level, store := range c.stores {
		if level == 0 {
			continue
		}
		if rule := c.watchFilters[store.resource.kindKey()]; rule != nil && rule.syncPeriod != 0 {
			clocks = append(clocks, cacheResync{level: level, period: rule.syncPeriod})
		}
	}
	// A simultaneous routed tick carries a live UID check, so do it first.
	if c.options.SyncPeriod != 0 {
		clocks = append(clocks, cacheResync{period: c.options.SyncPeriod})
	}
	if len(clocks) == 0 {
		return nil
	}
	return &resyncPlan{chain: c, clocks: clocks}
}

func (p *resyncPlan) start(now time.Time) {
	for i := range p.clocks {
		clock := &p.clocks[i]
		clock.next = now.Add(clock.period)
		if p.next.IsZero() || clock.next.Before(p.next) {
			p.next = clock.next
		}
	}
}

// A default queue's existing work covers this tick. Preserve retry, dirty,
// verification and live-UID state. A concurrent queue sees a normal Add.
func (q *workQueue) coveredTick(key client.ObjectKey, priority int32) bool {
	if q.concurrent != nil || q.resync == nil || !q.resync.ticking || q.keys[key] == nil {
		return false
	}
	q.raise(key, priority)
	return true
}

func (p *resyncPlan) tick(ctx context.Context, q *workQueue, now time.Time) error {
	p.ticking = true
	defer func() { p.ticking = false; q.defaultPriority = 0 }()
	if len(p.chain.expired) == 0 {
		q.defaultPriority = p.chain.initialPriority()
		for _, clock := range p.clocks {
			if now.Before(clock.next) {
				continue
			}
			if clock.level == 0 {
				p.chain.resync(ctx, q)
			} else if err := p.chain.resyncSecondary(ctx, q, clock.level); err != nil {
				return err
			}
		}
	}
	finished := time.Now()
	p.next = time.Time{}
	for i := range p.clocks {
		clock := &p.clocks[i]
		if !now.Before(clock.next) {
			clock.advance(finished, clock.period)
		}
		if p.next.IsZero() || clock.next.Before(p.next) {
			p.next = clock.next
		}
	}
	return nil
}

func (c *ownerChain) resyncSecondary(ctx context.Context, q *workQueue, level int) error {
	store := c.stores[level]
	rule := c.watchFilters[store.resource.kindKey()]
	for _, obj := range store.objects {
		if ctx.Err() != nil {
			return nil
		}
		event := ObjectEvent{Kind: EventUpdated, Old: obj, New: obj}
		if !rule.accepts(event) {
			continue
		}
		if level <= len(c.parents) {
			c.route(q, level, obj)
		} else if err := c.mapChange(q, level, obj, event); err != nil {
			return err
		}
	}
	return nil
}
