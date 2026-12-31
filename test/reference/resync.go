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
	// A partitioned level keeps one deadline per active namespace.
	// Nil entries exclude a disabled namespace from the "*" deadline.
	scopes map[string]*cacheResync
}

// Visit each underlying timer, keeping only the earliest deadline for
// this level. Simultaneous namespace ticks still scan the store once.
func (r *cacheResync) updateTimers(update func(*cacheResync)) {
	if r.scopes == nil {
		update(r)
		return
	}
	r.next = time.Time{}
	for _, scope := range r.scopes {
		if scope == nil {
			continue
		}
		update(scope)
		if r.next.IsZero() || scope.next.Before(r.next) {
			r.next = scope.next
		}
	}
}

func (r *cacheResync) includes(ns string, now time.Time) bool {
	if r == nil || r.scopes == nil {
		return true
	}
	scope, found := r.scopes[ns]
	if !found {
		scope = r.scopes["*"]
	}
	return scope != nil && !now.Before(scope.next)
}

func (r *cacheResync) advance(now time.Time, period time.Duration) {
	r.next = now.Add(period - now.Sub(r.next)%period)
}

// A resync is a local notification. It never writes to the store or touches
// the watch cursor. Normal filtering and priority see the same cached object
// on both sides of the synthetic update.
func (c *ownerChain) resync(ctx context.Context, q *workQueue) {
	c.resyncRoots(ctx, q, nil, time.Time{})
}

func (c *ownerChain) resyncRoots(ctx context.Context, q *workQueue, clock *cacheResync, now time.Time) {
	if len(c.expired) != 0 {
		return
	}
	q.defaultPriority = c.initialPriority()
	defer func() { q.defaultPriority = 0 }()
	for key, obj := range c.store {
		if ctx.Err() != nil {
			return
		}
		if !clock.includes(key.Namespace, now) || !c.accepts(obj) || !c.matches(ObjectEvent{Kind: EventUpdated, Old: obj, New: obj}) {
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
	add := func(level int, period time.Duration) {
		if period != 0 {
			// A registration's explicit clock covers its whole logical
			// source, even if an inherited namespace clock was disabled.
			clocks = append(clocks, cacheResync{level: level, period: period})
			return
		}
		if len(c.stores) == 0 {
			return
		}
		rows := c.options.cachePeriods[c.stores[level].resource]
		if len(rows) == 0 {
			return
		}
		scopes := make(map[string]*cacheResync, len(rows))
		for ns, d := range rows {
			if d == 0 {
				scopes[ns] = nil
			} else {
				scopes[ns] = &cacheResync{period: d}
			}
		}
		clocks = append(clocks, cacheResync{level: level, scopes: scopes})
	}
	for level, store := range c.stores {
		if level > 0 {
			var period time.Duration
			if rule := c.watchFilters[store.resource.kindKey()]; rule != nil {
				period = rule.syncPeriod
			}
			add(level, period)
		}
	}
	// A simultaneous routed tick carries a live UID check, so do it first.
	add(0, c.options.SyncPeriod)
	if len(clocks) == 0 {
		return nil
	}
	return &resyncPlan{chain: c, clocks: clocks}
}

func (p *resyncPlan) start(now time.Time) {
	p.next = time.Time{}
	for i := range p.clocks {
		clock := &p.clocks[i]
		clock.updateTimers(func(timer *cacheResync) {
			timer.next = now.Add(timer.period)
		})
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
		for i := range p.clocks {
			clock := &p.clocks[i]
			if now.Before(clock.next) {
				continue
			}
			if clock.level == 0 {
				p.chain.resyncRoots(ctx, q, clock, now)
			} else if err := p.chain.resyncSecondary(ctx, q, clock, now); err != nil {
				return err
			}
		}
	}
	finished := time.Now()
	p.next = time.Time{}
	for i := range p.clocks {
		clock := &p.clocks[i]
		if !now.Before(clock.next) {
			clock.updateTimers(func(timer *cacheResync) {
				if !now.Before(timer.next) {
					timer.advance(finished, timer.period)
				}
			})
		}
		if p.next.IsZero() || clock.next.Before(p.next) {
			p.next = clock.next
		}
	}
	return nil
}

func (c *ownerChain) resyncSecondary(ctx context.Context, q *workQueue, clock *cacheResync, now time.Time) error {
	level := clock.level
	store := c.stores[level]
	rule := c.watchFilters[store.resource.kindKey()]
	for _, obj := range store.objects {
		if ctx.Err() != nil {
			return nil
		}
		if !clock.includes(obj.Namespace, now) {
			continue
		}
		event := ObjectEvent{Kind: EventUpdated, Old: obj, New: obj}
		if rule != nil && !rule.accepts(event) {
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
