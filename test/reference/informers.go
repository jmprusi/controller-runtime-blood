package main

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// An ownership tree has a dispatcher and a watch producer per resource.
// The parent table stays local to the dispatcher even on shared streams.
type ownerChain struct {
	watchFilters  map[Resource]*watchFilter
	ownerVersions ownerVersions
	initial       bool
	dynamic       *dynamicRegistry
	source
	stores       []*IndexedStore
	parents      []int
	expired      map[int]bool
	mappings     []FieldMapping
	mappingState []mappingState
}

func (c *ownerChain) matchesParent(child, parent *Object, ref *metav1.OwnerReference) bool {
	return c.ownerVersions.matches(parent, ref) && (parent.Namespace == "" || parent.Namespace == child.Namespace)
}

func (c *ownerChain) route(q *workQueue, level int, obj *Object) {
	// Each level has one declared parent type. Collapse converging paths
	// at every hop so a diamond of references cannot multiply the work.
	frontier := []*Object{obj}
	for level > 0 && len(frontier) != 0 {
		children := c.stores[level]
		level = c.parents[level-1]
		owners := c.stores[level]
		var next []*Object
		seen := map[*Object]bool{}
		for _, child := range frontier {
			for ref := range children.routingOwners(child) {
				parent := owners.Get(owners.resource.key(child.Namespace, ref.Name))
				if c.matchesParent(child, parent, ref) && !seen[parent] {
					seen[parent] = true
					next = append(next, parent)
				}
			}
		}
		frontier = next
	}
	for _, root := range frontier {
		if c.accepts(root) {
			key := client.ObjectKeyFromObject(root)
			priority := c.priority(q, root)
			if q.coveredTick(key, priority) {
				continue
			}
			q.offerObject(root, priority, true)
			if pending := q.keys[key]; pending != nil {
				pending.liveUID = root.UID
			}
		}
	}
}

// A late root should not wake the child's other, already cached owners.
func (c *ownerChain) hasDirectChild(root *Object) bool {
	for i, parent := range c.parents {
		if parent != 0 {
			continue
		}
		children := c.stores[i+1]
		for _, child := range children.owners[root.UID] {
			for ref := range children.routingOwners(child) {
				if c.matchesParent(child, root, ref) {
					return true
				}
			}
		}
	}
	return false
}

func (c *ownerChain) change(q *workQueue, level int, obj *Object, deleted bool) error {
	kind := EventAdded
	if deleted {
		kind = EventDeleted
	} else if c.initial {
		kind = EventInitial
	}
	return c.deliver(q, level, obj, kind)
}

func (c *ownerChain) deliver(q *workQueue, level int, obj *Object, kind ObjectEventKind) error {
	deleted := kind == EventDeleted || kind == EventLost
	if level == 0 && c.store == nil && c.eventFilter() == nil {
		if deleted {
			return c.checkKey(obj)
		}
		return c.observe(q, obj)
	}
	index := c.stores[level]
	if err := index.validate(obj); err != nil {
		return err
	}
	name := index.resource.key(obj.Namespace, obj.Name)
	old := index.Get(name)
	firstMapped := len(c.parents) + 1
	if deleted {
		if old != nil && obj.UID != "" && obj.UID != old.UID {
			return nil
		}
		index.Delete(name)
		if old == nil {
			old = obj
		}
		event := ObjectEvent{Kind: kind, Old: obj, DeleteStateUnknown: kind == EventLost}
		if level > 0 && c.watchFilters != nil && c.suppressed(level, event) {
			return nil
		}
		if level == 0 {
			key := client.ObjectKeyFromObject(obj)
			delete(c.store, key)
			if c.matches(event) && c.options.requestController != "" {
				q.addPriority(key, c.priority(q, old))
			}
			if c.dynamic != nil {
				c.dynamic.forget(c.id, old)
			}
		}
		if level == 0 || level >= firstMapped {
			return c.mapChange(q, level, old, event)
		}
		c.route(q, level, old)
		return nil
	}
	if old != nil && old.ResourceVersion == obj.ResourceVersion {
		return nil
	}
	if err := index.Put(obj); err != nil {
		return err
	}
	if old != nil {
		kind = EventUpdated
	}
	event := ObjectEvent{Kind: kind, Old: old, New: obj}
	if level > 0 && c.watchFilters != nil && c.suppressed(level, event) {
		return nil
	}
	if level == 0 {
		if c.dynamic != nil {
			if old != nil && (old.UID != obj.UID || !c.accepts(obj)) {
				c.dynamic.forget(c.id, old)
			}
			if c.accepts(obj) {
				c.dynamic.observe(c.id, obj)
			}
		}
		admitted, err := c.observeEvent(q, event)
		if err != nil {
			return err
		}
		if !admitted {
			// Keep every join current without turning a suppressed root
			// change into a synthetic notification from an existing child.
			for _, mapping := range c.mappingState {
				if mapping.roots != nil {
					mapping.roots.Put(obj)
				}
			}
			return nil
		}
		// Children can arrive while a parent's selector excludes it, or
		// before the parent watch dispatches an addition. Revisit only
		// matching dependents when the root becomes eligible.
		if firstMapped > 1 && c.accepts(obj) && (!c.accepts(old) || old.UID != obj.UID) && c.hasDirectChild(obj) {
			c.route(q, 0, obj)
		}
		return c.mapChange(q, level, old, event)
	}
	if level >= firstMapped {
		return c.mapChange(q, level, old, event)
	}
	if old != nil {
		c.route(q, level, old)
	}
	c.route(q, level, obj)
	return nil
}

// Replace only the expired level. Diff all pages as one snapshot so a page
// boundary never generates a spurious deletion.
func (c *ownerChain) replace(q *workQueue, level int, items []*Object) error {
	return c.replaceNamespace(q, level, "", items)
}

// A 410 replaces just the expired physical feed. Other namespaces share
// this index and queue and can still be receiving independent events.
func (c *ownerChain) replaceNamespace(q *workQueue, level int, namespace string, items []*Object) error {
	return c.replaceFeed(q, level, namespace, "", items)
}

func (c *ownerChain) replaceFeed(q *workQueue, level int, namespace, excluded string, items []*Object) error {
	accepts := func(ns string) bool {
		return (namespace == "" || namespace == ns) && !excludedNamespace(excluded, ns)
	}
	index := c.stores[level]
	seen := map[string]bool{}
	for _, obj := range items {
		if !accepts(obj.Namespace) {
			return fmt.Errorf("object outside namespace %q during relist", namespace)
		}
		if err := c.change(q, level, obj, false); err != nil {
			return err
		}
		seen[index.resource.key(obj.Namespace, obj.Name)] = true
	}
	for _, name := range slices.Sorted(maps.Keys(index.objects)) {
		if !seen[name] && accepts(index.Get(name).Namespace) {
			if err := c.deliver(q, level, index.Get(name), EventLost); err != nil {
				return err
			}
		}
	}
	return nil
}

type informerUpdate struct {
	version   string // authoritative LIST cursor on a completed replacement
	feed      int
	namespace string
	excluded  string
	request   *emittedRequest
	dynamic   bool
	level     int
	expired   bool
	event     watch.Event
	items     []*Object
	err       error
}

func (b *Binding) informerSelector(level int) string {
	if level == 0 {
		return b.selector
	}
	return ""
}

func (b *Binding) stream(ctx context.Context, level int, version string, emit func(informerUpdate) bool) error {
resume:
	for ctx.Err() == nil {
		var stream watch.Interface
		if b.legacy != nil {
			opts := &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: version, AllowWatchBookmarks: true}}
			var err error
			stream, err = b.legacy.Watch(ctx, &v1.ConfigMapList{}, client.InNamespace(b.resource.Namespace), client.MatchingLabels{enabled: "true"}, opts)
			if err != nil {
				if !apierrors.IsGone(err) && !apierrors.IsResourceExpired(err) {
					return err
				}
				if !emit(informerUpdate{expired: true}) {
					return nil
				}
				items, next, err := b.snapshot(ctx, level)
				if err != nil {
					return err
				}
				if !emit(informerUpdate{items: items, version: next}) {
					return nil
				}
				version = next
				continue
			}
		} else {
			stream = b.watch(ctx, version, b.informerSelector(level))
		}
		for event := range stream.ResultChan() {
			if event.Type == watch.Error {
				stream.Stop()
				err := apierrors.FromObject(event.Object)
				if !apierrors.IsGone(err) && !apierrors.IsResourceExpired(err) {
					return err
				}
				if !emit(informerUpdate{expired: true}) {
					return nil
				}
				items, next, err := b.snapshot(ctx, level)
				if err != nil {
					return err
				}
				if !emit(informerUpdate{items: items, version: next}) {
					return nil
				}
				version = next
				continue resume
			}
			if typed, ok := event.Object.(*v1.ConfigMap); ok {
				event.Object = typedObject(typed)
			}
			obj, ok := event.Object.(*Object)
			if !ok || obj.ResourceVersion == "" {
				stream.Stop()
				return fmt.Errorf("invalid watch object or resourceVersion")
			}
			version = obj.ResourceVersion
			if event.Type != watch.Bookmark && !emit(informerUpdate{event: event}) {
				stream.Stop()
				return nil
			}
		}
		stream.Stop()
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(100 * time.Millisecond):
		}
	}
	return nil
}

func (r Mirror) runInformers(ctx context.Context, bindings []*Binding, workers int, entry *registration, feed *subscription) error {
	c := ownerChain{source: source{Mirror: r, namespace: bindings[0].resource.Namespace}, expired: map[int]bool{}}
	if entry != nil {
		c.parents, c.mappings = entry.parents, entry.mappings
		c.watchFilters = entry.watchFilters
	}
	c.ownerVersions = bindings[0].ownerVersions
	if feed != nil {
		c.dynamic = feed.dynamic
	}
	if r.options.Cache {
		c.store = map[client.ObjectKey]*Object{}
	}
	q := workQueue{metrics: r.metrics, options: r.options}
	var stopConcurrent func()
	if entry != nil && entry.policy.hasConcurrentQueue() {
		var err error
		stopConcurrent, err = q.installConcurrent(ctx, entry.name, q.concurrentFactory(entry.policy))
		if err != nil {
			return err
		}
		defer stopConcurrent()
		if entry.policy.Request == nil {
			q.snapshots = &snapshotPermits{pending: make(map[client.ObjectKey]snapshotPermit)}
		}
	} else if entry != nil && entry.policy.NewQueue != nil {
		if err := q.installDriver(entry.policy.NewQueue, entry.name, entry.resource.Namespace); err != nil {
			return err
		}
		defer q.driver.impl.Shutdown()
	}
	cursors := make([]string, len(bindings))
	for level, b := range bindings {
		store := NewIndexedStore(b.resource)
		store.everyOwner = entry != nil && entry.everyOwner&(1<<level) != 0
		c.stores = append(c.stores, store)
	}
	if err := c.prepareMappings(); err != nil {
		return err
	}
	q.defaultPriority = c.initialPriority()
	c.initial = true
	for level, b := range bindings {
		var items []*Object
		if feed == nil {
			var err error
			items, cursors[level], err = b.snapshot(ctx, level)
			if err != nil {
				return err
			}
		} else {
			items = feed.initial[level]
			feed.initial[level] = nil
		}
		if err := c.replace(&q, level, items); err != nil {
			return err
		}
		if err := q.driverError(); err != nil {
			return err
		}
	}
	c.initial = false
	q.defaultPriority = 0
	q.resync = c.resyncPlan()
	r.health.initialSync(r.id)
	activation := r.health.activationFor(r.id)
	warming := activation != nil
	if r.health != nil && !warming {
		r.health.setReady(r.id, true)
	}
	if feed == nil {
		// With periodic work, a stalled initial worker must not block
		// either watch updates or the first resync of unrelated keys.
		if !warming && q.resync == nil {
			if err := runQueue[struct{}](ctx, &q, c.prepare, workers, nil, nil); err != nil {
				return err
			}
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		var streams sync.WaitGroup
		defer func() { cancel(); streams.Wait() }()
		feed = &subscription{updates: make(chan informerUpdate, 128)}
		for i, b := range bindings {
			streams.Go(func() {
				sink := delivery{level: i, feed: i, updates: feed.updates}
				if err := b.stream(ctx, i, cursors[i], func(u informerUpdate) bool { return sink.send(ctx, u) }); err != nil {
					sink.send(ctx, informerUpdate{err: fmt.Errorf("%s watch: %w", b.resource.Kind, err)})
				}
			})
		}
	}
	handle := func(u informerUpdate) (bool, error) {
		if u.err != nil {
			return false, u.err
		}
		if u.expired {
			c.expired[u.feed] = true
			if r.health != nil {
				r.health.setReady(r.id, false)
			}
		} else if u.event.Object != nil {
			return true, c.change(&q, u.level, u.event.Object.(*Object), u.event.Type == watch.Deleted)
		} else {
			if err := c.replaceFeed(&q, u.level, u.namespace, u.excluded, u.items); err != nil {
				return false, err
			}
			delete(c.expired, u.feed)
			if r.health != nil && !warming {
				r.health.setReady(r.id, len(c.expired) == 0)
			}
		}
		return true, nil
	}
	process := func(u informerUpdate) (bool, error) {
		if request := u.request; request != nil {
			q.addPriority(request.key, request.priority)
			return true, q.driverError()
		}
		if !u.dynamic {
			if keep, err := handle(u); !keep || err != nil {
				return keep, err
			}
		}
		if c.dynamic != nil {
			c.drainDynamic(&q, feed.updates, u.dynamic)
		}
		return true, q.driverError()
	}
	dispatch := func(ctx context.Context) error {
		if warming {
			if err := c.warmup(ctx, activation, feed.updates, process); err != nil {
				return err
			}
			warming = false
			r.health.setReady(r.id, true)
		}
		if q.resync != nil {
			q.resync.start(time.Now())
		}
		if q.concurrent != nil {
			return q.runConcurrentRequests(ctx, c.source, workers, feed.updates, process, stopConcurrent)
		}
		return runQueue(ctx, &q, c.prepare, workers, feed.updates, process)
	}
	if r.options.requestController != "" && r.controllers[0].Source != nil {
		return runRequestSource(ctx, r.options.requestController, bindings[0].resource, feed.updates, feed.reader, r.controllers[0].Source, dispatch)
	}
	return dispatch(ctx)
}

// Consume the normal bounded stream, coalescing directly into the live
// dispatcher queue. At takeover finish already buffered notifications and
// any outstanding relists. A continuous stream cannot starve the workers.
func (c *ownerChain) warmup(ctx context.Context, gate <-chan struct{}, updates <-chan informerUpdate, process func(informerUpdate) (bool, error)) error {
	pending := 0
	for gate != nil || pending > 0 || len(c.expired) != 0 {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-gate:
			gate = nil
			pending = len(updates)
		case u := <-updates:
			if _, err := process(u); err != nil {
				return err
			}
			if pending > 0 {
				pending--
			}
		}
	}
	return context.Cause(ctx)
}
