package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"k8s.io/apimachinery/pkg/watch"
)

// Source identity includes the credentials used for discovery and transport.
// A filtered root never shares a watch with an unfiltered secondary.
type sourceKey struct {
	subjectIdentity                                       [32]byte
	proxyIdentity                                         [32]byte
	clientIdentity                                        [32]byte
	clientSource                                          identitySource
	http2                                                 bool
	metadataOnly, stripManagedFields, noBookmarks         bool
	transform                                             *cacheTransform
	endpoint, serverName, proxy, caFile, tokenFile, token string
	caIdentity                                            [32]byte
	resource                                              Resource
	selector, fieldSelector, collection, excluded         string
	listPageSize                                          int
}

func (m Manager) keyFor(b *Binding, level int) sourceKey {
	return sourceKey{
		subjectIdentity: b.api.subjectIdentity,
		clientIdentity:  b.api.clientIdentity,
		proxyIdentity:   b.api.proxyIdentity,
		clientSource:    b.api.clientSource,
		http2:           b.api.http2,
		metadataOnly:    b.metadataOnly, stripManagedFields: b.stripManagedFields, noBookmarks: b.noBookmarks,
		transform: b.transform,
		endpoint:  b.api.base, serverName: b.api.serverName, proxy: b.api.proxy, caFile: b.api.caFile, tokenFile: b.api.tokenFile, caIdentity: b.api.caIdentity,
		token: b.api.token, resource: b.resource, collection: b.path, excluded: b.excluded,
		selector: b.selectors.labels(b.informerSelector(level)), fieldSelector: b.selectors.Field, listPageSize: b.api.listPageSize,
	}
}

type subscription struct {
	dynamic *dynamicRegistry
	reader  *CacheReader
	initial [][]*Object
	updates chan informerUpdate
}

type delivery struct {
	feed      int
	namespace string // A single explicitly bound namespace.
	excluded  string // All explicitly bound namespaces when delivering the fallback.
	level     int
	updates   chan<- informerUpdate
}

func (d delivery) send(ctx context.Context, u informerUpdate) bool {
	u.level, u.feed, u.namespace, u.excluded = d.level, d.feed, d.namespace, d.excluded
	select {
	case d.updates <- u:
		return true
	case <-ctx.Done():
		return false
	}
}

type sharedFeed struct {
	forward, follow *informerHandoff
	syncLimits      []*cacheSyncLimit
	binding         *Binding
	controller      string
	initial         []*Object
	version         string
	sinks           []delivery
	store           *readerStore
	paths           []string
	callbacks       map[string]KeyFunc
	readable        bool
}

// Publish a snapshot as one transaction. Expiry alone leaves the preceding
// snapshot visible until all pages of its replacement have been read.
func (f *sharedFeed) publish(u informerUpdate) error {
	if f.store == nil || u.expired {
		return nil
	}
	if u.event.Object == nil {
		return f.store.replaceAt(u.items, u.version)
	}
	return f.store.change(u.event.Object.(*Object), u.event.Type == watch.Deleted)
}

// A logical binding is also the read/write target of a worker. For a
// selected scope, only the per-namespace copies can run LIST or WATCH.
// They reuse the authenticated transport and original discovery result.
func (b *Binding) physicalBindings() ([]*Binding, error) {
	if !selectedScope(b.resource.Namespace) {
		return []*Binding{b}, nil
	}
	if b.legacy != nil || b.discovery == nil || b.resource.validateScope() != nil {
		return nil, fmt.Errorf("selected namespaces require a discovered resource")
	}
	var feeds []*Binding
	for ns := range strings.SplitSeq(b.resource.Namespace, "+") {
		part := *b
		part.resource.Namespace = ns
		path, err := part.resource.collectionPath(b.discovery)
		if err != nil {
			return nil, err
		}
		part.path = path
		feeds = append(feeds, &part)
	}
	return feeds, nil
}

// Read each unique source in order of first registration. Subscriptions
// retain immutable objects only until their dispatcher indexes the snapshot.
func (m Manager) startFeeds(ctx context.Context, bindings [][]*Binding, health *lifecycle, group *sync.WaitGroup, cancel context.CancelCauseFunc, members uint64) ([]*subscription, error) {
	_, late, _ := m.electionGroups()
	subscribers := make([]*subscription, len(bindings))
	type feedRef struct {
		*sharedFeed
		level int
	}
	byController := make([][]feedRef, len(bindings))
	indexes := map[sourceKey]int{}
	var sources []*sharedFeed
	for id, chain := range bindings {
		if members&(uint64(1)<<id) == 0 {
			continue
		}
		sub := &subscription{initial: make([][]*Object, len(chain)), updates: make(chan informerUpdate, 128)}
		subscribers[id] = sub
		entry := m.controllers[id]
		for level, logical := range chain {
			physical, err := entry.planBindings(logical)
			if err != nil {
				return nil, err
			}
			for _, b := range physical {
				key := m.keyFor(b, level)
				i, found := indexes[key]
				if !found {
					if len(sources) >= 4096 {
						return nil, fmt.Errorf("manager supports at most 4096 distinct static feeds")
					}
					i = len(sources)
					indexes[key] = i
					source := &sharedFeed{binding: b, controller: entry.name}
					if h := health.handoffs[key]; h != nil {
						if members == late {
							source.follow = h
						} else {
							source.forward = h
						}
					}
					sources = append(sources, source)
				}
				source := sources[i]
				if entry.policy.readsCache() || (m.ReadYourWrites || entry.policy.hasConcurrentQueue()) && level == 0 {
					source.readable = true
				}
				for _, path := range entry.indexes[logical.resource] {
					if !slices.Contains(source.paths, path) {
						source.paths = append(source.paths, path)
					}
				}
				source.addCallbacks(id, entry.callbacks[logical.resource])
				dest := delivery{level: level, feed: i, updates: sub.updates}
				if b.resource.Namespace == "*" {
					dest.excluded = b.excluded
				} else if b != logical {
					dest.namespace = b.resource.Namespace
				}
				source.sinks = append(source.sinks, dest)
				byController[id] = append(byController[id], feedRef{source, level})
			}
		}
	}
	// Count the physical feeds for this registration, including selected
	// namespaces and shared secondary resources. A slow sibling cannot
	// cause a controller whose own sources synced to time out.
	for id, refs := range byController {
		if subscribers[id] == nil {
			continue
		}
		limit := m.startCacheSync(id, len(refs), cancel)
		defer limit.stop()
		for _, ref := range refs {
			ref.syncLimits = append(ref.syncLimits, limit)
		}
	}
	// Each streaming producer pauses at its bookmark until the manager has
	// indexed every snapshot. No live update can overtake initialization.
	var release chan struct{}
	if m.WatchList {
		done := make(chan struct{}, len(sources))
		release = make(chan struct{})
		for _, source := range sources {
			group.Go(func() {
				ready := func(items []*Object) bool {
					source.initial = items
					source.seedHandoff(ctx, items)
					source.initialSync()
					done <- struct{}{}
					select {
					case <-ctx.Done():
						return false
					case <-release:
						return true
					}
				}
				source.produce(ctx, ready, cancel)
			})
		}
		for range sources {
			select {
			case <-ctx.Done():
				return nil, context.Cause(ctx)
			case <-done:
			}
		}
	}
	for _, source := range sources {
		if !m.WatchList {
			items, version, err := source.initialSnapshot(ctx)
			if err != nil {
				return nil, fmt.Errorf("controller %s: %s list: %w", source.controller, source.binding.resource.Kind, err)
			}
			source.initial, source.version = items, version
			source.seedHandoff(ctx, items)
			source.initialSync()
		}
		if source.readable || len(source.paths) != 0 || len(source.callbacks) != 0 {
			store, err := source.newStore()
			if err != nil {
				return nil, fmt.Errorf("controller %s cache: %w", source.controller, err)
			}
			source.store = store
			if m.ReadYourWrites {
				store.progress = &cacheProgress{observed: cacheRevision(source.version), metrics: health.consistency}
			}
		}
	}
	// Preserve each registration's declared namespace order, even when
	// a later source already shares an earlier controller's feed.
	for id, registered := range byController {
		if subscribers[id] == nil {
			continue
		}
		initial := subscribers[id].initial
		for _, ref := range registered {
			scope := bindings[id][ref.level].resource.Namespace
			if selectedScope(scope) || scope == "*" && (ref.binding.resource.Namespace != "*" || ref.binding.excluded != "") {
				initial[ref.level] = append(initial[ref.level], ref.initial...)
			} else {
				initial[ref.level] = ref.initial
			}
		}
	}
	for _, source := range sources {
		source.initial = nil
	}
	var dynamic *dynamicRegistry
	for id, registered := range byController {
		if subscribers[id] == nil {
			continue
		}
		if !m.controllers[id].policy.readsCache() {
			// A plain annotation controller may write to a feed also
			// consumed by another registration's cache reader. Concurrent
			// workers also need synchronized access to the primary snapshot.
			if m.ReadYourWrites || m.controllers[id].policy.hasConcurrentQueue() {
				var stores []*readerStore
				for _, source := range registered {
					if source.level == 0 && source.store != nil {
						stores = append(stores, source.store)
					}
				}
				if len(stores) > 0 {
					subscribers[id].reader = newCacheReader(stores)
					subscribers[id].reader.waitContext = ctx
				}
			}
			continue
		}
		stores := make([]*readerStore, len(registered))
		for i, source := range registered {
			stores[i] = source.store
		}
		if dynamic == nil {
			keys := make([]sourceKey, len(bindings))
			for i, roots := range bindings {
				keys[i] = m.keyFor(roots[0], 0)
			}
			dynamic = newDynamicRegistry(ctx, keys, &health.pending)
			dynamic.defaultStrip = m.DefaultStripManagedFields
			dynamic.defaultSelectors = m.DefaultSelectors
			dynamic.defaultBookmarks = m.DefaultEnableWatchBookmarks
			dynamic.consistent = m.ReadYourWrites
			dynamic.waitMetrics = health.consistency
		}
		subscribers[id].dynamic = dynamic
		dynamic.predicates[id] = m.controllers[id].policy.accepts
		dynamic.options[id] = m.controllers[id].sources
		if worker := bindings[id][0].operatorClient(); worker != nil {
			dynamic.workers[id] = worker.api.discovered
		}
		subscribers[id].reader = newCacheReader(stores).withDynamic(dynamic, id)
		if m.ReadYourWrites {
			subscribers[id].reader.waitContext = ctx
		}
	}
	if dynamic != nil {
		m.startDynamic(ctx, dynamic, bindings, subscribers, group, cancel)
	}
	if release != nil {
		close(release)
	} else {
		for _, source := range sources {
			group.Go(func() { source.produce(ctx, nil, cancel) })
		}
	}
	return subscribers, nil
}

func (source *sharedFeed) produce(ctx context.Context, initial func([]*Object) bool, cancel context.CancelCauseFunc) {
	emit := func(u informerUpdate) bool {
		if err := source.publish(u); err != nil {
			cancel(fmt.Errorf("controller %s cache: %w", source.controller, err))
			return false
		}
		if source.forward != nil && !source.forward.update(ctx, u) {
			return false
		}
		for _, sink := range source.sinks {
			if !sink.send(ctx, u) {
				return false
			}
		}
		return true
	}
	var err error
	if source.follow != nil {
		err = source.followWatch(ctx, initial, emit)
	} else if initial != nil {
		err = source.binding.watchListFeed(ctx, source.sinks[0].level, initial, emit)
	} else {
		err = source.binding.stream(ctx, source.sinks[0].level, source.version, emit)
	}
	if err != nil {
		cancel(fmt.Errorf("controller %s: %s watch: %w", source.controller, source.binding.resource.Kind, err))
	}
}
