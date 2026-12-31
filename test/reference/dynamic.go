package main

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
)

const maxDynamicSources = 32

type dynamicRequest struct {
	metadataOnly, stripManagedFields, noBookmarks bool
	transform                                     *cacheTransform
	selectors                                     WatchSelectors
	index, id                                     int
	generation                                    uint64
	resource                                      Resource
	ctx                                           context.Context
}

type dynamicTrigger struct {
	id         int
	name       string
	uid        types.UID
	index      int
	generation uint64
	revision   uint64
	slots      *slotRevisions // nil is the original unnamed slot at revision
}

type dynamicRoot struct {
	id   int
	name string
}

// Collection membership is a distinct match, never a magic object name or
// field value. For ordinary matches an empty path denotes a name watch.
type dynamicMatch struct {
	path, value string
	all         bool
}

type dependency struct {
	uid      types.UID
	revision uint64 // stable while any slot for this root survives
	primary  dynamicSlot
	named    map[string]dynamicSlot
}

// Removing the final dependency cancels the HTTP stream and frees the slot.
// A fresh generation distinguishes its successor from events already in flight.
type dynamicSource struct {
	request        dynamicRequest
	cancel         context.CancelFunc
	store          *readerStore
	ready, syncing bool
	byRoot         map[dynamicRoot]dependency
	byMatch        map[dynamicMatch]map[dynamicEdge]struct{}
	revision       uint64
	requested      map[int]bool
}

type dynamicRegistry struct {
	defaultSelectors WatchSelectors
	defaultStrip     bool
	defaultBookmarks *bool
	waitMetrics      *consistencyMetrics
	consistent       bool
	workers          []*discoveryCache
	options          []map[Resource]watchSource
	mu               sync.Mutex
	keys             []sourceKey
	byKey            map[sourceKey]int
	ctx              context.Context
	sources          [maxDynamicSources]*dynamicSource
	inboxes          []dynamicInbox
	predicates       []func(*Object) bool
	generation       uint64
	queued           [maxDynamicSources]bool
	requests         chan int
	pending          *atomic.Int64
}

func newDynamicRegistry(ctx context.Context, keys []sourceKey, pending *atomic.Int64) *dynamicRegistry {
	return &dynamicRegistry{
		ctx: ctx, keys: keys, workers: make([]*discoveryCache, len(keys)), byKey: make(map[sourceKey]int), pending: pending,
		requests: make(chan int, maxDynamicSources), inboxes: make([]dynamicInbox, len(keys)),
		predicates: make([]func(*Object) bool, len(keys)), options: make([]map[Resource]watchSource, len(keys)),
	}
}

func (d *dynamicRegistry) accepts(id int, obj *Object) bool {
	if predicate := d.predicates[id]; predicate != nil {
		return predicate(obj)
	}
	return eligible(obj)
}

func (r *CacheReader) withDynamic(registry *dynamicRegistry, id int) *CacheReader {
	return &CacheReader{sources: r.sources, staticKinds: r.staticKinds, dynamic: registry, id: id}
}

// Each worker gets its own immutable identity, including on retries and live reads.
func (r *CacheReader) forRoot(obj *Object) *CacheReader {
	if r == nil || r.dynamic == nil {
		return r
	}
	bound := *r
	scope := r.dynamic.keys[r.id].resource
	bound.root = dynamicTrigger{id: r.id, name: scope.key(obj.Namespace, obj.Name), uid: obj.UID}
	bound.pins = nil
	return &bound
}

// A different root collection or label selector does not change discovery
// for an unfiltered secondary. Credentials and endpoint remain part of the key.
func (d *dynamicRegistry) key(id int, resource Resource) sourceKey {
	key := d.keys[id]
	source := d.options[id][resource.kindKey()]
	filters := d.defaultSelectors.overriddenBy(source.selectors)
	key.resource, key.collection, key.selector = resource, "", filters.Label
	key.fieldSelector, key.metadataOnly = filters.Field, source.metadataOnly
	key.stripManagedFields = source.stripFor(d.defaultStrip)
	key.noBookmarks = source.disableBookmarks(d.defaultBookmarks)
	key.transform = source.transform
	return key
}

func (d *dynamicRegistry) lookup(r *CacheReader, resource Resource) *readerStore {
	d.mu.Lock()
	defer d.mu.Unlock()
	// A worker can finish its read if the dispatcher retires the source
	// after WatchObject returned true. Only this callback retains the store.
	if pin := r.pins[resource]; pin != nil {
		return pin
	}
	id := r.id
	if i, ok := d.byKey[d.key(id, resource)]; ok {
		s := d.sources[i]
		if s.ready && s.requested[id] {
			return s.store
		}
	}
	return nil
}

// WatchObject replaces this root's dependency on one name in its namespace
// or an explicitly granted cluster kind. An empty name removes it. A false result defers the reconciliation
// until initial sync or indicates that the worker's root is no longer current.
func (r *CacheReader) WatchObject(resource Resource, name string, root *Object) (bool, error) {
	return r.WatchSet(resource, WatchSet{Names: []string{name}}, root)
}

// WatchField replaces the current name or field watch for this root and
// resource. Any matching value triggers reconciliation. Empty values are
// ignored, and a set with no remaining values unsubscribes.
func (r *CacheReader) WatchField(resource Resource, path string, values []string, root *Object) (bool, error) {
	return r.WatchSet(resource, WatchSet{Fields: map[string][]string{path: values}}, root)
}

// WatchSet matches any listed object name or indexed field value.
type WatchSet struct {
	Names  []string
	Fields map[string][]string
}

// Canonicalize on private storage so reordered or duplicate inputs preserve
// the revision of notifications already queued for this subscription.
func (set WatchSet) canonical() ([]dynamicMatch, []string, error) {
	var matches []dynamicMatch
	var indexes []string
	for _, name := range set.Names {
		if name == "" {
			continue
		}
		if !validObjectName(name) {
			return nil, nil, fmt.Errorf("invalid dependency name")
		}
		matches = append(matches, dynamicMatch{value: name})
	}
	for path, values := range set.Fields {
		if _, err := fieldKeys(path); err != nil {
			return nil, nil, err
		}
		before := len(matches)
		for _, value := range values {
			if value != "" {
				matches = append(matches, dynamicMatch{path: path, value: value})
			}
		}
		if len(matches) > before {
			indexes = append(indexes, path)
		}
	}
	slices.SortFunc(matches, func(a, b dynamicMatch) int {
		return cmp.Or(cmp.Compare(a.path, b.path), cmp.Compare(a.value, b.value))
	})
	return slices.Compact(matches), indexes, nil
}

// WatchSet atomically replaces the unnamed slot for this root and resource.
// Empty values are ignored. An empty set unsubscribes. A false result defers
// reconciliation until initial sync or indicates a stale worker root.
func (r *CacheReader) WatchSet(resource Resource, set WatchSet, root *Object) (bool, error) {
	return r.watchSlot(resource, "", set, root)
}

func (r *CacheReader) watchSlot(resource Resource, slot string, set WatchSet, root *Object) (bool, error) {
	matches, indexes, err := set.canonical()
	if err != nil {
		return false, err
	}
	return r.watchMatches(resource, slot, matches, indexes, root)
}

func (r *CacheReader) watchMatches(resource Resource, slot string, matches []dynamicMatch, indexes []string, root *Object) (bool, error) {
	if err := r.validateWorker(root); err != nil {
		return false, err
	}
	if err := r.validateDependency(resource, root); err != nil {
		return false, err
	}
	d := r.dynamic
	d.mu.Lock()
	defer d.mu.Unlock()
	// Hold the registry lock across the UID check and registration. Cleanup
	// cannot finish between validation and a late worker installing its edge.
	if !r.currentRoot(root) {
		return false, nil
	}
	if readSlot(slot) {
		r.detachOtherReads(slot, resource)
	}
	key := d.key(r.id, resource)
	index, ok := d.byKey[key]
	if !ok {
		if len(matches) == 0 {
			delete(r.pins, resource)
			return true, nil
		}
		index = slices.Index(d.sources[:], nil)
		if index < 0 {
			return false, fmt.Errorf("manager supports at most %d dynamic sources", maxDynamicSources)
		}
		store, err := newReaderStore(resource, indexes)
		if err != nil {
			return false, err
		}
		d.generation++
		ctx, cancel := context.WithCancel(d.ctx)
		// Track only complete collections. A selector may hide a successful
		// write indefinitely, even while the stream remains healthy.
		if d.consistent && key.selector == "" && key.fieldSelector == "" {
			store.progress = &cacheProgress{retired: make(chan struct{}), metrics: d.waitMetrics}
		}
		d.byKey[key] = index
		d.sources[index] = &dynamicSource{
			request: dynamicRequest{
				metadataOnly: key.metadataOnly, stripManagedFields: key.stripManagedFields, noBookmarks: key.noBookmarks,
				transform: key.transform,
				selectors: WatchSelectors{Label: key.selector, Field: key.fieldSelector},
				index:     index, id: r.id, generation: d.generation, resource: resource, ctx: ctx,
			},
			cancel: cancel,
			store:  store, syncing: true, byRoot: make(map[dynamicRoot]dependency),
			byMatch: make(map[dynamicMatch]map[dynamicEdge]struct{}), requested: make(map[int]bool),
		}
		d.pending.Add(1)
		// At most one wake per slot is queued, regardless of how often the
		// slot changes before the supervisor takes the current request.
		if !d.queued[index] {
			d.queued[index] = true
			d.requests <- index
		}
	} else {
		// Backfill every indexed field before making the new edges visible.
		for _, path := range indexes {
			if err := d.sources[index].store.indexField(path); err != nil {
				return false, err
			}
		}
	}
	s := d.sources[index]
	keyRoot := dynamicRoot{r.id, r.root.name}
	d.setSlot(s, keyRoot, root.UID, slot, matches)
	if len(matches) == 0 {
		if _, active := s.byRoot[keyRoot]; !active {
			delete(r.pins, resource)
			d.retireIfUnused(s)
		}
		return true, nil
	}
	delete(r.pins, resource)
	if s.ready {
		if r.pins == nil {
			r.pins = make(map[Resource]*readerStore)
		}
		r.pins[resource] = s.store
	}
	return s.ready, nil
}

func (d *dynamicRegistry) take(index int) (dynamicRequest, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.queued[index] = false
	if s := d.sources[index]; s != nil {
		return s.request, true
	}
	return dynamicRequest{}, false
}

func (d *dynamicRegistry) current(index int, generation uint64) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	s := d.sources[index]
	return s != nil && s.request.generation == generation
}

func (d *dynamicRegistry) valid(t dynamicTrigger) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.validLocked(t)
}

func (d *dynamicRegistry) validLocked(t dynamicTrigger) bool {
	s := d.sources[t.index]
	if s == nil || s.request.generation != t.generation {
		return false
	}
	dep, ok := s.byRoot[dynamicRoot{t.id, t.name}]
	return ok && dep.uid == t.uid && dep.revision == t.revision && dep.matchesTrigger(t)
}

// Called under d.mu, after a whole rebind so a name change never retires
// the source in the middle of updating its two reverse indexes.
func (d *dynamicRegistry) retireIfUnused(s *dynamicSource) {
	if len(s.byRoot) != 0 {
		return
	}
	req := s.request
	delete(d.byKey, d.key(req.id, req.resource))
	d.sources[req.index] = nil
	if s.syncing {
		d.pending.Add(-1)
	}
	if p := s.store.progress; p != nil {
		close(p.retired)
	}
	s.cancel()
}

func (s *dynamicSource) trigger(root dynamicRoot, dep dependency) dynamicTrigger {
	return dynamicTrigger{id: root.id, name: root.name, uid: dep.uid, index: s.request.index, generation: s.request.generation, revision: dep.revision}
}

func (d *dynamicRegistry) observe(id int, obj *Object) { d.prune(id, obj, false) }
func (d *dynamicRegistry) forget(id int, obj *Object)  { d.prune(id, obj, true) }

func (d *dynamicRegistry) prune(id int, obj *Object, deleted bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	root := dynamicRoot{id, d.keys[id].resource.key(obj.Namespace, obj.Name)}
	for _, s := range d.sources {
		if s == nil {
			continue
		}
		old, ok := s.byRoot[root]
		if !ok {
			continue
		}
		if deleted {
			if obj.UID != "" && old.uid != obj.UID {
				continue
			}
		} else if d.accepts(id, obj) && old.uid == obj.UID {
			continue
		}
		d.detachRoot(s, root, old)
		d.retireIfUnused(s)
	}
}

func (d *dynamicRegistry) publish(index int, generation uint64, u informerUpdate) ([]dynamicTrigger, error) {
	d.mu.Lock()
	s := d.sources[index]
	if s == nil || s.request.generation != generation {
		d.mu.Unlock()
		return nil, nil
	}
	if u.expired {
		if !s.syncing {
			s.syncing = true
			d.pending.Add(1)
		}
		d.mu.Unlock()
		return nil, nil
	}
	var targets []dynamicTrigger
	if u.event.Object == nil {
		// Validate outside the registry lock. A reused slot must not receive
		// the former producer's snapshot, failure or readiness transition.
		d.mu.Unlock()
		next := s.store.emptySnapshot()
		var err error
		for _, obj := range u.items {
			if err = next.change(obj, false); err != nil {
				break
			}
		}
		d.mu.Lock()
		if d.sources[index] != s {
			d.mu.Unlock()
			return nil, nil
		}
		if err != nil {
			d.mu.Unlock()
			return nil, err
		}
		if err = s.store.installSnapshotAt(next, u.version); err != nil {
			d.mu.Unlock()
			return nil, err
		}
		if s.syncing {
			s.ready, s.syncing = true, false
			d.pending.Add(-1)
		}
		for root, dep := range s.byRoot {
			targets = append(targets, s.snapshotTrigger(root, dep))
		}
	} else {
		obj := u.event.Object.(*Object)
		changed, keys, err := s.store.dynamicChange(obj, u.event.Type == watch.Deleted)
		if err != nil || !changed {
			d.mu.Unlock()
			return nil, err
		}
		targets = s.affected(obj.Name, keys)
	}
	d.mu.Unlock()
	slices.SortFunc(targets, func(a, b dynamicTrigger) int {
		return cmp.Or(cmp.Compare(a.id, b.id), cmp.Compare(a.name, b.name))
	})
	return targets, nil
}
