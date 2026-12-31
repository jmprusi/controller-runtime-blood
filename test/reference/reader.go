package main

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"k8s.io/apimachinery/pkg/labels"
)

// CacheQuery combines an optional parsed selector, exact label matches and
// indexed field requirements with AND. A nil selector imposes no restriction.
// A field containing multiple strings matches any one of its nonempty values.
type CacheQuery struct {
	Labels   map[string]string
	Fields   map[string]string
	Selector labels.Selector
	// Limit bounds LIST results after all local filters, across all requested
	// namespaces. Zero is unlimited. Never used as an API page size.
	Limit int64
}

func (q CacheQuery) validateLimit() error {
	if q.Limit < 0 {
		return fmt.Errorf("cache list limit cannot be negative")
	}
	return nil
}

// CacheReader exposes only this controller's feeds. Each operation observes
// one snapshot per physical feed and returns detached objects without API I/O.
type CacheReader struct {
	waitContext context.Context
	sources     map[Resource]*readerStore
	staticKinds map[Resource]bool
	dynamic     *dynamicRegistry
	id          int
	root        dynamicTrigger
	pins        map[Resource]*readerStore // callback-local, guarded by dynamic.mu
}

func newCacheReader(stores []*readerStore) *CacheReader {
	r := &CacheReader{sources: make(map[Resource]*readerStore, len(stores)), staticKinds: make(map[Resource]bool, len(stores))}
	for _, store := range stores {
		r.sources[store.resource] = store
		r.staticKinds[store.resource.kindKey()] = true
	}
	return r
}

// A concrete query can narrow an all-namespaces informer, never widen a
// namespaced one. Cluster-scoped resources have no namespace and never match.
func (r *CacheReader) staticSource(resource Resource) *readerStore {
	if s := r.sources[resource]; s != nil {
		return s
	}
	ns := resource.Namespace
	resource.Namespace = "*"
	if s := r.sources[resource]; s != nil && resource.acceptsNamespace(ns) && !excludedNamespace(s.excluded, ns) {
		return s
	}
	return nil
}

func (r *CacheReader) source(resource Resource) (*readerStore, error) {
	if r != nil {
		if s := r.staticSource(resource); s != nil {
			return s, nil
		}
		if r.dynamic != nil {
			if s := r.dynamic.lookup(r, resource); s != nil {
				return s, nil
			}
		}
	}
	return nil, fmt.Errorf("unregistered cache resource %s %s in namespace %q", resource.Version, resource.Kind, resource.Namespace)
}

// Get returns (nil, nil) for a name missing from a registered feed.
func (r *CacheReader) Get(resource Resource, name string) (*Object, error) {
	if multiScope(resource.Namespace) {
		return nil, fmt.Errorf("cache Get requires a concrete namespace")
	}
	s, err := r.source(resource)
	if err != nil {
		return nil, err
	}
	key := s.resource.key(resource.Namespace, name)
	if err := s.wait(r.waitContext, key); err != nil {
		return nil, err
	}
	s.mu.RLock()
	obj := s.view.objects.Get(key)
	s.mu.RUnlock()
	if obj == nil {
		return nil, nil
	}
	return obj.DeepCopyObject().(*Object), nil
}

// List returns matches in lexical key order (namespace/name across scopes).
// A selection can narrow an authorized namespace set or wildcard. Each feed
// has its own cursor, so the union is not a single cluster-wide snapshot.
func (r *CacheReader) List(resource Resource, query CacheQuery) ([]*Object, error) {
	if err := query.validateLimit(); err != nil {
		return nil, err
	}
	if !multiScope(resource.Namespace) {
		return r.listSource(resource, query, 0)
	}
	if err := resource.validateScope(); err != nil {
		return nil, err
	}
	wildcard := resource
	wildcard.Namespace = "*"
	if r != nil && r.sources[wildcard] != nil {
		if excluded := r.sources[wildcard].excluded; excluded != "" {
			return r.listPartitioned(resource, query, excluded)
		}
		// Query a wildcard index once, including only the requested members.
		return r.listSource(resource, query, 0)
	}
	if resource.Namespace == "*" {
		return r.listSource(resource, query, 0)
	}
	return r.listNamespaces(resource, query, strings.Split(resource.Namespace, "+"))
}

// Retain per-source validation and consistency checks even when earlier
// namespaces filled the result. A limit must never hide an unauthorized read.
func (r *CacheReader) listNamespaces(resource Resource, query CacheQuery, namespaces []string) ([]*Object, error) {
	slices.SortFunc(namespaces, func(a, b string) int { return strings.Compare(a+"/", b+"/") })
	var items []*Object
	for _, ns := range namespaces {
		resource.Namespace = ns
		rows, err := r.listSource(resource, query, len(items))
		if err != nil {
			return nil, err
		}
		items = append(items, rows...)
	}
	return items, nil
}

func (r *CacheReader) listSource(resource Resource, query CacheQuery, used int) ([]*Object, error) {
	target := resource
	if selectedScope(target.Namespace) {
		target.Namespace = "*"
	}
	store, err := r.source(target)
	if err != nil {
		return nil, err
	}
	query.Fields = scopedFields(r.id, query.Fields)
	if err := store.wait(r.waitContext, ""); err != nil {
		return nil, err
	}
	store.mu.RLock()
	items, err := store.view.selectObjects(resource.Namespace, query, used)
	store.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	// Writers replace immutable objects, so copying need not block the feed.
	for i, obj := range items {
		items[i] = obj.DeepCopyObject().(*Object)
	}
	return items, nil
}

// A shared feed has a single writer. Build a relist in isolation and swap
// objects and all reverse indexes together only after validating every item.
type readerStore struct {
	excluded string // Namespaces served by a distinct concrete store.
	progress *cacheProgress
	resource Resource
	keys     map[string]KeyFunc
	mu       sync.RWMutex
	view     readerSnapshot
}

type readerSnapshot struct {
	objects *IndexedStore
	indexes map[string]*FieldIndex
}

func newReaderStore(resource Resource, paths []string) (*readerStore, error) {
	s := &readerStore{resource: resource, keys: make(map[string]KeyFunc, len(paths))}
	for _, path := range paths {
		keys, err := fieldKeys(path)
		if err != nil {
			return nil, err
		}
		s.keys[path] = keys
	}
	s.view = s.emptySnapshot()
	return s, nil
}

func (s *readerStore) emptySnapshot() readerSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v := readerSnapshot{NewIndexedStore(s.resource), make(map[string]*FieldIndex, len(s.keys))}
	for path, keys := range s.keys {
		v.indexes[path] = newScopedFieldIndex(s.resource.Namespace, keys)
	}
	return v
}

func (s *readerStore) replace(items []*Object) error {
	return s.replaceAt(items, "")
}

func (s *readerStore) replaceAt(items []*Object, version string) error {
	next := s.emptySnapshot()
	for _, obj := range items {
		if err := next.change(obj, false); err != nil {
			return err
		}
	}
	return s.installSnapshotAt(next, version)
}

func (s *readerStore) change(obj *Object, deleted bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.progress == nil {
		return s.view.change(obj, deleted)
	}
	old := s.view.objects.Get(s.resource.key(obj.Namespace, obj.Name))
	if err := s.view.change(obj, deleted); err != nil {
		return err
	}
	s.observe(obj.ResourceVersion, nil, obj, deleted, old)
	return nil
}

func (v *readerSnapshot) change(obj *Object, deleted bool) error {
	_, err := v.apply(obj, deleted, nil)
	return err
}

// The dynamic router asks for the union of an object's old and new keys.
// Read both directly from the indexes, including on metadata-only deletes.
func (v *readerSnapshot) apply(obj *Object, deleted bool, affected map[string][]string) (bool, error) {
	if err := v.objects.validate(obj); err != nil {
		return false, err
	}
	name := v.objects.resource.key(obj.Namespace, obj.Name)
	old := v.objects.Get(name)
	if deleted {
		if old == nil || obj.UID != "" && obj.UID != old.UID {
			return false, nil
		}
		v.objects.Delete(name)
	} else {
		if old != nil && old.ResourceVersion == obj.ResourceVersion {
			return false, nil
		}
		obj = obj.DeepCopyObject().(*Object)
		if err := v.objects.Put(obj); err != nil {
			return false, err
		}
	}
	for path, index := range v.indexes {
		before := index.byName[name]
		if deleted {
			index.Delete(name)
		} else {
			index.Put(obj)
		}
		if affected != nil {
			keys := slices.Concat(before, index.byName[name])
			slices.Sort(keys)
			affected[path] = slices.Compact(keys)
		}
	}
	return true, nil
}

func (v *readerSnapshot) selectObjects(namespace string, query CacheQuery, used int) ([]*Object, error) {
	// Start at the smallest reverse bucket, then test the other memberships.
	var candidates map[string]struct{}
	for field, value := range query.Fields {
		index := v.indexes[field]
		if index == nil {
			return nil, fmt.Errorf("unregistered cache field index %q", field)
		}
		names := index.byKey[value]
		if len(names) == 0 {
			candidates = map[string]struct{}{}
		} else if candidates == nil || len(names) < len(candidates) {
			candidates = names
		}
	}
	if query.Limit != 0 && int64(used) >= query.Limit {
		return nil, nil
	}
	var names []string
	if candidates == nil {
		names = slices.Sorted(maps.Keys(v.objects.objects))
	} else {
		names = slices.Sorted(maps.Keys(candidates))
	}
	capacity := len(names)
	if query.Limit > 0 {
		capacity = int(min(int64(capacity), query.Limit-int64(used)))
	}
	items := make([]*Object, 0, capacity)
	for _, name := range names {
		if obj := v.matchingObject(namespace, name, query); obj != nil {
			items = append(items, obj)
			if len(items) == capacity {
				break
			}
		}
	}
	return items, nil
}

// Callers resolve indexes under the same read lock before matching.
func (v *readerSnapshot) matchingObject(namespace, name string, query CacheQuery) *Object {
	for field, value := range query.Fields {
		if _, found := v.indexes[field].byKey[value][name]; !found {
			return nil
		}
	}
	obj := v.objects.Get(name)
	if obj == nil || namespace != "*" && !(Resource{Namespace: namespace}).acceptsNamespace(obj.Namespace) {
		return nil
	}
	for key, value := range query.Labels {
		if label, found := obj.Labels[key]; !found || label != value {
			return nil
		}
	}
	if query.Selector != nil && !query.Selector.Matches(labels.Set(obj.Labels)) {
		return nil
	}
	return obj
}
