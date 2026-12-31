package main

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/util/validation"
)

// BypassCache opts one otherwise unwatched kind into live ReadThrough
// and ListThrough lookups for this controller. It never changes strict cache operations,
// grants a new scope, or bypasses a static source.
func (m *Manager) BypassCache(name, version, kind string) error {
	return m.configureSource(name, Resource{Version: version, Kind: kind}, watchSource{dynamic: true, bypass: true})
}

// BypassStaticCache sends ReadThrough and ListThrough to the API even for
// an existing full-object, unfiltered static source. The watch remains active
// and strict cache reads still return its snapshots.
func (m *Manager) BypassStaticCache(name, version, kind string) error {
	return m.configureSource(name, Resource{Version: version, Kind: kind}, watchSource{bypass: true})
}

func (r *CacheReader) validateWorker(root *Object) error {
	if r == nil || r.dynamic == nil || root == nil || root.UID == "" {
		return fmt.Errorf("cache dependency requires the current worker root and UID")
	}
	scope := r.dynamic.keys[r.id].resource
	name := scope.key(root.Namespace, root.Name)
	if r.root != (dynamicTrigger{id: r.id, name: name, uid: root.UID}) || root.APIVersion != scope.Version || root.Kind != scope.Kind || !scope.acceptsNamespace(root.Namespace) {
		return fmt.Errorf("cache dependency requires the current worker root and UID")
	}
	return nil
}

func (r *CacheReader) validateDependency(resource Resource, root *Object) error {
	if r.staticKinds[resource.kindKey()] {
		return fmt.Errorf("dynamic watch requires a new resource")
	}
	cluster := r.dynamic.options[r.id][resource.kindKey()].cluster
	if cluster != (resource.Namespace == "") || !cluster && resource.Namespace != root.Namespace {
		return fmt.Errorf("cache dependency requires the root namespace or an explicit cluster grant")
	}
	return resource.validate()
}

// A selected logical scope uses ns/name for the dispatcher, but the
// physical namespaced feed stores each object under just its name.
func (r *CacheReader) currentRoot(root *Object) bool {
	physical := r.dynamic.keys[r.id].resource
	physical.Namespace = root.Namespace
	roots := r.staticSource(physical)
	if roots == nil {
		return false
	}
	roots.mu.RLock()
	current := roots.view.objects.Get(roots.resource.key(root.Namespace, root.Name))
	roots.mu.RUnlock()
	return current != nil && current.UID == root.UID && r.dynamic.accepts(r.id, current)
}

// A private prefix is disjoint from ordinary DNS-label watch slots.
// ReadThrough slots identify a logical read across target kinds.
func readSlot(slot string) bool { return len(slot) > 0 && slot[0] == '@' }

// Called with the registry locked after establishing the current UID.
// The bounded set of producer slots is independent of collection size.
func (r *CacheReader) detachOtherReads(slot string, keep Resource) {
	d := r.dynamic
	root := dynamicRoot{r.id, r.root.name}
	for _, s := range d.sources {
		if s == nil || s.request.resource == keep {
			continue
		}
		dep, ok := s.byRoot[root]
		if !ok || dep.uid != r.root.uid || dep.slot(slot).revision == 0 {
			continue
		}
		d.setSlot(s, root, dep.uid, slot, nil)
		if _, active := s.byRoot[root]; !active {
			delete(r.pins, s.request.resource)
			d.retireIfUnused(s)
		}
	}
}

type readRoute uint8

const (
	readStatic readRoute = iota
	readDynamic
	readLive
)

// Both single-object and collection reads enforce the same worker identity,
// scope and credentials before replacing an existing subscription.
func (r *CacheReader) throughRoute(api *OperatorClient, resource Resource, slot string, root *Object) (readRoute, error) {
	if err := r.validateWorker(root); err != nil {
		return 0, err
	}
	if slot != "" && len(validation.IsDNS1123Label(slot)) != 0 {
		return 0, fmt.Errorf("invalid read slot")
	}
	if err := resource.validate(); err != nil {
		return 0, err
	}
	d := r.dynamic
	source := d.options[r.id][resource.kindKey()]
	if r.staticKinds[resource.kindKey()] {
		if r.staticSource(resource) == nil {
			return 0, fmt.Errorf("unregistered static read scope")
		}
		if !source.bypass || source.dynamic {
			return readStatic, nil
		}
	} else {
		if err := r.validateDependency(resource, root); err != nil {
			return 0, err
		}
		if !source.bypass {
			return readDynamic, nil
		}
	}
	// The worker discovery cache is private to this binding, including
	// when the caller uses its WithDiscoveryRefresh view.
	key := d.keys[r.id]
	if api == nil || api.api == nil || api.api.discovered == nil || api.api.discovered != d.workers[r.id] ||
		api.api.subjectIdentity != key.subjectIdentity || api.api.base != key.endpoint || api.api.proxy != key.proxy || api.api.proxyIdentity != key.proxyIdentity ||
		api.api.serverName != key.serverName || api.api.http2 != key.http2 || api.api.clientIdentity != key.clientIdentity || api.api.clientSource != key.clientSource {
		return 0, fmt.Errorf("cache bypass requires this registration's worker client")
	}
	return readLive, nil
}

func (r *CacheReader) releaseRead(slot string, root *Object) bool {
	d := r.dynamic
	d.mu.Lock()
	defer d.mu.Unlock()
	if !r.currentRoot(root) {
		return false
	}
	r.detachOtherReads(slot, Resource{})
	return true
}

// ReadThrough reads a concrete name from this registration's static
// snapshot, an explicit bypass, or an automatically subscribed informer.
// A cache miss is final for that snapshot. A nil row with ready=true
// confirms absence; ready=false means pending sync or a stale worker.
// Empty name detaches. Reusing the slot replaces the previous target,
// independent of the slots managed by explicit Watch* calls.
func (r *CacheReader) ReadThrough(ctx context.Context, api *OperatorClient, resource Resource, slot, name string, root *Object) (*Object, bool, error) {
	if name != "" && !validObjectName(name) {
		return nil, false, fmt.Errorf("invalid dependency name")
	}
	route, err := r.throughRoute(api, resource, slot, root)
	if err != nil {
		return nil, false, err
	}
	slot = "@" + slot
	if route == readDynamic {
		ready, err := r.watchSlot(resource, slot, WatchSet{Names: []string{name}}, root)
		if err != nil || !ready || name == "" {
			return nil, ready, err
		}
		item, err := r.Get(resource, name)
		return item, err == nil, err
	}
	if current := r.releaseRead(slot, root); !current || name == "" {
		return nil, current, nil
	}
	var item *Object
	if route == readStatic {
		item, err = r.Get(resource, name)
	} else {
		item, err = api.Get(ctx, resource, name)
	}
	if err != nil {
		return nil, false, err
	}
	if !r.currentRoot(root) {
		return nil, false, nil
	}
	return item, true, nil
}
