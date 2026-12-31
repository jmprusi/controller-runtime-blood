package main

import (
	"context"
	"fmt"
	"maps"
	"slices"
)

// ListThrough filters the complete collection in lexical order for one concrete
// scope. Static feeds keep their existing index requirements. An otherwise
// unwatched kind starts a dynamic collection watch, unless explicitly bypassed
// for this registration. The query filters rows locally, never notifications.
// A false ready flag indicates initial sync or a stale worker. Reusing the
// same slot replaces any previous ListThrough or ReadThrough dependency.
func (r *CacheReader) ListThrough(ctx context.Context, api *OperatorClient, resource Resource, slot string, query CacheQuery, root *Object) ([]*Object, bool, error) {
	if err := query.validateLimit(); err != nil {
		return nil, false, err
	}
	route, err := r.throughRoute(api, resource, slot, root)
	if err != nil {
		return nil, false, err
	}
	slot = "@" + slot
	var items []*Object
	switch route {
	case readStatic:
		// In particular, an unknown index must not detach the old target.
		items, err = r.List(resource, query)
		if err == nil && !r.releaseRead(slot, root) {
			return nil, false, nil
		}
	case readDynamic:
		ready, subscribeErr := r.subscribeCollection(resource, slot, query, root)
		if subscribeErr != nil || !ready {
			return nil, false, subscribeErr
		}
		items, err = r.List(resource, query)
	case readLive:
		// Live reads cannot execute producer-only callback extractors.
		// For static targets require the same registered path indexes as List.
		if static := r.staticSource(resource); static != nil {
			static.mu.RLock()
			for path := range query.Fields {
				if static.view.indexes[path] == nil {
					static.mu.RUnlock()
					return nil, false, fmt.Errorf("unregistered cache field index %q", path)
				}
			}
			static.mu.RUnlock()
		}
		store, buildErr := newReaderStore(resource, slices.Collect(maps.Keys(query.Fields)))
		if buildErr != nil || !r.releaseRead(slot, root) {
			return nil, false, buildErr
		}
		items, err = store.liveCollection(ctx, api, query)
	}
	if err != nil || !r.currentRoot(root) {
		return nil, false, err
	}
	return items, true, nil
}

// A temporary store gives a live result the same matching semantics as
// List without exposing it through the strict cache API.
func (store *readerStore) liveCollection(ctx context.Context, api *OperatorClient, query CacheQuery) ([]*Object, error) {
	resource := store.resource
	op := operation{verb: "list", version: resource.Version, kind: resource.Kind, namespace: resource.Namespace}
	result, err := api.api.readListPages(ctx, op, true, &resource)
	if err != nil {
		return nil, err
	}
	if err := store.replace(result.Items); err != nil {
		return nil, err
	}
	return store.view.selectObjects(resource.Namespace, query, 0)
}
