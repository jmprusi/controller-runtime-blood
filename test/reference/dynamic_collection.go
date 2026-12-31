package main

import (
	"fmt"

	"k8s.io/apimachinery/pkg/util/validation"
)

// WatchCollection replaces only slot with a dependency on every member of
// the filtered feed. An empty slot selects the usual unnamed dependency.
// To detach, use UnwatchSlot or an empty WatchSet for the unnamed slot.
func (r *CacheReader) WatchCollection(resource Resource, slot string, root *Object) (bool, error) {
	return r.collection(resource, slot, CacheQuery{}, root)
}

func (r *CacheReader) collection(resource Resource, slot string, query CacheQuery, root *Object) (bool, error) {
	if slot != "" && len(validation.IsDNS1123Label(slot)) != 0 {
		return false, fmt.Errorf("invalid watch slot name")
	}
	return r.subscribeCollection(resource, slot, query, root)
}

func (r *CacheReader) subscribeCollection(resource Resource, slot string, query CacheQuery, root *Object) (bool, error) {
	if err := query.validateLimit(); err != nil {
		return false, err
	}
	// Validate before changing the old subscription. Indexes are installed
	// atomically with the new edge, including for an already active feed.
	var paths []string
	for path := range query.Fields {
		if _, err := fieldKeys(path); err != nil {
			return false, err
		}
		paths = append(paths, path)
	}
	return r.watchMatches(resource, slot, []dynamicMatch{{all: true}}, paths, root)
}

// ReadCollection subscribes before reading the latest complete snapshot.
// Cold start or a stale root returns ready=false. During a relist the old
// snapshot stays readable until atomically replaced. Local query filters
// affect returned rows only: changes leaving a query must also wake the root.
func (r *CacheReader) ReadCollection(resource Resource, slot string, query CacheQuery, root *Object) ([]*Object, bool, error) {
	ready, err := r.collection(resource, slot, query, root)
	if !ready || err != nil {
		return nil, false, err
	}
	items, err := r.List(resource, query)
	return items, err == nil, err
}

// ReadObject subscribes to one name and reads its cached value. A nil row
// with ready=true confirms absence. An empty name detaches the slot.
// Like ReadCollection, this retains the last complete snapshot on relist.
func (r *CacheReader) ReadObject(resource Resource, slot, name string, root *Object) (*Object, bool, error) {
	var ready bool
	var err error
	if slot == "" {
		ready, err = r.WatchObject(resource, name, root)
	} else {
		ready, err = r.WatchObjectSlot(resource, slot, name, root)
	}
	if !ready || err != nil || name == "" {
		return nil, ready, err
	}
	item, err := r.Get(resource, name)
	return item, err == nil, err
}
