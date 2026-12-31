package main

import "fmt"

// CountMatches counts distinct objects in the union of the named and indexed
// matches that also satisfy every filter. Read one snapshot even when several
// routes overlap or an object moves from one indexed bucket to another.
// The LIST limit never truncates a count.
func (r *CacheReader) CountMatches(resource Resource, set WatchSet, filters CacheQuery) (int, error) {
	if err := filters.validateLimit(); err != nil {
		return 0, err
	}
	if multiScope(resource.Namespace) {
		return 0, fmt.Errorf("CountMatches requires a concrete namespace")
	}
	store, err := r.source(resource)
	if err != nil {
		return 0, err
	}
	filters.Fields = scopedFields(r.id, filters.Fields)
	if err := store.wait(r.waitContext, ""); err != nil {
		return 0, err
	}
	set.Fields = scopedFields(r.id, set.Fields)
	store.mu.RLock()
	defer store.mu.RUnlock()
	v := &store.view
	for path := range filters.Fields {
		if v.indexes[path] == nil {
			return 0, fmt.Errorf("unregistered cache field index %q", path)
		}
	}
	seen := make(map[string]bool)
	count := 0
	visit := func(name string) {
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		if v.matchingObject(resource.Namespace, name, filters) != nil {
			count++
		}
	}
	for _, name := range set.Names {
		visit(store.resource.key(resource.Namespace, name))
	}
	for path, values := range set.Fields {
		index := v.indexes[path]
		used := make(map[string]bool)
		for _, value := range values {
			if value == "" || used[value] {
				continue
			}
			if index == nil {
				return 0, fmt.Errorf("unregistered cache field index %q", path)
			}
			used[value] = true
			for name := range index.byKey[value] {
				visit(name)
			}
		}
	}
	return count, nil
}
