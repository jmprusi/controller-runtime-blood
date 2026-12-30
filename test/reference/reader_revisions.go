package main

import "fmt"

// ObjectRevision identifies a particular incarnation and revision of an
// object. It carries no labels, annotations or resource-specific fields.
type ObjectRevision struct {
	UID             string
	ResourceVersion string
}

// Revisions obtains all requested object versions under one read lock,
// avoiding full copies of object payloads. Missing names are omitted.
func (r *CacheReader) Revisions(resource Resource, names []string) (map[string]ObjectRevision, error) {
	if multiScope(resource.Namespace) {
		return nil, fmt.Errorf("Revisions requires a concrete namespace")
	}
	store, err := r.source(resource)
	if err != nil {
		return nil, err
	}
	out := make(map[string]ObjectRevision, len(names))
	if r.waitContext != nil && store.progress != nil {
		for _, name := range names {
			if err := store.wait(r.waitContext, store.resource.key(resource.Namespace, name)); err != nil {
				return nil, err
			}
		}
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	for _, name := range names {
		key := store.resource.key(resource.Namespace, name)
		if obj := store.view.objects.Get(key); obj != nil {
			out[name] = ObjectRevision{UID: string(obj.UID), ResourceVersion: obj.ResourceVersion}
		}
	}
	return out, nil
}
