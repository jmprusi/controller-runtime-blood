package main

import "fmt"

// IndexField adds a query index to an already requested dynamic source.
// It neither requests a new watch nor changes which events wake the root.
// Repeated requests for the same path are idempotent.
func (r *CacheReader) IndexField(resource Resource, path string) error {
	if r == nil || r.dynamic == nil || r.staticSource(resource) != nil {
		return fmt.Errorf("IndexField requires a dynamic source")
	}
	d := r.dynamic
	d.mu.Lock()
	store := r.pins[resource]
	if store == nil {
		if index, ok := d.byKey[d.key(r.id, resource)]; ok {
			source := d.sources[index]
			if source.requested[r.id] {
				store = source.store
			}
		}
	}
	d.mu.Unlock()
	if store == nil {
		return fmt.Errorf("unrequested dynamic source %s %s", resource.Version, resource.Kind)
	}
	return store.indexField(path)
}

func (s *readerStore) indexField(path string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.keys[path] != nil {
		return nil
	}
	keys, err := fieldKeys(path)
	if err != nil {
		return err
	}
	s.view.backfill(path, keys)
	s.keys[path] = keys
	return nil
}

func (v *readerSnapshot) backfill(path string, keys KeyFunc) {
	index := newScopedFieldIndex(v.objects.resource.Namespace, keys)
	for _, obj := range v.objects.objects {
		index.Put(obj)
	}
	v.indexes[path] = index
}

// A field can be requested while a replacement is built off-lock. Populate
// only the newly added paths before swapping the complete snapshot.
func (s *readerStore) installSnapshot(next readerSnapshot) error {
	return s.installSnapshotAt(next, "")
}

func (s *readerStore) installSnapshotAt(next readerSnapshot, version string) error {
	if next.objects == nil || next.objects.resource != s.resource {
		return fmt.Errorf("unexpected resource in reader snapshot")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for path, keys := range s.keys {
		if next.indexes[path] == nil {
			next.backfill(path, keys)
		}
	}
	previous := s.view.objects
	s.view = next
	s.observe(version, previous, nil, false, nil)
	return nil
}

func (s *readerStore) dynamicChange(obj *Object, deleted bool) (bool, map[string][]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var keys map[string][]string
	if len(s.view.indexes) != 0 {
		keys = make(map[string][]string, len(s.view.indexes))
	}
	var old *Object
	if s.progress != nil {
		old = s.view.objects.Get(obj.Name)
	}
	changed, err := s.view.apply(obj, deleted, keys)
	if err == nil && s.progress != nil {
		// Even a tombstone with no cached row can acknowledge a UID delete.
		s.observe(obj.ResourceVersion, nil, obj, deleted, old)
	}
	if !changed {
		return false, nil, err
	}
	return true, keys, nil
}
