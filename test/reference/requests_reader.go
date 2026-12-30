package main

// Bind only the observed identity, not an object snapshot. A key can be
// enqueued after deletion or independently of a watch. Those callbacks
// still receive the reader, without authority to create a dependency.
func (r *CacheReader) forRequest(req Request) (Request, *CacheReader) {
	req.ObservedUID = ""
	if r == nil || r.dynamic == nil {
		return req, r
	}
	bound := *r
	bound.root = dynamicTrigger{}
	bound.pins = nil
	if store := r.staticSource(req.Resource); store != nil {
		key := store.resource.key(req.Resource.Namespace, req.Name)
		store.mu.RLock()
		if obj := store.view.objects.Get(key); obj != nil {
			req.ObservedUID = obj.UID
		}
		store.mu.RUnlock()
	}
	if req.ObservedUID != "" {
		scope := r.dynamic.keys[r.id].resource
		bound.root = dynamicTrigger{id: r.id, name: scope.key(req.Resource.Namespace, req.Name), uid: req.ObservedUID}
	}
	return req, &bound
}

func (r *CacheReader) releaseRequest() {
	r.dynamic.mu.Lock()
	r.pins = nil
	r.dynamic.mu.Unlock()
}
