package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"k8s.io/apimachinery/pkg/types"
)

// The readerStore mutex protects both cache contents and progress. Keep one
// floor per lagging key, never a history of all the keys ever observed.
// Reserve space before issuing writes so a stuck watch cannot grow this
// map indefinitely or silently drop a successful write.
const maxCacheWrites = 4096

type cacheProgress struct {
	metrics  *consistencyMetrics
	observed int64
	active   map[*cacheWrite]struct{}
	pending  map[string]int64
	deletes  map[cacheDelete]int64
	changed  chan struct{}
	// A dynamic producer has a separate lifetime from its callback pins.
	// Closing retired wakes waiters on both in-flight and completed writes.
	retired chan struct{}
}

type cacheDelete struct {
	key string
	uid types.UID
}

type writeFloor struct {
	revision int64
	deleted  types.UID
}

type cacheWrite struct {
	store          *readerStore
	target         Resource
	key            string
	uid            types.UID
	before         int64
	observedDelete bool
	done           chan struct{}
	floor          writeFloor
}

func cacheRevision(rv string) int64 {
	if len(rv) == 0 || rv[0] < '0' || rv[0] > '9' {
		return 0
	}
	n, err := strconv.ParseInt(rv, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

// WithoutReadYourWrites skips the wait for this read view. It still reads
// this registration's cache, with the same scope, selectors and indexes.
func (r *CacheReader) WithoutReadYourWrites() *CacheReader {
	if r == nil {
		return nil
	}
	copy := *r
	copy.waitContext = nil
	return &copy
}

// WithoutReadYourWrites leaves mutations through the returned client out
// of the write barrier. It does not change any pending reads or writes.
func (c *OperatorClient) WithoutReadYourWrites() *OperatorClient {
	copy := *c
	copy.writes = nil
	return &copy
}

func (r *CacheReader) attempt(ctx context.Context) *CacheReader {
	if r == nil || r.waitContext == nil {
		return r
	}
	view := *r
	view.waitContext = ctx
	return &view
}

func (r *CacheReader) beginWrite(op operation, data []byte) (*cacheWrite, error) {
	if r == nil {
		return nil, nil
	}
	return r.beginRequest(r.waitContext, &op, data)
}

// beginRequest operates on the worker's copy of the operation. Only a
// UID-less named DELETE needs a read barrier and a private DeleteOptions.
func (r *CacheReader) beginRequest(ctx context.Context, op *operation, data []byte) (*cacheWrite, error) {
	if r == nil || r.waitContext == nil || op.dryRun || (!op.hasBody() && !op.deletes()) ||
		(op.subresource != "" && op.subresource != "status") {
		return nil, nil
	}
	if op.deletes() && op.deleteOptions != nil && len(op.deleteOptions.DryRun) != 0 {
		return nil, nil
	}
	target := Resource{Version: op.version, Kind: op.kind, Namespace: op.namespace}
	store := r.staticSource(target)
	if store == nil && r.dynamic != nil && r.dynamic.consistent {
		// The writer belongs to the registration, not a stale callback pin.
		// Never attach to a cold source, a different principal, or a cache
		// the registration has never requested. No subscription is created.
		d := r.dynamic
		d.mu.Lock()
		if index, ok := d.byKey[d.key(r.id, target)]; ok {
			s := d.sources[index]
			if s.ready && s.requested[r.id] {
				store = s.store
			}
		}
		d.mu.Unlock()
	}
	if store == nil || store.progress == nil {
		return nil, nil
	}

	name := op.name
	var uid types.UID
	if op.verb == "create" {
		var obj struct{ Metadata struct{ Name string } }
		if err := json.Unmarshal(data, &obj); err != nil {
			return nil, err
		}
		name = obj.Metadata.Name
	}
	if op.verb == "delete-collection" {
		return nil, fmt.Errorf("read-your-writes requires named deletes on a tracked collection")
	}
	key := ""
	if name != "" {
		key = store.resource.key(target.Namespace, name)
	}
	if op.verb == "delete" {
		if opts := op.deleteOptions; opts != nil && opts.Preconditions != nil && opts.Preconditions.UID != nil {
			uid = *opts.Preconditions.UID
		}
		if uid == "" {
			if err := store.wait(ctx, key); err != nil {
				return nil, err
			}
		}
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	p := store.progress
	var before int64
	if op.verb == "delete" && uid == "" {
		// Read and reserve under the same lock as watch delivery. A UID
		// precondition protects the replacement even when DELETE races it.
		select {
		case <-p.retired:
			return nil, retiredFeedError(ctx)
		default:
		}
		obj := store.view.objects.Get(key)
		if obj == nil || obj.UID == "" || obj.Name != name || obj.Namespace != target.Namespace ||
			obj.Kind != target.Kind || obj.APIVersion != target.Version {
			return nil, fmt.Errorf("read-your-writes delete requires a cached object with UID")
		}
		uid, before = obj.UID, cacheRevision(obj.ResourceVersion)
		op.deleteOptions = op.deleteOptions.DeepCopy()
		if err := op.setDeleteOption("--precondition-uid", string(uid)); err != nil {
			return nil, err
		}
	}
	if len(p.active)+len(p.pending)+len(p.deletes) >= maxCacheWrites {
		return nil, fmt.Errorf("too many unobserved writes for %s", target.Kind)
	}
	if p.active == nil {
		p.active = make(map[*cacheWrite]struct{})
	}
	w := &cacheWrite{store: store, target: target, key: key, uid: uid, before: before, done: make(chan struct{})}
	if uid != "" && op.deleteOptions.Preconditions.ResourceVersion != nil {
		w.before = cacheRevision(*op.deleteOptions.Preconditions.ResourceVersion)
	}
	// A generateName POST has no key until the response. A concurrent
	// Get conservatively waits for that POST to identify the affected key.
	p.active[w] = struct{}{}
	return w, nil
}

func (w *cacheWrite) acknowledged(raw []byte) (string, writeFloor, error) {
	var obj Object
	if len(raw) != 0 {
		if err := json.Unmarshal(raw, &obj); err != nil {
			return "", writeFloor{}, err
		}
	}
	if w.uid != "" && (len(raw) == 0 || obj.Kind == "Status") {
		return w.key, writeFloor{deleted: w.uid}, nil
	}
	key := w.store.resource.key(obj.Namespace, obj.Name)
	if obj.APIVersion != w.target.Version || obj.Kind != w.target.Kind || obj.Namespace != w.target.Namespace ||
		!validObjectName(obj.Name) || w.key != "" && key != w.key || w.uid != "" && w.uid != obj.UID {
		return "", writeFloor{}, fmt.Errorf("unexpected write acknowledgement identity")
	}
	if w.uid != "" && obj.ResourceVersion == "" {
		return key, writeFloor{deleted: w.uid}, nil
	}
	rv := cacheRevision(obj.ResourceVersion)
	if rv == 0 {
		return "", writeFloor{}, fmt.Errorf("read-your-writes requires a positive numeric resourceVersion")
	}
	return key, writeFloor{revision: rv}, nil
}

// Always release in-flight readers, including on validation or HTTP errors.
// A watch may have already observed the write while its reply was in transit.
func (w *cacheWrite) finish(raw []byte, err error) error {
	if w == nil {
		return err
	}
	var key string
	var floor writeFloor
	if err == nil {
		key, floor, err = w.acknowledged(raw)
	}
	return w.release(key, floor, err)
}

func (w *cacheWrite) release(key string, floor writeFloor, err error) error {
	s := w.store
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.progress
	delete(p.active, w)
	defer close(w.done)
	if err != nil {
		return err
	}
	w.key, w.floor = key, floor
	if floor.revision > p.observed {
		if p.pending == nil {
			p.pending = make(map[string]int64)
		}
		p.pending[key] = max(p.pending[key], floor.revision)
	}
	if floor.deleted != "" && !w.observedDelete {
		if p.deletes == nil {
			p.deletes = make(map[cacheDelete]int64)
		}
		p.deletes[cacheDelete{key, floor.deleted}] = w.before
	}
	return nil
}

// An empty cache at DELETE acknowledgement does not prove absence: an
// earlier ADDED may still be in transit. A matching tombstone or transition
// away from a known UID, even before acknowledgement, proves removal.
func (s *readerStore) removed(confirmed bool, target cacheDelete, before int64, previous *IndexedStore, event *Object, deleted bool, old *Object) bool {
	if previous != nil {
		prev, next := previous.Get(target.key), s.view.objects.Get(target.key)
		return (confirmed || prev != nil && prev.UID == target.uid) && (next == nil || next.UID != target.uid)
	}
	if s.resource.key(event.Namespace, event.Name) != target.key {
		return false
	}
	if deleted {
		return event.UID == target.uid || event.UID == "" && old != nil && old.UID == target.uid
	}
	return event.UID != "" && event.UID != target.uid &&
		(old != nil && old.UID == target.uid || confirmed && before > 0 && cacheRevision(event.ResourceVersion) > before)
}

// Run under the store lock after the event or complete relist commits.
// A stale tombstone can identify an old deleted UID but cannot advance
// the feed's observed RV past the actual replacement in our cache.
func (s *readerStore) observe(rv string, previous *IndexedStore, event *Object, deleted bool, old *Object) {
	p := s.progress
	if p == nil {
		return
	}
	if !deleted || old == nil || event.UID == "" || old.UID == event.UID {
		p.observed = max(p.observed, cacheRevision(rv))
	}
	for key, minimum := range p.pending {
		if p.observed >= minimum {
			delete(p.pending, key)
		}
	}
	for w := range p.active {
		if w.uid != "" && s.removed(false, cacheDelete{w.key, w.uid}, w.before, previous, event, deleted, old) {
			w.observedDelete = true
		}
	}
	for target, before := range p.deletes {
		if s.removed(true, target, before, previous, event, deleted, old) {
			delete(p.deletes, target)
		}
	}
	if p.changed != nil {
		close(p.changed)
		p.changed = nil
	}
}

func retiredFeedError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return &APIError{Code: 503, Reason: "DynamicFeedRetired", Message: "dynamic cache retired before write confirmation"}
}

// Snapshot preceding writes once, excluding writes which start later.
// An empty key selects the entire physical feed (List).
func (s *readerStore) wait(ctx context.Context, key string) error {
	if ctx == nil || s.progress == nil {
		return nil
	}
	if metrics := s.progress.metrics; metrics != nil {
		return metrics.wait(ctx, s, key)
	}
	return s.await(ctx, key)
}

func (s *readerStore) await(ctx context.Context, key string) error {
	s.mu.Lock()
	p := s.progress
	var active []*cacheWrite
	for w := range p.active {
		if key == "" || w.key == "" || key == w.key {
			active = append(active, w)
		}
	}
	minimum := p.pending[key]
	if key == "" {
		for _, rv := range p.pending {
			minimum = max(minimum, rv)
		}
	}
	var deletes []cacheDelete
	for target := range p.deletes {
		if key == "" || key == target.key {
			deletes = append(deletes, target)
		}
	}
	if len(active) == 0 && len(deletes) == 0 && minimum <= p.observed {
		s.mu.Unlock()
		return ctx.Err()
	}
	s.mu.Unlock()
	for _, w := range active {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.retired:
			return retiredFeedError(ctx)
		case <-w.done:
			if key == "" || key == w.key {
				minimum = max(minimum, w.floor.revision)
				if w.floor.deleted != "" {
					deletes = append(deletes, cacheDelete{w.key, w.floor.deleted})
				}
			}
		}
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		select {
		case <-p.retired:
			return retiredFeedError(ctx)
		default:
		}
		s.mu.Lock()
		waiting := p.observed < minimum
		for _, target := range deletes {
			if _, pending := p.deletes[target]; pending {
				waiting = true
				break
			}
		}
		if !waiting {
			s.mu.Unlock()
			return nil
		}
		if p.changed == nil {
			p.changed = make(chan struct{})
		}
		changed := p.changed
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.retired:
			return retiredFeedError(ctx)
		case <-changed:
		}
	}
}
