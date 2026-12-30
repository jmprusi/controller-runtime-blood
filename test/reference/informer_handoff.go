package main

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// A cold controller may need a feed that a standby already watches. Until
// it subscribes, keep only the latest immutable object per key. Switch
// atomically from this snapshot to an ordered stream at the point of join.
// No requests, deletes or other historical notifications are replayed.
type informerHandoff struct {
	mu      sync.Mutex
	ready   bool
	joined  bool
	notify  chan struct{}
	updates chan informerUpdate
	objects map[client.ObjectKey]*Object
	version string
}

func newInformerHandoff() *informerHandoff {
	return &informerHandoff{notify: make(chan struct{}, 1), updates: make(chan informerUpdate, 128)}
}

func (m Manager) sharedHandoffs(bindings [][]*Binding, early, late uint64) (map[sourceKey]*informerHandoff, error) {
	if !m.ShareInformers || early == 0 || late == 0 {
		return nil, nil
	}
	phases := map[sourceKey]uint8{}
	for id, chain := range bindings {
		phase := uint8(1)
		if late&(uint64(1)<<id) != 0 {
			phase = 2
		}
		for level, logical := range chain {
			parts, err := m.controllers[id].planBindings(logical)
			if err != nil {
				return nil, err
			}
			for _, b := range parts {
				key := m.keyFor(b, level)
				phases[key] |= phase
				if len(phases) > 4096 {
					return nil, fmt.Errorf("manager supports at most 4096 distinct static feeds")
				}
			}
		}
	}
	out := map[sourceKey]*informerHandoff{}
	for key, phase := range phases {
		if phase == 3 {
			out[key] = newInformerHandoff()
		}
	}
	return out, nil
}

func (h *informerHandoff) install(items []*Object, version string) {
	next := make(map[client.ObjectKey]*Object, len(items))
	for _, obj := range items {
		next[client.ObjectKeyFromObject(obj)] = obj
	}
	h.objects, h.version, h.ready = next, version, true
	select {
	case h.notify <- struct{}{}:
	default:
	}
}

func (h *informerHandoff) update(ctx context.Context, u informerUpdate) bool {
	h.mu.Lock()
	if h.joined {
		h.mu.Unlock()
		select {
		case <-ctx.Done():
			return false
		case h.updates <- u:
			return true
		}
	}
	defer h.mu.Unlock()
	switch {
	case u.expired:
		h.ready = false
		h.objects = nil
	case u.event.Object == nil:
		h.install(u.items, u.version)
	case h.ready:
		obj := u.event.Object.(*Object)
		key := client.ObjectKeyFromObject(obj)
		old := h.objects[key]
		if u.event.Type == watch.Deleted {
			if old != nil && (obj.UID == "" || obj.UID == old.UID) {
				delete(h.objects, key)
			}
		} else if old == nil || obj.ResourceVersion != old.ResourceVersion {
			h.objects[key] = obj
		}
		h.version = obj.ResourceVersion
	}
	return true
}

func (h *informerHandoff) join(ctx context.Context) ([]*Object, string, error) {
	for {
		h.mu.Lock()
		if h.joined {
			h.mu.Unlock()
			return nil, "", fmt.Errorf("informer already joined")
		}
		if h.ready {
			h.joined = true
			snapshot, version := h.objects, h.version
			h.objects = nil
			h.mu.Unlock()
			items := slices.Collect(maps.Values(snapshot))
			slices.SortFunc(items, func(a, b *Object) int {
				if c := strings.Compare(a.Namespace, b.Namespace); c != 0 {
					return c
				}
				return strings.Compare(a.Name, b.Name)
			})
			return items, version, nil
		}
		h.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, "", context.Cause(ctx)
		case <-h.notify:
		}
	}
}

func (f *sharedFeed) initialSnapshot(ctx context.Context) ([]*Object, string, error) {
	if f.follow != nil {
		return f.follow.join(ctx)
	}
	return f.binding.snapshot(ctx, f.sinks[0].level)
}

func (f *sharedFeed) seedHandoff(ctx context.Context, items []*Object) {
	if f.forward != nil {
		f.forward.update(ctx, informerUpdate{items: items, version: f.version})
	}
}

func (f *sharedFeed) followWatch(ctx context.Context, initial func([]*Object) bool, emit func(informerUpdate) bool) error {
	if initial != nil {
		items, _, err := f.follow.join(ctx)
		if err != nil {
			return err
		}
		if !initial(items) {
			return nil
		}
	}
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case next := <-f.follow.updates:
			if !emit(next) {
				return nil
			}
		}
	}
}
