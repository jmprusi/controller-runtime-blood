package main

import (
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

// WatchObjectSlot, WatchFieldSlot, and WatchSetSlot replace only the named
// slot on this root and resource. The original methods use an unnamed slot.
func (r *CacheReader) WatchObjectSlot(resource Resource, slot, name string, root *Object) (bool, error) {
	return r.WatchSetSlot(resource, slot, WatchSet{Names: []string{name}}, root)
}

func (r *CacheReader) WatchFieldSlot(resource Resource, slot, path string, values []string, root *Object) (bool, error) {
	return r.WatchSetSlot(resource, slot, WatchSet{Fields: map[string][]string{path: values}}, root)
}

func (r *CacheReader) WatchSetSlot(resource Resource, slot string, set WatchSet, root *Object) (bool, error) {
	if len(validation.IsDNS1123Label(slot)) != 0 {
		return false, fmt.Errorf("invalid watch slot name")
	}
	return r.watchSlot(resource, slot, set, root)
}

// UnwatchSlot is idempotent and keeps all other slots subscribed.
func (r *CacheReader) UnwatchSlot(resource Resource, slot string, root *Object) (bool, error) {
	return r.WatchSetSlot(resource, slot, WatchSet{}, root)
}

type dynamicSlot struct {
	matches  []dynamicMatch
	revision uint64
}

type dynamicEdge struct {
	root dynamicRoot
	slot string
}

func (dep dependency) slot(name string) dynamicSlot {
	if name == "" {
		return dep.primary
	}
	return dep.named[name]
}

func (s *dynamicSource) unlink(edge dynamicEdge, slot dynamicSlot) {
	for _, key := range slot.matches {
		delete(s.byMatch[key], edge)
		if len(s.byMatch[key]) == 0 {
			delete(s.byMatch, key)
		}
	}
}

func (d *dynamicRegistry) detachRoot(s *dynamicSource, root dynamicRoot, dep dependency) {
	d.inboxes[root.id].remove(s.trigger(root, dep))
	s.unlink(dynamicEdge{root, ""}, dep.primary)
	for name, slot := range dep.named {
		s.unlink(dynamicEdge{root, name}, slot)
	}
	delete(s.byRoot, root)
}

func (d *dynamicRegistry) setSlot(s *dynamicSource, root dynamicRoot, uid types.UID, name string, matches []dynamicMatch) {
	dep, exists := s.byRoot[root]
	if exists && dep.uid != uid {
		d.detachRoot(s, root, dep)
		dep = dependency{}
	}
	old := dep.slot(name)
	if slices.Equal(old.matches, matches) {
		return
	}
	edge := dynamicEdge{root, name}
	if old.revision != 0 {
		s.unlink(edge, old)
		if name == "" {
			dep.primary = dynamicSlot{}
		} else {
			delete(dep.named, name)
		}
		if dep.primary.revision == 0 && len(dep.named) == 0 {
			d.inboxes[root.id].remove(s.trigger(root, dep))
			delete(s.byRoot, root)
			dep = dependency{}
		} else {
			d.inboxes[root.id].removeSlot(s.trigger(root, dep), name)
		}
	}
	if len(matches) > 0 {
		s.revision++
		if dep.revision == 0 {
			dep.uid, dep.revision = uid, s.revision
		}
		slot := dynamicSlot{matches, s.revision}
		if name == "" {
			dep.primary = slot
		} else {
			if dep.named == nil {
				dep.named = make(map[string]dynamicSlot)
			}
			dep.named[name] = slot
		}
		for _, key := range matches {
			if s.byMatch[key] == nil {
				s.byMatch[key] = make(map[dynamicEdge]struct{})
			}
			s.byMatch[key][edge] = struct{}{}
		}
		s.requested[root.id] = true
	}
	if dep.revision != 0 {
		s.byRoot[root] = dep
	}
}

// A notification has one root ticket plus the matching slots' revisions.
// Rebinding one slot cannot invalidate a sibling's queued notification.
// The common unnamed-only case needs no additional allocation.
type slotRevisions map[string]uint64

func (dep dependency) matchesTrigger(t dynamicTrigger) bool {
	if t.slots == nil {
		return dep.primary.revision == t.revision
	}
	for name, revision := range *t.slots {
		if dep.slot(name).revision == revision {
			return true
		}
	}
	return false
}

func (t dynamicTrigger) ticket() dynamicTrigger {
	t.slots = nil
	return t
}

func (t *dynamicTrigger) include(name string, revision uint64, first bool) {
	if t.slots == nil {
		if name == "" && revision == t.revision {
			return
		}
		t.slots = &slotRevisions{}
		if !first {
			(*t.slots)[""] = t.revision
		}
	}
	(*t.slots)[name] = revision
}

func (s *dynamicSource) snapshotTrigger(root dynamicRoot, dep dependency) dynamicTrigger {
	t := s.trigger(root, dep)
	first := dep.primary.revision == 0
	if !first {
		t.include("", dep.primary.revision, true)
	}
	for name, slot := range dep.named {
		t.include(name, slot.revision, first)
		first = false
	}
	return t
}

func (s *dynamicSource) affected(name string, fields map[string][]string) []dynamicTrigger {
	var out []dynamicTrigger
	positions := make(map[dynamicRoot]int)
	add := func(match dynamicMatch) {
		for edge := range s.byMatch[match] {
			dep := s.byRoot[edge.root]
			i, seen := positions[edge.root]
			if !seen {
				i = len(out)
				positions[edge.root] = i
				out = append(out, s.trigger(edge.root, dep))
			}
			out[i].include(edge.slot, dep.slot(edge.slot).revision, !seen)
		}
	}
	add(dynamicMatch{all: true})
	add(dynamicMatch{value: name})
	for path, values := range fields {
		for _, value := range values {
			add(dynamicMatch{path: path, value: value})
		}
	}
	return out
}
