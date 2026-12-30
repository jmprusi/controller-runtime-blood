package main

import (
	"slices"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestWatchFilterComposition(t *testing.T) {
	m := Manager{Options: RunOptions{Watch: true, Cache: true}}
	for _, spec := range []string{"a,v1,Pod,dev,message", "b,v1,Pod,dev,owner"} {
		if err := m.registerSample(spec); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.WatchFilter("a", "v1", "ConfigMap", "delete"); err == nil {
		t.Fatal("filter must follow registration")
	}
	for _, name := range []string{"a", "b"} {
		if err := m.Owns(name, "v1", "ConfigMap"); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.selectWatchFilters([]string{"a,v1,ConfigMap,update", "a,v1,ConfigMap,unknown-delete", "b,v1,ConfigMap,create"}); err != nil {
		t.Fatal(err)
	}
	if err := m.WatchPredicate("a", "v1", "ConfigMap", LabelsChanged); err != nil {
		t.Fatal(err)
	}
	for _, spec := range []string{"a,v1,Pod,delete", "a,v1,ConfigMap,update", "b,v1,ConfigMap,bad", "b,v1,ConfigMap", "other,v1,ConfigMap,labels"} {
		if err := m.selectWatchFilters([]string{spec}); err == nil {
			t.Fatalf("accepted %q", spec)
		}
	}
	if m.WatchPredicate("a", "v1", "ConfigMap", GenerationChanged) == nil || m.WatchPredicate("b", "v1", "ConfigMap", nil) == nil {
		t.Fatal("expected duplicate and nil predicates rejected")
	}
	first := m.controllers[0].watchFilters[dynamicResource.kindKey()]
	second := m.controllers[1].watchFilters[dynamicResource.kindKey()]
	old := dynamicItem("target", "1")
	current := old.DeepCopyObject().(*Object)
	current.ResourceVersion = "2"
	update := ObjectEvent{Kind: EventUpdated, Old: old, New: current}
	if first.accepts(update) || second.accepts(update) {
		t.Fatal("ignored custom or built-in filter")
	}
	current.Labels["k"] = "v"
	if !first.accepts(update) || second.accepts(update) {
		t.Fatal("unexpected registration overlap")
	}
	for _, kind := range []ObjectEventKind{EventInitial, EventAdded, EventDeleted, EventLost} {
		e := ObjectEvent{Kind: kind, DeleteStateUnknown: kind == EventLost}
		if first.accepts(e) != (kind == EventLost) || second.accepts(e) != (kind == EventInitial || kind == EventAdded) {
			t.Fatalf("unexpected match for %v", kind)
		}
	}
}

func TestWatchPredicateSnapshotsAndSuppressedIndexes(t *testing.T) {
	var seen []ObjectEvent
	allow := false
	filter := &watchFilter{custom: func(e ObjectEvent) bool {
		seen = append(seen, e)
		return allow
	}}
	target := func(o *Object) []string { return []string{o.Labels["target"]} }
	byName := func(o *Object) []string { return []string{o.Name} }
	c := ownerChain{
		initial:      true,
		watchFilters: map[Resource]*watchFilter{dynamicResource.kindKey(): filter},
		source:       source{Mirror: Mirror{binding: &Binding{resource: readerResource}}},
		stores:       []*IndexedStore{NewIndexedStore(readerResource), NewIndexedStore(dynamicResource)},
		mappings:     []FieldMapping{{Resource: dynamicResource, eventKeys: target, rootKeys: byName}},
	}
	if err := c.prepareMappings(); err != nil {
		t.Fatal(err)
	}
	root := readerObject("root", "1", "null")
	root.Labels[enabled] = "true"
	if err := c.stores[0].Put(root); err != nil {
		t.Fatal(err)
	}
	roots := c.mappingState[0].roots
	roots.Put(root)
	events := c.mappingState[0].events
	q := &workQueue{}
	a := dynamicItem("side", "3")
	a.Labels["target"] = "ignored"
	b := a.DeepCopyObject().(*Object)
	b.Labels["target"] = "root"
	b.ResourceVersion = "4"
	d := b.DeepCopyObject().(*Object)
	d.ResourceVersion = "5"
	d.Labels["target"] = "other"
	if err := c.replace(q, 1, []*Object{a}); err != nil {
		t.Fatal(err)
	}
	c.initial = false
	for _, obj := range []*Object{a, b, b} {
		if err := c.change(q, 1, obj, false); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.change(q, 1, dynamicItem("side", "6"), true); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 2 || seen[0].Kind != EventInitial || seen[0].New != a || seen[0].Old != nil ||
		seen[1].Kind != EventUpdated || seen[1].Old != a || seen[1].New != b ||
		c.stores[1].Get("side") != b || !slices.Equal(events.byName["side"], []string{"root"}) || len(q.keys) != 0 {
		t.Fatalf("suppressed updates lost or stale events admitted: %+v", seen)
	}
	allow = true
	if err := c.change(q, 1, d, false); err != nil {
		t.Fatal(err)
	}
	if state := q.keys[client.ObjectKeyFromObject(root)]; state == nil || state.liveUID != root.UID {
		t.Fatal("lost old association after filtered update")
	}
	q = &workQueue{}
	allow = false
	if err := c.replace(q, 1, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.change(q, 1, a, true); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 5 || seen[3].Kind != EventLost || !seen[3].DeleteStateUnknown || seen[3].Old != d || seen[3].New != nil ||
		seen[4].Kind != EventDeleted || seen[4].DeleteStateUnknown || seen[4].Old != a || len(q.keys) != 0 ||
		c.stores[1].Get("side") != nil || len(events.byName) != 0 {
		t.Fatalf("incorrect relist or explicit tombstone processing: %+v", seen)
	}
}
