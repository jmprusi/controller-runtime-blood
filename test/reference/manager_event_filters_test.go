package main

import (
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestManagerEventFilterRegistration(t *testing.T) {
	m := Manager{Options: RunOptions{Watch: true, Cache: true}}
	for _, spec := range []string{"a,v1,Pod,dev,message", "b,v1,Pod,dev,owner"} {
		if err := m.registerSample(spec); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.selectEventFilters([]string{"a,generation", "a,labels", "b,annotations"}); err != nil {
		t.Fatal(err)
	}
	old := readerObject("pod", "1", "null")
	obj := old.DeepCopyObject().(*Object)
	obj.ResourceVersion = "2"
	event := ObjectEvent{Kind: EventUpdated, Old: old, New: obj}
	first, second := m.controllers[0].policy.Filter, m.controllers[1].policy.Filter
	if first(event) || second(event) {
		t.Fatal("admitted resource version only update")
	}
	obj.Labels["app"] = "changed"
	if !first(event) || second(event) {
		t.Fatal("registration filters leaked")
	}
	obj.Labels = old.Labels
	obj.Generation = 2
	if !first(event) || second(event) {
		t.Fatal("generation match was lost")
	}
	obj.UID = "new"
	if !first(event) || !second(event) {
		t.Fatal("UID replacement suppressed")
	}
	for _, invalid := range [][]string{{"other,labels"}, {"a,labels", "a,labels"}, {"a,labels,annotations"}, {"a"}, {"a,"}, {",generation"}} {
		if m.selectEventFilters(invalid) == nil {
			t.Fatalf("accepted %v", invalid)
		}
	}
	m.Options.Cache = false
	if m.selectEventFilters([]string{"a,labels"}) == nil {
		t.Fatal("accepted uncached manager filter")
	}
}

func TestManagerEventFilterSuppressedRelink(t *testing.T) {
	policy, err := sampleController("message")
	if err != nil {
		t.Fatal(err)
	}
	policy.Filter = GenerationChanged
	m := Manager{}
	if err := m.Register("a", readerResource, policy); err != nil {
		t.Fatal(err)
	}
	if err := m.MapFields("a", "v1", "ConfigMap", "metadata.name", "spec.groups"); err != nil {
		t.Fatal(err)
	}
	chain := ownerChain{
		source: source{
			Mirror: Mirror{binding: &Binding{resource: readerResource}, controllers: []Controller{policy}},
			store:  map[client.ObjectKey]*Object{},
		},
		stores:   []*IndexedStore{NewIndexedStore(readerResource), NewIndexedStore(dynamicResource)},
		mappings: m.controllers[0].mappings,
	}
	if err := chain.prepareMappings(); err != nil {
		t.Fatal(err)
	}
	if !chain.schedules() {
		t.Fatal("uncached event loop would lose previous snapshots")
	}
	q := &workQueue{}
	root := readerObject("pod", "1", `"red"`)
	root.Labels[enabled] = "true"
	key := client.ObjectKeyFromObject(root)
	change := func(level int, item *Object) {
		t.Helper()
		if err := chain.change(q, level, item, false); err != nil {
			t.Fatal(err)
		}
	}
	change(0, root)
	change(1, dynamicItem("blue", "1"))
	updated := root.DeepCopyObject().(*Object)
	updated.Raw = []byte(`{"spec":{"groups":"blue","message":"repair"}}`)
	updated.ResourceVersion = "2"
	change(0, updated)
	change(1, dynamicItem("red", "1"))
	if len(q.keys) != 0 || chain.store[key] != updated {
		t.Fatal("suppression skipped cache or retained old join")
	}
	change(1, dynamicItem("blue", "2"))
	if q.keys[key] == nil || q.keys[key].liveUID != root.UID {
		t.Fatal("new join failed to route")
	}
	q = &workQueue{}
	accepted := updated.DeepCopyObject().(*Object)
	accepted.Generation++
	accepted.ResourceVersion = "3"
	change(0, accepted)
	if q.keys[key] == nil || q.keys[key].liveUID != "" {
		t.Fatal("admitted generation change failed to repair suppressed drift from cache")
	}
}

func TestManagerEventFilterWithoutWorkerCache(t *testing.T) {
	root := readerObject("pod", "1", "null")
	root.Labels[enabled] = "true"
	policy, err := sampleController("message")
	if err != nil {
		t.Fatal(err)
	}
	var updates []string
	policy.Filter = func(e ObjectEvent) bool {
		if e.Kind == EventUpdated {
			updates = append(updates, e.Old.ResourceVersion)
		}
		return GenerationChanged(e)
	}
	s := source{Mirror: Mirror{binding: &Binding{resource: readerResource}, controllers: []Controller{policy}}}
	q := &workQueue{}
	if err := s.observe(q, root); err != nil || len(q.keys) != 0 {
		t.Fatal("one-shot initial filter evaluated incorrectly", err)
	}
	c := ownerChain{source: s, stores: []*IndexedStore{NewIndexedStore(readerResource)}}
	if err := c.change(q, 0, root, false); err != nil {
		t.Fatal(err)
	}
	next := root.DeepCopyObject().(*Object)
	next.Raw = []byte(`{"spec":{"message":"repair"}}`)
	next.ResourceVersion = "2"
	if err := c.change(q, 0, next, false); err != nil || len(q.keys) != 0 {
		t.Fatal("suppressed live update", err)
	}
	last := next.DeepCopyObject().(*Object)
	last.ResourceVersion = "3"
	last.Generation++
	if err := c.change(q, 0, last, false); err != nil {
		t.Fatal(err)
	}
	if c.store != nil || len(q.keys) != 1 || len(updates) != 2 || updates[0] != "1" || updates[1] != "2" {
		t.Fatalf("live-read updates lost their preceding snapshot: %v", updates)
	}
}
