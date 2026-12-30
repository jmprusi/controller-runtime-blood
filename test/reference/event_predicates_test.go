package main

import (
	"context"
	"slices"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestRootEventFilterIsIndependentOfRouting(t *testing.T) {
	root := readerObject("key", "1", "null")
	key := client.ObjectKeyFromObject(root)
	var seen []ObjectEventKind
	filter := func(e ObjectEvent) bool {
		seen = append(seen, e.Kind)
		if e.Kind == EventUpdated && (e.Old != root || e.New.ResourceVersion != "2") {
			t.Fatal("update lost its preceding snapshot")
		}
		return false
	}
	byName := func(o *Object) []string { return []string{o.Name} }
	request := func(context.Context, Request, *OperatorClient, *CacheReader) (reconcile.Result, error) {
		return reconcile.Result{}, nil
	}
	chain := ownerChain{
		initial: true,
		source: source{
			Mirror: Mirror{
				binding:     &Binding{resource: readerResource},
				controllers: []Controller{{Request: request, Filter: filter}},
				options:     RunOptions{requestController: "keys"},
			},
			store: map[client.ObjectKey]*Object{},
		},
		stores:   []*IndexedStore{NewIndexedStore(readerResource), NewIndexedStore(dynamicResource)},
		mappings: []FieldMapping{{Resource: dynamicResource, eventKeys: byName, rootKeys: byName}},
	}
	if err := chain.prepareMappings(); err != nil {
		t.Fatal(err)
	}
	q := &workQueue{}
	if err := chain.replace(q, 0, []*Object{root}); err != nil {
		t.Fatal(err)
	}
	chain.initial = false
	next := root.DeepCopyObject().(*Object)
	next.ResourceVersion = "2"
	if err := chain.change(q, 0, next, false); err != nil {
		t.Fatal(err)
	}
	if len(q.keys) != 0 || chain.store[key] != next {
		t.Fatal("filter enqueued work or blocked cache refresh")
	}
	if err := chain.change(q, 1, dynamicItem("key", "3"), false); err != nil || q.keys[key] == nil {
		t.Fatal("filtered root was unavailable for a secondary notification", err)
	}
	q = &workQueue{}
	if err := chain.replace(q, 0, nil); err != nil {
		t.Fatal(err)
	}
	if err := chain.change(q, 0, next, false); err != nil {
		t.Fatal(err)
	}
	q = &workQueue{} // reappearance can itself match an existing secondary
	if err := chain.change(q, 0, next, true); err != nil {
		t.Fatal(err)
	}
	want := []ObjectEventKind{EventInitial, EventUpdated, EventLost, EventAdded, EventDeleted}
	if !slices.Equal(seen, want) || len(q.keys) != 0 || chain.store[key] != nil {
		t.Fatalf("got events %v and ready keys %v", seen, q.ready)
	}
}

func TestEventPredicateComposition(t *testing.T) {
	left := &Object{}
	right := &Object{}
	event := ObjectEvent{Kind: EventUpdated, Old: left, New: right}
	right.Labels = map[string]string{}
	if AnyEvent(LabelsChanged, GenerationChanged)(event) {
		t.Fatal("empty and absent maps should match")
	}
	right.Labels["key"] = ""
	if !AnyEvent(LabelsChanged, GenerationChanged)(event) || AllEvents(LabelsChanged, GenerationChanged)(event) {
		t.Fatal("expected only a label change")
	}
	right.Generation++
	if !AllEvents(LabelsChanged, GenerationChanged)(event) {
		t.Fatal("expected both changes")
	}
}
