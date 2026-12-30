package main

import (
	"slices"
	"testing"
)

func TestHandleRequests(t *testing.T) {
	root, secondary := readerResource, dynamicResource
	root.Namespace, secondary.Namespace = "dev+prod", "dev+prod"
	manager := Manager{Options: RunOptions{Watch: true, Cache: true}, ShareInformers: true}
	if err := manager.Register("keys", root, Controller{Name: "keys", Request: readKey(0)}); err != nil {
		t.Fatal(err)
	}
	var events []ObjectEvent
	handler := func(event ObjectEvent) []RequestKey {
		events = append(events, event)
		return []RequestKey{{Namespace: "dev", Name: "b"}, {Namespace: "dev", Name: "a"}, {Namespace: "dev", Name: "a"},
			{Namespace: "prod", Name: "outside"}, {Namespace: "dev", Name: "../bad"}, {Namespace: "dev", Name: ""}}
	}
	bad := secondary
	bad.Namespace = "dev"
	if manager.HandleRequests("keys", bad, handler) == nil || manager.HandleRequests("keys", secondary, nil) == nil ||
		manager.HandleRequests("keys", root, handler) == nil {
		t.Fatal("accepted invalid handler")
	}
	if err := manager.HandleRequests("keys", secondary, handler); err != nil {
		t.Fatal(err)
	}
	if manager.MapRequestField("keys", secondary, "metadata.name") == nil {
		t.Fatal("duplicate handler registration")
	}
	if err := manager.WatchPredicate("keys", secondary.Version, secondary.Kind, func(e ObjectEvent) bool {
		return e.New == nil || e.New.ResourceVersion != "2"
	}); err != nil {
		t.Fatal(err)
	}
	entry := manager.controllers[0]
	c := ownerChain{
		stores:   []*IndexedStore{NewIndexedStore(root), NewIndexedStore(secondary)},
		mappings: entry.mappings, watchFilters: entry.watchFilters,
	}
	if err := c.prepareMappings(); err != nil {
		t.Fatal(err)
	}
	expect := func(rv string, kind ObjectEventKind, accepted bool) {
		t.Helper()
		seen := len(events)
		q := &workQueue{defaultPriority: -100}
		obj := dynamicItem("secondary", rv)
		obj.Namespace, obj.UID = "dev", "event-uid"
		if err := c.deliver(q, 1, obj, kind); err != nil {
			t.Fatal(err)
		}
		if !accepted {
			if len(events) != seen || len(q.ready) != 0 {
				t.Fatal("filtered notification")
			}
			return
		}
		if len(events) != seen+1 || len(q.ready) != 2 || q.ready[0].key.Name != "a" || q.ready[1].key.Name != "b" ||
			q.ready[0].priority != -100 {
			t.Fatalf("events %d, keys %v", len(events), q.ready)
		}
	}
	expect("1", EventInitial, true)
	expect("2", EventAdded, false)
	expect("3", EventAdded, true)
	expect("3", EventAdded, false)
	expect("4", EventDeleted, true)
	expect("5", EventAdded, true)
	if err := c.replaceNamespace(&workQueue{}, 1, "dev", nil); err != nil {
		t.Fatal(err)
	}
	if len(events) != 5 || events[0].Kind != EventInitial || events[0].Old != nil ||
		events[1].Kind != EventUpdated || events[1].Old.ResourceVersion != "2" || events[1].New.ResourceVersion != "3" ||
		events[2].Kind != EventDeleted || events[2].Old.ResourceVersion != "4" || events[2].New != nil || events[2].DeleteStateUnknown ||
		events[3].Kind != EventAdded || events[4].Kind != EventLost || !events[4].DeleteStateUnknown || events[4].Old.ResourceVersion != "5" {
		t.Fatalf("wrong event sequence %v", events)
	}
}

func TestRequestHandlerFields(t *testing.T) {
	var routes []requestRoute
	for _, spec := range []string{"v1,ConfigMap,update-old,spec.before", "v1,Secret,create,metadata.name", "v1,ConfigMap,update-new,spec.after"} {
		var err error
		routes, err = addRequestRoute(routes, "dev", "--handle-request", spec)
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(routes) != 2 || routes[0].resource.Kind != "ConfigMap" || routes[1].resource.Kind != "Secret" {
		t.Fatal(routes)
	}
	if _, err := addRequestRoute(routes, "dev", "--handle-request", "v1,ConfigMap,update-new,spec.another"); err == nil {
		t.Fatal("duplicate phase")
	}
	old, current := dynamicItem("row", "1"), dynamicItem("row", "2")
	old.Raw = []byte(`{"spec":{"before":["old","repeat"]}}`)
	current.Raw = []byte(`{"spec":{"after":["new","repeat"]}}`)
	if keys := routes[0].keys(ObjectEvent{Kind: EventUpdated, Old: old, New: current}); !slices.Equal(keys, []RequestKey{
		{Namespace: "dev", Name: "old"}, {Namespace: "dev", Name: "repeat"}, {Namespace: "dev", Name: "new"}, {Namespace: "dev", Name: "repeat"},
	}) {
		t.Fatal(keys)
	}
}
