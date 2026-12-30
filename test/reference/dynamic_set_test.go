package main

import (
	"fmt"
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/watch"
)

func watchSetItem(name, rv, groups, zone string) *Object {
	item := dynamicItem(name, rv)
	item.Raw = []byte(fmt.Sprintf(`{"spec":{"groups":%s,"zone":%q}}`, groups, zone))
	return item
}

func setEvent(item *Object) informerUpdate {
	return informerUpdate{event: watch.Event{Type: watch.Modified, Object: item}}
}

func requireWatchSet(t *testing.T, r *CacheReader, root *Object, set WatchSet, want bool) {
	t.Helper()
	ready, err := r.WatchSet(dynamicResource, set, root)
	if err != nil || ready != want {
		t.Fatalf("watch set %+v: ready=%v, error=%v", set, ready, err)
	}
}

func TestDynamicWatchSetUnionAndBackfill(t *testing.T) {
	d, r, root := dynamicFixture(t)
	empty := WatchSet{Names: []string{"", ""}, Fields: map[string][]string{"spec.groups": {"", ""}}}
	requireWatchSet(t, r, root, empty, true)
	if len(d.requests) != 0 {
		t.Fatal("empty watch set started discovery")
	}

	// The collection is already synced for a name-only subscriber. Two
	// new indexes must cover the old snapshot before WatchSet returns.
	peer := r.withDynamic(d, 1).forRoot(root)
	requireDynamicWatch(t, peer, root, "overlap", false)
	initial := watchSetItem("overlap", "1", `["blue","red"]`, "west")
	requireTriggers(t, d, informerUpdate{items: []*Object{initial}}, peer.root)
	set := WatchSet{
		Names: []string{"overlap", "direct", "", "direct"},
		Fields: map[string][]string{
			"spec.groups": {"blue", "red", "", "blue"},
			"spec.zone":   {"west", "north", "west"},
			"spec.empty":  {""},
		},
	}
	requireWatchSet(t, r, root, set, true)
	if !slices.Equal(set.Names, []string{"overlap", "direct", "", "direct"}) ||
		!slices.Equal(set.Fields["spec.groups"], []string{"blue", "red", "", "blue"}) {
		t.Fatal("watch registration modified caller-owned values")
	}
	set.Names[1] = "mutated"
	set.Fields["spec.groups"][1] = "changed"
	query := CacheQuery{Fields: map[string]string{"spec.groups": "blue", "spec.zone": "west"}}
	items, err := r.List(dynamicResource, query)
	if err != nil || len(items) != 1 || items[0].Name != "overlap" {
		t.Fatalf("watch set backfill: %v, %v", items, err)
	}

	// A root matching by both names and several old/new field values is
	// delivered once. Each name or field also works independently.
	requireTriggers(t, d, setEvent(watchSetItem("overlap", "2", `["blue","blue","red"]`, "north")), r.root, peer.root)
	requireTriggers(t, d, setEvent(watchSetItem("direct", "1", `null`, "south")), r.root)
	requireTriggers(t, d, setEvent(watchSetItem("group-only", "1", `"red"`, "south")), r.root)
	requireTriggers(t, d, setEvent(watchSetItem("zone-only", "1", `null`, "west")), r.root)
	requireTriggers(t, d, setEvent(watchSetItem("mutated", "1", `"changed"`, "red")))
	requireTriggers(t, d, setEvent(watchSetItem("group-only", "2", `null`, "south")), r.root)
	requireTriggers(t, d, setEvent(watchSetItem("group-only", "3", `null`, "south")))
	requireWatchSet(t, r, root, empty, true)
	requireTriggers(t, d, setEvent(watchSetItem("overlap", "3", `"red"`, "west")), peer.root)
	if len(d.requests) != 1 {
		t.Fatal("name and field watches used different streams")
	}
	requireDynamicWatch(t, peer, root, "", true)
	if d.sources[0] != nil {
		t.Fatal("final unsubscribe retained the collection")
	}
}

func TestDynamicWatchSetAtomicRebind(t *testing.T) {
	d, r, root := dynamicFixture(t)
	original := WatchSet{Names: []string{"retain", "drop"}, Fields: map[string][]string{
		"spec.groups": {"blue", "red"}, "spec.zone": {"west", "north"},
	}}
	requireWatchSet(t, r, root, original, false)
	if len(d.requests) != 1 {
		t.Fatal("missing reservation")
	}
	req, ok := d.take(<-d.requests)
	if !ok {
		t.Fatal("watch set did not reserve a producer")
	}
	wakes, err := d.publish(req.index, req.generation, informerUpdate{})
	if err != nil || len(wakes) != 1 {
		t.Fatalf("initial miss: %v, %v", wakes, err)
	}
	equivalent := WatchSet{Names: []string{"drop", "retain", "drop", ""}, Fields: map[string][]string{
		"spec.zone": {"north", "west", "north"}, "spec.groups": {"red", "", "blue"}, "spec.empty": nil,
	}}
	requireWatchSet(t, r, root, equivalent, true)
	if !d.valid(wakes[0]) {
		t.Fatal("equivalent watch set invalidated a queued event")
	}

	for _, bad := range []WatchSet{
		{Names: []string{"changed", "../bad"}, Fields: map[string][]string{"spec.groups": {"added"}}},
		{Names: []string{"changed"}, Fields: map[string][]string{"spec.groups": {"added"}, "spec..invalid": {"bad"}}},
		{Fields: map[string][]string{"": {"bad"}}},
	} {
		if _, err := r.WatchSet(dynamicResource, bad, root); err == nil || !d.valid(wakes[0]) {
			t.Fatalf("invalid replacement accepted or previous dependency lost: %+v", bad)
		}
	}
	requireTriggers(t, d, setEvent(watchSetItem("changed", "1", `"added"`, "south")))
	requireTriggers(t, d, setEvent(watchSetItem("drop", "1", `null`, "south")), r.root)
	requireTriggers(t, d, setEvent(watchSetItem("old-field", "1", `"blue"`, "south")), r.root)

	next := WatchSet{Names: []string{"retain", "add"}, Fields: map[string][]string{
		"spec.groups": {"green", "red"}, "spec.zone": {"west", "east"},
	}}
	requireWatchSet(t, r, root, next, true)
	if d.valid(wakes[0]) || req.ctx.Err() != nil || len(d.requests) != 0 {
		t.Fatal("partial rebind retained stale notification or restarted the stream")
	}
	requireTriggers(t, d, setEvent(watchSetItem("drop", "2", `"blue"`, "north")))
	requireTriggers(t, d, setEvent(watchSetItem("retain", "1", `null`, "south")), r.root)
	requireTriggers(t, d, setEvent(watchSetItem("add", "1", `null`, "south")), r.root)
	requireTriggers(t, d, setEvent(watchSetItem("new-field", "1", `"green"`, "east")), r.root)
	requireTriggers(t, d, setEvent(watchSetItem("kept-field", "1", `"red"`, "west")), r.root)
	requireTriggers(t, d, informerUpdate{expired: true})
	requireTriggers(t, d, informerUpdate{}, r.root)
	requireWatchSet(t, r, root, WatchSet{}, true)
	if req.ctx.Err() == nil || d.current(req.index, req.generation) {
		t.Fatal("empty replacement did not retire the final watch")
	}
}
