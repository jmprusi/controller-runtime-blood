package main

import (
	"testing"

	"k8s.io/apimachinery/pkg/watch"
)

func TestDynamicReadCollectionSlots(t *testing.T) {
	d, reader, root := dynamicFixture(t)
	peer := reader.withDynamic(d, 1).forRoot(root)
	items, ready, err := reader.ReadCollection(dynamicResource, "members", CacheQuery{}, root)
	if items != nil || ready || err != nil {
		t.Fatalf("cold collection: %v %v %v", items, ready, err)
	}
	if row, ready, err := peer.ReadObject(dynamicResource, "", "all", root); err != nil || ready || row != nil {
		t.Fatalf("cold object: %v %v %v", row, ready, err)
	}
	slotTriggers(t, d, informerUpdate{}, 0, 1)
	if row, ready, err := peer.ReadObject(dynamicResource, "", "all", root); err != nil || !ready || row != nil {
		t.Fatalf("missing object: %v %v %v", row, ready, err)
	}
	if items, ready, err = reader.ReadCollection(dynamicResource, "members", CacheQuery{}, root); err != nil || !ready || len(items) != 0 {
		t.Fatalf("confirmed empty collection: %v %v %v", items, ready, err)
	}
	a := watchSetItem("all", "1", `["x","y"]`, "west")
	b := watchSetItem("other", "1", `"x"`, "west")
	b.Labels["app"] = "elsewhere"
	slotTriggers(t, d, setEvent(b), 0)
	trigger := slotTriggers(t, d, setEvent(a), 0, 1)
	query := CacheQuery{Labels: map[string]string{"app": "worker"}, Fields: map[string]string{"spec.groups": "y", "spec.zone": "west"}}
	items, ready, err = reader.ReadCollection(dynamicResource, "members", query, root)
	if err != nil || !ready || len(items) != 1 || items[0].Name != "all" || !d.valid(trigger[0]) {
		t.Fatalf("automatic index and stable all-member slot: %v %v %v", items, ready, err)
	}
	items[0].Name = "changed"
	if row, ready, err := peer.ReadObject(dynamicResource, "", "all", root); err != nil || !ready || row == nil || row.Name != "all" {
		t.Fatalf("present object: %v %v %v", row, ready, err)
	}
	ok := slotReady(t, true)
	ok(reader.WatchFieldSlot(dynamicResource, "field", "spec.groups", []string{"y", "*"}, root))
	ok(reader.WatchObjectSlot(dynamicResource, "name", "all", root))
	slotTriggers(t, d, setEvent(a)) // no change
	next := watchSetItem("all", "2", `"z"`, "east")
	overlap := slotTriggers(t, d, setEvent(next), 0, 1)
	ok(reader.UnwatchSlot(dynamicResource, "members", root))
	ok(reader.UnwatchSlot(dynamicResource, "name", root))
	if d.valid(trigger[0]) || !d.valid(overlap[0]) {
		t.Fatal("slot invalidation lost the match on old field values")
	}
	slotTriggers(t, d, setEvent(watchSetItem("other", "2", `"z"`, "west")))
	ok(reader.WatchCollection(dynamicResource, "members", root))
	slotTriggers(t, d, informerUpdate{event: watch.Event{Type: watch.Deleted, Object: a}}) // stale UID
	slotTriggers(t, d, informerUpdate{event: watch.Event{Type: watch.Deleted, Object: next}}, 0, 1)
	if len(d.requests) != 1 {
		t.Fatal("name, field and collection subscriptions did not share the feed")
	}
}

func TestDynamicReadCollectionRelistAndCleanup(t *testing.T) {
	d, reader, root := dynamicFixture(t)
	slotReady(t, false)(reader.WatchCollection(dynamicResource, "", root))
	first := slotTriggers(t, d, informerUpdate{items: []*Object{dynamicItem("row", "1")}}, 0)[0]
	if _, _, err := reader.ReadCollection(dynamicResource, "", CacheQuery{Fields: map[string]string{"a[]": "x"}}, root); err == nil {
		t.Fatal("invalid field query succeeded")
	}
	if _, err := reader.WatchCollection(dynamicResource, "bad.slot", root); err == nil || !d.valid(first) {
		t.Fatal("bad registration changed an existing slot")
	}
	slotTriggers(t, d, informerUpdate{expired: true})
	if rows, ready, err := reader.ReadCollection(dynamicResource, "", CacheQuery{}, root); err != nil || !ready || len(rows) != 1 {
		t.Fatal("relist hid the last complete snapshot")
	}
	slotTriggers(t, d, informerUpdate{}, 0)
	if rows, ready, err := reader.ReadCollection(dynamicResource, "", CacheQuery{}, root); err != nil || !ready || len(rows) != 0 {
		t.Fatal("relist did not replace the previous snapshot")
	}
	if row, ready, err := reader.ReadObject(dynamicResource, "", "", root); err != nil || !ready || row != nil || d.sources[0] != nil {
		t.Fatal("empty name did not release the collection")
	}
	slotReady(t, false)(reader.WatchCollection(dynamicResource, "again", root))
	if d.valid(first) || d.sources[0].request.generation == first.generation {
		t.Fatal("a reused producer accepted a prior generation")
	}
	roots := reader.staticSource(readerResource)
	if err := roots.change(root, true); err != nil {
		t.Fatal(err)
	}
	d.forget(0, root)
	if _, ready, err := reader.ReadCollection(dynamicResource, "", CacheQuery{}, root); err != nil || ready || d.sources[0] != nil {
		t.Fatal("stale worker re-created an evicted stream")
	}
}
