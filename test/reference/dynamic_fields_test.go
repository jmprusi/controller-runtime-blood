package main

import (
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/watch"
)

func dynamicFieldItem(rv, groups string) *Object {
	item := dynamicItem("cfg", rv)
	item.Raw = []byte(`{"spec":{"groups":` + groups + `,"zone":"west"}}`)
	return item
}

func requireFieldWatch(t *testing.T, r *CacheReader, root *Object, values []string, want bool) {
	t.Helper()
	got, err := r.WatchField(dynamicResource, "spec.groups", values, root)
	if err != nil || got != want {
		t.Fatalf("field watch %q: ready=%v, error=%v", values, got, err)
	}
}

func TestDynamicFieldRoutesOldAndNewValues(t *testing.T) {
	d, r, a := dynamicFixture(t)
	b := readerObject("second", "1", "null")
	b.Labels[enabled] = "true"
	if err := r.sources[readerResource].change(b, false); err != nil {
		t.Fatal(err)
	}
	second := r.forRoot(b)
	named := r.withDynamic(d, 1).forRoot(a)
	requireDynamicWatch(t, named, a, "cfg", false)
	requireTriggers(t, d, informerUpdate{items: []*Object{dynamicFieldItem("1", `"red"`)}}, named.root)
	values := []string{"red", "blue", "", "red"}
	requireFieldWatch(t, r, a, values, true)
	if !slices.Equal(values, []string{"red", "blue", "", "red"}) {
		t.Fatal("mutated caller-owned values")
	}
	values[0] = "changed"
	requireFieldWatch(t, second, b, []string{"green"}, true)
	if err := r.IndexField(dynamicResource, "spec.zone"); err != nil {
		t.Fatal(err)
	}
	query := CacheQuery{Fields: map[string]string{"spec.groups": "red", "spec.zone": "west"}}
	items, err := r.List(dynamicResource, query)
	if err != nil || len(items) != 1 || items[0].Name != "cfg" {
		t.Fatalf("field backfill: %v, %v", items, err)
	}
	event := func(kind watch.EventType, item *Object) informerUpdate {
		return informerUpdate{event: watch.Event{Type: kind, Object: item}}
	}
	moved := dynamicFieldItem("2", `["green","blue","blue"]`)
	requireTriggers(t, d, event(watch.Modified, moved), r.root, second.root, named.root)
	requireTriggers(t, d, event(watch.Modified, moved))
	green := dynamicFieldItem("3", `"green"`)
	requireTriggers(t, d, event(watch.Modified, green), r.root, second.root, named.root)
	labels := dynamicFieldItem("4", `"green"`)
	labels.Labels["app"] = "changed"
	requireTriggers(t, d, event(watch.Modified, labels), second.root, named.root)
	requireTriggers(t, d, event(watch.Deleted, green))
	tombstone := dynamicFieldItem("4", `"red"`)
	requireTriggers(t, d, event(watch.Deleted, tombstone), second.root, named.root)
	requireTriggers(t, d, event(watch.Added, dynamicFieldItem("5", `"other"`)), named.root)
	requireTriggers(t, d, informerUpdate{expired: true})
	requireTriggers(t, d, informerUpdate{items: []*Object{dynamicFieldItem("6", `"red"`)}}, r.root, second.root, named.root)
	items, err = r.List(dynamicResource, query)
	if err != nil || len(items) != 1 || items[0].ResourceVersion != "6" {
		t.Fatalf("relist lost indexed fields: %v, %v", items, err)
	}
	if len(d.requests) != 1 {
		t.Fatal("field subscribers started additional streams")
	}
}

func TestDynamicFieldRebindAndEviction(t *testing.T) {
	d, r, root := dynamicFixture(t)
	requireFieldWatch(t, r, root, []string{"", ""}, true)
	if len(d.requests) != 0 {
		t.Fatal("empty watch started discovery")
	}
	if _, err := r.WatchField(dynamicResource, "spec..bad", nil, root); err == nil {
		t.Fatal("accepted invalid field path")
	}
	requireFieldWatch(t, r, root, []string{"red", "blue"}, false)
	req, ok := d.take(<-d.requests)
	if !ok {
		t.Fatal("missing reservation")
	}
	wakes, err := d.publish(req.index, req.generation, informerUpdate{})
	if err != nil || len(wakes) != 1 {
		t.Fatalf("initial: %v, %v", wakes, err)
	}
	requireFieldWatch(t, r, root, []string{"blue", "red", "red", ""}, true)
	if !d.valid(wakes[0]) {
		t.Fatal("equivalent watch invalidated queued trigger")
	}
	requireDynamicWatch(t, r, root, "other", true)
	requireFieldWatch(t, r, root, []string{"blue", "red"}, true)
	if d.valid(wakes[0]) || req.ctx.Err() != nil || len(d.requests) != 0 {
		t.Fatal("stale notification accepted or stream restarted on rebind")
	}
	if _, err := r.WatchField(dynamicResource, "bad[]", []string{"blue"}, root); err == nil {
		t.Fatal("accepted malformed replacement path")
	}
	requireTriggers(t, d, informerUpdate{event: watch.Event{Type: watch.Added, Object: dynamicFieldItem("1", `"blue"`)}}, r.root)
	requireFieldWatch(t, r, root, nil, true)
	if req.ctx.Err() == nil || d.current(req.index, req.generation) {
		t.Fatal("field source not evicted")
	}
	if _, err := r.List(dynamicResource, CacheQuery{}); err == nil {
		t.Fatal("removed field source still accessible")
	}
}
