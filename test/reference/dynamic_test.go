package main

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"k8s.io/apimachinery/pkg/watch"
)

var dynamicResource = Resource{"v1", "ConfigMap", "dev"}

func dynamicItem(name, rv string) *Object {
	obj := readerObject(name, rv, "null")
	obj.Kind = dynamicResource.Kind
	return obj
}

func dynamicFixture(t *testing.T) (*dynamicRegistry, *CacheReader, *Object) {
	t.Helper()
	root := readerObject("root", "1", "null")
	root.Labels[enabled] = "true"
	_, reader := readerFixture(t, root)
	key := sourceKey{resource: readerResource, token: "one"}
	other := key
	other.token = "two"
	d := newDynamicRegistry(t.Context(), []sourceKey{key, key, other}, &atomic.Int64{})
	return d, reader.withDynamic(d, 0).forRoot(root), root
}

func requireDynamicWatch(t *testing.T, r *CacheReader, obj *Object, name string, want bool) {
	t.Helper()
	if ready, err := r.WatchObject(dynamicResource, name, obj); err != nil || ready != want {
		t.Fatalf("watch %q: ready=%v, error=%v", name, ready, err)
	}
}

func requireTriggers(t *testing.T, d *dynamicRegistry, u informerUpdate, want ...dynamicTrigger) {
	t.Helper()
	s := d.sources[0]
	if s == nil {
		t.Fatal("missing dynamic source")
	}
	got, err := d.publish(0, s.request.generation, u)
	for i, trigger := range got {
		if !d.valid(trigger) {
			t.Fatalf("published invalid trigger %+v", trigger)
		}
		got[i].generation, got[i].revision = 0, 0
	}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("triggers=%v, error=%v, want %v", got, err, want)
	}
}

func TestDynamicWatchSyncAndRouting(t *testing.T) {
	d, r, root := dynamicFixture(t)
	second := r.withDynamic(d, 1).forRoot(root)
	other := r.withDynamic(d, 2).forRoot(root)
	requireDynamicWatch(t, r, root, "", true)
	if len(d.requests) != 0 {
		t.Fatal("empty registration started a stream")
	}
	requireDynamicWatch(t, r, root, "red", false)
	if d.pending.Load() != 1 || len(d.requests) != 1 {
		t.Fatal("identical sources were not coalesced")
	}
	if _, err := r.Get(dynamicResource, "red"); err == nil {
		t.Fatal("unsynced source visible")
	}
	red := dynamicItem("red", "1")
	requireTriggers(t, d, informerUpdate{items: []*Object{red}}, r.root)
	if _, err := second.List(dynamicResource, CacheQuery{}); err == nil {
		t.Fatal("source visible to a nonrequesting registration sharing credentials")
	}
	requireDynamicWatch(t, second, root, "missing", true)
	requireTriggers(t, d, informerUpdate{items: []*Object{red}}, r.root, second.root)
	if item, err := second.Get(dynamicResource, "missing"); err != nil || item != nil {
		t.Fatalf("synced miss: %v, %v", item, err)
	}
	items, err := r.List(dynamicResource, CacheQuery{})
	if err != nil || len(items) != 1 || items[0].Name != "red" || d.pending.Load() != 0 {
		t.Fatalf("synced list: %v, %v", items, err)
	}
	if _, err := other.List(dynamicResource, CacheQuery{}); err == nil {
		t.Fatal("unregistered credentials read a shared cache")
	}
	event := func(kind watch.EventType, item *Object) informerUpdate {
		return informerUpdate{event: watch.Event{Type: kind, Object: item}}
	}
	requireTriggers(t, d, event(watch.Modified, red))
	requireTriggers(t, d, event(watch.Modified, dynamicItem("red", "2")), r.root)
	requireTriggers(t, d, event(watch.Deleted, red))
	requireDynamicWatch(t, r, root, "missing", true)
	requireTriggers(t, d, event(watch.Deleted, dynamicItem("red", "2")))
	requireTriggers(t, d, event(watch.Added, dynamicItem("missing", "3")), r.root, second.root)
	requireDynamicWatch(t, r, root, "", true)
	if item, err := r.Get(dynamicResource, "missing"); err != nil || item == nil {
		t.Fatal("in-flight worker lost read access after detaching")
	}
	requireTriggers(t, d, informerUpdate{expired: true})
	requireTriggers(t, d, informerUpdate{expired: true})
	if item, err := second.Get(dynamicResource, "missing"); err != nil || item == nil || d.pending.Load() != 1 {
		t.Fatalf("relist lost the preceding snapshot: %v, %v", item, err)
	}
	requireTriggers(t, d, informerUpdate{}, second.root)
	if d.pending.Load() != 0 {
		t.Fatal("relist did not restore readiness")
	}
	requireDynamicWatch(t, other, root, "red", false)
	if len(d.requests) != 2 {
		t.Fatal("credential boundaries must split dynamic sources")
	}
}

func TestDynamicRootIdentityAndCleanup(t *testing.T) {
	d, r, root := dynamicFixture(t)
	spoof := root.DeepCopyObject().(*Object)
	spoof.UID = "other"
	if _, err := r.WatchObject(dynamicResource, "a", spoof); err == nil {
		t.Fatal("accepted another worker's root")
	}
	for _, resource := range []Resource{readerResource, {"v1", "Pod", ""}, {"v1", "Pod", "other"}} {
		if _, err := r.WatchObject(resource, "a", root); err == nil {
			t.Fatalf("accepted out-of-scope resource %v", resource)
		}
	}
	if _, err := r.WatchObject(dynamicResource, "../bad", root); err == nil {
		t.Fatal("unsafe dependency name accepted")
	}
	requireDynamicWatch(t, r, root, "red", false)
	requireTriggers(t, d, informerUpdate{}, r.root)
	newer := root.DeepCopyObject().(*Object)
	newer.ResourceVersion = "42"
	requireDynamicWatch(t, r, newer, "blue", true)
	replacement := readerObject(root.Name, "2", "null")
	replacement.Labels[enabled] = "true"
	if err := r.sources[readerResource].change(replacement, false); err != nil {
		t.Fatal(err)
	}
	d.observe(0, replacement)
	requireDynamicWatch(t, r, root, "stale", false)
	if d.sources[0] != nil {
		t.Fatal("replacement retained old subscription")
	}
	next := r.forRoot(replacement)
	requireDynamicWatch(t, next, replacement, "red", false)
	d.forget(0, root)
	requireTriggers(t, d, informerUpdate{}, next.root)
	if err := r.sources[readerResource].change(replacement, true); err != nil {
		t.Fatal(err)
	}
	d.forget(0, replacement)
	requireDynamicWatch(t, next, replacement, "red", false)
	if d.sources[0] != nil {
		t.Fatal("late worker recreated a deleted root's subscription")
	}
}

func TestDynamicConcurrentRegistrationAndCapacity(t *testing.T) {
	d, r, root := dynamicFixture(t)
	var group sync.WaitGroup
	for range 32 {
		group.Go(func() {
			if ready, err := r.WatchObject(dynamicResource, "red", root); err != nil || ready {
				t.Errorf("registration ready=%v, err=%v", ready, err)
			}
		})
	}
	group.Wait()
	if len(d.requests) != 1 {
		t.Fatal("duplicate producers started")
	}
	for i := 1; i <= 32; i++ {
		resource := Resource{"v1", fmt.Sprintf("Resource%d", i), "dev"}
		_, err := r.WatchObject(resource, "red", root)
		if (err != nil) != (i == 32) {
			t.Fatalf("extra resource %d: %v", i, err)
		}
	}
	if d.pending.Load() != 32 || len(d.requests) != 32 {
		t.Fatal("source limit changed pending reservations")
	}
}

func TestDynamicEvictionAndLateDelivery(t *testing.T) {
	d, r, root := dynamicFixture(t)
	requireDynamicWatch(t, r, root, "red", false)
	request, ok := d.take(<-d.requests)
	if !ok {
		t.Fatal("missing first reservation")
	}
	wakes, err := d.publish(request.index, request.generation, informerUpdate{items: []*Object{dynamicItem("red", "1")}})
	if err != nil || len(wakes) != 1 || !d.valid(wakes[0]) {
		t.Fatalf("first wake %v, %v", wakes, err)
	}
	requireDynamicWatch(t, r, root, "blue", true)
	if d.valid(wakes[0]) || request.ctx.Err() != nil || len(d.requests) != 0 {
		t.Fatal("rebind scheduled another stream or retained outdated wake")
	}
	requireDynamicWatch(t, r, root, "red", true)
	requireTriggers(t, d, informerUpdate{expired: true})
	// A second callback removes the final edge during a relist.
	worker := r.forRoot(root)
	requireDynamicWatch(t, worker, root, "", true)
	if request.ctx.Err() == nil || d.pending.Load() != 0 || d.current(request.index, request.generation) || d.valid(wakes[0]) {
		t.Fatal("retirement left a live stream, pending readiness, or stale delivery")
	}
	if _, err := worker.Get(dynamicResource, "red"); err == nil {
		t.Fatal("retired source still globally readable")
	}
	requireDynamicWatch(t, worker, root, "red", false)
	next, ok := d.take(<-d.requests)
	if !ok || next.index != request.index || next.generation == request.generation {
		t.Fatal("slot was not recycled safely")
	}
	for _, late := range []informerUpdate{
		{expired: true}, {items: []*Object{nil}}, {items: []*Object{dynamicItem("red", "late")}},
		{event: watch.Event{Type: watch.Deleted, Object: dynamicItem("red", "1")}},
	} {
		got, err := d.publish(request.index, request.generation, late)
		if err != nil || len(got) != 0 || d.pending.Load() != 1 {
			t.Fatalf("stale publication: %v, %v", got, err)
		}
	}
	requireTriggers(t, d, informerUpdate{items: []*Object{dynamicItem("red", "2")}}, worker.root)
	if item, err := r.Get(dynamicResource, "red"); err != nil || item == nil || item.ResourceVersion != "1" {
		t.Fatalf("lost callback pin: %v, %v", item, err)
	}
	if item, err := worker.Get(dynamicResource, "red"); err != nil || item == nil || item.ResourceVersion != "2" {
		t.Fatalf("wrong replacement: %v, %v", item, err)
	}
}

func TestDynamicUnconsumedWakeCoalesces(t *testing.T) {
	d, r, root := dynamicFixture(t)
	for i := range 96 {
		resource := Resource{"v1", fmt.Sprintf("Resource%d", i), "dev"}
		if ready, err := r.WatchObject(resource, "red", root); err != nil || ready {
			t.Fatalf("reserve %d: %v, %v", i, ready, err)
		}
		if ready, err := r.WatchObject(resource, "", root); err != nil || !ready {
			t.Fatalf("detach %d: %v, %v", i, ready, err)
		}
	}
	if len(d.requests) != 1 || d.pending.Load() != 0 || len(d.byKey) != 0 {
		t.Fatal("churn retained unused sources or pending readiness")
	}
	requireDynamicWatch(t, r, root, "red", false)
	request, ok := d.take(<-d.requests)
	if !ok || request.resource != dynamicResource || len(d.requests) != 0 {
		t.Fatal("coalesced wake did not resolve latest source")
	}
}
