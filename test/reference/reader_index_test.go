package main

import (
	"fmt"
	"slices"
	"sync"
	"testing"
)

func TestSupplementalIndexAuthorization(t *testing.T) {
	d, r, root := dynamicFixture(t)
	const path = "spec.groups"
	if r.IndexField(readerResource, path) == nil || r.IndexField(dynamicResource, path) == nil {
		t.Fatal("accepted a static or unrequested field index")
	}
	requireDynamicWatch(t, r, root, "red", false)
	if r.withDynamic(d, 1).IndexField(dynamicResource, path) == nil {
		t.Fatal("an unrelated controller indexed the shared store")
	}
	if r.IndexField(dynamicResource, "spec..bad") == nil {
		t.Fatal("accepted malformed field path")
	}
	if err := r.IndexField(dynamicResource, path); err != nil {
		t.Fatal(err)
	}
	item := dynamicItem("red", "1")
	item.Raw = []byte(`{"spec":{"groups":["a","a"]}}`)
	requireTriggers(t, d, informerUpdate{items: []*Object{item}}, r.root)
	requireDynamicWatch(t, r, root, "red", true)
	if err := r.IndexField(dynamicResource, path); err != nil {
		t.Fatal(err)
	}
	d.forget(0, root)
	if err := r.IndexField(dynamicResource, "metadata.name"); err != nil {
		t.Fatal(err)
	}
	result, err := r.List(dynamicResource, CacheQuery{Fields: map[string]string{path: "a", "metadata.name": "red"}})
	if err != nil || len(result) != 1 || result[0].Name != "red" {
		t.Fatalf("pinned index lookup: %v, %v", result, err)
	}
	if r.withDynamic(d, 0).IndexField(dynamicResource, path) == nil {
		t.Fatal("retired generation accessible to a fresh reader")
	}
}

func TestRuntimeIndexBackfillAndRouting(t *testing.T) {
	store, err := newReaderStore(readerResource, nil)
	if err != nil {
		t.Fatal(err)
	}
	reader := newCacheReader([]*readerStore{store})
	one := readerObject("pod", "1", `["red","red","blue"]`)
	if err := store.replace([]*Object{one}); err != nil {
		t.Fatal(err)
	}
	next := store.emptySnapshot()
	two := readerObject("pod", "2", `["a","b","a"]`)
	if err := next.change(two, false); err != nil {
		t.Fatal(err)
	}
	const path = "spec.groups"
	if err := store.indexField(path); err != nil {
		t.Fatal(err)
	}
	query := CacheQuery{Fields: map[string]string{path: "blue"}}
	requireReaderNames(t, reader, query, "pod")
	if err := store.installSnapshot(next); err != nil {
		t.Fatal(err)
	}
	requireReaderNames(t, reader, query)
	query.Fields[path] = "b"
	requireReaderNames(t, reader, query, "pod")
	three := readerObject("pod", "3", `["c","b"]`)
	changed, keys, err := store.dynamicChange(three, false)
	if err != nil || !changed || !slices.Equal(keys[path], []string{"a", "b", "c"}) {
		t.Fatalf("unexpected update keys: %v %v %v", changed, keys, err)
	}
	keys[path][0] = "changed"
	for _, test := range []struct {
		obj     *Object
		deleted bool
	}{{three, false}, {two, true}} {
		changed, keys, err = store.dynamicChange(test.obj, test.deleted)
		if err != nil || changed || keys != nil {
			t.Fatal("duplicate version or obsolete UID notified a root")
		}
	}
	three.Raw = nil
	changed, keys, err = store.dynamicChange(three, true)
	if err != nil || !changed || !slices.Equal(keys[path], []string{"b", "c"}) {
		t.Fatalf("metadata-only deletion dropped old keys: %v %v %v", changed, keys, err)
	}
	requireReaderNames(t, reader, query)
}

func TestRuntimeIndexDuringRelist(t *testing.T) {
	store, err := newReaderStore(readerResource, nil)
	if err != nil {
		t.Fatal(err)
	}
	var group sync.WaitGroup
	group.Go(func() {
		for n := range 64 {
			if err := store.replace([]*Object{readerObject("pod", fmt.Sprint(n), `"red"`)}); err != nil {
				t.Error(err)
				return
			}
		}
	})
	for n := range 32 {
		if err := store.indexField(fmt.Sprintf("spec.extra%d", n)); err != nil {
			t.Fatal(err)
		}
	}
	group.Wait()
	if len(store.view.indexes) != 32 {
		t.Fatal("lost runtime indexes while replacing snapshot")
	}
}
