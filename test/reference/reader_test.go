package main

import (
	"fmt"
	"slices"
	"sync"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

var readerResource = Resource{"v1", "Pod", "dev"}

func readerObject(name, version, groups string) *Object {
	return &Object{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "dev", ResourceVersion: version, UID: types.UID(name + version),
			Labels: map[string]string{"app": "worker", "empty": ""},
		},
		Raw:  []byte(`{"spec":{"groups":` + groups + `,"node":"west"}}`),
		Data: map[string]string{"key": "value"},
	}
}

func readerFixture(t *testing.T, items ...*Object) (*readerStore, *CacheReader) {
	t.Helper()
	store, err := newReaderStore(readerResource, []string{"spec.groups", "spec.node", "metadata.name"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.replace(items); err != nil {
		t.Fatal(err)
	}
	return store, newCacheReader([]*readerStore{store})
}

func requireReaderNames(t *testing.T, reader *CacheReader, query CacheQuery, want ...string) {
	t.Helper()
	items, err := reader.List(readerResource, query)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, len(items))
	for i, obj := range items {
		names[i] = obj.Name
	}
	if !slices.Equal(names, want) {
		t.Fatalf("query %+v: got %v, want %v", query, names, want)
	}
}

func TestCacheReaderSelect(t *testing.T) {
	a := readerObject("a", "1", `["blue","blue","red","",null,42]`)
	b := readerObject("b", "1", `"red"`)
	delete(b.Labels, "empty")
	c := readerObject("c", "1", `"red"`)
	c.Labels["app"] = "server"
	_, reader := readerFixture(t, c, b, a)
	requireReaderNames(t, reader, CacheQuery{}, "a", "b", "c")
	query := CacheQuery{Fields: map[string]string{"spec.groups": "red", "spec.node": "west"}}
	requireReaderNames(t, reader, query, "a", "b", "c")
	query.Labels = map[string]string{"app": "worker", "empty": ""}
	requireReaderNames(t, reader, query, "a")
	query.Fields["metadata.name"] = "b"
	requireReaderNames(t, reader, query)
	query.Labels = nil
	requireReaderNames(t, reader, query, "b")
	query.Fields["spec.groups"] = ""
	requireReaderNames(t, reader, query)
	query.Fields["unknown"] = "missing"
	if _, err := reader.List(readerResource, query); err == nil {
		t.Fatal("unregistered field ignored on empty intersection")
	}
	if _, err := newReaderStore(readerResource, []string{"spec..invalid"}); err == nil {
		t.Fatal("malformed field accepted")
	}
	other := readerResource
	other.Namespace = "other"
	if _, err := reader.Get(other, "a"); err == nil {
		t.Fatal("unregistered namespace accepted")
	}
	if _, err := reader.List(other, CacheQuery{}); err == nil {
		t.Fatal("unregistered list source accepted")
	}
}

func TestCacheReaderIsolationAndUpdates(t *testing.T) {
	a := readerObject("a", "1", `"blue"`)
	store, reader := readerFixture(t, a)
	query := CacheQuery{Fields: map[string]string{"spec.groups": "blue"}}
	mutate := func(obj *Object) {
		obj.Labels["app"] = "changed"
		obj.Data["key"] = "changed"
		obj.Raw[0] = '!'
		obj.Name = "changed"
	}
	mutate(a)
	items, err := reader.List(readerResource, query)
	if err != nil || len(items) != 1 {
		t.Fatalf("expected one initial item, got %v, %v", items, err)
	}
	mutate(items[0])
	old, err := reader.Get(readerResource, "a")
	if err != nil || old == nil || old.Name != "a" || old.Labels["app"] != "worker" || old.Data["key"] != "value" || old.Raw[0] != '{' {
		t.Fatalf("cache mutated through inputs or results: %v, %v", old, err)
	}
	mutate(old)
	requireReaderNames(t, reader, query, "a")
	newer := readerObject("a", "2", `"red"`)
	if err := store.change(newer, false); err != nil {
		t.Fatal(err)
	}
	if err := store.change(readerObject("a", "2", `"blue"`), false); err != nil {
		t.Fatal(err)
	}
	if err := store.change(readerObject("a", "1", `"blue"`), true); err != nil {
		t.Fatal(err)
	}
	requireReaderNames(t, reader, query)
	query.Fields["spec.groups"] = "red"
	requireReaderNames(t, reader, query, "a")
	bad := readerObject("b", "1", `"blue"`)
	bad.Namespace = "other"
	if err := store.replace([]*Object{readerObject("c", "1", `"red"`), bad}); err == nil {
		t.Fatal("accepted invalid replacement")
	}
	requireReaderNames(t, reader, query, "a")
	if err := store.change(newer, true); err != nil {
		t.Fatal(err)
	}
	requireReaderNames(t, reader, query)
	if obj, err := reader.Get(readerResource, "a"); err != nil || obj != nil {
		t.Fatalf("cache miss returned %v, %v", obj, err)
	}
}

func TestCacheReaderAtomicRelist(t *testing.T) {
	pair := func(version string) []*Object {
		return []*Object{readerObject("b", version, `"red"`), readerObject("a", version, `"red"`)}
	}
	store, reader := readerFixture(t, pair("1")...)
	var group sync.WaitGroup
	group.Go(func() {
		for i := range 100 {
			if err := store.replace(pair(fmt.Sprint(i + 2))); err != nil {
				t.Error(err)
				return
			}
		}
	})
	query := CacheQuery{Fields: map[string]string{"spec.groups": "red"}}
	for range 100 {
		items, err := reader.List(readerResource, query)
		if err != nil || len(items) != 2 || items[0].ResourceVersion != items[1].ResourceVersion {
			t.Errorf("partial snapshot: %v, %v", items, err)
			break
		}
	}
	group.Wait()
}
