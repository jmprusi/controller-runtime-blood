package main

import "testing"

func TestCallbackIndex(t *testing.T) {
	_, _, dev, prod := wildcardReaderFixture(t)
	root := Resource{"v1", "Pod", "*"}
	m := Manager{controllers: []registration{{name: "a", resource: root}, {name: "b", resource: root}}}
	derived := func(obj *Object) []string {
		keys := []string{"", obj.Name, obj.Namespace + "-" + obj.Labels["app"], obj.Name}
		obj.Labels["app"] = "mutated"
		return keys
	}
	const alias = "@derived"
	if err := m.IndexFunc("a", root, alias, derived); err != nil {
		t.Fatal(err)
	}
	if err := m.IndexFunc("b", root, alias, func(obj *Object) []string { return []string{string(obj.UID)} }); err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{
		m.IndexFunc("a", root, alias, derived),
		m.IndexFunc("a", root, "@missing", nil),
		m.IndexFunc("a", root, "@Bad", derived),
		m.IndexFunc("a", root, "metadata.name", derived),
		m.IndexFunc("a", root, "@", derived),
		m.IndexFunc("a", Resource{"v1", "Pod", "dev"}, "@different", derived),
		m.IndexFunc("unknown", root, alias, derived),
	} {
		if err == nil {
			t.Fatal("invalid index accepted")
		}
	}

	feed := sharedFeed{binding: &Binding{resource: root}, initial: []*Object{dev, prod}, paths: []string{"spec.groups"}}
	for id, entry := range m.controllers {
		feed.addCallbacks(id, entry.callbacks[root])
	}
	store, err := feed.newStore()
	if err != nil {
		t.Fatal(err)
	}
	r := newCacheReader([]*readerStore{store})
	check := func(id int, key string, want int) {
		t.Helper()
		r.id = id
		query := CacheQuery{Fields: map[string]string{alias: key, "spec.groups": "red"}, Labels: map[string]string{"app": "worker"}}
		items, err := r.List(root, query)
		if err != nil || len(items) != want || query.Fields[alias] != key {
			t.Fatalf("id %d key %q expected %d, got %d: %v", id, key, want, len(items), err)
		}
	}
	check(0, dev.Name, 2)
	check(0, "dev-worker", 1)
	check(0, "", 0)
	check(1, dev.Name, 0)
	check(1, string(prod.UID), 1)
	r.id = 0
	set := WatchSet{Fields: map[string][]string{alias: {dev.Name, "dev-worker"}}}
	if got, err := r.CountMatches(Resource{"v1", "Pod", "dev"}, set, CacheQuery{Fields: map[string]string{alias: "dev-worker"}}); err != nil || got != 1 {
		t.Fatalf("union: %d %v", got, err)
	}
	for _, id := range []int{0, 2} {
		r.id = id
		fields := map[string]string{alias: dev.Name, privateAlias(0, alias): dev.Name}
		if _, err := r.List(root, CacheQuery{Fields: fields}); err == nil {
			t.Fatal("forged alias accepted")
		}
	}
	if _, err := r.List(root, CacheQuery{Fields: map[string]string{alias: dev.Name}}); err == nil {
		t.Fatal("private index leaked")
	}
	if _, err := r.CountMatches(Resource{"v1", "Pod", "dev"}, set, CacheQuery{}); err == nil {
		t.Fatal("private count leaked")
	}
	changed := dev.DeepCopyObject().(*Object)
	changed.ResourceVersion = "2"
	changed.UID = "new"
	changed.Labels["app"] = "other"
	if err := store.change(changed, false); err != nil {
		t.Fatal(err)
	}
	if err := store.change(dev, true); err != nil {
		t.Fatal(err)
	}
	check(0, "dev-worker", 0)
	r.id = 0
	if rows, err := r.List(root, CacheQuery{Fields: map[string]string{alias: "dev-other"}}); err != nil || len(rows) != 1 {
		t.Fatalf("stale delete: %d %v", len(rows), err)
	}
	if err := store.replace([]*Object{dev}); err != nil {
		t.Fatal(err)
	}
	check(0, "dev-worker", 1)
	check(1, string(prod.UID), 0)
	if err := store.change(dev, true); err != nil {
		t.Fatal(err)
	}
	check(0, dev.Name, 0)
}
