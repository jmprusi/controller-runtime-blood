package main

import (
	"sync/atomic"
	"testing"
)

func wildcardReaderFixture(t *testing.T) (*readerStore, *CacheReader, *Object, *Object) {
	t.Helper()
	dev := readerObject("same", "1", `"red"`)
	dev.Labels[enabled] = "true"
	prod := dev.DeepCopyObject().(*Object)
	prod.Namespace = "prod"
	prod.UID = "other"
	scope := Resource{"v1", "Pod", "*"}
	store, err := newReaderStore(scope, []string{"spec.groups", "metadata.name"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.replace([]*Object{prod, dev}); err != nil {
		t.Fatal(err)
	}
	return store, newCacheReader([]*readerStore{store}), dev, prod
}

func TestReaderNamespaceIsolation(t *testing.T) {
	store, reader, dev, prod := wildcardReaderFixture(t)
	all := store.resource
	production := Resource{"v1", "Pod", "prod"}
	if _, err := reader.Get(all, dev.Name); err == nil {
		t.Fatal("ambiguous wildcard Get")
	}
	if _, err := reader.CountMatches(all, WatchSet{}, CacheQuery{}); err == nil {
		t.Fatal("ambiguous wildcard CountMatches")
	}
	for _, ns := range []string{"", "dev/prod", "Bad"} {
		if _, err := reader.List(Resource{"v1", "Pod", ns}, CacheQuery{}); err == nil {
			t.Fatalf("invalid scope %q allowed", ns)
		}
	}
	query := CacheQuery{Fields: map[string]string{"metadata.name": "same", "spec.groups": "red"}}
	both, err := reader.List(all, query)
	if err != nil || len(both) != 2 || both[0].UID != dev.UID || both[1].UID != prod.UID {
		t.Fatalf("want ordered wildcard result, got %v, %v", both, err)
	}
	prodOnly, err := reader.List(production, query)
	if err != nil || len(prodOnly) != 1 || prodOnly[0].UID != prod.UID {
		t.Fatalf("filtered namespace leaked: %v, %v", prodOnly, err)
	}
	set := WatchSet{Names: []string{"same"}, Fields: map[string][]string{"spec.groups": {"red"}}}
	if got, err := reader.CountMatches(production, set, CacheQuery{}); err != nil || got != 1 {
		t.Fatalf("counted another namespace: %d, %v", got, err)
	}
	if err := store.indexField("spec.node"); err != nil {
		t.Fatal(err)
	}
	if got, err := reader.List(all, CacheQuery{Fields: map[string]string{"spec.node": "west"}}); err != nil || len(got) != 2 {
		t.Fatalf("backfill missed a namespace: %v, %v", got, err)
	}
	replacement := readerObject("same", "2", `"blue"`)
	if err := store.change(replacement, false); err != nil {
		t.Fatal(err)
	}
	if err := store.change(dev, true); err != nil {
		t.Fatal(err)
	}
	got, err := reader.Get(readerResource, "same")
	if err != nil || got == nil || got.UID != replacement.UID {
		t.Fatalf("stale delete affected replacement: %v, %v", got, err)
	}
	red, err := reader.List(all, query)
	if err != nil || len(red) != 1 || red[0].UID != prod.UID {
		t.Fatalf("replacement corrupted index: %v, %v", red, err)
	}
	if err := store.replace([]*Object{replacement}); err != nil {
		t.Fatal(err)
	}
	if got, err := reader.CountMatches(production, set, CacheQuery{}); err != nil || got != 0 {
		t.Fatalf("removed namespace leaked: %d, %v", got, err)
	}
}

func TestDynamicWildcardRootIsolation(t *testing.T) {
	store, reader, dev, prod := wildcardReaderFixture(t)
	d := newDynamicRegistry(t.Context(), []sourceKey{{resource: store.resource}}, &atomic.Int64{})
	reader = reader.withDynamic(d, 0)
	devReader, prodReader := reader.forRoot(dev), reader.forRoot(prod)
	other := Resource{"v1", "ConfigMap", "prod"}
	for _, invalid := range []Resource{readerResource, other, {"v1", "ConfigMap", "*"}} {
		if _, err := devReader.WatchObject(invalid, "one", dev); err == nil {
			t.Fatalf("accepted cross-namespace, wildcard or static target %+v", invalid)
		}
	}
	forged := prod.DeepCopyObject().(*Object)
	forged.UID = dev.UID
	if _, err := devReader.WatchObject(other, "one", forged); err == nil {
		t.Fatal("callback accepted another namespace's root")
	}
	pending, ready := slotReady(t, false), slotReady(t, true)
	pending(devReader.WatchObjectSlot(dynamicResource, "left", "one", dev))
	pending(prodReader.WatchObjectSlot(other, "left", "one", prod))
	if d.pending.Load() != 2 {
		t.Fatal("expected separate dynamic feeds")
	}
	devWake := slotTriggers(t, d, informerUpdate{}, 0)
	prodWake, err := d.publish(1, 2, informerUpdate{})
	if err != nil || len(prodWake) != 1 || prodWake[0].name != "prod/same" || devWake[0].name != "dev/same" {
		t.Fatalf("incorrect queue identities %v and %v: %v", devWake, prodWake, err)
	}
	if err := store.change(dev, true); err != nil {
		t.Fatal(err)
	}
	d.forget(0, dev)
	if d.valid(devWake[0]) || !d.valid(prodWake[0]) || d.current(0, 1) || !d.current(1, 2) {
		t.Fatal("removal affected another namespace")
	}
	pending(devReader.WatchObject(dynamicResource, "one", dev))
	ready(prodReader.UnwatchSlot(other, "left", prod))
	if len(d.byKey) != 0 || d.pending.Load() != 0 {
		t.Fatal("stale worker restored a subscription")
	}
}

func selectedReaderFixture(t *testing.T) (*CacheReader, *Object, *Object) {
	t.Helper()
	_, _, dev, prod := wildcardReaderFixture(t)
	staging := readerObject("same", "3", `"red"`)
	staging.Namespace = "dev-preview"
	var stores []*readerStore
	for _, root := range []*Object{prod, dev, staging} {
		store, err := newReaderStore(Resource{"v1", "Pod", root.Namespace}, []string{"spec.groups", "metadata.name"})
		if err != nil {
			t.Fatal(err)
		}
		if err := store.replace([]*Object{root}); err != nil {
			t.Fatal(err)
		}
		stores = append(stores, store)
	}
	return newCacheReader(stores), dev, prod
}

func TestReaderSelectedNamespaces(t *testing.T) {
	reader, dev, prod := selectedReaderFixture(t)
	query := CacheQuery{Fields: map[string]string{"spec.groups": "red", "metadata.name": "same"}}
	all := Resource{"v1", "Pod", "prod+dev+dev-preview"}
	got, err := reader.List(all, query)
	if err != nil || len(got) != 3 || got[0].Namespace != "dev-preview" || got[1].Namespace != "dev" || got[2].Namespace != "prod" {
		t.Fatalf("expected lexical namespace/name order, got %+v err=%v", got, err)
	}
	subset := Resource{"v1", "Pod", "prod+dev"}
	both, err := reader.List(subset, query)
	if err != nil || len(both) != 2 || both[0].UID != dev.UID || both[1].UID != prod.UID {
		t.Fatalf("subset returned %+v %v", both, err)
	}
	both[0].Labels[enabled] = "changed"
	if obj, err := reader.Get(readerResource, dev.Name); err != nil || obj == nil || obj.Labels[enabled] != "true" {
		t.Fatalf("returned mutable feed object: %v %v", obj, err)
	}
	if _, err := reader.Get(subset, "same"); err == nil {
		t.Fatal("ambiguous get succeeded")
	}
	if _, err := reader.Revisions(subset, []string{"same"}); err == nil {
		t.Fatal("ambiguous revisions succeeded")
	}
	if _, err := reader.CountMatches(subset, WatchSet{}, query); err == nil {
		t.Fatal("ambiguous count succeeded")
	}
	for _, ns := range []string{"*", "dev+other", "dev+dev", "dev+", "dev+*", "dev+-", "dev++prod", ""} {
		if got, err := reader.List(Resource{"v1", "Pod", ns}, query); err == nil || got != nil {
			t.Fatalf("returned partial or unauthorized selection %q: %v %v", ns, got, err)
		}
	}
	if err := reader.sources[readerResource].replace(nil); err != nil {
		t.Fatal(err)
	}
	items, err := reader.List(subset, query)
	if err != nil || len(items) != 1 || items[0].UID != prod.UID {
		t.Fatalf("relist corrupted sibling: %v %v", items, err)
	}
	_, wildcard, _, _ := wildcardReaderFixture(t)
	items, err = wildcard.List(Resource{"v1", "Pod", "dev+staging"}, query)
	if err != nil || len(items) != 1 || items[0].Namespace != "dev" {
		t.Fatalf("wildcard leaked unrelated namespace: %v %v", items, err)
	}
}

func TestDynamicSelectedRootIsolation(t *testing.T) {
	reader, dev, prod := selectedReaderFixture(t)
	root := Resource{"v1", "Pod", "prod+dev+dev-preview"}
	d := newDynamicRegistry(t.Context(), []sourceKey{{resource: root}}, &atomic.Int64{})
	reader = reader.withDynamic(d, 0)
	left, right := reader.forRoot(dev), reader.forRoot(prod)
	other := Resource{"v1", "ConfigMap", "prod"}
	for _, invalid := range []Resource{readerResource, other, {"v1", "ConfigMap", "dev+prod"}, {"v1", "ConfigMap", "*"}} {
		if _, err := left.WatchObject(invalid, "one", dev); err == nil {
			t.Fatalf("accepted invalid dependency: %+v", invalid)
		}
	}
	spoof := prod.DeepCopyObject().(*Object)
	spoof.UID = dev.UID
	if _, err := left.WatchObject(other, "one", spoof); err == nil {
		t.Fatal("spoofed root namespace")
	}
	pending, ready := slotReady(t, false), slotReady(t, true)
	pending(left.WatchObject(dynamicResource, "one", dev))
	pending(right.WatchObject(other, "one", prod))
	if d.pending.Load() != 2 {
		t.Fatal("expected independent feeds")
	}
	l, r := dynamicItem("one", "1"), dynamicItem("one", "2")
	r.Namespace = prod.Namespace
	wakeLeft := slotTriggers(t, d, informerUpdate{items: []*Object{l}}, 0)
	wakeRight, err := d.publish(1, 2, informerUpdate{items: []*Object{r}})
	if err != nil || len(wakeLeft) != 1 || len(wakeRight) != 1 || wakeLeft[0].name != "dev/same" || wakeRight[0].name != "prod/same" {
		t.Fatalf("mixed identities %v %v %v", wakeLeft, wakeRight, err)
	}
	items, err := reader.List(Resource{"v1", "ConfigMap", "prod+dev"}, CacheQuery{})
	if err != nil || len(items) != 2 || items[0].UID != l.UID || items[1].UID != r.UID {
		t.Fatalf("dynamic selection: %v %v", items, err)
	}
	replacement := dev.DeepCopyObject().(*Object)
	replacement.UID = "replaced"
	replacement.ResourceVersion = "2"
	if err := reader.sources[readerResource].change(replacement, false); err != nil {
		t.Fatal(err)
	}
	pending(left.WatchObject(dynamicResource, "stale", dev))
	d.observe(0, replacement)
	if d.valid(wakeLeft[0]) || !d.valid(wakeRight[0]) || d.current(0, 1) || !d.current(1, 2) {
		t.Fatal("replacement affected sibling namespace")
	}
	if items, err := reader.List(Resource{"v1", "ConfigMap", "prod+dev"}, CacheQuery{}); err == nil || items != nil {
		t.Fatalf("retired selection: %v %v", items, err)
	}
	ready(right.WatchObject(other, "", prod))
	if len(d.byKey) != 0 || d.pending.Load() != 0 {
		t.Fatal("leaked dynamic slots")
	}
}
