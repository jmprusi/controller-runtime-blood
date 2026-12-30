package main

import (
	"sync/atomic"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestExplicitMappingScopesAndCache(t *testing.T) {
	root := Resource{"v1", "Pod", "dev"}
	target := Resource{"v1", "ConfigMap", "shared"}
	m := Manager{}
	policy, err := sampleController("message")
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Register("pods", root, policy); err != nil {
		t.Fatal(err)
	}
	mapSource := func(r Resource) error {
		return m.MapFieldsFrom("pods", r, "metadata.name", "spec.config")
	}
	if err := mapSource(target); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []Resource{
		{"v1", "Pod", "elsewhere"}, {"v1", "Secret", "bad/ns"},
		{"v1", "ConfigMap", "*"}, {"v1", "ConfigMap", ""},
	} {
		if mapSource(invalid) == nil {
			t.Fatalf("accepted conflicting or invalid source %+v", invalid)
		}
	}
	if m.Owns("pods", "v1", "ConfigMap") == nil || m.MapFields("pods", "v1", "ConfigMap", "spec.a", "spec.b") == nil {
		t.Fatal("duplicate implicit resource accepted")
	}
	if err := m.Owns("pods", "v1", "Secret"); err != nil {
		t.Fatal(err)
	}
	if mapSource(Resource{"v1", "Secret", "elsewhere"}) == nil {
		t.Fatal("duplicate owned kind")
	}
	if m.IndexField("pods", "v1", "ConfigMap", "spec.node") == nil {
		t.Fatal("inferred unauthorized namespace")
	}
	if err := m.IndexFieldFrom("pods", target, "spec.node"); err != nil {
		t.Fatal(err)
	}
	if m.IndexFieldFrom("pods", target, "spec.node") == nil {
		t.Fatal("duplicate field")
	}

	pod := readerObject("pod", "1", "null")
	pod.Labels[enabled] = "true"
	roots, _ := readerFixture(t, pod)
	configs, err := newReaderStore(target, m.controllers[0].indexes[target])
	if err != nil {
		t.Fatal(err)
	}
	item := dynamicItem("same", "1")
	item.Namespace = "shared"
	if err := configs.change(item, false); err != nil {
		t.Fatal(err)
	}
	reader := newCacheReader([]*readerStore{roots, configs})
	if got, err := reader.List(target, CacheQuery{Fields: map[string]string{"spec.node": "west"}}); err != nil || len(got) != 1 {
		t.Fatalf("explicit cache lookup failed: %v %v", got, err)
	}
	for _, ns := range []string{"dev", "*", ""} {
		if _, err := reader.List(Resource{"v1", "ConfigMap", ns}, CacheQuery{}); err == nil {
			t.Fatalf("explicit source widened to namespace %q", ns)
		}
	}
	registry := newDynamicRegistry(t.Context(), []sourceKey{{resource: root}}, &atomic.Int64{})
	r := reader.withDynamic(registry, 0).forRoot(pod)
	if _, err := r.WatchObject(dynamicResource, "same", pod); err == nil {
		t.Fatal("dynamic watch duplicated explicit source")
	}
}

func TestExplicitMappingWildcardRelist(t *testing.T) {
	root := Resource{"lab.example/v1", "Person", "*"}
	owned := Resource{"apps/v1", "Deployment", "*"}
	target := Resource{"v1", "ConfigMap", "*"}
	policy, err := sampleController("message")
	if err != nil {
		t.Fatal(err)
	}
	manager := Manager{}
	if err := manager.Register("roots", root, policy); err != nil {
		t.Fatal(err)
	}
	if err := manager.Owns("roots", owned.Version, owned.Kind); err != nil {
		t.Fatal(err)
	}
	extract := func(obj *Object) []string { return []string{"", obj.Labels["group"], obj.Labels["group"]} }
	if err := manager.MapFrom("roots", target, extract, extract); err != nil {
		t.Fatal(err)
	}
	chain := ownerChain{
		source:  source{Mirror: Mirror{binding: &Binding{resource: root}, controllers: []Controller{policy}}, namespace: "*", store: map[client.ObjectKey]*Object{}},
		stores:  []*IndexedStore{NewIndexedStore(root), NewIndexedStore(owned), NewIndexedStore(target)},
		parents: manager.controllers[0].parents, mappings: manager.controllers[0].mappings,
	}
	if err := chain.prepareMappings(); err != nil {
		t.Fatal(err)
	}
	item := func(r Resource, ns, group string) *Object {
		return &Object{TypeMeta: metav1.TypeMeta{APIVersion: r.Version, Kind: r.Kind},
			ObjectMeta: metav1.ObjectMeta{Name: "same", Namespace: ns, UID: types.UID(ns + r.Kind), ResourceVersion: "1",
				Labels: map[string]string{enabled: "true", "group": group}}}
	}
	expect := func(q *workQueue, roots ...*Object) {
		t.Helper()
		if len(q.keys) != len(roots) {
			t.Fatalf("unexpected root set %v", q.keys)
		}
		for _, obj := range roots {
			key := client.ObjectKeyFromObject(obj)
			if q.keys[key] == nil || q.keys[key].liveUID != obj.UID {
				t.Fatalf("missing live UID for %s", key)
			}
		}
	}
	change := func(level int, obj *Object, del bool, roots ...*Object) {
		t.Helper()
		q := &workQueue{}
		if err := chain.change(q, level, obj, del); err != nil {
			t.Fatal(err)
		}
		expect(q, roots...)
	}
	a, b, c := item(root, "a", "red"), item(root, "b", "red"), item(root, "c", "blue")
	change(0, a, false)
	change(0, b, false)
	x, y := item(target, "x", "red"), item(target, "y", "blue")
	change(2, x, false, a, b)
	change(2, y, false)
	change(0, c, false, c)
	stale := x.DeepCopyObject().(*Object)
	stale.UID = "earlier"
	change(2, stale, true)
	q := &workQueue{}
	if err := chain.replace(q, 2, []*Object{y}); err != nil {
		t.Fatal(err)
	}
	expect(q, a, b)
	if chain.stores[2].Get("y/same") != y || chain.stores[2].Get("x/same") != nil {
		t.Fatal("relist mixed secondary identities")
	}
	updated := item(target, "y", "red")
	updated.ResourceVersion = "2"
	change(2, updated, false, a, b, c)
	child := item(owned, "a", "red")
	yes := true
	child.OwnerReferences = []metav1.OwnerReference{{APIVersion: root.Version, Kind: root.Kind, Name: "same", UID: b.UID, Controller: &yes}}
	change(1, child, false)
	q = &workQueue{}
	if err := chain.replace(q, 0, []*Object{b, c}); err != nil {
		t.Fatal(err)
	}
	expect(q)
	change(2, updated, true, b)
}
