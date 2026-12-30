package main

import (
	"slices"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestNamespaceIndexes(t *testing.T) {
	resource := Resource{"v1", "ConfigMap", "*"}
	store := NewIndexedStore(resource)
	extract := func(obj *Object) []string { return []string{"same", "", obj.Namespace + "/extra"} }
	fields := newScopedFieldIndex("*", extract)
	joins := joinIndex("*", extract)
	isController := true
	for _, ns := range []string{"blue", "green"} {
		obj := &Object{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
			ObjectMeta: metav1.ObjectMeta{Name: "duplicate", Namespace: ns, UID: types.UID(ns), ResourceVersion: "1",
				OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "parent", UID: "one", Controller: &isController}}}}
		if err := store.Put(obj); err != nil {
			t.Fatal(err)
		}
		fields.Put(obj)
		joins.Put(obj)
	}
	names := []string{"blue/duplicate", "green/duplicate"}
	if !slices.Equal(store.ByControllerUID("one"), names) || !slices.Equal(fields.Lookup("same"), names) {
		t.Fatal("cross-namespace names overwritten in store or reader")
	}
	if !slices.Equal(joins.Lookup("blue/same"), names[:1]) || len(joins.Lookup("same")) != 0 || len(joins.Lookup("blue/")) != 0 {
		t.Fatal("cross-namespace mapping leak")
	}
	fields.Delete(names[0])
	store.Delete(names[0])
	if len(fields.Lookup("same")) != 1 || store.Get(names[1]) == nil || store.Get(names[0]) != nil {
		t.Fatal("deletion changed another namespace")
	}
}

func TestAllNamespaceOwnershipAndRouting(t *testing.T) {
	root := Resource{"lab.example/v1", "Person", "*"}
	owned := Resource{"apps/v1", "Deployment", "*"}
	secondary := Resource{"v1", "ConfigMap", "*"}
	policy, err := sampleController("message")
	if err != nil {
		t.Fatal(err)
	}
	m := Manager{}
	if err := m.Register("all", root, policy); err != nil {
		t.Fatal(err)
	}
	scoped := root
	scoped.Namespace = "blue"
	if err := m.Register("overlapping", scoped, policy); err == nil {
		t.Fatal("overlapping policy")
	}
	if err := m.Owns("all", owned.Version, owned.Kind); err != nil {
		t.Fatal(err)
	}
	if err := m.MapFields("all", secondary.Version, secondary.Kind, "metadata.name", "metadata.name"); err != nil {
		t.Fatal(err)
	}
	chain := ownerChain{
		source:  source{Mirror: Mirror{binding: &Binding{resource: root}, controllers: []Controller{policy}}, namespace: "*", store: map[client.ObjectKey]*Object{}},
		stores:  []*IndexedStore{NewIndexedStore(root), NewIndexedStore(owned), NewIndexedStore(secondary)},
		parents: m.controllers[0].parents, mappings: m.controllers[0].mappings,
	}
	if err := chain.prepareMappings(); err != nil {
		t.Fatal(err)
	}
	makeObj := func(res Resource, ns string) *Object {
		return &Object{TypeMeta: metav1.TypeMeta{APIVersion: res.Version, Kind: res.Kind},
			ObjectMeta: metav1.ObjectMeta{Name: "same", Namespace: ns, UID: types.UID(ns + "-" + res.Kind), ResourceVersion: "1",
				Labels: map[string]string{enabled: "true"}}}
	}
	run := func(level int, obj *Object, deleted bool, want string) {
		t.Helper()
		q := &workQueue{}
		if err := chain.change(q, level, obj, deleted); err != nil {
			t.Fatal(err)
		}
		if want == "" && len(q.ready) == 0 {
			return
		}
		if want == "" || len(q.ready) != 1 || q.ready[0].key.Name != "same" || q.ready[0].key.Namespace != want || q.keys[q.ready[0].key].liveUID != types.UID(want+"-Person") {
			t.Fatalf("got %v, want only %q", q.ready, want)
		}
	}
	blue, green := makeObj(root, "blue"), makeObj(root, "green")
	run(0, blue, false, "")
	run(0, green, false, "")
	run(2, makeObj(secondary, "blue"), false, "blue")
	run(2, makeObj(secondary, "green"), false, "green")
	child := makeObj(owned, "blue")
	yes := true
	child.OwnerReferences = []metav1.OwnerReference{{APIVersion: root.Version, Kind: root.Kind, Name: blue.Name, UID: green.UID, Controller: &yes}}
	run(1, child, false, "")
	next := child.DeepCopyObject().(*Object)
	next.ResourceVersion = "2"
	next.OwnerReferences[0].UID = blue.UID
	run(1, next, false, "blue")
	stale := green.DeepCopyObject().(*Object)
	stale.UID = "old"
	run(0, stale, true, "")
	if err := chain.replace(&workQueue{}, 0, []*Object{green}); err != nil {
		t.Fatal(err)
	}
	if len(chain.store) != 1 || chain.stores[0].Get("green/same") != green {
		t.Fatal("bad namespace relist")
	}
	run(2, makeObj(secondary, "blue"), true, "")
	run(2, makeObj(secondary, "green"), true, "green")
}
