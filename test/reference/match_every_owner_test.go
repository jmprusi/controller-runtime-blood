package main

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestMatchEveryOwnerRouting(t *testing.T) {
	root := Resource{"lab.example/v1", "Person", "dev"}
	child := Resource{"apps/v1", "Deployment", "dev"}
	leaf := Resource{"v1", "ConfigMap", "dev"}
	policy, err := sampleController("message")
	if err != nil {
		t.Fatal(err)
	}
	m := Manager{}
	if err := m.Register("work", root, policy); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []Resource{child, leaf} {
		if err := m.Owns("work", kind.Version, kind.Kind); err != nil {
			t.Fatal(err)
		}
		if err := m.MatchEveryOwner("work", kind.Version, kind.Kind); err != nil {
			t.Fatal(err)
		}
	}
	for _, kind := range []Resource{root, child, {"v1", "Secret", "dev"}} {
		if m.MatchEveryOwner("work", kind.Version, kind.Kind) == nil {
			t.Fatalf("invalid or duplicate edge %v", kind)
		}
	}
	if err := m.AllowOwnerVersion("work", root.Version, root.Kind, "lab.example/v2"); err != nil {
		t.Fatal(err)
	}
	entry := m.controllers[0]
	chain := ownerChain{source: source{Mirror: Mirror{controllers: []Controller{policy}}, namespace: "dev", store: map[client.ObjectKey]*Object{}}, parents: entry.parents, ownerVersions: entry.ownerVersions}
	for i, kind := range []Resource{root, child, leaf} {
		store := NewIndexedStore(kind)
		store.everyOwner = entry.everyOwner&(1<<i) != 0
		chain.stores = append(chain.stores, store)
	}
	obj := func(resource Resource, name string, parents ...*Object) *Object {
		row := &Object{TypeMeta: metav1.TypeMeta{APIVersion: resource.Version, Kind: resource.Kind}, ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "dev", UID: types.UID(resource.Kind + name), ResourceVersion: "1", Labels: map[string]string{enabled: "true"}}}
		for _, p := range parents {
			row.OwnerReferences = append(row.OwnerReferences, metav1.OwnerReference{APIVersion: p.APIVersion, Kind: p.Kind, UID: p.UID, Name: p.Name})
		}
		return row
	}
	check := func(level int, row *Object, deleted bool, want ...*Object) {
		t.Helper()
		q := workQueue{}
		if err := chain.change(&q, level, row, deleted); err != nil {
			t.Fatal(err)
		}
		if len(q.ready) != len(want) {
			t.Fatalf("%s/%s got %v, want %d", row.Kind, row.Name, q.ready, len(want))
		}
		for _, p := range want {
			key := client.ObjectKeyFromObject(p)
			if q.keys[key] == nil || q.keys[key].liveUID != p.UID {
				t.Fatalf("missing UID-pinned %s in %v", p.Name, q.ready)
			}
		}
	}
	a, b, c := obj(root, "a"), obj(root, "b"), obj(root, "c")
	check(0, a, false)
	check(0, c, false)
	left, right := obj(child, "left", a, b, a), obj(child, "right", a, c)
	left.OwnerReferences[0].APIVersion = "lab.example/v2"
	left.OwnerReferences[2].UID = ""
	check(1, left, false, a)
	check(0, b, false, b)
	check(1, right, false, a, c)
	cfg := obj(leaf, "cfg", left, right, left)
	check(2, cfg, false, a, b, c)
	if len(chain.stores[2].ByControllerUID(left.UID)) != 0 || (&OperatorClient{}).ControlledBy(cfg, left) {
		t.Fatal("notification policy broadened controller ownership")
	}
	next := obj(leaf, "cfg", left)
	next.ResourceVersion = "2"
	check(2, next, false, a, b, c)
	check(2, next, true, a, b)
	if len(chain.stores[2].owners) != 0 {
		t.Fatal("deleted reverse routes retained")
	}
}
