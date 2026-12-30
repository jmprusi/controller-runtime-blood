package main

import (
	"slices"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestOwnershipBranches(t *testing.T) {
	root := Resource{Version: "lab.example/v1", Kind: "Person", Namespace: "dev"}
	deploy := Resource{Version: "apps/v1", Kind: "Deployment"}
	service := Resource{Version: "v1", Kind: "Service"}
	replica := Resource{Version: "apps/v1", Kind: "ReplicaSet"}
	policy, err := sampleController("message")
	if err != nil {
		t.Fatal(err)
	}
	m := Manager{Options: RunOptions{Watch: true, Cache: true}}
	if err := m.Register("people", root, policy); err != nil {
		t.Fatal(err)
	}
	if err := m.OwnsUnder("people", replica, deploy); err == nil {
		t.Fatal("accepted a forward parent reference")
	}
	if err := m.Owns("people", deploy.Version, deploy.Kind); err != nil {
		t.Fatal(err)
	}
	if err := m.OwnsUnder("people", service, root); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]Resource{
		{replica, Resource{Version: deploy.Version, Kind: deploy.Kind, Namespace: "other"}},
		{Resource{Version: replica.Version, Kind: replica.Kind, Namespace: "other"}, deploy},
		{service, deploy}, {deploy, deploy}, {root, service},
	} {
		if err := m.OwnsUnder("people", pair[0], pair[1]); err == nil {
			t.Fatalf("invalid ownership edge accepted: %v", pair)
		}
	}
	if err := m.OwnsUnder("people", replica, deploy); err != nil {
		t.Fatal(err)
	}
	if err := m.Owns("people", "v1", "Pod"); err != nil {
		t.Fatal(err)
	}
	reg := m.controllers[0]
	if !slices.Equal(reg.parents, []int{0, 0, 1, 3}) {
		t.Fatalf("mixed explicit and implicit parents: %v", reg.parents)
	}
	chain := ownerChain{
		source:  source{Mirror: Mirror{controllers: []Controller{policy}}, namespace: root.Namespace, store: map[client.ObjectKey]*Object{}},
		parents: reg.parents,
	}
	for _, resource := range append([]Resource{root}, reg.owned...) {
		chain.stores = append(chain.stores, NewIndexedStore(resource))
	}
	object := func(gvk Resource, name string, owner *Object) *Object {
		o := &Object{TypeMeta: metav1.TypeMeta{APIVersion: gvk.Version, Kind: gvk.Kind},
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "dev", UID: types.UID(gvk.Kind + name),
				ResourceVersion: "1", Labels: map[string]string{enabled: "true"}}}
		if owner != nil {
			controller := true
			o.OwnerReferences = []metav1.OwnerReference{{APIVersion: owner.APIVersion, Kind: owner.Kind,
				Name: owner.Name, UID: owner.UID, Controller: &controller}}
		}
		return o
	}
	check := func(level int, obj *Object, want *Object) {
		t.Helper()
		q := workQueue{}
		if err := chain.change(&q, level, obj, false); err != nil {
			t.Fatal(err)
		}
		if want == nil {
			if len(q.ready) != 0 {
				t.Fatalf("unexpected owner for %s: %v", obj.Kind, q.ready)
			}
			return
		}
		key := client.ObjectKeyFromObject(want)
		if len(q.ready) != 1 || q.ready[0].key != key || q.keys[key].liveUID != want.UID {
			t.Fatalf("expected a UID-pinned read for %v, got %v", key, q.ready)
		}
	}
	alex, sam := object(root, "alex", nil), object(root, "sam", nil)
	sibling := object(service, "app", sam)
	ancestor := object(deploy, "app", alex)
	check(2, sibling, nil)
	check(0, sam, sam) // late root with only a second-branch child
	check(0, alex, nil)
	check(1, ancestor, alex)
	check(3, object(replica, "wrong", sibling), nil)
	valid := object(replica, "valid", ancestor)
	check(3, valid, alex)
	check(4, object(reg.owned[3], "leaf", valid), alex)
}
