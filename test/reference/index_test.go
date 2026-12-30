package main

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestIndexedStore(t *testing.T) {
	resource := Resource{Version: "apps/v1", Kind: "Deployment", Namespace: "dev"}
	index := NewIndexedStore(resource)
	ref := func(uid string) metav1.OwnerReference {
		controller := true
		return metav1.OwnerReference{APIVersion: "lab.example/v1", Kind: "Person", Name: "alex", UID: types.UID(uid), Controller: &controller}
	}
	child := func(name string, refs ...metav1.OwnerReference) *Object {
		return &Object{TypeMeta: metav1.TypeMeta{APIVersion: resource.Version, Kind: resource.Kind},
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "dev", ResourceVersion: "1", OwnerReferences: refs}}
	}
	for _, obj := range []*Object{child("z", ref("a")), child("b", ref("a")), child("ambiguous", ref("a"), ref("b")), child("orphan")} {
		if err := index.Put(obj); err != nil {
			t.Fatal(err)
		}
	}
	if got := index.ByControllerUID("a"); len(got) != 2 || got[0] != "b" || got[1] != "z" {
		t.Fatal("owner index must contain exactly the two unambiguous children")
	}
	broken := child("b", ref("b"))
	broken.Namespace = "other"
	if err := index.Put(broken); err == nil || len(index.ByControllerUID("a")) != 2 {
		t.Fatal("invalid update replaced a valid cached child")
	}
	moved := child("b", ref("b"))
	moved.ResourceVersion = "2"
	if err := index.Put(moved); err != nil {
		t.Fatal(err)
	}
	if index.Get("b") != moved || len(index.ByControllerUID("a")) != 1 || len(index.ByControllerUID("b")) != 1 {
		t.Fatal("reparent left a stale index entry")
	}
	if index.Delete("b") != moved || index.Get("b") != nil || len(index.ByControllerUID("b")) != 0 {
		t.Fatal("delete did not evict both indexes")
	}
}

func TestReplacementDuringOwnerRead(t *testing.T) {
	policy, err := sampleController("message")
	if err != nil {
		t.Fatal(err)
	}
	obj := &Object{ObjectMeta: metav1.ObjectMeta{Name: "alex", Namespace: "dev", UID: "new", Labels: map[string]string{enabled: "true"}}}
	key := client.ObjectKeyFromObject(obj)
	s := source{Mirror: Mirror{controllers: []Controller{policy}}, store: map[client.ObjectKey]*Object{key: obj}}
	for _, retry := range []bool{false, true} {
		obj.Data = nil
		if s.prepare(key, retry, "old") != nil {
			t.Fatal("a stale child triggered work for a converged replacement")
		}
		obj.Data = map[string]string{"message": "repair"}
		if s.prepare(key, retry, "old") == nil {
			t.Fatal("a stale child suppressed the replacement's own drift")
		}
	}
}
