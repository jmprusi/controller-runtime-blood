package main

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestVerifiedOwnerVersions(t *testing.T) {
	const stable, beta = "lab.example/v1", "lab.example/v1beta1"
	const kind = "Greeting"
	parent := Resource{Version: stable, Kind: kind, Namespace: "dev+qa"}
	m := Manager{controllers: []registration{{name: "items", resource: parent, parents: []int{0}}}}
	for _, v := range []string{"", "v1", stable, "lab.other/v1", "lab.example/v1/other", "lab.example/.."} {
		if m.AllowOwnerVersion("items", stable, kind, v) == nil {
			t.Fatalf("accepted %q", v)
		}
	}
	if err := m.AllowOwnerVersion("items", stable, kind, beta); err != nil {
		t.Fatal(err)
	}
	if m.AllowOwnerVersion("items", stable, kind, beta) == nil {
		t.Fatal("accepted duplicate version")
	}
	aliases := m.controllers[0].ownerVersions
	list := &metav1.APIResourceList{GroupVersion: beta, APIResources: []metav1.APIResource{{Kind: kind, Name: "greetings", Namespaced: true}}}
	primary := &Binding{resource: parent, path: "/apis/" + stable + "/greetings"}
	other := &Binding{resource: Resource{Version: beta}, discovery: list}
	bindings := []*Binding{primary, other}
	for _, bad := range []metav1.APIResource{
		{Name: "greetings", Kind: kind},
		{Name: "other", Kind: kind, Namespaced: true},
		{Name: "greetings", Kind: "Other", Namespaced: true},
	} {
		list.APIResources[0] = bad
		if aliases.bind(t.Context(), bindings) == nil || len(primary.ownerVersions) > 0 {
			t.Fatalf("authorized wrong mapping: %v", bad)
		}
	}
	list.APIResources[0] = metav1.APIResource{Name: "greetings", Kind: kind, Namespaced: true}
	if err := aliases.bind(t.Context(), bindings); err != nil {
		t.Fatal(err)
	}
	client := OperatorClient{ownerVersions: primary.ownerVersions}
	root := &Object{TypeMeta: metav1.TypeMeta{APIVersion: stable, Kind: kind}, ObjectMeta: metav1.ObjectMeta{Name: "same", Namespace: "dev", UID: types.UID("live")}}
	yes := true
	ref := metav1.OwnerReference{APIVersion: beta, Kind: kind, Name: "same", UID: root.UID, Controller: &yes}
	child := &Object{ObjectMeta: metav1.ObjectMeta{Namespace: "dev", OwnerReferences: []metav1.OwnerReference{ref}}}
	if !client.ControlledBy(child, root) || controlledBy(child, root) {
		t.Fatal("alias unavailable or leaked to an unconfigured client")
	}
	for _, ns := range []string{"qa", "prod", ""} {
		child.Namespace, root.Namespace = ns, ns
		if client.ControlledBy(child, root) != (ns == "qa") {
			t.Fatalf("incorrect alias scope for %q", ns)
		}
	}
	root.Namespace, child.Namespace = "dev", "qa"
	if client.ControlledBy(child, root) {
		t.Fatal("accepted a cross-namespace reference")
	}
	child.Namespace = "dev"
	for _, modify := range []func(*metav1.OwnerReference){
		func(r *metav1.OwnerReference) { r.UID = "old" },
		func(r *metav1.OwnerReference) { r.APIVersion = "lab.example/v2" },
		func(r *metav1.OwnerReference) { r.Kind = "Person" },
		func(r *metav1.OwnerReference) { r.Name = "other" },
		func(r *metav1.OwnerReference) { r.Controller = nil },
	} {
		child.OwnerReferences[0] = ref
		modify(&child.OwnerReferences[0])
		if client.ControlledBy(child, root) {
			t.Fatalf("accepted mismatched owner %+v", child.OwnerReferences)
		}
	}
}
