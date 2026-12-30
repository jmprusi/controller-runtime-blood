package main

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestSelectedFeedBoundaries(t *testing.T) {
	resource := Resource{"v1", "Pod", "prod+dev"}
	b := &Binding{
		resource: resource, api: &apiClient{}, path: "/api/v1/pods", selector: "app=web", metadataOnly: true,
		discovery: &metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "pods", Kind: "Pod", Namespaced: true}}},
	}
	parts, err := b.physicalBindings()
	if err != nil || len(parts) != 2 {
		t.Fatalf("expand: %v %v", parts, err)
	}
	for i, ns := range []string{"prod", "dev"} {
		part := parts[i]
		if part.resource.Namespace != ns || part.path != "/api/v1/namespaces/"+ns+"/pods" ||
			part.api != b.api || part.selector != b.selector || !part.metadataOnly || b.resource != resource {
			t.Fatalf("physical binding %d: %+v", i, part)
		}
	}
	if _, _, err := b.snapshot(t.Context(), 0); err == nil {
		t.Fatal("broad list on selected scope")
	}
	b.resource.Namespace = "prod+"
	if _, err := b.physicalBindings(); err == nil {
		t.Fatal("empty member accepted")
	}
	b.resource = resource
	policy, err := sampleController("message")
	if err != nil {
		t.Fatal(err)
	}
	chain := ownerChain{
		source: source{Mirror: Mirror{controllers: []Controller{policy}, binding: b}, namespace: resource.Namespace, store: map[client.ObjectKey]*Object{}},
		stores: []*IndexedStore{NewIndexedStore(resource)},
	}
	a, z := readerObject("same", "1", "null"), readerObject("same", "2", "null")
	z.Namespace = "prod"
	q := &workQueue{}
	if err := chain.replace(q, 0, []*Object{a, z}); err != nil {
		t.Fatal(err)
	}
	if err := chain.replaceNamespace(q, 0, "prod", []*Object{a}); err == nil {
		t.Fatal("accepted out-of-scope relist")
	}
	if err := chain.replaceNamespace(q, 0, "prod", nil); err != nil {
		t.Fatal(err)
	}
	if chain.stores[0].Get("dev/same") == nil || chain.stores[0].Get("prod/same") != nil {
		t.Fatal("empty prod relist crossed namespace boundary")
	}
}
