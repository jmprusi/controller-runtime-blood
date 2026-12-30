package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func namespaceTransformBinding(scope string) *Binding {
	return &Binding{
		resource: Resource{"v1", "ConfigMap", scope}, api: &apiClient{}, path: "/api/v1/configmaps",
		discovery: &metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "configmaps", Kind: "ConfigMap", Namespaced: true}}},
	}
}

func TestNamespaceTransformPartitions(t *testing.T) {
	b := namespaceTransformBinding("*")
	b.stripManagedFields = true
	m := Manager{controllers: []registration{{name: "work", resource: b.resource}}}
	if err := m.SelectNamespaceWatch("work", "v1", "ConfigMap", "qa", WatchSelectors{Label: "app=x"}); err != nil {
		t.Fatal(err)
	}
	for ns, mode := range map[string]NamespaceTransform{"dev": TransformRetain, "*": TransformStripStatus, "prod": TransformStripBoth} {
		if err := m.SetNamespaceTransform("work", "v1", "ConfigMap", ns, mode); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.SelectNamespaceWatch("work", "v1", "ConfigMap", "dev", WatchSelectors{Field: "metadata.name=x"}); err != nil {
		t.Fatal(err)
	}
	parts, err := m.controllers[0].planBindings(b)
	if err != nil || len(parts) != 4 {
		t.Fatalf("plan %+v %v", parts, err)
	}
	for i, want := range []struct {
		ns            string
		strip, status bool
	}{
		{"dev", false, false}, {"prod", true, true}, {"qa", true, false}, {"*", false, true},
	} {
		part := parts[i]
		if part.resource.Namespace != want.ns || part.stripManagedFields != want.strip || (part.transform == stripStatusTransform) != want.status {
			t.Fatalf("%s: wrong effective transform", want.ns)
		}
		ns := want.ns
		if ns == "*" {
			ns = "other"
		}
		raw := bytes.ReplaceAll([]byte(transformFixture), []byte(`"namespace":"dev"`), []byte(fmt.Sprintf(`"namespace":"%s"`, ns)))
		for _, listed := range []bool{false, true} {
			item, err := part.observedObject(raw, listed, false)
			if err != nil || (item.ManagedFields == nil) != want.strip || bytes.Contains(item.Raw, []byte("writer")) == want.strip || bytes.Contains(item.Raw, []byte("discard")) == want.status || !bytes.Contains(item.Raw, []byte("1.23000000000000000001")) {
				t.Fatalf("projection %s %v %v", ns, item, err)
			}
		}
	}
	if parts[0].selectors.Field != "metadata.name=x" || parts[2].selectors.Label != "app=x" || parts[3].excluded != "dev+prod+qa" || !b.stripManagedFields || b.transform != nil {
		t.Fatal("crossed partitions or mutated logical binding")
	}
}

func TestNamespaceTransformCallback(t *testing.T) {
	b := namespaceTransformBinding("dev+qa")
	b.stripManagedFields = true
	b.transform = stripStatusTransform
	m := Manager{controllers: []registration{{name: "a", resource: b.resource}, {name: "b", resource: b.resource}}}
	calls := 0
	apply := func(obj *Object) (json.RawMessage, error) {
		calls++
		if obj.ManagedFields == nil || !bytes.Contains(obj.Raw, []byte("discard")) {
			t.Fatal("callback received another transform's output")
		}
		return bytes.Replace(obj.Raw, []byte(`"old"`), []byte(`"new"`), 1), nil
	}
	var keys []sourceKey
	for i, entry := range m.controllers {
		if err := m.TransformNamespaceWatch(entry.name, "v1", "ConfigMap", "dev", apply); err != nil {
			t.Fatal(err)
		}
		parts, err := m.controllers[i].planBindings(b)
		if err != nil || len(parts) != 2 {
			t.Fatal(err)
		}
		if !parts[1].stripManagedFields || parts[1].transform != stripStatusTransform {
			t.Fatal("other partition changed")
		}
		keys = append(keys, m.keyFor(parts[0], 0))
		item, err := parts[0].observedObject([]byte(transformFixture), true, false)
		if err != nil || item.Labels["source"] != "new" {
			t.Fatalf("%v %v", item, err)
		}
		if _, err := parts[0].observedObject(bytes.Replace([]byte(transformFixture), []byte(`"dev"`), []byte(`"qa"`), 1), false, false); err == nil {
			t.Fatal("foreign partition reached callback")
		}
	}
	if calls != 2 || keys[0] == keys[1] {
		t.Fatal("private callback shared or unexpected invocation")
	}
}

func TestNamespaceTransformRegistration(t *testing.T) {
	b := namespaceTransformBinding("*")
	m := Manager{controllers: []registration{{name: "work", resource: b.resource}}}
	m.controllers[0].owned = []Resource{{"v1", "Secret", "*"}}
	for i := range 32 {
		if err := m.SetNamespaceTransform("work", "v1", "Secret", fmt.Sprintf("ns-%d", i), TransformRetain); err != nil {
			t.Fatal(err)
		}
	}
	if m.SelectNamespaceWatch("work", "v1", "Secret", "another", WatchSelectors{Label: "k=v"}) == nil ||
		m.SelectNamespaceWatch("work", "v1", "Secret", "ns-0", WatchSelectors{Label: "k=v"}) != nil ||
		m.SetNamespaceTransform("work", "v1", "Secret", "*", TransformStripStatus) != nil ||
		m.WatchMetadata("work", "v1", "Secret") == nil ||
		m.SetNamespaceTransform("work", "v1", "Secret", "ns-0", TransformStripManaged) == nil ||
		m.TransformNamespaceWatch("work", "v1", "Secret", "ns-0", nil) == nil {
		t.Fatal("expected independent dimension, limit or metadata check")
	}
}

func TestNamespaceTransformDynamicDefault(t *testing.T) {
	r := Resource{"v1", "Secret", "dev"}
	d := newDynamicRegistry(t.Context(), []sourceKey{{}, {}, {}}, nil)
	d.defaultStrip = true
	d.options[1] = map[Resource]watchSource{r.kindKey(): {dynamic: true, stripManagedFields: true}}
	d.options[2] = map[Resource]watchSource{r.kindKey(): {dynamic: true, retain: true}}
	if !d.key(0, r).stripManagedFields || d.key(0, r) != d.key(1, r) || d.key(0, r) == d.key(2, r) {
		t.Fatal("default dynamic projection or sharing mismatch")
	}
	d.options[2][r.kindKey()] = watchSource{dynamic: true, transform: stripStatusTransform}
	if d.key(2, r).stripManagedFields || d.key(2, r).transform != stripStatusTransform {
		t.Fatal("merged default with a more specific transform")
	}
}
