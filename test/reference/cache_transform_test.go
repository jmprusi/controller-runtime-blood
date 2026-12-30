package main

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestManagedFieldsCacheTransform(t *testing.T) {
	raw := json.RawMessage(`{"apiVersion":"example.dev/v1","kind":"Job","metadata":{"name":"run","namespace":"dev","uid":"uid-1","resourceVersion":"3","managed\u0046ields":[{"manager":"large","operation":"Update","fieldsType":"FieldsV1","fieldsV1":{"f:spec":{}}}],"labels":{"managedFields":"visible"},"sequence":987654321098765432101234},"spec":{"template":{"metadata":{"managedFields":[{"manager":"keep"}]}},"fraction":1.23000000000012345678}}`)
	b := Binding{resource: Resource{"example.dev/v1", "Job", "dev"}, stripManagedFields: true}
	for _, partial := range []bool{false, true} {
		b.metadataOnly = partial
		for _, listItem := range []bool{true, false} {
			observed, err := b.observedObject(raw, listItem, false)
			if err != nil {
				t.Fatal(err)
			}
			if observed.ManagedFields != nil || observed.Labels["managedFields"] != "visible" || !bytes.Contains(observed.Raw, []byte("987654321098765432101234")) || bytes.Contains(observed.Raw, []byte("large")) {
				t.Fatalf("incorrect metadata projection: %s", observed.Raw)
			}
			if bytes.Contains(observed.Raw, []byte("keep")) == partial || bytes.Contains(observed.Raw, []byte("1.23000000000012345678")) == partial {
				t.Fatalf("incorrect spec projection: %s", observed.Raw)
			}
			// Direct reads of the identical bytes still include managedFields.
			direct, err := b.decode(raw, listItem)
			if err != nil || len(direct.ManagedFields) != 1 || direct.ManagedFields[0].Manager != "large" {
				t.Fatalf("direct read: %v, %v", direct, err)
			}
		}
	}
}

func TestManagedFieldsIdentity(t *testing.T) {
	r := Resource{"v1", "ConfigMap", "dev"}
	m := Manager{}
	b := Binding{resource: r, api: &apiClient{}}
	plain := m.keyFor(&b, 1)
	b.stripManagedFields = true
	stripped := m.keyFor(&b, 1)
	if plain == stripped {
		t.Fatal("cache transform missing from stream identity")
	}
	d := newDynamicRegistry(t.Context(), []sourceKey{stripped, plain}, nil)
	if d.key(0, r) != d.key(1, r) {
		t.Fatal("root transform leaked to dynamic watch")
	}
	d.options[0] = map[Resource]watchSource{r.kindKey(): {dynamic: true, stripManagedFields: true}}
	if d.key(0, r) == d.key(1, r) {
		t.Fatal("dynamic cache transform missing from stream identity")
	}
}
