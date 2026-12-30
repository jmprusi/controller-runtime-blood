package main

import (
	"encoding/json"
	"testing"
)

func TestOwnerReferenceVersionGuards(t *testing.T) {
	const stable, beta = "lab.example/v1", "lab.example/v1beta1"
	const first = `{"apiVersion":"lab.example/v1","kind":"Greeting","metadata":{"name":"kai","namespace":"dev","uid":"original","resourceVersion":"41"}}`
	const second = `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"site","namespace":"dev","uid":"child","resourceVersion":"42","ownerReferences":[{"apiVersion":"lab.example/v1beta1","kind":"Greeting","name":"kai","uid":"original","controller":true,"blockOwnerDeletion":true,"ext":9007199254740993}]}}`
	root := Resource{stable, "Greeting", "dev"}
	owner, err := (&Binding{resource: root}).decode([]byte(first), false)
	if err != nil {
		t.Fatal(err)
	}
	child, err := (&Binding{resource: Resource{"v1", "ConfigMap", "dev"}}).decode([]byte(second), false)
	if err != nil {
		t.Fatal(err)
	}
	c := &OperatorClient{}
	options := OwnerOptions{Controller: true}
	for _, remove := range []bool{false, true} {
		if _, _, err := c.ownerDelta(owner, child, options, remove); err == nil {
			t.Fatal("unverified old version authorized a write")
		}
	}
	c.ownerVersions = ownerVersions{{resource: root, reference: beta}}
	refs, changed, err := c.ownerDelta(owner, child, options, false)
	if err != nil || !changed || len(refs) != 1 {
		t.Fatalf("expected a single replacement: %v, %v", refs, err)
	}
	ref := refs[0].(map[string]any)
	if ref["apiVersion"] != stable || ref["ext"] != json.Number("9007199254740993") || ref["blockOwnerDeletion"] != true || ref["uid"] != "original" {
		t.Fatalf("unexpected replacement: %v", ref)
	}
	refs, changed, err = c.ownerDelta(owner, child, options, true)
	if err != nil || !changed || len(refs) != 0 || refs == nil {
		t.Fatalf("expected an explicit empty array: %v, %v", refs, err)
	}
	if string(child.Raw) != second || child.OwnerReferences[0].APIVersion != beta {
		t.Fatal("modified original object")
	}
	child.ResourceVersion = "43"
	if _, _, err = c.ownerDelta(owner, child, options, true); err == nil {
		t.Fatal("accepted inconsistent child observation")
	}
}
