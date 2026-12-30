package main

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestOperatorRejectsUnboundMutations(t *testing.T) {
	// No transport is installed. Every failure must precede discovery and I/O.
	c := &OperatorClient{}
	ctx := t.Context()
	for _, meta := range []metav1.ObjectMeta{{UID: "owner"}, {ResourceVersion: "1"}} {
		obj := &Object{ObjectMeta: meta}
		if _, err := c.SetFinalizer(ctx, obj, "lab.example/key", true); err == nil {
			t.Fatal("added finalizer without identity and revision")
		}
		if err := c.PatchStatus(ctx, obj, map[string]any{"ready": true}); err == nil {
			t.Fatal("patched status without identity and revision")
		}
		if err := c.Delete(ctx, obj); err == nil {
			t.Fatal("deleted without identity and revision")
		}
	}
	now := metav1.Now()
	obj := &Object{ObjectMeta: metav1.ObjectMeta{UID: "owner", ResourceVersion: "1", DeletionTimestamp: &now}}
	if _, err := c.SetFinalizer(ctx, obj, "lab.example/key", true); err == nil {
		t.Fatal("added a new finalizer after deletion started")
	}
	if changed, err := c.SetFinalizer(ctx, obj, "lab.example/key", false); err != nil || changed {
		t.Fatalf("removing absent finalizer changed=%v err=%v", changed, err)
	}
	for _, op := range []operation{
		{version: "v1", kind: "Pod", verb: "watch"},
		{version: "v1", kind: "Pod", verb: "get", name: "../other"},
		{version: "v1", kind: "Pod", verb: "create", name: "extra"},
	} {
		if _, err := c.Execute(ctx, op, nil); err == nil {
			t.Fatalf("worker accepted %#v", op)
		}
	}
}

func TestOperatorOwnershipIdentity(t *testing.T) {
	root := &Object{TypeMeta: metav1.TypeMeta{APIVersion: "lab.example/v1", Kind: "Greeting"},
		ObjectMeta: metav1.ObjectMeta{Name: "kai", Namespace: "dev", UID: "original"}}
	yes := true
	ref := metav1.OwnerReference{APIVersion: root.APIVersion, Kind: root.Kind, Name: root.Name, UID: root.UID, Controller: &yes}
	child := &Object{ObjectMeta: metav1.ObjectMeta{Namespace: "dev", OwnerReferences: []metav1.OwnerReference{ref}}}
	if !controlledBy(child, root) {
		t.Fatal("expected same controller")
	}
	child.Namespace = "other"
	if controlledBy(child, root) {
		t.Fatal("accepted cross-namespace owner")
	}
	child.Namespace = "dev"
	child.OwnerReferences = append(child.OwnerReferences, ref)
	if controlledBy(child, root) {
		t.Fatal("accepted multiple controller references")
	}
	child.OwnerReferences = child.OwnerReferences[:1]
	root.UID = "replacement"
	if controlledBy(child, root) {
		t.Fatal("accepted a replacement owner")
	}
}
