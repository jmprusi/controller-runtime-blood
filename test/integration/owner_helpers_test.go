//go:build offline

package integration

import (
	"errors"
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// The detached helpers deliberately differ from a UID-guarded API patch.
// Use the pinned upstream implementations on explicit GVKs without a client.
func TestOwnerHelpers(t *testing.T) {
	scheme := runtime.NewScheme()
	object := func(api, kind, ns, name, uid string) *metav1.PartialObjectMetadata {
		return &metav1.PartialObjectMetadata{
			TypeMeta:   metav1.TypeMeta{APIVersion: api, Kind: kind},
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(uid)},
		}
	}
	child := func() *metav1.PartialObjectMetadata { return object("v1", "ConfigMap", "dev", "child", "") }
	owner := object("example.org/v1", "Work", "dev", "parent", "one")
	next := object("example.org/v2", "Work", "dev", "parent", "two")
	other := object("other.org/v1", "Work", "dev", "parent", "other")
	require := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check := func(t *testing.T, obj *metav1.PartialObjectMetadata, want ...metav1.OwnerReference) {
		t.Helper()
		if len(obj.OwnerReferences) != len(want) || (len(want) > 0 && !reflect.DeepEqual(obj.OwnerReferences, want)) {
			t.Fatalf("references = %v, want %v", obj.OwnerReferences, want)
		}
	}
	ref := func(obj *metav1.PartialObjectMetadata, controller, block *bool) metav1.OwnerReference {
		return metav1.OwnerReference{APIVersion: obj.APIVersion, Kind: obj.Kind, Name: obj.Name, UID: obj.UID, Controller: controller, BlockOwnerDeletion: block}
	}
	t.Run("upsert-and-demote", func(t *testing.T) {
		c := child()
		require(t, controllerutil.SetOwnerReference(other, c, scheme, controllerutil.WithBlockOwnerDeletion(true)))
		require(t, controllerutil.SetControllerReference(owner, c, scheme))
		original := ref(other, nil, new(true))
		check(t, c, original, ref(owner, new(true), new(true)))
		found, err := controllerutil.HasOwnerReference(c.OwnerReferences, next, scheme)
		require(t, err)
		if !found || !controllerutil.HasControllerReference(c) {
			t.Fatal("reference not found across UID and version")
		}
		require(t, controllerutil.SetControllerReference(next, c, scheme, controllerutil.WithBlockOwnerDeletion(false)))
		check(t, c, original, ref(next, new(true), new(false)))
		require(t, controllerutil.SetOwnerReference(owner, c, scheme))
		check(t, c, original, ref(owner, nil, nil))
		if controllerutil.HasControllerReference(c) {
			t.Fatal("demotion left controller")
		}
		if controllerutil.RemoveControllerReference(owner, c, scheme) == nil {
			t.Fatal("removed ordinary reference as controller")
		}
		require(t, controllerutil.RemoveOwnerReference(next, c, scheme))
		if controllerutil.RemoveOwnerReference(owner, c, scheme) == nil {
			t.Fatal("missing removal succeeded")
		}
		check(t, c, original)
		require(t, controllerutil.RemoveOwnerReference(other, c, scheme))
		if controllerutil.RemoveOwnerReference(other, c, scheme) == nil {
			t.Fatal("empty removal succeeded")
		}
		check(t, c)
	})
	t.Run("controller-conflict-and-first-match", func(t *testing.T) {
		c := child()
		require(t, controllerutil.SetControllerReference(owner, c, scheme))
		require(t, controllerutil.SetOwnerReference(other, c, scheme, controllerutil.WithBlockOwnerDeletion(false)))
		err := controllerutil.SetControllerReference(other, c, scheme)
		var conflict *controllerutil.AlreadyOwnedError
		if !errors.As(err, &conflict) || conflict.Object != c || conflict.Owner.UID != owner.UID {
			t.Fatalf("wrong controller conflict: %v", err)
		}
		if controllerutil.RemoveControllerReference(other, c, scheme) == nil {
			t.Fatal("removed a non-controller")
		}
		check(t, c, ref(owner, new(true), new(true)), ref(other, nil, new(false)))
		require(t, controllerutil.RemoveControllerReference(next, c, scheme))
		check(t, c, ref(other, nil, new(false)))
		c.OwnerReferences = []metav1.OwnerReference{ref(owner, new(false), nil), ref(next, new(true), new(false))}
		if controllerutil.RemoveControllerReference(next, c, scheme) == nil {
			t.Fatal("skipped over first match")
		}
		require(t, controllerutil.RemoveOwnerReference(owner, c, scheme))
		check(t, c, ref(next, new(true), new(false)))
		require(t, controllerutil.RemoveOwnerReference(owner, c, scheme))
		check(t, c)
	})
	t.Run("identity-and-scope", func(t *testing.T) {
		c := child()
		foreign := object(owner.APIVersion, owner.Kind, "prod", owner.Name, "changed")
		cluster := object("v1", "Node", "", "node", "node-uid")
		for _, subject := range []*metav1.PartialObjectMetadata{c, cluster} {
			if controllerutil.SetOwnerReference(foreign, subject, scheme) == nil || controllerutil.SetControllerReference(foreign, subject, scheme) == nil {
				t.Fatal("invalid scope accepted")
			}
			check(t, subject)
		}
		require(t, controllerutil.SetOwnerReference(cluster, c, scheme))
		require(t, controllerutil.SetControllerReference(owner, c, scheme))
		for _, candidate := range []*metav1.PartialObjectMetadata{object(owner.APIVersion, "Other", "dev", owner.Name, "one"), object(owner.APIVersion, owner.Kind, "dev", "another", "one"), other} {
			found, err := controllerutil.HasOwnerReference(c.OwnerReferences, candidate, scheme)
			require(t, err)
			if found {
				t.Fatal("different group, kind or name matched")
			}
		}
		// Scope is validated on set, whereas lookup and removal compare group, kind and name alone.
		require(t, controllerutil.RemoveControllerReference(foreign, c, scheme))
		check(t, c, ref(cluster, nil, nil))
		require(t, controllerutil.SetControllerReference(cluster, cluster, scheme))
		check(t, cluster, ref(cluster, new(true), new(true)))
		require(t, controllerutil.SetOwnerReference(c, c, scheme))
		check(t, c, ref(cluster, nil, nil), ref(c, nil, nil))
		for _, invalid := range []*metav1.PartialObjectMetadata{object("v1", "", "", "", ""), object("", "Work", "", "", "")} {
			if controllerutil.SetOwnerReference(invalid, c, scheme) == nil {
				t.Fatal("missing GVK accepted")
			}
			if _, err := controllerutil.HasOwnerReference(c.OwnerReferences, invalid, scheme); err == nil {
				t.Fatal("lookup accepted missing GVK")
			}
		}
	})
}
