//go:build offline

package integration

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// Kubernetes receives a complete object on PUT, including the original
// revision. The Blood helper obtains this full copy by overlaying changes to
// a partial projection. Here the Go reader has the full Deployment type.
func TestTypedUpdate(t *testing.T) {
	ctx := t.Context()
	key := client.ObjectKey{Namespace: "dev", Name: "demo"}
	const observedGeneration = 9007199254740993
	fixture := func() client.Client {
		replicas := int32(2)
		obj := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, UID: "original", ResourceVersion: "18", Labels: map[string]string{"app": "demo"}},
			Spec: appsv1.DeploymentSpec{
				Replicas: &replicas,
				Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "example:v1"}}}},
			},
			Status: appsv1.DeploymentStatus{ObservedGeneration: observedGeneration, ReadyReplicas: 1},
		}
		return fake.NewClientBuilder().WithObjects(obj).Build()
	}
	read := func(t *testing.T, c client.Client) *appsv1.Deployment {
		t.Helper()
		d := &appsv1.Deployment{}
		if err := c.Get(ctx, key, d); err != nil {
			t.Fatal(err)
		}
		if d.UID != "original" || d.Name != key.Name || d.Namespace != key.Namespace || d.Labels["app"] != "demo" || d.Status.ObservedGeneration != observedGeneration || len(d.Spec.Template.Spec.Containers) != 1 || d.Spec.Template.Spec.Containers[0].Image != "example:v1" {
			t.Fatal("lost identity or an untouched field")
		}
		return d
	}
	t.Run("parent-and-status-revisions", func(t *testing.T) {
		c := fixture()
		obj := read(t, c)
		original := obj.DeepCopy()
		*obj.Spec.Replicas = 4
		if err := c.Update(ctx, obj, client.FieldOwner("scale"), client.FieldValidation("Strict")); err != nil {
			t.Fatal(err)
		}
		parent := read(t, c)
		if *parent.Spec.Replicas != 4 || parent.Status.ReadyReplicas != 1 || parent.ResourceVersion == original.ResourceVersion || obj.ResourceVersion != parent.ResourceVersion {
			t.Fatal("wrong parent update or acknowledgment")
		}
		original.Status.ReadyReplicas = 3
		if err := c.Status().Update(ctx, original); !apierrors.IsConflict(err) {
			t.Fatalf("stale status update: %v", err)
		}
		stale := parent.DeepCopy()
		parent.Status.ReadyReplicas = 2
		if err := c.Status().Update(ctx, parent, client.FieldOwner("health"), client.FieldValidation("Strict")); err != nil {
			t.Fatal(err)
		}
		*stale.Spec.Replicas = 5
		if err := c.Update(ctx, stale); !apierrors.IsConflict(err) {
			t.Fatalf("stale parent update: %v", err)
		}
		current := read(t, c)
		if current.Status.ReadyReplicas != 2 || *current.Spec.Replicas != 4 || current.ResourceVersion != parent.ResourceVersion || current.ResourceVersion == stale.ResourceVersion {
			t.Fatal("status update changed spec or failed to acknowledge new revision")
		}
	})
	t.Run("server-status-boundary", func(t *testing.T) {
		// The guarded helper rejects these mixed edits preflight. Even the
		// underlying fake server stores only the requested side of the change.
		c := fixture()
		obj := read(t, c)
		obj.Status.ReadyReplicas = 8
		*obj.Spec.Replicas = 3
		if err := c.Update(ctx, obj); err != nil {
			t.Fatal(err)
		}
		next := read(t, c)
		if next.Status.ReadyReplicas != 1 || *next.Spec.Replicas != 3 {
			t.Fatal("parent PUT wrote status")
		}
		next.Status.ReadyReplicas = 2
		*next.Spec.Replicas = 7
		if err := c.Status().Update(ctx, next); err != nil {
			t.Fatal(err)
		}
		got := read(t, c)
		if got.Status.ReadyReplicas != 2 || *got.Spec.Replicas != 3 {
			t.Fatal("status PUT wrote spec")
		}
	})
	t.Run("dry-run", func(t *testing.T) {
		c := fixture()
		obj := read(t, c)
		status := obj.DeepCopy()
		*obj.Spec.Replicas = 3
		status.Status.ReadyReplicas = 2
		if err := c.Update(ctx, obj, client.DryRunAll); err != nil {
			t.Fatal(err)
		}
		if err := c.Status().Update(ctx, status, client.DryRunAll); err != nil {
			t.Fatal(err)
		}
		got := read(t, c)
		if *got.Spec.Replicas != 2 || got.Status.ReadyReplicas != 1 || got.ResourceVersion != "18" {
			t.Fatal("persisted dry run")
		}
	})
}
