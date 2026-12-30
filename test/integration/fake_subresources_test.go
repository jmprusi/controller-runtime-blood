//go:build offline

package integration

import (
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	auth "k8s.io/api/authentication/v1"
	autoscaling "k8s.io/api/autoscaling/v1"
	core "k8s.io/api/core/v1"
	policy "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestFakeBuiltinSubresources(t *testing.T) {
	ctx := t.Context()
	for _, kind := range []string{"Deployment", "StatefulSet", "ReplicaSet", "ReplicationController"} {
		t.Run(kind, func(t *testing.T) {
			gvk := apps.SchemeGroupVersion.WithKind(kind)
			if kind == "ReplicationController" {
				gvk = core.SchemeGroupVersion.WithKind(kind)
			}
			parent := &unstructured.Unstructured{}
			parent.SetGroupVersionKind(gvk)
			parent.SetName("demo")
			parent.SetNamespace("dev")
			parent.SetUID("instance")
			parent.SetLabels(map[string]string{"preserve": "yes"})
			parent.Object["spec"] = map[string]any{}
			parent.Object["status"] = map[string]any{"replicas": int64(2)}
			c := fake.NewClientBuilder().WithObjects(parent).Build()
			list := &unstructured.UnstructuredList{}
			list.SetGroupVersionKind(gvk.GroupVersion().WithKind(kind + "List"))
			w, err := c.Watch(ctx, list, client.InNamespace("dev"))
			if err != nil {
				t.Fatal(err)
			}
			defer w.Stop()
			sr := c.SubResource("scale")
			scale := &autoscaling.Scale{}
			if err := sr.Get(ctx, parent, scale); err != nil {
				t.Fatal(err)
			}
			if scale.Name != "demo" || scale.Namespace != "dev" || scale.UID != "instance" ||
				scale.ResourceVersion == "" || scale.Spec.Replicas != 1 || scale.Status.Replicas != 2 {
				t.Fatalf("initial scale %v", scale)
			}
			old := parent.DeepCopy()
			scale.Spec.Replicas = 0
			scale.Status.Replicas = 99
			if err := sr.Update(ctx, parent, client.WithSubResourceBody(scale)); err != nil {
				t.Fatal(err)
			}
			select {
			case ev := <-w.ResultChan():
				if ev.Type != watch.Modified {
					t.Fatalf("watch event %v", ev)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("no parent change")
			}
			if err := sr.Update(ctx, old, client.WithSubResourceBody(scale)); !apierrors.IsConflict(err) {
				t.Fatalf("stale parent update got %v", err)
			}
			current := &autoscaling.Scale{}
			if err := sr.Get(ctx, parent, current); err != nil {
				t.Fatal(err)
			}
			if current.Spec.Replicas != 0 || current.Status.Replicas != 2 || current.ResourceVersion == scale.ResourceVersion ||
				parent.GetLabels()["preserve"] != "yes" {
				t.Fatalf("scale write escaped spec.replicas: %v %v", current, parent)
			}
			apply := &unstructured.Unstructured{}
			apply.SetGroupVersionKind(gvk)
			apply.SetName("demo")
			apply.SetNamespace("dev")
			body := &unstructured.Unstructured{}
			body.SetGroupVersionKind(schema.GroupVersionKind{Group: "autoscaling", Version: "v1", Kind: "Scale"})
			body.Object["spec"] = map[string]any{"replicas": int64(7)}
			if err := sr.Apply(ctx, client.ApplyConfigurationFromUnstructured(apply),
				&client.SubResourceApplyOptions{SubResourceBody: client.ApplyConfigurationFromUnstructured(body)}, client.FieldOwner("scaler")); err != nil {
				t.Fatal(err)
			}
			if err := sr.Get(ctx, parent, current); err != nil {
				t.Fatal(err)
			}
			if current.Spec.Replicas != 7 || current.Status.Replicas != 2 || parent.GetLabels()["preserve"] != "yes" {
				t.Fatalf("unexpected applied scale %v", current)
			}
			parent.SetName("absent")
			if err := sr.Get(ctx, parent, current); !apierrors.IsNotFound(err) {
				t.Fatalf("missing parent got %v", err)
			}
		})
	}
	t.Run("token", func(t *testing.T) {
		account := &core.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "dev"}}
		c := fake.NewClientBuilder().WithObjects(account).Build()
		request := &auth.TokenRequest{Spec: auth.TokenRequestSpec{Audiences: []string{"test"}}}
		if err := c.SubResource("token").Create(ctx, account, request); err != nil {
			t.Fatal(err)
		}
		if request.Status.Token != "fake-token" || request.Status.ExpirationTimestamp.Year() != 6041 ||
			len(request.Spec.Audiences) != 1 || request.Spec.Audiences[0] != "test" {
			t.Fatal("unexpected fake token response")
		}
		account.Name = "absent"
		if err := c.SubResource("token").Create(ctx, account, request); !apierrors.IsNotFound(err) {
			t.Fatalf("missing serviceaccount got %v", err)
		}
	})
	for _, hold := range []bool{false, true} {
		name := "eviction"
		if hold {
			name += "-finalizer"
		}
		t.Run(name, func(t *testing.T) {
			pod := &core.Pod{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "dev"}}
			if hold {
				pod.Finalizers = []string{"example.org/hold"}
			}
			c := fake.NewClientBuilder().WithObjects(pod).Build()
			if err := c.SubResource("eviction").Create(ctx, pod, &policy.Eviction{}); err != nil {
				t.Fatal(err)
			}
			err := c.Get(ctx, client.ObjectKeyFromObject(pod), pod)
			if hold {
				if err != nil || pod.DeletionTimestamp == nil {
					t.Fatalf("missing terminating pod %v %v", pod, err)
				}
			} else if !apierrors.IsNotFound(err) {
				t.Fatalf("expected deletion, got %v", err)
			}
		})
	}
}
