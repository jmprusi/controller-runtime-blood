//go:build offline

package integration

import (
	"context"
	"errors"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// Use a detached copy so rejected and conflicting transforms cannot modify
// the input. Blood additionally enforces identity and status preservation.
func TestClientWriteTransform(t *testing.T) {
	ctx := t.Context()
	wrap := func(c client.WithWatch, transform func(string, *corev1.ConfigMap) error) client.WithWatch {
		run := func(verb string, obj client.Object, delegate func(client.Object) error) error {
			cm := obj.(*corev1.ConfigMap)
			out := cm.DeepCopy()
			if err := transform(verb, out); err != nil {
				return err
			}
			if err := delegate(out); err != nil {
				return err
			}
			*cm = *out
			return nil
		}
		return interceptor.NewClient(c, interceptor.Funcs{
			Create: func(ctx context.Context, next client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				return run("create", obj, func(v client.Object) error { return next.Create(ctx, v, opts...) })
			},
			Update: func(ctx context.Context, next client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				return run("update", obj, func(v client.Object) error { return next.Update(ctx, v, opts...) })
			},
		})
	}
	key := client.ObjectKey{Name: "demo", Namespace: "dev"}
	fixture := func() *corev1.ConfigMap {
		return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, UID: "fixed", Labels: map[string]string{"app": "demo"}}, Data: map[string]string{"value": "old"}}
	}
	get := func(t *testing.T, c client.Client) *corev1.ConfigMap {
		t.Helper()
		cm := new(corev1.ConfigMap)
		if err := c.Get(ctx, key, cm); err != nil {
			t.Fatal(err)
		}
		return cm
	}
	t.Run("composed-creates-and-updates", func(t *testing.T) {
		base := fake.NewClientBuilder().Build()
		var order []string
		outer := wrap(base, func(verb string, cm *corev1.ConfigMap) error {
			order = append(order, "outer-"+verb)
			if cm.Data["value"] != "prepared" {
				t.Fatal("outer wrapper missed the inner transform")
			}
			cm.Data["value"] = verb
			return nil
		})
		inner := wrap(outer, func(verb string, cm *corev1.ConfigMap) error {
			order = append(order, "inner-"+verb)
			cm.Data["value"] = "prepared"
			return nil
		})
		cm := fixture()
		if err := inner.Create(ctx, cm); err != nil {
			t.Fatal(err)
		}
		created := get(t, inner)
		if created.Data["value"] != "create" || created.ResourceVersion == "" || cm.ResourceVersion != created.ResourceVersion {
			t.Fatal("missing transformed POST or acknowledgment")
		}
		stale := created.DeepCopy()
		if err := inner.Update(ctx, created); err != nil {
			t.Fatal(err)
		}
		updated := get(t, base)
		if updated.UID != "fixed" || updated.ResourceVersion == stale.ResourceVersion || updated.Data["value"] != "update" || updated.Labels["app"] != "demo" || !slices.Equal(order, []string{"inner-create", "outer-create", "inner-update", "outer-update"}) {
			t.Fatal("wrong transformed Update or hook order")
		}
		if err := inner.Update(ctx, stale); !apierrors.IsConflict(err) || stale.Data["value"] != "create" || get(t, base).ResourceVersion != updated.ResourceVersion {
			t.Fatal("lost optimistic conflict or changed stale input")
		}
	})
	t.Run("reject-before-delegating", func(t *testing.T) {
		base := fake.NewClientBuilder().Build()
		denied := errors.New("write refused")
		block := wrap(base, func(_ string, cm *corev1.ConfigMap) error {
			cm.Data["value"] = "rejected"
			return denied
		})
		cm := fixture()
		if err := block.Create(ctx, cm); !errors.Is(err, denied) || !apierrors.IsNotFound(base.Get(ctx, key, new(corev1.ConfigMap))) || cm.Data["value"] != "old" {
			t.Fatal("rejected create delegated")
		}
		if err := base.Create(ctx, cm); err != nil {
			t.Fatal(err)
		}
		if err := block.Update(ctx, cm); !errors.Is(err, denied) || get(t, base).ResourceVersion != cm.ResourceVersion || cm.Data["value"] != "old" {
			t.Fatal("rejected update mutated input or store")
		}
	})
	t.Run("dry-run-and-other-verbs", func(t *testing.T) {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "dev"}}
		base := fake.NewClientBuilder().WithObjects(pod).Build()
		count := 0
		writes := wrap(base, func(_ string, cm *corev1.ConfigMap) error { count++; cm.Data["value"] = "preview"; return nil })
		cm := fixture()
		if err := writes.Create(ctx, cm, client.DryRunAll); err != nil || !apierrors.IsNotFound(base.Get(ctx, key, new(corev1.ConfigMap))) {
			t.Fatal("persisted dry-run create")
		}
		cm = fixture()
		if err := base.Create(ctx, cm); err != nil {
			t.Fatal(err)
		}
		if err := writes.Update(ctx, cm, client.DryRunAll); err != nil || get(t, base).Data["value"] != "old" {
			t.Fatal("persisted dry-run update")
		}
		current := get(t, writes)
		modified := current.DeepCopy()
		modified.Data["value"] = "patched"
		if err := writes.Patch(ctx, modified, client.MergeFrom(current)); err != nil || get(t, base).Data["value"] != "patched" {
			t.Fatal("unexpected patch interception")
		}
		if err := writes.Get(ctx, client.ObjectKeyFromObject(pod), pod); err != nil {
			t.Fatal(err)
		}
		pod.Status.Phase = corev1.PodRunning
		if err := writes.Status().Update(ctx, pod); err != nil {
			t.Fatal(err)
		}
		if count != 2 {
			t.Fatalf("expected dry-run writes only, saw %d", count)
		}
	})
}
