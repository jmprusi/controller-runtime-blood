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

// Scope the upstream after-Get callback to a successful full object read.
// Blood enforces metadata preservation even for an untrusted replacement.
func TestClientGetTransform(t *testing.T) {
	ctx := t.Context()
	key := client.ObjectKey{Namespace: "dev", Name: "demo"}
	fixture := func() client.WithWatch {
		cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, UID: "original", ResourceVersion: "9", Labels: map[string]string{"app": "demo"}}, Data: map[string]string{"private": "not-for-output", "public": "yes"}}
		return fake.NewClientBuilder().WithObjects(cm).Build()
	}
	wrap := func(c client.WithWatch, transform func(*corev1.ConfigMap) error) client.WithWatch {
		return interceptor.NewClient(c, interceptor.Funcs{
			Get: func(ctx context.Context, next client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := next.Get(ctx, k, obj, opts...); err != nil {
					return err
				}
				return transform(obj.(*corev1.ConfigMap))
			},
		})
	}
	t.Run("redaction-composes-without-mutating-the-store", func(t *testing.T) {
		base := fixture()
		var calls []string
		redacted := wrap(base, func(cm *corev1.ConfigMap) error {
			calls = append(calls, "redact")
			delete(cm.Data, "private")
			return nil
		})
		view := wrap(redacted, func(cm *corev1.ConfigMap) error {
			calls = append(calls, "view")
			if _, leaked := cm.Data["private"]; leaked {
				t.Fatal("inner interceptor observed the private field")
			}
			cm.Data["public"] = "visible"
			return nil
		})
		cm := new(corev1.ConfigMap)
		if err := view.Get(ctx, key, cm); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(calls, []string{"redact", "view"}) || cm.UID != "original" || cm.ResourceVersion != "9" || cm.Labels["app"] != "demo" || cm.Data["public"] != "visible" || len(cm.Data) != 1 {
			t.Fatal("wrong transformed result")
		}
		stored := new(corev1.ConfigMap)
		if err := base.Get(ctx, key, stored); err != nil || stored.Data["public"] != "yes" || stored.Data["private"] == "" {
			t.Fatal("actual row changed")
		}
		list := new(corev1.ConfigMapList)
		if err := view.List(ctx, list); err != nil || len(list.Items) != 1 || list.Items[0].Data["private"] == "" || len(calls) != 2 {
			t.Fatal("GET-only hook changed LIST")
		}
	})
	t.Run("missing-and-rejected-reads", func(t *testing.T) {
		base := fixture()
		denied := errors.New("cannot transform")
		count := 0
		view := wrap(base, func(cm *corev1.ConfigMap) error { count++; return denied })
		missing := client.ObjectKey{Name: "absent", Namespace: key.Namespace}
		if err := view.Get(ctx, missing, new(corev1.ConfigMap)); !apierrors.IsNotFound(err) || count != 0 {
			t.Fatal("transformed a missing object")
		}
		if err := view.Get(ctx, key, new(corev1.ConfigMap)); !errors.Is(err, denied) || count != 1 {
			t.Fatal("failed to propagate transform error")
		}
	})
}
