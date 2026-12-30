//go:build offline

package integration

import (
	"context"
	"errors"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// Pin the subset where a hook delegates once, inspects the result and can
// reject an otherwise successful call. A rejected acknowledgment cannot
// undo a write already committed by the client.
func TestClientResponseInterceptor(t *testing.T) {
	ctx := t.Context()
	pod := strategicPod()
	key := client.ObjectKeyFromObject(pod)
	denied := errors.New("response rejected")
	t.Run("last-wrapper-enters-first-responds-last", func(t *testing.T) {
		base := fake.NewClientBuilder().WithObjects(pod.DeepCopy()).Build()
		var order []string
		layer := func(api client.WithWatch, name string) client.WithWatch {
			return interceptor.NewClient(api, interceptor.Funcs{Get: func(ctx context.Context, next client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				order = append(order, "before "+name)
				err := next.Get(ctx, k, obj, opts...)
				if err != nil {
					return err
				}
				if obj.GetUID() != pod.UID || obj.GetResourceVersion() != pod.ResourceVersion {
					t.Fatal("unobserved identity")
				}
				order = append(order, "after "+name)
				if name == "inner" {
					return denied
				}
				return nil
			}})
		}
		api := layer(layer(base, "outer"), "inner")
		if err := api.Get(ctx, key, &corev1.Pod{}); !errors.Is(err, denied) {
			t.Fatalf("expected rejection, got %v", err)
		}
		if !slices.Equal(order, []string{"before inner", "before outer", "after outer", "after inner"}) {
			t.Fatal(order)
		}
		if err := base.Get(ctx, key, &corev1.Pod{}); err != nil || len(order) != 4 {
			t.Fatalf("hook escaped: %v %v", err, order)
		}
	})
	t.Run("only-delegated-requests-have-responses", func(t *testing.T) {
		base := fake.NewClientBuilder().Build()
		received := 0
		api := interceptor.NewClient(base, interceptor.Funcs{Get: func(ctx context.Context, next client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			err := next.Get(ctx, k, obj, opts...)
			if !apierrors.IsNotFound(err) {
				t.Fatalf("expected NotFound, got %v", err)
			}
			received++
			return err
		}})
		reject := interceptor.NewClient(api, interceptor.Funcs{Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return denied
		}})
		if err := reject.Get(ctx, key, &corev1.Pod{}); !errors.Is(err, denied) || received != 0 {
			t.Fatal("unexpected response after preflight")
		}
		if err := api.Get(ctx, key, &corev1.Pod{}); !apierrors.IsNotFound(err) || received != 1 {
			t.Fatal("delegated error changed")
		}
	})
	t.Run("rejected-patch-is-committed-exactly-once", func(t *testing.T) {
		base := fake.NewClientBuilder().WithObjects(pod.DeepCopy()).Build()
		sub := watchPod(t, base, client.InNamespace("dev"))
		calls := 0
		api := interceptor.NewClient(base, interceptor.Funcs{Patch: func(ctx context.Context, next client.WithWatch, obj client.Object, p client.Patch, opts ...client.PatchOption) error {
			if err := next.Patch(ctx, obj, p, opts...); err != nil {
				return err
			}
			calls++
			if obj.GetLabels()["state"] != "sent" || obj.GetResourceVersion() == pod.ResourceVersion || obj.GetUID() != pod.UID {
				t.Fatal("wrong acknowledgment")
			}
			return denied
		}})
		err := api.Patch(ctx, pod.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":{"state":"sent"}}}`)))
		if !errors.Is(err, denied) || calls != 1 {
			t.Fatalf("patch %d: %v", calls, err)
		}
		updated := nextPod(t, sub, watch.Modified, "dev", "demo")
		current := new(corev1.Pod)
		if err := base.Get(ctx, key, current); err != nil || current.Labels["state"] != "sent" || current.ResourceVersion != updated.ResourceVersion {
			t.Fatalf("write lost %v", err)
		}
		quietWatch(t, sub)
	})
	t.Run("status-and-list-observe-real-objects", func(t *testing.T) {
		base := fake.NewClientBuilder().WithObjects(pod.DeepCopy()).Build()
		var calls []string
		api := interceptor.NewClient(base, interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, next client.Client, sub string, obj client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
				if err := next.SubResource(sub).Patch(ctx, obj, p, opts...); err != nil {
					return err
				}
				if sub != "status" || obj.(*corev1.Pod).Status.Phase != corev1.PodRunning {
					t.Fatal("bad status")
				}
				calls = append(calls, sub)
				return nil
			},
			List: func(ctx context.Context, next client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if err := next.List(ctx, list, opts...); err != nil {
					return err
				}
				items := list.(*corev1.PodList).Items
				if len(items) != 1 || items[0].Status.Phase != corev1.PodRunning {
					t.Fatal("bad list")
				}
				calls = append(calls, "list")
				return nil
			},
		})
		if err := api.Status().Patch(ctx, pod.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"status":{"phase":"Running"}}`))); err != nil {
			t.Fatal(err)
		}
		if err := api.List(ctx, &corev1.PodList{}, client.InNamespace("dev")); err != nil || !slices.Equal(calls, []string{"status", "list"}) {
			t.Fatal(err, calls)
		}
	})
}
