//go:build offline

package integration

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// The upstream fake uses typed out parameters and errors, not an HTTP
// transport. Pin its observable delegation and tracker semantics. The Blood
// adapter checks the synthetic wire identity before exposing it to callers.
func TestFakeInterceptor(t *testing.T) {
	ctx := t.Context()
	key := client.ObjectKey{Namespace: "dev", Name: "a"}
	pod := func(name string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "dev"}}
	}
	injected := func() *corev1.Pod {
		p := pod("a")
		p.UID = "synthetic"
		p.ResourceVersion = "1234"
		return p
	}
	t.Run("nested-get-list-and-delegation", func(t *testing.T) {
		var calls []string
		base := fake.NewClientBuilder().WithObjects(pod("b")).WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, next client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				calls = append(calls, "outer "+k.Name)
				if k == key {
					*obj.(*corev1.Pod) = *injected()
					return nil
				}
				return next.Get(ctx, k, obj, opts...)
			},
			List: func(_ context.Context, _ client.WithWatch, obj client.ObjectList, opts ...client.ListOption) error {
				args := (&client.ListOptions{}).ApplyOptions(opts)
				if args.Namespace != key.Namespace || args.LabelSelector.String() != "tier=test" {
					t.Fatal("missing effective list options")
				}
				*obj.(*corev1.PodList) = corev1.PodList{ListMeta: metav1.ListMeta{ResourceVersion: "42"}, Items: []corev1.Pod{*injected()}}
				return nil
			},
		}).Build()
		deny := errors.New("denied")
		scoped := interceptor.NewClient(base, interceptor.Funcs{Get: func(ctx context.Context, next client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			calls = append(calls, "inner "+k.Name)
			if k.Name == "blocked" {
				return deny
			}
			return next.Get(ctx, k, obj, opts...)
		}})
		var obj corev1.Pod
		if err := scoped.Get(ctx, key, &obj); err != nil || obj.UID != "synthetic" {
			t.Fatalf("injected %v %v", obj.UID, err)
		}
		if err := scoped.Get(ctx, client.ObjectKeyFromObject(pod("blocked")), &obj); !errors.Is(err, deny) {
			t.Fatalf("denial: %v", err)
		}
		if err := scoped.Get(ctx, client.ObjectKeyFromObject(pod("b")), &obj); err != nil || obj.Name != "b" {
			t.Fatalf("delegate: %v %v", obj.Name, err)
		}
		if !slices.Equal(calls, []string{"inner a", "outer a", "inner blocked", "inner b", "outer b"}) {
			t.Fatal(calls)
		}
		var rows corev1.PodList
		if err := scoped.List(ctx, &rows, client.InNamespace("dev"), client.MatchingLabels{"tier": "test"}); err != nil || rows.ResourceVersion != "42" || len(rows.Items) != 1 || rows.Items[0].UID != "synthetic" {
			t.Fatalf("list: %+v %v", rows, err)
		}
	})
	t.Run("synthetic-writes-and-rejections-leave-tracker-and-watch-untouched", func(t *testing.T) {
		base := fake.NewClientBuilder().Build()
		events, err := base.Watch(ctx, &corev1.PodList{}, client.InNamespace("dev"))
		if err != nil {
			t.Fatal(err)
		}
		defer events.Stop()
		wanted := []byte(`{"metadata":{"labels":{"source":"local"}}}`)
		scoped := interceptor.NewClient(base, interceptor.Funcs{
			Create: func(_ context.Context, _ client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if client.ObjectKeyFromObject(obj) != key || (&client.CreateOptions{}).ApplyOptions(opts).FieldManager != "owner" {
					t.Fatal("incorrect create input")
				}
				*obj.(*corev1.Pod) = *injected()
				return nil
			},
			Patch: func(_ context.Context, _ client.WithWatch, obj client.Object, p client.Patch, _ ...client.PatchOption) error {
				data, err := p.Data(obj)
				if err != nil || !bytes.Equal(data, wanted) {
					t.Fatal("incorrect patch body")
				}
				return apierrors.NewTooManyRequests("please retry", 3)
			},
			Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error { return nil },
		})
		p := pod("a")
		if err := scoped.Create(ctx, p, client.FieldOwner("owner")); err != nil || p.UID != "synthetic" {
			t.Fatalf("create: %v %v", p.UID, err)
		}
		err = scoped.Patch(ctx, p, client.RawPatch(types.MergePatchType, wanted))
		if delay, ok := apierrors.SuggestsClientDelay(err); !ok || delay != 3 || !apierrors.IsTooManyRequests(err) {
			t.Fatalf("retry: %v", err)
		}
		if err := scoped.Delete(ctx, p); err != nil {
			t.Fatal(err)
		}
		if err := base.Get(ctx, key, &corev1.Pod{}); !apierrors.IsNotFound(err) {
			t.Fatalf("unexpected tracker access: %v", err)
		}
		if err := base.Create(ctx, pod("real")); err != nil {
			t.Fatal(err)
		}
		select {
		case event := <-events.ResultChan():
			if event.Type != watch.Added || event.Object.(*corev1.Pod).Name != "real" {
				t.Fatalf("unexpected event: %#v", event)
			}
		case <-time.After(time.Second):
			t.Fatal("missing delegated watch event")
		}
	})
	t.Run("status-short-circuit", func(t *testing.T) {
		base := fake.NewClientBuilder().WithStatusSubresource(&corev1.Pod{}).WithObjects(pod("a")).Build()
		scoped := interceptor.NewClient(base, interceptor.Funcs{SubResourceUpdate: func(_ context.Context, _ client.Client, sub string, obj client.Object, _ ...client.SubResourceUpdateOption) error {
			if sub != "status" || obj.(*corev1.Pod).Status.Phase != corev1.PodPending {
				t.Fatalf("wrong status request %q", sub)
			}
			obj.(*corev1.Pod).Status.Phase = corev1.PodRunning
			return nil
		}})
		p := pod("a")
		if err := scoped.Get(ctx, key, p); err != nil {
			t.Fatal(err)
		}
		p.Status.Phase = corev1.PodPending
		if err := scoped.Status().Update(ctx, p); err != nil || p.Status.Phase != corev1.PodRunning {
			t.Fatalf("synthetic status %v %v", p.Status.Phase, err)
		}
		var current corev1.Pod
		if err := base.Get(ctx, key, &current); err != nil || current.Status.Phase != "" {
			t.Fatalf("stored status %v %v", current.Status.Phase, err)
		}
	})
}
