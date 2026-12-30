//go:build offline

package integration

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// Pin the per-item, successful LIST subset of interceptor.Funcs. The
// underlying client controls list metadata, order and membership. Blood
// additionally enforces item identity, metadata and status after each hook.
func TestClientListTransform(t *testing.T) {
	ctx := t.Context()
	wrap := func(c client.WithWatch, fn func(runtime.Object) error) client.WithWatch {
		return interceptor.NewClient(c, interceptor.Funcs{List: func(ctx context.Context, next client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := next.List(ctx, list, opts...); err != nil {
				return err
			}
			if _, partial := list.(*metav1.PartialObjectMetadataList); partial {
				return nil
			}
			return meta.EachListItem(list, fn)
		}})
	}
	cm := func(name string) corev1.ConfigMap {
		return corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "dev", UID: types.UID("uid-" + name), ResourceVersion: "9", Labels: map[string]string{"env": "test"}}, Data: map[string]string{"private": "not-for-output", "public": "yes"}}
	}
	t.Run("typed-pages-preserve-order-and-metadata", func(t *testing.T) {
		left := int64(1)
		first := metav1.ListMeta{ResourceVersion: "55", Continue: "more", RemainingItemCount: &left}
		last := metav1.ListMeta{ResourceVersion: "55"}
		var requests, calls []string
		// Upstream's fake has no paging. Provide a deterministic pair of
		// server pages at the client boundary under both interceptor layers.
		base := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
			List: func(_ context.Context, _ client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				in := (&client.ListOptions{}).ApplyOptions(opts)
				if in.Namespace != "dev" || in.Limit != 2 || in.LabelSelector.String() != "env=test" {
					t.Fatalf("invalid list request %+v", in)
				}
				requests = append(requests, in.Continue)
				switch in.Continue {
				case "":
					*list.(*corev1.ConfigMapList) = corev1.ConfigMapList{ListMeta: first, Items: []corev1.ConfigMap{cm("b"), cm("a")}}
				case "more":
					*list.(*corev1.ConfigMapList) = corev1.ConfigMapList{ListMeta: last, Items: []corev1.ConfigMap{cm("c")}}
				default:
					t.Fatal("unexpected continuation")
				}
				return nil
			},
		}).Build()
		redacted := wrap(base, func(row runtime.Object) error {
			obj := row.(*corev1.ConfigMap)
			calls = append(calls, "hide "+obj.Name)
			delete(obj.Data, "private")
			return nil
		})
		view := wrap(redacted, func(row runtime.Object) error {
			obj := row.(*corev1.ConfigMap)
			calls = append(calls, "show "+obj.Name)
			if _, ok := obj.Data["private"]; ok {
				t.Fatal("unredacted item")
			}
			obj.Data["public"] = "visible"
			return nil
		})
		token := ""
		for i, names := range [][]string{{"b", "a"}, {"c"}} {
			var got corev1.ConfigMapList
			if err := view.List(ctx, &got, client.InNamespace("dev"), client.MatchingLabels{"env": "test"}, client.Limit(2), client.Continue(token)); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got.ListMeta, []metav1.ListMeta{first, last}[i]) || len(got.Items) != len(names) {
				t.Fatalf("changed list: %+v", got)
			}
			for j, name := range names {
				want := cm(name)
				want.Data = map[string]string{"public": "visible"}
				if !reflect.DeepEqual(got.Items[j], want) {
					t.Fatalf("changed identity or order %v", got.Items[j])
				}
			}
			token = got.Continue
		}
		if !slices.Equal(requests, []string{"", "more"}) || !slices.Equal(calls, []string{"hide b", "hide a", "show b", "show a", "hide c", "show c"}) {
			t.Fatalf("requests %v, callbacks %v", requests, calls)
		}
	})
	t.Run("unstructured-rows-leave-store-and-other-methods-untouched", func(t *testing.T) {
		seed := cm("demo")
		base := fake.NewClientBuilder().WithObjects(&seed).Build()
		calls := 0
		view := wrap(base, func(row runtime.Object) error {
			obj := row.(*unstructured.Unstructured)
			calls++
			unstructured.RemoveNestedField(obj.Object, "data", "private")
			return nil
		})
		var out unstructured.UnstructuredList
		out.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("ConfigMapList"))
		if err := view.List(ctx, &out, client.InNamespace("dev")); err != nil {
			t.Fatal(err)
		}
		if len(out.Items) != 1 || out.Items[0].GetUID() != seed.UID {
			t.Fatal("wrong list membership")
		}
		if _, ok, err := unstructured.NestedString(out.Items[0].Object, "data", "private"); err != nil || ok {
			t.Fatal("unredacted result")
		}
		var stored corev1.ConfigMap
		if err := view.Get(ctx, client.ObjectKeyFromObject(&seed), &stored); err != nil || stored.Data["private"] == "" {
			t.Fatalf("GET changed: %v", err)
		}
		var partial metav1.PartialObjectMetadataList
		partial.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("ConfigMapList"))
		if err := view.List(ctx, &partial); err != nil || len(partial.Items) != 1 || calls != 1 {
			t.Fatalf("partial %v, count %d", err, calls)
		}
	})
	t.Run("empty-failed-and-rejected-lists", func(t *testing.T) {
		denied := errors.New("denied")
		failed := errors.New("failed")
		calls := 0
		next := 0
		view := wrap(fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{List: func(_ context.Context, _ client.WithWatch, l client.ObjectList, _ ...client.ListOption) error {
			next++
			if next == 1 {
				return failed
			}
			if next == 2 {
				return nil
			}
			l.(*corev1.ConfigMapList).Items = []corev1.ConfigMap{cm("a"), cm("b"), cm("c")}
			return nil
		}}).Build(), func(obj runtime.Object) error {
			calls++
			if obj.(*corev1.ConfigMap).Name == "b" {
				return denied
			}
			return nil
		})
		if err := view.List(ctx, new(corev1.ConfigMapList)); !errors.Is(err, failed) || calls != 0 {
			t.Fatal("intercepted failed list")
		}
		if err := view.List(ctx, new(corev1.ConfigMapList)); err != nil || calls != 0 {
			t.Fatal("intercepted empty list")
		}
		if err := view.List(ctx, new(corev1.ConfigMapList)); !errors.Is(err, denied) || calls != 2 {
			t.Fatal("continued after rejected row")
		}
	})
}
