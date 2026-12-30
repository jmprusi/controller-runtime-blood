//go:build offline

package integration

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// Pin the preflight subset of interceptor.Funcs. A proceeding handler delegates
// exactly once. A rejecting handler does not send the operation to the client.
// Transport and fake assertions exercise the actual upstream dispatch paths.
func TestClientInterceptor(t *testing.T) {
	ctx := t.Context()
	gv := schema.GroupVersion{Group: "lab.example", Version: "v1"}
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{gv})
	mapper.Add(gv.WithKind("Greeting"), meta.RESTScopeNamespace)
	mapper.Add(gv.WithKind("GreetingList"), meta.RESTScopeNamespace)
	wire := &defaultsTransport{}
	api, err := client.NewWithWatch(&rest.Config{Host: "https://fixture.invalid", QPS: -1}, client.Options{Mapper: mapper, HTTPClient: &http.Client{Transport: wire}})
	if err != nil {
		t.Fatal(err)
	}
	key := client.ObjectKey{Name: "x", Namespace: "dev"}
	draft := func() *unstructured.Unstructured {
		o := &unstructured.Unstructured{}
		o.SetGroupVersionKind(gv.WithKind("Greeting"))
		o.SetName(key.Name)
		o.SetNamespace(key.Namespace)
		return o
	}
	collection := func() *unstructured.UnstructuredList {
		v := &unstructured.UnstructuredList{}
		v.SetGroupVersionKind(gv.WithKind("GreetingList"))
		return v
	}
	denied := errors.New("operation rejected")
	raw := []byte(`{"spec":{"answer":9007199254740993123}}`)
	patch := client.RawPatch(types.MergePatchType, raw)
	t.Run("effective-options-and-exact-body", func(t *testing.T) {
		wire.calls = nil
		var check int
		hooked := interceptor.NewClient(api, interceptor.Funcs{
			Patch: func(ctx context.Context, next client.WithWatch, obj client.Object, p client.Patch, opts ...client.PatchOption) error {
				check++
				cfg := (&client.PatchOptions{}).ApplyOptions(opts)
				b, err := p.Data(obj)
				if err != nil || !bytes.Equal(b, raw) || p.Type() != types.MergePatchType || cfg.FieldManager != "controller" || !slices.Equal(cfg.DryRun, []string{"All"}) || client.ObjectKeyFromObject(obj) != key {
					t.Fatalf("unexpected patch, dry run or owner: %v", err)
				}
				return next.Patch(ctx, obj, p, opts...)
			},
			List: func(ctx context.Context, next client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				check++
				cfg := (&client.ListOptions{}).ApplyOptions(opts)
				if cfg.Namespace != "dev" || cfg.LabelSelector.String() != "color=blue" {
					t.Fatal("lost effective selector or namespace")
				}
				return next.List(ctx, list, opts...)
			},
		})
		scoped := client.NewDryRunClient(client.WithFieldOwner(client.NewNamespacedClient(hooked, "dev"), "controller"))
		o := draft()
		o.SetNamespace("")
		if err := scoped.Patch(ctx, o, patch); err != nil {
			t.Fatal(err)
		}
		if err := scoped.List(ctx, collection(), client.InNamespace("other"), client.MatchingLabels{"color": "blue"}); err != nil {
			t.Fatal(err)
		}
		// Unset hooks pass through untouched.
		if err := scoped.Get(ctx, key, draft()); err != nil {
			t.Fatal(err)
		}
		if check != 2 || len(wire.calls) != 3 || !bytes.Equal(wire.calls[0].body, raw) {
			t.Fatalf("checks=%d sent=%d", check, len(wire.calls))
		}
	})
	t.Run("reject-root-and-subresource-operations", func(t *testing.T) {
		wire.calls = nil
		var seen []string
		reject := func(s string) error { seen = append(seen, s); return denied }
		hooked := interceptor.NewClient(api, interceptor.Funcs{
			Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
				return reject("get")
			},
			List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
				return reject("list")
			},
			Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
				return reject("create")
			},
			Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
				return reject("update")
			},
			Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
				return reject("delete")
			},
			DeleteAllOf: func(context.Context, client.WithWatch, client.Object, ...client.DeleteAllOfOption) error {
				return reject("delete-collection")
			},
			Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
				return reject("patch")
			},
			Apply: func(context.Context, client.WithWatch, runtime.ApplyConfiguration, ...client.ApplyOption) error {
				return reject("apply")
			},
			SubResourceGet: func(_ context.Context, _ client.Client, s string, _ client.Object, _ client.Object, _ ...client.SubResourceGetOption) error {
				return reject("get/" + s)
			},
			SubResourceCreate: func(_ context.Context, _ client.Client, s string, _ client.Object, _ client.Object, _ ...client.SubResourceCreateOption) error {
				return reject("create/" + s)
			},
			SubResourcePatch: func(_ context.Context, _ client.Client, s string, _ client.Object, _ client.Patch, _ ...client.SubResourcePatchOption) error {
				return reject("patch/" + s)
			},
			SubResourceUpdate: func(_ context.Context, _ client.Client, s string, _ client.Object, _ ...client.SubResourceUpdateOption) error {
				return reject("update/" + s)
			},
			SubResourceApply: func(_ context.Context, _ client.Client, s string, _ runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				return reject("apply/" + s)
			},
		})
		for i, err := range []error{
			hooked.Get(ctx, key, draft()), hooked.List(ctx, collection()), hooked.Create(ctx, draft()), hooked.Update(ctx, draft()), hooked.Delete(ctx, draft()), hooked.DeleteAllOf(ctx, draft()), hooked.Patch(ctx, draft(), patch),
			hooked.Apply(ctx, client.ApplyConfigurationFromUnstructured(draft()), client.FieldOwner("controller")),
			hooked.SubResource("scale").Get(ctx, draft(), draft()), hooked.SubResource("eviction").Create(ctx, draft(), draft()), hooked.Status().Patch(ctx, draft(), patch), hooked.Status().Update(ctx, draft()), hooked.Status().Apply(ctx, client.ApplyConfigurationFromUnstructured(draft()), client.FieldOwner("controller")),
		} {
			if err != denied {
				t.Fatalf("operation %d: %v", i, err)
			}
		}
		want := []string{"get", "list", "create", "update", "delete", "delete-collection", "patch", "apply", "get/scale", "create/eviction", "patch/status", "update/status", "apply/status"}
		if !slices.Equal(seen, want) || len(wire.calls) != 0 {
			t.Fatalf("hooks=%v sent=%d", seen, len(wire.calls))
		}
	})
	t.Run("nested-first-rejection-and-independent-base", func(t *testing.T) {
		wire.calls = nil
		var trace []string
		wrap := func(next client.WithWatch, id string, deny bool) client.WithWatch {
			return interceptor.NewClient(next, interceptor.Funcs{Get: func(ctx context.Context, inner client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				trace = append(trace, id)
				if deny {
					return denied
				}
				return inner.Get(ctx, key, obj, opts...)
			}})
		}
		original := wrap(api, "first", true)
		if err := wrap(original, "second", false).Get(ctx, key, draft()); err != denied {
			t.Fatal(err)
		}
		if err := wrap(original, "third", true).Get(ctx, key, draft()); err != denied {
			t.Fatal(err)
		}
		if !slices.Equal(trace, []string{"second", "first", "third"}) || len(wire.calls) != 0 {
			t.Fatalf("trace=%v sent=%d", trace, len(wire.calls))
		}
		if err := api.Get(ctx, key, draft()); err != nil || len(wire.calls) != 1 {
			t.Fatalf("base client: %v", err)
		}
	})
	t.Run("typed-fake-reads-and-no-persistence-after-rejection", func(t *testing.T) {
		item := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}, Data: map[string]string{"value": "original"}}
		base := fake.NewClientBuilder().WithObjects(item).Build()
		seen := 0
		hooked := interceptor.NewClient(base, interceptor.Funcs{
			Get: func(ctx context.Context, next client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				seen++
				return next.Get(ctx, key, obj, opts...)
			},
			List: func(ctx context.Context, next client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
				seen++
				return next.List(ctx, l, opts...)
			},
			Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error { return denied },
		})
		o := &corev1.ConfigMap{}
		if err := hooked.Get(ctx, key, o); err != nil {
			t.Fatal(err)
		}
		o.Data["value"] = "edited"
		if err := hooked.Update(ctx, o); err != denied {
			t.Fatal(err)
		}
		list := &corev1.ConfigMapList{}
		if err := hooked.List(ctx, list, client.InNamespace("dev")); err != nil || len(list.Items) != 1 || list.Items[0].Data["value"] != "original" || seen != 2 {
			t.Fatalf("read-through count=%d, err=%v", seen, err)
		}
	})
}
