//go:build offline || envtest

package integration

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// Use the real manager factory path. Its separate direct reader stands in
// for the initial source list. The decorated writer must be the only
// component that sees a namespace restriction, a hook and dry-run options.
func upstreamManagedClient(t *testing.T, cfg *rest.Config, ns string) {
	t.Helper()
	denied := errors.New("client denied this request")
	builds := 0
	m, err := manager.New(cfg, manager.Options{
		Metrics: metrics.Options{BindAddress: "0"}, HealthProbeBindAddress: "0",
		MapperProvider: func(*rest.Config, *http.Client) (meta.RESTMapper, error) {
			v := core.SchemeGroupVersion
			mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{v})
			mapper.Add(v.WithKind("ConfigMap"), meta.RESTScopeNamespace)
			mapper.Add(v.WithKind("ConfigMapList"), meta.RESTScopeNamespace)
			return mapper, nil
		},
		NewClient: func(config *rest.Config, opts client.Options) (client.Client, error) {
			builds++
			opts.Cache = nil
			base, err := client.NewWithWatch(config, opts)
			if err != nil {
				return nil, err
			}
			gate := interceptor.NewClient(base, interceptor.Funcs{Get: func(ctx context.Context, next client.WithWatch, key client.ObjectKey, obj client.Object, options ...client.GetOption) error {
				if key.Namespace != ns {
					return fmt.Errorf("hook saw an unscoped key %v", key)
				}
				switch key.Name {
				case "denied":
					return denied
				case "synthetic":
					*obj.(*core.ConfigMap) = core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, UID: "provided", ResourceVersion: "5"}, Data: map[string]string{"value": "local"}}
					return nil
				}
				return next.Get(ctx, key, obj, options...)
			}})
			return client.NewDryRunClient(client.WithFieldOwner(client.NewNamespacedClient(gate, ns), "managed operator")), nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if builds != 1 {
		t.Fatalf("factory ran %d times", builds)
	}
	ctx := t.Context()
	roots := &core.ConfigMapList{}
	if err := m.GetAPIReader().List(ctx, roots, client.InNamespace(ns)); err != nil || len(roots.Items) != 2 {
		t.Fatalf("source list: %v, %d items", err, len(roots.Items))
	}
	for _, root := range roots.Items {
		api := m.GetClient()
		obj := &core.ConfigMap{}
		if err := api.Get(ctx, client.ObjectKey{Namespace: "other", Name: root.Name}, obj); err == nil {
			t.Fatal("foreign namespace permitted")
		}
		if err := api.Get(ctx, client.ObjectKey{Name: "denied"}, obj); !errors.Is(err, denied) {
			t.Fatalf("rejection: %v", err)
		}
		if err := api.Get(ctx, client.ObjectKey{Name: "synthetic"}, obj); err != nil || obj.Data["value"] != "local" {
			t.Fatalf("supplied object: %+v %v", obj, err)
		}
		obj = &core.ConfigMap{}
		if err := api.Get(ctx, client.ObjectKey{Name: root.Name}, obj); err != nil || obj.Data["value"] != "original" {
			t.Fatalf("live object: %+v %v", obj, err)
		}
		opts := []client.PatchOption{}
		if root.Name == "second" {
			opts = append(opts, client.FieldOwner("explicit"))
		}
		if err := api.Patch(ctx, obj, client.RawPatch(types.MergePatchType, []byte(`{"data":{"value":"desired"}}`)), opts...); err != nil {
			t.Fatal(err)
		}
	}
	if builds != 1 {
		t.Fatalf("factory ran %d times", builds)
	}
}
