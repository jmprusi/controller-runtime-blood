//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func runStaticManager(ctx context.Context, cfg *rest.Config, ns string) error {
	v1 := core.SchemeGroupVersion
	greeting := upstreamGreeting().GroupVersionKind()
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{v1, greeting.GroupVersion()})
	mapper.AddSpecific(v1.WithKind("ConfigMap"), v1.WithResource("configmaps"), v1.WithResource("configmap"), meta.RESTScopeNamespace)
	mapper.AddSpecific(greeting, greeting.GroupVersion().WithResource("greetings"), greeting.GroupVersion().WithResource("greeting"), meta.RESTScopeNamespace)
	mgr, err := manager.New(cfg, manager.Options{
		HealthProbeBindAddress: "0", Metrics: metrics.Options{BindAddress: "0"},
		MapperProvider: func(*rest.Config, *http.Client) (meta.RESTMapper, error) { return mapper, nil },
		Cache:          cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}},
	})
	if err != nil {
		return err
	}
	err = builder.ControllerManagedBy(mgr).Named("static-mapping").For(&core.ConfigMap{}).
		WithOptions(controller.Options{SkipNameValidation: new(true)}).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			var row core.ConfigMap
			if err := mgr.GetCache().Get(ctx, req.NamespacedName, &row); err != nil {
				return reconcile.Result{}, err
			}
			// The server serves Secrets but the application did not register
			// them. No attempt to discover or read one may leave the process.
			err := mgr.GetAPIReader().Get(ctx, req.NamespacedName, &core.Secret{})
			if !meta.IsNoMatchError(err) {
				return reconcile.Result{}, errors.New("expected a local no-match error")
			}
			obj := upstreamGreeting()
			if err := mgr.GetAPIReader().Get(ctx, req.NamespacedName, obj); err != nil {
				return reconcile.Result{}, err
			}
			patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
				"resourceVersion": obj.GetResourceVersion(), "annotations": map[string]string{"lab.example/source-uid": string(row.UID)},
			}})
			if err != nil {
				return reconcile.Result{}, err
			}
			return reconcile.Result{}, mgr.GetClient().Patch(ctx, obj, client.RawPatch(types.MergePatchType, patch))
		}))
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

// No discovery endpoints are forwarded. The initial list and subsequent
// watch event must both reach a worker through the application-supplied map.
func TestKubernetesStaticMapper(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			c := createScopedOperator(t, cfg, "mapped-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"list", "watch"}},
				{APIGroups: []string{"lab.example"}, Resources: []string{"greetings"}, Verbs: []string{"get", "patch"}},
			})
			c.awaitConfigMapAccess(t, "watch", "")
			c.awaitNamespacedAccess(t, "lab.example", "greetings", "patch", "initial")
			root := "/api/v1/namespaces/" + c.ns + "/configmaps"
			target := "/apis/lab.example/v1/namespaces/" + c.ns + "/greetings/"
			trace, front := proxyKubeconfigIntercept(t, c, true, func(_ *http.Request, op string) bool {
				switch op {
				case "GET " + root, "WATCH " + root,
					"GET " + target + "initial", "GET " + target + "later",
					"PATCH " + target + "initial", "PATCH " + target + "later":
					return false
				}
				t.Errorf("unexpected request through the static map: %s", op)
				return true
			})
			create := func(name string) string {
				t.Helper()
				obj := upstreamGreeting()
				obj.SetName(name)
				obj.SetNamespace(c.ns)
				obj.SetAnnotations(map[string]string{"lab.example/preserve": "yes"})
				obj.Object["spec"] = map[string]any{"message": name}
				_, err := c.greetings.Create(ctx, obj, metav1.CreateOptions{})
				checkAPI(t, err)
				row, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
				checkAPI(t, err)
				return string(row.UID)
			}
			uid := create("initial")
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return runStaticManager(ctx, front, c.ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				cmd := c.configured(ctx, binary, "--static-mapper-run")
				cmd.Stdin = strings.NewReader(c.ns)
				return cmd
			}, upstream)
			defer run.stop(t)
			confirm := func(name, uid string) {
				t.Helper()
				awaitOperator(t, run, "cached source and mapped target", func() (bool, string) {
					return trace.count("WATCH "+root) > 0 && trace.count("ok PATCH "+target+name) > 0, "waiting for watch and patch"
				})
				obj, err := c.greetings.Get(ctx, name, metav1.GetOptions{})
				checkAPI(t, err)
				got := obj.GetAnnotations()
				if uid == "" || got["lab.example/source-uid"] != uid || got["lab.example/preserve"] != "yes" {
					t.Fatalf("unexpected annotations on %s", name)
				}
			}
			confirm("initial", uid)
			confirm("later", create("later"))
			run.stop(t)
			for _, name := range []string{"initial", "later"} {
				if trace.count("GET "+target+name) != 1 || trace.count("PATCH "+target+name) != 1 {
					t.Fatalf("expected one GET and one PATCH for %s", name)
				}
			}
		})
	}
}
