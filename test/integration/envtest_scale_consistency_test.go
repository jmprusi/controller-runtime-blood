//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	ext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	extclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

var fleetKind = schema.GroupVersionKind{Group: "scaling.example", Version: "v1", Kind: "Fleet"}

func newFleet() *unstructured.Unstructured {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(fleetKind)
	return obj
}

func installFleet(t *testing.T, cfg *rest.Config) {
	t.Helper()
	c, err := extclient.NewForConfig(cfg)
	checkAPI(t, err)
	x := func(fields map[string]ext.JSONSchemaProps) ext.JSONSchemaProps {
		return ext.JSONSchemaProps{Type: "object", Properties: fields}
	}
	number := ext.JSONSchemaProps{Type: "integer", Format: "int32"}
	validation := x(map[string]ext.JSONSchemaProps{
		"spec":   x(map[string]ext.JSONSchemaProps{"workers": x(map[string]ext.JSONSchemaProps{"desired": number}), "keep": {Type: "string"}}),
		"status": x(map[string]ext.JSONSchemaProps{"available": number, "selector": {Type: "string"}}),
	})
	def, err := c.ApiextensionsV1().CustomResourceDefinitions().Create(t.Context(), &ext.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "fleets.scaling.example"},
		Spec: ext.CustomResourceDefinitionSpec{
			Group: fleetKind.Group, Scope: ext.NamespaceScoped,
			Names: ext.CustomResourceDefinitionNames{Kind: "Fleet", Plural: "fleets", Singular: "fleet", ListKind: "FleetList"},
			Versions: []ext.CustomResourceDefinitionVersion{{
				Name: "v1", Served: true, Storage: true, Schema: &ext.CustomResourceValidation{OpenAPIV3Schema: &validation},
				Subresources: &ext.CustomResourceSubresources{
					Status: &ext.CustomResourceSubresourceStatus{},
					Scale:  &ext.CustomResourceSubresourceScale{SpecReplicasPath: ".spec.workers.desired", StatusReplicasPath: ".status.available", LabelSelectorPath: new(".status.selector")},
				},
			}},
		},
	}, metav1.CreateOptions{})
	checkAPI(t, err)
	waitForCRD(t, cfg, def)
}

// A registered Fleet is the type watched and read by the controller.
// The generic scaler uses the parent's GVK and a raw /scale request.
// v0.25.3 records an ordinary Patch (including an unstructured target)
// against its typed consistency handler. An unstructured Get would use
// a different handler and could return the previous revision.
type watchedFleet struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata"`
	Spec              struct {
		Workers struct {
			Desired int64 `json:"desired"`
		} `json:"workers"`
	} `json:"spec"`
}

func (f *watchedFleet) DeepCopyObject() runtime.Object {
	out := *f
	out.ObjectMeta = *f.ObjectMeta.DeepCopy()
	return &out
}

type watchedFleetList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata"`
	Items           []watchedFleet `json:"items"`
}

func (l *watchedFleetList) DeepCopyObject() runtime.Object {
	out := *l
	out.ListMeta = *l.ListMeta.DeepCopy()
	out.Items = make([]watchedFleet, len(l.Items))
	for i := range l.Items {
		out.Items[i] = *l.Items[i].DeepCopyObject().(*watchedFleet)
	}
	return &out
}

func runUpstreamFleet(ctx context.Context, cfg *rest.Config, ns string, enabled bool) error {
	scheme := runtime.NewScheme()
	if err := core.AddToScheme(scheme); err != nil {
		return err
	}
	scheme.AddKnownTypeWithName(fleetKind, &watchedFleet{})
	scheme.AddKnownTypeWithName(fleetKind.GroupVersion().WithKind("FleetList"), &watchedFleetList{})
	metav1.AddToGroupVersion(scheme, fleetKind.GroupVersion())
	mgr, err := manager.New(cfg, manager.Options{
		Scheme: scheme, Metrics: metrics.Options{BindAddress: "0"}, HealthProbeBindAddress: "0",
		Cache:  cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}},
		Client: client.Options{Cache: &client.CacheOptions{Unstructured: true, EnableReadYourWritesConsistency: &enabled}},
	})
	if err != nil {
		return err
	}
	c := mgr.GetClient()
	err = builder.ControllerManagedBy(mgr).Named("fleet").For(&watchedFleet{}).
		WithOptions(controller.Options{SkipNameValidation: new(true), MaxConcurrentReconciles: 1}).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			var done reconcile.Result
			before := &watchedFleet{}
			if err := c.Get(ctx, req.NamespacedName, before); err != nil {
				return done, client.IgnoreNotFound(err)
			}
			if before.Spec.Workers.Desired != 2 {
				return done, nil
			}
			sr := c.SubResource("scale")
			target := newFleet()
			target.SetName(req.Name)
			target.SetNamespace(req.Namespace)
			scale := &unstructured.Unstructured{}
			if err := sr.Get(ctx, target, scale); err != nil {
				return done, err
			}
			if scale.GetKind() != "Scale" || scale.GetAPIVersion() != "autoscaling/v1" || scale.GetUID() != before.GetUID() {
				return done, fmt.Errorf("wrong Scale identity")
			}
			patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"resourceVersion": scale.GetResourceVersion(), "uid": scale.GetUID()}, "spec": map[string]any{"replicas": 5}})
			if err != nil {
				return done, err
			}
			if err := sr.Patch(ctx, target, client.RawPatch(types.MergePatchType, patch)); err != nil {
				return done, err
			}
			after := &watchedFleet{}
			if err := c.Get(ctx, req.NamespacedName, after); err != nil {
				return done, err
			}
			key := "stale"
			got := after.Spec.Workers.Desired
			if got == 5 && after.GetUID() == scale.GetUID() && after.GetResourceVersion() == target.GetResourceVersion() {
				key = "confirmed"
			}
			return done, client.IgnoreNotFound(mgr.GetAPIReader().Get(ctx, client.ObjectKey{Namespace: ns, Name: key}, &core.ConfigMap{}))
		}))
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

// The parent uses neither spec.replicas nor status.replicas. Only /scale
// gives the client a standard representation. Delay the real change until
// the controller has obtained its patch response on a separate HTTP/2 stream.
func TestKubernetesScaleConsistency(t *testing.T) {
	cfg, _ := startControlPlane(t)
	installFleet(t, cfg)
	admin, err := dynamic.NewForConfig(cfg)
	checkAPI(t, err)
	for _, binary := range []string{"upstream", "bloodclient"} {
		for _, mode := range []string{"enabled", "disabled"} {
			t.Run(binary+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				c := provisionScopedOperator(t, cfg, "fleet-"+binary+"-"+mode, []rbac.PolicyRule{
					{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"watch", "get"}},
					{APIGroups: []string{fleetKind.Group}, Resources: []string{"fleets"}, Verbs: []string{"list", "watch"}},
					{APIGroups: []string{fleetKind.Group}, Resources: []string{"fleets/scale"}, Verbs: []string{"get", "patch"}},
				})
				fleets := admin.Resource(fleetKind.GroupVersion().WithResource("fleets")).Namespace(c.ns)
				parent := newFleet()
				parent.SetName("blue")
				parent.Object["spec"] = map[string]any{"workers": map[string]any{"desired": int64(2)}, "keep": "yes"}
				parent, err := fleets.Create(ctx, parent, metav1.CreateOptions{})
				checkAPI(t, err)
				parent.Object["status"] = map[string]any{"available": int64(1), "selector": "app=blue"}
				parent, err = fleets.UpdateStatus(ctx, parent, metav1.UpdateOptions{})
				checkAPI(t, err)
				base := "/apis/scaling.example/v1/namespaces/" + c.ns + "/fleets"
				path := base + "/blue/scale"
				markers := "/api/v1/namespaces/" + c.ns + "/configmaps"
				hold := atomic.Bool{}
				blocked := make(chan struct{})
				paused := sync.OnceFunc(func() { close(blocked) })
				release := make(chan struct{})
				open := sync.OnceFunc(func() { close(release) })
				trace, front := proxyKubeconfigHooks(t, c, true, func(_ *http.Request, op string) bool {
					if op == "PATCH "+path {
						hold.Store(true)
					}
					return false
				}, func(r *http.Response) {
					flag := r.Request.URL.Query().Get("watch")
					if r.Request.URL.Path == base && (flag == "true" || flag == "1") && r.StatusCode == 200 {
						r.Body = &delayedWatch{ReadCloser: r.Body, ctx: r.Request.Context(), hold: &hold, release: release, blocked: paused}
					}
				})
				enabled := mode == "enabled"
				var upstream func(context.Context) error
				if binary == "upstream" {
					upstream = func(ctx context.Context) error { return runUpstreamFleet(ctx, front, c.ns, enabled) }
				}
				run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
					cmd := c.configured(ctx, binary, "--fleet-"+mode)
					cmd.Stdin = strings.NewReader(c.ns)
					return cmd
				}, upstream)
				defer run.stop(t)
				defer open()
				awaitOperator(t, run, "scale patch response", func() (bool, string) {
					return trace.count("ok PATCH "+path) == 1, fmt.Sprintf("scale reads %d patches %d", trace.count("GET "+path), trace.count("PATCH "+path))
				})
				select {
				case <-blocked:
				case <-time.After(5 * time.Second):
					t.Fatal("no delayed watch")
				}
				expect, _, _ := requestChecks(t, run, trace, markers)
				if enabled {
					select {
					case <-run.done:
						t.Fatalf("stopped early: %v %s", run.err, run.out.String())
					case <-time.After(250 * time.Millisecond):
					}
					if trace.count("GET "+markers+"/stale")+trace.count("GET "+markers+"/confirmed") != 0 {
						t.Fatal("escaped parent write barrier")
					}
					open()
					expect("confirmed")
				} else {
					expect("stale")
					open()
				}
				run.stop(t)
				got, err := fleets.Get(ctx, "blue", metav1.GetOptions{})
				checkAPI(t, err)
				n, _, _ := unstructured.NestedInt64(got.Object, "spec", "workers", "desired")
				keep, _, _ := unstructured.NestedString(got.Object, "spec", "keep")
				actual, _, _ := unstructured.NestedInt64(got.Object, "status", "available")
				if n != 5 || keep != "yes" || actual != 1 || got.GetUID() != parent.GetUID() || got.GetGeneration() != parent.GetGeneration()+1 ||
					trace.count("GET "+path) != 1 || trace.count("PATCH "+path) != 1 || trace.count("GET "+base+"/blue") != 0 || trace.count("WATCH "+base) != 1 {
					t.Fatalf("unexpected scale trace or stored object %v", got)
				}
			})
		}
	}
}
