//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"k8s.io/kube-openapi/pkg/spec3"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Compare the runtime schema to the patch generated from the Go type's
// compiled struct tags. The two sources of metadata are independent.
func servedDeploymentMeta(t *testing.T, cfg *rest.Config) strategicpatch.PatchMetaFromOpenAPIV3 {
	t.Helper()
	d, err := discovery.NewDiscoveryClientForConfig(cfg)
	checkAPI(t, err)
	paths, err := d.OpenAPIV3().Paths()
	checkAPI(t, err)
	gv := paths["apis/apps/v1"]
	if gv == nil {
		t.Fatal("missing OpenAPI group")
	}
	data, err := gv.Schema("application/json")
	checkAPI(t, err)
	var doc spec3.OpenAPI
	checkAPI(t, json.Unmarshal(data, &doc))
	schemas := doc.Components.Schemas
	root := schemas["io.k8s.api.apps.v1.Deployment"]
	if root == nil {
		t.Fatal("missing Deployment component")
	}
	return strategicpatch.PatchMetaFromOpenAPIV3{SchemaList: schemas, Schema: root}
}

// An operator has an observed Deployment and PATCH permission only. Compare
// the wire diff as well as what the real API server does to a newer object.
func TestKubernetesStrategicMergeFrom(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient", "openapi"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "strategic-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"watch"}},
				{APIGroups: []string{"apps"}, Resources: []string{"deployments"}, ResourceNames: []string{"web"}, Verbs: []string{"patch"}},
			})
			path := "/apis/apps/v1/namespaces/" + c.ns + "/deployments/web"
			var mu sync.Mutex
			var sent [][]byte
			trace, front := proxyKubeconfigIntercept(t, c, true, func(r *http.Request, op string) bool {
				if op != "PATCH "+path {
					return false
				}
				if got := r.Header.Get("Content-Type"); got != string(types.StrategicMergePatchType) {
					t.Errorf("unexpected Content-Type %q", got)
				}
				data, err := io.ReadAll(r.Body)
				r.Body.Close()
				if err != nil {
					t.Errorf("read patch: %v", err)
				}
				r.Body = io.NopCloser(bytes.NewReader(data))
				mu.Lock()
				sent = append(sent, data)
				mu.Unlock()
				return false
			})
			var meta strategicpatch.PatchMetaFromOpenAPIV3
			if binary == "upstream" {
				meta = servedDeploymentMeta(t, front)
			}
			up, err := client.New(front, client.Options{})
			checkAPI(t, err)
			deployments := c.admin.AppsV1().Deployments(c.ns)
			labels := map[string]string{"app": "web"}
			observed, err := deployments.Create(ctx, &apps.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: "web", Labels: map[string]string{"old": "remove"}},
				Spec: apps.DeploymentSpec{
					Selector: &metav1.LabelSelector{MatchLabels: labels},
					Template: core.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels},
						Spec: core.PodSpec{Containers: []core.Container{
							{Name: "app", Image: "example.invalid/app:v1", Args: []string{"old", "args"},
								Env: []core.EnvVar{{Name: "DROP", Value: "gone"}, {Name: "KEEP", Value: "old"}, {Name: "EDIT", Value: "v1"}}},
							{Name: "proxy", Image: "example.invalid/proxy:v1"},
							{Name: "obsolete", Image: "example.invalid/obsolete:v1"},
						}}},
				},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			racing := observed.DeepCopy()
			racing.Labels["other"] = "untouched"
			pod := &racing.Spec.Template.Spec
			pod.Containers[0].Env[1].Value = "concurrent"
			pod.Containers[1].Image = "example.invalid/proxy:v2"
			pod.Containers = append(pod.Containers, core.Container{Name: "injected", Image: "example.invalid/side:v1"})
			racing, err = deployments.Update(ctx, racing, metav1.UpdateOptions{})
			checkAPI(t, err)
			before := observed.DeepCopy()
			before.APIVersion, before.Kind = "apps/v1", "Deployment"
			after := before.DeepCopy()
			// Verify that the schema supplies $retainKeys as well as list
			// merge keys. Kubernetes rejects Recreate with rollingUpdate.
			if before.Spec.Strategy.RollingUpdate == nil {
				t.Fatal("missing default deployment strategy")
			}
			after.Spec.Strategy = apps.DeploymentStrategy{Type: apps.RecreateDeploymentStrategyType}
			delete(after.Labels, "old")
			after.Labels["new"] = "added"
			old := before.Spec.Template.Spec.Containers
			app := old[0].DeepCopy()
			app.Args = []string{"new"}
			app.Image = "example.invalid/app:v2"
			app.Env = []core.EnvVar{{Name: "EDIT", Value: "v2"}, {Name: "NEW", Value: "added"}, old[0].Env[1]}
			after.Spec.Template.Spec.Containers = []core.Container{old[1], *app}

			decode := func(raw []byte) map[string]any {
				t.Helper()
				var value map[string]any
				checkAPI(t, json.Unmarshal(raw, &value))
				return value
			}
			send := func(base, desired *apps.Deployment, optimistic bool, want string) {
				t.Helper()
				base, desired = base.DeepCopy(), desired.DeepCopy()
				base.APIVersion, base.Kind = "apps/v1", "Deployment"
				desired.APIVersion, desired.Kind = "apps/v1", "Deployment"
				var options []client.MergeFromOption
				if optimistic {
					options = append(options, client.MergeFromWithOptimisticLock{})
				}
				patch := client.StrategicMergeFrom(base, options...)
				expected, err := patch.Data(desired)
				checkAPI(t, err)
				at := trace.count("PATCH " + path)
				var result string
				if binary == "upstream" {
					left, right := base.DeepCopy(), desired.DeepCopy()
					if optimistic {
						right.ResourceVersion = left.ResourceVersion
						left.ResourceVersion = ""
					}
					a, err := json.Marshal(left)
					checkAPI(t, err)
					b, err := json.Marshal(right)
					checkAPI(t, err)
					viaSchema, err := strategicpatch.CreateTwoWayMergePatchUsingLookupPatchMeta(a, b, meta)
					checkAPI(t, err)
					if !reflect.DeepEqual(decode(expected), decode(viaSchema)) {
						t.Fatalf("OpenAPI: %s, typed: %s", viaSchema, expected)
					}
					if !optimistic && len(decode(expected)) == 0 {
						result = "unchanged"
					} else if err := up.Patch(ctx, desired, patch); apierrors.IsConflict(err) {
						result = "conflict"
					} else {
						checkAPI(t, err)
						result = "written"
					}
				} else {
					original, err := json.Marshal(base)
					checkAPI(t, err)
					edited, err := json.Marshal(desired)
					checkAPI(t, err)
					payload, err := json.Marshal(map[string]any{"observed": string(original), "desired": string(edited), "optimistic": optimistic})
					checkAPI(t, err)
					mode := "--strategic-merge"
					if binary == "openapi" {
						mode = "--strategic-openapi"
					}
					cmd := c.configured(ctx, "bloodclient", mode)
					cmd.Stdin = bytes.NewReader(payload)
					out, err := cmd.CombinedOutput()
					if err != nil {
						t.Fatalf("strategic edit failed: %v %s", err, out)
					}
					result = string(out)
				}
				if result != want {
					t.Fatalf("result %q, want %q", result, want)
				}
				mu.Lock()
				defer mu.Unlock()
				if want == "unchanged" {
					if len(sent) != at {
						t.Fatal("sent a patch for a no-op")
					}
				} else if len(sent) != at+1 || !reflect.DeepEqual(decode(sent[at]), decode(expected)) {
					t.Fatalf("wrong number or content of patches: from %d, got %q, expected %s", at, sent, expected)
				}
			}
			send(before, after, true, "conflict")
			got, err := deployments.Get(ctx, "web", metav1.GetOptions{})
			checkAPI(t, err)
			if got.ResourceVersion != racing.ResourceVersion {
				t.Fatal("conflict mutated the object")
			}
			send(before, after, false, "written")
			got, err = deployments.Get(ctx, "web", metav1.GetOptions{})
			checkAPI(t, err)
			if got.Spec.Strategy.Type != apps.RecreateDeploymentStrategyType || got.Spec.Strategy.RollingUpdate != nil {
				t.Fatal("retainKeys did not clear the old strategy")
			}
			containers := got.Spec.Template.Spec.Containers
			names := []string{}
			for _, row := range containers {
				names = append(names, row.Name)
			}
			if len(names) != 3 || !slices.Contains(names, "injected") || !slices.Contains(names, "proxy") ||
				!slices.Contains(names, "app") || slices.Index(names, "proxy") >= slices.Index(names, "app") {
				t.Fatalf("unexpected merged container order %q", names)
			}
			gotApp := containers[slices.Index(names, "app")]
			if len(got.Labels) != 2 || got.Labels["new"] != "added" || got.Labels["other"] != "untouched" ||
				containers[slices.Index(names, "proxy")].Image != "example.invalid/proxy:v2" ||
				gotApp.Image != app.Image || !slices.Equal(gotApp.Args, app.Args) || len(gotApp.Env) != 3 ||
				gotApp.Env[0] != app.Env[0] || gotApp.Env[1] != app.Env[1] ||
				gotApp.Env[2].Name != "KEEP" || gotApp.Env[2].Value != "concurrent" {
				t.Fatalf("a concurrent change was lost or merge failed: labels=%v containers=%v", got.Labels, containers)
			}
			send(got, got, false, "unchanged")
			fresh := got.DeepCopy()
			fresh.Spec.Template.Spec.Containers[slices.Index(names, "app")].Image = "example.invalid/app:v3"
			send(got, fresh, true, "written")
			last, err := deployments.Get(ctx, "web", metav1.GetOptions{})
			checkAPI(t, err)
			if binary == "openapi" {
				// Each call is a new process and loads exactly that group.
				if n := trace.count("GET /openapi/v3/apis/apps/v1"); n != 4 {
					t.Errorf("queried Deployment schema %d times, want 4", n)
				}
			}
			if !reflect.DeepEqual(last.Spec, fresh.Spec) || trace.count("GET "+path) != 0 ||
				trace.count("PATCH "+path) != 3 || trace.count("ok PATCH "+path) != 2 {
				t.Fatalf("unexpected final state or extra requests")
			}
		})
	}
}
