//go:build envtest

package integration

import (
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

// Reconcile three different workload schemas with one shared dependency.
// No workload controllers or kubelets run here. The real API still validates
// each Pod template and advances generation only if its spec changes.
func TestKubernetesRollout(t *testing.T) { testKubernetesRollout(t, false, false) }

func TestKubernetesRolloutStreaming(t *testing.T) { testKubernetesRollout(t, true, false) }

func TestKubernetesClientCertificateRollout(t *testing.T) { testKubernetesRollout(t, true, true) }

func testKubernetesRollout(t *testing.T, streaming, certificate bool) {
	t.Helper()
	cfg, env := startDisposableAPI(t, nil)
	for _, binary := range []string{"upstream", "reference", controllerLab, "rollout"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
			defer cancel()
			apps := []string{"deployments", "daemonsets", "statefulsets"}
			reads := []string{"watch"}
			if !streaming {
				reads = append(reads, "list")
			}
			rules := []rbac.PolicyRule{
				{APIGroups: []string{"apps"}, Resources: apps, Verbs: append(reads, "get", "patch")},
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: reads},
			}
			var c *testCluster
			if certificate {
				c = certificateOperator(t, cfg, env, "cert-"+binary, rules)
				writeCertificateConfig(t, c.cfg, filepath.Join(c.dir, "operator.yaml"), false)
			} else {
				c = provisionScopedOperator(t, cfg, binary, rules)
			}
			const key = "reload.lab.example/configmaps"
			const optIn = "reload.lab.example/enabled"
			const foreign = "other.example/untouched"
			dyn, err := dynamic.NewForConfig(cfg)
			checkAPI(t, err)
			create, get := metav1.CreateOptions{}, metav1.GetOptions{}
			clients := make([]dynamic.ResourceInterface, len(apps))
			for i, kind := range []string{"Deployment", "DaemonSet", "StatefulSet"} {
				clients[i] = dyn.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: apps[i]}).Namespace(c.ns)
				labels := map[string]any{"app": apps[i]}
				spec := map[string]any{
					"selector": map[string]any{"matchLabels": labels},
					"template": map[string]any{
						"metadata": map[string]any{"labels": labels, "annotations": map[string]any{foreign: "keep"}},
						"spec": map[string]any{"containers": []any{map[string]any{
							"name": "worker", "image": "example.invalid/worker",
							"envFrom": []any{map[string]any{"configMapRef": map[string]any{"name": "settings", "optional": true}}},
						}}},
					},
				}
				if kind == "StatefulSet" {
					spec["serviceName"] = "workers"
				}
				workload := &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "apps/v1", "kind": kind,
					"metadata": map[string]any{"name": "worker", "labels": map[string]any{optIn: "true"}},
					"spec":     spec,
				}}
				_, err := clients[i].Create(ctx, workload, create)
				checkAPI(t, err)
				if i == 0 {
					workload.SetName("disabled")
					workload.SetLabels(nil)
					_, err = clients[i].Create(ctx, workload, create)
					checkAPI(t, err)
				}
			}

			worker, err := kubernetes.NewForConfig(c.cfg)
			checkAPI(t, err)
			if _, err := worker.CoreV1().ConfigMaps(c.ns).Get(ctx, "settings", get); !apierrors.IsForbidden(err) {
				t.Fatalf("the operator must use the informer, it unexpectedly has GET permission: %v", err)
			}
			if streaming {
				reader, err := dynamic.NewForConfig(c.cfg)
				checkAPI(t, err)
				for _, resource := range append(apps, "configmaps") {
					gvr := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: resource}
					if resource == "configmaps" {
						gvr.Group = ""
					}
					if _, err := reader.Resource(gvr).Namespace(c.ns).List(ctx, metav1.ListOptions{}); !apierrors.IsForbidden(err) {
						t.Fatalf("unexpected LIST permission for %s: %v", resource, err)
					}
				}
			}
			// Start at zero dependencies. kube-apiserver can encode this
			// PartialObjectMetadataList as "items":null with a valid cursor.
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = c.runUpstreamRollout
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				args := []string{"kubeconfig", c.ns, "--watch", "--workers=2", "--metadata-only", "--list-page-size=1", "--workload=Deployment", "--workload=DaemonSet", "--workload=StatefulSet"}
				if streaming {
					args = append(args, "--watch-list")
				}
				if certificate {
					args = append(args, "--http2")
				}
				if binary != "rollout" {
					args = append([]string{"rollout"}, args...)
				}
				return c.configured(ctx, binary, args...)
			}, upstream)
			defer run.stop(t)

			assertTemplates := func(label string, cm *core.ConfigMap, generation int64) {
				t.Helper()
				want := `{"settings":null}`
				if cm != nil {
					want = fmt.Sprintf(`{"settings":{"uid":%q,"resourceVersion":%q}}`, cm.UID, cm.ResourceVersion)
				}
				for i, client := range clients {
					awaitOperator(t, run, label+" "+apps[i], func() (bool, string) {
						obj, err := client.Get(ctx, "worker", get)
						checkAPI(t, err)
						values, _, err := unstructured.NestedStringMap(obj.Object, "spec", "template", "metadata", "annotations")
						checkAPI(t, err)
						if values[foreign] != "keep" || obj.GetLabels()[optIn] != "true" || obj.GetGeneration() > generation {
							t.Fatalf("unexpected %s mutation at %s: generation=%d annotations=%v", apps[i], label, obj.GetGeneration(), values)
						}
						return obj.GetGeneration() == generation && values[key] == want, fmt.Sprintf("generation=%d value=%s want=%s", obj.GetGeneration(), values[key], want)
					})
				}
			}
			configs := c.admin.CoreV1().ConfigMaps(c.ns)
			config := func(name string) *core.ConfigMap {
				obj, err := configs.Create(ctx, &core.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: name}, Data: map[string]string{"value": "data must never appear in the annotation"},
				}, create)
				checkAPI(t, err)
				return obj
			}
			assertTemplates("initial miss", nil, 2)
			cm := config("settings")
			assertTemplates("created", cm, 3)
			config("unrelated")
			cm.Data["value"] = "new"
			cm, err = configs.Update(ctx, cm, metav1.UpdateOptions{})
			checkAPI(t, err)
			assertTemplates("updated", cm, 4)
			checkAPI(t, configs.Delete(ctx, cm.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &cm.UID}}))
			assertTemplates("deleted", nil, 5)
			again := config("settings")
			if again.UID == cm.UID {
				t.Fatal("expected a replacement ConfigMap")
			}
			assertTemplates("recreated", again, 6)
			const noRefs = `{"spec":{"template":{"spec":{"containers":[{"name":"worker","image":"example.invalid/worker"}]}}}}`
			_, err = clients[0].Patch(ctx, "worker", types.MergePatchType, []byte(noRefs), metav1.PatchOptions{})
			checkAPI(t, err)
			awaitOperator(t, run, "last reference removed", func() (bool, string) {
				obj, err := clients[0].Get(ctx, "worker", get)
				checkAPI(t, err)
				values, _, err := unstructured.NestedStringMap(obj.Object, "spec", "template", "metadata", "annotations")
				checkAPI(t, err)
				_, present := values[key]
				return !present && values[foreign] == "keep" && obj.GetGeneration() == 8, fmt.Sprintf("generation=%d annotations=%v", obj.GetGeneration(), values)
			})
			unselected, err := clients[0].Get(ctx, "disabled", get)
			checkAPI(t, err)
			if unselected.GetGeneration() != 1 {
				t.Fatal("workload without opt-in was modified")
			}
		})
	}
}
