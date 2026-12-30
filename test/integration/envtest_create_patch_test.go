//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// Compare the same intent with an upstream mutator, including the decision
// to leave terminating objects alone. Check the returned revision against a
// separate admin read after every operation.
func TestKubernetesCreateOrPatch(t *testing.T) {
	testMaintainObject(t, "patch")
}

func TestKubernetesCreateOrUpdate(t *testing.T) {
	testMaintainObject(t, "update")
}

func testMaintainObject(t *testing.T, verb string) {
	t.Helper()
	cfg, _ := startControlPlane(t)
	mutate := controllerutil.CreateOrPatch
	if verb == "update" {
		mutate = controllerutil.CreateOrUpdate
	}
	const name = "settings"
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			// Give the reconciler only the promised write verb. An accidental
			// fallback to the other helper would get a real RBAC denial.
			c := provisionScopedOperator(t, cfg, "maintain-"+binary, []rbac.PolicyRule{{
				APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "watch", "create", verb},
			}})
			configs := c.admin.CoreV1().ConfigMaps(c.ns)
			var up client.Client
			if binary == "upstream" {
				var err error
				up, err = client.New(c.cfg, client.Options{})
				checkAPI(t, err)
			}
			maintain := func(mode, want string) *core.ConfigMap {
				t.Helper()
				var result struct {
					Operation string         `json:"operation"`
					Object    core.ConfigMap `json:"object"`
				}
				obj := &result.Object
				if up != nil {
					obj.Name, obj.Namespace = name, c.ns
					op, err := mutate(ctx, up, obj, func() error {
						if obj.DeletionTimestamp != nil {
							return nil
						}
						if obj.Data == nil {
							obj.Data = map[string]string{}
						}
						if obj.Labels == nil {
							obj.Labels = map[string]string{}
						}
						obj.Data["mode"], obj.Labels["tier"] = mode, "local"
						return nil
					})
					checkAPI(t, err)
					result.Operation = string(op)
					// Blood exposes a separate outcome for this specific no-op.
					if obj.DeletionTimestamp != nil && op == controllerutil.OperationResultNone {
						result.Operation = "terminating"
					}
				} else {
					input, err := json.Marshal(map[string]any{
						"metadata": map[string]any{"labels": map[string]string{"tier": "local"}},
						"data":     map[string]string{"mode": mode},
					})
					checkAPI(t, err)
					cmd := c.command(ctx, binary, "client", "in-cluster", "create-or-"+verb, "v1", "ConfigMap",
						"--namespace="+c.ns, "--name="+name)
					cmd.Stdin = bytes.NewReader(input)
					out, err := cmd.CombinedOutput()
					if err != nil {
						t.Fatalf("%s: %v: %s", want, err, out)
					}
					checkAPI(t, json.Unmarshal(out, &result))
				}
				live, err := configs.Get(ctx, name, metav1.GetOptions{})
				checkAPI(t, err)
				if result.Operation != want || obj.Name != name || obj.Namespace != c.ns || obj.UID == "" || live.UID != obj.UID ||
					obj.ResourceVersion == "" || obj.ResourceVersion != live.ResourceVersion || !maps.Equal(live.Data, obj.Data) ||
					!maps.Equal(live.Labels, obj.Labels) || !slices.Equal(live.Finalizers, obj.Finalizers) ||
					(obj.DeletionTimestamp != nil) != (live.DeletionTimestamp != nil) {
					t.Fatalf("want %s to return the persisted object, got %s %+v, stored %+v", want, result.Operation, obj, live)
				}
				return live
			}
			created := maintain("on", "created")
			if created.Data["mode"] != "on" || created.Labels["tier"] != "local" {
				t.Fatal("missing initial intent")
			}
			created.Data["retain"], created.Labels["team"] = "external", "external"
			created.Finalizers = []string{"example.org/hold"}
			other, err := configs.Update(ctx, created, metav1.UpdateOptions{})
			checkAPI(t, err)
			updated := maintain("changed", "updated")
			if updated.UID != created.UID || updated.ResourceVersion == other.ResourceVersion || updated.Data["mode"] != "changed" ||
				updated.Data["retain"] != "external" || updated.Labels["tier"] != "local" || updated.Labels["team"] != "external" ||
				!slices.Equal(updated.Finalizers, other.Finalizers) {
				t.Fatalf("lost changes from a concurrent owner: %+v", updated)
			}
			if repeat := maintain("changed", "unchanged"); repeat.ResourceVersion != updated.ResourceVersion {
				t.Fatal("reconciling identical intent changed the stored revision")
			}
			checkAPI(t, configs.Delete(ctx, name, metav1.DeleteOptions{}))
			start, err := configs.Get(ctx, name, metav1.GetOptions{})
			checkAPI(t, err)
			final := maintain("never", "terminating")
			if final.DeletionTimestamp == nil || final.ResourceVersion != start.ResourceVersion || final.Data["mode"] != "changed" {
				t.Fatal("wrote to a terminating object")
			}
			final.Finalizers = nil
			_, err = configs.Update(ctx, final, metav1.UpdateOptions{})
			checkAPI(t, err)
			replacement := maintain("next", "created")
			if replacement.UID == final.UID || replacement.Data["mode"] != "next" || len(replacement.Labels) != 1 || len(replacement.Data) != 1 {
				t.Fatal("recreation carried state from the previous incarnation")
			}
		})
	}
}
