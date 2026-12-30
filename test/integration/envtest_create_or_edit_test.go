//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// These edits depend on the complete live object. They deliberately remove
// obsolete keys, which the managed-subset helpers would leave untouched.
func TestKubernetesCreateOrEdit(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, verb := range []string{"patch", "update"} {
		for _, binary := range []string{"upstream", "bloodclient"} {
			t.Run(verb+"/"+binary, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				c := provisionScopedOperator(t, cfg, "edit-"+verb+"-"+binary, []rbac.PolicyRule{
					{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "watch", "create", verb}},
				})
				collection := "/api/v1/namespaces/" + c.ns + "/configmaps"
				path := collection + "/settings"
				trace, front := proxyKubeconfigProtocol(t, c, true)
				configs := c.admin.CoreV1().ConfigMaps(c.ns)
				parent, err := configs.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "group"}}, metav1.CreateOptions{})
				checkAPI(t, err)
				owner := metav1.OwnerReference{APIVersion: "v1", Kind: "ConfigMap", Name: parent.Name, UID: parent.UID}
				ownerJSON, err := json.Marshal([]metav1.OwnerReference{owner})
				checkAPI(t, err)
				up, err := client.New(front, client.Options{})
				checkAPI(t, err)
				edit := controllerutil.CreateOrPatch
				write := "PATCH "
				if verb == "update" {
					edit = controllerutil.CreateOrUpdate
					write = "PUT "
				}
				const hold = "lab.example/edit"
				var uid types.UID
				step := func(action, want string) *core.ConfigMap {
					t.Helper()
					before := []int{trace.count("GET " + path), trace.count("POST " + collection), trace.count(write + path)}
					var output struct {
						Operation string
						Object    core.ConfigMap
					}
					if binary == "upstream" {
						obj := &output.Object
						obj.Name, obj.Namespace = "settings", c.ns
						rejected := errors.New("stop before write")
						op, err := edit(ctx, up, obj, func() error {
							switch action {
							case "fail":
								return rejected
							case "rename":
								obj.Name = "other"
								return nil
							case "seed":
								obj.Data = map[string]string{"obsolete": "remove", "mode": "cold"}
								obj.Annotations = map[string]string{"lab.example/old": "drop"}
							case "promote":
								delete(obj.Data, "obsolete")
								delete(obj.Annotations, "lab.example/old")
								obj.Data["mode"] = "live"
								obj.Annotations["lab.example/provider"] = obj.Data["origin"]
								obj.OwnerReferences = []metav1.OwnerReference{owner}
								controllerutil.AddFinalizer(obj, hold)
							}
							return nil
						})
						if err != nil && (action == "rename" || errors.Is(err, rejected)) {
							output.Operation = "rejected"
						} else {
							checkAPI(t, err)
							output.Operation = string(op)
						}
					} else {
						cmd := c.configured(ctx, binary, "--edit-object")
						data, err := json.Marshal(map[string]string{"kind": "ConfigMap", "verb": verb, "ns": c.ns, "name": "settings", "action": action, "owners": string(ownerJSON)})
						checkAPI(t, err)
						cmd.Stdin = bytes.NewReader(data)
						out, err := cmd.CombinedOutput()
						if err != nil && (action == "rename" || action == "fail") && bytes.HasPrefix(out, []byte("0  ")) {
							output.Operation = "rejected"
						} else if err != nil {
							t.Fatalf("%s: %v %s", action, err, out)
						} else {
							checkAPI(t, json.Unmarshal(out, &output))
						}
					}
					calls := []int{trace.count("GET "+path) - before[0], trace.count("POST "+collection) - before[1], trace.count(write+path) - before[2]}
					expected := map[string][]int{"created": {1, 1, 0}, "updated": {1, 0, 1}, "unchanged": {1, 0, 0}, "rejected": {1, 0, 0}}
					if output.Operation != want || !slices.Equal(calls, expected[want]) {
						t.Fatalf("%s: result %q calls %v, want %q calls %v", action, output.Operation, calls, want, expected[want])
					}
					live, err := configs.Get(ctx, "settings", metav1.GetOptions{})
					checkAPI(t, err)
					if uid == "" {
						uid = live.UID
					}
					if live.UID != uid || len(live.ManagedFields) == 0 {
						t.Fatal("lost original identity or managed fields")
					}
					if want != "rejected" && (output.Object.UID != uid || live.ResourceVersion != output.Object.ResourceVersion ||
						!maps.Equal(live.Data, output.Object.Data) || !maps.Equal(live.Annotations, output.Object.Annotations)) {
						t.Fatal("returned object does not match persisted revision")
					}
					return live
				}
				seed := step("seed", "created")
				if seed.Data["mode"] != "cold" || seed.Data["obsolete"] != "remove" {
					t.Fatal("missing initial fields")
				}
				seed.Data["origin"] = "external"
				seed.Annotations["other.example/keep"] = "yes"
				seed, err = configs.Update(ctx, seed, metav1.UpdateOptions{})
				checkAPI(t, err)
				for _, action := range []string{"fail", "rename"} {
					if got := step(action, "rejected"); got.ResourceVersion != seed.ResourceVersion {
						t.Fatal("failed callback wrote an object")
					}
				}
				changed := step("promote", "updated")
				if !maps.Equal(changed.Data, map[string]string{"mode": "live", "origin": "external"}) ||
					!maps.Equal(changed.Annotations, map[string]string{"lab.example/provider": "external", "other.example/keep": "yes"}) ||
					!slices.Equal(changed.Finalizers, []string{hold}) || len(changed.OwnerReferences) != 1 || changed.OwnerReferences[0].UID != parent.UID {
					t.Fatalf("unexpected edited data=%v annotations=%v owners=%v finalizers=%v", changed.Data, changed.Annotations, changed.OwnerReferences, changed.Finalizers)
				}
				if got := step("promote", "unchanged"); got.ResourceVersion != changed.ResourceVersion {
					t.Fatal("no-op changed revision")
				}
			})
		}
	}
}
