//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// Perform the same changes through controllerutil and both public clients.
// The competing owner must retain its position and may never silently replace
// the controller. No garbage collector runs in this control-plane fixture.
func TestKubernetesOwnerReferences(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := provisionOperator(t, cfg, "owners-"+binary, rbac.PolicyRule{
				APIGroups: []string{"lab.example"}, Resources: []string{"greetings/finalizers"}, Verbs: []string{"update"},
			})
			makeOwner := func(name string) *unstructured.Unstructured {
				t.Helper()
				obj, err := c.greetings.Create(ctx, &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "lab.example/v1", "kind": "Greeting",
					"metadata": map[string]any{"name": name, "namespace": c.ns},
					"spec":     map[string]any{"message": name},
				}}, metav1.CreateOptions{})
				checkAPI(t, err)
				return obj
			}
			primary, other := makeOwner("app"), makeOwner("shared")
			shared := metav1.OwnerReference{APIVersion: other.GetAPIVersion(), Kind: other.GetKind(), UID: other.GetUID(), Name: other.GetName()}
			configs := c.admin.CoreV1().ConfigMaps(c.ns)
			start, err := configs.Create(ctx, &core.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "existing", OwnerReferences: []metav1.OwnerReference{shared}},
				Data:       map[string]string{"other": "retain"},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			var up client.Client
			if binary == "upstream" {
				up, err = client.New(c.cfg, client.Options{})
				checkAPI(t, err)
			}
			type action struct {
				owner                           *unstructured.Unstructured
				remove, controller, nonblocking bool
				changed, conflict               bool
				owners                          int
			}
			for _, step := range []action{
				{owner: primary, changed: true, owners: 2},
				{owner: primary, owners: 2},
				{owner: primary, controller: true, changed: true, owners: 2},
				{owner: other, controller: true, conflict: true, owners: 2},
				{owner: primary, controller: true, nonblocking: true, changed: true, owners: 2},
				{owner: primary, changed: true, owners: 2},
				{owner: primary, remove: true, changed: true, owners: 1},
				{owner: primary, controller: true, changed: true, owners: 2},
				{owner: primary, remove: true, controller: true, changed: true, owners: 1},
				{owner: other, remove: true, changed: true, owners: 0},
			} {
				before, err := configs.Get(ctx, start.Name, metav1.GetOptions{})
				checkAPI(t, err)
				var result struct {
					Changed bool           `json:"changed"`
					Object  core.ConfigMap `json:"object"`
				}
				if up != nil {
					obj := &result.Object
					owner := upstreamGreeting()
					checkAPI(t, up.Get(ctx, client.ObjectKeyFromObject(step.owner), owner))
					checkAPI(t, up.Get(ctx, client.ObjectKeyFromObject(start), obj))
					previous := obj.DeepCopy()
					var opts []controllerutil.OwnerReferenceOption
					if step.nonblocking {
						opts = append(opts, controllerutil.WithBlockOwnerDeletion(false))
					}
					switch {
					case step.remove && step.controller:
						err = controllerutil.RemoveControllerReference(owner, obj, up.Scheme())
					case step.remove:
						err = controllerutil.RemoveOwnerReference(owner, obj, up.Scheme())
					case step.controller:
						err = controllerutil.SetControllerReference(owner, obj, up.Scheme(), opts...)
					default:
						err = controllerutil.SetOwnerReference(owner, obj, up.Scheme(), opts...)
					}
					if step.conflict {
						var conflict *controllerutil.AlreadyOwnedError
						if !errors.As(err, &conflict) {
							t.Fatalf("expected ownership conflict, got %v", err)
						}
					} else {
						checkAPI(t, err)
						result.Changed = !reflect.DeepEqual(obj.OwnerReferences, previous.OwnerReferences)
						if result.Changed {
							checkAPI(t, up.Patch(ctx, obj, upstreamPatch(previous)))
						}
					}
				} else {
					verb := "set-owner"
					if step.remove {
						verb = "remove-owner"
					}
					args := []string{"client", "in-cluster", verb, "v1", "ConfigMap", "--namespace=" + c.ns, "--name=" + start.Name,
						"--owner=lab.example/v1,Greeting," + c.ns + "," + step.owner.GetName()}
					if step.controller {
						args = append(args, "--controller")
					}
					if step.nonblocking {
						args = append(args, "--block-owner-deletion=false")
					}
					out, err := c.command(ctx, binary, args...).CombinedOutput()
					if step.conflict {
						if err == nil {
							t.Fatalf("accepted conflicting controller: %s", out)
						}
					} else {
						if err != nil {
							t.Fatalf("%v: %v: %s", args, err, out)
						}
						checkAPI(t, json.Unmarshal(out, &result))
					}
				}
				current, err := configs.Get(ctx, start.Name, metav1.GetOptions{})
				checkAPI(t, err)
				if current.UID != start.UID || len(current.OwnerReferences) != step.owners ||
					current.Data["other"] != "retain" || (current.ResourceVersion != before.ResourceVersion) != step.changed ||
					(step.owners > 0 && !reflect.DeepEqual(current.OwnerReferences[0], shared)) {
					t.Fatalf("unexpected stored reference change for %+v: %v", step, current)
				}
				if step.conflict {
					if !reflect.DeepEqual(current.OwnerReferences, before.OwnerReferences) {
						t.Fatal("conflict changed ownership")
					}
					continue
				}
				if result.Changed != step.changed || result.Object.UID != current.UID || result.Object.ResourceVersion != current.ResourceVersion ||
					!reflect.DeepEqual(result.Object.OwnerReferences, current.OwnerReferences) {
					t.Fatalf("wrong result for %+v: %+v", step, result)
				}
				if step.owners == 2 {
					ref := current.OwnerReferences[1]
					if ref.UID != primary.GetUID() || step.controller != metav1.IsControlledBy(current, primary) ||
						(step.controller && (ref.BlockOwnerDeletion == nil || *ref.BlockOwnerDeletion == step.nonblocking)) ||
						(!step.controller && (ref.BlockOwnerDeletion != nil || ref.Controller != nil)) {
						t.Fatalf("unexpected reference for %+v: %+v", step, ref)
					}
				}
			}
		})
	}
}
