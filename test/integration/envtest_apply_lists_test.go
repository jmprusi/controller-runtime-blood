//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// A Deployment permits template edits that would be immutable on a Pod.
// The schema for the two nested lists is the same in both resources.
func TestKubernetesApplyLists(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab, "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := createScopedOperator(t, cfg, "list-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{"apps"}, Resources: []string{"deployments"}, Verbs: []string{"create", "patch"}},
			})
			c.awaitNamespacedAccess(t, "apps", "deployments", "patch", "nested")
			var up client.Client
			if binary == "upstream" {
				var err error
				up, err = client.New(c.cfg, client.Options{})
				checkAPI(t, err)
			}
			const name = "nested"
			deployments := c.admin.AppsV1().Deployments(c.ns)
			stored := func() *apps.Deployment {
				t.Helper()
				d, err := deployments.Get(ctx, name, metav1.GetOptions{})
				checkAPI(t, err)
				return d
			}
			send := func(in applyIntent) *unstructured.Unstructured {
				t.Helper()
				return in.execute(t, ctx, c, binary, up)
			}
			intent := func(manager, containers string) applyIntent {
				t.Helper()
				var rows []any
				checkAPI(t, json.Unmarshal([]byte(containers), &rows))
				template := map[string]any{"spec": map[string]any{"containers": rows}}
				spec := map[string]any{"template": template}
				if manager == "alpha" {
					labels := map[string]any{"app": name}
					spec["selector"] = map[string]any{"matchLabels": labels}
					template["metadata"] = map[string]any{"labels": labels}
				}
				return applyIntent{version: "apps/v1", kind: "Deployment", name: name, manager: manager, desired: map[string]any{"spec": spec}}
			}
			initial := send(intent("alpha", `[{"name":"web","image":"one","env":[{"name":"A","value":"1"}]}]`))
			send(intent("beta", `[{"name":"side","image":"two"}]`))
			beta := intent("beta", `[{"name":"web","env":[{"name":"B","value":"2"}]},{"name":"side","image":"two"}]`)
			together := send(beta)
			if again := send(beta); again.GetResourceVersion() != together.GetResourceVersion() {
				t.Fatal("identical keyed-list apply rewrote resource")
			}
			// Check the exact manager of each container image and nested
			// variable value. Ignore defaulted fields such as imagePullPolicy.
			check := func(d *apps.Deployment, want map[string]string) {
				t.Helper()
				if d.UID != initial.GetUID() || d.Spec.Template.Labels["app"] != name {
					t.Fatal("object identity or selector label changed")
				}
				got := map[string]string{}
				for _, container := range d.Spec.Template.Spec.Containers {
					for _, field := range d.ManagedFields {
						if field.Operation != "Apply" || field.FieldsV1 == nil {
							continue
						}
						var tree map[string]any
						checkAPI(t, json.Unmarshal(field.FieldsV1.Raw, &tree))
						path := []string{"f:spec", "f:template", "f:spec", "f:containers", fmt.Sprintf(`k:{"name":%q}`, container.Name)}
						owns := func(path []string, key string) {
							_, present, err := unstructured.NestedMap(tree, path...)
							checkAPI(t, err)
							if present {
								got[key] += field.Manager
							}
						}
						owns(append(path, "f:image"), container.Name+"="+container.Image)
						for _, env := range container.Env {
							owns(append(path, "f:env", fmt.Sprintf(`k:{"name":%q}`, env.Name), "f:value"), container.Name+"."+env.Name+"="+env.Value)
						}
					}
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("container fields %v, want %v", got, want)
				}
			}
			both := map[string]string{"web=one": "alpha", "side=two": "beta", "web.A=1": "alpha", "web.B=2": "beta"}
			check(stored(), both)
			change := intent("beta", `[{"name":"web","image":"three","env":[{"name":"B","value":"2"}]}]`)
			change.conflict = true
			send(change)
			clash := intent("beta", `[{"name":"web","env":[{"name":"A","value":"other"}]}]`)
			clash.conflict = true
			send(clash)
			change.conflict, change.force, change.dry = false, true, true
			dry := send(change)
			var preview apps.Deployment
			raw, err := dry.MarshalJSON()
			checkAPI(t, err)
			checkAPI(t, json.Unmarshal(raw, &preview))
			after := map[string]string{"web=three": "beta", "web.A=1": "alpha", "web.B=2": "beta"}
			check(&preview, after)
			untouched := stored()
			if untouched.ResourceVersion != together.GetResourceVersion() {
				t.Fatal("conflict or preview wrote the live Deployment")
			}
			check(untouched, both)
			change.dry = false
			send(change)
			check(stored(), after)
			// Omitting the last field owned beneath A removes that row.
			// Beta's shared container and sibling variable remain.
			send(intent("alpha", `[]`))
			saved := stored()
			check(saved, map[string]string{"web=three": "beta", "web.B=2": "beta"})
			if len(saved.Spec.Template.Spec.Containers) != 1 || len(saved.Spec.Template.Spec.Containers[0].Env) != 1 {
				t.Fatal("omission left an unowned row")
			}
		})
	}
}
