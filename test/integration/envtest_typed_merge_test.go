//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// An operator has an observed revision from its cache and can PATCH this
// Deployment, but cannot fetch, update or replace it. A racing writer
// invalidates the first snapshot. Check what survives after recomputing
// against the new revision, including fields missing from the Blood type.
func TestKubernetesTypedMerge(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "edit-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"watch"}},
				{APIGroups: []string{"apps"}, Resources: []string{"deployments", "deployments/status"}, ResourceNames: []string{"web"}, Verbs: []string{"patch"}},
			})
			up, err := client.New(c.cfg, client.Options{})
			checkAPI(t, err)
			deployments := c.admin.AppsV1().Deployments(c.ns)
			selector := map[string]string{"app": "web"}
			replicas := int32(2)
			observed, err := deployments.Create(ctx, &apps.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: "web", Labels: map[string]string{"keep": "value", "remove": "old"}},
				Spec: apps.DeploymentSpec{
					Replicas: &replicas, Selector: &metav1.LabelSelector{MatchLabels: selector},
					Template: core.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: selector, Annotations: map[string]string{"other.example/template": "keep"}},
						Spec: core.PodSpec{Containers: []core.Container{{Name: "web", Image: "example.invalid/demo:v1",
							Env: []core.EnvVar{{Name: "EXTRA", Value: "kept"}}}}}},
				},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			if err := up.Get(ctx, client.ObjectKeyFromObject(observed), &apps.Deployment{}); !apierrors.IsForbidden(err) {
				t.Fatalf("expected PATCH-only access with GET denied: %v", err)
			}
			observed.Status.Replicas = 2
			observed.Status.ReadyReplicas = 1
			observed, err = deployments.UpdateStatus(ctx, observed, metav1.UpdateOptions{})
			checkAPI(t, err)
			racing := observed.DeepCopy()
			racing.Annotations = map[string]string{"other.example/revision": "changed"}
			racing.Spec.Template.Spec.Containers[0].Env[0].Value = "changed concurrently"
			current, err := deployments.Update(ctx, racing, metav1.UpdateOptions{})
			checkAPI(t, err)
			apply := func(before *apps.Deployment, status bool) string {
				t.Helper()
				before = before.DeepCopy()
				before.APIVersion, before.Kind = "apps/v1", "Deployment"
				after := before.DeepCopy()
				if status {
					after.Status.ReadyReplicas = 2
				} else {
					*after.Spec.Replicas = 4
					delete(after.Labels, "remove")
					after.Labels["added"] = "yes"
				}
				if binary == "upstream" {
					patch := client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})
					var err error
					if status {
						err = up.Status().Patch(ctx, after, patch)
					} else {
						err = up.Patch(ctx, after, patch)
					}
					if apierrors.IsConflict(err) {
						return "conflict"
					}
					checkAPI(t, err)
					return "written"
				}
				original, err := json.Marshal(before)
				checkAPI(t, err)
				desired, err := json.Marshal(after)
				checkAPI(t, err)
				input, err := json.Marshal(map[string]any{"observed": string(original), "desired": string(desired), "status": status})
				checkAPI(t, err)
				cmd := c.configured(ctx, binary, "--typed-merge")
				cmd.Stdin = bytes.NewReader(input)
				out, err := cmd.CombinedOutput()
				if err != nil {
					t.Fatalf("typed edit failed: %v %s", err, out)
				}
				return strings.TrimSpace(string(out))
			}
			if got := apply(observed, false); got != "conflict" {
				t.Fatalf("stale edit returned %q", got)
			}
			unchanged, err := deployments.Get(ctx, "web", metav1.GetOptions{})
			checkAPI(t, err)
			if unchanged.ResourceVersion != current.ResourceVersion {
				t.Fatal("stale edit changed the Deployment")
			}
			if got := apply(current, false); got != "written" {
				t.Fatalf("fresh edit returned %q", got)
			}
			saved, err := deployments.Get(ctx, "web", metav1.GetOptions{})
			checkAPI(t, err)
			expected := current.DeepCopy()
			*expected.Spec.Replicas = 4
			if saved.UID != current.UID || saved.ResourceVersion == current.ResourceVersion || saved.Generation != current.Generation+1 ||
				!reflect.DeepEqual(saved.Spec, expected.Spec) || !reflect.DeepEqual(saved.Status, current.Status) || saved.Status.ReadyReplicas != 1 ||
				!reflect.DeepEqual(saved.Annotations, current.Annotations) ||
				!reflect.DeepEqual(saved.Labels, map[string]string{"keep": "value", "added": "yes"}) {
				t.Fatalf("lost or changed unrelated fields: %+v", saved)
			}
			if got := apply(current, true); got != "conflict" {
				t.Fatalf("stale status returned %q", got)
			}
			if got := apply(saved, true); got != "written" {
				t.Fatalf("current status returned %q", got)
			}
			reported, err := deployments.Get(ctx, "web", metav1.GetOptions{})
			checkAPI(t, err)
			saved.Status.ReadyReplicas = 2
			if reported.UID != saved.UID || reported.Generation != saved.Generation || reported.ResourceVersion == saved.ResourceVersion ||
				!reflect.DeepEqual(reported.Spec, saved.Spec) || !reflect.DeepEqual(reported.Status, saved.Status) ||
				!reflect.DeepEqual(reported.Labels, saved.Labels) || !reflect.DeepEqual(reported.Annotations, saved.Annotations) {
				t.Fatalf("status edit changed other fields: %+v", reported)
			}
		})
	}
}
