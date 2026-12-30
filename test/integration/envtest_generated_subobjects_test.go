//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	autoscaling "k8s.io/api/autoscaling/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func upstreamNamedObjects(t *testing.T, ctx context.Context, cfg *rest.Config, ns string) {
	t.Helper()
	cfg = rest.CopyConfig(cfg)
	cfg.ContentType, cfg.AcceptContentTypes = "application/json", "application/json"
	api, err := client.New(cfg, client.Options{})
	checkAPI(t, err)
	parent := &apps.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: ns}}
	scale := api.SubResource("scale")
	first := &autoscaling.Scale{}
	checkAPI(t, scale.Get(ctx, parent, first))
	preview := first.DeepCopy()
	preview.Spec.Replicas = 4
	checkAPI(t, scale.Update(ctx, parent, client.WithSubResourceBody(preview), client.DryRunAll))
	if preview.ResourceVersion != first.ResourceVersion || preview.Spec.Replicas != 4 {
		t.Fatal("invalid preview")
	}
	saved := first.DeepCopy()
	saved.Spec.Replicas = 0
	checkAPI(t, scale.Update(ctx, parent, client.WithSubResourceBody(saved)))
	if saved.Spec.Replicas != 0 || saved.Status.Replicas != 2 || saved.ResourceVersion == first.ResourceVersion {
		t.Fatal("invalid zero scale")
	}
	preview.Spec.Replicas = 9
	if err := scale.Update(ctx, parent, client.WithSubResourceBody(preview)); !apierrors.IsConflict(err) {
		t.Fatalf("expected stale scale update, got %v", err)
	}
	edit := saved.DeepCopy()
	edit.Spec.Replicas = 7
	checkAPI(t, scale.Patch(ctx, parent, upstreamPatch(saved), client.WithSubResourceBody(edit)))
	if edit.Status.Selector != "app=demo" || edit.Spec.Replicas != 7 || edit.ResourceVersion == saved.ResourceVersion {
		t.Fatal("invalid scale patch")
	}
	owner := &unstructured.Unstructured{}
	owner.SetGroupVersionKind(apps.SchemeGroupVersion.WithKind("Deployment"))
	owner.SetName("demo")
	owner.SetNamespace(ns)
	body := &unstructured.Unstructured{}
	body.SetGroupVersionKind(autoscaling.SchemeGroupVersion.WithKind("Scale"))
	body.SetName("demo")
	body.SetNamespace(ns)
	body.SetResourceVersion(edit.ResourceVersion)
	body.Object["spec"] = map[string]any{"replicas": int64(6)}
	checkAPI(t, scale.Apply(ctx, client.ApplyConfigurationFromUnstructured(owner), client.FieldOwner("scaler"), client.ForceOwnership,
		&client.SubResourceApplyOptions{SubResourceBody: client.ApplyConfigurationFromUnstructured(body)}))
	status := api.SubResource("status")
	current := &apps.Deployment{}
	checkAPI(t, status.Get(ctx, parent, current))
	if current.ResourceVersion == edit.ResourceVersion || current.Spec.Replicas == nil || *current.Spec.Replicas != 6 {
		t.Fatal("lost parent revision across subresources")
	}
	current.Status.ReadyReplicas = 1
	checkAPI(t, status.Update(ctx, current))
	next := current.DeepCopy()
	next.Status.ReadyReplicas = 2
	checkAPI(t, status.Patch(ctx, next, upstreamPatch(current)))
	if next.Status.ReadyReplicas != 2 || next.ResourceVersion == current.ResourceVersion {
		t.Fatal("invalid status patch")
	}
	// Apply may populate its input with a full API response. Construct a
	// fresh sparse configuration so the status owner receives no spec.
	owner = &unstructured.Unstructured{}
	owner.SetGroupVersionKind(apps.SchemeGroupVersion.WithKind("Deployment"))
	owner.SetNamespace(ns)
	owner.SetName("demo")
	owner.SetResourceVersion(next.ResourceVersion)
	owner.Object["status"] = map[string]any{"availableReplicas": int64(1)}
	checkAPI(t, status.Apply(ctx, client.ApplyConfigurationFromUnstructured(owner), client.FieldOwner("readiness"), client.ForceOwnership))
}

// Give the operator permission on the two subresources only. Exercise a
// separate GVK, a same-kind status endpoint and a real revision conflict.
func TestKubernetesGeneratedSubresourceObjects(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "blood"} {
		t.Run(binary, func(t *testing.T) {
			c := provisionScopedOperator(t, cfg, "subobjects-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"watch"}},
				{APIGroups: []string{"apps"}, Resources: []string{"deployments/status", "deployments/scale"}, Verbs: []string{"get", "update", "patch"}, ResourceNames: []string{"demo"}},
			})
			original := createScaleFixture(t, t.Context(), c)
			prefix := "/apis/apps/v1/namespaces/" + c.ns + "/deployments/demo"
			var mu sync.Mutex
			var steps []string
			var revisions []string
			trace, front := proxyKubeconfigIntercept(t, c, true, func(r *http.Request, op string) bool {
				if !strings.Contains(op, "/namespaces/") && r.Method == "GET" {
					return false
				}
				path := strings.TrimPrefix(op, r.Method+" "+prefix+"/")
				if path != "status" && path != "scale" {
					t.Errorf("unexpected operation %s", op)
					return false
				}
				mu.Lock()
				defer mu.Unlock()
				call := r.Method + " " + path
				if r.URL.Query().Get("dryRun") == "All" {
					call += " dry"
				}
				apply := strings.HasPrefix(r.Header.Get("Content-Type"), "application/apply-patch+")
				if apply {
					call += " apply"
				}
				steps = append(steps, call)
				if r.Method == "GET" {
					return false
				}
				data, err := io.ReadAll(r.Body)
				r.Body.Close()
				r.Body = io.NopCloser(bytes.NewReader(data))
				var body struct {
					metav1.TypeMeta
					Metadata metav1.ObjectMeta `json:"metadata"`
					Status   json.RawMessage   `json:"status"`
					Spec     json.RawMessage   `json:"spec"`
				}
				if err != nil || json.Unmarshal(data, &body) != nil || body.Metadata.ResourceVersion == "" {
					t.Error("missing revision on subresource write")
				}
				revisions = append(revisions, body.Metadata.ResourceVersion)
				if r.Method == "PUT" {
					typ := metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"}
					if path == "scale" {
						typ = metav1.TypeMeta{APIVersion: "autoscaling/v1", Kind: "Scale"}
					}
					if body.TypeMeta != typ || body.Metadata.Name != "demo" || body.Metadata.Namespace != c.ns || body.Metadata.UID != original.UID {
						t.Errorf("wrong identity on %s: %v", op, body.TypeMeta)
					}
				} else if r.Method == "PATCH" {
					if apply {
						owner, kind, version := "readiness", "Deployment", "apps/v1"
						if path == "scale" {
							owner, kind, version = "scaler", "Scale", "autoscaling/v1"
						}
						if r.URL.Query().Get("fieldManager") != owner || r.URL.Query().Get("force") != "true" || body.APIVersion != version || body.Kind != kind || body.Metadata.Name != "demo" || body.Metadata.Namespace != c.ns {
							t.Error("wrong apply options, identity or GVK")
						}
					}
					if (!apply && !strings.HasPrefix(r.Header.Get("Content-Type"), "application/merge-patch+json")) ||
						(path == "status") != (body.Status != nil) || (path == "scale") != (body.Spec != nil) {
						t.Errorf("patch %s (%s) spec=%t status=%t", call, r.Header.Get("Content-Type"), body.Spec != nil, body.Status != nil)
					}
				}
				return false
			})
			var runner string
			if binary == "blood" {
				runner = compileModelConsumer(t, c.cfg, "subobjects", true, []liveModel{
					{"apis/apps/v1", "apps/v1,Deployment,scale", "scale"},
					{"apis/apps/v1", "apps/v1,Deployment,status", "status"},
				})
			}
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			if binary == "upstream" {
				upstreamNamedObjects(t, ctx, front, c.ns)
			} else {
				cmd := exec.CommandContext(ctx, runner, filepath.Join(c.dir, "operator.yaml"), c.ns)
				cmd.Env = []string{"PATH=", "HOME=" + t.TempDir()}
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("generated subresource client: %v %.600s", err, out)
				}
			}
			saved, err := c.admin.AppsV1().Deployments(c.ns).Get(ctx, "demo", metav1.GetOptions{})
			checkAPI(t, err)
			if saved.UID != original.UID || saved.Labels["keep"] != "yes" || saved.Generation != 4 || saved.Spec.Replicas == nil || *saved.Spec.Replicas != 6 || saved.Status.AvailableReplicas != 1 || saved.Status.ReadyReplicas != 2 || saved.Status.Replicas != 2 || saved.Spec.Template.Spec.Containers[0].Image != "example.invalid/app:v1" {
				t.Fatal("incorrect persisted scale, status, identity or hidden fields")
			}
			mu.Lock()
			defer mu.Unlock()
			want := []string{"GET scale", "PUT scale dry", "PUT scale", "PUT scale", "PATCH scale", "PATCH scale apply", "GET status", "PUT status", "PATCH status", "PATCH status apply"}
			if !slices.Equal(steps, want) || trace.count("ok PUT "+prefix+"/scale") != 2 {
				t.Fatalf("subresource calls %v, want %v", steps, want)
			}
			first := original.ResourceVersion
			if len(revisions) != 8 || revisions[0] != first || revisions[1] != first || revisions[2] != first || revisions[3] == first ||
				revisions[4] == revisions[3] || revisions[5] == revisions[4] || revisions[6] == revisions[5] || revisions[7] == revisions[6] || revisions[7] == saved.ResourceVersion {
				t.Fatalf("stale or missing revision in %v", revisions)
			}
		})
	}
}
