//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"mime"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	access "k8s.io/api/authorization/v1"
	autoscaling "k8s.io/api/autoscaling/v1"
	rbac "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer/protobuf"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type protobufSubresourceResult struct {
	Initial  autoscaling.Scale   `json:"initial"`
	Preview  autoscaling.Scale   `json:"preview"`
	Scaled   autoscaling.Scale   `json:"scaled"`
	Conflict int32               `json:"conflict"`
	Reason   metav1.StatusReason `json:"reason"`
	Current  apps.Deployment     `json:"current"`
	Updated  apps.Deployment     `json:"updated"`
	Patched  apps.Deployment     `json:"patched"`
}

func upstreamProtobufSubresources(t *testing.T, ctx context.Context, api client.Client, ns string) protobufSubresourceResult {
	t.Helper()
	var result protobufSubresourceResult
	parent := &apps.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: ns}}
	scale := api.SubResource("scale")
	checkAPI(t, scale.Get(ctx, parent, &result.Initial))
	result.Preview = *result.Initial.DeepCopy()
	result.Preview.Spec.Replicas = 4
	checkAPI(t, scale.Update(ctx, parent, client.WithSubResourceBody(&result.Preview), client.DryRunAll))
	result.Scaled = *result.Initial.DeepCopy()
	result.Scaled.Spec.Replicas = 0
	checkAPI(t, scale.Update(ctx, parent, client.WithSubResourceBody(&result.Scaled)))
	stale := result.Initial.DeepCopy()
	stale.Spec.Replicas = 9
	err := scale.Update(ctx, parent, client.WithSubResourceBody(stale))
	var conflict apierrors.APIStatus
	if !apierrors.IsConflict(err) || !errors.As(err, &conflict) {
		t.Fatalf("expected a stale scale update conflict, got %v", err)
	}
	result.Conflict, result.Reason = conflict.Status().Code, conflict.Status().Reason

	status := api.SubResource("status")
	checkAPI(t, status.Get(ctx, parent, &result.Current))
	result.Updated = *result.Current.DeepCopy()
	result.Updated.Status.ReadyReplicas = 1
	checkAPI(t, status.Update(ctx, &result.Updated))
	result.Patched = *result.Updated.DeepCopy()
	result.Patched.Status.ReadyReplicas = 2
	checkAPI(t, status.Patch(ctx, &result.Patched, upstreamPatch(&result.Updated)))
	return result
}

// Only the named subresources are authorized. The URL always identifies the
// Deployment, but the scale representation belongs to a different API group.
func TestKubernetesProtobufSubresources(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			c := createScopedOperator(t, cfg, "proto-subresources-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{"apps"}, Resources: []string{"deployments/scale"}, ResourceNames: []string{"demo"}, Verbs: []string{"get", "update"}},
				{APIGroups: []string{"apps"}, Resources: []string{"deployments/status"}, ResourceNames: []string{"demo"}, Verbs: []string{"get", "update", "patch"}},
			})
			awaitMetricsAccess(t, c.cfg, &access.ResourceAttributes{
				Namespace: c.ns, Group: "apps", Resource: "deployments", Subresource: "scale", Name: "demo", Verb: "get",
			}, "", true)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			original := createScaleFixture(t, ctx, c)
			root := "/apis/apps/v1/namespaces/" + c.ns + "/deployments/demo/"
			type message struct {
				op, media, dryRun string
				code              int
				raw               []byte
			}
			read := func(body *io.ReadCloser) []byte {
				raw, err := io.ReadAll(*body)
				(*body).Close()
				if err != nil {
					t.Errorf("reading local gateway body: %v", err)
				}
				*body = io.NopCloser(bytes.NewReader(raw))
				return raw
			}
			var mu sync.Mutex
			var sent, received []message
			_, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
				switch op {
				case "GET /api", "GET /apis", "GET /apis/apps", "GET /apis/apps/v1", "GET /apis/autoscaling", "GET /apis/autoscaling/v1":
					return false
				}
				if strings.ReplaceAll(r.Header.Get("Accept"), " ", "") != protobufAccept {
					t.Errorf("%s unexpected Accept %q", op, r.Header.Get("Accept"))
				}
				r.Header.Set("Accept-Encoding", "identity")
				raw := read(&r.Body)
				mu.Lock()
				sent = append(sent, message{op: op, media: r.Header.Get("Content-Type"), dryRun: r.URL.Query().Get("dryRun"), raw: raw})
				mu.Unlock()
				return false
			}, func(r *http.Response) {
				if !strings.HasPrefix(r.Request.URL.Path, root) {
					return
				}
				raw := read(&r.Body)
				mu.Lock()
				received = append(received, message{op: r.Request.Method + " " + r.Request.URL.Path, media: r.Header.Get("Content-Type"), code: r.StatusCode, raw: raw})
				mu.Unlock()
			})
			var result protobufSubresourceResult
			if binary == "upstream" {
				result = upstreamProtobufSubresources(t, ctx, protobufUpstream(t, front), c.ns)
			} else {
				cmd := c.configured(ctx, binary, "--protobuf-subresources")
				cmd.Stdin = strings.NewReader(c.ns)
				data, err := cmd.Output()
				checkAPI(t, err)
				checkAPI(t, json.Unmarshal(data, &result))
			}
			saved, err := c.admin.AppsV1().Deployments(c.ns).Get(ctx, "demo", metav1.GetOptions{})
			checkAPI(t, err)
			mu.Lock()
			defer mu.Unlock()
			if len(sent) != 7 || len(received) != 7 {
				t.Fatalf("expected seven subresource operations without retries, got %d calls and %d responses", len(sent), len(received))
			}
			serializer := protobuf.NewSerializer(scheme.Scheme, scheme.Scheme)
			decode := func(m message, expected schema.GroupVersionKind) runtime.Object {
				t.Helper()
				media, _, err := mime.ParseMediaType(m.media)
				if err != nil || media != runtime.ContentTypeProtobuf || !bytes.HasPrefix(m.raw, []byte("k8s\x00")) {
					t.Fatalf("%s code %d expected Kubernetes protobuf, got %q", m.op, m.code, m.media)
				}
				obj, gvk, err := serializer.Decode(m.raw, nil, nil)
				checkAPI(t, err)
				if gvk == nil || *gvk != expected {
					t.Fatalf("%s expected %s, got %v", m.op, expected, gvk)
				}
				return obj
			}
			checkIdentity := func(obj metav1.Object, rv string) {
				t.Helper()
				if obj.GetName() != original.Name || obj.GetNamespace() != c.ns || obj.GetUID() != original.UID || rv == "" || obj.GetResourceVersion() != rv {
					t.Fatalf("expected %s/demo at revision %s, got %s/%s at %s or changed UID", c.ns, rv, obj.GetNamespace(), obj.GetName(), obj.GetResourceVersion())
				}
			}
			checkScale := func(obj *autoscaling.Scale, rv string, replicas int32) {
				t.Helper()
				checkIdentity(obj, rv)
				if obj.Spec.Replicas != replicas || obj.Status.Replicas != 2 || obj.Status.Selector != "app=demo" {
					t.Fatalf("unexpected Scale spec/status: %+v %+v", obj.Spec, obj.Status)
				}
			}
			wantSpec := original.Spec.DeepCopy()
			*wantSpec.Replicas = 0
			checkDeployment := func(obj *apps.Deployment, rv string, ready int32) {
				t.Helper()
				checkIdentity(obj, rv)
				wantStatus := original.Status
				wantStatus.ReadyReplicas = ready
				if obj.Generation != original.Generation+1 || !maps.Equal(obj.Labels, original.Labels) || !equality.Semantic.DeepEqual(obj.Spec, *wantSpec) || !equality.Semantic.DeepEqual(obj.Status, wantStatus) {
					t.Fatalf("unexpected Deployment at revision %s: generation %d, labels %v, ready %d, want %d", rv, obj.Generation, obj.Labels, obj.Status.ReadyReplicas, ready)
				}
			}
			first, scaled, updated, patched := original.ResourceVersion, result.Scaled.ResourceVersion, result.Updated.ResourceVersion, saved.ResourceVersion
			if len(map[string]bool{first: true, scaled: true, updated: true, patched: true}) != 4 || result.Conflict != 409 || result.Reason != metav1.StatusReasonConflict {
				t.Fatalf("unexpected revisions %q, conflict %d %q", []string{first, scaled, updated, patched}, result.Conflict, result.Reason)
			}
			checkScale(&result.Initial, first, 3)
			checkScale(&result.Preview, first, 4)
			checkScale(&result.Scaled, scaled, 0)
			checkDeployment(&result.Current, scaled, 0)
			checkDeployment(&result.Updated, updated, 1)
			checkDeployment(&result.Patched, patched, 2)
			checkDeployment(saved, patched, 2)

			deployment := apps.SchemeGroupVersion.WithKind("Deployment")
			scale := autoscaling.SchemeGroupVersion.WithKind("Scale")
			for i, want := range []struct {
				method, name, dryRun string
				code                 int
				rv                   string
				replicas             int32
			}{
				{"GET", "scale", "", 200, first, 3},
				{"PUT", "scale", "All", 200, first, 4},
				{"PUT", "scale", "", 200, scaled, 0},
				{"PUT", "scale", "", 409, "", 9},
				{"GET", "status", "", 200, scaled, 0},
				{"PUT", "status", "", 200, updated, 1},
				{"PATCH", "status", "", 200, patched, 2},
			} {
				req, res := sent[i], received[i]
				op := want.method + " " + root + want.name
				if req.op != op || res.op != op || req.dryRun != want.dryRun || res.code != want.code {
					t.Fatalf("step %d: %s dryRun=%q -> %s %d", i, req.op, req.dryRun, res.op, res.code)
				}
				switch want.method {
				case "GET":
					if len(req.raw) != 0 {
						t.Fatal("unexpected GET body")
					}
				case "PUT":
					if want.name == "scale" {
						checkScale(decode(req, scale).(*autoscaling.Scale), first, want.replicas)
					} else {
						checkDeployment(decode(req, deployment).(*apps.Deployment), scaled, want.replicas)
					}
				case "PATCH":
					media, _, err := mime.ParseMediaType(req.media)
					if err != nil || media != "application/merge-patch+json" {
						t.Fatalf("unexpected PATCH media type %q", req.media)
					}
					var body any
					checkAPI(t, json.Unmarshal(req.raw, &body))
					if !equality.Semantic.DeepEqual(body, map[string]any{"metadata": map[string]any{"resourceVersion": updated}, "status": map[string]any{"readyReplicas": float64(2)}}) {
						t.Fatalf("unexpected status merge patch %s", req.raw)
					}
				}
				switch {
				case res.code == 409:
					status := decode(res, schema.GroupVersionKind{Version: "v1", Kind: "Status"}).(*metav1.Status)
					if status.Status != metav1.StatusFailure || status.Code != result.Conflict || status.Reason != result.Reason || status.Details == nil || status.Details.Name != "demo" {
						t.Fatal("stale scale PUT returned an inconsistent Status")
					}
				case want.name == "scale":
					checkScale(decode(res, scale).(*autoscaling.Scale), want.rv, want.replicas)
				default:
					checkDeployment(decode(res, deployment).(*apps.Deployment), want.rv, want.replicas)
				}
			}
		})
	}
}
