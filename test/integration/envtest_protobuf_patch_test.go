//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	"k8s.io/apimachinery/pkg/runtime/serializer/protobuf"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type wirePatchStep struct {
	Sub     string `json:"sub"`
	Format  string `json:"format"`
	Body    string `json:"body"`
	Preview bool   `json:"preview"`
}

type wirePatchReply struct {
	Body   string              `json:"body"`
	Code   int32               `json:"code"`
	Reason metav1.StatusReason `json:"reason"`
}

var wirePatchMedia = map[string]types.PatchType{
	"json": types.JSONPatchType, "merge": types.MergePatchType,
	"strategic": types.StrategicMergePatchType, "apply": types.ApplyPatchType,
}

func upstreamWirePatch(t *testing.T, ctx context.Context, api client.Client, ns string, s wirePatchStep) wirePatchReply {
	t.Helper()
	parent := &apps.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: ns}}
	patch := client.RawPatch(wirePatchMedia[s.Format], []byte(s.Body))
	var obj client.Object = parent
	var err error
	if s.Sub == "" {
		var opts []client.PatchOption
		if s.Format == "apply" {
			opts = append(opts, client.FieldOwner("wire-tests"))
		}
		if s.Preview {
			opts = append(opts, client.DryRunAll)
		}
		err = api.Patch(ctx, parent, patch, opts...)
	} else {
		var opts []client.SubResourcePatchOption
		if s.Sub == "scale" {
			obj = &autoscaling.Scale{}
			opts = append(opts, client.WithSubResourceBody(obj))
		}
		if s.Preview {
			opts = append(opts, client.DryRunAll)
		}
		err = api.SubResource(s.Sub).Patch(ctx, parent, patch, opts...)
	}
	if err != nil {
		var status apierrors.APIStatus
		if !errors.As(err, &status) {
			t.Fatal(err)
		}
		return wirePatchReply{Code: status.Status().Code, Reason: status.Status().Reason}
	}
	data, err := json.Marshal(obj)
	checkAPI(t, err)
	return wirePatchReply{Body: string(data)}
}

// Every PATCH keeps its own media type. Accept controls the representation
// of the returned object and the failure Status, independently of the body.
func TestKubernetesProtobufPatches(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			c := createScopedOperator(t, cfg, "proto-patch-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{"apps"}, Resources: []string{"deployments", "deployments/status", "deployments/scale"}, ResourceNames: []string{"demo"}, Verbs: []string{"patch"}},
			})
			awaitMetricsAccess(t, c.cfg, &access.ResourceAttributes{Namespace: c.ns, Group: "apps", Resource: "deployments", Name: "demo", Verb: "patch"}, "", true)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			original := createScaleFixture(t, ctx, c)
			root := "/apis/apps/v1/namespaces/" + c.ns + "/deployments/demo"
			steps := []wirePatchStep{
				{"", "merge", `{"metadata":{"labels":{"wire":"merge"}}}`, false},
				{"", "json", `[{"op":"test","path":"/metadata/labels/wire","value":"merge"},{"op":"replace","path":"/metadata/labels/wire","value":"json"}]`, false},
				{"", "strategic", `{"spec":{"template":{"spec":{"containers":[{"name":"app","env":[{"name":"WIRE","value":"ok"}]}]}}}}`, false},
				{"", "apply", fmt.Sprintf(`{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"demo","namespace":%q,"labels":{"applied":"yes"}}}`, c.ns), false},
				{"status", "json", `[{"op":"add","path":"/status/readyReplicas","value":1}]`, false},
				{"status", "strategic", `{"status":{"readyReplicas":2}}`, true},
				{"scale", "json", `[{"op":"replace","path":"/spec/replicas","value":6}]`, true},
				{"scale", "merge", `{"spec":{"replicas":4}}`, false},
				{"", "merge", fmt.Sprintf(`{"metadata":{"resourceVersion":%q,"labels":{"lost":"yes"}}}`, original.ResourceVersion), false},
			}
			type packet struct {
				op, media, dry, manager string
				code                    int
				raw                     []byte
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
			var sent, received []packet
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
				sent = append(sent, packet{op: op, media: r.Header.Get("Content-Type"), dry: r.URL.Query().Get("dryRun"), manager: r.URL.Query().Get("fieldManager"), raw: raw})
				mu.Unlock()
				return false
			}, func(r *http.Response) {
				if !strings.HasPrefix(r.Request.URL.Path, root) {
					return
				}
				raw := read(&r.Body)
				mu.Lock()
				received = append(received, packet{op: r.Request.Method + " " + r.Request.URL.Path, media: r.Header.Get("Content-Type"), code: r.StatusCode, raw: raw})
				mu.Unlock()
			})
			var replies []wirePatchReply
			if binary == "upstream" {
				api := protobufUpstream(t, front)
				for _, step := range steps {
					replies = append(replies, upstreamWirePatch(t, ctx, api, c.ns, step))
				}
			} else {
				cmd := c.configured(ctx, binary, "--protobuf-patches")
				body, err := json.Marshal(map[string]any{"ns": c.ns, "steps": steps})
				checkAPI(t, err)
				cmd.Stdin = bytes.NewReader(body)
				data, err := cmd.Output()
				checkAPI(t, err)
				checkAPI(t, json.Unmarshal(data, &replies))
			}
			saved, err := c.admin.AppsV1().Deployments(c.ns).Get(ctx, "demo", metav1.GetOptions{})
			checkAPI(t, err)
			mu.Lock()
			defer mu.Unlock()
			if len(sent) != len(steps) || len(received) != len(steps) || len(replies) != len(steps) {
				t.Fatalf("want exactly one round trip per step (%d), got %d requests, %d responses and %d results", len(steps), len(sent), len(received), len(replies))
			}
			codec := protobuf.NewSerializer(scheme.Scheme, scheme.Scheme)
			rv := original.ResourceVersion
			for i, step := range steps {
				req, res, reply := sent[i], received[i], replies[i]
				op := "PATCH " + root
				if step.Sub != "" {
					op += "/" + step.Sub
				}
				wantDry, wantManager := "", ""
				if step.Preview {
					wantDry = "All"
				}
				if step.Format == "apply" {
					wantManager = "wire-tests"
				}
				if req.op != op || res.op != op || req.media != string(wirePatchMedia[step.Format]) || req.dry != wantDry || req.manager != wantManager || string(req.raw) != step.Body {
					t.Fatalf("step %d: unexpected request %s %q dryRun=%q fieldManager=%q body %q", i, req.op, req.media, req.dry, req.manager, req.raw)
				}
				media, _, err := mime.ParseMediaType(res.media)
				if err != nil || media != runtime.ContentTypeProtobuf || !bytes.HasPrefix(res.raw, []byte("k8s\x00")) {
					t.Fatalf("step %d: expected protobuf, got %q with status %d", i, res.media, res.code)
				}
				wire, gvk, err := codec.Decode(res.raw, nil, nil)
				checkAPI(t, err)
				if i == len(steps)-1 {
					status, ok := wire.(*metav1.Status)
					if !ok || res.code != 409 || status.Code != 409 || status.Reason != metav1.StatusReasonConflict || reply.Code != status.Code || reply.Reason != status.Reason || reply.Body != "" {
						t.Fatalf("expected Conflict, got %v and %+v", gvk, reply)
					}
					continue
				}
				if res.code != 200 || reply.Code != 0 || reply.Reason != "" {
					t.Fatalf("step %d: HTTP %d returned %d %q", i, res.code, reply.Code, reply.Reason)
				}
				var actual client.Object = &apps.Deployment{}
				expected := apps.SchemeGroupVersion.WithKind("Deployment")
				if step.Sub == "scale" {
					actual = &autoscaling.Scale{}
					expected = autoscaling.SchemeGroupVersion.WithKind("Scale")
				}
				checkAPI(t, json.Unmarshal([]byte(reply.Body), actual))
				if gvk == nil || *gvk != expected || actual.GetUID() != original.UID || actual.GetNamespace() != c.ns || actual.GetName() != "demo" || actual.GetResourceVersion() == "" {
					t.Fatalf("step %d: invalid type or identity %v, %s/%s", i, gvk, actual.GetNamespace(), actual.GetName())
				}
				actual.GetObjectKind().SetGroupVersionKind(expected)
				wire.GetObjectKind().SetGroupVersionKind(expected)
				if !equality.Semantic.DeepEqual(actual, wire) {
					t.Fatalf("step %d: client result differs from the protobuf reply", i)
				}
				if (rv == actual.GetResourceVersion()) != step.Preview {
					t.Fatalf("step %d: wrong dry-run revision", i)
				}
				rv = actual.GetResourceVersion()
				switch obj := actual.(type) {
				case *autoscaling.Scale:
					if obj.Spec.Replicas != map[bool]int32{true: 6, false: 4}[step.Preview] || obj.Status.Replicas != 2 {
						t.Fatalf("step %d: wrong scale", i)
					}
				case *apps.Deployment:
					if i == 0 && obj.Labels["wire"] != "merge" || i >= 1 && obj.Labels["wire"] != "json" || i >= 3 && obj.Labels["applied"] != "yes" || i == 4 && obj.Status.ReadyReplicas != 1 || i == 5 && obj.Status.ReadyReplicas != 2 {
						t.Fatalf("step %d: patch result lost fields", i)
					}
				}
			}
			containers := saved.Spec.Template.Spec.Containers
			if saved.ResourceVersion != rv || saved.Labels["keep"] != "yes" || saved.Labels["lost"] != "" || saved.Labels["applied"] != "yes" || saved.Status.ReadyReplicas != 1 || saved.Spec.Replicas == nil || *saved.Spec.Replicas != 4 ||
				len(containers) != 1 || containers[0].Image != "example.invalid/app:v1" || len(containers[0].Env) != 1 || containers[0].Env[0].Value != "ok" {
				t.Fatal("unexpected persisted Deployment after dry-run and conflict")
			}
		})
	}
}
