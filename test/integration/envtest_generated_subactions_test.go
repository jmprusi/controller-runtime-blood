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
	"strings"
	"testing"
	"time"

	auth "k8s.io/api/authentication/v1"
	access "k8s.io/api/authorization/v1"
	core "k8s.io/api/core/v1"
	policy "k8s.io/api/policy/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func subActionFixture(t *testing.T, cfg *rest.Config, ns string) *testCluster {
	t.Helper()
	subs := []string{"pods/binding", "pods/eviction", "serviceaccounts/token"}
	c := createScopedOperator(t, cfg, ns, []rbac.PolicyRule{{APIGroups: []string{""}, Resources: subs, Verbs: []string{"create"}}})
	for _, route := range subs {
		resource, sub, _ := strings.Cut(route, "/")
		awaitMetricsPermission(t, c.cfg, &access.ResourceAttributes{Verb: "create", Resource: resource, Subresource: sub, Namespace: ns}, true)
	}
	// No assigned role, no running kubelet and a test-only audience.
	_, err := c.admin.CoreV1().ServiceAccounts(ns).Create(t.Context(), &core.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "fixture"}}, metav1.CreateOptions{})
	checkAPI(t, err)
	for _, name := range []string{"waiting", "spare", "preview"} {
		_, err = c.admin.CoreV1().Pods(ns).Create(t.Context(), &core.Pod{ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: core.PodSpec{Containers: []core.Container{{Name: "job", Image: "localhost/job:lab", ImagePullPolicy: core.PullNever}}},
		}, metav1.CreateOptions{})
		checkAPI(t, err)
	}
	return c
}

func upstreamSubActions(t *testing.T, ctx context.Context, cfg *rest.Config, ns string, wire bool) {
	t.Helper()
	var api client.Client
	if wire {
		api = protobufUpstream(t, cfg)
	} else {
		cfg = rest.CopyConfig(cfg)
		cfg.ContentType, cfg.AcceptContentTypes = "application/json", "application/json"
		cfg.DisableCompression = true
		var err error
		api, err = client.New(cfg, client.Options{})
		checkAPI(t, err)
	}
	meta := func(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Name: name, Namespace: ns} }
	strict := client.FieldValidation("Strict")
	pod := &core.Pod{ObjectMeta: meta("waiting")}
	req := &core.Binding{ObjectMeta: meta("waiting"), Target: core.ObjectReference{Kind: "Node", Name: "fixture-node"}}
	checkAPI(t, api.SubResource("binding").Create(ctx, pod, req, strict))
	for _, name := range []string{"preview", "spare"} {
		evict := &policy.Eviction{ObjectMeta: meta(name), DeleteOptions: &metav1.DeleteOptions{GracePeriodSeconds: new(int64(0))}}
		opts := []client.SubResourceCreateOption{strict}
		if name == "preview" {
			opts = append(opts, client.DryRunAll)
		}
		checkAPI(t, api.SubResource("eviction").Create(ctx, &core.Pod{ObjectMeta: meta(name)}, evict, opts...))
	}
	token := &auth.TokenRequest{ObjectMeta: meta("fixture"), Spec: auth.TokenRequestSpec{Audiences: []string{"urn:operator:fixture"}, ExpirationSeconds: new(int64(600))}}
	if err := api.SubResource("token").Create(ctx, &core.ServiceAccount{ObjectMeta: meta("fixture")}, token, strict); err != nil {
		t.Fatalf("request for fixture account failed (%T)", err)
	}
	if token.Status.Token == "" || token.Status.ExpirationTimestamp.IsZero() {
		t.Fatal("missing TokenRequest result")
	}
}

func TestKubernetesGeneratedSubresourceActions(t *testing.T) {
	exerciseGeneratedSubresourceActions(t, false)
}

func exerciseGeneratedSubresourceActions(t *testing.T, wire bool) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "blood"} {
		t.Run(binary, func(t *testing.T) {
			c := subActionFixture(t, cfg, "sub-actions-"+binary)
			prefix := "/api/v1/namespaces/" + c.ns + "/"
			want := map[string]metav1.TypeMeta{
				prefix + "pods/waiting/binding":          {APIVersion: "v1", Kind: "Binding"},
				prefix + "pods/preview/eviction":         {APIVersion: "policy/v1", Kind: "Eviction"},
				prefix + "pods/spare/eviction":           {APIVersion: "policy/v1", Kind: "Eviction"},
				prefix + "serviceaccounts/fixture/token": {APIVersion: "authentication.k8s.io/v1", Kind: "TokenRequest"},
			}
			trace, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
				if r.Method == "GET" && !strings.Contains(op, "/namespaces/") {
					return false
				}
				path := strings.TrimPrefix(op, "POST ")
				typ, ok := want[path]
				if !ok || r.Method != "POST" {
					t.Errorf("unexpected operation %s", op)
					return false
				}
				if r.URL.Query().Get("fieldValidation") != "Strict" || (r.URL.Query().Get("dryRun") == "All") != strings.Contains(path, "/preview/") {
					t.Errorf("wrong options on %s", op)
				}
				var data []byte
				var err error
				if wire {
					checkActionAccept(t, r)
					data = actionWireDocument(t, r.Header, &r.Body)
				} else {
					data, err = io.ReadAll(r.Body)
					r.Body.Close()
					r.Body = io.NopCloser(bytes.NewReader(data))
				}
				var body struct {
					metav1.TypeMeta
					Meta   metav1.ObjectMeta     `json:"metadata"`
					Spec   auth.TokenRequestSpec `json:"spec"`
					Delete *metav1.DeleteOptions `json:"deleteOptions"`
				}
				if err != nil || json.Unmarshal(data, &body) != nil || body.TypeMeta != typ || body.Meta.Namespace != c.ns || body.Meta.Name != strings.Split(path, "/")[6] {
					t.Errorf("wrong target type or identity on %s, got %s %s (%s)", op, body.APIVersion, body.Kind, r.Header.Get("Content-Type"))
				}
				if typ.Kind == "Eviction" && (body.Delete == nil || body.Delete.GracePeriodSeconds == nil || *body.Delete.GracePeriodSeconds != 0) {
					t.Error("missing explicit eviction grace period")
				}
				if typ.Kind == "TokenRequest" && (len(body.Spec.Audiences) != 1 || body.Spec.Audiences[0] != "urn:operator:fixture" || body.Spec.ExpirationSeconds == nil || *body.Spec.ExpirationSeconds != 600) {
					t.Error("wrong fixture audience or lifetime")
				}
				return false
			}, func(r *http.Response) {
				if r.Request.Method != "POST" || r.StatusCode >= 300 {
					return
				}
				var data []byte
				var err error
				if wire {

					data = actionWireDocument(t, r.Header, &r.Body)
				} else {
					data, err = io.ReadAll(r.Body)
					r.Body.Close()
					r.Body = io.NopCloser(bytes.NewReader(data))
				}
				var result metav1.TypeMeta
				if err != nil || json.Unmarshal(data, &result) != nil {
					t.Errorf("missing subresource response (%s, %s)", r.Header.Get("Content-Type"), r.Header.Get("Content-Encoding"))
					return
				}
				expected := metav1.TypeMeta{APIVersion: "v1", Kind: "Status"}
				if strings.HasSuffix(r.Request.URL.Path, "/token") {
					expected = want[r.Request.URL.Path]
				}
				if result != expected {
					t.Errorf("unexpected response type on %s: %s %s", r.Request.URL.Path, result.APIVersion, result.Kind)
				}
			})
			var runner string
			if binary == "blood" {
				runner = compileModelConsumer(t, c.cfg, "subactions", false, []liveModel{
					{"api/v1", "v1,Pod,binding", "pod_binding"},
					{"api/v1", "v1,Pod,eviction", "pod_eviction"},
					{"api/v1", "v1,ServiceAccount,token", "serviceaccount_token"},
				})
			}
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			if binary == "upstream" {
				upstreamSubActions(t, ctx, front, c.ns, wire)
			} else {
				cmd := exec.CommandContext(ctx, runner, filepath.Join(c.dir, "operator.yaml"), c.ns)
				if wire {
					cmd.Args = append(cmd.Args, "--protobuf")
				}
				cmd.Env = []string{"PATH=", "HOME=" + t.TempDir()}
				// Never echo a body or token, including on failure.
				if err := cmd.Run(); err != nil {
					t.Fatalf("generated subresource consumer failed: %v", err)
				}
			}
			for path := range want {
				if trace.count("POST "+path) != 1 || trace.count("ok POST "+path) != 1 {
					t.Errorf("expected exactly one successful POST for %s", path)
				}
			}
			pods := c.admin.CoreV1().Pods(c.ns)
			pod, err := pods.Get(ctx, "waiting", metav1.GetOptions{})
			checkAPI(t, err)
			if pod.Spec.NodeName != "fixture-node" {
				t.Error("missing Pod binding")
			}
			_, err = pods.Get(ctx, "spare", metav1.GetOptions{})
			if !apierrors.IsNotFound(err) {
				t.Error("eviction did not remove the spare Pod")
			}
			pod, err = pods.Get(ctx, "preview", metav1.GetOptions{})
			checkAPI(t, err)
			if pod.DeletionTimestamp != nil {
				t.Error("dry-run evicted the preview Pod")
			}
		})
	}
}
