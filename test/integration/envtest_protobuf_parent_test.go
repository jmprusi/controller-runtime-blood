//go:build envtest

package integration

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"io"
	"mime"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	access "k8s.io/api/authorization/v1"
	cert "k8s.io/api/certificates/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer/protobuf"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const parentSigner = "example.test/fixture"

type parentWrite struct {
	path, subresource string
	gvk               schema.GroupVersionKind
	desired           client.Object
	read              func(context.Context) (client.Object, error)
}

func parentWriteFixtures(t *testing.T, ctx context.Context, c *testCluster) []parentWrite {
	t.Helper()
	namespaces := c.admin.CoreV1().Namespaces()
	ns, err := namespaces.Get(ctx, c.ns, metav1.GetOptions{})
	checkAPI(t, err)
	ns.Spec.Finalizers = append(ns.Spec.Finalizers, "example.test/keep")

	_, key, err := ed25519.GenerateKey(rand.Reader)
	checkAPI(t, err)
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "fixture"}}, key)
	checkAPI(t, err)
	requests := c.admin.CertificatesV1().CertificateSigningRequests()
	csr, err := requests.Create(ctx, &cert.CertificateSigningRequest{
		ObjectMeta: metav1.ObjectMeta{Name: c.ns, Labels: map[string]string{"keep": "yes"}},
		Spec:       cert.CertificateSigningRequestSpec{Request: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der}), SignerName: parentSigner, Usages: []cert.KeyUsage{cert.UsageClientAuth}},
	}, metav1.CreateOptions{})
	checkAPI(t, err)
	now := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	csr.Status.Conditions = []cert.CertificateSigningRequestCondition{{Type: cert.CertificateApproved, Status: core.ConditionTrue, Reason: "Fixture", Message: "approved by local fixture", LastUpdateTime: now, LastTransitionTime: now}}

	pods := c.admin.CoreV1().Pods(c.ns)
	pod := func(name string) *core.Pod {
		t.Helper()
		out, err := pods.Create(ctx, &core.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"keep": "yes"}},
			Spec: core.PodSpec{ServiceAccountName: "greeting-worker", AutomountServiceAccountToken: new(false), Containers: []core.Container{{
				Name: "app", Image: "example.invalid/app:1",
				Resources: core.ResourceRequirements{Requests: core.ResourceList{core.ResourceCPU: resource.MustParse("100m")}},
			}}},
		}, metav1.CreateOptions{})
		checkAPI(t, err)
		return out
	}
	debug, resizer := pod("debug"), pod("resizer")
	debug.Spec.EphemeralContainers = []core.EphemeralContainer{{
		EphemeralContainerCommon: core.EphemeralContainerCommon{
			Name: "debugger", Image: "example.invalid/debug:1", ImagePullPolicy: core.PullIfNotPresent,
			TerminationMessagePolicy: core.TerminationMessageReadFile, TerminationMessagePath: "/dev/termination-log",
		},
		TargetContainerName: "app",
	}}
	resizer.Spec.Containers[0].Resources.Requests[core.ResourceCPU] = resource.MustParse("250m")
	base := "/api/v1/namespaces/" + c.ns
	steps := []parentWrite{
		{base, "finalize", core.SchemeGroupVersion.WithKind("Namespace"), ns, func(ctx context.Context) (client.Object, error) {
			return namespaces.Get(ctx, c.ns, metav1.GetOptions{})
		}},
		{"/apis/certificates.k8s.io/v1/certificatesigningrequests/" + c.ns, "approval", cert.SchemeGroupVersion.WithKind("CertificateSigningRequest"), csr, func(ctx context.Context) (client.Object, error) { return requests.Get(ctx, c.ns, metav1.GetOptions{}) }},
		{base + "/pods/debug", "ephemeralcontainers", core.SchemeGroupVersion.WithKind("Pod"), debug, func(ctx context.Context) (client.Object, error) {
			return pods.Get(ctx, debug.Name, metav1.GetOptions{})
		}},
		{base + "/pods/resizer", "resize", core.SchemeGroupVersion.WithKind("Pod"), resizer, func(ctx context.Context) (client.Object, error) {
			return pods.Get(ctx, resizer.Name, metav1.GetOptions{})
		}},
	}
	for _, s := range steps {
		s.desired.GetObjectKind().SetGroupVersionKind(s.gvk)
		s.desired.SetManagedFields(nil)
	}
	return steps
}

func (s parentWrite) patch(t *testing.T) []byte {
	t.Helper()
	change := map[string]any{"metadata": map[string]string{"resourceVersion": s.desired.GetResourceVersion()}}
	switch s.subresource {
	case "approval":
		change["status"] = s.desired.(*cert.CertificateSigningRequest).Status
	case "ephemeralcontainers":
		change["spec"] = map[string]any{"ephemeralContainers": s.desired.(*core.Pod).Spec.EphemeralContainers}
	case "resize":
		change["spec"] = map[string]any{"containers": s.desired.(*core.Pod).Spec.Containers}
	default:
		t.Fatalf("no patch for %s", s.subresource)
	}
	raw, err := json.Marshal(change)
	checkAPI(t, err)
	return raw
}

// Unlike Scale and TokenRequest, each endpoint consumes and returns its
// registered parent kind. Observe and decode both directions, independently
// comparing each success with a fresh administrator read.
func TestKubernetesProtobufParent(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			c := createScopedOperator(t, cfg, "proto-parent-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"pods/ephemeralcontainers"}, ResourceNames: []string{"debug"}, Verbs: []string{"get", "patch", "update"}},
				{APIGroups: []string{""}, Resources: []string{"pods/resize"}, ResourceNames: []string{"resizer"}, Verbs: []string{"get", "patch", "update"}},
			})
			c.bindClusterRules(t, "parent", "greeting-worker",
				rbac.PolicyRule{APIGroups: []string{""}, Resources: []string{"namespaces/finalize"}, ResourceNames: []string{c.ns}, Verbs: []string{"update"}},
				rbac.PolicyRule{APIGroups: []string{cert.GroupName}, Resources: []string{"certificatesigningrequests/approval"}, ResourceNames: []string{c.ns}, Verbs: []string{"get", "patch", "update"}},
				rbac.PolicyRule{APIGroups: []string{cert.GroupName}, Resources: []string{"signers"}, ResourceNames: []string{parentSigner}, Verbs: []string{"approve"}},
			)
			awaitMetricsAccess(t, c.cfg, &access.ResourceAttributes{Resource: "namespaces", Subresource: "finalize", Name: c.ns, Verb: "update"}, "", true)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			steps := parentWriteFixtures(t, ctx, c)
			initial := make([]client.Object, len(steps))
			for i, s := range steps {
				obj, err := s.read(ctx)
				checkAPI(t, err)
				obj.GetObjectKind().SetGroupVersionKind(s.gvk)
				initial[i] = obj
			}
			type wire struct {
				op, media string
				code      int
				raw       []byte
			}
			read := func(body *io.ReadCloser) []byte {
				data, err := io.ReadAll(*body)
				(*body).Close()
				if err != nil {
					t.Errorf("read gateway message: %v", err)
				}
				*body = io.NopCloser(bytes.NewReader(data))
				return data
			}
			var mu sync.Mutex
			var sent, received []wire
			discovery := func(op string) bool {
				switch op {
				case "GET /api", "GET /apis", "GET /api/v1", "GET /apis/certificates.k8s.io", "GET /apis/certificates.k8s.io/v1":
					return true
				}
				return false
			}
			_, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
				if discovery(op) {
					return false
				}
				dry := r.URL.Query()["dryRun"]
				validDryRun := len(dry) == 0
				if r.Method == "PATCH" {
					validDryRun = len(dry) == 1 && dry[0] == "All"
				}
				if strings.ReplaceAll(r.Header.Get("Accept"), " ", "") != protobufAccept || !validDryRun {
					t.Errorf("%s unexpected Accept or dry-run option", op)
				}
				r.Header.Set("Accept-Encoding", "identity")
				msg := wire{op: op, media: r.Header.Get("Content-Type"), raw: read(&r.Body)}
				mu.Lock()
				sent = append(sent, msg)
				mu.Unlock()
				return false
			}, func(r *http.Response) {
				if discovery(r.Request.Method + " " + r.Request.URL.Path) {
					return
				}
				msg := wire{op: r.Request.Method + " " + r.Request.URL.Path, media: r.Header.Get("Content-Type"), code: r.StatusCode, raw: read(&r.Body)}
				mu.Lock()
				received = append(received, msg)
				mu.Unlock()
			})
			var results []protobufReply
			if binary == "upstream" {
				api := protobufUpstream(t, front)
				record := func(obj client.Object) {
					t.Helper()
					data, err := json.Marshal(obj)
					checkAPI(t, err)
					results = append(results, protobufReply{Code: 200, Body: data})
				}
				for _, s := range steps {
					update := s.desired.DeepCopyObject().(client.Object)
					sub := api.SubResource(s.subresource)
					// Namespace finalize is update-only. The other three endpoints
					// return the full parent for a GET and a dry-run merge patch too.
					if s.subresource != "finalize" {
						out, err := scheme.Scheme.New(s.gvk)
						checkAPI(t, err)
						current := out.(client.Object)
						checkAPI(t, sub.Get(ctx, update, current))
						current.GetObjectKind().SetGroupVersionKind(s.gvk)
						record(current)
						checkAPI(t, sub.Patch(ctx, current, client.RawPatch(types.MergePatchType, s.patch(t)), client.DryRunAll))
						record(current)
					}
					checkAPI(t, sub.Update(ctx, update))
					record(update)
				}
			} else {
				var rows []client.Object
				for _, s := range steps {
					rows = append(rows, s.desired)
				}
				raw, err := json.Marshal(rows)
				checkAPI(t, err)
				cmd := c.configured(ctx, binary, "--protobuf-parent")
				cmd.Stdin = bytes.NewReader(raw)
				data, err := cmd.Output()
				checkAPI(t, err)
				checkAPI(t, json.Unmarshal(data, &results))
			}
			mu.Lock()
			defer mu.Unlock()
			if len(sent) != 10 || len(received) != 10 || len(results) != 10 {
				t.Fatalf("expected exactly four PUTs, three GETs and three PATCHes, got %d calls, %d replies and %d results", len(sent), len(received), len(results))
			}
			codec := protobuf.NewSerializer(scheme.Scheme, scheme.Scheme)
			decode := func(m wire, s parentWrite) client.Object {
				t.Helper()
				media, _, err := mime.ParseMediaType(m.media)
				if err != nil || media != runtime.ContentTypeProtobuf || !bytes.HasPrefix(m.raw, []byte("k8s\x00")) {
					t.Fatalf("%s unexpected operation or media %s %s", s.subresource, m.op, m.media)
				}
				obj, gvk, err := codec.Decode(m.raw, nil, nil)
				checkAPI(t, err)
				if gvk == nil || *gvk != s.gvk {
					t.Fatalf("%s: expected %s, got %v", m.op, s.gvk, gvk)
				}
				return obj.(client.Object)
			}
			cursor := 0
			step := func(s parentWrite, method string) client.Object {
				t.Helper()
				i := cursor
				cursor++
				op := method + " " + s.path + "/" + s.subresource
				req, res := sent[i], received[i]
				if req.op != op || res.op != op || res.code != 200 || results[i].Code != 200 {
					t.Fatalf("expected %s, got %s -> %s status=%d wire=%d", op, req.op, res.op, results[i].Code, res.code)
				}
				switch method {
				case "GET":
					if len(req.raw) != 0 {
						t.Fatalf("%s unexpectedly carried a body", op)
					}
				case "PATCH":
					media, _, err := mime.ParseMediaType(req.media)
					if err != nil || media != string(types.MergePatchType) {
						t.Fatalf("%s unexpected media %q", op, req.media)
					}
					var want, got any
					checkAPI(t, json.Unmarshal(s.patch(t), &want))
					checkAPI(t, json.Unmarshal(req.raw, &got))
					if !equality.Semantic.DeepEqual(want, got) {
						t.Fatalf("%s unexpected merge patch", op)
					}
				case "PUT":
					if !equality.Semantic.DeepEqual(decode(req, s), s.desired) {
						t.Fatalf("%s changed the request object", op)
					}
				}
				actual, err := scheme.Scheme.New(s.gvk)
				checkAPI(t, err)
				checkAPI(t, json.Unmarshal(results[i].Body, actual))
				data := decode(res, s)
				if !equality.Semantic.DeepEqual(actual, data) {
					t.Fatalf("%s wire and client results differ", op)
				}
				return data
			}
			checkFields := func(s parentWrite, obj client.Object) {
				t.Helper()
				// The API owns these three fields. Everything else, including the
				// requested subresource and unrelated parent fields, must be preserved.
				obj.SetManagedFields(nil)
				obj.SetResourceVersion(s.desired.GetResourceVersion())
				obj.SetGeneration(s.desired.GetGeneration())
				if !equality.Semantic.DeepEqual(obj, s.desired) {
					t.Fatalf("%s: fields differ from requested parent", s.subresource)
				}
			}
			for i, s := range steps {
				if s.subresource != "finalize" {
					current := step(s, "GET")
					if !equality.Semantic.DeepEqual(current, initial[i]) {
						t.Fatalf("%s GET differs from original parent", s.subresource)
					}
					preview := step(s, "PATCH")
					if preview.GetResourceVersion() != initial[i].GetResourceVersion() {
						t.Fatalf("%s dry-run changed revision", s.subresource)
					}
					checkFields(s, preview)
				}
				// The original revision still authorizes a PUT after dry-run.
				updated := step(s, "PUT")
				saved, err := s.read(ctx)
				checkAPI(t, err)
				saved.GetObjectKind().SetGroupVersionKind(s.gvk)
				if saved.GetResourceVersion() == "" || saved.GetResourceVersion() == s.desired.GetResourceVersion() || saved.GetUID() != s.desired.GetUID() {
					t.Fatalf("%s did not update the expected object in place", s.subresource)
				}
				if !equality.Semantic.DeepEqual(saved, updated) {
					t.Fatalf("%s wire or client result differed from persisted parent", s.subresource)
				}
				checkFields(s, saved)
			}
		})
	}
}
