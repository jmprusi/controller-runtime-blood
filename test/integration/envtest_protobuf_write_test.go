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

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer/protobuf"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type protobufWriteResult struct {
	Created  core.ConfigMap      `json:"created"`
	Updated  core.ConfigMap      `json:"updated"`
	Conflict int32               `json:"conflict"`
	Reason   metav1.StatusReason `json:"reason"`
	Preview  core.ConfigMap      `json:"preview"`
}

func protobufWriteInputs(ns string) (core.ConfigMap, core.ConfigMap) {
	// Both PUTs and both successful sample responses carry the entire pad
	// across the default HTTP/2 flow-control window. Keep the preview small.
	return core.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "sample", Namespace: ns, Labels: map[string]string{"stage": "one"}},
		Data:       map[string]string{"message": "hello 🌊", "pad": strings.Repeat("x", 131072)},
		BinaryData: map[string][]byte{"payload": {0, 255, 1}},
	}, core.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "draft-", Namespace: ns},
		Data:       map[string]string{"message": "preview"},
	}
}

func protobufWriteUpdate(original *core.ConfigMap, stale bool) *core.ConfigMap {
	next := original.DeepCopy()
	if stale {
		next.Data["message"] = "stale"
	} else {
		next.Labels["stage"] = "two"
		next.Data["message"] = "updated 雪"
		next.BinaryData["payload"] = []byte{255, 0, 254, 1}
	}
	return next
}

func upstreamProtobufWrites(t *testing.T, ctx context.Context, api client.Client, ns string) protobufWriteResult {
	t.Helper()
	created, preview := protobufWriteInputs(ns)
	checkAPI(t, api.Create(ctx, &created))
	updated := protobufWriteUpdate(&created, false)
	checkAPI(t, api.Update(ctx, updated))
	err := api.Update(ctx, protobufWriteUpdate(&created, true))
	var failure apierrors.APIStatus
	if !apierrors.IsConflict(err) || !errors.As(err, &failure) {
		t.Fatalf("expected a stale update conflict, got %v", err)
	}
	checkAPI(t, api.Create(ctx, &preview, client.DryRunAll))
	return protobufWriteResult{created, *updated, failure.Status().Code, failure.Status().Reason, preview}
}

// Compare the caller-visible state and concurrency tokens. Typed clients can
// clear TypeMeta on return, so check the GVK directly in each wire envelope.
func checkProtobufWriteObject(t *testing.T, got, want *core.ConfigMap) {
	t.Helper()
	if got.Name != want.Name || got.GenerateName != want.GenerateName || got.Namespace != want.Namespace ||
		got.UID != want.UID || got.ResourceVersion != want.ResourceVersion || !maps.Equal(got.Labels, want.Labels) ||
		!maps.Equal(got.Data, want.Data) || !maps.EqualFunc(got.BinaryData, want.BinaryData, bytes.Equal) {
		t.Fatalf("ConfigMap identity, revision or content changed: got %s/%s at %s, expected %s/%s at %s",
			got.Namespace, got.Name, got.ResourceVersion, want.Namespace, want.Name, want.ResourceVersion)
	}
}

func TestKubernetesProtobufWrite(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			for _, protocol := range []string{"http1", "http2"} {
				t.Run(protocol, func(t *testing.T) {
					testProtobufWrite(t, cfg, binary, protocol)
				})
			}
		})
	}
}

func testProtobufWrite(t *testing.T, cfg *rest.Config, binary, protocol string) {
	h2 := protocol == "http2"
	c := createScopedOperator(t, cfg, "proto-write-"+binary+"-"+protocol, []rbac.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"create", "update"}},
	})
	c.awaitConfigMapAccess(t, "create", "")
	c.awaitConfigMapAccess(t, "update", "sample")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	// Capture and restore the original bytes in both directions. The
	// client may use ordinary JSON discovery but cannot GET any objects.
	readBody := func(body *io.ReadCloser) []byte {
		raw, err := io.ReadAll(*body)
		(*body).Close()
		if err != nil {
			t.Errorf("reading local gateway body: %v", err)
		}
		*body = io.NopCloser(bytes.NewReader(raw))
		return raw
	}
	type message struct {
		op, media, dryRun string
		code              int
		raw               []byte
	}
	var mu sync.Mutex
	var sent, received []message
	_, front := proxyKubeconfigHooks(t, c, h2, func(r *http.Request, op string) bool {
		if op == "GET /api" || op == "GET /apis" || op == "GET /api/v1" {
			return false
		}
		if strings.ReplaceAll(r.Header.Get("Accept"), " ", "") != protobufAccept {
			t.Errorf("%s unexpected Accept %q", op, r.Header.Get("Accept"))
		}
		r.Header.Set("Accept-Encoding", "identity")
		raw := readBody(&r.Body)
		mu.Lock()
		sent = append(sent, message{op: op, media: r.Header.Get("Content-Type"), dryRun: r.URL.Query().Get("dryRun"), raw: raw})
		mu.Unlock()
		return false
	}, func(r *http.Response) {
		if r.Request.Method == http.MethodGet {
			return
		}
		raw := readBody(&r.Body)
		mu.Lock()
		received = append(received, message{op: r.Request.Method + " " + r.Request.URL.Path, media: r.Header.Get("Content-Type"), code: r.StatusCode, raw: raw})
		mu.Unlock()
	})
	var result protobufWriteResult
	if binary == "upstream" {
		result = upstreamProtobufWrites(t, ctx, protobufUpstream(t, front), c.ns)
	} else {
		mode := "--protobuf-write"
		if !h2 {
			mode = "--protobuf-write-http1"
		}
		cmd := c.configured(ctx, binary, mode)
		cmd.Stdin = strings.NewReader(c.ns)
		data, err := cmd.Output()
		checkAPI(t, err)
		checkAPI(t, json.Unmarshal(data, &result))
	}
	mu.Lock()
	defer mu.Unlock()
	if len(sent) != 4 || len(received) != 4 {
		t.Fatalf("expected four writes without reads or retries, got %d calls and %d responses", len(sent), len(received))
	}
	serializer := protobuf.NewSerializer(scheme.Scheme, scheme.Scheme)
	decode := func(m message, kind string) runtime.Object {
		t.Helper()
		media, _, err := mime.ParseMediaType(m.media)
		if err != nil || media != runtime.ContentTypeProtobuf || !bytes.HasPrefix(m.raw, []byte("k8s\x00")) {
			t.Fatalf("%s code %d expected Kubernetes protobuf, got %q", m.op, m.code, m.media)
		}
		obj, gvk, err := serializer.Decode(m.raw, nil, nil)
		checkAPI(t, err)
		if gvk == nil || *gvk != core.SchemeGroupVersion.WithKind(kind) {
			t.Fatalf("%s expected v1 %s, got %v", m.op, kind, gvk)
		}
		return obj
	}
	if result.Created.UID == "" || result.Created.ResourceVersion == "" || result.Updated.ResourceVersion == "" ||
		result.Updated.ResourceVersion == result.Created.ResourceVersion || result.Conflict != 409 || result.Reason != metav1.StatusReasonConflict ||
		!strings.HasPrefix(result.Preview.Name, "draft-") || result.Preview.Name == "draft-" || result.Preview.UID == "" {
		t.Fatal("missing or inconsistent create, update, conflict or dry-run result")
	}
	initial, draft := protobufWriteInputs(c.ns)
	createAck := initial.DeepCopy()
	createAck.UID, createAck.ResourceVersion = result.Created.UID, result.Created.ResourceVersion
	update := protobufWriteUpdate(createAck, false)
	updateAck := update.DeepCopy()
	updateAck.ResourceVersion = result.Updated.ResourceVersion
	preview := draft.DeepCopy()
	preview.Name, preview.UID, preview.ResourceVersion = result.Preview.Name, result.Preview.UID, result.Preview.ResourceVersion
	checkProtobufWriteObject(t, &result.Created, createAck)
	checkProtobufWriteObject(t, &result.Updated, updateAck)
	checkProtobufWriteObject(t, &result.Preview, preview)
	root := "/api/v1/namespaces/" + c.ns + "/configmaps"
	for i, want := range []struct {
		op, dryRun        string
		code              int
		request, response *core.ConfigMap
	}{
		{"POST " + root, "", 201, &initial, createAck},
		{"PUT " + root + "/sample", "", 200, update, updateAck},
		{"PUT " + root + "/sample", "", 409, protobufWriteUpdate(createAck, true), nil},
		{"POST " + root, "All", 201, &draft, preview},
	} {
		req, res := sent[i], received[i]
		if req.op != want.op || res.op != want.op || req.dryRun != want.dryRun || res.code != want.code {
			t.Fatalf("step %d: %s dryRun=%q -> %s %d", i, req.op, req.dryRun, res.op, res.code)
		}
		checkProtobufWriteObject(t, decode(req, "ConfigMap").(*core.ConfigMap), want.request)
		if want.response != nil {
			checkProtobufWriteObject(t, decode(res, "ConfigMap").(*core.ConfigMap), want.response)
		} else {
			status := decode(res, "Status").(*metav1.Status)
			if status.Status != metav1.StatusFailure || status.Code != result.Conflict || status.Reason != result.Reason || status.Details == nil || status.Details.Name != "sample" {
				t.Fatal("stale PUT returned an inconsistent Status")
			}
		}
	}
	admin := c.admin.CoreV1().ConfigMaps(c.ns)
	stored, err := admin.Get(ctx, "sample", metav1.GetOptions{})
	checkAPI(t, err)
	checkProtobufWriteObject(t, stored, updateAck)
	if _, err := admin.Get(ctx, preview.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("dry-run ConfigMap should not exist: %v", err)
	}
}

// Validate the original write, then change only its media type at the gateway.
// The API server supplies the real Status. A Retry-After header on this
// rejection must not cause another attempt, including a fallback JSON POST.
func TestKubernetesProtobufRejectWrite(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			c := createScopedOperator(t, cfg, "proto-reject-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"create"}},
			})
			c.awaitConfigMapAccess(t, "create", "")
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			want := &core.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "sample", Namespace: c.ns},
				Data:       map[string]string{"message": "reject"},
			}
			path := "/api/v1/namespaces/" + c.ns + "/configmaps"
			var mu sync.Mutex
			var request, response []byte
			capture := func(body *io.ReadCloser) []byte {
				raw, err := io.ReadAll(*body)
				(*body).Close()
				if err != nil {
					t.Errorf("reading local gateway body: %v", err)
				}
				*body = io.NopCloser(bytes.NewReader(raw))
				return raw
			}
			trace, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
				if op == "GET /api" || op == "GET /apis" || op == "GET /api/v1" {
					return false
				}
				if op != "POST "+path || r.URL.Query().Has("dryRun") {
					t.Errorf("unexpected operation %s", op)
					return true
				}
				media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
				if err != nil || media != runtime.ContentTypeProtobuf || strings.ReplaceAll(r.Header.Get("Accept"), " ", "") != protobufAccept {
					t.Errorf("expected a protobuf-only write with JSON response fallback, got %q and %q", media, r.Header.Get("Accept"))
				}
				raw := capture(&r.Body)
				mu.Lock()
				request = raw
				mu.Unlock()
				r.Header.Set("Accept-Encoding", "identity")
				r.Header.Set("Content-Type", "application/x-unsupported")
				return false
			}, func(r *http.Response) {
				if r.Request.Method == http.MethodGet {
					return
				}
				media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
				if r.StatusCode != http.StatusUnsupportedMediaType || err != nil || media != runtime.ContentTypeProtobuf {
					t.Errorf("expected a protobuf 415, got %d %q", r.StatusCode, media)
				}
				raw := capture(&r.Body)
				mu.Lock()
				response = raw
				mu.Unlock()
				r.Header.Set("Retry-After", "1")
			})
			var result metav1.Status
			if binary == "upstream" {
				err := protobufUpstream(t, front).Create(ctx, want.DeepCopy())
				var failure apierrors.APIStatus
				if !apierrors.IsUnsupportedMediaType(err) || !errors.As(err, &failure) {
					t.Fatalf("expected unsupported media type, got %v", err)
				}
				result = failure.Status()
			} else {
				cmd := c.configured(ctx, binary, "--protobuf-reject-write")
				cmd.Stdin = strings.NewReader(c.ns)
				data, err := cmd.Output()
				checkAPI(t, err)
				checkAPI(t, json.Unmarshal(data, &result))
			}
			if got := trace.count("POST " + path); got != 1 {
				t.Fatalf("expected one attempted POST, got %d", got)
			}
			mu.Lock()
			sent, received := request, response
			mu.Unlock()
			serializer := protobuf.NewSerializer(scheme.Scheme, scheme.Scheme)
			obj, gvk, err := serializer.Decode(sent, nil, nil)
			checkAPI(t, err)
			if gvk == nil || *gvk != core.SchemeGroupVersion.WithKind("ConfigMap") {
				t.Fatalf("expected a v1 ConfigMap, got %v", gvk)
			}
			checkProtobufWriteObject(t, obj.(*core.ConfigMap), want)
			obj, gvk, err = serializer.Decode(received, nil, nil)
			checkAPI(t, err)
			if gvk == nil || *gvk != core.SchemeGroupVersion.WithKind("Status") {
				t.Fatalf("expected a v1 Status, got %v", gvk)
			}
			status := obj.(*metav1.Status)
			if status.Status != metav1.StatusFailure || status.Code != 415 || status.Reason != metav1.StatusReasonUnsupportedMediaType ||
				result.Code != status.Code || result.Reason != status.Reason {
				t.Fatalf("wire status %d %q, client result %d %q", status.Code, status.Reason, result.Code, result.Reason)
			}
			if _, err := c.admin.CoreV1().ConfigMaps(c.ns).Get(ctx, want.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Fatalf("rejected ConfigMap should not exist: %v", err)
			}
		})
	}
}
