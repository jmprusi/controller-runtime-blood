//go:build envtest

package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"mime"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	rbac "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
)

const protobufAccept = runtime.ContentTypeProtobuf + "," + runtime.ContentTypeJSON

type protobufQuery struct {
	Version string `json:"version"`
	Kind    string `json:"kind"`
	NS      string `json:"ns"`
	Name    string `json:"name"`
	Limit   int64  `json:"limit"`
}

type protobufReply struct {
	Code int             `json:"code"`
	Body json.RawMessage `json:"body"`
}

type protobufObservation struct {
	path, accept, media, limit string
	stream, rv, selector       string
	watch                      bool
	continued                  bool
	code                       int
}

// Both clients pass through the same recording TLS hop. Only the scoped
// account is forwarded, and the fixture never decodes or rewrites a response.
func protobufEndpoint(t *testing.T, c *testCluster) (*rest.Config, func() []protobufObservation) {
	t.Helper()
	return protobufEndpointH2(t, c, false)
}

func protobufEndpointH2(t *testing.T, c *testCluster, h2 bool) (*rest.Config, func() []protobufObservation) {
	t.Helper()
	target, err := url.Parse(c.cfg.Host)
	checkAPI(t, err)
	roots := x509.NewCertPool()
	if target.Scheme != "https" || !net.ParseIP(target.Hostname()).IsLoopback() || !roots.AppendCertsFromPEM(c.cfg.CAData) {
		t.Fatal("expected a disposable loopback API")
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}, DisableCompression: true}
	t.Cleanup(transport.CloseIdleConnections)
	var mu sync.Mutex
	var trace []protobufObservation
	proxy := &httputil.ReverseProxy{
		Transport: transport,
		Rewrite:   func(p *httputil.ProxyRequest) { p.SetURL(target) },
		ModifyResponse: func(r *http.Response) error {
			q := r.Request.URL.Query()
			media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if err != nil {
				return err
			}
			mu.Lock()
			defer mu.Unlock()
			trace = append(trace, protobufObservation{path: r.Request.URL.Path, accept: strings.ReplaceAll(r.Request.Header.Get("Accept"), " ", ""),
				media: media, limit: q.Get("limit"), stream: params["stream"], rv: q.Get("resourceVersion"), selector: q.Get("labelSelector"), watch: q.Get("watch") == "true" || q.Get("watch") == "1", continued: q.Get("continue") != "", code: r.StatusCode})
			return nil
		},
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer "+c.cfg.BearerToken {
			t.Error("expected authenticated, read-only API requests")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	ca, issue := rotationIssuer(t)
	leaf := issue(t)
	pair, err := tls.X509KeyPair(leaf.cert, leaf.key)
	checkAPI(t, err)
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair}}
	server.EnableHTTP2 = h2
	server.StartTLS()
	t.Cleanup(server.Close)
	path := filepath.Join(c.dir, "operator.yaml")
	contents, err := os.ReadFile(path)
	checkAPI(t, err)
	checkAPI(t, os.WriteFile(path, bytes.Replace(contents, []byte(c.cfg.Host), []byte(server.URL), 1), 0600))
	checkAPI(t, os.WriteFile(filepath.Join(c.dir, "ca.crt"), ca, 0600))
	front := rest.CopyConfig(c.cfg)
	front.Host, front.CAData = server.URL, ca
	return front, func() []protobufObservation {
		mu.Lock()
		defer mu.Unlock()
		out := trace
		trace = nil
		return out
	}
}

func protobufUpstream(t *testing.T, cfg *rest.Config) client.Client {
	t.Helper()
	discovery := rest.CopyConfig(cfg)
	discovery.ContentType, discovery.AcceptContentTypes = runtime.ContentTypeJSON, runtime.ContentTypeJSON
	httpClient, err := rest.HTTPClientFor(discovery)
	checkAPI(t, err)
	mapper, err := apiutil.NewDynamicRESTMapper(discovery, httpClient)
	checkAPI(t, err)
	data := rest.CopyConfig(cfg)
	data.ContentType, data.AcceptContentTypes = runtime.ContentTypeProtobuf, protobufAccept
	api, err := client.New(data, client.Options{Mapper: mapper, HTTPClient: httpClient})
	checkAPI(t, err)
	return api
}

func (q protobufQuery) read(t *testing.T, ctx context.Context, c *testCluster, up client.Client) protobufReply {
	t.Helper()
	if up == nil {
		body, err := json.Marshal(q)
		checkAPI(t, err)
		cmd := c.configured(ctx, "bloodclient", "--protobuf")
		cmd.Stdin = bytes.NewReader(body)
		data, err := cmd.Output()
		checkAPI(t, err)
		var out protobufReply
		checkAPI(t, json.Unmarshal(data, &out))
		return out
	}
	gvk := schema.FromAPIVersionAndKind(q.Version, q.Kind)
	if q.Name == "" {
		gvk.Kind += "List"
	}
	newTarget := func() runtime.Object {
		if q.Kind == "Greeting" {
			var obj runtime.Object = &unstructured.Unstructured{}
			if q.Name == "" {
				obj = &unstructured.UnstructuredList{}
			}
			obj.GetObjectKind().SetGroupVersionKind(gvk)
			return obj
		}
		obj, err := scheme.Scheme.New(gvk)
		checkAPI(t, err)
		return obj
	}
	encode := func(obj any) protobufReply {
		raw, err := json.Marshal(obj)
		checkAPI(t, err)
		return protobufReply{200, raw}
	}
	if q.Name != "" {
		row := newTarget().(client.Object)
		err := up.Get(ctx, client.ObjectKey{Namespace: q.NS, Name: q.Name}, row)
		if apierrors.IsNotFound(err) {
			// A generic HTTP 404 is insufficient. Verify the decoded Status
			// before reducing it to the adapter's public response shape.
			failure, ok := err.(apierrors.APIStatus)
			if !ok {
				t.Fatal("expected a Kubernetes Status")
			}
			status := failure.Status()
			if status.Code != 404 || status.Status != metav1.StatusFailure || status.Reason != metav1.StatusReasonNotFound ||
				status.Details == nil || status.Details.Name != q.Name {
				t.Fatalf("unexpected missing-object Status: %+v", status)
			}
			return protobufReply{404, json.RawMessage("{}")}
		}
		checkAPI(t, err)
		// Typed client-go decoding clears TypeMeta on registered objects.
		row.GetObjectKind().SetGroupVersionKind(gvk)
		return encode(row)
	}
	var rows []runtime.Object
	var cursor, rv string
	for {
		page := newTarget().(client.ObjectList)
		checkAPI(t, up.List(ctx, page, client.InNamespace(q.NS), client.Limit(q.Limit), client.Continue(cursor)))
		if page.GetResourceVersion() == "" || rv != "" && page.GetResourceVersion() != rv {
			t.Fatal("pagination lost its snapshot")
		}
		rv = page.GetResourceVersion()
		items, err := meta.ExtractList(page)
		checkAPI(t, err)
		if len(items) != 1 || len(rows) >= 2 {
			t.Fatal("expected exactly two one-item pages")
		}
		rows = append(rows, items...)
		cursor = page.GetContinue()
		if cursor == "" {
			break
		}
	}
	return encode(map[string]any{"apiVersion": q.Version, "kind": gvk.Kind, "metadata": map[string]string{"resourceVersion": rv}, "items": rows})
}

// Use non-empty application fields to exercise nested messages, repeated
// entries, binary values, map keys and timestamps without pinning API defaults.
func protobufFields(kind, name string) map[string]any {
	spec := map[string]any{"containers": []any{map[string]any{
		"name": "worker", "image": "localhost/" + name + ":lab", "imagePullPolicy": "Never",
		"args": []any{"--mode", "fast"}, "ports": []any{map[string]any{"containerPort": int64(8080), "protocol": "TCP"}},
	}}}
	switch kind {
	case "ConfigMap":
		return map[string]any{"data": map[string]any{"line.one": "hello 🩸 " + name, "second": "a\nb"}, "binaryData": map[string]any{"raw": "AP8B"}}
	case "Secret":
		return map[string]any{"type": "Opaque", "data": map[string]any{"key": "AP7/", "second": "AAE="}}
	case "Pod":
		return map[string]any{"spec": spec}
	case "Deployment":
		labels := map[string]any{"app": name}
		return map[string]any{"spec": map[string]any{"replicas": int64(3), "selector": map[string]any{"matchLabels": labels},
			"template": map[string]any{"metadata": map[string]any{"labels": labels}, "spec": spec}}}
	case "Lease":
		return map[string]any{"spec": map[string]any{"holderIdentity": name, "leaseDurationSeconds": int64(30), "leaseTransitions": int64(2), "renewTime": "2026-02-01T04:05:06.123456Z"}}
	case "Greeting":
		return map[string]any{"spec": map[string]any{"message": "hello " + name}}
	default:
		panic("unhandled protobuf fixture kind")
	}
}

func TestKubernetesProtobuf(t *testing.T) {
	cfg, _ := startControlPlane(t)
	admin, err := dynamic.NewForConfig(cfg)
	checkAPI(t, err)
	models := []struct{ version, kind string }{
		{"v1", "ConfigMap"}, {"v1", "Secret"}, {"v1", "Pod"}, {"apps/v1", "Deployment"},
		{"coordination.k8s.io/v1", "Lease"}, {"lab.example/v1", "Greeting"},
	}
	for _, host := range []string{"upstream", "bloodclient"} {
		t.Run(host, func(t *testing.T) {
			ns := "protobuf-" + host
			c := provisionOperator(t, cfg, ns,
				rbac.PolicyRule{APIGroups: []string{""}, Resources: []string{"pods", "secrets"}, Verbs: []string{"get", "list"}},
				rbac.PolicyRule{APIGroups: []string{"apps"}, Resources: []string{"deployments"}, Verbs: []string{"get", "list"}},
				rbac.PolicyRule{APIGroups: []string{"coordination.k8s.io"}, Resources: []string{"leases"}, Verbs: []string{"get", "list"}})
			front, observations := protobufEndpoint(t, c)
			var up client.Client
			if host == "upstream" {
				up = protobufUpstream(t, front)
			}
			discovery := 0
			for _, model := range models {
				t.Run(model.kind, func(t *testing.T) {
					// A failed decoder can leave observations unread. Keep
					// subsequent kinds independent even in that case.
					defer observations()
					ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
					defer cancel()
					gvk := schema.FromAPIVersionAndKind(model.version, model.kind)
					gvr := gvk.GroupVersion().WithResource(strings.ToLower(model.kind) + "s")
					store := admin.Resource(gvr).Namespace(ns)
					created := map[string]*unstructured.Unstructured{}
					names := []string{"alpha", "bravo"}
					for _, name := range names {
						row := &unstructured.Unstructured{Object: protobufFields(model.kind, name)}
						row.SetGroupVersionKind(gvk)
						row.SetName(name)
						row.SetNamespace(ns)
						row.SetLabels(map[string]string{"fixture": name})
						row.SetAnnotations(map[string]string{"test.example/key": "value"})
						stored, err := store.Create(ctx, row, metav1.CreateOptions{})
						checkAPI(t, err)
						created[name] = stored
					}
					resource := "/apis/" + model.version
					if gvk.Group == "" {
						resource = "/api/v1"
					}
					resource += "/namespaces/" + ns + "/" + gvr.Resource
					read := func(name string, wantCode int) json.RawMessage {
						t.Helper()
						req := protobufQuery{Version: model.version, Kind: model.kind, NS: ns, Name: name}
						path, pages, limit := resource, 2, "1"
						if name == "" {
							req.Limit = 1
						} else {
							path += "/" + name
							pages, limit = 1, ""
						}
						res := req.read(t, ctx, c, up)
						got := 0
						for _, wire := range observations() {
							if !strings.Contains(wire.path, "/namespaces/") {
								if wire.code != 200 || wire.media != runtime.ContentTypeJSON || !strings.HasPrefix(wire.accept, runtime.ContentTypeJSON) {
									t.Fatalf("discovery used unexpected format: %+v", wire)
								}
								discovery++
								continue
							}
							accept, media := protobufAccept, runtime.ContentTypeProtobuf
							if model.kind == "Greeting" {
								accept, media = runtime.ContentTypeJSON, runtime.ContentTypeJSON
							}
							if wire.path != path || wire.code != wantCode || wire.accept != accept || wire.media != media ||
								wire.limit != limit || wire.continued != (got > 0) {
								t.Fatalf("unexpected negotiation, path or pagination for %s: %+v", path, wire)
							}
							got++
						}
						if got != pages || res.Code != wantCode {
							t.Fatalf("%s: got %d calls, code %d, want %d calls, code %d", path, got, res.Code, pages, wantCode)
						}
						return res.Body
					}
					checkRow := func(row *unstructured.Unstructured, name string) {
						t.Helper()
						expected := created[name]
						if row.GetName() != name || row.GetNamespace() != ns || row.GetUID() != expected.GetUID() ||
							row.GetResourceVersion() != expected.GetResourceVersion() || row.GetLabels()["fixture"] != name ||
							row.GetAnnotations()["test.example/key"] != "value" {
							t.Fatalf("wrong metadata for %s/%s", model.kind, name)
						}
						if !equality.Semantic.DeepDerivative(protobufFields(model.kind, name), row.Object) {
							t.Fatalf("application field mismatch for %s/%s", model.kind, name)
						}
					}
					row := &unstructured.Unstructured{}
					checkAPI(t, row.UnmarshalJSON(read("alpha", 200)))
					if row.GroupVersionKind() != gvk {
						t.Fatalf("GET kind %v, want %v", row.GroupVersionKind(), gvk)
					}
					checkRow(row, "alpha")
					list := &unstructured.UnstructuredList{}
					checkAPI(t, list.UnmarshalJSON(read("", 200)))
					if list.GetAPIVersion() != model.version || list.GetKind() != model.kind+"List" ||
						len(list.Items) != 2 || list.GetResourceVersion() == "" || list.GetContinue() != "" {
						t.Fatalf("incomplete or misidentified %sList", model.kind)
					}
					for i := range list.Items {
						item := &list.Items[i]
						if id := item.GroupVersionKind(); !id.Empty() && id != gvk {
							t.Fatalf("list item %d kind: %v", i, id)
						}
						checkRow(item, names[i])
					}
					if model.kind == "ConfigMap" {
						var body map[string]any
						checkAPI(t, json.Unmarshal(read("missing", 404), &body))
						if body == nil || len(body) != 0 {
							t.Fatal("missing GET must return an empty object")
						}
					}
				})
			}
			if discovery == 0 {
				t.Fatal("no JSON API discovery observed")
			}
		})
	}
}
