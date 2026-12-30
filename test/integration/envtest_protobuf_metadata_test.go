//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/metadata"
)

const partialVersion = "meta.k8s.io/v1"
const partialKind = "PartialObjectMetadata"
const privateValue = "wire-private-field-do-not-project"

// client-go clears TypeMeta on typed results. Check the original envelope
// before it does so and pass the same bytes through to the metadata client.
type protoMetaInspect struct {
	t *testing.T
	http.RoundTripper
}

func (r protoMetaInspect) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := r.RoundTripper.RoundTrip(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		return resp, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	kind := partialKind
	if req.URL.Query().Has("limit") {
		kind += "List"
	}
	var envelope runtime.Unknown
	if !bytes.HasPrefix(data, []byte("k8s\x00")) || envelope.Unmarshal(data[4:]) != nil ||
		envelope.APIVersion != partialVersion || envelope.Kind != kind {
		r.t.Errorf("expected a protobuf envelope for %s %s", partialVersion, kind)
	}
	resp.Body = io.NopCloser(bytes.NewReader(data))
	return resp, nil
}

func (q protobufQuery) readMetadata(t *testing.T, ctx context.Context, c *testCluster, up metadata.ResourceInterface) protobufReply {
	t.Helper()
	if up == nil {
		body, err := json.Marshal(q)
		checkAPI(t, err)
		cmd := c.configured(ctx, "bloodclient", "--protobuf-metadata")
		cmd.Stdin = bytes.NewReader(body)
		var diag bytes.Buffer
		cmd.Stderr = &diag
		data, err := cmd.Output()
		checkAPI(t, err)
		for _, marker := range []string{privateValue, base64.StdEncoding.EncodeToString([]byte(privateValue))} {
			if bytes.Contains(data, []byte(marker)) || bytes.Contains(diag.Bytes(), []byte(marker)) {
				t.Fatal("metadata read exposed an application value")
			}
		}
		var out protobufReply
		checkAPI(t, json.Unmarshal(data, &out))
		return out
	}
	encode := func(obj any) protobufReply {
		raw, err := json.Marshal(obj)
		checkAPI(t, err)
		return protobufReply{200, raw}
	}
	if q.Name != "" {
		row, err := up.Get(ctx, q.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			failure, ok := err.(apierrors.APIStatus)
			if !ok {
				t.Fatal("expected decoded Kubernetes Status")
			}
			s := failure.Status()
			if s.Code != 404 || s.Status != metav1.StatusFailure || s.Reason != metav1.StatusReasonNotFound ||
				s.Details == nil || s.Details.Name != q.Name {
				t.Fatal("missing metadata did not return a named NotFound Status")
			}
			return protobufReply{404, json.RawMessage("{}")}
		}
		checkAPI(t, err)
		row.TypeMeta = metav1.TypeMeta{APIVersion: partialVersion, Kind: partialKind}
		return encode(row)
	}
	var result metav1.PartialObjectMetadataList
	var cursor string
	for {
		page, err := up.List(ctx, metav1.ListOptions{Limit: q.Limit, Continue: cursor})
		checkAPI(t, err)
		if page.ResourceVersion == "" || result.ResourceVersion != "" && result.ResourceVersion != page.ResourceVersion ||
			len(page.Items) != 1 || len(result.Items) >= 2 {
			t.Fatal("expected two pages from one metadata snapshot")
		}
		result.TypeMeta = metav1.TypeMeta{APIVersion: partialVersion, Kind: partialKind + "List"}
		result.ResourceVersion = page.ResourceVersion
		item := page.Items[0]
		// Nested protobuf messages carry no TypeMeta of their own.
		if item.TypeMeta == (metav1.TypeMeta{}) {
			item.TypeMeta = metav1.TypeMeta{APIVersion: partialVersion, Kind: partialKind}
		}
		result.Items = append(result.Items, item)
		cursor = page.Continue
		if cursor == "" {
			return encode(result)
		}
	}
}

func TestKubernetesProtobufMetadata(t *testing.T) {
	cfg, _ := startControlPlane(t)
	admin, err := dynamic.NewForConfig(cfg)
	checkAPI(t, err)
	for _, host := range []string{"upstream", "bloodclient"} {
		t.Run(host, func(t *testing.T) {
			ns := "protometa-" + host
			c := provisionOperator(t, cfg, ns, rbac.PolicyRule{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"get", "list"}})
			front, observations := protobufEndpoint(t, c)
			var client metadata.Interface
			if host == "upstream" {
				front.Wrap(func(r http.RoundTripper) http.RoundTripper { return protoMetaInspect{t, r} })
				client, err = metadata.NewForConfig(front)
				checkAPI(t, err)
			}
			for _, model := range []struct{ version, kind string }{{"v1", "ConfigMap"}, {"v1", "Secret"}, {"lab.example/v1", "Greeting"}} {
				t.Run(model.kind, func(t *testing.T) {
					defer observations()
					ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
					defer cancel()
					gvk := schema.FromAPIVersionAndKind(model.version, model.kind)
					gvr := gvk.GroupVersion().WithResource(strings.ToLower(model.kind) + "s")
					store := admin.Resource(gvr).Namespace(ns)
					var up metadata.ResourceInterface
					if client != nil {
						up = client.Resource(gvr).Namespace(ns)
					}
					names := []string{"alpha", "bravo"}
					created := map[string]*unstructured.Unstructured{}
					for _, name := range names {
						row := &unstructured.Unstructured{Object: protobufFields(model.kind, name)}
						field, key, value := "data", "payload", privateValue
						switch model.kind {
						case "Greeting":
							field, key = "spec", "message"
						case "Secret":
							value = base64.StdEncoding.EncodeToString([]byte(privateValue))
						}
						checkAPI(t, unstructured.SetNestedField(row.Object, value, field, key))
						row.SetGroupVersionKind(gvk)
						row.SetNamespace(ns)
						row.SetName(name)
						row.SetLabels(map[string]string{"fixture": name})
						row.SetAnnotations(map[string]string{"test.example/key": "metadata"})
						stored, err := store.Create(ctx, row, metav1.CreateOptions{})
						checkAPI(t, err)
						if got, present, _ := unstructured.NestedString(stored.Object, field, key); !present || got != value {
							t.Fatal("fixture did not persist its application payload")
						}
						created[name] = stored
					}
					base := "/apis/" + model.version
					if gvk.Group == "" {
						base = "/api/v1"
					}
					base += "/namespaces/" + ns + "/" + gvr.Resource
					read := func(name string, code int) json.RawMessage {
						t.Helper()
						req := protobufQuery{Version: model.version, Kind: model.kind, NS: ns, Name: name}
						path, kind, limit, pages := base, partialKind, "", 1
						if name == "" {
							req.Limit = 1
							kind, limit, pages = kind+"List", "1", 2
						} else {
							path += "/" + name
						}
						as := ";as=" + kind + ";g=meta.k8s.io;v=v1"
						accept := runtime.ContentTypeProtobuf + as + "," + runtime.ContentTypeJSON + as + "," + runtime.ContentTypeJSON
						media := runtime.ContentTypeProtobuf
						if code == 404 {
							// The server cannot project Status as PartialObjectMetadata.
							// It negotiates the trailing, unqualified JSON media type.
							media = runtime.ContentTypeJSON
						}
						res := req.readMetadata(t, ctx, c, up)
						got := 0
						for _, wire := range observations() {
							if !strings.Contains(wire.path, "/namespaces/") {
								if wire.code != 200 || wire.media != runtime.ContentTypeJSON || !strings.HasPrefix(wire.accept, runtime.ContentTypeJSON) {
									t.Fatalf("unexpected discovery format: %+v", wire)
								}
								continue
							}
							if wire.path != path || wire.accept != accept || wire.media != media ||
								wire.code != code || wire.limit != limit || wire.continued != (got > 0) {
								t.Errorf("unexpected negotiation, path or pagination for %s: %+v", path, wire)
							}
							got++
						}
						if got != pages || res.Code != code {
							t.Fatalf("%s: got %d calls and code %d, want %d calls and code %d", path, got, res.Code, pages, code)
						}
						return res.Body
					}
					checkRow := func(raw json.RawMessage, name string) {
						t.Helper()
						var obj map[string]json.RawMessage
						checkAPI(t, json.Unmarshal(raw, &obj))
						var row metav1.PartialObjectMetadata
						checkAPI(t, json.Unmarshal(raw, &row))
						want := created[name]
						if len(obj) != 3 || row.APIVersion != partialVersion || row.Kind != partialKind || row.Name != name ||
							row.Namespace != ns || row.UID == "" || row.UID != want.GetUID() || row.ResourceVersion == "" ||
							row.ResourceVersion != want.GetResourceVersion() || row.Labels["fixture"] != name ||
							row.Annotations["test.example/key"] != "metadata" {
							t.Errorf("wrong projection or object metadata for %s/%s", model.kind, name)
						}
					}
					checkRow(read("alpha", 200), "alpha")
					var list map[string]json.RawMessage
					checkAPI(t, json.Unmarshal(read("", 200), &list))
					var info metav1.ListMeta
					checkAPI(t, json.Unmarshal(list["metadata"], &info))
					var items []json.RawMessage
					checkAPI(t, json.Unmarshal(list["items"], &items))
					if len(list) != 4 || string(list["apiVersion"]) != `"meta.k8s.io/v1"` || string(list["kind"]) != `"PartialObjectMetadataList"` ||
						info.ResourceVersion == "" || info.Continue != "" || len(items) != 2 {
						t.Error("incomplete or misidentified metadata list")
					} else {
						for i, raw := range items {
							checkRow(raw, names[i])
						}
					}
					var missing map[string]json.RawMessage
					checkAPI(t, json.Unmarshal(read("missing", 404), &missing))
					if missing == nil || len(missing) != 0 {
						t.Fatal("missing metadata should return an empty object")
					}
				})
			}
		})
	}
}
