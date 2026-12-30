//go:build offline

package integration

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Exercise the actual controller-runtime wrapper stack, including the REST
// paths and DeleteOptions it serializes. No socket or kubeconfig is involved.
type defaultsRequest struct {
	method, path string
	query        url.Values
	body         []byte
}
type defaultsTransport struct{ calls []defaultsRequest }

func (d *defaultsTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	var body []byte
	if req.Body != nil {
		defer req.Body.Close()
		data, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		body = data
	}
	d.calls = append(d.calls, defaultsRequest{req.Method, req.URL.Path, req.URL.Query(), body})
	raw := `{"apiVersion":"lab.example/v1","kind":"Greeting","metadata":{"name":"x","namespace":"dev","resourceVersion":"3","uid":"u"}}`
	if req.Method == "GET" && strings.HasSuffix(req.URL.Path, "/greetings") {
		raw = `{"apiVersion":"lab.example/v1","kind":"GreetingList","metadata":{"resourceVersion":"4"},"items":[]}`
	} else if strings.Contains(req.URL.Path, "/nodes") {
		raw = `{"apiVersion":"v1","kind":"Node","metadata":{"name":"node","uid":"n","resourceVersion":"1"}}`
	}
	return &http.Response{StatusCode: 200, Status: "200 OK", Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(raw)), Request: req}, nil
}

func TestClientDefaults(t *testing.T) {
	ctx := t.Context()
	gv := schema.GroupVersion{Group: "lab.example", Version: "v1"}
	core := schema.GroupVersion{Version: "v1"}
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{core, gv})
	mapper.Add(gv.WithKind("Greeting"), meta.RESTScopeNamespace)
	mapper.Add(gv.WithKind("GreetingList"), meta.RESTScopeNamespace)
	mapper.Add(core.WithKind("Node"), meta.RESTScopeRoot)
	wire := &defaultsTransport{}
	api, err := client.New(&rest.Config{Host: "https://fixture.invalid", QPS: -1}, client.Options{Mapper: mapper, HTTPClient: &http.Client{Transport: wire}})
	if err != nil {
		t.Fatal(err)
	}
	scoped := client.NewDryRunClient(client.WithFieldOwner(client.NewNamespacedClient(api, "dev"), "controller"))
	object := func(ns string) *unstructured.Unstructured {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(gv.WithKind("Greeting"))
		obj.SetName("x")
		if ns != "" {
			obj.SetNamespace(ns)
		}
		return obj
	}
	list := func() *unstructured.UnstructuredList {
		x := &unstructured.UnstructuredList{}
		x.SetGroupVersionKind(gv.WithKind("GreetingList"))
		return x
	}
	node := func() *unstructured.Unstructured {
		n := object("")
		n.SetGroupVersionKind(core.WithKind("Node"))
		n.SetName("node")
		return n
	}
	const collection = "/apis/lab.example/v1/namespaces/dev/greetings"
	const named = collection + "/x"
	patch := client.RawPatch(types.MergePatchType, []byte(`{"spec":{"answer":9007199254740993123}}`))
	check := func(t *testing.T, err error, method, path, owner string, dry bool) defaultsRequest {
		t.Helper()
		if err != nil || len(wire.calls) != 1 {
			t.Fatalf("%s %s: %v, %d calls", method, path, err, len(wire.calls))
		}
		call := wire.calls[0]
		wire.calls = nil
		if call.method != method || call.path != path || call.query.Get("fieldManager") != owner {
			t.Fatalf("request %s %s %s", call.method, call.path, call.query.Encode())
		}
		got := call.query["dryRun"]
		if method == "DELETE" {
			if len(got) != 0 {
				t.Fatal("unexpected dryRun query on DELETE")
			}
			var opts struct {
				DryRun []string `json:"dryRun"`
			}
			if err := json.Unmarshal(call.body, &opts); err != nil {
				t.Fatal(err)
			}
			got = opts.DryRun
		}
		if dry && !slices.Equal(got, []string{"All"}) || !dry && len(got) != 0 {
			t.Fatalf("dry run %v on %s %s", got, method, path)
		}
		return call
	}
	t.Run("namespaced-and-cluster-reads", func(t *testing.T) {
		check(t, scoped.Get(ctx, client.ObjectKey{Name: "x"}, object("")), "GET", named, "", false)
		call := check(t, scoped.List(ctx, list(), client.InNamespace("other"), client.MatchingLabels{"color": "blue"}), "GET", collection, "", false)
		if call.query.Get("labelSelector") != "color=blue" {
			t.Fatal("lost selector")
		}
		check(t, scoped.Get(ctx, client.ObjectKey{Name: "node"}, node()), "GET", "/api/v1/nodes/node", "", false)
		check(t, scoped.SubResource("scale").Get(ctx, object(""), object("")), "GET", named+"/scale", "", false)
	})
	t.Run("writes-apply-and-subresources", func(t *testing.T) {
		create := check(t, scoped.Create(ctx, object("")), "POST", collection, "controller", true)
		update := check(t, scoped.Update(ctx, object("dev"), client.FieldOwner("explicit")), "PUT", named, "explicit", true)
		apply := check(t, scoped.Apply(ctx, client.ApplyConfigurationFromUnstructured(object(""))), "PATCH", named, "controller", true)
		for _, w := range []defaultsRequest{create, update, apply} {
			var body unstructured.Unstructured
			if err := json.Unmarshal(w.body, &body); err != nil || body.GetNamespace() != "dev" {
				t.Fatalf("namespace in %s body: %v", w.method, err)
			}
		}
		p := check(t, scoped.Patch(ctx, object(""), patch), "PATCH", named, "controller", true)
		if !bytes.Equal(p.body, []byte(`{"spec":{"answer":9007199254740993123}}`)) {
			t.Fatal("raw patch rewritten")
		}
		check(t, scoped.Status().Patch(ctx, object(""), patch, client.FieldOwner("status-owner")), "PATCH", named+"/status", "status-owner", true)
		check(t, scoped.Status().Update(ctx, object("")), "PUT", named+"/status", "controller", true)
		check(t, scoped.Status().Apply(ctx, client.ApplyConfigurationFromUnstructured(object(""))), "PATCH", named+"/status", "controller", true)
		check(t, scoped.SubResource("eviction").Create(ctx, object(""), object("")), "POST", named+"/eviction", "controller", true)
		check(t, scoped.Patch(ctx, node(), patch), "PATCH", "/api/v1/nodes/node", "controller", true)
	})
	t.Run("deletion-keeps-guards-and-binds-the-collection", func(t *testing.T) {
		rv := "23"
		d := check(t, scoped.Delete(ctx, object(""), client.Preconditions{ResourceVersion: &rv}), "DELETE", named, "", true)
		if !bytes.Contains(d.body, []byte(`"resourceVersion":"23"`)) {
			t.Fatal("lost revision")
		}
		batch := check(t, scoped.DeleteAllOf(ctx, object(""), client.InNamespace("other"), client.MatchingLabels{"color": "blue"}), "DELETE", collection, "", true)
		if batch.query.Get("labelSelector") != "color=blue" {
			t.Fatal("lost deletion selector")
		}
		check(t, scoped.Delete(ctx, node()), "DELETE", "/api/v1/nodes/node", "", true)
	})
	t.Run("foreign-targets-never-send", func(t *testing.T) {
		for _, err := range []error{
			scoped.Get(ctx, client.ObjectKey{Name: "x", Namespace: "other"}, object("")),
			scoped.Create(ctx, object("other")), scoped.Update(ctx, object("other")), scoped.Delete(ctx, object("other")),
			scoped.Patch(ctx, object("other"), patch), scoped.Status().Patch(ctx, object("other"), patch),
			scoped.Apply(ctx, client.ApplyConfigurationFromUnstructured(object("other"))),
		} {
			if err == nil {
				t.Fatal("unexpected acceptance")
			}
		}
		if len(wire.calls) != 0 {
			t.Fatalf("sent %d requests", len(wire.calls))
		}
	})
	t.Run("nested-ownership-and-independent-base", func(t *testing.T) {
		nested := client.WithFieldOwner(scoped, "inner")
		check(t, nested.Patch(ctx, object(""), patch), "PATCH", named, "inner", true)
		check(t, nested.Patch(ctx, object(""), patch, client.FieldOwner("override")), "PATCH", named, "override", true)
		competing := client.NewNamespacedClient(scoped, "other")
		if err := competing.Get(ctx, client.ObjectKey{Name: "x"}, object("")); err == nil || len(wire.calls) != 0 {
			t.Fatal("stacked namespace enforcement failed")
		}
		// The innermost (closest to the transport) namespace overrides the
		// other ListOption. A composed wrapper cannot escape the original.
		check(t, competing.List(ctx, list()), "GET", collection, "", false)
		check(t, competing.DeleteAllOf(ctx, object("")), "DELETE", collection, "", true)
		check(t, scoped.Patch(ctx, object(""), patch), "PATCH", named, "controller", true)
		check(t, api.Patch(ctx, object("other"), patch), "PATCH", "/apis/lab.example/v1/namespaces/other/greetings/x", "", false)
	})
}
