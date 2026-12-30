package main

import (
	"io"
	"net/http"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestReadThroughStaticAndAutoSlots(t *testing.T) {
	d, r, root := dynamicFixture(t)
	read := func(res Resource, name string, ready, found bool) {
		t.Helper()
		item, ok, err := r.ReadThrough(t.Context(), nil, res, "input", name, root)
		if err != nil || ok != ready || (item != nil) != found {
			t.Fatalf("%v/%q got %v %v %v", res, name, item, ok, err)
		}
	}
	read(readerResource, root.Name, true, true)
	read(readerResource, "missing", true, false)
	if len(d.requests) != 0 {
		t.Fatal("static cache miss launched an informer")
	}
	read(dynamicResource, "red", false, false)
	idx := <-d.requests
	req, ok := d.take(idx)
	if !ok {
		t.Fatal("missing source")
	}
	events, err := d.publish(idx, req.generation, informerUpdate{items: []*Object{dynamicItem("red", "1")}})
	if err != nil || len(events) != 1 || !d.valid(events[0]) {
		t.Fatal("initial sync failed", err)
	}
	read(dynamicResource, "red", true, true)
	read(dynamicResource, "blue", true, false)
	if d.valid(events[0]) || !d.current(idx, req.generation) {
		t.Fatal("stale event remained or stream churned")
	}
	for _, bad := range []Resource{{"v1", "Pod", "prod"}, {"v1", "Pod", "*"}, {"v1", "Secret", "prod"}, {"v1", "Node", ""}} {
		if _, _, err := r.ReadThrough(t.Context(), nil, bad, "input", "name", root); err == nil {
			t.Fatalf("invalid scope %v", bad)
		}
	}
	if ok, err := r.WatchObjectSlot(dynamicResource, "input", "green", root); !ok || err != nil {
		t.Fatal("manual watch failed", err)
	}
	read(readerResource, root.Name, true, true)
	if !d.current(idx, req.generation) || len(d.sources[idx].byMatch) != 1 || len(d.sources[idx].byMatch[dynamicMatch{value: "green"}]) != 1 {
		t.Fatal("manual slot collided or previous target remained")
	}
	if _, err := r.UnwatchSlot(dynamicResource, "input", root); err != nil || d.current(idx, req.generation) {
		t.Fatal("manual interest failed to release", err)
	}
	read(dynamicResource, "red", false, false)
	read(Resource{"v1", "Secret", "dev"}, "blue", false, false)
	if len(d.byKey) != 1 || d.pending.Load() != 1 {
		t.Fatal("cross-kind target leaked")
	}
	read(readerResource, "", true, false)
	if len(d.byKey) != 0 || d.pending.Load() != 0 {
		t.Fatal("empty detach leaked")
	}
}

func TestReadThroughBypassAndWorker(t *testing.T) {
	d, r, root := dynamicFixture(t)
	target := Resource{"v1", "Node", ""}
	d.options[0] = map[Resource]watchSource{target: {dynamic: true, cluster: true, bypass: true}}
	calls := 0
	api := subresourceClient(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.Method != "GET" || req.URL.Path != "/api/v1/nodes/host" {
			t.Fatalf("unexpected %s %s", req.Method, req.URL.Path)
		}
		if calls == 1 {
			return &http.Response{StatusCode: 404, Body: io.NopCloser(strings.NewReader(`{"kind":"Status","reason":"NotFound","code":404}`))}, nil
		}
		if calls == 2 {
			return &http.Response{StatusCode: 403, Body: io.NopCloser(strings.NewReader(`{"code":403,"reason":"Forbidden"}`))}, nil
		}
		if calls == 4 {
			newer := root.DeepCopyObject().(*Object)
			newer.ResourceVersion = "2"
			newer.UID = "new"
			if err := r.sources[readerResource].change(newer, false); err != nil {
				t.Fatal(err)
			}
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"apiVersion":"v1","kind":"Node","metadata":{"name":"host","uid":"n1","resourceVersion":"4"}}`))}, nil
	})
	api.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "nodes", Kind: "Node"}}})
	d.workers[0] = api.api.discovered
	d.keys[0].endpoint = api.api.base
	if _, _, err := r.ReadThrough(t.Context(), nil, dynamicResource, "", "cm", root); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.ReadThrough(t.Context(), subresourceClient(nil), target, "", "host", root); err == nil {
		t.Fatal("accepted foreign worker")
	}
	for _, field := range []string{"path", "peer"} {
		alternate := api.WithDiscoveryRefresh()
		if field == "path" {
			alternate.api.base += "/other"
		} else {
			alternate.api.serverName = "other.test"
		}
		if _, _, err := r.ReadThrough(t.Context(), alternate, target, "", "host", root); err == nil {
			t.Fatalf("accepted worker with unrelated %s", field)
		}
	}
	if _, _, err := r.withDynamic(d, 1).forRoot(root).ReadThrough(t.Context(), api, target, "", "host", root); err == nil {
		t.Fatal("grant leaked")
	}
	if calls != 0 || len(d.byKey) != 1 {
		t.Fatal("invalid read affected prior subscription")
	}
	read := func() *Object {
		t.Helper()
		item, ok, err := r.ReadThrough(t.Context(), api.WithDiscoveryRefresh(), target, "", "host", root)
		if err != nil || !ok {
			t.Fatalf("live read: %v %v", ok, err)
		}
		return item
	}
	if read() != nil || len(d.byKey) != 0 {
		t.Fatal("named 404 or stale interest")
	}
	if _, ok, err := r.ReadThrough(t.Context(), api, target, "", "host", root); err == nil || ok {
		t.Fatal("403 treated as cached absence")
	}
	if item := read(); item == nil || item.UID != "n1" {
		t.Fatal("missing live item")
	}
	for range 2 {
		if item, ok, err := r.ReadThrough(t.Context(), api, target, "", "host", root); err != nil || ok || item != nil {
			t.Fatal("stale worker authorized a result")
		}
	}
	if calls != 4 || len(d.byKey) != 0 {
		t.Fatalf("stale worker made extra request, calls=%d", calls)
	}
}

func TestReadThroughRegistration(t *testing.T) {
	m := Manager{ShareInformers: true, controllers: []registration{{name: "pods", resource: readerResource, policy: Controller{Request: readKey(0)}}}}
	if m.BypassCache("pods", "v1", "Pod") == nil || m.BypassCache("no", "v1", "Node") == nil {
		t.Fatal("accepted static or unknown bypass")
	}
	if err := m.BypassCache("pods", "v1", "Node"); err != nil {
		t.Fatal(err)
	}
	if err := m.AllowDynamicCluster("pods", "v1", "Node"); err != nil {
		t.Fatal(err)
	}
	if m.BypassCache("pods", "v1", "Node") == nil || m.WatchDynamicMetadata("pods", "v1", "Node") == nil {
		t.Fatal("duplicate or conflicting bypass")
	}
	if err := m.WatchDynamicMetadata("pods", "v1", "ConfigMap"); err != nil {
		t.Fatal(err)
	}
	if m.BypassCache("pods", "v1", "ConfigMap") == nil {
		t.Fatal("bypassed metadata projection")
	}
}
