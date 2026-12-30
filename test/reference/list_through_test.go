package main

import (
	"io"
	"net/http"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

func TestListThroughSlotsAndIndexes(t *testing.T) {
	d, r, root := dynamicFixture(t)
	query := CacheQuery{Labels: map[string]string{"app": "worker"}, Fields: map[string]string{"spec.groups": "x"}}
	list := func(target Resource, q CacheQuery, ready bool, want ...string) {
		t.Helper()
		rows, ok, err := r.ListThrough(t.Context(), nil, target, "input", q, root)
		if err != nil || ok != ready || len(rows) != len(want) {
			t.Fatalf("got %v ready=%v err=%v, want %v", rows, ok, err, want)
		}
		for i, row := range rows {
			if row.Name != want[i] {
				t.Fatalf("got %s, expected %s", row.Name, want[i])
			}
			row.Name = "changed"
		}
	}
	list(readerResource, CacheQuery{}, true, "root")
	if len(d.requests) != 0 {
		t.Fatal("static query created a producer")
	}
	if _, ok, err := r.ReadThrough(t.Context(), nil, dynamicResource, "input", "a", root); ok || err != nil {
		t.Fatal("cold name read", err)
	}
	a, b := watchSetItem("a", "1", `["x","y"]`, "west"), watchSetItem("b", "1", `"x"`, "west")
	c := watchSetItem("c", "1", `"x"`, "west")
	c.Labels["app"] = "elsewhere"
	prior := slotTriggers(t, d, informerUpdate{items: []*Object{c, b, a}}, 0)[0]
	list(dynamicResource, query, true, "a", "b")
	if d.valid(prior) || len(d.requests) != 1 {
		t.Fatal("name interest retained or producer restarted")
	}
	// A malformed collection move cannot discard an active read.
	for _, bad := range []struct {
		resource Resource
		field    string
	}{
		{readerResource, "unregistered"}, {Resource{"v1", "Job", "dev"}, "a[]"},
		{Resource{"v1", "Pod", "*"}, "a"}, {Resource{"v1", "ConfigMap", "other"}, "a"},
	} {
		if _, _, err := r.ListThrough(t.Context(), nil, bad.resource, "input", CacheQuery{Fields: map[string]string{bad.field: "x"}}, root); err == nil {
			t.Fatal("bad scope or index accepted", bad)
		}
	}
	slotTriggers(t, d, setEvent(watchSetItem("z", "2", `"y"`, "east")), 0)
	list(dynamicResource, query, true, "a", "b")
	slotReady(t, true)(r.WatchObjectSlot(dynamicResource, "input", "z", root))
	list(readerResource, CacheQuery{}, true, "root")
	slotTriggers(t, d, setEvent(dynamicItem("other", "2")))
	slotTriggers(t, d, setEvent(dynamicItem("z", "3")), 0)
	slotReady(t, true)(r.UnwatchSlot(dynamicResource, "input", root))
	if len(d.byKey) != 0 {
		t.Fatal("manual and private slots collided")
	}
	list(dynamicResource, query, false)
	slotTriggers(t, d, informerUpdate{}, 0)
	list(dynamicResource, query, true)
	if _, ok, err := r.ReadThrough(t.Context(), nil, dynamicResource, "input", "", root); !ok || err != nil || len(d.byKey) != 0 {
		t.Fatal("empty name failed to detach private collection slot", err)
	}
}

func TestListThroughCheckedLiveScopeAndUID(t *testing.T) {
	d, r, root := dynamicFixture(t)
	target := Resource{"v1", "Node", ""}
	d.options[0] = map[Resource]watchSource{target: {dynamic: true, cluster: true, bypass: true}}
	calls := 0
	api := subresourceClient(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.Method != "GET" || req.URL.RequestURI() != "/api/v1/nodes" {
			t.Fatalf("unexpected %s %s", req.Method, req.URL)
		}
		if calls == 2 {
			next := root.DeepCopyObject().(*Object)
			next.ResourceVersion, next.UID = "9", "replacement"
			if err := r.sources[readerResource].change(next, false); err != nil {
				t.Fatal(err)
			}
		}
		body := `{"apiVersion":"v1","kind":"NodeList","metadata":{"resourceVersion":"3"},"items":[
			{"metadata":{"name":"z","uid":"z","resourceVersion":"1","labels":{"tier":"dev"}}},
			{"metadata":{"name":"a","uid":"a","resourceVersion":"1","labels":{"tier":"dev"}}},
			{"metadata":{"name":"other","uid":"o","resourceVersion":"1","labels":{"tier":"dev"}},"spec":{"zone":["east"]}},
			{"metadata":{"name":"match","uid":"m","resourceVersion":"1","labels":{"tier":"dev"}},"spec":{"zone":["east","west"]}}
		]}`
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	d.workers[0], d.keys[0].endpoint = api.api.discovered, api.api.base
	discovery := func(namespaced bool) {
		api.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "nodes", Kind: "Node", Namespaced: namespaced}}})
	}
	discovery(true)
	for _, worker := range []*OperatorClient{nil, subresourceClient(nil), api} {
		if _, ok, err := r.ListThrough(t.Context(), worker, target, "", CacheQuery{}, root); ok || err == nil || calls != 0 {
			t.Fatal("unbound worker or broadened scope accepted")
		}
	}
	discovery(false)
	q := CacheQuery{Fields: map[string]string{"spec.zone": "west"}, Selector: labels.SelectorFromSet(labels.Set{"tier": "dev"})}
	rows, ok, err := r.ListThrough(t.Context(), api, target, "", q, root)
	if err != nil || !ok || len(rows) != 1 || rows[0].Name != "match" || len(d.byKey) != 0 {
		t.Fatalf("live selection rows=%v ok=%v err=%v", rows, ok, err)
	}
	if _, err := r.List(target, CacheQuery{}); err == nil {
		t.Fatal("live collection leaked to cache")
	}
	for range 2 {
		if rows, ok, err := r.ListThrough(t.Context(), api, target, "", CacheQuery{}, root); err != nil || ok || rows != nil || calls != 2 {
			t.Fatalf("stale worker read %v ok=%v err=%v calls=%d", rows, ok, err, calls)
		}
	}
}
