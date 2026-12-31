package main

import (
	"io"
	"math"
	"net/http"
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

func TestCacheReaderListLimit(t *testing.T) {
	a := readerObject("a", "1", `"red"`)
	a.Labels["app"] = "elsewhere"
	b := readerObject("b", "1", `"green"`)
	c := readerObject("c", "1", `["red","red"]`)
	d := readerObject("d", "1", `"red"`)
	_, r := readerFixture(t, d, b, c, a)
	q := CacheQuery{Fields: map[string]string{"spec.groups": "red"}, Selector: labels.SelectorFromSet(labels.Set{"app": "worker"}), Limit: 1}
	requireReaderNames(t, r, q, "c")
	got, err := r.CountMatches(readerResource, WatchSet{Names: []string{"a", "c", "d"}}, q)
	if err != nil || got != 2 {
		t.Fatalf("truncated count: %d %v", got, err)
	}
	for _, n := range []int64{0, 2, math.MaxInt64} {
		q.Limit = n
		requireReaderNames(t, r, q, "c", "d")
	}
	q.Limit = -1
	if _, err := r.List(readerResource, q); err == nil {
		t.Fatal("negative list limit accepted")
	}
	if _, err := r.CountMatches(readerResource, WatchSet{}, q); err == nil {
		t.Fatal("negative count filter accepted")
	}
}

func TestCacheReaderLimitAcrossNamespaces(t *testing.T) {
	store := func(ns string, members ...string) *readerStore {
		t.Helper()
		s, err := newReaderStore(Resource{"v1", "Pod", ns}, []string{"spec.node"})
		if err != nil {
			t.Fatal(err)
		}
		var rows []*Object
		for _, member := range members {
			obj := readerObject("item", "1", "null")
			obj.Namespace = member
			rows = append(rows, obj)
		}
		if err := s.replace(rows); err != nil {
			t.Fatal(err)
		}
		return s
	}
	parts := []*readerStore{store("dev", "dev"), store("dev-a", "dev-a"), store("z", "z")}
	r := newCacheReader(parts)
	check := func(ns string, limit int64, want ...string) {
		t.Helper()
		items, err := r.List(Resource{"v1", "Pod", ns}, CacheQuery{Limit: limit, Fields: map[string]string{"spec.node": "west"}})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, item := range items {
			got = append(got, item.Namespace)
			item.Name = "changed"
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s limit %d: %v, want %v", ns, limit, got, want)
		}
	}
	check("z+dev+dev-a", 2, "dev-a", "dev")
	if _, err := r.List(Resource{"v1", "Pod", "dev+missing"}, CacheQuery{Limit: 1}); err == nil {
		t.Fatal("limit concealed out-of-scope namespace")
	}
	unindexed, err := newReaderStore(Resource{"v1", "Pod", "unindexed"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	r = newCacheReader(append(parts, unindexed))
	if _, err := r.List(Resource{"v1", "Pod", "dev+unindexed"}, CacheQuery{Limit: 1, Fields: map[string]string{"spec.node": "west"}}); err == nil {
		t.Fatal("limit concealed unregistered index")
	}
	residual := store("*", "b", "u", "x")
	residual.excluded = "dev+dev-a+z"
	r = newCacheReader(append(parts, residual))
	check("*", 1, "b")
	check("*", 2, "b", "dev-a")
	check("*", 3, "b", "dev-a", "dev")
	check("z+dev+dev-a", 1, "dev-a")
	check("z+x+dev", 2, "dev", "x")
	check("*", 0, "b", "dev-a", "dev", "u", "x", "z")
}

func TestCacheReaderLimitDoesNotNarrowSubscription(t *testing.T) {
	d, r, root := dynamicFixture(t)
	bad := CacheQuery{Limit: -1}
	if _, _, err := r.ReadCollection(dynamicResource, "", bad, root); err == nil || len(d.requests) != 0 {
		t.Fatal("invalid limit started a feed")
	}
	if _, _, err := r.ListThrough(t.Context(), nil, dynamicResource, "", bad, root); err == nil || len(d.requests) != 0 {
		t.Fatal("invalid limit started a feed")
	}
	q := CacheQuery{Limit: 1}
	if _, ready, err := r.ReadCollection(dynamicResource, "", q, root); err != nil || ready {
		t.Fatal("cold collection", ready, err)
	}
	slotTriggers(t, d, informerUpdate{items: []*Object{dynamicItem("z", "1"), dynamicItem("a", "1")}}, 0)
	rows, ready, err := r.ReadCollection(dynamicResource, "", q, root)
	if err != nil || !ready || len(rows) != 1 || rows[0].Name != "a" {
		t.Fatal("limited collection", rows, ready, err)
	}
	slotTriggers(t, d, setEvent(dynamicItem("z", "2")), 0)
	rows, ready, err = r.ReadCollection(dynamicResource, "", CacheQuery{}, root)
	if err != nil || !ready || len(rows) != 2 || rows[1].ResourceVersion != "2" || len(d.requests) != 1 {
		t.Fatal("collection lost rows", rows, ready, err)
	}
}

func TestCacheReaderLimitBypassSelectsLocally(t *testing.T) {
	d, r, root := dynamicFixture(t)
	target := Resource{"v1", "Node", ""}
	d.options[0] = map[Resource]watchSource{target: {dynamic: true, cluster: true, bypass: true}}
	calls := 0
	api := subresourceClient(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.Method != "GET" || req.URL.RequestURI() != "/api/v1/nodes" {
			t.Fatalf("leaked limit %s", req.URL)
		}
		body := `{"apiVersion":"v1","kind":"NodeList","metadata":{"resourceVersion":"3"},"items":[
			{"metadata":{"name":"z","uid":"z","resourceVersion":"1","labels":{"tier":"dev"}}},
			{"metadata":{"name":"a","uid":"a","resourceVersion":"1","labels":{"tier":"other"}}},
			{"metadata":{"name":"b","uid":"b","resourceVersion":"1","labels":{"tier":"dev"}}}]}`
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	d.workers[0], d.keys[0].endpoint = api.api.discovered, api.api.base
	api.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "nodes", Kind: "Node"}}})
	q := CacheQuery{Limit: 1, Labels: map[string]string{"tier": "dev"}}
	rows, ready, err := r.ListThrough(t.Context(), api, target, "", q, root)
	if err != nil || !ready || len(rows) != 1 || rows[0].Name != "b" || calls != 1 {
		t.Fatal("live bypass", rows, ready, err, calls)
	}
}
