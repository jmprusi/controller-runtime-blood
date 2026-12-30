package main

import (
	"fmt"
	"slices"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func wildcardFeedFixture(t *testing.T) (*Binding, []*Binding) {
	t.Helper()
	root := Resource{"v1", "Pod", "*"}
	m := Manager{controllers: []registration{{name: "work", resource: root}}}
	b := &Binding{
		resource: root, api: &apiClient{}, path: "/api/v1/pods", selector: "app=web",
		selectors: WatchSelectors{Label: "tier=base", Field: "metadata.name!=old"},
		discovery: &metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "pods", Kind: "Pod", Namespaced: true}}},
	}
	err := m.selectWatchFlags([]string{
		"--namespace-field-selector=work,v1,Pod,qa,metadata.name=test",
		"--namespace-label-selector=work,v1,Pod,*,team=global",
		"--namespace-label-selector=work,v1,Pod,dev,team=dev",
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.validateSources(); err == nil {
		t.Fatal("allowed namespace overrides on a nonshared source")
	}
	m.ShareInformers = true
	if err := m.validateSources(); err != nil {
		t.Fatal(err)
	}
	parts, err := m.controllers[0].planBindings(b)
	if err != nil || len(parts) != 3 {
		t.Fatalf("parts=%v err=%v", parts, err)
	}
	return b, parts
}

func TestWildcardWatchPlan(t *testing.T) {
	logical, feeds := wildcardFeedFixture(t)
	for i, want := range []struct{ ns, path, label, field string }{
		{"dev", "/api/v1/namespaces/dev/pods", "team=dev", "metadata.name!=old"},
		{"qa", "/api/v1/namespaces/qa/pods", "tier=base", "metadata.name=test"},
		{"*", "/api/v1/pods", "team=global", "metadata.namespace!=dev,metadata.namespace!=qa,metadata.name!=old"},
	} {
		got := feeds[i]
		if got.resource.Namespace != want.ns || got.path != want.path || got.selectors != (WatchSelectors{want.label, want.field}) ||
			got.selector != "app=web" || got.api != logical.api || got == logical {
			t.Fatalf("wrong feed %d: %+v", i, got)
		}
	}
	all := feeds[2]
	if all.acceptsNamespace("dev") || all.acceptsNamespace("qa") || !all.acceptsNamespace("dev-a") ||
		logical.excluded != "" || logical.selectors != (WatchSelectors{"tier=base", "metadata.name!=old"}) {
		t.Fatal("mutated logical binding or crossed namespace boundary")
	}
	identicalQuery := *logical
	identicalQuery.selectors = all.selectors
	if (Manager{}).keyFor(all, 0) == (Manager{}).keyFor(&identicalQuery, 0) {
		t.Fatal("shared a partition with a feed lacking the namespace guard")
	}
}

func TestWildcardWatchLimit(t *testing.T) {
	m := Manager{controllers: []registration{{name: "work", resource: Resource{"v1", "Pod", "*"}}}}
	add := func(ns string, s WatchSelectors) error { return m.SelectNamespaceWatch("work", "v1", "Pod", ns, s) }
	for i := range 32 {
		if err := add(fmt.Sprintf("app-%d", i), WatchSelectors{Label: "role=web"}); err != nil {
			t.Fatal(err)
		}
	}
	if add("*", WatchSelectors{Field: "metadata.name=app"}) != nil ||
		add("app-0", WatchSelectors{Field: "metadata.name=other"}) != nil ||
		add("extra", WatchSelectors{Label: "x=y"}) == nil || len(m.controllers[0].namespaceSelectors) != 33 {
		t.Fatal("expected 32 concrete overrides plus independent fallback")
	}
}

func TestWildcardWatchCacheViews(t *testing.T) {
	logical, feeds := wildcardFeedFixture(t)
	var stores []*readerStore
	objects := map[string]*Object{}
	for i, names := range [][]string{{"dev"}, {"qa"}, {"dev-a", "other"}} {
		feed := sharedFeed{binding: feeds[i], paths: []string{"spec.node"}}
		for _, ns := range names {
			obj := readerObject("same", "1", "null")
			obj.Namespace = ns
			objects[ns] = obj
			feed.initial = append(feed.initial, obj)
		}
		store, err := feed.newStore()
		if err != nil {
			t.Fatal(err)
		}
		stores = append(stores, store)
	}
	reader := newCacheReader(stores)
	for scope, want := range map[string][]string{
		"*": {"dev-a", "dev", "other", "qa"}, "qa+dev": {"dev", "qa"}, "qa+other": {"other", "qa"},
		"dev-a": {"dev-a"}, "dev": {"dev"}, "none": {},
	} {
		items, err := reader.List(Resource{"v1", "Pod", scope}, CacheQuery{Fields: map[string]string{"spec.node": "west"}})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, item := range items {
			got = append(got, item.Namespace)
			item.Name = "changed"
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s list %v want %v", scope, got, want)
		}
	}
	for ns := range objects {
		obj, err := reader.Get(Resource{"v1", "Pod", ns}, "same")
		if err != nil || obj == nil || obj.Namespace != ns || obj.Name != "same" {
			t.Fatalf("%s get: %+v %v", ns, obj, err)
		}
	}
	policy, err := sampleController("message")
	if err != nil {
		t.Fatal(err)
	}
	chain := ownerChain{
		source: source{Mirror: Mirror{controllers: []Controller{policy}, binding: logical}, namespace: "*", store: map[client.ObjectKey]*Object{}},
		stores: []*IndexedStore{NewIndexedStore(logical.resource)},
	}
	q := &workQueue{}
	for _, obj := range objects {
		if err := chain.change(q, 0, obj, false); err != nil {
			t.Fatal(err)
		}
	}
	if err := chain.replaceFeed(q, 0, "", feeds[2].excluded, []*Object{objects["dev"]}); err == nil {
		t.Fatal("relist injected an explicitly watched namespace")
	}
	if err := chain.replaceFeed(q, 0, "", feeds[2].excluded, nil); err != nil {
		t.Fatal(err)
	}
	index := chain.stores[0]
	if index.Get("dev/same") == nil || index.Get("qa/same") == nil || index.Get("dev-a/same") != nil || index.Get("other/same") != nil {
		t.Fatal("fallback tombstones crossed a physical namespace boundary")
	}
}
