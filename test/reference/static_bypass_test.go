package main

import (
	"io"
	"net/http"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestStaticBypassRegistration(t *testing.T) {
	setup := func() Manager {
		return Manager{ShareInformers: true, controllers: []registration{{
			name: "pods", resource: Resource{"v1", "Pod", "dev+qa"}, policy: Controller{Name: "pods", Request: readKey(0)},
			owned: []Resource{{"v1", "ConfigMap", "dev+qa"}},
		}}}
	}
	for name, filter := range map[string]func(*Manager) error{
		"field": func(m *Manager) error {
			return m.SelectWatch("pods", "v1", "Pod", WatchSelectors{Field: "metadata.name=p"})
		},
		"namespace": func(m *Manager) error {
			return m.SelectNamespaceWatch("pods", "v1", "Pod", "qa", WatchSelectors{Label: "a=b"})
		},
		"metadata": func(m *Manager) error { return m.WatchMetadata("pods", "v1", "Pod") },
		"strip":    func(m *Manager) error { return m.StripManagedFields("pods", "v1", "Pod") },
	} {
		m := setup()
		if err := filter(&m); err != nil || m.BypassStaticCache("pods", "v1", "Pod") == nil {
			t.Errorf("%s followed by bypass: %v", name, err)
		}
		m = setup()
		if err := m.BypassStaticCache("pods", "v1", "Pod"); err != nil || filter(&m) == nil {
			t.Errorf("bypass followed by %s: %v", name, err)
		}
	}
	m := setup()
	m.controllers[0].policy.Selector = "tier=dev"
	if m.BypassStaticCache("pods", "v1", "Pod") == nil || m.BypassStaticCache("pods", "v1", "Secret") == nil {
		t.Fatal("accepted filtered root or unwatched kind")
	}
	if err := m.BypassStaticCache("pods", "v1", "ConfigMap"); err != nil || m.BypassStaticCache("pods", "v1", "ConfigMap") == nil {
		t.Fatal("independent unfiltered child or duplicate", err)
	}
	m.ShareInformers = false
	if m.validateSources() == nil {
		t.Fatal("bypass requires a shared reader")
	}
}

func TestStaticBypassKeepsStrictReadsAndWorkerIsolation(t *testing.T) {
	d, r, root := dynamicFixture(t)
	peer := r.withDynamic(d, 1).forRoot(root)
	d.options[0] = map[Resource]watchSource{readerResource.kindKey(): {bypass: true}}
	calls := 0
	api := subresourceClient(func(req *http.Request) (*http.Response, error) {
		calls++
		body := `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"root","namespace":"dev","resourceVersion":"20","uid":"root1"},"spec":{"node":"fresh"}}`
		switch req.URL.RequestURI() {
		case "/api/v1/namespaces/dev/pods/root":
		case "/api/v1/namespaces/dev/pods":
			body = `{"apiVersion":"v1","kind":"PodList","metadata":{"resourceVersion":"20"},"items":[` + body + `]}`
		default:
			t.Fatal("unexpected live request", req.URL)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	api.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "pods", Kind: "Pod", Namespaced: true}}})
	d.keys[0].endpoint = api.api.base
	d.workers[0] = api.api.discovered
	query := CacheQuery{Fields: map[string]string{"spec.node": "fresh"}}
	if _, _, err := r.ListThrough(t.Context(), subresourceClient(nil), readerResource, "", query, root); err == nil {
		t.Fatal("accepted unrelated worker")
	}
	if _, _, err := r.ReadThrough(t.Context(), api, Resource{"v1", "Pod", "other"}, "", root.Name, root); err == nil {
		t.Fatal("escaped static namespace")
	}
	for _, bad := range []string{"spec.new", "@private"} {
		if _, _, err := r.ListThrough(t.Context(), api, readerResource, "", CacheQuery{Fields: map[string]string{bad: "value"}}, root); err == nil {
			t.Fatal("accepted unsupported index", bad)
		}
	}
	if rows, ready, err := peer.ListThrough(t.Context(), nil, readerResource, "", query, root); err != nil || !ready || len(rows) != 0 || calls != 0 {
		t.Fatal("peer bypassed the cache", err)
	}
	if obj, ok, err := r.ReadThrough(t.Context(), api, readerResource, "", root.Name, root); err != nil || !ok || obj == nil || obj.ResourceVersion != "20" {
		t.Fatal("missing live object", err)
	}
	if rows, ok, err := r.ListThrough(t.Context(), api, readerResource, "", query, root); err != nil || !ok || len(rows) != 1 || rows[0].ResourceVersion != "20" {
		t.Fatal("missing live collection", err)
	}
	if obj, err := r.Get(readerResource, root.Name); err != nil || obj == nil || obj.ResourceVersion != "1" {
		t.Fatal("strict get changed", err)
	}
	if rows, err := r.List(readerResource, query); err != nil || len(rows) != 0 {
		t.Fatal("strict list changed", err)
	}
	if err := r.sources[readerResource].change(root, true); err != nil {
		t.Fatal(err)
	}
	if rows, ok, err := r.ListThrough(t.Context(), api, readerResource, "", query, root); err != nil || ok || rows != nil || calls != 2 || len(d.requests) != 0 {
		t.Fatal("stale worker made request or changed watches", err)
	}
}
