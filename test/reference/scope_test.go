package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestControllerScopePaths(t *testing.T) {
	for _, version := range []string{"v1", "lab.example/v1"} {
		all := Resource{Version: version, Kind: "Person", Namespace: "*"}
		if all.validateScope() != nil || all.validate() == nil {
			t.Fatal("only controller scope validation may accept a wildcard")
		}
		list := &metav1.APIResourceList{APIResources: []metav1.APIResource{
			{Name: "people/status", Kind: "Person", Namespaced: true},
			{Name: "people", Kind: "Person", Namespaced: true},
		}}
		base := discoveryPath(version)
		path, err := all.collectionPath(list)
		if err != nil || path != base+"/people" {
			t.Fatalf("all-namespace collection = %q, %v", path, err)
		}
		b := Binding{resource: all, path: path}
		for _, ns := range []string{"", "*", "UPPER", "a.b", "a/b", strings.Repeat("a", 64)} {
			if _, err := b.objectPath(client.ObjectKey{Namespace: ns, Name: "joe"}); err == nil {
				t.Fatalf("accepted invalid concrete namespace %q", ns)
			}
		}
		for _, ns := range []string{"one", "two"} {
			key := client.ObjectKey{Namespace: ns, Name: "joe"}
			if got, err := b.objectPath(key); err != nil || got != base+"/namespaces/"+ns+"/people/joe" || all.key(ns, "joe") != key.String() {
				t.Fatalf("%s resolved to %q, %v", key, got, err)
			}
		}
		list.APIResources[1].Namespaced = false
		if _, err := all.collectionPath(list); err == nil {
			t.Fatal("wildcard accepted for a cluster-scoped resource")
		}
		all.Namespace = ""
		if _, err := all.collectionPath(list); err != nil || all.acceptsNamespace("dev") || all.key("", "joe") != "joe" {
			t.Fatal("cluster scope changed")
		}
	}
}

// A retry must fetch the original concrete key. An API response with a valid
// namespace in the same wildcard scope still cannot redirect the write.
func TestControllerScopeRetryIdentity(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != "GET" || req.URL.Path != "/api/v1/namespaces/one/configmaps/shared" {
			t.Errorf("unexpected request %s %s", req.Method, req.URL.Path)
			w.WriteHeader(500)
			return
		}
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"shared","namespace":"two","resourceVersion":"3","labels":{"mirror.blood.dev/enabled":"true"}},"data":{"message":"wrong target"}}`)
	}))
	defer server.Close()
	b := &Binding{resource: Resource{"v1", "ConfigMap", "*"}, path: "/api/v1/configmaps",
		api: &apiClient{base: server.URL, http: server.Client()}}
	s := source{Mirror: Mirror{binding: b}, namespace: "*", store: map[client.ObjectKey]*Object{}}
	if err := s.registerSample("message"); err != nil {
		t.Fatal(err)
	}
	q := workQueue{}
	for _, ns := range []string{"one", "two"} {
		obj := &Object{ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: ns, ResourceVersion: "1",
			Labels: map[string]string{enabled: "true"}}, Data: map[string]string{"message": ns}}
		if err := s.observe(&q, obj); err != nil {
			t.Fatal(err)
		}
	}
	if len(q.ready) != 2 || len(s.store) != 2 {
		t.Fatal("same-named objects collided")
	}
	attempt := s.prepare(q.ready[0].key, true, "")
	if _, err := attempt(t.Context()); err == nil || !strings.Contains(err.Error(), "unexpected key") {
		t.Fatalf("wrong retry identity was not rejected: %v", err)
	}
}

func TestControllerScopeSnapshotRejectsInvalidRowsBeforePublication(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"ConfigMapList","metadata":{"resourceVersion":"1"},"items":[{"metadata":{"namespace":"*","name":"wrong","resourceVersion":"1"}}]}`)
	}))
	defer server.Close()
	b := &Binding{resource: Resource{"v1", "ConfigMap", "*"}, path: "/api/v1/configmaps",
		api: &apiClient{base: server.URL, http: server.Client()}}
	_, err := b.list(t.Context(), "", func(obj *Object) error {
		t.Fatalf("published invalid row %s", client.ObjectKeyFromObject(obj))
		return nil
	}, func() { t.Fatal("unexpected list restart") })
	if err == nil {
		t.Fatal("invalid all-namespace snapshot succeeded")
	}
}

func TestSelectedScopeValidation(t *testing.T) {
	r := Resource{Version: "v1", Kind: "ConfigMap"}
	names := make([]string, 32)
	for i := range names {
		names[i] = fmt.Sprintf("ns-%d", i)
	}
	maximum := strings.Join(names, "+")
	for _, scope := range []string{"dev+", "+dev", "dev++test", "dev+dev", "dev+qa+dev", "*+dev", "dev+-",
		"dev+Bad", "dev+bad.name", "dev+bad/name", maximum + "+extra", "dev+" + strings.Repeat("x", 64)} {
		r.Namespace = scope
		if err := r.validateScope(); err == nil {
			t.Errorf("accepted invalid selection %q", scope)
		}
	}
	r.Namespace = maximum
	if r.validateScope() != nil || r.validate() == nil || !r.acceptsNamespace("ns-31") || r.acceptsNamespace("ns-32") {
		t.Fatal("expected up to 32 exact namespace labels in controller scopes only")
	}
	r.Namespace = "dev+qa"
	if _, err := Bind(t.Context(), "", "", "", r); err == nil || !strings.Contains(err.Error(), "shared manager") {
		t.Fatalf("standalone binding accepted selected scope: %v", err)
	}
	if err := (&Binding{resource: r}).runWatch(t.Context(), "", "", nil); err == nil {
		t.Fatal("logical scope produced a broad watch")
	}
}

func TestSelectedScopeKeysAndRouting(t *testing.T) {
	r := Resource{Version: "lab.example/v1", Kind: "Person", Namespace: "qa+dev"}
	info := &metav1.APIResourceList{APIResources: []metav1.APIResource{{Name: "people", Kind: "Person", Namespaced: true}}}
	path, err := r.collectionPath(info)
	if err != nil || path != "/apis/lab.example/v1/people" {
		t.Fatalf("logical collection %q, %v", path, err)
	}
	b := Binding{resource: r, path: path}
	for _, name := range []string{"alex", "other/alex", "qa+dev/alex", "a/alex", "qa/dev/alex"} {
		if _, err := requestKey(r, name); err == nil {
			t.Errorf("accepted unscoped or out-of-selection key %q", name)
		}
	}
	if _, err := b.objectPath(client.ObjectKey{Namespace: "other", Name: "alex"}); err == nil {
		t.Fatal("out-of-selection write")
	}
	index := joinIndex(r.Namespace, func(o *Object) []string { return []string{"team"} })
	for _, ns := range []string{"qa", "dev"} {
		name := r.key(ns, "alex")
		key, err := requestKey(r, name)
		if err != nil || key.Namespace != ns || key.Name != "alex" {
			t.Fatalf("invalid concrete key %s: %v", key, err)
		}
		want := "/apis/lab.example/v1/namespaces/" + ns + "/people/alex"
		if got, err := b.objectPath(key); err != nil || got != want {
			t.Fatalf("routed %s to %q, %v", key, got, err)
		}
		index.Put(&Object{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: ns}})
	}
	if names := index.Lookup("dev/team"); len(names) != 1 || names[0] != "dev/alex" {
		t.Errorf("cross-namespace join: %v", names)
	}
	info.APIResources[0].Namespaced = false
	if _, err := r.collectionPath(info); err == nil {
		t.Fatal("selected namespaces accepted on cluster-scoped discovery")
	}
}

func TestSelectedScopeManagerValidation(t *testing.T) {
	policy, err := sampleController("message")
	if err != nil {
		t.Fatal(err)
	}
	m := Manager{Options: RunOptions{Watch: true, Cache: true}}
	r := Resource{Version: "v1", Kind: "ConfigMap", Namespace: "dev+qa"}
	if err := m.Register("primary", r, policy); err != nil {
		t.Fatal(err)
	}
	for _, ns := range []string{"dev", "qa+prod", "qa+dev", "*"} {
		r.Namespace = ns
		if err := m.Register("second", r, policy); err == nil {
			t.Fatalf("overlapping %q scope", ns)
		}
	}
	r.Namespace = "prod+lab"
	if err := m.Register("second", r, policy); err != nil {
		t.Fatal(err)
	}
	if err := m.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "--share-informers") {
		t.Fatalf("unshared selected manager: %v", err)
	}
	m.controllers = nil
	r.Namespace = "dev"
	if err := m.Register("primary", r, policy); err != nil {
		t.Fatal(err)
	}
	target := Resource{Version: "v1", Kind: "Secret", Namespace: "prod+lab"}
	if err := m.MapFieldsFrom("primary", target, "metadata.name", "metadata.name"); err != nil {
		t.Fatal(err)
	}
	if err := m.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "--share-informers") {
		t.Fatalf("unshared selected mapping: %v", err)
	}
}
