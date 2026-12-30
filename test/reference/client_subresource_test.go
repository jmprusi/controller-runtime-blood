package main

import (
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestSubresourceResolution(t *testing.T) {
	op := operation{verb: "apply", version: "apps/v1", kind: "Deployment", namespace: "dev", name: "sample", subresource: "scale"}
	root := metav1.APIResource{Name: "deployments", Kind: op.kind, Namespaced: true}
	scale := metav1.APIResource{Name: "deployments/scale", Kind: "Scale", Group: "autoscaling", Version: "v1", Namespaced: true, Verbs: metav1.Verbs{"patch"}}
	list := &metav1.APIResourceList{GroupVersion: op.version, APIResources: []metav1.APIResource{scale, root}}
	for _, tc := range []struct{ group, version, want string }{
		{"autoscaling", "v1", "autoscaling/v1"},
		{"autoscaling", "", "autoscaling/v1"},
		{"", "v2", "apps/v2"},
		{"", "", "apps/v1"},
	} {
		list.APIResources[0].Group, list.APIResources[0].Version = tc.group, tc.version
		got, err := resolveResource(list, op)
		if err != nil || got.kind != "Scale" || got.version != tc.want || got.path != "/apis/apps/v1/namespaces/dev/deployments/sample/scale" {
			t.Errorf("resolving %+v: got %+v, %v", tc, got, err)
		}
	}
	for _, bad := range []func(*metav1.APIResource){
		func(r *metav1.APIResource) { r.Group = "wrong/group" },
		func(r *metav1.APIResource) { r.Version = "../version" },
		func(r *metav1.APIResource) { r.Kind = "" },
		func(r *metav1.APIResource) { r.Namespaced = false },
		func(r *metav1.APIResource) { r.Name = "other/scale" },
		func(r *metav1.APIResource) { r.Verbs = nil },
		func(r *metav1.APIResource) { r.Verbs = metav1.Verbs{"update"} },
	} {
		list.APIResources[0] = scale
		bad(&list.APIResources[0])
		if _, err := resolveResource(list, op); err == nil {
			t.Errorf("accepted invalid discovery %+v", list.APIResources[0])
		}
	}
	list.APIResources = []metav1.APIResource{root, scale, scale}
	if _, err := resolveResource(list, op); err == nil {
		t.Fatal("accepted duplicate scale subresource")
	}
}

func subresourceClient(roundTrip mutationTransport) *OperatorClient {
	return &OperatorClient{api: &apiClient{base: "http://fixture", http: &http.Client{Transport: roundTrip}, discovered: &discoveryCache{}}}
}

func TestOperatorSubresourceCreate(t *testing.T) {
	calls := 0
	client := subresourceClient(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.Method != "POST" || req.URL.Path != "/api/v1/namespaces/dev/pods/demo/eviction" {
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.Path)
		}
		return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
	})
	client.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
		{Name: "pods", Kind: "Pod", Namespaced: true},
		{Name: "pods/eviction", Kind: "Eviction", Group: "policy", Version: "v1", Namespaced: true, Verbs: metav1.Verbs{"create"}},
	}})
	op := operation{verb: "create", version: "v1", kind: "Pod", namespace: "dev", name: "demo", subresource: "eviction"}
	for _, body := range []map[string]any{
		{"apiVersion": "v1"}, {"kind": "Pod"}, {"metadata": map[string]string{"name": "other"}},
		{"metadata": map[string]string{"namespace": "other"}},
	} {
		if _, err := client.Execute(t.Context(), op, body); err == nil || calls != 0 {
			t.Fatalf("accepted conflicting body %v", body)
		}
	}
	body := map[string]any{"apiVersion": "policy/v1", "kind": "Eviction", "metadata": map[string]string{"name": "demo", "namespace": "dev"}}
	if _, err := client.Execute(t.Context(), op, body); err != nil || calls != 1 {
		t.Fatalf("subresource create calls=%d, error=%v", calls, err)
	}
}

func TestOperatorDiscoveryInvalidation(t *testing.T) {
	var paths []string
	client := subresourceClient(func(req *http.Request) (*http.Response, error) {
		paths = append(paths, req.URL.Path)
		if req.URL.Path == "/api/v1" {
			const fresh = `{"groupVersion":"v1","resources":[{"name":"newpods","kind":"Pod","namespaced":true}]}`
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(fresh))}, nil
		}
		return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
	})
	op := operation{verb: "get", version: "v1", kind: "Pod", namespace: "dev", name: "demo"}
	other := &metav1.APIResourceList{GroupVersion: "apps/v1"}
	client.api.discovered.put(other)
	client.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "pods", Kind: "Pod", Namespaced: true}}})
	for i := range 3 {
		if i == 1 {
			client.InvalidateDiscovery("v1")
		}
		if _, err := client.Execute(t.Context(), op, nil); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := client.api.discover(t.Context(), "apps/v1"); err != nil || got != other {
		t.Fatal("unrelated discovery was invalidated")
	}
	if strings.Join(paths, " ") != "/api/v1/namespaces/dev/pods/demo /api/v1 /api/v1/namespaces/dev/newpods/demo /api/v1/namespaces/dev/newpods/demo" {
		t.Fatalf("unexpected lookup sequence %v", paths)
	}
}

func TestOperatorDiscoveryInflightInvalidation(t *testing.T) {
	var calls atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	client := subresourceClient(func(req *http.Request) (*http.Response, error) {
		name := "new"
		if calls.Add(1) == 1 {
			close(started)
			<-release
			name = "old"
		}
		body := `{"groupVersion":"v1","resources":[{"name":"` + name + `","kind":"Pod","namespaced":true}]}`
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	done := make(chan error, 1)
	go func() {
		_, err := client.api.discover(t.Context(), "v1")
		done <- err
	}()
	<-started
	client.InvalidateDiscovery("v1")
	next, err := client.api.discover(t.Context(), "v1")
	close(release)
	if oldErr := <-done; oldErr != nil || err != nil {
		t.Fatalf("lookup errors: %v, %v", oldErr, err)
	}
	got, err := client.api.discover(t.Context(), "v1")
	if err != nil || got != next || calls.Load() != 2 || got.APIResources[0].Name != "new" {
		t.Fatal("stale discovery response replaced the new cache entry")
	}
}

func TestOperatorDiscoveryNotFoundIsNotObjectAbsence(t *testing.T) {
	client := subresourceClient(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 404, Body: http.NoBody}, nil
	})
	obj := &Object{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}, ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "dev", UID: "u", ResourceVersion: "rv"}}
	client.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "pods", Kind: "Pod", Namespaced: true}}})
	for _, invalidate := range []bool{false, true} {
		if invalidate {
			client.InvalidateDiscovery("v1")
		}
		got, err := client.Get(t.Context(), Resource{"v1", "Pod", "dev"}, "demo")
		if got != nil || (err != nil) != invalidate {
			t.Errorf("get after invalidation=%v: got %v, %v", invalidate, got, err)
		}
		if err := client.Delete(t.Context(), obj); (err != nil) != invalidate {
			t.Errorf("delete after invalidation=%v: %v", invalidate, err)
		}
	}
}
