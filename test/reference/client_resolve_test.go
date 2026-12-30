package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/restmapper"
)

const mappingGroup = `{"apiVersion":"v1","kind":"APIGroup","name":"lab.example","versions":[{"version":"v1","groupVersion":"lab.example/v1"},{"version":"v2","groupVersion":"lab.example/v2"}],"preferredVersion":{"version":"v2","groupVersion":"lab.example/v2"}}`

func TestResolveKindAgainstClientGo(t *testing.T) {
	var group metav1.APIGroup
	if err := json.Unmarshal([]byte(mappingGroup), &group); err != nil {
		t.Fatal(err)
	}
	lists := map[string][]metav1.APIResource{
		"v1": {{Name: "people", Kind: "Person", Namespaced: true}, {Name: "policies", Kind: "Policy"}},
		"v2": {{Name: "people/status", Kind: "Person", Namespaced: true}, {Name: "policies", Kind: "Policy"}},
	}
	mapper := restmapper.NewDiscoveryRESTMapper([]*restmapper.APIGroupResources{{Group: group, VersionedResources: lists}})
	client := subresourceClient(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/apis/lab.example" {
			return discoveryReply(200, mappingGroup), nil
		}
		for v, resources := range lists {
			if req.URL.Path == "/apis/lab.example/"+v {
				body, err := json.Marshal(metav1.APIResourceList{GroupVersion: "lab.example/" + v, APIResources: resources})
				return discoveryReply(200, string(body)), err
			}
		}
		return nil, fmt.Errorf("unexpected path %s", req.URL)
	})
	for _, kind := range []string{"Person", "Policy"} {
		expected, err := mapper.RESTMapping(schema.GroupKind{Group: group.Name, Kind: kind})
		if err != nil {
			t.Fatal(err)
		}
		m, err := client.ResolveKind(t.Context(), group.Name, kind, "")
		if err != nil {
			t.Fatal(err)
		}
		if m.APIVersion != expected.GroupVersionKind.GroupVersion().String() || m.Kind != expected.GroupVersionKind.Kind ||
			m.Resource != expected.Resource.Resource || m.Group != expected.Resource.Group || m.Version != expected.Resource.Version ||
			m.Namespaced != (expected.Scope.Name() == meta.RESTScopeNameNamespace) {
			t.Fatalf("%+v differs from upstream %+v", m, expected)
		}
	}
}

func TestResolveKindCache(t *testing.T) {
	const group, gv = "lab.example", "lab.example/v2"
	const root = "/apis/" + group
	const version = root + "/v2"
	var mu sync.Mutex
	calls := map[string]int{}
	makeClient := func(plural string) *OperatorClient {
		return subresourceClient(func(req *http.Request) (*http.Response, error) {
			mu.Lock()
			defer mu.Unlock()
			calls[req.URL.Path]++
			switch req.URL.Path {
			case root:
				return discoveryReply(200, mappingGroup), nil
			case version:
				return discoveryReply(200, fmt.Sprintf(`{"groupVersion":"lab.example/v2","resources":[{"name":"%s","kind":"Policy","namespaced":false}]}`, plural)), nil
			case "/api/v1":
				return discoveryReply(200, `{"groupVersion":"v1","resources":[{"name":"pods","kind":"Pod","namespaced":true}]}`), nil
			default:
				return nil, fmt.Errorf("unexpected path %s", req.URL)
			}
		})
	}
	first, second := makeClient("policies"), makeClient("other")
	check := func(c *OperatorClient, pin, want string) {
		m, err := c.ResolveKind(t.Context(), group, "Policy", pin)
		if err != nil || m.Resource != want {
			t.Errorf("resolve %q = %+v, %v", pin, m, err)
		}
	}
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() { check(first, "", "policies") })
	}
	wg.Wait()
	check(first, gv, "policies")
	if calls[root] != 1 || calls[version] != 1 {
		t.Fatalf("cold cache duplicate discovery %v", calls)
	}
	first.InvalidateDiscovery(gv)
	check(first, "", "policies")
	if calls[root] != 1 || calls[version] != 2 {
		t.Fatalf("version invalidation %v", calls)
	}
	check(second, "", "other")
	if _, err := first.ResolveKind(t.Context(), "", "Pod", ""); err != nil {
		t.Fatal(err)
	}
	first.InvalidateGroup(group)
	check(first, "", "policies")
	check(second, "", "other")
	if _, err := first.ResolveKind(t.Context(), "", "Pod", "v1"); err != nil {
		t.Fatal(err)
	}
	if calls[root] != 3 || calls[version] != 4 || calls["/api/v1"] != 1 {
		t.Fatalf("group invalidation or client isolation %v", calls)
	}
}

func TestResolveKindStrictResourceList(t *testing.T) {
	for _, row := range []string{
		`{"name":"pods","kind":"Pod","namespaced":true,"group":"other.example"}`,
		`{"name":"pods","kind":"Pod","namespaced":false,"version":"v2"}`,
		`{"name":"pods","kind":"Pod","namespaced":false,"namespaced":true}`,
		`{"name":"pods","kind":"Pod","namespaced":null}`,
		`{"name":"pods","kind":"Pod","namespaced":true},{"name":"pods","kind":"Other","namespaced":true}`,
	} {
		c := subresourceClient(func(req *http.Request) (*http.Response, error) {
			return discoveryReply(200, `{"groupVersion":"v1","resources":[`+row+`]}`), nil
		})
		if _, err := c.ResolveKind(t.Context(), "", "Pod", ""); err == nil {
			t.Errorf("accepted %s", row)
		}
	}
}
