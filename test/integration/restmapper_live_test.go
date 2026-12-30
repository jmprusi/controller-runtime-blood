//go:build offline

package integration

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
)

const liveGroup = "apps.example.org"
const stablePath = "/apis/" + liveGroup + "/v1"
const betaPath = "/apis/" + liveGroup + "/v1beta1"

// Simulate a mutable non-aggregating apiserver. The upstream dynamic mapper
// probes /api and /apis once before pinned-version discovery. Blood's live
// mapper deliberately asks only for the requested group/version resources.
type mapperTransport struct {
	calls     []string
	preferred string
	resources []metav1.APIResource
	failure   int
	malformed bool
}

func (d *mapperTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	path := req.URL.Path
	if req.Method != "GET" || req.URL.Host != "mapper.invalid" || req.URL.RawQuery != "" {
		return nil, fmt.Errorf("unexpected discovery %s %s", req.Method, req.URL)
	}
	d.calls = append(d.calls, path)
	status := 200
	var value any
	version := func(v string) metav1.GroupVersionForDiscovery {
		return metav1.GroupVersionForDiscovery{Version: v, GroupVersion: liveGroup + "/" + v}
	}
	switch path {
	case "/api":
		value = metav1.APIVersions{Versions: []string{"v1"}}
	case "/apis":
		value = metav1.APIGroupList{Groups: []metav1.APIGroup{{Name: liveGroup, Versions: []metav1.GroupVersionForDiscovery{version("v1beta1"), version("v1")}, PreferredVersion: version(d.preferred)}}}
	case "/api/v1":
		value = metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "namespaces", Kind: "Namespace"}}}
	case stablePath, betaPath:
		rows := d.resources
		if path == betaPath {
			rows = []metav1.APIResource{{Name: "people", SingularName: "person", Kind: "Member", Namespaced: true}, {Name: "policies", Kind: "Policy"}}
		}
		value = metav1.APIResourceList{GroupVersion: strings.TrimPrefix(path, "/apis/"), APIResources: rows}
		if d.failure != 0 {
			status = d.failure
			reason := metav1.StatusReasonForbidden
			if status == 404 {
				reason = metav1.StatusReasonNotFound
			}
			value = metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: metav1.StatusFailure, Code: int32(status), Reason: reason, Message: http.StatusText(status)}
		}
	default:
		return nil, fmt.Errorf("unplanned discovery %s", path)
	}
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	if d.malformed && path == stablePath {
		data = []byte(`{"groupVersion":`)
	}
	return &http.Response{StatusCode: status, Status: fmt.Sprintf("%d %s", status, http.StatusText(status)), Request: req, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(string(data)))}, nil
}

func (d *mapperTransport) mapper(t *testing.T) meta.RESTMapper {
	t.Helper()
	m, err := apiutil.NewDynamicRESTMapper(&rest.Config{Host: "https://mapper.invalid", QPS: -1}, &http.Client{Transport: d})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func (d *mapperTransport) expect(t *testing.T, paths ...string) {
	t.Helper()
	if !slices.Equal(d.calls, paths) {
		t.Fatalf("discovery %v, want %v", d.calls, paths)
	}
	d.calls = nil
}

func TestLiveRESTMapper(t *testing.T) {
	stable := schema.GroupVersion{Group: liveGroup, Version: "v1"}
	beta := schema.GroupVersion{Group: liveGroup, Version: "v1beta1"}
	group := schema.GroupVersion{Group: liveGroup}
	member := stable.WithKind("Member").GroupKind()
	fixture := func() *mapperTransport {
		return &mapperTransport{preferred: "v1", resources: []metav1.APIResource{
			{Name: "people", SingularName: "person", Kind: "Member", Namespaced: true},
			{Name: "people/status", Kind: "Member", Namespaced: true},
			{Name: "people/scale", Kind: "Scale", Namespaced: true, Group: "autoscaling", Version: "v1"},
		}}
	}
	t.Run("pin-aliases-and-refresh-after-miss", func(t *testing.T) {
		d := fixture()
		m := d.mapper(t)
		// With no underlying mappers the cache-only singularizer returns
		// its zero values, without initiating discovery.
		if got, err := m.ResourceSingularizer("people"); err != nil || got != "" {
			t.Fatalf("empty singularizer %q: %v", got, err)
		}
		d.expect(t)
		if got, err := m.KindFor(stable.WithResource("person")); err != nil || got != stable.WithKind("Member") {
			t.Fatalf("kind %v: %v", got, err)
		}
		d.expect(t, "/api", "/apis", stablePath)
		if got, err := m.RESTMapping(member, "v1"); err != nil || got.Resource != stable.WithResource("people") || got.Scope.Name() != meta.RESTScopeNameNamespace {
			t.Fatalf("mapping %v: %v", got, err)
		}
		if got, err := m.ResourceFor(stable.WithResource("PEOPLE")); err != nil || got != stable.WithResource("people") {
			t.Fatalf("resource %v: %v", got, err)
		}
		if got, err := m.ResourceSingularizer("people"); err != nil || got != "person" {
			t.Fatalf("singular %v: %v", got, err)
		}
		if got, err := m.RESTMapping(stable.WithKind("MemberList").GroupKind(), "v1"); err != nil || got.Resource.Resource != "memberlists" {
			t.Fatalf("list %v: %v", got, err)
		}
		d.expect(t)
		d.resources = []metav1.APIResource{{Name: "members", SingularName: "member", Kind: "Member"}}
		if got, err := m.RESTMapping(member, "v1"); err != nil || got.Resource.Resource != "people" {
			t.Fatalf("cached mapping %v: %v", got, err)
		}
		d.expect(t)
		if got, err := m.KindFor(stable.WithResource("members")); err != nil || got.Kind != "Member" {
			t.Fatalf("refresh %v: %v", got, err)
		}
		d.expect(t, stablePath)
		if got, err := m.RESTMapping(member, "v1"); err != nil || got.Resource.Resource != "members" || got.Scope.Name() != meta.RESTScopeNameRoot {
			t.Fatalf("fresh mapping %v: %v", got, err)
		}
		if _, err := m.KindFor(stable.WithResource("person")); !meta.IsNoMatchError(err) {
			t.Fatalf("stale alias %v", err)
		}
		d.expect(t, stablePath)
	})
	t.Run("group-candidates-and-preference", func(t *testing.T) {
		d := fixture()
		m := d.mapper(t)
		for _, preferred := range []schema.GroupVersion{stable, beta} {
			if preferred == beta {
				d.preferred = beta.Version
				if got, err := m.RESTMapping(member); err != nil || got.GroupVersionKind.Version != "v1" {
					t.Fatalf("lost preference %v: %v", got, err)
				}
				d.expect(t)
				// Upstream has no surgical invalidation method on this type.
				// Recreate it to model a complete group invalidation.
				m = d.mapper(t)
			}
			got, err := m.RESTMappings(member)
			if err != nil || len(got) != 2 || got[0].GroupVersionKind != preferred.WithKind("Member") {
				t.Fatalf("mappings %v: %v", got, err)
			}
			d.expect(t, "/api", "/apis", betaPath, stablePath)
			if g, err := m.KindFor(group.WithResource("person")); err != nil || g != preferred.WithKind("Member") {
				t.Fatalf("kind %v: %v", g, err)
			}
			if r, err := m.ResourceFor(group.WithResource("person")); err != nil || r != preferred.WithResource("people") {
				t.Fatalf("resource %v: %v", r, err)
			}
			if all, err := m.KindsFor(group.WithResource("people")); err != nil || len(all) != 2 || all[0] != preferred.WithKind("Member") {
				t.Fatalf("kinds %v: %v", all, err)
			}
			if all, err := m.ResourcesFor(group.WithResource("people")); err != nil || len(all) != 2 || all[0] != preferred.WithResource("people") {
				t.Fatalf("resources %v: %v", all, err)
			}
			if g, err := m.RESTMapping(member, "v1beta1", "v1"); err != nil || g.Resource != beta.WithResource("people") {
				t.Fatalf("ordered versions %v: %v", g, err)
			}
			if g, err := m.RESTMapping(beta.WithKind("Policy").GroupKind()); err != nil || g.Resource != beta.WithResource("policies") {
				t.Fatalf("fallback %v: %v", g, err)
			}
			d.expect(t)
		}
	})
	t.Run("stale-version-eviction-and-recovery", func(t *testing.T) {
		d := fixture()
		m := d.mapper(t)
		if _, err := m.RESTMapping(member, "v1"); err != nil {
			t.Fatal(err)
		}
		d.expect(t, "/api", "/apis", stablePath)
		d.failure = 404
		if _, err := m.KindFor(stable.WithResource("missing")); !meta.IsNoMatchError(err) {
			t.Fatalf("stale version: %v", err)
		}
		d.expect(t, stablePath)
		d.failure = 0
		d.resources = []metav1.APIResource{{Name: "migrants", Kind: "Member"}}
		if g, err := m.RESTMapping(member, "v1"); err != nil || g.Resource.Resource != "migrants" {
			t.Fatalf("recovered %v: %v", g, err)
		}
		d.expect(t, stablePath)
	})
	t.Run("errors-and-subresources", func(t *testing.T) {
		d := fixture()
		m := d.mapper(t)
		if got, err := m.KindFor(schema.GroupVersion{Version: "v1"}.WithResource("namespace")); err != nil || got.Kind != "Namespace" {
			t.Fatalf("core %v: %v", got, err)
		}
		d.expect(t, "/api", "/apis", "/api/v1")
		if _, err := m.RESTMapping(stable.WithKind("Scale").GroupKind(), "v1"); !meta.IsNoMatchError(err) {
			t.Fatalf("subresource %v", err)
		}
		d.expect(t, stablePath)
		d.failure = 403
		if _, err := m.KindFor(stable.WithResource("secrets")); err == nil || meta.IsNoMatchError(err) {
			t.Fatalf("permission failure converted to miss: %v", err)
		}
		d.expect(t, stablePath)
		d.failure = 0
		d.malformed = true
		if _, err := m.KindFor(stable.WithResource("secrets")); err == nil || meta.IsNoMatchError(err) {
			t.Fatalf("bad JSON converted to miss: %v", err)
		}
		d.expect(t, stablePath)
		d.malformed = false
		if got, err := m.KindFor(stable.WithResource("person")); err != nil || got.Kind != "Member" {
			t.Fatalf("overwrote known resource on failure: %v %v", got, err)
		}
		d.expect(t)
	})
	t.Run("duplicate-singular-collision", func(t *testing.T) {
		d := fixture()
		d.resources = append(d.resources, metav1.APIResource{Name: "citizens", Kind: "Citizen", SingularName: "person"})
		// Last-writer-wins for KindFor on the pinned mapper. Blood rejects
		// this ambiguity before publishing the refreshed indexes.
		if got, err := d.mapper(t).KindFor(stable.WithResource("person")); err != nil || got.Kind != "Citizen" {
			t.Fatalf("collision %v: %v", got, err)
		}
	})
}
