//go:build offline

package integration

import (
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/restmapper"
)

// Use client-go's discovery mapper directly. The union is in discovery order,
// whereas a single lookup applies priority (core v1 first, then preferred).
func TestDiscoveryRESTMapper(t *testing.T) {
	const group = "apps.example.org"
	const other = "apps.other.org"
	gv := func(g, v string) schema.GroupVersion { return schema.GroupVersion{Group: g, Version: v} }
	discovery := func(g, preferred string, lists ...metav1.APIResourceList) *restmapper.APIGroupResources {
		result := &restmapper.APIGroupResources{Group: metav1.APIGroup{Name: g}, VersionedResources: map[string][]metav1.APIResource{}}
		for _, list := range lists {
			version := list.GroupVersion
			entry := metav1.GroupVersionForDiscovery{GroupVersion: gv(g, version).String(), Version: version}
			result.Group.Versions = append(result.Group.Versions, entry)
			if version == preferred {
				result.Group.PreferredVersion = entry
			}
			result.VersionedResources[version] = list.APIResources
		}
		return result
	}
	beta, stable, peer, core := gv(group, "v1beta1"), gv(group, "v1"), gv(other, "v1"), gv("", "v1")
	member := metav1.APIResource{Name: "people", SingularName: "person", Kind: "Member", Namespaced: true, ShortNames: []string{"pe"}}
	m := restmapper.NewDiscoveryRESTMapper([]*restmapper.APIGroupResources{
		discovery(group, "v1",
			metav1.APIResourceList{GroupVersion: "v1beta1", APIResources: []metav1.APIResource{member, {Name: "policies", Kind: "Policy", Namespaced: true}}},
			metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{member, {Name: "people/status", Kind: "Member", Namespaced: true}, {Name: "people/scale", Kind: "Scale", Group: "autoscaling", Version: "v1", Namespaced: true}}}),
		discovery(other, "v1", metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "people", SingularName: "otherperson", Kind: "Citizen"}}}),
		discovery("", "v1", metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "people", Kind: "Human"}, {Name: "endpoints", Kind: "Endpoints", Namespaced: true}}}),
	})
	t.Run("ordered-candidates-and-version-priority", func(t *testing.T) {
		gk := stable.WithKind("Member").GroupKind()
		mappings, err := m.RESTMappings(gk, "v1", "v1beta1")
		if err != nil || len(mappings) != 2 || mappings[0].GroupVersionKind != beta.WithKind("Member") || mappings[1].GroupVersionKind != stable.WithKind("Member") {
			t.Fatalf("mappings %v %v", mappings, err)
		}
		for _, tc := range []struct {
			kind     string
			versions []string
			want     schema.GroupVersion
			resource string
			scope    meta.RESTScopeName
		}{
			{"Member", nil, stable, "people", meta.RESTScopeNameNamespace},
			{"member", []string{"v1beta1", "v1"}, beta, "people", meta.RESTScopeNameNamespace},
			{"Member", []string{"v3", "v1"}, stable, "people", meta.RESTScopeNameNamespace},
			{"Policy", nil, beta, "policies", meta.RESTScopeNameNamespace},
			{"MemberList", nil, stable, "memberlists", meta.RESTScopeNameNamespace},
			{"List", nil, stable, "lists", meta.RESTScopeNameRoot},
			{"Citizen", nil, peer, "people", meta.RESTScopeNameRoot},
		} {
			gvk := tc.want.WithKind(tc.kind)
			got, err := m.RESTMapping(gvk.GroupKind(), tc.versions...)
			if err != nil || got.GroupVersionKind != gvk || got.Resource != tc.want.WithResource(tc.resource) || got.Scope.Name() != tc.scope {
				t.Fatalf("mapping %v %v = %v %v", gvk, tc.versions, got, err)
			}
		}
		if _, err := m.RESTMappings(gk, "v7"); !meta.IsNoMatchError(err) {
			t.Fatalf("unknown version %v", err)
		}
		for _, kind := range []string{"MEMBER", "Scale", "memberlist", "Missing"} {
			if _, err := m.RESTMapping(stable.WithKind(kind).GroupKind()); !meta.IsNoMatchError(err) {
				t.Fatalf("unexpected kind %s: %v", kind, err)
			}
		}
	})
	t.Run("reverse-priority-prefix-and-core", func(t *testing.T) {
		people := schema.GroupVersionResource{Resource: "PEOPLE"}
		kinds, err := m.KindsFor(people)
		if err != nil || !slices.Equal(kinds, []schema.GroupVersionKind{beta.WithKind("Member"), stable.WithKind("Member"), peer.WithKind("Citizen"), core.WithKind("Human")}) {
			t.Fatalf("kinds %v %v", kinds, err)
		}
		resources, err := m.ResourcesFor(people)
		if err != nil || !slices.Equal(resources, []schema.GroupVersionResource{beta.WithResource("people"), stable.WithResource("people"), peer.WithResource("people"), core.WithResource("people")}) {
			t.Fatalf("resources %v %v", resources, err)
		}
		for _, tc := range []struct {
			g, v, r      string
			want         schema.GroupVersion
			kind, plural string
		}{
			{"", "", "people", core, "Human", "people"},
			{"", "v1", "people", core, "Human", "people"},
			{"apps", "", "people", stable, "Member", "people"},
			{group, "", "PERSON", stable, "Member", "people"},
			{group, "v1beta1", "person", beta, "Member", "people"},
			{"", "v1", "otherperson", peer, "Citizen", "people"},
			{"", "", "policy", beta, "Policy", "policies"},
			{"", "", "endpoints", core, "Endpoints", "endpoints"},
			{group, "", "memberlist", stable, "MemberList", "memberlists"},
		} {
			request := gv(tc.g, tc.v).WithResource(tc.r)
			got, err := m.KindFor(request)
			if err != nil || got != tc.want.WithKind(tc.kind) {
				t.Fatalf("kind %v = %v %v", request, got, err)
			}
			result, err := m.ResourceFor(request)
			if err != nil || result != tc.want.WithResource(tc.plural) {
				t.Fatalf("resource %v = %v %v", request, result, err)
			}
		}
		for _, request := range []schema.GroupVersionResource{
			gv("apps", "v1").WithResource("people"), stable.WithResource("people/status"),
			stable.WithResource("pe"), stable.WithResource("member"), stable.WithResource("policy"),
		} {
			if _, err := m.KindFor(request); !meta.IsNoMatchError(err) {
				t.Fatalf("unexpected kind for %v: %v", request, err)
			}
			if _, err := m.ResourcesFor(request); !meta.IsNoMatchError(err) {
				t.Fatalf("unexpected resource for %v: %v", request, err)
			}
		}
	})
	t.Run("singular-form-first-discovery-hit", func(t *testing.T) {
		// Singularizer follows delegate order even when KindFor selects core.
		for plural, want := range map[string]string{"people": "person", "PERSON": "person", "policies": "policy", "endpoints": "endpoints", "memberlists": "memberlist", "lists": "list"} {
			if got, err := m.ResourceSingularizer(plural); err != nil || got != want {
				t.Fatalf("singular %q = %q %v", plural, got, err)
			}
		}
		if _, err := m.ResourceSingularizer("people/status"); err == nil {
			t.Fatal("subresource had singular form")
		}
	})
}
