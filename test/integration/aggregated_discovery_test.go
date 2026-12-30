//go:build offline

package integration

import (
	"encoding/json"
	"slices"
	"testing"

	aggregated "k8s.io/api/apidiscovery/v2"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
)

// Use the same v2 payload in the client-go oracle and the native script.
// The first nonstale version is preferred. A virtual parent may expose
// usable subresources even if it has no representation of its own.
func TestAggregatedDiscovery(t *testing.T) {
	const document = `{"kind":"APIGroupDiscoveryList","apiVersion":"apidiscovery.k8s.io/v2","items":[
		{"metadata":{"name":"lab.example"},"versions":[
			{"version":"v2","freshness":"Stale","resources":[{"resource":"gone","responseKind":{"kind":"Gone"},"scope":"Cluster"}]},
			{"version":"v1","freshness":"Current","resources":[
				{"resource":"people","singularResource":"person","responseKind":{"group":"lab.example","version":"v1","kind":"Person"},"scope":"Namespaced","verbs":["get","list"],"subresources":[
					{"subresource":"status","responseKind":{"group":"lab.example","version":"v1","kind":"Person"},"verbs":["get","patch"]},
					{"subresource":"scale","responseKind":{"group":"autoscaling","version":"v1","kind":"Scale"},"verbs":["get","update"]},
					{"subresource":"empty","responseKind":{},"verbs":["get"]}]},
				{"resource":"virtual","scope":"Cluster","subresources":[{"subresource":"report","responseKind":{"group":"lab.example","version":"v1","kind":"Report"},"verbs":["create"]}]}
			]},
			{"version":"v1beta1","freshness":"Current","resources":[{"resource":"people","singularResource":"person","responseKind":{"group":"lab.example","version":"v1beta1","kind":"Person"},"scope":"Cluster","verbs":["list"]}]}
		]}
	]}`
	var input aggregated.APIGroupDiscoveryList
	if err := json.Unmarshal([]byte(document), &input); err != nil {
		t.Fatal(err)
	}
	groups, resources, stale := discovery.SplitGroupsAndResources(input)
	gv := schema.GroupVersion{Group: "lab.example", Version: "v1"}
	t.Run("stale-and-preference", func(t *testing.T) {
		if len(groups.Groups) != 1 || len(groups.Groups[0].Versions) != 2 || groups.Groups[0].PreferredVersion.GroupVersion != gv.String() ||
			len(resources) != 2 || len(stale) != 1 || stale[schema.GroupVersion{Group: gv.Group, Version: "v2"}] == nil {
			t.Fatalf("groups=%v stale=%v", groups, stale)
		}
	})
	t.Run("scope-and-aliases", func(t *testing.T) {
		row := resources[gv].APIResources[0]
		beta := resources[schema.GroupVersion{Group: gv.Group, Version: "v1beta1"}].APIResources[0]
		if row.Name != "people" || row.Kind != "Person" || row.SingularName != "person" || !row.Namespaced || beta.Namespaced ||
			!slices.Equal(row.Verbs, []string{"get", "list"}) || !slices.Equal(beta.Verbs, []string{"list"}) {
			t.Fatalf("root=%v beta=%v", row, beta)
		}
	})
	t.Run("subresources", func(t *testing.T) {
		rows := resources[gv].APIResources
		if len(rows) != 4 || rows[1].Name != "people/status" || !rows[1].Namespaced || rows[2].Name != "people/scale" ||
			rows[2].Group != "autoscaling" || rows[2].Version != "v1" || rows[2].Kind != "Scale" || !rows[2].Namespaced ||
			rows[3].Name != "virtual/report" || rows[3].Namespaced || !slices.Equal(rows[2].Verbs, []string{"get", "update"}) {
			t.Fatalf("unexpected subresources: %v", rows)
		}
	})
}
