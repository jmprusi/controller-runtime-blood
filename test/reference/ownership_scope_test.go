package main

import (
	"slices"
	"testing"
)

func TestExplicitOwnershipScopes(t *testing.T) {
	cluster := Resource{Version: "v1", Kind: "Node"}
	ns := Resource{Version: "v1", Kind: "Namespace"}
	teams := Resource{Version: "apps/v1", Kind: "Deployment", Namespace: "dev+qa"}
	pods := Resource{Version: "v1", Kind: "Pod", Namespace: "qa"}
	m := Manager{controllers: []registration{{name: "nodes", resource: cluster}}}
	if err := m.OwnsFrom("nodes", teams, nil); err != nil {
		t.Fatal(err)
	}
	for _, scope := range []string{"", "*", "prod", "dev+prod"} {
		bad := pods
		bad.Namespace = scope
		if err := m.OwnsFrom("nodes", bad, nil); err == nil {
			t.Fatalf("accepted dependent scope %q for parent %q", scope, teams.Namespace)
		}
	}
	wrong := teams
	wrong.Namespace = "dev"
	if err := m.OwnsFrom("nodes", pods, &wrong); err == nil {
		t.Fatal("accepted parent with a different logical scope")
	}
	if err := m.OwnsFrom("nodes", pods, nil); err != nil {
		t.Fatal(err)
	}
	if err := m.OwnsFrom("nodes", ns, &cluster); err != nil {
		t.Fatal(err)
	}
	if err := m.AllowOwnerVersion("nodes", teams.Version, teams.Kind, "apps/v1beta2"); err != nil {
		t.Fatal(err)
	}
	entry := m.controllers[0]
	if !slices.Equal(entry.parents, []int{0, 1, 0}) || !slices.Equal(entry.owned, []Resource{teams, pods, ns}) ||
		len(entry.ownerVersions) != 1 || entry.ownerVersions[0].resource != teams {
		t.Fatalf("incorrect parent graph: %+v", entry)
	}
	if !teams.includesDependent("qa+dev") || !(Resource{Namespace: "*"}).includesDependent("qa+prod") ||
		(Resource{Namespace: "*"}).includesDependent("") {
		t.Fatal("expected subset semantics within the selected namespaces")
	}
}
