package main

import "testing"

func TestDynamicClusterGrantAndReaderIsolation(t *testing.T) {
	d, r, root := dynamicFixture(t)
	target := Resource{Version: "v1", Kind: "Namespace"}
	same := r.withDynamic(d, 1).forRoot(root)
	other := r.withDynamic(d, 2).forRoot(root)
	grant := watchSource{dynamic: true, cluster: true}
	for _, id := range []int{0, 1} {
		d.options[id] = map[Resource]watchSource{target: grant}
	}
	for _, ns := range []string{"dev", "prod", "*", "dev+qa"} {
		wrong := target
		wrong.Namespace = ns
		if _, err := r.WatchObject(wrong, "dev", root); err == nil {
			t.Fatalf("cluster grant accepted namespace %q", ns)
		}
	}
	if _, err := r.WatchObject(Resource{Version: "v1", Kind: "Node"}, "dev", root); err == nil {
		t.Fatal("grant crossed kind boundary")
	}
	if _, err := other.WatchObject(target, "dev", root); err == nil || len(d.requests) != 0 {
		t.Fatal("grant crossed registration boundary")
	}
	if ready, err := r.WatchObject(target, "dev", root); err != nil || ready {
		t.Fatalf("unexpected first registration: %v %v", ready, err)
	}
	item := dynamicItem("dev", "3")
	item.Namespace, item.Kind = "", target.Kind
	requireTriggers(t, d, informerUpdate{items: []*Object{item}}, r.root)
	if _, err := same.Get(target, "dev"); err == nil {
		t.Fatal("grant alone exposed another registration's cache")
	}
	if err := same.IndexField(target, "metadata.name"); err == nil {
		t.Fatal("grant alone allowed reindexing")
	}
	if ready, err := same.WatchObject(target, "dev", root); err != nil || !ready || len(d.requests) != 1 {
		t.Fatalf("authorized registrations did not share one source: %v %v", ready, err)
	}
	if obj, err := same.Get(target, "dev"); err != nil || obj == nil || obj.Namespace != "" {
		t.Fatalf("cluster lookup: %v %v", obj, err)
	}
}

func TestDynamicClusterControllerOptions(t *testing.T) {
	m := Manager{controllers: []registration{{
		name: "root", resource: Resource{Version: "v1", Kind: "Namespace"},
		policy: Controller{DesiredCached: func(*Object, *CacheReader) (string, bool, error) { return "", false, nil }},
	}}}
	if m.WatchDynamicMetadata("root", "v1", "Node") == nil || m.AllowDynamicCluster("root", "v1", "Namespace") == nil {
		t.Fatal("cluster root must grant a distinct kind first")
	}
	if err := m.AllowDynamicCluster("root", "v1", "Node"); err != nil {
		t.Fatal(err)
	}
	if m.AllowDynamicCluster("root", "v1", "Node") == nil || m.validateSources() == nil {
		t.Fatal("accepted duplicate grant or unshared manager")
	}
	m.ShareInformers = true
	if err := m.WatchDynamicMetadata("root", "v1", "Node"); err != nil {
		t.Fatal(err)
	}
	if err := m.validateSources(); err != nil {
		t.Fatal(err)
	}
	source := m.controllers[0].sources[Resource{Version: "v1", Kind: "Node"}]
	if !source.cluster || !source.metadataOnly || !source.dynamic {
		t.Fatal("options lost the cluster grant or metadata projection")
	}
}
