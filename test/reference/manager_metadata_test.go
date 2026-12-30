package main

import (
	"context"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestWatchMetadataRegistration(t *testing.T) {
	m := Manager{Options: RunOptions{Watch: true, Cache: true}}
	root := Resource{Version: "apps/v1", Kind: "Deployment", Namespace: "*"}
	obj := Controller{Name: "objects", Operator: func(context.Context, *Object, *OperatorClient, *CacheReader) (reconcile.Result, error) {
		t.Fatal("invalid configuration reached a callback")
		return reconcile.Result{}, nil
	}}
	if err := m.Register("objects", root, obj); err != nil {
		t.Fatal(err)
	}
	if err := m.Owns("objects", "apps/v1", "ReplicaSet"); err != nil {
		t.Fatal(err)
	}
	for _, spec := range [][3]string{{"missing", "apps/v1", "ReplicaSet"}, {"objects", "apps/v1", "Deployment"}, {"objects", "v1", "Pod"}} {
		if err := m.WatchMetadata(spec[0], spec[1], spec[2]); err == nil {
			t.Fatalf("invalid projection %v accepted", spec)
		}
	}
	if err := m.WatchMetadata("objects", "apps/v1", "ReplicaSet"); err != nil {
		t.Fatal(err)
	}
	if m.WatchMetadata("objects", "apps/v1", "ReplicaSet") == nil || m.WatchDynamicMetadata("objects", "apps/v1", "ReplicaSet") == nil {
		t.Fatal("accepted duplicate or overlapping metadata source")
	}
	if err := m.WatchDynamicMetadata("objects", "v1", "ConfigMap"); err != nil {
		t.Fatal(err)
	}
	if m.validateSources() == nil {
		t.Fatal("dynamic metadata allowed without shared feeds")
	}
	m.ShareInformers = true
	if err := m.validateSources(); err != nil {
		t.Fatal(err)
	}
	if !m.controllers[0].sources[Resource{"v1", "ConfigMap", "dev"}.kindKey()].metadataOnly || m.controllers[0].sources[root.kindKey()].metadataOnly {
		t.Fatal("projection should be scoped by kind across concrete namespaces")
	}
	if err := m.Owns("objects", "v1", "ConfigMap"); err != nil {
		t.Fatal(err)
	}
	if m.validateSources() == nil {
		t.Fatal("static registration after dynamic selection bypassed validation")
	}
}

func TestMetadataFeedIdentity(t *testing.T) {
	m := Manager{Endpoint: "https://example.test"}
	target := Resource{"v1", "ConfigMap", "dev"}
	b := &Binding{resource: target, api: &apiClient{}, path: "/api/v1/namespaces/dev/configmaps"}
	full := m.keyFor(b, 1)
	b.metadataOnly = true
	partial := m.keyFor(b, 1)
	if full == partial {
		t.Fatal("full and projected static streams cannot share")
	}
	// A root's projection has no effect on a dynamic secondary.
	reg := newDynamicRegistry(t.Context(), []sourceKey{partial, full, full}, nil)
	if reg.key(0, target) != reg.key(1, target) {
		t.Fatal("root projection leaked into secondary stream")
	}
	for _, i := range []int{1, 2} {
		reg.options[i] = map[Resource]watchSource{target.kindKey(): {metadataOnly: true, dynamic: true}}
	}
	if reg.key(0, target) == reg.key(1, target) || reg.key(1, target) != reg.key(2, target) {
		t.Fatal("dynamic stream must use the secondary's own projection")
	}
}
