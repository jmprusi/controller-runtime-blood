package main

import "testing"

func TestDefaultSelectorsGuardBypass(t *testing.T) {
	setup := func() Manager {
		return Manager{ShareInformers: true, controllers: []registration{{
			name: "pods", resource: readerResource, policy: Controller{Name: "pods", Request: readKey(0)},
		}}}
	}
	for _, filters := range []WatchSelectors{{Label: "team=red"}, {Field: "metadata.name!=old"}} {
		m := setup()
		m.DefaultSelectors = filters
		if m.BypassStaticCache("pods", "v1", "Pod") == nil {
			t.Fatal("accepted a static bypass for a filtered feed")
		}
		if err := m.BypassCache("pods", "v1", "ConfigMap"); err != nil {
			t.Fatal(err)
		}
		if err := m.validateSources(); err != nil {
			t.Fatal("live-only dependency cannot be affected by a cache filter", err)
		}
		m.ShareInformers = false
		if m.validateSources() == nil {
			t.Fatal("accepted defaults without shared informers")
		}
		m = setup()
		if err := m.BypassStaticCache("pods", "v1", "Pod"); err != nil {
			t.Fatal(err)
		}
		m.DefaultSelectors = filters
		if m.validateSources() == nil {
			t.Fatal("failed to recheck selectors set after registration")
		}
	}
}

func TestDefaultSelectorsDynamicIsolation(t *testing.T) {
	d, r, root := dynamicConsistencyFixture(t)
	d.defaultSelectors = WatchSelectors{Label: "tenant=red", Field: "metadata.name!=hidden"}
	d.keys[0].selector = "unrelated=root"
	resource := dynamicResource.kindKey()
	d.options[1] = map[Resource]watchSource{resource: {dynamic: true, selectors: WatchSelectors{Field: d.defaultSelectors.Field}}}
	if d.key(0, dynamicResource) != d.key(1, dynamicResource) {
		t.Fatal("equivalent effective filters did not share")
	}
	d.options[1][resource] = watchSource{dynamic: true, selectors: WatchSelectors{Label: "tenant=blue"}}
	if key := d.key(1, dynamicResource); key.selector != "tenant=blue" || key.fieldSelector != d.defaultSelectors.Field || key == d.key(0, dynamicResource) {
		t.Fatal("kind override dropped the other dimension or leaked into another feed")
	}
	requireDynamicWatch(t, r, root, "red", false)
	if d.sources[0].request.selectors != d.defaultSelectors {
		t.Fatal("lazy watch did not inherit manager filters")
	}
	item := dynamicItem("red", "7")
	requireTriggers(t, d, informerUpdate{items: []*Object{item}, version: "8"}, r.root)
	if w, err := r.beginWrite(operationFor(item, "patch"), nil); err != nil || w != nil {
		t.Fatal("filtered dynamic feed must not be used to confirm writes", err)
	}
}
