package main

import "testing"

func TestWatchBookmarkOverrides(t *testing.T) {
	b := namespaceTransformBinding("*")
	off := false
	m := Manager{ShareInformers: true, DefaultEnableWatchBookmarks: &off, controllers: []registration{{name: "work", resource: b.resource}}}
	if err := m.SetWatchBookmarks("work", "v1", "ConfigMap", true); err != nil {
		t.Fatal(err)
	}
	if err := m.SetNamespaceWatchBookmarks("work", "v1", "ConfigMap", "qa", false); err != nil {
		t.Fatal(err)
	}
	if err := m.SelectNamespaceWatch("work", "v1", "ConfigMap", "dev", WatchSelectors{Label: "a=b"}); err != nil {
		t.Fatal(err)
	}
	if err := m.SetNamespaceWatchBookmarks("work", "v1", "ConfigMap", "*", false); err != nil {
		t.Fatal(err)
	}
	if m.SetNamespaceWatchBookmarks("work", "v1", "ConfigMap", "qa", true) == nil ||
		m.SetWatchBookmarks("work", "v1", "ConfigMap", false) == nil {
		t.Fatal("duplicate setting accepted")
	}
	entry := m.controllers[0]
	b.noBookmarks = entry.sources[b.resource.kindKey()].disableBookmarks(m.DefaultEnableWatchBookmarks)
	parts, err := entry.planBindings(b)
	if err != nil || len(parts) != 3 || parts[0].noBookmarks || !parts[1].noBookmarks || !parts[2].noBookmarks || b.noBookmarks {
		t.Fatalf("incorrect bookmark inheritance or partition: %v", err)
	}
	enabled := *parts[1]
	enabled.noBookmarks = false
	if m.keyFor(&enabled, 0) == m.keyFor(parts[1], 0) {
		t.Fatal("conflicting subscriptions shared")
	}
}

func TestWatchBookmarkDynamicDefault(t *testing.T) {
	resource := Resource{"v1", "Secret", "dev"}
	off, on := false, true
	d := newDynamicRegistry(t.Context(), []sourceKey{{noBookmarks: true}, {}, {}}, nil)
	d.options[1] = map[Resource]watchSource{resource.kindKey(): {dynamic: true, bookmarks: &off}}
	d.options[2] = map[Resource]watchSource{resource.kindKey(): {dynamic: true, bookmarks: &on}}
	if d.key(0, resource).noBookmarks || d.key(0, resource) != d.key(2, resource) || d.key(1, resource) == d.key(0, resource) {
		t.Fatal("root policy leaked into dependency")
	}
	d.defaultBookmarks = &off
	if !d.key(0, resource).noBookmarks || d.key(0, resource) != d.key(1, resource) || d.key(2, resource) == d.key(0, resource) {
		t.Fatal("default or explicit dependency policy lost")
	}
}
