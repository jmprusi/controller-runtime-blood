package main

import (
	"net/url"
	"testing"
)

func TestWatchSelectorsValidation(t *testing.T) {
	for _, field := range []string{"spec.nodeName=", "custom.id==foo", "a-b_1=x,status.phase!=Running", `x=value\,one\=two\\three`} {
		if err := (WatchSelectors{Field: field}).validate(); err != nil {
			t.Errorf("%q: %v", field, err)
		}
	}
	for _, field := range []string{"spec..name=demo", "a=x,", `a=bad\!`, "bad[]=a", "a=1=b", "a===", "a=b\rc", "a=\x00b"} {
		if (WatchSelectors{Field: field}).validate() == nil {
			t.Errorf("accepted %q", field)
		}
	}
	query := url.Values{}
	(WatchSelectors{Label: "app in (db,web)", Field: `status.foo!=x\,y`}).apply(query, "enabled=true")
	if query.Get("labelSelector") != "enabled=true,app in (db,web)" || query.Get("fieldSelector") != `status.foo!=x\,y` {
		t.Fatalf("selector encoding: %v", query)
	}
}

func TestWatchSelectorIsolation(t *testing.T) {
	reg := newDynamicRegistry(t.Context(), []sourceKey{{selector: "ignored", fieldSelector: "metadata.name=a"}, {}, {}}, nil)
	r := Resource{"v1", "Secret", "dev"}
	if reg.key(0, r) != reg.key(1, r) {
		t.Fatal("root selector leaked to a secondary")
	}
	for id := range 2 {
		reg.options[id] = map[Resource]watchSource{r.kindKey(): {dynamic: true, selectors: WatchSelectors{Label: "team=dev", Field: "metadata.name!=old"}}}
	}
	if reg.key(0, r) != reg.key(1, r) || reg.key(0, r) == reg.key(2, r) {
		t.Fatal("dynamic selector sharing mismatch")
	}
	cfg := reg.options[0][r.kindKey()]
	cfg.selectors.Field = "metadata.name!=new"
	reg.options[0][r.kindKey()] = cfg
	if reg.key(0, r) == reg.key(1, r) {
		t.Fatal("different field selectors shared")
	}
}

func TestSelectedNamespaceWatchDefaults(t *testing.T) {
	root := Resource{"apps/v1", "Deployment", "dev+qa"}
	secondary := Resource{"v1", "ConfigMap", "qa+prod"}
	m := Manager{controllers: []registration{
		{name: "work", resource: root, owned: []Resource{{"v1", "Pod", "dev+qa"}}, mappings: []FieldMapping{{Resource: secondary}}},
	}}
	flags := []string{
		"--namespace-field-selector=work,apps/v1,Deployment,qa,metadata.name!=old",
		"--watch-label-selector=work,apps/v1,Deployment,tier in (web,db)",
		"--namespace-label-selector=work,apps/v1,Deployment,dev,stage in (test,preview)",
		"--watch-field-selector=work,apps/v1,Deployment,metadata.name!=deleted",
		"--namespace-label-selector=work,v1,Pod,qa,team=one",
		"--namespace-label-selector=work,v1,ConfigMap,prod,team=two",
		`--namespace-field-selector=work,v1,ConfigMap,prod,data.path=x\,y`,
	}
	if err := m.selectWatchFlags(flags, nil); err != nil {
		t.Fatal(err)
	}
	entry := m.controllers[0]
	defaults := entry.sources[root.kindKey()].selectors
	for ns, want := range map[string]WatchSelectors{
		"dev": {"stage in (test,preview)", "metadata.name!=deleted"},
		"qa":  {"tier in (web,db)", "metadata.name!=old"},
	} {
		key := root
		key.Namespace = ns
		got := defaults.overriddenBy(entry.namespaceSelectors[key])
		if got != want || got.labels("enabled=true") != "enabled=true,"+want.Label {
			t.Fatalf("effective %s selectors %+v", ns, got)
		}
	}
	if defaults.Label != "tier in (web,db)" || defaults.Field != "metadata.name!=deleted" {
		t.Fatal("overrode logical defaults")
	}
	prod := Resource{"v1", "ConfigMap", "prod"}
	if got := entry.namespaceSelectors[prod]; got != (WatchSelectors{"team=two", `data.path=x\,y`}) {
		t.Fatal(got)
	}
	if m.SelectNamespaceWatch("work", "v1", "Pod", "qa", WatchSelectors{Label: "other=true", Field: "metadata.name=x"}) == nil ||
		entry.namespaceSelectors[Resource{"v1", "Pod", "qa"}].Field != "" {
		t.Fatal("partially committed a duplicate")
	}
}

func TestSelectedNamespaceWatchScope(t *testing.T) {
	m := Manager{controllers: []registration{
		{name: "work", resource: Resource{"v1", "Pod", "dev+qa"}, mappings: []FieldMapping{
			{Resource: Resource{"v1", "ConfigMap", "dev"}},
			{Resource: Resource{"v1", "Service", "*"}},
			{Resource: Resource{"v1", "Namespace", ""}},
		}},
	}}
	for _, target := range []Resource{
		{"v1", "Pod", "dev+qa"}, {"v1", "Pod", "prod"}, {"v1", "Pod", "*"}, {"v1", "Pod", ""},
		{"v1", "ConfigMap", "dev"}, {"v1", "Service", "bad+scope"}, {"v1", "Namespace", "dev"}, {"v1", "Secret", "dev"},
	} {
		if m.SelectNamespaceWatch("work", target.Version, target.Kind, target.Namespace, WatchSelectors{Label: "a=b"}) == nil {
			t.Errorf("accepted %+v", target)
		}
	}
	for _, s := range []WatchSelectors{{}, {Label: "a in () )"}, {Field: "a=x,"}} {
		if m.SelectNamespaceWatch("work", "v1", "Pod", "dev", s) == nil {
			t.Errorf("accepted %+v", s)
		}
	}
	if len(m.controllers[0].namespaceSelectors) != 0 {
		t.Fatal("retained invalid namespace selectors")
	}
}
