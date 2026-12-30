package conformance

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestClientResolve(t *testing.T) {
	binary := clientBinary(t)
	const (
		args      = "resolve lab.example Person"
		version   = " --api-version=lab.example/v1"
		path      = "/apis/lab.example"
		preferred = "v2"
		first     = "v1beta1"
	)
	serve := func(a *reconcileAPI, endpoint string) request {
		a.t.Helper()
		return expectAccept(a.t, a.expect("GET", endpoint, nil), "application/json")
	}
	start := func(t *testing.T, flags string) *reconcileAPI {
		t.Helper()
		return startRuntime(t, binary, "client", args+flags, false)
	}
	match := func(a *reconcileAPI, v string) {
		a.t.Helper()
		a.discover(path+"/"+v, strings.Replace(groupDiscovery, personVersion, "lab.example/"+v, 1), "")
		a.finish(false)
		checkClientJSON(a.t, a.output, `{"apiVersion":"lab.example/`+v+`","kind":"Person","group":"lab.example","version":"`+v+`","resource":"people","namespaced":true}`)
	}
	gv := func(v string) object { return object{"version": v, "groupVersion": "lab.example/" + v} }
	group := func() object {
		return object{
			"apiVersion": "v1", "kind": "APIGroup", "name": "lab.example",
			"versions":         []object{gv(first), gv("v1"), gv(preferred)},
			"preferredVersion": gv(preferred),
		}
	}
	// A matching kind in a subresource alone cannot determine a root URL.
	miss := func(a *reconcileAPI, v string) {
		a.t.Helper()
		serve(a, path+"/"+v).ok(object{
			"apiVersion": "v1", "kind": "APIResourceList", "groupVersion": "lab.example/" + v,
			"resources": []object{{"name": "people/status", "kind": "Person", "namespaced": true}},
		})
	}
	for _, explicit := range []bool{false, true} {
		suffix, name := "", "core"
		if explicit {
			suffix = " --api-version=v1"
			name = "core-explicit"
		}
		t.Run(name, func(t *testing.T) {
			a := startRuntime(t, binary, "client", "resolve - Namespace"+suffix, false)
			a.discover("/api/v1", coreDiscovery, "")
			a.finish(false)
			checkClientJSON(t, a.output, `{"apiVersion":"v1","group":"","version":"v1","kind":"Namespace","resource":"namespaces","namespaced":false}`)
		})
	}
	t.Run("explicit", func(t *testing.T) {
		a := start(t, version)
		match(a, "v1")
	})
	for _, pref := range []string{"preferred", "omitted", "null", "empty"} {
		t.Run(pref, func(t *testing.T) {
			a := startRuntime(t, binary, "client", args, pref == "preferred")
			g, v := group(), first
			switch pref {
			case "preferred":
				v = preferred
			case "omitted":
				delete(g, "preferredVersion")
			case "null":
				g["preferredVersion"] = nil
			case "empty":
				g["preferredVersion"] = object{}
			}
			serve(a, path).ok(g)
			match(a, v)
		})
	}
	t.Run("advertised-order", func(t *testing.T) {
		a := start(t, "")
		serve(a, path).ok(group())
		miss(a, preferred)
		miss(a, first)
		match(a, "v1")
	})
	t.Run("missing-everywhere", func(t *testing.T) {
		a := start(t, "")
		serve(a, path).ok(group())
		for _, v := range []string{preferred, first, "v1"} {
			miss(a, v)
		}
		a.finish(true)
	})
	for _, step := range []string{"group", "preferred", "fallback"} {
		t.Run("status-"+step, func(t *testing.T) {
			a := start(t, " --status-json")
			target := path
			if step != "group" {
				serve(a, path).ok(group())
				target = path + "/" + preferred
			}
			if step == "fallback" {
				miss(a, preferred)
				target = path + "/" + first
			}
			bad := exchange{}.reject(403)
			serve(a, target).reply(bad)
			a.finish(true)
			expected, _ := json.Marshal(bad.response)
			checkClientJSON(t, a.output, string(expected))
		})
	}
	for name, change := range map[string]object{
		"group": {"name": "other.example"}, "kind": {"kind": "APIGroupList"}, "version": {"apiVersion": "v2"},
		"duplicate-version": {"versions": []object{gv(first), gv(preferred), gv(first)}},
		"missing-versions":  {"versions": nil}, "empty-versions": {"versions": []object{}},
		"inconsistent":           {"versions": []object{gv(preferred), {"version": "v1", "groupVersion": "other.example/v1"}}},
		"unadvertised":           {"preferredVersion": gv("v8")},
		"partial-preferred":      {"preferredVersion": object{"version": preferred}},
		"inconsistent-preferred": {"preferredVersion": object{"version": "v1", "groupVersion": "lab.example/v2"}},
		"unsafe-version":         {"versions": []object{gv(preferred), gv("../unexpected")}},
	} {
		t.Run("reject-group-"+name, func(t *testing.T) {
			g := group()
			for k, v := range change {
				g[k] = v
			}
			a := start(t, "")
			serve(a, path).ok(g)
			a.finish(true)
		})
	}
	for name, list := range map[string]string{
		"group-version": strings.Replace(groupDiscovery, personVersion, "other.example/v1", 1),
		"kind":          strings.Replace(groupDiscovery, "APIResourceList", "APIGroup", 1),
		"scope":         strings.ReplaceAll(groupDiscovery, `,"namespaced":true`, ""),
		"unsafe":        strings.ReplaceAll(groupDiscovery, `"people"`, `"people?x"`),
		"ambiguous":     strings.Replace(groupDiscovery, `"people/status"`, `"persons"`, 1),
	} {
		t.Run("reject-resources-"+name, func(t *testing.T) {
			a := start(t, "")
			serve(a, path).ok(group())
			a.discover(path+"/"+preferred, strings.Replace(list, personVersion, "lab.example/"+preferred, 1), "")
			a.finish(true)
		})
	}
	for name, invalid := range map[string]string{
		"invalid-group": "resolve bad/group Person", "invalid-kind": "resolve lab.example Person/delete",
		"empty-version": args + " --api-version=", "duplicate": args + version + version,
		"unqualified": args + " --api-version=v1", "group-mismatch": args + " --api-version=other.example/v1",
		"noncore": "resolve - Namespace" + version, "core-version": "resolve - Namespace --api-version=v2",
		"name": args + " --name=kai", "namespace": args + " --namespace=dev", "selector": args + " --label-selector=x=y",
		"subresource": args + " --subresource=status", "projection": args + " --metadata-only",
		"non-resolve": "list lab.example/v1 Person" + version,
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "client", invalid, false).finish(true) })
	}
}
