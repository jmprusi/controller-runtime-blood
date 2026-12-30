package main

import (
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestFieldIndex(t *testing.T) {
	extract, err := fieldKeys("spec.group_ids")
	if err != nil {
		t.Fatal(err)
	}
	f := NewFieldIndex(extract)
	row := func(name, raw string) *Object {
		return &Object{ObjectMeta: metav1.ObjectMeta{Name: name}, Raw: []byte(raw)}
	}
	f.Put(row("z", `{"spec":{"group_ids":["blue","red","red","",null,true,7,{},[]]}}`))
	f.Put(row("a", `{"spec":{"group_ids":"red"}}`))
	if got := f.Lookup("red"); !slices.Equal(got, []string{"a", "z"}) || len(f.Lookup("")) != 0 {
		t.Fatalf("invalid matching set %v", got)
	}
	f.Put(row("z", `{"spec":{"group_ids":["blue"]}}`))
	f.Put(row("a", `{"spec":null}`))
	if len(f.Lookup("red")) != 0 || !slices.Equal(f.Lookup("blue"), []string{"z"}) {
		t.Fatal("stale memberships")
	}
	f.Delete("z")
	if len(f.byName) != 0 || len(f.byKey) != 0 {
		t.Fatal("empty buckets retained")
	}
	for _, field := range []string{"", ".spec", "spec.", "a..b", "a/b", "spec[0]", "a b"} {
		if _, err := fieldKeys(field); err == nil {
			t.Errorf("accepted %q", field)
		}
	}
}

func TestMappingCallbacks(t *testing.T) {
	root := Resource{Version: "lab.example/v1", Kind: "Person", Namespace: "dev"}
	secondary := Resource{Version: "v1", Kind: "ConfigMap", Namespace: "dev"}
	policy, err := sampleController("message")
	if err != nil {
		t.Fatal(err)
	}
	manager := Manager{Options: RunOptions{Watch: true, Cache: true}}
	if err := manager.Register("people", root, policy); err != nil {
		t.Fatal(err)
	}
	// The callbacks need not be JSON paths. Normalize labels on one
	// side and use a derived name on the other side.
	groups := func(o *Object) []string { return strings.Split(strings.ToLower(o.Labels["groups"]), ",") }
	keys := func(o *Object) []string { return []string{strings.TrimPrefix(o.Name, "cfg-")} }
	if err := manager.Map("people", "v1", "ConfigMap", keys, groups); err != nil {
		t.Fatal(err)
	}
	chain := ownerChain{source: source{namespace: "dev", store: map[client.ObjectKey]*Object{}},
		stores: []*IndexedStore{NewIndexedStore(root), NewIndexedStore(secondary)}, mappings: manager.controllers[0].mappings}
	if err := chain.prepareMappings(); err != nil {
		t.Fatal(err)
	}
	obj := func(res Resource, name, version, group string) *Object {
		return &Object{TypeMeta: metav1.TypeMeta{APIVersion: res.Version, Kind: res.Kind},
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "dev", UID: types.UID(name + "-uid"), ResourceVersion: version, Labels: map[string]string{enabled: "true", "groups": group}}}
	}
	run := func(level int, row *Object, del bool, want ...string) {
		t.Helper()
		q := &workQueue{}
		if err := chain.change(q, level, row, del); err != nil {
			t.Fatal(err)
		}
		if len(q.ready) != len(want) {
			t.Fatalf("got %v, want %v", q.ready, want)
		}
		for i, name := range want {
			k := q.ready[i].key
			if k.Name != name || q.keys[k].liveUID != types.UID(name+"-uid") {
				t.Fatalf("invalid mapped lookup %v", k)
			}
		}
	}
	run(1, obj(secondary, "cfg-red", "1", ""), false)
	run(0, obj(root, "a", "2", "RED,Blue"), false, "a")
	run(0, obj(root, "b", "3", "red"), false, "b")
	run(0, obj(root, "b", "4", "RED"), false)
	run(1, obj(secondary, "cfg-red", "5", ""), false, "a", "b")
	run(0, obj(root, "a", "6", "Blue"), false)
	run(1, obj(secondary, "cfg-red", "7", ""), true, "b")
	run(0, obj(root, "c", "8", "Red"), false)
}
