package main

import (
	"slices"
	"testing"
)

func TestMapRequests(t *testing.T) {
	manager := Manager{Options: RunOptions{Watch: true, Cache: true}, ShareInformers: true}
	root, sourceKind := readerResource, dynamicResource
	root.Namespace, sourceKind.Namespace = "dev+prod", "dev+prod"
	policy := Controller{Name: "keys", Request: readKey(0), Filter: func(ObjectEvent) bool { return false }}
	if err := manager.Register("keys", root, policy); err != nil {
		t.Fatal(err)
	}
	mapper := func(obj *Object) []RequestKey {
		key := RequestKey{Namespace: obj.Namespace, Name: obj.Labels["target"]}
		return []RequestKey{key, key, {Namespace: "prod", Name: "different"}, {Namespace: obj.Namespace, Name: "../bad"}, {Namespace: obj.Namespace, Name: ""}}
	}
	wrong := sourceKind
	wrong.Namespace = "dev"
	if manager.MapRequests("keys", wrong, mapper) == nil || manager.MapRequests("keys", sourceKind, nil) == nil || manager.MapRequests("keys", root, mapper) == nil {
		t.Fatal("accepted invalid direct source")
	}
	if err := manager.MapRequests("keys", sourceKind, mapper); err != nil {
		t.Fatal(err)
	}
	if manager.MapRequestField("keys", sourceKind, "spec.name") == nil {
		t.Fatal("overlapping source")
	}
	chain := ownerChain{
		source: source{
			Mirror: Mirror{binding: &Binding{resource: root}, controllers: []Controller{policy}, options: RunOptions{requestController: "keys"}},
			store:  map[RequestKey]*Object{},
		},
		stores:   []*IndexedStore{NewIndexedStore(root), NewIndexedStore(sourceKind)},
		mappings: manager.controllers[0].mappings,
	}
	if err := chain.prepareMappings(); err != nil {
		t.Fatal(err)
	}
	run := func(version, target string, want ...string) {
		t.Helper()
		q := &workQueue{}
		var rows []*Object
		if version != "" {
			obj := dynamicItem("event", version)
			obj.Namespace = "dev"
			obj.Labels = map[string]string{"target": target}
			rows = append(rows, obj)
		}
		if err := chain.replaceNamespace(q, 1, "dev", rows); err != nil {
			t.Fatal(err)
		}
		if len(q.ready) != len(want) {
			t.Fatalf("got %v, want %v", q.ready, want)
		}
		for i, state := range q.ready {
			k := state.key
			if k.Namespace != "dev" || k.Name != want[i] || q.keys[k].liveUID != "" {
				t.Fatalf("unexpected key %v", k)
			}
		}
	}
	run("1", "beta", "beta")
	run("1", "wrong")
	run("2", "beta", "beta")
	run("3", "alpha", "alpha", "beta")
	// A filtered primary updates the reader but never creates a reverse join.
	q := &workQueue{}
	observed := readerObject("alpha", "4", "null")
	observed.Namespace = "dev"
	if err := chain.change(q, 0, observed, false); err != nil || len(q.ready) != 0 {
		t.Fatalf("filtered root: %v %v", q.ready, err)
	}
	run("", "", "alpha")
}

func TestMapRequestField(t *testing.T) {
	m := Manager{}
	policy, _ := sampleController("message")
	if err := m.Register("annotation", readerResource, policy); err != nil {
		t.Fatal(err)
	}
	if m.MapRequestField("annotation", dynamicResource, "spec.roots") == nil {
		t.Fatal("accepted a non-keyed controller")
	}
	m = Manager{}
	if err := m.Register("keys", readerResource, Controller{Name: "keys", Request: readKey(0)}); err != nil {
		t.Fatal(err)
	}
	if err := m.MapRequestField("keys", dynamicResource, "spec.items[*].names"); err != nil {
		t.Fatal(err)
	}
	obj := dynamicItem("event", "version")
	obj.Raw = []byte(`{"spec":{"items":[{"names":["a","a","","b"]},{"names":"../../bad"}]}}`)
	q := &workQueue{}
	m.controllers[0].mappings[0].requests.enqueue(q, readerResource, nil, obj)
	want := []RequestKey{{Namespace: obj.Namespace, Name: "a"}, {Namespace: obj.Namespace, Name: "b"}}
	if !slices.EqualFunc(q.ready, want, func(s *keyState, k RequestKey) bool { return s.key == k }) {
		t.Fatal(q.ready)
	}
}
