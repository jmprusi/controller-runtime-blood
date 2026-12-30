package main

import (
	"slices"
	"testing"
)

func TestRolloutTemplate(t *testing.T) {
	raw := []byte(`{
	  "metadata":{"annotations":{"reload.lab.example/configmaps":"unrelated"}},
	  "spec":{"template":{
	    "metadata":{"annotations":{"reload.lab.example/configmaps":"observed"}},
	    "spec":{
	      "volumes":[{"configMap":{"name":"direct"}},{"projected":{"sources":[
	        {"configMap":{"name":"projected"}},{"secret":{"name":"excluded"}},{"configMap":{"name":false}}
	      ]}}],
	      "containers":[{"envFrom":[{"configMapRef":{"name":"env-from"}},{"secretRef":{"name":"excluded"}}],
	        "env":[{"valueFrom":{"configMapKeyRef":{"name":"env"}}},{"valueFrom":{"secretKeyRef":{"name":"excluded"}}}]}],
	      "initContainers":[{"envFrom":[{"configMapRef":{"name":"init-from"}},{"configMapRef":{"name":"direct"}}],
	        "env":[{"valueFrom":{"configMapKeyRef":{"name":"init"}}}]}],
	      "ephemeralContainers":[{"envFrom":[{"configMapRef":{"name":"excluded"}}]}]
	    }
	  }}
	}`)
	names, current, present, err := rolloutTemplate(raw)
	if err != nil || !present || current != "observed" || !slices.Equal(names, []string{"direct", "env", "env-from", "init", "init-from", "projected"}) {
		t.Fatalf("unexpected template result: %v %q %v %v", names, current, present, err)
	}
	names, _, present, err = rolloutTemplate([]byte(`{"metadata":{"annotations":{"reload.lab.example/configmaps":"unrelated"}}}`))
	if err != nil || present || len(names) != 0 {
		t.Fatalf("walked outside template: %v %v %v", names, present, err)
	}
}

func TestRolloutValue(t *testing.T) {
	got, err := rolloutValue([]string{"z", "a", "b"}, map[string]ObjectRevision{
		"z":     {UID: "uid-z", ResourceVersion: "44"},
		"b":     {UID: "uid-b", ResourceVersion: `opaque/"&`},
		"other": {UID: "hidden", ResourceVersion: "45"},
	})
	if err != nil || got != `{"a":null,"b":{"uid":"uid-b","resourceVersion":"opaque/\"&"},"z":{"uid":"uid-z","resourceVersion":"44"}}` {
		t.Fatalf("unexpected rollout annotation: %q, %v", got, err)
	}
}

func TestRolloutScopedRevisions(t *testing.T) {
	store, reader, dev, prod := wildcardReaderFixture(t)
	for _, item := range []*Object{dev, prod} {
		resource := Resource{Version: item.APIVersion, Kind: item.Kind, Namespace: item.Namespace}
		revisions, err := reader.Revisions(resource, []string{item.Name, "absent", item.Name})
		if err != nil || len(revisions) != 1 || revisions[item.Name].UID != string(item.UID) || revisions[item.Name].ResourceVersion != item.ResourceVersion {
			t.Fatalf("wrong revisions for %q: %v, %v", resource.Namespace, revisions, err)
		}
	}
	if _, err := reader.Revisions(store.resource, []string{"same"}); err == nil {
		t.Fatal("accepted ambiguous all-namespace revisions")
	}
	if _, err := reader.Revisions(dynamicResource, []string{"same"}); err == nil {
		t.Fatal("accepted unregistered resource")
	}
}

func TestRolloutPinnedRevisions(t *testing.T) {
	registry, reader, root := dynamicFixture(t)
	names := []string{"same", "absent"}
	set := WatchSet{Names: names}
	slotReady(t, false)(reader.WatchSet(dynamicResource, set, root))
	if _, err := reader.Revisions(dynamicResource, names); err == nil {
		t.Fatal("pending list reported confirmed misses")
	}
	slotTriggers(t, registry, informerUpdate{items: []*Object{dynamicItem("same", "3")}}, 0)
	slotReady(t, true)(reader.WatchSet(dynamicResource, set, root))
	registry.forget(0, root)
	got, err := reader.Revisions(dynamicResource, names)
	if err != nil || len(got) != 1 || got["same"].ResourceVersion != "3" {
		t.Fatalf("lost callback snapshot after retirement: %v, %v", got, err)
	}
	if _, err := reader.forRoot(root).Revisions(dynamicResource, names); err == nil {
		t.Fatal("pin leaked into a different callback")
	}
}
