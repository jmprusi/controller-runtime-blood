package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestRequestCallbackDynamicReader(t *testing.T) {
	d, reader, root := dynamicFixture(t)
	wantErr := errors.New("failed after a cache read")
	var retained *CacheReader
	iteration := 0
	callback := func(ctx context.Context, req Request, api *OperatorClient, cache *CacheReader) (reconcile.Result, error) {
		iteration++
		if req.ObservedUID != root.UID || !req.MetadataOnly || req.Name != root.Name || req.Resource != readerResource {
			t.Fatalf("unexpected request %+v", req)
		}
		item, ready, err := cache.ReadObject(dynamicResource, "", "red", root)
		if err != nil || ready != (iteration == 2) {
			t.Fatalf("unexpected registration: %v %v", ready, err)
		}
		if ready {
			if item == nil || item.Name != "red" || cache.pins[dynamicResource] == nil {
				t.Fatal("request did not pin the synchronized feed")
			}
			retained = cache
			d.forget(0, root)
			if row, err := cache.Get(dynamicResource, "red"); err != nil || row == nil {
				t.Fatal("in-flight request lost its pin")
			}
			return reconcile.Result{}, wantErr
		}
		return reconcile.Result{}, nil
	}
	s := source{Mirror: Mirror{
		controllers: []Controller{{Request: callback}}, options: RunOptions{requestController: "requests"},
		binding: &Binding{resource: readerResource, operator: &OperatorClient{}, metadataOnly: true},
		reader:  reader.withDynamic(d, 0),
	}}
	key := client.ObjectKeyFromObject(root)
	// No network client is configured. The dispatcher must not fetch objects.
	if _, err := s.prepare(key, false, "old")(t.Context()); err != nil {
		t.Fatal(err)
	}
	requireTriggers(t, d, informerUpdate{items: []*Object{dynamicItem("red", "1")}}, reader.root)
	if _, err := s.prepare(key, true, "old")(t.Context()); !errors.Is(err, wantErr) {
		t.Fatal(err)
	}
	if retained == nil || len(retained.pins) != 0 || s.reader.root.uid != "" || d.sources[0] != nil {
		t.Fatal("request pin survived a failed callback or modified the shared reader")
	}
}

func TestRequestReaderScopeAndReplacements(t *testing.T) {
	for _, ns := range []string{"*", "prod+dev+dev-preview"} {
		t.Run(ns, func(t *testing.T) {
			reader, dev, prod := selectedReaderFixture(t)
			if ns == "*" {
				_, reader, dev, prod = wildcardReaderFixture(t)
			}
			d := newDynamicRegistry(t.Context(), []sourceKey{{resource: Resource{"v1", "Pod", ns}}}, &atomic.Int64{})
			reader = reader.withDynamic(d, 0)
			req := Request{Resource: readerResource, Name: dev.Name}
			current, bound := reader.forRequest(req)
			if current.ObservedUID != dev.UID || bound.root.name != "dev/same" {
				t.Fatalf("request not scoped: %+v", current)
			}
			production := Resource{"v1", "ConfigMap", "prod"}
			if _, err := bound.WatchObject(production, "cfg", prod); err == nil {
				t.Fatal("borrowed a sibling namespace")
			}
			cluster := Resource{Version: "v1", Kind: "Namespace"}
			d.options[0] = map[Resource]watchSource{cluster: {cluster: true, dynamic: true}}
			slotReady(t, false)(bound.WatchObject(cluster, "dev", dev))
			replacement := readerObject(dev.Name, "999", "null")
			replacement.Labels[enabled] = "true"
			store := reader.staticSource(readerResource)
			if err := store.change(replacement, false); err != nil {
				t.Fatal(err)
			}
			d.observe(0, replacement)
			if _, err := bound.WatchObject(dynamicResource, "cfg", replacement); err == nil {
				t.Fatal("borrowed a replacement UID")
			}
			slotReady(t, false)(bound.WatchObject(dynamicResource, "cfg", dev))
			if d.sources[0] != nil {
				t.Fatal("stale worker attached a new edge")
			}
			next, rebound := reader.forRequest(req)
			if next.ObservedUID != replacement.UID {
				t.Fatal("retry retained a stale UID")
			}
			slotReady(t, false)(rebound.WatchObject(dynamicResource, "cfg", replacement))
			if err := store.change(replacement, true); err != nil {
				t.Fatal(err)
			}
			d.forget(0, replacement)
			missing, unbound := reader.forRequest(next)
			if missing.ObservedUID != "" || unbound == nil {
				t.Fatal("deletion must keep the reader without a UID")
			}
			if _, err := unbound.WatchObject(dynamicResource, "cfg", replacement); err == nil || d.sources[0] != nil {
				t.Fatal("deleted key started a watch")
			}
		})
	}
}
