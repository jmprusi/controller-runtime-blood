package main

import (
	"context"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestWatchSyncRegistration(t *testing.T) {
	m := Manager{Options: RunOptions{Watch: true, Cache: true}}
	if err := m.registerSample("a,v1,Pod,dev,message"); err != nil {
		t.Fatal(err)
	}
	if err := m.Owns("a", "v1", "ConfigMap"); err != nil {
		t.Fatal(err)
	}
	for _, period := range []time.Duration{0, -time.Second, time.Microsecond, 24*time.Hour + time.Millisecond} {
		if m.WatchSyncPeriod("a", "v1", "ConfigMap", period) == nil {
			t.Fatal("bad period", period)
		}
	}
	for _, spec := range []string{"a,v1,Pod,10", "a,v1,Secret,10", "b,v1,ConfigMap,10", "a,v1,ConfigMap,+2", "a,v1,ConfigMap,0", "a,v1,ConfigMap,1.5", "a,v1,ConfigMap,1,2"} {
		if m.selectWatchPeriods([]string{spec}) == nil {
			t.Fatal("bad spec", spec)
		}
	}
	m.Options.Cache = false
	if m.WatchSyncPeriod("a", "v1", "ConfigMap", time.Millisecond) == nil {
		t.Fatal("missing cache")
	}
	m.Options.Cache = true
	if err := m.WatchFilter("a", "v1", "ConfigMap", "update"); err != nil {
		t.Fatal(err)
	}
	if err := m.WatchSyncPeriod("a", "v1", "ConfigMap", 24*time.Hour); err != nil {
		t.Fatal(err)
	}
	if m.WatchSyncPeriod("a", "v1", "ConfigMap", time.Second) == nil {
		t.Fatal("duplicate period")
	}
	if got := m.controllers[0].watchFilters[dynamicResource.kindKey()]; got.syncPeriod != 24*time.Hour || !got.accepts(ObjectEvent{Kind: EventUpdated}) || got.accepts(ObjectEvent{Kind: EventAdded}) {
		t.Fatal("changing period changed predicate")
	}
}

func TestWatchSyncMappedReadOnly(t *testing.T) {
	seen, indexed := 0, 0
	root, obj := readerObject("root", "1", "null"), dynamicItem("side", "3")
	root.Labels[enabled] = "true"
	filter := &watchFilter{syncPeriod: time.Hour, custom: func(e ObjectEvent) bool {
		seen++
		if e.Kind != EventUpdated || e.Old != obj || e.New != obj {
			t.Fatalf("unexpected synthetic update %+v", e)
		}
		return true
	}}
	c := ownerChain{
		source:       source{Mirror: Mirror{binding: &Binding{resource: readerResource}, options: RunOptions{Watch: true, Cache: true, SyncPeriod: 3 * time.Hour}}},
		watchFilters: map[Resource]*watchFilter{dynamicResource.kindKey(): filter},
		stores:       []*IndexedStore{NewIndexedStore(readerResource), NewIndexedStore(dynamicResource)},
		mappings:     []FieldMapping{{Resource: dynamicResource, eventKeys: func(*Object) []string { indexed++; return []string{"key"} }, rootKeys: func(*Object) []string { return []string{"key"} }}},
	}
	if err := c.prepareMappings(); err != nil {
		t.Fatal(err)
	}
	for level, item := range []*Object{root, obj} {
		if err := c.stores[level].Put(item); err != nil {
			t.Fatal(err)
		}
	}
	c.mappingState[0].roots.Put(root)
	c.mappingState[0].events.Put(obj)
	q := &workQueue{resync: c.resyncPlan()}
	start := time.Now().Add(-65 * time.Minute)
	q.resync.start(start)
	if len(q.resync.clocks) != 2 || !q.resync.next.Equal(start.Add(time.Hour)) {
		t.Fatal("bad earliest deadline")
	}
	fire := func(ctx context.Context) {
		t.Helper()
		q.resync.start(start)
		if err := q.resync.tick(ctx, q, time.Now()); err != nil {
			t.Fatal(err)
		}
		if !q.resync.next.Equal(start.Add(2 * time.Hour)) {
			t.Fatal("lost cadence")
		}
	}
	c.expired = map[int]bool{1: true}
	fire(t.Context())
	c.expired = nil
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	fire(cancelled)
	if seen != 0 || q.hasReady() {
		t.Fatal("processed stale or cancelled update")
	}
	fire(t.Context())
	if seen != 1 || !q.hasReady() {
		t.Fatal("missing routed update")
	}
	s := q.popReady()
	if s.liveUID != root.UID || s.priority != -100 || q.defaultPriority != 0 {
		t.Fatal("wrong verification or priority")
	}
	s.running = true
	fire(t.Context())
	if s.dirty {
		t.Fatal("dirty followup from periodic revisit")
	}
	if err := q.complete(completion{key: s.key, result: reconcile.Result{RequeueAfter: time.Minute}}, time.Now()); err != nil {
		t.Fatal(err)
	}
	due := q.nextWake()
	fire(t.Context())
	if !s.verify || !q.nextWake().Equal(due) || q.hasReady() || indexed != 1 || c.stores[1].Get("side") != obj {
		t.Fatal("modified deadline, index or store")
	}
}

func TestWatchSyncHandlerScope(t *testing.T) {
	root, secondary := readerResource, dynamicResource
	root.Namespace, secondary.Namespace = "dev+prod", "dev+prod"
	m := Manager{Options: RunOptions{Watch: true, Cache: true}, ShareInformers: true}
	if err := m.Register("keys", root, Controller{Name: "keys", Request: readKey(0)}); err != nil {
		t.Fatal(err)
	}
	seen := 0
	if err := m.HandleRequests("keys", secondary, func(e ObjectEvent) []RequestKey {
		seen++
		key := RequestKey{Namespace: e.New.Namespace, Name: "absent"}
		return []RequestKey{key, key, {Namespace: "outside", Name: "absent"}}
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.WatchSyncPeriod("keys", "v1", "ConfigMap", time.Second); err != nil {
		t.Fatal(err)
	}
	if err := m.WatchFilter("keys", "v1", "ConfigMap", "update"); err != nil {
		t.Fatal(err)
	}
	entry := m.controllers[0]
	c := ownerChain{stores: []*IndexedStore{NewIndexedStore(root), NewIndexedStore(secondary)}, mappings: entry.mappings, watchFilters: entry.watchFilters}
	if err := c.prepareMappings(); err != nil {
		t.Fatal(err)
	}
	q := &workQueue{resync: c.resyncPlan()}
	for _, ns := range []string{"dev", "prod"} {
		obj := dynamicItem("row", "3")
		obj.Namespace = ns
		if err := c.change(q, 1, obj, false); err != nil {
			t.Fatal(err)
		}
	}
	if seen != 0 {
		t.Fatal("create should be filtered")
	}
	q.resync.start(time.Now().Add(-2 * time.Second))
	if err := q.resync.tick(t.Context(), q, time.Now()); err != nil {
		t.Fatal(err)
	}
	if seen != 2 || len(q.keys) != 2 || q.keys[RequestKey{Namespace: "dev", Name: "absent"}] == nil || q.keys[RequestKey{Namespace: "prod", Name: "absent"}] == nil {
		t.Fatal("wrong namespace or duplicate handling")
	}
}
