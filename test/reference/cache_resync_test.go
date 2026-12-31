package main

import (
	"fmt"
	"maps"
	"testing"
	"testing/synctest"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestCacheSyncPolicyInheritance(t *testing.T) {
	key := readerResource.kindKey()
	dev := readerResource
	prod := Resource{"v1", "Pod", "prod"}
	cluster := Resource{"v1", "Namespace", ""}
	global, kind, specific, disabled := time.Hour, 2*time.Hour, 3*time.Hour, time.Duration(0)
	p := CacheSyncPolicy{Namespaces: map[string]time.Duration{"*": time.Minute, "dev": time.Second}, ByKind: map[Resource]KindSyncPolicy{}}
	if got := p.periodFor(cluster); got != 10*time.Hour {
		t.Fatalf("cluster used a namespace clock or missed default: %v", got)
	}
	p.Period = &global
	p.ByKind[cluster] = KindSyncPolicy{Period: &disabled}
	if p.periodFor(cluster) != 0 {
		t.Fatal("cluster opt-out ignored")
	}
	for _, tc := range []struct {
		name      string
		rule      KindSyncPolicy
		dev, prod time.Duration
	}{
		{"nil-map", KindSyncPolicy{Period: &kind}, time.Second, time.Minute},
		{"empty-map", KindSyncPolicy{Namespaces: map[string]*time.Duration{}}, global, global},
		{"inherited-kind", KindSyncPolicy{Period: &kind, Namespaces: map[string]*time.Duration{"dev": nil}}, kind, kind},
		{"exact-only", KindSyncPolicy{Namespaces: map[string]*time.Duration{"dev": nil, "prod": nil}}, time.Second, global},
		{"wildcard-only", KindSyncPolicy{Namespaces: map[string]*time.Duration{"*": nil}}, time.Minute, time.Minute},
		{"zero-and-override", KindSyncPolicy{Period: &kind, Namespaces: map[string]*time.Duration{"dev": &disabled, "*": &specific}}, 0, specific},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p.ByKind[key] = tc.rule
			if d, r := p.periodFor(dev), p.periodFor(prod); d != tc.dev || r != tc.prod {
				t.Fatalf("got dev=%v prod=%v, want %v %v", d, r, tc.dev, tc.prod)
			}
		})
	}
}

func TestCacheSyncPolicyJitter(t *testing.T) {
	selected, all := readerResource, readerResource
	selected.Namespace, all.Namespace = "dev+prod", "*"
	m := Manager{Options: RunOptions{Watch: true, Cache: true}, controllers: []registration{
		{resource: readerResource}, {resource: selected}, {resource: all}, {resource: readerResource},
	}}
	if periods, err := m.resolveCachePeriods(nil); err != nil || periods != nil {
		t.Fatal("default allocated clocks", periods, err)
	}
	global := 10 * time.Second
	m.CacheSync = &CacheSyncPolicy{Period: &global, Namespaces: map[string]time.Duration{"dev": global, "prod": time.Millisecond, "disabled": 0}}
	for _, upper := range []bool{false, true} {
		draws := 0
		periods, err := m.resolveCachePeriods(func(n int64) int64 {
			draws++
			if upper {
				return n - 1
			}
			return 0
		})
		if err != nil || draws != 3 {
			t.Fatalf("want one draw per active scope: %v %d", err, draws)
		}
		want := 9 * time.Second
		if upper {
			want = 11*time.Second - time.Nanosecond
		}
		if periods[readerResource]["dev"] != want || periods[selected]["dev"] != want || periods[all]["dev"] != want || periods[all]["*"] != want || periods[selected]["prod"] != time.Second {
			t.Fatal("unstable, unbounded or unfloored sample", periods)
		}
		if _, ok := periods[all]["disabled"]; !ok {
			t.Fatal("disabled partition leaked into wildcard timer")
		}
	}
}

func TestCacheSyncPolicyClockSelection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		root := readerResource
		root.Namespace = "*"
		seen := map[string]int{}
		c := ownerChain{
			source: source{
				store: map[client.ObjectKey]*Object{},
				Mirror: Mirror{binding: &Binding{resource: root}, options: RunOptions{Watch: true, Cache: true, cachePeriods: cachePeriods{
					root: {"dev": 0, "test": 3 * time.Second, "*": time.Second},
				}}},
			},
			stores: []*IndexedStore{NewIndexedStore(root)},
		}
		if !c.schedules() {
			t.Fatal("private cache missed inherited timer")
		}
		c.controllers = []Controller{{Filter: func(e ObjectEvent) bool {
			if e.Kind != EventUpdated || e.New != e.Old {
				t.Fatal("not a synthetic update")
			}
			seen[e.New.Namespace]++
			return false
		}}}
		for _, ns := range []string{"dev", "test", "prod"} {
			obj := readerObject("same", "1", "null")
			obj.Namespace = ns
			obj.Labels[enabled] = "true"
			c.store[client.ObjectKeyFromObject(obj)] = obj
		}
		q := &workQueue{resync: c.resyncPlan()}
		if !q.resync.next.IsZero() {
			t.Fatal("timer began before activation")
		}
		start := time.Now()
		q.resync.start(start)
		fire := func(d time.Duration) {
			t.Helper()
			time.Sleep(d)
			if err := q.resync.tick(t.Context(), q, time.Now()); err != nil {
				t.Fatal(err)
			}
		}
		fire(time.Second)
		if !maps.Equal(seen, map[string]int{"prod": 1}) {
			t.Fatal(seen)
		}
		c.expired = map[int]bool{1: true}
		fire(time.Second)
		c.expired = nil
		fire(time.Second)
		if !maps.Equal(seen, map[string]int{"prod": 2, "test": 1}) || q.hasReady() {
			t.Fatal(seen)
		}
		fire(4 * time.Second)
		if !maps.Equal(seen, map[string]int{"prod": 3, "test": 2}) || !q.resync.next.Equal(start.Add(8*time.Second)) {
			t.Fatal("missing or duplicated tick", seen, q.resync.next)
		}
	})
}

func TestCacheSyncPolicySecondary(t *testing.T) {
	root, secondary := readerResource, dynamicResource
	root.Namespace, secondary.Namespace = "*", "*"
	m := Manager{Options: RunOptions{Watch: true, Cache: true}, ShareInformers: true}
	if err := m.Register("keys", root, Controller{Name: "keys", Request: readKey(0)}); err != nil {
		t.Fatal(err)
	}
	if err := m.HandleRequests("keys", secondary, func(e ObjectEvent) []RequestKey {
		return []RequestKey{{Namespace: e.New.Namespace, Name: "mapped"}}
	}); err != nil {
		t.Fatal(err)
	}
	for _, spec := range []string{"0", "v1,ConfigMap,dev,1"} {
		if err := m.cachePeriodFlag(spec); err != nil {
			t.Fatal(err)
		}
	}
	periods, err := m.resolveCachePeriods(nil)
	if err != nil {
		t.Fatal(err)
	}
	c := ownerChain{source: source{Mirror: Mirror{options: RunOptions{cachePeriods: periods}}}, stores: []*IndexedStore{NewIndexedStore(root), NewIndexedStore(secondary)}, mappings: m.controllers[0].mappings}
	if err := c.prepareMappings(); err != nil {
		t.Fatal(err)
	}
	for _, ns := range []string{"dev", "prod"} {
		obj := dynamicItem("row", "3")
		obj.Namespace = ns
		if err := c.stores[1].Put(obj); err != nil {
			t.Fatal(err)
		}
	}
	q := &workQueue{resync: c.resyncPlan()}
	if len(q.resync.clocks) != 1 {
		t.Fatal("unexpected root timer")
	}
	q.resync.start(time.Now().Add(-time.Second))
	if err := q.resync.tick(t.Context(), q, time.Now()); err != nil {
		t.Fatal(err)
	}
	if len(q.keys) != 1 || q.keys[RequestKey{Namespace: "dev", Name: "mapped"}] == nil {
		t.Fatal("secondary without filter", q.keys)
	}
	c.options.SyncPeriod = 3 * time.Millisecond
	c.watchFilters = map[Resource]*watchFilter{secondary.kindKey(): {syncPeriod: 7 * time.Millisecond}}
	explicit := c.resyncPlan()
	if len(explicit.clocks) != 2 || explicit.clocks[0].period != 7*time.Millisecond || explicit.clocks[1].period != 3*time.Millisecond {
		t.Fatal("registration timers must override all inherited policy")
	}
}

func TestCacheSyncPolicyValidation(t *testing.T) {
	m := Manager{Options: RunOptions{Watch: true, Cache: true}, controllers: []registration{{resource: readerResource}}}
	for _, spec := range []string{"", "-1", "+1", "86400001", ",1", "BAD,1", "v1,Pod,,1", "v1,Pod,inherit", "dev,inherit", "v1,Pod,dev,1,2"} {
		if m.cachePeriodFlag(spec) == nil {
			t.Fatal("accepted", spec)
		}
	}
	for _, spec := range []string{"0", "dev,0", "v1,Pod,0", "v1,Pod,dev,inherit"} {
		if m.cachePeriodFlag(spec) != nil || m.cachePeriodFlag(spec) == nil {
			t.Fatal("duplicate check", spec)
		}
	}
	periods, err := m.resolveCachePeriods(nil)
	if err != nil || periods[readerResource] != nil {
		t.Fatal("all-disabled plan", periods, err)
	}
	for i := 1; i < maxSyncNamespaces; i++ {
		if err := m.cachePeriodFlag(fmt.Sprintf("ns%d,1", i)); err != nil {
			t.Fatal(err)
		}
	}
	if m.cachePeriodFlag("extra,1") == nil {
		t.Fatal("namespace limit")
	}
	subMS := time.Microsecond
	for _, p := range []CacheSyncPolicy{
		{Period: &subMS},
		{ByKind: map[Resource]KindSyncPolicy{readerResource: {}}},
		{ByKind: map[Resource]KindSyncPolicy{dynamicResource.kindKey(): {}}},
		{ByKind: map[Resource]KindSyncPolicy{readerResource.kindKey(): {Namespaces: map[string]*time.Duration{"dev": &subMS}}}},
	} {
		m.CacheSync = &p
		if _, err := m.resolveCachePeriods(nil); err == nil {
			t.Fatal("accepted invalid policy", p)
		}
	}
	cluster := Resource{"v1", "Namespace", ""}
	m.controllers = []registration{{resource: cluster}}
	m.CacheSync = &CacheSyncPolicy{ByKind: map[Resource]KindSyncPolicy{cluster: {Namespaces: map[string]*time.Duration{}}}}
	if _, err := m.resolveCachePeriods(nil); err == nil {
		t.Fatal("cluster accepted explicit namespace map")
	}
}
