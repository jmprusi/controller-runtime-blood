package main

import (
	"fmt"
	"strings"
	"testing"
)

func slotReady(t *testing.T, want bool) func(bool, error) {
	t.Helper()
	return func(got bool, err error) {
		t.Helper()
		if err != nil || got != want {
			t.Fatalf("watch readiness=%v error=%v want %v", got, err, want)
		}
	}
}

func slotTriggers(t *testing.T, d *dynamicRegistry, update informerUpdate, ids ...int) []dynamicTrigger {
	t.Helper()
	triggers, err := d.publish(0, d.sources[0].request.generation, update)
	if err != nil || len(triggers) != len(ids) {
		t.Fatalf("got %d notifications, want %v: %v", len(triggers), ids, err)
	}
	for i, trigger := range triggers {
		if trigger.id != ids[i] || !d.valid(trigger) {
			t.Fatalf("invalid notification %+v", trigger)
		}
	}
	return triggers
}

func TestDynamicSlotsOverlapAndPrune(t *testing.T) {
	d, r, root := dynamicFixture(t)
	peer := r.withDynamic(d, 1).forRoot(root)
	pending, ready := slotReady(t, false), slotReady(t, true)
	pending(r.WatchObject(dynamicResource, "red", root))
	pending(r.WatchObjectSlot(dynamicResource, "left", "red", root))
	pending(r.WatchFieldSlot(dynamicResource, "right", "spec.groups", []string{"east", "west"}, root))
	pending(peer.WatchObjectSlot(dynamicResource, "left", "peer", root))
	if len(d.requests) != 1 || d.pending.Load() != 1 {
		t.Fatal("duplicate producer or readiness increment")
	}
	snapshot := slotTriggers(t, d, informerUpdate{}, 0, 1)
	overlap := slotTriggers(t, d, setEvent(watchSetItem("red", "1", `"west"`, "outer")), 0)
	for range 10 {
		ready(r.WatchSetSlot(dynamicResource, "right", WatchSet{Fields: map[string][]string{"spec.groups": {"west", "", "east", "west"}}}, root))
	}
	if !d.valid(snapshot[0]) || !d.valid(overlap[0]) {
		t.Fatal("equivalent registrations invalidated pending work")
	}
	for _, slot := range []string{"", "NO", "bad.slot", "bad/path", "-", strings.Repeat("x", 64)} {
		if _, err := r.UnwatchSlot(dynamicResource, slot, root); err == nil {
			t.Fatalf("accepted slot %q", slot)
		}
	}
	ready(r.UnwatchSlot(dynamicResource, "missing", root))
	ready(r.WatchObject(dynamicResource, "", root))
	ready(r.UnwatchSlot(dynamicResource, "left", root))
	if !d.valid(overlap[0]) {
		t.Fatal("surviving field slot lost the shared event")
	}
	ready(r.WatchObjectSlot(dynamicResource, "right", "blue", root))
	if d.valid(overlap[0]) || d.valid(snapshot[0]) || !d.valid(snapshot[1]) {
		t.Fatal("rebind leaked into another controller or older slot")
	}
	slotTriggers(t, d, setEvent(watchSetItem("red", "2", `"west"`, "outer")))
	slotTriggers(t, d, setEvent(dynamicItem("blue", "1")), 0)
	slotTriggers(t, d, setEvent(dynamicItem("peer", "1")), 1)
	ready(r.WatchObjectSlot(dynamicResource, "left", "another", root))
	stale := *root
	stale.UID = "earlier"
	d.forget(0, &stale)
	slotTriggers(t, d, informerUpdate{}, 0, 1)
	d.observe(0, &stale)
	slotTriggers(t, d, informerUpdate{}, 1)
	if len(d.sources[0].byMatch) != 1 {
		t.Fatal("root replacement retained reverse edges")
	}
	ready(peer.UnwatchSlot(dynamicResource, "left", root))
	if d.sources[0] != nil || d.pending.Load() != 0 {
		t.Fatal("source outlived its final slot")
	}
}

func TestDynamicSlotFanoutIndependentRevisions(t *testing.T) {
	d, r, root := dynamicFixture(t)
	pending, ready := slotReady(t, false), slotReady(t, true)
	pending(r.WatchObjectSlot(dynamicResource, "first", "a", root))
	pending(r.WatchObjectSlot(dynamicResource, "second", "b", root))
	slotTriggers(t, d, informerUpdate{}, 0)
	a := slotTriggers(t, d, setEvent(dynamicItem("a", "1")), 0)
	b := slotTriggers(t, d, setEvent(dynamicItem("b", "1")), 0)
	subs := []*subscription{{updates: make(chan informerUpdate, 1)}}
	for range 8 {
		d.fanout(t.Context(), subs, a)
		d.fanout(t.Context(), subs, b)
	}
	if len(d.inboxes[0].pending) != 1 || len(d.inboxes[0].order) != 1 {
		t.Fatal("slot events were not coalesced by root")
	}
	ready(r.WatchObjectSlot(dynamicResource, "first", "new", root))
	ready(r.WatchObjectSlot(dynamicResource, "first", "a", root))
	if d.valid(a[0]) || !d.valid(b[0]) {
		t.Fatal("slot revision crossed a rebind")
	}
	d.fanout(t.Context(), subs, a)
	var batch [dynamicBatch]dynamicTrigger
	if !(<-subs[0].updates).dynamic || d.drain(0, subs[0].updates, true, &batch) != 1 || !d.valid(batch[0]) {
		t.Fatal("sibling notification lost")
	}
	d.fanout(t.Context(), subs, b)
	ready(r.UnwatchSlot(dynamicResource, "second", root))
	if len(d.inboxes[0].pending) != 0 {
		t.Fatal("detached slot kept stale work")
	}
	ready(r.WatchFieldSlot(dynamicResource, "third", "spec.zone", []string{"west"}, root))
	ready(r.WatchSetSlot(dynamicResource, "fourth", WatchSet{Names: []string{"a"}}, root))
	changed := slotTriggers(t, d, setEvent(watchSetItem("a", "2", "null", "west")), 0)
	d.fanout(t.Context(), subs, changed)
	d.forget(0, root)
	if d.sources[0] != nil || d.drain(0, subs[0].updates, true, &batch) != 0 {
		t.Fatal("deletion did not prune every slot")
	}
}

func TestDynamicSlotIsolationByResourceAndPins(t *testing.T) {
	d, r, root := dynamicFixture(t)
	other := Resource{"v1", "Secret", "dev"}
	pending, ready := slotReady(t, false), slotReady(t, true)
	pending(r.WatchObjectSlot(dynamicResource, "one", "a", root))
	pending(r.WatchObjectSlot(other, "one", "b", root))
	pending(r.WatchObjectSlot(dynamicResource, "two", "b", root))
	slotTriggers(t, d, informerUpdate{items: []*Object{dynamicItem("a", "1")}}, 0)
	ready(r.WatchObjectSlot(dynamicResource, "two", "b", root))
	ready(r.UnwatchSlot(dynamicResource, "one", root))
	if r.pins[dynamicResource] == nil || !d.current(1, 2) {
		t.Fatal("clearing a sibling removed a callback pin or unrelated resource")
	}
	disabled := *root
	disabled.Labels = nil
	d.observe(0, &disabled)
	if d.current(0, 1) || d.current(1, 2) || d.pending.Load() != 0 {
		t.Fatal("ineligible root retained slots")
	}
	if item, err := r.Get(dynamicResource, "a"); err != nil || item == nil {
		t.Fatal("worker lost its pin after concurrent root removal")
	}
}

func BenchmarkDynamicSlotLookup(b *testing.B) {
	for _, size := range []int{1, 10000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			d := dynamicRegistry{inboxes: make([]dynamicInbox, 1)}
			s := dynamicSource{request: dynamicRequest{generation: 1}, byRoot: map[dynamicRoot]dependency{}, byMatch: map[dynamicMatch]map[dynamicEdge]struct{}{}, requested: map[int]bool{}}
			for i := range size {
				root := dynamicRoot{name: fmt.Sprint(i)}
				d.setSlot(&s, root, "uid", "left", []dynamicMatch{{value: root.name}})
				d.setSlot(&s, root, "uid", "right", []dynamicMatch{{path: "spec.owner", value: root.name}})
			}
			b.ReportAllocs()
			for b.Loop() {
				if len(s.affected("missing", nil)) != 0 || len(s.affected("0", nil)) != 1 {
					b.Fatal("wrong matches")
				}
			}
		})
	}
}
