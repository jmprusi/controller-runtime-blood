package main

import (
	"context"
	"fmt"
	"slices"
	"testing"
)

func TestDynamicFanoutBusyController(t *testing.T) {
	d, r, root := dynamicFixture(t)
	requireDynamicWatch(t, r, root, "red", false)
	requireDynamicWatch(t, r.withDynamic(d, 1).forRoot(root), root, "red", false)
	for i := range 160 {
		obj := readerObject(fmt.Sprintf("root-%03d", i), "1", "null")
		obj.Labels[enabled] = "true"
		if err := r.sources[readerResource].change(obj, false); err != nil {
			t.Fatal(err)
		}
		requireDynamicWatch(t, r.forRoot(obj), obj, "red", false)
	}
	triggers, err := d.publish(0, 1, informerUpdate{})
	if err != nil || len(triggers) != 162 {
		t.Fatalf("snapshot: %d triggers, %v", len(triggers), err)
	}
	subs := []*subscription{{updates: make(chan informerUpdate, 1)}, {updates: make(chan informerUpdate, 1)}}
	// The first controller's entire channel is occupied by a static update.
	subs[0].updates <- informerUpdate{expired: true}
	for range 8 {
		if !d.fanout(t.Context(), subs, triggers) {
			t.Fatal("fanout stopped early")
		}
	}
	var batch [dynamicBatch]dynamicTrigger
	if len(subs[1].updates) != 1 || !(<-subs[1].updates).dynamic ||
		d.drain(1, subs[1].updates, true, &batch) != 1 || batch[0].id != 1 {
		t.Fatal("the slow controller blocked its peer")
	}
	if len(d.inboxes[0].order) != 161 || !(<-subs[0].updates).expired {
		t.Fatal("duplicate notifications accumulated or displaced the static event")
	}
	n := d.drain(0, subs[0].updates, false, &batch)
	if n != dynamicBatch {
		t.Fatalf("missed wake did not recover a bounded batch: %d", n)
	}
	got := slices.Clone(batch[:n])
	// A new change to a drained root must survive coalescing and enter
	// behind the remaining roots. Pending duplicates keep their FIFO place.
	d.fanout(t.Context(), subs, triggers[:n+1])
	for len(subs[0].updates) != 0 {
		if !(<-subs[0].updates).dynamic {
			t.Fatal("missing dynamic marker")
		}
		n := d.drain(0, subs[0].updates, true, &batch)
		got = append(got, batch[:n]...)
	}
	want := append(slices.Clone(triggers[:161]), triggers[:dynamicBatch]...)
	if !slices.Equal(got, want) {
		t.Fatalf("lost or reordered updates: %d deliveries, want %d", len(got), len(want))
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if d.fanout(ctx, subs, triggers) || len(subs[0].updates)+len(subs[1].updates) != 0 {
		t.Fatal("cancelled producer delivered notifications")
	}
}

func TestDynamicFanoutRebind(t *testing.T) {
	d, r, root := dynamicFixture(t)
	subs := []*subscription{{updates: make(chan informerUpdate, 1)}}
	requireDynamicWatch(t, r, root, "red", false)
	wakes, err := d.publish(0, 1, informerUpdate{})
	if err != nil || len(wakes) != 1 {
		t.Fatalf("snapshot: %v, %v", wakes, err)
	}
	for i := range 256 {
		d.fanout(t.Context(), subs, wakes)
		requireDynamicWatch(t, r, root, fmt.Sprintf("watch-%d", i), true)
		d.fanout(t.Context(), subs, wakes) // already in flight before rebind
		if len(d.inboxes[0].pending) != 0 || len(d.inboxes[0].order) > dynamicBatch {
			t.Fatal("stale revision retained after rebind")
		}
		wakes, err = d.publish(0, 1, informerUpdate{})
		if err != nil || len(wakes) != 1 {
			t.Fatalf("relist: %v, %v", wakes, err)
		}
	}
	d.fanout(t.Context(), subs, wakes)
	var batch [dynamicBatch]dynamicTrigger
	if len(subs[0].updates) != 1 || !(<-subs[0].updates).dynamic ||
		d.drain(0, subs[0].updates, true, &batch) != 1 || batch[0] != wakes[0] {
		t.Fatal("a stale marker hid the latest revision")
	}
	d.fanout(t.Context(), subs, wakes)
	d.forget(0, root)
	if d.drain(0, subs[0].updates, true, &batch) != 0 {
		t.Fatal("retired generation notified a deleted root")
	}
}
