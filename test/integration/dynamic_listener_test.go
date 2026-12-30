//go:build offline

package integration

import (
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/tools/cache"
)

// A dynamic dependency contributes a reference to an already-running
// informer. Client-go owns handler semantics, while our registry owns the
// decision to remove a handler when its controller's last dependency ends.
func TestDynamicListener(t *testing.T) {
	before := listenerList("1", listenerPod("a", "a", "1"))
	after := listenerList("8", listenerPod("b", "b", "7"))
	ctx, informer, source, stream := startListener(t, before, after)
	first, a := attachListener(t, ctx, informer, nil)
	second, b := attachListener(t, ctx, informer, nil)
	if !cache.WaitForCacheSync(ctx.Done(), first.HasSynced, second.HasSynced) {
		t.Fatal("late listener did not sync")
	}
	for _, q := range []<-chan cachedChange{a, b} {
		if got := listenerNext(t, ctx, q); got != (cachedChange{event: "ADDED", name: "a", current: "1", initial: true}) {
			t.Fatal(got)
		}
	}
	stream.Modify(listenerImage("a", "a", "2"))
	for _, q := range []<-chan cachedChange{a, b} {
		if got := listenerNext(t, ctx, q); got != (cachedChange{event: "MODIFIED", name: "a", previous: "1", current: "2"}) {
			t.Fatal(got)
		}
	}
	if err := informer.RemoveEventHandler(first); err != nil {
		t.Fatal(err)
	}
	stream.Add(listenerImage("b", "b", "3"))
	if got := listenerNext(t, ctx, b); got != (cachedChange{event: "ADDED", name: "b", current: "3"}) {
		t.Fatal(got)
	}
	if source.lists.Load() != 1 || source.watches.Load() != 1 {
		t.Fatal("attaching or removing a handler restarted the informer")
	}
	status := apierrors.NewResourceExpired("stale snapshot").ErrStatus
	stream.Error(&status)
	select {
	case stream = <-source.streams:
	case <-ctx.Done():
		t.Fatal("no restarted watch")
	}
	want := map[string]cachedChange{
		"a": {event: "DELETED", name: "a", previous: "2", tombstone: true},
		"b": {event: "MODIFIED", name: "b", previous: "3", current: "7"},
	}
	for len(want) != 0 {
		got := listenerNext(t, ctx, b)
		if expected, ok := want[got.name]; !ok || got != expected {
			t.Fatalf("relist got %+v, remaining %+v", got, want)
		}
		delete(want, got.name)
	}
	next, c := attachListener(t, ctx, informer, nil)
	if !cache.WaitForCacheSync(ctx.Done(), next.HasSynced) {
		t.Fatal("reattached listener did not sync")
	}
	if got := listenerNext(t, ctx, c); got != (cachedChange{event: "ADDED", name: "b", current: "7", initial: true}) {
		t.Fatal(got)
	}
	stream.Delete(listenerImage("b", "b", "9"))
	for _, q := range []<-chan cachedChange{b, c} {
		if got := listenerNext(t, ctx, q); got != (cachedChange{event: "DELETED", name: "b", previous: "9"}) {
			t.Fatal(got)
		}
	}
	if source.lists.Load() != 2 || source.watches.Load() != 2 {
		t.Fatal("registration caused extra LIST/WATCH")
	}
	for _, handle := range []cache.ResourceEventHandlerRegistration{first, second, next} {
		if err := informer.RemoveEventHandler(handle); err != nil {
			t.Fatal(err)
		}
	}
	// A replacement informer for the same resource is a different feed.
	// The old registrations must not follow it, even for the same key.
	ctx2, replacement, _, replacementWatch := startListener(t, listenerList("10"), listenerList("11"))
	_, current := attachListener(t, ctx2, replacement, nil)
	replacementWatch.Add(listenerImage("b", "new-uid", "11"))
	if got := listenerNext(t, ctx2, current); got != (cachedChange{event: "ADDED", name: "b", current: "11"}) {
		t.Fatal(got)
	}
	for _, q := range []<-chan cachedChange{a, b, c} {
		select {
		case got := <-q:
			t.Fatalf("removed listener saw %+v", got)
		default:
		}
	}
}
