package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/watch"
)

func dynamicConsistencyFixture(t *testing.T) (*dynamicRegistry, *CacheReader, *Object) {
	t.Helper()
	d, r, root := dynamicFixture(t)
	d.consistent = true
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	r.waitContext = ctx
	return d, r, root
}

// The Done hook signals only once the store has captured its read cut.
// Neither retirement nor the next event can race ahead of the registration.
func pendingDynamicRead(t *testing.T, r *CacheReader, read func(*CacheReader) error) (<-chan error, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(r.waitContext)
	t.Cleanup(cancel)
	waiting := &consistencyWaitContext{Context: ctx, waiting: make(chan struct{})}
	result := make(chan error, 1)
	go func() { result <- read(r.attempt(waiting)) }()
	select {
	case <-waiting.waiting:
	case err := <-result:
		t.Fatalf("read returned before progress: %v", err)
	case <-ctx.Done():
		t.Fatal("reader did not reach the barrier")
	}
	return result, cancel
}

func TestDynamicReadYourWritesScope(t *testing.T) {
	d, r, root := dynamicConsistencyFixture(t)
	before := dynamicItem("red", "7")
	untracked := func(r *CacheReader) {
		t.Helper()
		w, err := r.beginWrite(operationFor(before, "patch"), nil)
		if w != nil || err != nil {
			t.Fatalf("unexpected tracking: %+v %v", w, err)
		}
	}
	untracked(r)
	requireDynamicWatch(t, r, root, "red", false)
	untracked(r)
	requireTriggers(t, d, informerUpdate{items: []*Object{before}, version: "8"}, r.root)
	other := r.withDynamic(d, 1).forRoot(root)
	other.waitContext = r.waitContext
	untracked(other)
	foreign := r.withDynamic(d, 2).forRoot(root)
	foreign.waitContext = r.waitContext
	untracked(foreign)
	requireDynamicWatch(t, other, root, "blue", true)
	w := beginCacheWrite(t, r, before, "patch")
	next := dynamicItem("red", "12")
	unblocked, _ := pendingDynamicRead(t, other, func(v *CacheReader) error {
		_, err := v.List(dynamicResource, CacheQuery{})
		return err
	})
	// A real event may beat the write response, even for an unrelated key.
	requireTriggers(t, d, informerUpdate{event: watch.Event{Type: watch.Added, Object: dynamicItem("green", "13")}})
	finishCacheWrite(t, w, next)
	if err := <-unblocked; err != nil {
		t.Fatal(err)
	}
	if len(w.store.progress.pending) != 0 {
		t.Fatal("lost early progress")
	}
	w = beginCacheWrite(t, other, before, "patch")
	finishCacheWrite(t, w, dynamicItem("red", "20"))
	if obj, err := r.Get(dynamicResource, "other"); obj != nil || err != nil {
		t.Fatal("unrelated key blocked")
	}
	if obj, err := r.WithoutReadYourWrites().Get(dynamicResource, "red"); err != nil || obj.ResourceVersion != "7" {
		t.Fatal("bypass failed")
	}
	result, cancel := pendingDynamicRead(t, r, func(v *CacheReader) error {
		_, err := v.Revisions(dynamicResource, []string{"red"})
		return err
	})
	cancel()
	if !errors.Is(<-result, context.Canceled) {
		t.Fatal("reader did not cancel")
	}
	result, _ = pendingDynamicRead(t, r, func(v *CacheReader) error {
		_, err := v.CountMatches(dynamicResource, WatchSet{Names: []string{"red"}}, CacheQuery{})
		return err
	})
	requireTriggers(t, d, informerUpdate{expired: true})
	requireTriggers(t, d, informerUpdate{event: watch.Event{Type: watch.Deleted, Object: dynamicItem("red", "21")}})
	if w.store.progress.observed != 13 {
		t.Fatal("stale tombstone released a pending read")
	}
	requireTriggers(t, d, informerUpdate{items: []*Object{next}, version: "21"}, r.root, other.root)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestDynamicReadYourWritesRetirement(t *testing.T) {
	for _, active := range []bool{true, false} {
		t.Run(map[bool]string{true: "in-flight", false: "acknowledged"}[active], func(t *testing.T) {
			d, r, root := dynamicConsistencyFixture(t)
			requireDynamicWatch(t, r, root, "red", false)
			before := dynamicItem("red", "5")
			requireTriggers(t, d, informerUpdate{items: []*Object{before}, version: "6"}, r.root)
			requireDynamicWatch(t, r, root, "red", true)
			w := beginCacheWrite(t, r, before, "patch")
			if !active {
				finishCacheWrite(t, w, dynamicItem("red", "999"))
			}
			result, _ := pendingDynamicRead(t, r, func(v *CacheReader) error {
				_, err := v.Get(dynamicResource, "red")
				return err
			})
			d.forget(0, root)
			fresh := r.forRoot(root)
			requireDynamicWatch(t, fresh, root, "red", false)
			requireTriggers(t, d, informerUpdate{items: []*Object{dynamicItem("red", "7")}, version: "8"}, fresh.root)
			if active {
				finishCacheWrite(t, w, dynamicItem("red", "999"))
			}
			err := <-result
			var api *APIError
			if !errors.As(err, &api) || !retryable(err) || api.Reason != "DynamicFeedRetired" {
				t.Fatalf("old wait not fenced: %v", err)
			}
			if got, err := fresh.Get(dynamicResource, "red"); err != nil || got.ResourceVersion != "7" {
				t.Fatal("old response leaked into successor")
			}
			if got, err := r.WithoutReadYourWrites().Get(dynamicResource, "red"); err != nil || got.ResourceVersion != "5" {
				t.Fatal("detached pin lost")
			}
		})
	}
}

func TestDynamicReadYourWritesEarlyDelete(t *testing.T) {
	d, r, root := dynamicConsistencyFixture(t)
	requireDynamicWatch(t, r, root, "red", false)
	requireTriggers(t, d, informerUpdate{version: "4"}, r.root)
	obj := dynamicItem("red", "5")
	w := beginCacheWrite(t, r, obj, "delete")
	requireTriggers(t, d, informerUpdate{event: watch.Event{Type: watch.Deleted, Object: obj}})
	if err := w.finish(nil, nil); err != nil {
		t.Fatal(err)
	}
	if got, err := r.Get(dynamicResource, "red"); err != nil || got != nil {
		t.Fatalf("unseen tombstone did not clear deletion: %v", err)
	}
}

func TestDynamicReadYourWritesSelectorsAndProjection(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options watchSource
		want    bool
	}{
		{"label", watchSource{selectors: WatchSelectors{Label: "app=dev"}}, false},
		{"field", watchSource{selectors: WatchSelectors{Field: "metadata.name=a"}}, false},
		{"metadata", watchSource{metadataOnly: true}, true},
		{"stripped", watchSource{stripManagedFields: true}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, r, root := dynamicConsistencyFixture(t)
			d.options[0] = map[Resource]watchSource{dynamicResource.kindKey(): tc.options}
			requireDynamicWatch(t, r, root, "red", false)
			requireTriggers(t, d, informerUpdate{version: "4"}, r.root)
			op := operationFor(dynamicItem("red", "5"), "patch")
			op.status = true
			w, err := r.beginWrite(op, nil)
			if err != nil || (w != nil) != tc.want {
				t.Fatalf("tracking unexpected for source: %v %v", w, err)
			}
			if w != nil {
				if err := w.finish(nil, context.Canceled); !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			}
			op.dryRun = true
			if w, err := r.beginWrite(op, nil); err != nil || w != nil {
				t.Fatalf("tracked dry-run: %v %v", w, err)
			}
		})
	}
}
