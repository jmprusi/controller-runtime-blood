package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

func consistencyFixture(t *testing.T, items ...*Object) (*readerStore, *CacheReader) {
	t.Helper()
	store, reader := readerFixture(t, items...)
	store.progress = &cacheProgress{}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	reader.waitContext = ctx
	return store, reader
}

func beginCacheWrite(t *testing.T, reader *CacheReader, row *Object, verb string) *cacheWrite {
	t.Helper()
	op := operationFor(row, verb)
	if verb == "delete" {
		op.deleteOptions = &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &row.UID, ResourceVersion: &row.ResourceVersion}}
	}
	w, err := reader.beginWrite(op, nil)
	if err != nil || w == nil {
		t.Fatalf("begin %s: %v", verb, err)
	}
	return w
}

func finishCacheWrite(t *testing.T, w *cacheWrite, row *Object) {
	t.Helper()
	body, err := json.Marshal(row)
	if err != nil {
		t.Fatal(err)
	}
	if err = w.finish(body, nil); err != nil {
		t.Fatal(err)
	}
}

// Signal after the reader has captured the in-flight write set. No wall
// sleep is needed to put the next write on the far side of the barrier.
type consistencyWaitContext struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func (c *consistencyWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestReadYourWritesSnapshotAndCallbackCancellation(t *testing.T) {
	a := readerObject("a", "7", "null")
	s, r := consistencyFixture(t, a)
	before := beginCacheWrite(t, r, a, "patch")
	waiting := &consistencyWaitContext{Context: r.waitContext, waiting: make(chan struct{})}
	finished := make(chan error, 1)
	go func() { _, err := r.attempt(waiting).List(readerResource, CacheQuery{}); finished <- err }()
	select {
	case <-waiting.waiting:
	case <-r.waitContext.Done():
		t.Fatal("reader did not reach the barrier")
	}
	later := beginCacheWrite(t, r, a, "patch")
	// Earlier acknowledgements can arrive last. Neither a stale response
	// nor a more recent, unrelated writer changes an existing read.
	newer := readerObject("a", "11", "null")
	finishCacheWrite(t, later, newer)
	finishCacheWrite(t, before, readerObject("a", "8", "null"))
	if got := s.progress.pending["a"]; got != 11 {
		t.Fatalf("regressed minimum to %d", got)
	}
	if err := s.change(readerObject("a", "8", "null"), false); err != nil {
		t.Fatal(err)
	}
	if err := <-finished; err != nil {
		t.Fatalf("read waited for a future write: %v", err)
	}
	if _, err := r.Get(readerResource, "other"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Revisions(readerResource, []string{"other"}); err != nil {
		t.Fatal(err)
	}
	if old, err := r.WithoutReadYourWrites().Get(readerResource, "a"); err != nil || old.ResourceVersion != "8" {
		t.Fatalf("bypass: %v %v", old, err)
	}
	for _, read := range []func(*CacheReader) error{
		func(r *CacheReader) error { _, err := r.Get(readerResource, "a"); return err },
		func(r *CacheReader) error { _, err := r.Revisions(readerResource, []string{"a"}); return err },
		func(r *CacheReader) error {
			_, err := r.CountMatches(readerResource, WatchSet{}, CacheQuery{})
			return err
		},
	} {
		ctx, cancel := context.WithTimeout(r.waitContext, 10*time.Millisecond)
		err := read(r.attempt(ctx))
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected callback timeout, got %v", err)
		}
	}
	if err := s.change(newer, false); err != nil {
		t.Fatal(err)
	}
	if got, err := r.Get(readerResource, "a"); err != nil || got.ResourceVersion != "11" {
		t.Fatalf("after observation: %v %v", got, err)
	}
}

func TestReadYourWritesDeleteObservation(t *testing.T) {
	for _, test := range []string{"delayed-add", "before-ack", "replaced", "relist", "failed", "terminating", "deleted-object"} {
		t.Run(test, func(t *testing.T) {
			s, r := consistencyFixture(t)
			obj := readerObject("a", "7", "null")
			w := beginCacheWrite(t, r, obj, "delete")
			tombstone := obj.DeepCopyObject().(*Object)
			tombstone.ResourceVersion = "8"
			if test == "before-ack" {
				if err := s.change(tombstone, true); err != nil {
					t.Fatal(err)
				}
			}
			switch test {
			case "failed":
				if !errors.Is(w.finish(nil, context.Canceled), context.Canceled) {
					t.Fatal("lost original error")
				}
			case "terminating":
				finishCacheWrite(t, w, tombstone)
				if s.progress.pending["a"] != 8 {
					t.Fatal("missing deletion RV")
				}
				if err := s.change(tombstone, false); err != nil {
					t.Fatal(err)
				}
			case "deleted-object":
				deleted := obj.DeepCopyObject().(*Object)
				deleted.ResourceVersion = ""
				finishCacheWrite(t, w, deleted)
				if len(s.progress.deletes) != 1 {
					t.Fatal("missing UID fence on unversioned deletion response")
				}
				if err := s.change(tombstone, true); err != nil {
					t.Fatal(err)
				}
			default:
				if err := w.finish([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`), nil); err != nil {
					t.Fatal(err)
				}
			}
			switch test {
			case "delayed-add":
				if err := s.change(obj, false); err != nil {
					t.Fatal(err)
				}
				if err := s.change(readerObject("b", "9", "null"), false); err != nil {
					t.Fatal(err)
				}
				if err := s.change(readerObject("a", "12", "null"), true); err != nil {
					t.Fatal(err)
				}
				if len(s.progress.deletes) != 1 || s.progress.observed != 9 {
					t.Fatal("wrong UID or unrelated event released deletion")
				}
				ctx, cancel := context.WithTimeout(r.waitContext, 10*time.Millisecond)
				defer cancel()
				if _, err := r.attempt(ctx).Get(readerResource, "a"); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("stale read: %v", err)
				}
				if err := s.change(tombstone, true); err != nil {
					t.Fatal(err)
				}
			case "relist":
				if len(s.progress.deletes) != 1 {
					t.Fatal("empty pre-ack cache is not proof of removal")
				}
				if err := s.replaceAt(nil, "9"); err != nil {
					t.Fatal(err)
				}
			case "replaced":
				if err := s.change(readerObject("a", "9", "null"), false); err != nil {
					t.Fatal(err)
				}
			}
			if len(s.progress.deletes)+len(s.progress.active)+len(s.progress.pending) != 0 {
				t.Fatalf("leaked fence: %+v", s.progress)
			}
			if _, err := r.List(readerResource, CacheQuery{}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestReadYourWritesWildcardScope(t *testing.T) {
	s, r, dev, prod := wildcardReaderFixture(t)
	s.progress = &cacheProgress{}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	r.waitContext = ctx
	op := operationFor(dev, "create")
	op.name = ""
	w, err := r.beginWrite(op, []byte(`{"metadata":{"name":"same"}}`))
	if err != nil || w == nil || w.key != "dev/same" {
		t.Fatalf("unexpected key for create: %+v, %v", w, err)
	}
	updated := dev.DeepCopyObject().(*Object)
	updated.ResourceVersion = "22"
	finishCacheWrite(t, w, updated)
	production := Resource{"v1", "Pod", "prod"}
	row, err := r.Get(production, prod.Name)
	if err != nil || row == nil || row.UID != prod.UID {
		t.Fatalf("unrelated namespaced GET blocked: %v, %v", row, err)
	}
	short, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stop()
	if _, err := r.attempt(short).List(production, CacheQuery{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wildcard LIST didn't wait on its physical feed: %v", err)
	}
	if err := s.change(updated, false); err != nil {
		t.Fatal(err)
	}
	if got, err := r.List(production, CacheQuery{}); err != nil || len(got) != 1 || got[0].UID != prod.UID {
		t.Fatalf("wildcard leaked scope: %v %v", got, err)
	}
}

func TestReadYourWritesStatusDryRunAndBypass(t *testing.T) {
	obj := readerObject("a", "7", "null")
	s, r := consistencyFixture(t, obj)
	api := subresourceClient(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path != "/api/v1/namespaces/dev/pods/a/status" {
			t.Fatal(req.URL.Path)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"apiVersion":"v1","kind":"Pod","metadata":{"name":"a","namespace":"dev","uid":"a7","resourceVersion":"10"}}`))}, nil
	})
	api.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
		{Name: "pods", Kind: "Pod", Namespaced: true}, {Name: "pods/status", Kind: "Pod", Namespaced: true},
	}})
	api.writes = r
	op := operationFor(obj, "patch")
	op.status, op.dryRun = true, true
	if _, err := api.Execute(r.waitContext, op, map[string]any{"status": map[string]string{}}); err != nil {
		t.Fatal(err)
	}
	if err := api.WithoutReadYourWrites().PatchStatus(r.waitContext, obj, map[string]string{}); err != nil {
		t.Fatal(err)
	}
	if len(s.progress.pending) != 0 {
		t.Fatal("dry run or bypass created a reader dependency")
	}
	if err := api.PatchStatus(r.waitContext, obj, map[string]string{}); err != nil {
		t.Fatal(err)
	}
	if s.progress.pending["a"] != 10 {
		t.Fatal("status subresource was not tracked")
	}
	if err := s.replaceAt([]*Object{obj}, "10"); err != nil {
		t.Fatal(err)
	}
	if len(s.progress.pending) != 0 {
		t.Fatal("completed relist did not release waiters")
	}
}

func TestReadYourWritesBoundedAndIsolated(t *testing.T) {
	s, r := consistencyFixture(t)
	obj := readerObject("a", "4", "null")
	for i := 0; i < 100; i++ {
		finishCacheWrite(t, beginCacheWrite(t, r, obj, "update"), obj)
	}
	if len(s.progress.pending) != 1 {
		t.Fatal("duplicate key retained multiple pending revisions")
	}
	s.progress.pending = make(map[string]int64)
	for i := 0; i < maxCacheWrites; i++ {
		s.progress.pending[string(rune(i))] = 5
	}
	if _, err := r.beginWrite(operationFor(obj, "patch"), nil); err == nil {
		t.Fatal("unbounded pending keys")
	}
	feed := sharedFeed{store: s}
	if err := feed.publish(informerUpdate{expired: true}); err != nil {
		t.Fatal(err)
	}
	if len(s.progress.pending) != maxCacheWrites {
		t.Fatal("expiry alone advanced progress")
	}
	if err := feed.publish(informerUpdate{event: watch.Event{Type: watch.Added, Object: readerObject("other", "6", "null")}}); err != nil {
		t.Fatal(err)
	}
	if len(s.progress.pending) != 0 {
		t.Fatal("obsolete writes retained")
	}
	for _, bad := range []string{"opaque", "-1", "+1", "0", "9223372036854775808"} {
		ack := readerObject("a", bad, "null")
		raw, _ := json.Marshal(ack)
		if err := beginCacheWrite(t, r, obj, "patch").finish(raw, nil); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
	if len(s.progress.active)+len(s.progress.pending) != 0 {
		t.Fatal("bad ack leaked a pending write")
	}
}
