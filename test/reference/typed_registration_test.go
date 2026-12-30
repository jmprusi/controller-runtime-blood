package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestRegisterTypedAtomic(t *testing.T) {
	m := Manager{Options: RunOptions{Watch: true, Cache: true}, ShareInformers: true}
	projection := func(Request, *Object) (TypedEvent[int], bool, error) { return TypedEvent[int]{}, true, nil }
	handler := func(context.Context, int, *OperatorClient) (reconcile.Result, error) { return reconcile.Result{}, nil }
	if err := m.AddRunnable("taken", true, func(context.Context, *OperatorClient) error { return nil }); err != nil {
		t.Fatal(err)
	}
	cfg := TypedController{}
	if RegisterTyped(nil, "bad", readerResource, cfg, projection, handler) == nil ||
		RegisterTyped(&m, "one", readerResource, cfg, projection, nil) == nil ||
		RegisterTyped(&m, "one", readerResource, cfg, nil, handler) == nil ||
		RegisterTyped(&m, "one", readerResource, TypedController{Workers: 33}, projection, handler) == nil ||
		RegisterTyped(&m, "one", Resource{}, cfg, projection, handler) == nil ||
		RegisterTyped(&m, "taken", readerResource, cfg, projection, handler) == nil {
		t.Fatal("accepted invalid or overlapping typed registration")
	}
	for i := range 3 {
		invalid := m
		switch i {
		case 0:
			invalid.Options.Watch = false
		case 1:
			invalid.Options.Cache = false
		case 2:
			invalid.ShareInformers = false
		}
		if RegisterTyped(&invalid, "one", readerResource, cfg, projection, handler) == nil {
			t.Fatal("allowed typed registration without shared watched cache")
		}
	}
	if len(m.controllers) != 0 || len(m.runnables) != 1 || len(m.typedInputs) != 0 {
		t.Fatal("partial registration after validation failed")
	}
	if err := RegisterTyped(&m, "one", readerResource, cfg, projection, handler); err != nil {
		t.Fatal(err)
	}
	if len(m.controllers) != 1 || len(m.runnables) != 2 || !m.runnables[1].needsLeader || len(m.typedInputs) != 1 {
		t.Fatal("incomplete typed registration")
	}
}

func TestRegisterTypedCurrentSnapshot(t *testing.T) {
	m := Manager{Options: RunOptions{Watch: true, Cache: true}, ShareInformers: true}
	root := readerObject("name", "6", "null")
	store, reader := readerFixture(t, root)
	var seen *Object
	project := func(req Request, obj *Object) (TypedEvent[int], bool, error) {
		seen = obj
		if obj == nil && req.ObservedUID != "" || obj != nil && obj.UID != req.ObservedUID {
			t.Fatal("request UID inconsistent with snapshot")
		}
		if obj != nil {
			obj.Labels["app"] = "private"
		}
		return TypedEvent[int]{}, false, nil
	}
	err := RegisterTyped(&m, "input", readerResource, TypedController{}, project,
		func(context.Context, int, *OperatorClient) (reconcile.Result, error) {
			return reconcile.Result{}, errors.New("unexpected call")
		})
	if err != nil {
		t.Fatal(err)
	}
	key := typedInputKey[int]{"input"}
	a, b := m.typedInputs[0](t.Context()), m.typedInputs[0](t.Context())
	if a.Value(key) == b.Value(key) || cap(a.Value(key).(chan TypedEvent[int])) != 0 {
		t.Fatal("input must be unbuffered and unique per run")
	}
	request := Request{Resource: readerResource, Name: root.Name, ObservedUID: "previous"}
	callback := m.controllers[0].policy.Request
	if _, err := callback(a, request, nil, reader); err != nil || seen == nil || seen.UID != root.UID {
		t.Fatalf("missed replacement: %#v %v", seen, err)
	}
	if obj, err := reader.Get(readerResource, root.Name); err != nil || obj.Labels["app"] != "worker" {
		t.Fatal("projector mutated the store")
	}
	if err := store.change(root, true); err != nil {
		t.Fatal(err)
	}
	if _, err := callback(b, request, nil, reader); err != nil || seen != nil {
		t.Fatalf("missing key did not project nil: %#v %v", seen, err)
	}
}

func TestRegisterTypedJoinsBeforeLeaseRelease(t *testing.T) {
	election := &LeaderElection{Namespace: "dev", ID: "lease", Identity: "self",
		Warmup: true, ReleaseOnCancel: true, LeaseDuration: 30, RenewDeadline: 20, RetryPeriod: 10}
	acquired, finished := atomic.Bool{}, atomic.Bool{}
	var releases atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.Method + " " + req.URL.Path {
		case "GET /api/v1":
			io.WriteString(w, `{"groupVersion":"v1","resources":[{"name":"pods","kind":"Pod","namespaced":true}]}`)
		case "GET /api/v1/namespaces/dev/pods":
			if req.URL.Query().Get("watch") == "true" {
				w.(http.Flusher).Flush()
				<-req.Context().Done()
				return
			}
			io.WriteString(w, `{"apiVersion":"v1","kind":"PodList","metadata":{"resourceVersion":"2"},"items":[
				{"metadata":{"namespace":"dev","name":"one","uid":"a","resourceVersion":"1"}},
				{"metadata":{"namespace":"dev","name":"two","uid":"b","resourceVersion":"2"}}]}`)
		case "GET " + election.path() + "/lease":
			if !acquired.Load() {
				w.WriteHeader(404)
				return
			}
			if !finished.Load() {
				t.Error("release GET preceded worker shutdown")
			}
			io.WriteString(w, releaseRecord)
		case "POST " + election.path():
			var created lease
			if err := json.NewDecoder(req.Body).Decode(&created); err != nil {
				t.Error(err)
			}
			created.Metadata.Version = "23"
			acquired.Store(true)
			json.NewEncoder(w).Encode(created)
		case "PATCH " + election.path() + "/lease":
			var patch lease
			if err := json.NewDecoder(req.Body).Decode(&patch); err != nil || patch.Spec == nil ||
				patch.Spec.Holder != "" || patch.Metadata.Version != "23" || !finished.Load() {
				t.Error("invalid or premature lease release")
			}
			releases.Add(1)
			w.WriteHeader(204)
		default:
			t.Errorf("unexpected request %s %s", req.Method, req.URL.Path)
			w.WriteHeader(400)
		}
	}))
	defer server.Close()
	guard, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(guard)
	defer cancel()
	m := Manager{Endpoint: strings.TrimPrefix(server.URL, "http://127.0.0.1:"), Election: election,
		Options: RunOptions{Watch: true, Cache: true}, ShareInformers: true}
	started, projecting := make(chan struct{}), make(chan struct{})
	project := func(req Request, obj *Object) (TypedEvent[string], bool, error) {
		if !acquired.Load() || obj == nil {
			t.Error("projected outside leader's synced cache")
		}
		if req.Name == "two" {
			close(projecting)
		}
		return TypedEvent[string]{Key: req.Name}, true, nil
	}
	handle := func(ctx context.Context, key string, api *OperatorClient) (reconcile.Result, error) {
		if key != "one" || api == nil {
			t.Error("wrong initial key or missing worker client")
		}
		close(started)
		<-ctx.Done()
		finished.Store(true)
		return reconcile.Result{}, ctx.Err()
	}
	if err := RegisterTyped(&m, "typed", readerResource, TypedController{MaxPending: 1}, project, handle); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx) }()
	// The second projection cannot hand off until the first callback
	// finishes. Both the blocked send and the worker must see cancellation.
	for _, ready := range []chan struct{}{started, projecting} {
		select {
		case <-ready:
		case err := <-done:
			t.Fatalf("manager stopped prematurely: %v", err)
		case <-guard.Done():
			t.Fatal("timed out waiting for projection or reconciliation")
		}
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || !finished.Load() || releases.Load() != 1 {
			t.Fatalf("manager result %v, joined=%v, releases=%d", err, finished.Load(), releases.Load())
		}
	case <-guard.Done():
		t.Fatal("manager did not join workers")
	}
}

func TestTypedProjectionPriority(t *testing.T) {
	ctx := context.WithValue(t.Context(), completionKey{}, &completion{priority: -100})
	for _, c := range []struct {
		event TypedEvent[string]
		want  int32
	}{
		{TypedEvent[string]{}, -100},
		{TypedEvent[string]{Priority: -120}, -120},
		{TypedEvent[string]{Priority: 1}, 1},
		{TypedEvent[string]{OverridePriority: true}, 0},
	} {
		if got := c.event.projected(ctx).Priority; got != c.want {
			t.Errorf("projection of %+v: priority %d, want %d", c.event, got, c.want)
		}
	}
}
