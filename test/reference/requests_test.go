package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestRequestCallbackReceivesOnlyKey(t *testing.T) {
	key := client.ObjectKey{Namespace: "dev", Name: "absent"}
	resource := Resource{Version: "v1", Kind: "ConfigMap", Namespace: "*"}
	api, reader := &OperatorClient{}, &CacheReader{}
	called := 0
	policy := Controller{Name: "policy", Request: func(ctx context.Context, req Request, got *OperatorClient, cache *CacheReader) (reconcile.Result, error) {
		called++
		want := Request{Controller: "registration", Name: key.Name, Resource: Resource{Version: "v1", Kind: "ConfigMap", Namespace: "dev"}}
		if req != want || got != api || cache != reader {
			t.Fatalf("unexpected request %#v, client %p, reader %p", req, got, cache)
		}
		return reconcile.Result{RequeueAfter: time.Second}, nil
	}}
	if err := policy.validate(); err != nil {
		t.Fatal(err)
	}
	s := source{Mirror: Mirror{
		controllers: []Controller{policy}, options: RunOptions{requestController: "registration"},
		binding: &Binding{resource: resource, operator: api}, reader: reader,
	}, store: map[client.ObjectKey]*Object{}}
	// Neither a previously pinned owner UID nor an evicted item may block a
	// request. The empty API client would panic on any implicit network read.
	attempt := s.prepare(key, true, "previous")
	if attempt == nil {
		t.Fatal("absent key suppressed")
	}
	result, err := attempt(t.Context())
	if err != nil || called != 1 || result.RequeueAfter != time.Second {
		t.Fatalf("attempt %d result %v err %v", called, result, err)
	}
	policy.Eligible = func(*Object) bool { return true }
	if policy.validate() == nil {
		t.Fatal("accepted object-only predicate on request registration")
	}
}

func TestRequestRetriesNonHTTPFailuresUntilTerminal(t *testing.T) {
	key := client.ObjectKey{Name: "pending"}
	q := workQueue{options: RunOptions{
		requestController: "keys", IsolateErrors: true,
		RetryBase: time.Millisecond, RetryMax: 4 * time.Millisecond,
	}}
	q.add(key)
	now := time.Now()
	for attempt := 0; attempt < 80; attempt++ {
		s := q.popReady()
		s.running = true
		if err := q.complete(completion{key: key, err: errors.New("local callback error")}, now); err != nil {
			t.Fatal(err)
		}
		delay := time.Millisecond << min(2, attempt)
		if len(q.delayed) != 1 || s.due.Sub(now) != delay {
			t.Fatalf("attempt %d delay %v", attempt, s.due.Sub(now))
		}
		now = s.due
		q.promote(now)
	}
	q.popReady().running = true
	err := q.complete(completion{key: key, err: reconcile.TerminalError(errors.New("invalid policy"))}, now)
	if err != nil || len(q.keys) != 0 {
		t.Fatal("terminal error retained a delay or killed the dispatcher", err)
	}
}
