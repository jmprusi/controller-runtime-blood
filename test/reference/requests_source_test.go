package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestRequestSourceScopePriorityAndCompletion(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	target := Resource{"apps/v1", "Deployment", "dev"}
	key := client.ObjectKey{Namespace: "dev", Name: "unseen"}
	inbox := make(chan informerUpdate, 1)
	source := func(ctx context.Context, emitter RequestEmitter) error {
		if emitter.CacheReader() != nil {
			return errors.New("unexpected cache")
		}
		if emitter.Controller() != "demo" || emitter.Resource() != target {
			return errors.New("wrong registration")
		}
		if emitter.Emit(client.ObjectKey{Namespace: "other", Name: key.Name}, 0) == nil {
			return errors.New("accepted out-of-scope key")
		}
		if emitter.Emit(client.ObjectKey{Namespace: "dev", Name: "../bad"}, 0) == nil {
			return errors.New("accepted unsafe key")
		}
		return emitter.Emit(key, 9)
	}
	err := runRequestSource(ctx, "demo", target, inbox, nil, source, func(ctx context.Context) error {
		select {
		case u := <-inbox:
			if u.request == nil || u.request.key != key || u.request.priority != 9 {
				t.Fatalf("unexpected request %#v", u.request)
			}
			return ctx.Err()
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRequestSourceCancellationAndFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	target := Resource{"v1", "Pod", "*"}
	key := client.ObjectKey{Namespace: "test", Name: "x"}
	inbox := make(chan informerUpdate)
	want := errors.New("source failed")
	err := runRequestSource(ctx, "demo", target, inbox, nil, func(context.Context, RequestEmitter) error {
		return want
	}, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	if !errors.Is(err, want) {
		t.Fatalf("expected source failure, got %v", err)
	}

	blocked := make(chan struct{})
	done := make(chan error, 1)
	err = runRequestSource(ctx, "demo", target, inbox, nil, func(ctx context.Context, e RequestEmitter) error {
		close(blocked)
		err := e.Emit(key, 0)
		done <- err
		return err
	}, func(context.Context) error {
		<-blocked
		return nil
	})
	if err != nil || !errors.Is(<-done, context.Canceled) {
		t.Fatalf("source not joined on dispatch shutdown: %v", err)
	}
}

func TestRequestSourceScopedCache(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	store, original := readerFixture(t, readerObject("seed", "1", "[]"))
	original.waitContext = ctx
	original.dynamic = &dynamicRegistry{}
	original.pins = map[Resource]*readerStore{readerResource: store}
	inbox := make(chan informerUpdate, 1)
	source := func(child context.Context, emitter RequestEmitter) error {
		view := emitter.CacheReader()
		if view == nil || view.waitContext != child || view.dynamic != nil || view.pins != nil {
			return errors.New("source must have only the synced static reader bound to its own cancellation")
		}
		other := readerResource
		other.Namespace = "other"
		if _, err := view.Get(other, "seed"); err == nil {
			return errors.New("cross-namespace read succeeded")
		}
		items, err := view.List(readerResource, CacheQuery{})
		if err != nil || len(items) != 1 || items[0].Name != "seed" {
			return errors.New("missing initial cache view")
		}
		items[0].Data["key"] = "mutated"
		obj, err := view.Get(readerResource, "seed")
		if err != nil || obj == nil || obj.Data["key"] != "value" {
			return errors.New("cache aliases source object")
		}
		return emitter.Emit(client.ObjectKey{Namespace: obj.Namespace, Name: obj.Name}, 0)
	}
	err := runRequestSource(ctx, "demo", readerResource, inbox, original, source, func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case u := <-inbox:
			if u.request == nil || u.request.key.Name != "seed" {
				return errors.New("missing request")
			}
			return nil
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if original.dynamic == nil || original.pins[readerResource] != store || original.waitContext != ctx {
		t.Fatal("registration reader was modified")
	}
}
