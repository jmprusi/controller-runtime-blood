package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestWarmupStartsSourcesButKeepsReconciliationDormant(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	gate := make(chan struct{})
	health := &lifecycle{activation: gate, warming: 1, all: 1}
	calls := make(chan string, 3)
	emitted := make(chan struct{})
	b := &Binding{resource: Resource{Version: "v1", Kind: "ConfigMap", Namespace: "dev"}}
	feed := &subscription{initial: make([][]*Object, 1), updates: make(chan informerUpdate, 2)}
	c := Controller{
		Name: "consumer",
		Source: func(ctx context.Context, e RequestEmitter) error {
			for range 1024 {
				if err := e.Emit(client.ObjectKey{Namespace: "dev", Name: "coalesced"}, 8); err != nil {
					return err
				}
			}
			if err := e.Emit(client.ObjectKey{Namespace: "dev", Name: "marker"}, 1); err != nil {
				return err
			}
			close(emitted)
			return nil
		},
		Request: func(ctx context.Context, req Request, _ *OperatorClient, _ *CacheReader) (reconcile.Result, error) {
			if health.leader.Load() == 0 || health.synced.Load() != 1 {
				return reconcile.Result{}, errors.New("worker started before activation")
			}
			select {
			case calls <- req.Name:
			case <-ctx.Done():
			}
			return reconcile.Result{}, nil
		},
	}
	r := Mirror{binding: b, controllers: []Controller{c}, health: health, options: RunOptions{Watch: true, Cache: true, requestController: "consumer"}}
	done := make(chan error, 1)
	go func() { done <- r.runInformers(ctx, []*Binding{b}, 1, nil, feed) }()
	select {
	case <-emitted:
	case err := <-done:
		t.Fatalf("unexpected shutdown: %v", err)
	case <-ctx.Done():
		t.Fatal("standby blocked a finite source")
	}
	if len(calls) != 0 || health.synced.Load() != 0 {
		t.Fatal("standby dispatched work or became ready")
	}
	health.leader.Store(1)
	close(gate)
	for _, want := range []string{"coalesced", "marker"} {
		select {
		case got := <-calls:
			if got != want {
				t.Fatalf("expected %q, got %q", want, got)
			}
		case err := <-done:
			t.Fatalf("unexpected shutdown: %v", err)
		case <-ctx.Done():
			t.Fatal("takeover lost a queued key")
		}
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown: %v", err)
	}
}

func TestWarmupRequiresFreshSnapshotsOnActivation(t *testing.T) {
	gate := make(chan struct{})
	close(gate)
	updates := make(chan informerUpdate, 1)
	updates <- informerUpdate{expired: true, feed: 1}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	c := ownerChain{expired: make(map[int]bool)}
	processed := make(chan struct{})
	resumed := make(chan error, 1)
	go func() {
		resumed <- c.warmup(ctx, gate, updates, func(u informerUpdate) (bool, error) {
			if u.expired {
				c.expired[u.feed] = true
				close(processed)
			} else {
				delete(c.expired, u.feed)
			}
			return true, nil
		})
	}()
	select {
	case <-processed:
	case <-ctx.Done():
		t.Fatal("takeover skipped queued expiry")
	}
	updates <- informerUpdate{feed: 1}
	if err := <-resumed; err != nil || len(c.expired) != 0 {
		t.Fatal("takeover exposed an expired snapshot")
	}
}
