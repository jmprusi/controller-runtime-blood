//go:build offline

package integration

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

type startupFeed struct {
	initial  bool
	startErr error
	ready    chan error
	queue    workqueue.TypedRateLimitingInterface[string]
	waiting  bool
}

var _ source.TypedSyncingSource[string] = (*startupFeed)(nil)

func (f *startupFeed) Start(_ context.Context, queue workqueue.TypedRateLimitingInterface[string]) error {
	f.queue = queue
	if f.initial {
		for range 1024 {
			queue.Add("first")
		}
		queue.Add("second")
	}
	return f.startErr
}

func (f *startupFeed) WaitForSync(ctx context.Context) error {
	f.waiting = true
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-f.ready:
		return err
	}
}

func syncController(t *testing.T, warm bool, observed *[]string, feeds ...*startupFeed) controller.TypedController[string] {
	t.Helper()
	ctl, err := controller.NewTypedUnmanaged("offline-source-sync", controller.TypedOptions[string]{
		SkipNameValidation: new(true), EnableWarmup: &warm,
		MaxConcurrentReconciles: 1, CacheSyncTimeout: time.Minute,
		Reconciler: reconcile.TypedFunc[string](func(_ context.Context, key string) (reconcile.Result, error) {
			*observed = append(*observed, key)
			return reconcile.Result{}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range feeds {
		if err := ctl.Watch(f); err != nil {
			t.Fatal(err)
		}
	}
	return ctl
}

// Start the actual controller, including its default priority queue. Use
// synctest quiescence so an idle queue or a blocked WaitForSync is observable
// without timing assumptions. The two sources release in reverse order.
func TestSyncingSource(t *testing.T) {
	for _, mode := range []string{"cold", "warm-before-election", "elected-before-warm"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				first := &startupFeed{initial: true, ready: make(chan error)}
				other := &startupFeed{ready: make(chan error)}
				var seen []string
				ctl := syncController(t, mode != "cold", &seen, first, other)
				done := make(chan error, 1)
				start := func() { go func() { done <- ctl.Start(ctx) }() }
				warmed := make(chan error, 1)
				if mode == "cold" {
					start()
				} else {
					go func() { warmed <- ctl.(interface{ Warmup(context.Context) error }).Warmup(ctx) }()
				}
				synctest.Wait()
				if !first.waiting || !other.waiting || first.queue == nil || len(seen) != 0 {
					t.Fatal("Start did not gate dispatch on both source syncs")
				}
				close(other.ready)
				first.queue.Add("third")
				synctest.Wait()
				if len(seen) != 0 {
					t.Fatalf("dispatched before final source sync: %v", seen)
				}
				if mode == "elected-before-warm" {
					// Start and Warmup serialize on the controller mutex.
					// Don't wait for quiescence while holding the final gate.
					start()
				}
				close(first.ready)
				synctest.Wait()
				if mode != "cold" {
					if err := <-warmed; err != nil {
						t.Fatal(err)
					}
				}
				if mode == "warm-before-election" {
					if len(seen) != 0 {
						t.Fatalf("dispatched before election: %v", seen)
					}
					start()
					synctest.Wait()
				}
				if !slices.Equal(seen, []string{"first", "second", "third"}) {
					t.Fatalf("unexpected requests after startup: %v", seen)
				}
				first.queue.Add("first")
				synctest.Wait()
				if !slices.Equal(seen, []string{"first", "second", "third", "first"}) {
					t.Fatalf("lost subsequent event: %v", seen)
				}
				cancel()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			})
		})
	}
	for _, failure := range []string{"start", "sync", "timeout", "cancel"} {
		t.Run(failure, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				f := &startupFeed{initial: true, ready: make(chan error, 1)}
				want := errors.New("source failed")
				if failure == "start" {
					f.startErr = want
				}
				var seen []string
				ctl := syncController(t, false, &seen, f)
				done := make(chan error, 1)
				go func() { done <- ctl.Start(ctx) }()
				synctest.Wait()
				switch failure {
				case "start":
					if f.waiting {
						t.Fatal("sync called after failed start")
					}
				case "sync":
					f.ready <- want
				case "timeout":
					want = context.DeadlineExceeded
				case "cancel":
					cancel()
					want = context.Canceled
				}
				if got := <-done; !errors.Is(got, want) {
					t.Fatalf("got %v, want %v", got, want)
				}
				if len(seen) != 0 {
					t.Fatalf("dispatched during failed startup: %v", seen)
				}
			})
		})
	}
}
