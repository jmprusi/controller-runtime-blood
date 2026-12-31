//go:build offline

package integration

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// Keep the sole worker inside gate until the timer has matured. Inspect
// actual callback order, rather than computing a priority in the fixture.
func TestRequeuePriorityOracle(t *testing.T) {
	type key = reconcile.Request
	item := func(name string) key { return key{NamespacedName: types.NamespacedName{Namespace: "dev", Name: name}} }
	for _, tc := range []struct {
		name     string
		priority *int
		dirty    bool
		tail     []string
	}{
		{"inherit", nil, false, []string{"alpha", "peer", "old"}},
		{"explicit-zero", new(0), false, []string{"peer", "alpha", "old"}},
		{"demote", new(-50), false, []string{"peer", "old", "alpha"}},
		{"promote", new(50), false, []string{"alpha", "peer", "old"}},
		{"higher-dirty", new(-50), true, []string{"alpha", "peer", "old"}},
	} {
		for _, result := range []string{"error", "after", "poll"} {
			t.Run(result+"-"+tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					q := priorityqueue.New[key]("")
					offer := func(name string, priority int) { q.AddWithOpts(priorityqueue.AddOpts{Priority: &priority}, item(name)) }
					gate := make(chan struct{})
					var seen []string
					ctl, err := controller.NewUnmanaged("requeue-rank", controller.Options{
						SkipNameValidation: new(true), MaxConcurrentReconciles: 1,
						NewQueue: func(string, workqueue.TypedRateLimiter[key]) workqueue.TypedRateLimitingInterface[key] { return q },
						Reconciler: reconcile.Func(func(ctx context.Context, k key) (reconcile.Result, error) {
							seen = append(seen, k.Name)
							if k.Name == "gate" {
								select {
								case <-gate:
								case <-ctx.Done():
								}
							}
							if len(seen) != 1 || k.Name != "alpha" {
								return reconcile.Result{}, nil
							}
							offer("gate", 100)
							offer("peer", 1)
							if tc.dirty {
								offer("alpha", 30)
							}
							r := reconcile.Result{Priority: tc.priority}
							switch result {
							case "error":
								// Error ignores the requested delay, but retains the priority.
								r.RequeueAfter = time.Hour
								return r, errors.New("temporary")
							case "after":
								r.RequeueAfter = 25 * time.Millisecond
							case "poll":
								r.Requeue = true
							}
							return r, nil
						}),
					})
					if err != nil {
						t.Fatal(err)
					}
					err = ctl.Watch(source.Func(func(context.Context, workqueue.TypedRateLimitingInterface[key]) error {
						initial := 10
						if tc.name == "promote" {
							initial = -10
						}
						offer("alpha", initial)
						offer("old", -20)
						return nil
					}))
					if err != nil {
						t.Fatal(err)
					}
					done := make(chan error, 1)
					go func() { done <- ctl.Start(ctx) }()
					synctest.Wait()
					time.Sleep(25 * time.Millisecond)
					synctest.Wait()
					if q.Len() != 3 {
						t.Fatalf("expected three ready keys, got %d", q.Len())
					}
					close(gate)
					synctest.Wait()
					cancel()
					if err := <-done; err != nil {
						t.Fatal(err)
					}
					if want := append([]string{"alpha", "gate"}, tc.tail...); !slices.Equal(seen, want) {
						t.Fatalf("attempt order %v, want %v", seen, want)
					}
				})
			})
		}
	}
}
