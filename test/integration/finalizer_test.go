//go:build offline

package integration

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kerrors "k8s.io/apimachinery/pkg/util/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/finalizer"
)

type finalizerCallback func(context.Context, client.Object) (finalizer.Result, error)

func (f finalizerCallback) Finalize(ctx context.Context, obj client.Object) (finalizer.Result, error) {
	return f(ctx, obj)
}

// Exercise the pinned upstream registry directly, without a client or server.
// The registry mutates the caller's object, but leaves persistence and retry
// to the reconciler. Callback order and aggregate error order are unspecified.
func TestFinalizerRegistry(t *testing.T) {
	const (
		cleanup = "example.org/cleanup"
		syncing = "example.org/sync"
		blocked = "example.org/blocked"
		foreign = "other.org/preserve"
	)
	stamp := metav1.Unix(1, 0)
	register := func(t *testing.T, registry finalizer.Finalizers, key string, f finalizerCallback) {
		t.Helper()
		if err := registry.Register(key, f); err != nil {
			t.Fatal(err)
		}
	}
	never := func(context.Context, client.Object) (finalizer.Result, error) {
		t.Fatal("unexpected callback")
		return finalizer.Result{}, nil
	}
	t.Run("register-and-ensure", func(t *testing.T) {
		f := finalizer.NewFinalizers()
		pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Finalizers: []string{foreign, cleanup}}}
		if result, err := f.Finalize(t.Context(), pod); err != nil || result != (finalizer.Result{}) {
			t.Fatalf("empty registry changed object: %+v %v", result, err)
		}
		register(t, f, cleanup, never)
		register(t, f, syncing, never)
		register(t, f, blocked, never)
		if err := f.Register(cleanup, finalizerCallback(never)); err == nil || !strings.Contains(err.Error(), cleanup) {
			t.Fatal("duplicate key accepted or missing diagnostic")
		}
		pod.DeletionTimestamp = &metav1.Time{}
		if result, err := f.Finalize(t.Context(), pod); err != nil || result != (finalizer.Result{Updated: true}) {
			t.Fatalf("zero timestamp: %+v %v", result, err)
		}
		added := slices.Clone(pod.Finalizers[2:])
		slices.Sort(added)
		if !slices.Equal(pod.Finalizers[:2], []string{foreign, cleanup}) || !slices.Equal(added, []string{blocked, syncing}) {
			t.Fatalf("unexpected finalizers: %v", pod.Finalizers)
		}
		pod.DeletionTimestamp = nil
		if result, err := f.Finalize(t.Context(), pod); err != nil || result != (finalizer.Result{}) || len(pod.Finalizers) != 4 {
			t.Fatalf("non-idempotent ensure: %+v %v %v", result, err, pod.Finalizers)
		}
	})
	t.Run("deletion-partial-success-and-retry", func(t *testing.T) {
		f := finalizer.NewFinalizers()
		pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{
			Finalizers: []string{cleanup, foreign, syncing, cleanup, blocked}, DeletionTimestamp: &stamp,
		}}
		stalled, denied := errors.New("sync failed"), errors.New("blocked")
		calls := map[string]int{}
		register(t, f, "example.org/absent", never)
		register(t, f, cleanup, func(ctx context.Context, obj client.Object) (finalizer.Result, error) {
			calls[cleanup]++
			if ctx != t.Context() || obj != pod {
				t.Fatal("callback lost caller context or object")
			}
			return finalizer.Result{}, nil
		})
		if err := f.Register(cleanup, finalizerCallback(never)); err == nil {
			t.Fatal("duplicate registration succeeded")
		}
		register(t, f, syncing, func(_ context.Context, obj client.Object) (finalizer.Result, error) {
			calls[syncing]++
			if calls[syncing] == 1 {
				obj.(*v1.Pod).Status.Message = "waiting"
				return finalizer.Result{StatusUpdated: true}, stalled
			}
			obj.(*v1.Pod).Status.Message = "done"
			return finalizer.Result{StatusUpdated: true}, nil
		})
		register(t, f, blocked, func(_ context.Context, obj client.Object) (finalizer.Result, error) {
			calls[blocked]++
			if calls[blocked] == 1 {
				obj.SetLabels(map[string]string{"cleanup": "pending"})
				return finalizer.Result{Updated: true}, denied
			}
			return finalizer.Result{}, nil
		})
		result, err := f.Finalize(t.Context(), pod)
		var aggregate kerrors.Aggregate
		if !errors.As(err, &aggregate) || len(aggregate.Errors()) != 2 || !errors.Is(err, denied) || !errors.Is(err, stalled) ||
			!strings.Contains(err.Error(), syncing) || !strings.Contains(err.Error(), blocked) {
			t.Fatalf("missing keyed failures: %v", err)
		}
		both := finalizer.Result{Updated: true, StatusUpdated: true}
		if result != both || pod.Status.Message != "waiting" || pod.Labels["cleanup"] != "pending" ||
			!slices.Equal(pod.Finalizers, []string{foreign, syncing, blocked}) {
			t.Fatalf("partial progress lost: %+v %v", result, pod)
		}
		result, err = f.Finalize(t.Context(), pod)
		if err != nil || result != both || pod.Status.Message != "done" || !slices.Equal(pod.Finalizers, []string{foreign}) {
			t.Fatalf("retry failed: %+v %v %v", result, err, pod)
		}
		result, err = f.Finalize(t.Context(), pod)
		if err != nil || result != (finalizer.Result{}) || calls[cleanup] != 1 || calls[syncing] != 2 || calls[blocked] != 2 {
			t.Fatalf("successful callback replayed: %+v %v %v", result, err, calls)
		}
	})
	t.Run("failure-flags", func(t *testing.T) {
		for _, want := range []finalizer.Result{{}, {Updated: true}, {StatusUpdated: true}, {Updated: true, StatusUpdated: true}} {
			f := finalizer.NewFinalizers()
			marker := errors.New("retry me")
			pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &stamp, Finalizers: []string{cleanup}}}
			register(t, f, cleanup, func(context.Context, client.Object) (finalizer.Result, error) { return want, marker })
			got, err := f.Finalize(t.Context(), pod)
			if got != want || !errors.Is(err, marker) || !slices.Equal(pod.Finalizers, []string{cleanup}) {
				t.Fatalf("got %+v %v %v, want %+v and retained key", got, err, pod.Finalizers, want)
			}
		}
	})
}
