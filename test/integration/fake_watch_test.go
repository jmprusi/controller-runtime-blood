//go:build offline

package integration

import (
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func watchPod(t *testing.T, api client.WithWatch, opts ...client.ListOption) watch.Interface {
	t.Helper()
	sub, err := api.Watch(t.Context(), &v1.PodList{}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sub.Stop)
	return sub
}

func nextPod(t *testing.T, sub watch.Interface, event watch.EventType, ns, name string) *v1.Pod {
	t.Helper()
	select {
	case update, ok := <-sub.ResultChan():
		p, isPod := update.Object.(*v1.Pod)
		if !ok || update.Type != event || !isPod || p.Namespace != ns || p.Name != name {
			t.Fatalf("want %s %s/%s, got %+v (open=%t)", event, ns, name, update, ok)
		}
		return p
	case <-time.After(2 * time.Second):
		t.Fatalf("missing %s %s/%s", event, ns, name)
		return nil
	}
}

// The object tracker synchronously notifies its buffered watchers during
// each write, so this check does not need a sleep or a negative timeout.
func quietWatch(t *testing.T, sub watch.Interface) {
	t.Helper()
	select {
	case event, ok := <-sub.ResultChan():
		t.Fatalf("unexpected event %+v or closed watch (open=%t)", event, ok)
	default:
	}
}

func TestFakeWatch(t *testing.T) {
	pod := func(ns, name string) *v1.Pod {
		return &v1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(ns + "-" + name), Labels: map[string]string{"tier": "blue"}}}
	}
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Run("future-only-namespace-and-detached-copies", func(t *testing.T) {
		ctx := t.Context()
		c := fake.NewClientBuilder().WithObjects(pod("dev", "existing")).Build()
		all := watchPod(t, c)
		// The controller-runtime fake only forwards namespace to the tracker.
		// List selectors, field selectors and resourceVersion do not filter
		// or request a replay on this path.
		dev := watchPod(t, c, client.InNamespace("dev"), client.MatchingLabels{"tier": "red"}, client.MatchingFields{"metadata.name": "ignore"}, &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: "0"}})
		quietWatch(t, all)
		quietWatch(t, dev)
		must(t, c.Create(ctx, &v1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "dev"}}))
		must(t, c.Create(ctx, pod("qa", "a")))
		nextPod(t, all, watch.Added, "qa", "a")
		quietWatch(t, dev)
		p := pod("dev", "a")
		must(t, c.Create(ctx, p))
		p.Labels["tier"] = "client-change"
		first := nextPod(t, all, watch.Added, "dev", "a")
		if first.Labels["tier"] != "blue" {
			t.Fatal("writer mutated event")
		}
		first.Labels["tier"] = "event-change"
		second := nextPod(t, dev, watch.Added, "dev", "a")
		if second.Labels["tier"] != "blue" || second.UID != "dev-a" {
			t.Fatal("watcher changed another payload")
		}
		got := &v1.Pod{}
		must(t, c.Get(ctx, client.ObjectKeyFromObject(p), got))
		if got.Labels["tier"] != "blue" {
			t.Fatal("event mutated store")
		}
		dev.Stop()
		dev.Stop()
		must(t, c.Delete(ctx, p))
		select {
		case _, ok := <-dev.ResultChan():
			if ok {
				t.Fatal("stopped watch delivered another event")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("stopped watch not closed")
		}
		deleted := nextPod(t, all, watch.Deleted, "dev", "a")
		if deleted.UID != second.UID || deleted.ResourceVersion != second.ResourceVersion {
			t.Fatal("missing last stored identity on delete")
		}
		quietWatch(t, all)
	})
	t.Run("update-patch-status-and-failures", func(t *testing.T) {
		ctx := t.Context()
		c := fake.NewClientBuilder().Build()
		sub := watchPod(t, c, client.InNamespace("dev"))
		p := pod("dev", "a")
		must(t, c.Create(ctx, p, client.DryRunAll))
		quietWatch(t, sub)
		must(t, c.Create(ctx, p))
		if !apierrors.IsAlreadyExists(c.Create(ctx, pod("dev", "a"))) {
			t.Fatal("expected duplicate error")
		}
		stale := p.DeepCopy()
		p.Spec.NodeName = "first"
		must(t, c.Update(ctx, p))
		if !apierrors.IsConflict(c.Update(ctx, stale)) {
			t.Fatal("expected stale update error")
		}
		patch := client.RawPatch(types.MergePatchType, []byte(`{"spec":{"nodeName":"second"}}`))
		must(t, c.Patch(ctx, p, patch))
		status := client.RawPatch(types.MergePatchType, []byte(`{"status":{"phase":"Running"}}`))
		must(t, c.Status().Patch(ctx, p, status))
		must(t, c.Patch(ctx, p, patch, client.DryRunAll))
		must(t, c.Delete(ctx, p, client.DryRunAll))
		first := nextPod(t, sub, watch.Added, "dev", "a")
		update := nextPod(t, sub, watch.Modified, "dev", "a")
		modified := nextPod(t, sub, watch.Modified, "dev", "a")
		ready := nextPod(t, sub, watch.Modified, "dev", "a")
		if first.Spec.NodeName != "" || update.Spec.NodeName != "first" || modified.Spec.NodeName != "second" || modified.Status.Phase != "" || ready.Spec.NodeName != "second" || ready.Status.Phase != v1.PodRunning {
			t.Fatal("watch payloads were not ordered snapshots")
		}
		if first.ResourceVersion == update.ResourceVersion || update.ResourceVersion == modified.ResourceVersion || modified.ResourceVersion == ready.ResourceVersion {
			t.Fatal("watch missed revision advancement")
		}
		quietWatch(t, sub)
	})
	t.Run("finalizer-and-delete-collection", func(t *testing.T) {
		ctx := t.Context()
		c := fake.NewClientBuilder().Build()
		held := pod("dev", "held")
		held.Finalizers = []string{"example.org/hold"}
		keep := pod("dev", "keep")
		keep.Labels["tier"] = "green"
		for _, p := range []*v1.Pod{held, keep, pod("dev", "clear"), pod("qa", "other")} {
			must(t, c.Create(ctx, p))
		}
		sub := watchPod(t, c)
		must(t, c.DeleteAllOf(ctx, &v1.Pod{}, client.InNamespace("dev"), client.MatchingLabels{"tier": "blue"}, client.DryRunAll))
		quietWatch(t, sub)
		must(t, c.DeleteAllOf(ctx, &v1.Pod{}, client.InNamespace("dev"), client.MatchingLabels{"tier": "blue"}))
		// DeleteAllOf order is not guaranteed. Verify each member separately.
		var terminating *v1.Pod
		deleted := false
		for range 2 {
			select {
			case e := <-sub.ResultChan():
				p, ok := e.Object.(*v1.Pod)
				if !ok || p.Namespace != "dev" {
					t.Fatalf("bad event %+v", e)
				}
				if p.Name == "held" && e.Type == watch.Modified {
					terminating = p
				}
				if p.Name == "clear" && e.Type == watch.Deleted && p.UID == "dev-clear" {
					deleted = true
				}
			case <-time.After(2 * time.Second):
				t.Fatal("missing collection event")
			}
		}
		if !deleted || terminating == nil || terminating.DeletionTimestamp == nil || len(terminating.Finalizers) != 1 {
			t.Fatal("expected deletion and pending finalization")
		}
		stale := "0"
		if !apierrors.IsConflict(c.Delete(ctx, terminating, client.Preconditions{ResourceVersion: &stale})) {
			t.Fatal("stale delete succeeded")
		}
		quietWatch(t, sub)
		must(t, c.Delete(ctx, terminating))
		another := nextPod(t, sub, watch.Modified, "dev", "held")
		if another.DeletionTimestamp == nil || another.UID != terminating.UID || another.ResourceVersion == terminating.ResourceVersion {
			t.Fatal("repeated delete did not update the terminating object")
		}
		terminating = another
		finished := terminating.DeepCopy()
		finished.Finalizers = nil
		must(t, c.Update(ctx, finished))
		gone := nextPod(t, sub, watch.Deleted, "dev", "held")
		// The tracker deletes the last persisted object. The attempted
		// update removing its last finalizer is never stored.
		if gone.UID != terminating.UID || gone.ResourceVersion != terminating.ResourceVersion || len(gone.Finalizers) != 1 || gone.DeletionTimestamp == nil {
			t.Fatalf("unexpected tombstone %+v", gone.ObjectMeta)
		}
		if !apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(held), &v1.Pod{})) {
			t.Fatal("finalized object still present")
		}
		quietWatch(t, sub)
	})
}
