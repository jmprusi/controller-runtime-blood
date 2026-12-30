//go:build offline

package integration

import (
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestFakeStrategicMerge(t *testing.T) {
	ctx := t.Context()
	fixture := func(t *testing.T) (client.WithWatch, *corev1.Pod, watch.Interface) {
		t.Helper()
		old := strategicPod()
		c := fake.NewClientBuilder().WithObjects(old.DeepCopy()).Build()
		return c, old, watchPod(t, c, client.InNamespace("dev"))
	}
	read := func(t *testing.T, c client.Reader) *corev1.Pod {
		t.Helper()
		current := new(corev1.Pod)
		if err := c.Get(ctx, client.ObjectKeyFromObject(strategicPod()), current); err != nil {
			t.Fatal(err)
		}
		return current
	}
	raw := func(s string) client.Patch { return client.RawPatch(types.StrategicMergePatchType, []byte(s)) }
	t.Run("typed-diff-preserves-concurrent-list-edits", func(t *testing.T) {
		c, old, sub := fixture(t)
		live := old.DeepCopy()
		live.Spec.Containers[0].Image = "concurrent"
		live.Spec.Containers[0].Env[2].Value = "external"
		live.Spec.Containers = append(live.Spec.Containers, corev1.Container{Name: "injected", Image: "prod"})
		live.Labels["other"] = "writer"
		if err := c.Update(ctx, live); err != nil {
			t.Fatal(err)
		}
		nextPod(t, sub, watch.Modified, "dev", "demo")
		desired := old.DeepCopy()
		desired.Spec.Containers[0].Env[1].Value = "changed"
		if err := c.Patch(ctx, desired, client.StrategicMergeFrom(old)); err != nil {
			t.Fatal(err)
		}
		modified := nextPod(t, sub, watch.Modified, "dev", "demo")
		current := read(t, c)
		live.Spec.Containers[0].Env[1].Value = "changed"
		if !reflect.DeepEqual(current.Spec, live.Spec) || !reflect.DeepEqual(current.Labels, live.Labels) || !reflect.DeepEqual(current.Spec, modified.Spec) || current.ResourceVersion == live.ResourceVersion {
			t.Fatalf("unrelated field lost: %+v", current)
		}
		quietWatch(t, sub)
	})
	t.Run("nested-updates-tombstones-integer-keys-and-atomic-args", func(t *testing.T) {
		c, old, sub := fixture(t)
		desired := old.DeepCopy()
		app := desired.Spec.Containers[0]
		app.Args = []string{"changed"}
		app.Env = []corev1.EnvVar{{Name: "C", Value: "keep"}, {Name: "NEW", Value: "added"}, {Name: "A", Value: "updated"}}
		app.Ports = []corev1.ContainerPort{{Name: "metrics", ContainerPort: 9090}, {Name: "public", ContainerPort: 8080}}
		desired.Spec.Containers = []corev1.Container{old.Spec.Containers[1], app, {Name: "init", Image: "new"}}
		delete(desired.Labels, "old")
		want := desired.DeepCopy()
		if err := c.Patch(ctx, desired, client.StrategicMergeFrom(old, client.MergeFromWithOptimisticLock{})); err != nil {
			t.Fatal(err)
		}
		updated := nextPod(t, sub, watch.Modified, "dev", "demo")
		current := read(t, c)
		if !reflect.DeepEqual(current.Spec, want.Spec) || !reflect.DeepEqual(updated.Spec, want.Spec) || !reflect.DeepEqual(current.Labels, want.Labels) {
			t.Fatalf("nested patch lost information: %+v", current)
		}
		quietWatch(t, sub)
	})
	t.Run("order-only-and-partial-order", func(t *testing.T) {
		c, old, sub := fixture(t)
		if err := c.Patch(ctx, old.DeepCopy(), raw(`{"spec":{"$setElementOrder/containers":[{"name":"gone"},{"name":"app"}]}}`)); err != nil {
			t.Fatal(err)
		}
		current := nextPod(t, sub, watch.Modified, "dev", "demo")
		rows := old.Spec.Containers
		// server-only 'side' precedes 'gone' in the stored order.
		if !reflect.DeepEqual(current.Spec.Containers, []corev1.Container{rows[1], rows[2], rows[0]}) {
			t.Fatalf("partial order: %+v", current.Spec.Containers)
		}
		if err := c.Patch(ctx, current, raw(`{"spec":{"containers":[{"name":"app","image":"v2"},{"name":"gone","$patch":"delete"}]}}`)); err != nil {
			t.Fatal(err)
		}
		rows[0].Image = "v2"
		if !reflect.DeepEqual(read(t, c).Spec.Containers, []corev1.Container{rows[1], rows[0]}) {
			t.Fatal("keyed edit without order lost server-only row")
		}
	})
	t.Run("invalid-order-or-missing-key-rolls-back", func(t *testing.T) {
		c, old, sub := fixture(t)
		before := read(t, c)
		for _, patch := range []string{
			`{"metadata":{"labels":{"x":"new"}},"spec":{"containers":[{"image":"missing"}]}}`,
			`{"spec":{"containers":[{"name":"side","image":"v2"},{"name":"app","image":"v2"}],"$setElementOrder/containers":[{"name":"app"},{"name":"side"}]}}`,
			`{"spec":{"containers":[{"name":"app","env":[{"$patch":"delete"}]}]}}`,
		} {
			if err := c.Patch(ctx, old.DeepCopy(), raw(patch)); err == nil {
				t.Fatalf("accepted %s", patch)
			}
			if !reflect.DeepEqual(read(t, c), before) {
				t.Fatalf("stored rejected %s", patch)
			}
			quietWatch(t, sub)
		}
	})
	t.Run("lock-conflict-and-dry-run", func(t *testing.T) {
		c, old, sub := fixture(t)
		desired := old.DeepCopy()
		desired.Spec.Containers[0].Image = "dry"
		lock := client.StrategicMergeFrom(old, client.MergeFromWithOptimisticLock{})
		if err := c.Patch(ctx, desired, lock, client.DryRunAll); err != nil {
			t.Fatal(err)
		}
		quietWatch(t, sub)
		if got := read(t, c); got.ResourceVersion != old.ResourceVersion || !reflect.DeepEqual(got.Spec, old.Spec) {
			t.Fatalf("dry run persisted %+v", got)
		}
		if err := c.Patch(ctx, old.DeepCopy(), raw(`{"metadata":{"labels":{"new":"other"}}}`)); err != nil {
			t.Fatal(err)
		}
		nextPod(t, sub, watch.Modified, "dev", "demo")
		before := read(t, c)
		if err := c.Patch(ctx, desired, lock); !apierrors.IsConflict(err) {
			t.Fatalf("expected conflict, got %v", err)
		}
		if !reflect.DeepEqual(before, read(t, c)) {
			t.Fatal("stored conflicted patch")
		}
		quietWatch(t, sub)
	})
	t.Run("status-isolation", func(t *testing.T) {
		c, old, sub := fixture(t)
		patch := raw(`{"spec":{"containers":[{"name":"app","image":"new"}]},"status":{"phase":"Running"}}`)
		if err := c.Status().Patch(ctx, old.DeepCopy(), patch); err != nil {
			t.Fatal(err)
		}
		status := nextPod(t, sub, watch.Modified, "dev", "demo")
		if status.Status.Phase != corev1.PodRunning || !reflect.DeepEqual(status.Spec, old.Spec) {
			t.Fatalf("status isolation %+v", status)
		}
		if err := c.Patch(ctx, status, raw(`{"spec":{"containers":[{"name":"side","image":"updated"}]},"status":{"phase":"Failed"}}`)); err != nil {
			t.Fatal(err)
		}
		current := read(t, c)
		if current.Status.Phase != corev1.PodRunning || current.Spec.Containers[1].Image != "updated" {
			t.Fatalf("main isolation %+v", current)
		}
	})
}
