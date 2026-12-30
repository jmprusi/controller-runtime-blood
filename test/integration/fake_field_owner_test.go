//go:build offline

package integration

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// Compare the default fake's visible writes. Server-side apply and the
// optional WithReturnManagedFields mode have distinct semantics.
func TestFakeFieldOwner(t *testing.T) {
	ctx := t.Context()
	base := fake.NewClientBuilder().Build()
	events := watchPod(t, base, client.InNamespace("dev"))
	api := client.WithFieldOwner(base, "jobs manager/a&b")
	preview := client.NewDryRunClient(api)
	item := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "one", Namespace: "dev"}}
	key := client.ObjectKeyFromObject(item)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	revision := ""
	observed := func(event watch.EventType, node, label, phase string) {
		t.Helper()
		update := nextPod(t, events, event, key.Namespace, key.Name)
		got := &corev1.Pod{}
		must(base.Get(ctx, key, got))
		if got.Spec.NodeName != node || got.Labels["phase"] != label || string(got.Status.Phase) != phase || len(got.ManagedFields) != 0 || got.ResourceVersion == "" || got.ResourceVersion == revision || update.ResourceVersion != got.ResourceVersion {
			t.Fatalf("unexpected stored object: %s %s %s rv=%s fields=%v", got.Spec.NodeName, got.Labels["phase"], got.Status.Phase, got.ResourceVersion, got.ManagedFields)
		}
		revision = got.ResourceVersion
		item = got
		quietWatch(t, events)
	}
	must(preview.Create(ctx, item.DeepCopy()))
	quietWatch(t, events)
	must(api.Create(ctx, item))
	observed(watch.Added, "", "", "")
	item.Spec.NodeName = "assigned"
	must(preview.Update(ctx, item.DeepCopy()))
	quietWatch(t, events)
	must(api.Update(ctx, item))
	observed(watch.Modified, "assigned", "", "")
	patch := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":{"phase":"blue"}}}`))
	must(preview.Patch(ctx, item.DeepCopy(), patch))
	quietWatch(t, events)
	must(api.Patch(ctx, item, patch, client.FieldOwner("other")))
	observed(watch.Modified, "assigned", "blue", "")
	item.Status.Phase = corev1.PodRunning
	must(preview.Status().Update(ctx, item.DeepCopy()))
	quietWatch(t, events)
	must(api.Status().Update(ctx, item))
	observed(watch.Modified, "assigned", "blue", "Running")
	status := client.RawPatch(types.JSONPatchType, []byte(`[{"op":"replace","path":"/status/phase","value":"Succeeded"}]`))
	must(preview.Status().Patch(ctx, item.DeepCopy(), status))
	quietWatch(t, events)
	must(api.Status().Patch(ctx, item, status))
	observed(watch.Modified, "assigned", "blue", "Succeeded")
}
