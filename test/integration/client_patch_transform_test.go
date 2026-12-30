//go:build offline

package integration

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestClientPatchTransform(t *testing.T) {
	ctx := t.Context()
	key := client.ObjectKey{Namespace: "dev", Name: "demo"}
	podStore := func() client.WithWatch {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, UID: "fixed"}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "base"}, {Name: "side", Image: "keep"}}}}
		return fake.NewClientBuilder().WithObjects(pod).Build()
	}
	pod := func(t *testing.T, c client.Client) *corev1.Pod {
		t.Helper()
		obj := new(corev1.Pod)
		if err := c.Get(ctx, key, obj); err != nil {
			t.Fatal(err)
		}
		return obj
	}
	t.Run("nested-optimistic-and-dry-run", func(t *testing.T) {
		base := podStore()
		var order []string
		rewrite := func(api client.WithWatch, from, to string) client.WithWatch {
			return wrapPatchTransform(api, func(kind types.PatchType, status bool, body []byte) ([]byte, error) {
				if status || kind != types.MergePatchType || !bytes.Contains(body, []byte(`"resourceVersion"`)) || !bytes.Contains(body, []byte(from)) {
					t.Fatalf("unexpected merge patch %s", body)
				}
				order = append(order, to)
				return bytes.ReplaceAll(body, []byte(from), []byte(to)), nil
			})
		}
		scoped := rewrite(rewrite(base, "inner", "outer"), "requested", "inner")
		current := pod(t, base)
		desired := current.DeepCopy()
		desired.Spec.NodeName = "requested"
		patch := client.MergeFromWithOptions(current, client.MergeFromWithOptimisticLock{})
		if err := scoped.Patch(ctx, desired.DeepCopy(), patch, client.DryRunAll); err != nil || pod(t, base).ResourceVersion != current.ResourceVersion {
			t.Fatalf("dry run persisted %v", err)
		}
		if err := scoped.Patch(ctx, desired.DeepCopy(), patch); err != nil {
			t.Fatal(err)
		}
		got := pod(t, base)
		if got.Spec.NodeName != "outer" || got.UID != current.UID || got.ResourceVersion == current.ResourceVersion || !slices.Equal(order, []string{"inner", "outer", "inner", "outer"}) {
			t.Fatalf("wrong transformation, order %v", order)
		}
		if err := scoped.Patch(ctx, desired, patch); !apierrors.IsConflict(err) || pod(t, base).ResourceVersion != got.ResourceVersion || desired.Spec.NodeName != "requested" {
			t.Fatalf("stale edit %v", err)
		}
	})
	t.Run("strategic-and-status-and-skip-json-patch", func(t *testing.T) {
		base := podStore()
		var order []types.PatchType
		api := wrapPatchTransform(base, func(kind types.PatchType, status bool, raw []byte) ([]byte, error) {
			order = append(order, kind)
			if status {
				return bytes.ReplaceAll(raw, []byte("Pending"), []byte("Running")), nil
			}
			return bytes.ReplaceAll(raw, []byte("requested"), []byte("converted")), nil
		})
		p := pod(t, api)
		if err := api.Patch(ctx, p, client.RawPatch(types.StrategicMergePatchType, []byte(`{"spec":{"containers":[{"name":"main","image":"requested"}]}}`))); err != nil {
			t.Fatal(err)
		}
		if err := api.Status().Patch(ctx, p, client.RawPatch(types.MergePatchType, []byte(`{"status":{"phase":"Pending"}}`))); err != nil {
			t.Fatal(err)
		}
		if err := api.Patch(ctx, p, client.RawPatch(types.JSONPatchType, []byte(`[{"op":"add","path":"/spec/nodeName","value":"requested"}]`))); err != nil {
			t.Fatal(err)
		}
		got := pod(t, base)
		if len(got.Spec.Containers) != 2 || got.Spec.Containers[0].Image != "converted" || got.Spec.Containers[1].Image != "keep" || got.Spec.NodeName != "requested" || got.Status.Phase != "Running" || !slices.Equal(order, []types.PatchType{types.StrategicMergePatchType, types.MergePatchType}) {
			t.Fatalf("unexpected delegated patch types or result: %v", order)
		}
	})
	t.Run("apply-and-status-apply", func(t *testing.T) {
		base, _ := applyStore(t, true)
		var statusCalls []bool
		api := wrapPatchTransform(base, func(kind types.PatchType, status bool, raw []byte) ([]byte, error) {
			if kind != types.ApplyPatchType {
				t.Fatal("unexpected patch type")
			}
			statusCalls = append(statusCalls, status)
			return bytes.ReplaceAll(raw, []byte("requested"), []byte("converted")), nil
		})
		draft := applyWidget()
		draft.Object["spec"] = map[string]any{"owner": "requested"}
		if err := api.Apply(ctx, client.ApplyConfigurationFromUnstructured(draft), client.FieldOwner("author")); err != nil {
			t.Fatal(err)
		}
		status := applyWidget()
		status.Object["status"] = map[string]any{"state": "requested"}
		if err := api.Status().Apply(ctx, client.ApplyConfigurationFromUnstructured(status), client.FieldOwner("observer")); err != nil {
			t.Fatal(err)
		}
		appliedState(t, base, `{"spec":{"owner":"converted"},"status":{"state":"converted"}}`)
		if !slices.Equal(statusCalls, []bool{false, true}) || draft.Object["spec"].(map[string]any)["owner"] != "requested" {
			t.Fatalf("apply hook calls %v", statusCalls)
		}
	})
	t.Run("rejected-before-delegation", func(t *testing.T) {
		base := podStore()
		deny := errors.New("refuse patch")
		outer := wrapPatchTransform(base, func(types.PatchType, bool, []byte) ([]byte, error) { t.Fatal("reached outer hook"); return nil, nil })
		api := wrapPatchTransform(outer, func(types.PatchType, bool, []byte) ([]byte, error) { return nil, deny })
		before := pod(t, base)
		if err := api.Patch(ctx, before.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"spec":{"nodeName":"denied"}}`))); !errors.Is(err, deny) {
			t.Fatal(err)
		}
		if err := api.Status().Patch(ctx, before.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"status":{"phase":"Failed"}}`))); !errors.Is(err, deny) {
			t.Fatal(err)
		}
		if pod(t, base).ResourceVersion != before.ResourceVersion {
			t.Fatal("refusal mutated store")
		}
	})
}
