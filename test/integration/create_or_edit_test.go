//go:build offline

package integration

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// Pin observable helper outcomes and call counts, not MergeFrom internals.
// The Blood writer additionally guards patch revisions and skips deletion.
func TestCreateOrEdit(t *testing.T) {
	ctx := t.Context()
	draft := func() *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "dev"}}
	}
	run := func(t *testing.T, update bool, base client.WithWatch, obj *corev1.Pod, edit controllerutil.MutateFn, want controllerutil.OperationResult, failure bool, calls ...string) {
		t.Helper()
		trace := []string{}
		wrapped := interceptor.NewClient(base, interceptor.Funcs{
			Get: func(ctx context.Context, next client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				trace = append(trace, "GET")
				return next.Get(ctx, key, obj, opts...)
			},
			Create: func(ctx context.Context, next client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				trace = append(trace, "POST")
				return next.Create(ctx, obj, opts...)
			},
			Update: func(ctx context.Context, next client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				trace = append(trace, "PUT")
				return next.Update(ctx, obj, opts...)
			},
			Patch: func(ctx context.Context, next client.WithWatch, obj client.Object, p client.Patch, opts ...client.PatchOption) error {
				trace = append(trace, "PATCH")
				return next.Patch(ctx, obj, p, opts...)
			},
			SubResourcePatch: func(ctx context.Context, next client.Client, sub string, obj client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
				trace = append(trace, "PATCH/"+sub)
				return next.SubResource(sub).Patch(ctx, obj, p, opts...)
			},
		})
		helper := controllerutil.CreateOrPatch
		if update {
			helper = controllerutil.CreateOrUpdate
		}
		result, err := helper(ctx, wrapped, obj, func() error { trace = append(trace, "edit"); return edit() })
		if (err != nil) != failure || result != want || !slices.Equal(trace, calls) {
			t.Fatalf("got %v, %v, %v; want %v failure=%v %v", result, err, trace, want, failure, calls)
		}
	}
	for _, mode := range []string{"patch", "update"} {
		update := mode == "update"
		write := "PATCH"
		if update {
			write = "PUT"
		}
		t.Run(mode+"-create-mutate-and-no-op", func(t *testing.T) {
			base := fake.NewClientBuilder().Build()
			obj := draft()
			message := "first"
			edit := func() error {
				if obj.Name != "demo" || obj.Namespace != "dev" {
					t.Fatal("wrong draft or observation")
				}
				if obj.ResourceVersion == "" {
					obj.Annotations = map[string]string{"other": "keep", "obsolete": "yes"}
					obj.Finalizers = []string{"example.org/hold"}
					obj.Spec.Containers = []corev1.Container{{Name: "app", Image: "old"}, {Name: "gone", Image: "extra"}}
				} else {
					delete(obj.Annotations, "obsolete")
					controllerutil.RemoveFinalizer(obj, "example.org/hold")
					controllerutil.AddFinalizer(obj, "example.org/replacement")
					obj.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "parent", UID: "parent-uid"}}
					obj.Spec.Containers = obj.Spec.Containers[:1]
				}
				obj.Spec.Containers[0].Image = message
				return nil
			}
			run(t, update, base, obj, edit, controllerutil.OperationResultCreated, false, "GET", "edit", "POST")
			message = "second"
			run(t, update, base, obj, edit, controllerutil.OperationResultUpdated, false, "GET", "edit", write)
			run(t, update, base, obj, edit, controllerutil.OperationResultNone, false, "GET", "edit")
			stored := draft()
			if err := base.Get(ctx, client.ObjectKeyFromObject(stored), stored); err != nil {
				t.Fatal(err)
			}
			if len(stored.Annotations) != 1 || stored.Annotations["other"] != "keep" || !slices.Equal(stored.Finalizers, []string{"example.org/replacement"}) || len(stored.OwnerReferences) != 1 || stored.OwnerReferences[0].UID != "parent-uid" || len(stored.Spec.Containers) != 1 || stored.Spec.Containers[0].Image != "second" {
				t.Fatalf("incorrect live fields %+v", stored)
			}
		})
		t.Run(mode+"-callback-failure-or-key-change", func(t *testing.T) {
			base := fake.NewClientBuilder().WithObjects(strategicPod()).Build()
			before := draft()
			if err := base.Get(ctx, client.ObjectKeyFromObject(before), before); err != nil {
				t.Fatal(err)
			}
			obj := draft()
			for _, edit := range []controllerutil.MutateFn{
				func() error { obj.Labels["oops"] = "ignored"; return errors.New("stop") },
				func() error { obj.Name = "other"; return nil },
				func() error { obj.Namespace = "other"; return nil },
			} {
				obj = draft()
				run(t, update, base, obj, edit, controllerutil.OperationResultNone, true, "GET", "edit")
				live := draft()
				if err := base.Get(ctx, client.ObjectKeyFromObject(live), live); err != nil || !reflect.DeepEqual(before, live) {
					t.Fatalf("failed edit changed object: %v %+v", err, live)
				}
			}
			missing := fake.NewClientBuilder().Build()
			run(t, update, missing, draft(), func() error { return errors.New("stop") }, controllerutil.OperationResultNone, true, "GET", "edit")
		})
	}
	t.Run("patch-commits-status-separately-after-create", func(t *testing.T) {
		base := fake.NewClientBuilder().Build()
		obj := draft()
		edit := func() error {
			obj.Spec.NodeName = "assigned"
			// The fake can retain a supplied status on POST, whereas a real
			// status subresource discards it. Set it on persisted rows only.
			if obj.ResourceVersion != "" {
				obj.Status.Phase = corev1.PodRunning
			}
			return nil
		}
		run(t, false, base, obj, edit, controllerutil.OperationResultCreated, false, "GET", "edit", "POST")
		run(t, false, base, obj, edit, controllerutil.OperationResultUpdatedStatusOnly, false, "GET", "edit", "PATCH/status")
		run(t, false, base, obj, edit, controllerutil.OperationResultNone, false, "GET", "edit")
		run(t, false, base, obj, func() error {
			obj.Spec.NodeName = "next"
			obj.Status.Phase = corev1.PodSucceeded
			return nil
		}, controllerutil.OperationResultUpdatedStatus, false, "GET", "edit", "PATCH", "PATCH/status")
		stored := draft()
		if err := base.Get(ctx, client.ObjectKeyFromObject(stored), stored); err != nil || stored.Spec.NodeName != "next" || stored.Status.Phase != corev1.PodSucceeded {
			t.Fatalf("unexpected object %v %+v", err, stored)
		}
	})
}
