//go:build offline || envtest

package integration

import (
	"context"
	"encoding/json"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// Render each delegated patch once and pass the same patch type, resource
// and options on. The Blood adapter additionally enforces protected fields.
func wrapPatchTransform(base client.WithWatch, edit func(types.PatchType, bool, []byte) ([]byte, error)) client.WithWatch {
	patchBody := func(obj client.Object, patch client.Patch, status bool) (client.Patch, error) {
		switch patch.Type() {
		case types.MergePatchType, types.StrategicMergePatchType, types.ApplyPatchType:
			raw, err := patch.Data(obj)
			if err != nil {
				return nil, err
			}
			next, err := edit(patch.Type(), status, raw)
			if err != nil {
				return nil, err
			}
			return client.RawPatch(patch.Type(), next), nil
		default:
			return patch, nil
		}
	}
	applyBody := func(obj runtime.ApplyConfiguration, status bool) (runtime.ApplyConfiguration, error) {
		raw, err := json.Marshal(obj)
		if err != nil {
			return nil, err
		}
		next, err := edit(types.ApplyPatchType, status, raw)
		if err != nil {
			return nil, err
		}
		var result unstructured.Unstructured
		if err := json.Unmarshal(next, &result); err != nil {
			return nil, err
		}
		return client.ApplyConfigurationFromUnstructured(&result), nil
	}
	return interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			p, err := patchBody(obj, patch, false)
			if err != nil {
				return err
			}
			return c.Patch(ctx, obj, p, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if sub == "status" {
				next, err := patchBody(obj, patch, true)
				if err != nil {
					return err
				}
				patch = next
			}
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			next, err := applyBody(obj, false)
			if err != nil {
				return err
			}
			return c.Apply(ctx, next, opts...)
		},
		SubResourceApply: func(ctx context.Context, c client.Client, sub string, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
			if sub == "status" {
				next, err := applyBody(obj, true)
				if err != nil {
					return err
				}
				obj = next
			}
			return c.SubResource(sub).Apply(ctx, obj, opts...)
		},
	})
}
