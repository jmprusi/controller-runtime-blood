package main

import (
	"context"
	"encoding/json"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// CreateOrUpdate has the same desired-subset contract as CreateOrPatch. On
// drift it sends a PUT of the complete observed object at its original revision.
func (c *OperatorClient) CreateOrUpdate(ctx context.Context, resource Resource, name string, desired any) (CreateOrPatchResult, error) {
	return c.writeNamed(ctx, resource, name, desired, namedUpdate, nil)
}

// CreateOrUpdateWith derives the desired subset from a private copy of the
// observation or a named creation scaffold (no UID or resourceVersion). Only
// returned fields can change the object. A terminating object skips the callback.
func (c *OperatorClient) CreateOrUpdateWith(ctx context.Context, resource Resource, name string, mutate func(*Object) (json.RawMessage, error)) (CreateOrPatchResult, error) {
	if mutate == nil {
		return CreateOrPatchResult{}, fmt.Errorf("expected a mutation callback")
	}
	return c.writeNamed(ctx, resource, name, nil, namedUpdate, mutate)
}

func mutationInput(live *Object, resource Resource, name string) *Object {
	if live != nil {
		return live.DeepCopyObject().(*Object)
	}
	fields := make(map[string]any)
	createIdentity(fields, resource, name)
	raw, _ := json.Marshal(fields) // string fields only
	return &Object{
		TypeMeta:   metav1.TypeMeta{APIVersion: resource.Version, Kind: resource.Kind},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resource.Namespace},
		Raw:        raw,
	}
}

// Both arguments were decoded with UseNumber. Preserve even the wire spelling
// of equal numbers and arrays when a different field triggers the PUT.
func overlayFields(have, want map[string]any) {
	for key, value := range want {
		nested, wantsMap := value.(map[string]any)
		old, hasMap := have[key].(map[string]any)
		if wantsMap && hasMap {
			overlayFields(old, nested)
		} else if !childMatches(value, have[key], true) {
			have[key] = value
		}
	}
}
