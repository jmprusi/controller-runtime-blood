package main

import (
	"context"
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// A controller reference blocks owner deletion unless explicitly overridden.
// An ordinary reference omits both optional fields by default.
type OwnerOptions struct {
	Controller         bool
	BlockOwnerDeletion *bool
}

type OwnerChange struct {
	Changed bool
	Object  *Object
}

type ownerKey struct{ group, kind, name string }

func sameOwnerKey(a Resource, an string, b Resource, bn string) bool {
	return a.Namespace == b.Namespace && a.Kind == b.Kind && schemeGroup(a.Version) == schemeGroup(b.Version) && an == bn
}

func validateOwnerPair(owner Resource, name string, child Resource, childName string) error {
	if owner.validate() != nil || child.validate() != nil || !validObjectName(name) || !validObjectName(childName) ||
		owner.Namespace != "" && owner.Namespace != child.Namespace || sameOwnerKey(owner, name, child, childName) {
		return fmt.Errorf("invalid owner or dependent identity or scope")
	}
	return nil
}

// Always work from the original wire document. The typed view omits unknown
// fields and must never be serialized back as the full owner list.
func ownerMetadata(obj *Object, remove bool) (map[string]any, error) {
	if obj == nil || obj.ResourceVersion == "" || obj.UID == "" {
		return nil, fmt.Errorf("owner reference requires UID and revision")
	}
	raw, err := mergeDocument(obj, obj.Raw)
	if err != nil {
		return nil, err
	}
	meta := raw["metadata"].(map[string]any)
	for key := range meta {
		for _, expected := range []string{"ownerReferences", "deletionTimestamp"} {
			if key != expected && strings.EqualFold(key, expected) {
				return nil, fmt.Errorf("ambiguous %s", expected)
			}
		}
	}
	if !remove && (obj.DeletionTimestamp != nil || meta["deletionTimestamp"] != nil) {
		return nil, fmt.Errorf("cannot set ownership during deletion")
	}
	return meta, nil
}

func ownerFlag(ref map[string]any, field string) (*bool, error) {
	if ref[field] == nil {
		return nil, nil
	}
	value, ok := ref[field].(bool)
	if !ok {
		return nil, fmt.Errorf("invalid owner flag %s", field)
	}
	return &value, nil
}

// Recompute a complete ownerReferences array without touching any other
// metadata. A stale UID or a version that has not been verified by this
// manager never authorizes adoption, demotion or removal.
func (c *OperatorClient) ownerDelta(owner, child *Object, options OwnerOptions, remove bool) ([]any, bool, error) {
	if _, err := ownerMetadata(owner, remove); err != nil {
		return nil, false, err
	}
	meta, err := ownerMetadata(child, remove)
	if err != nil {
		return nil, false, err
	}
	a, b := Resource{owner.APIVersion, owner.Kind, owner.Namespace}, Resource{child.APIVersion, child.Kind, child.Namespace}
	if err := validateOwnerPair(a, owner.Name, b, child.Name); err != nil {
		return nil, false, err
	}
	if owner.UID == child.UID {
		return nil, false, fmt.Errorf("an object cannot own itself")
	}
	if options.Controller && options.BlockOwnerDeletion == nil && !remove {
		block := true
		options.BlockOwnerDeletion = &block
	}
	items, ok := meta["ownerReferences"].([]any)
	if !ok && meta["ownerReferences"] != nil {
		return nil, false, fmt.Errorf("invalid owner references")
	}
	index := -1
	var controlled, hasController bool
	var block *bool
	uids := map[string]bool{}
	names := map[ownerKey]bool{}
	for i, item := range items {
		fields, ok := item.(map[string]any)
		if !ok {
			return nil, false, fmt.Errorf("invalid owner reference")
		}
		for key := range fields {
			for _, expected := range []string{"apiVersion", "kind", "name", "uid", "controller", "blockOwnerDeletion"} {
				if key != expected && strings.EqualFold(key, expected) {
					return nil, false, fmt.Errorf("ambiguous owner field %s", expected)
				}
			}
		}
		version, _ := fields["apiVersion"].(string)
		kind, _ := fields["kind"].(string)
		name, _ := fields["name"].(string)
		uid, _ := fields["uid"].(string)
		key := ownerKey{schemeGroup(version), kind, name}
		if err := validateKind(operation{version: version, kind: kind}); err != nil || !validObjectName(name) || uid == "" || uid == string(child.UID) || uids[uid] || names[key] {
			return nil, false, fmt.Errorf("invalid or duplicate owner reference")
		}
		uids[uid], names[key] = true, true
		ctrl, err := ownerFlag(fields, "controller")
		if err != nil {
			return nil, false, err
		}
		flag, err := ownerFlag(fields, "blockOwnerDeletion")
		if err != nil {
			return nil, false, err
		}
		isController := ctrl != nil && *ctrl
		if isController && hasController {
			return nil, false, fmt.Errorf("multiple controlling owners")
		}
		hasController = hasController || isController
		if key != (ownerKey{schemeGroup(owner.APIVersion), owner.Kind, owner.Name}) && uid != string(owner.UID) {
			continue
		}
		ref := metav1.OwnerReference{APIVersion: version, Kind: kind, Name: name, UID: types.UID(uid)}
		if !c.ownerVersions.matches(owner, &ref) {
			return nil, false, fmt.Errorf("conflicting owner UID or version")
		}
		index, controlled, block = i, isController, flag
	}
	if remove {
		if index < 0 || options.Controller && !controlled {
			return nil, false, nil
		}
		return append(items[:index], items[index+1:]...), true, nil
	}
	if options.Controller && hasController && !controlled {
		return nil, false, fmt.Errorf("dependent already has a different controller")
	}
	var target map[string]any
	if index >= 0 {
		target = items[index].(map[string]any)
		sameBlock := block == nil && options.BlockOwnerDeletion == nil || block != nil && options.BlockOwnerDeletion != nil && *block == *options.BlockOwnerDeletion
		if target["apiVersion"] == owner.APIVersion && controlled == options.Controller && sameBlock {
			return nil, false, nil
		}
		delete(target, "controller")
		delete(target, "blockOwnerDeletion")
	} else {
		target = map[string]any{"kind": owner.Kind, "name": owner.Name, "uid": string(owner.UID)}
		items = append(items, target)
	}
	target["apiVersion"] = owner.APIVersion
	if options.Controller {
		target["controller"] = true
	}
	if options.BlockOwnerDeletion != nil {
		target["blockOwnerDeletion"] = *options.BlockOwnerDeletion
	}
	return items, true, nil
}

// SetOwnerReference is explicit adoption. EnsureControlled still refuses
// to modify an existing dependent that does not already belong to this UID.
func (c *OperatorClient) SetOwnerReference(ctx context.Context, owner, child *Object, options OwnerOptions) (OwnerChange, error) {
	return c.changeOwner(ctx, owner, child, options, false)
}

func (c *OperatorClient) RemoveOwnerReference(ctx context.Context, owner, child *Object, controllerOnly bool) (OwnerChange, error) {
	return c.changeOwner(ctx, owner, child, OwnerOptions{Controller: controllerOnly}, true)
}

func (c *OperatorClient) changeOwner(ctx context.Context, owner, child *Object, options OwnerOptions, remove bool) (OwnerChange, error) {
	list, changed, err := c.ownerDelta(owner, child, options, remove)
	if err != nil {
		return OwnerChange{}, err
	}
	if !changed {
		return OwnerChange{Object: child}, nil
	}
	data, err := c.patchObservedFields(ctx, child, map[string]any{"metadata": map[string]any{"ownerReferences": list}})
	if err != nil {
		return OwnerChange{}, err
	}
	obj, err := appliedObject(operationFor(child, "patch"), child, data)
	if err != nil {
		return OwnerChange{}, err
	}
	// The controller-only filter applies to the initial decision. Once a
	// removal is sent, even an ordinary reference would be an incomplete
	// removal. Verify actual absence in the admission response.
	if remove {
		options.Controller = false
	}
	if _, pending, err := c.ownerDelta(owner, obj, options, remove); err != nil || pending {
		return OwnerChange{}, fmt.Errorf("server did not confirm the requested ownership")
	}
	return OwnerChange{Changed: true, Object: obj}, nil
}
