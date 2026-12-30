package main

import (
	"context"
	"encoding/json"
	"fmt"
)

type PatchOperation string

const (
	PatchCreated           PatchOperation = "created"
	PatchUpdated           PatchOperation = "updated"
	PatchUnchanged         PatchOperation = "unchanged"
	PatchTerminating       PatchOperation = "terminating"
	PatchUpdatedStatusOnly PatchOperation = "updatedStatusOnly"
	PatchUpdatedStatus     PatchOperation = "updatedStatus"
)

// The object is the checked server response or, if no write was needed,
// the live observation used to make the decision.
type CreateOrPatchResult struct {
	Operation PatchOperation
	Object    *Object
}

// Empty maps alone contain no fields to maintain. An array, even an empty
// one, is a complete replacement value in a merge patch.
func hasDesiredValue(fields map[string]any) bool {
	for _, v := range fields {
		nested, ok := v.(map[string]any)
		if !ok || hasDesiredValue(nested) {
			return true
		}
	}
	return false
}

// CreateOrPatch reconciles one named object without claiming ownership.
// Desired fields form a recursive map subset; arrays are complete values.
// A terminating object is read-only. Conflicts and races return to the caller.
func (c *OperatorClient) CreateOrPatch(ctx context.Context, resource Resource, name string, desired any) (CreateOrPatchResult, error) {
	return c.writeNamed(ctx, resource, name, desired, namedPatch, nil)
}

func namedFields(desired any) (map[string]any, error) {
	want, err := desiredFields(desired)
	if err == nil && !hasDesiredValue(want) {
		err = fmt.Errorf("expected non-empty desired fields")
	}
	return want, err
}

type namedWrite uint8

const (
	namedPatch namedWrite = iota
	namedUpdate
	namedPatchStatus
)

// Share the live-read, creation and acknowledgement rules for named writes.
func (c *OperatorClient) writeNamed(ctx context.Context, resource Resource, name string, desired any, mode namedWrite, mutate func(*Object) (json.RawMessage, error)) (CreateOrPatchResult, error) {
	var have map[string]any
	var intent namedIntent
	var err error
	if mutate == nil {
		intent, err = mode.intent(desired)
		if err != nil {
			return CreateOrPatchResult{}, err
		}
	}
	live, err := c.Get(ctx, resource, name)
	if err != nil {
		return CreateOrPatchResult{}, err
	}
	if live != nil {
		have, err = mergeDocument(live, live.Raw)
		if err != nil {
			return CreateOrPatchResult{}, err
		}
		if have["apiVersion"] != resource.Version || have["kind"] != resource.Kind {
			return CreateOrPatchResult{}, fmt.Errorf("unexpected observed object identity")
		}
		if live.DeletionTimestamp != nil || have["metadata"].(map[string]any)["deletionTimestamp"] != nil {
			return CreateOrPatchResult{PatchTerminating, live}, nil
		}
	}
	if mutate != nil {
		fields, err := mutate(mutationInput(live, resource, name))
		if err != nil {
			return CreateOrPatchResult{}, err
		}
		intent, err = mode.intent(fields)
		if err != nil {
			return CreateOrPatchResult{}, err
		}
	}
	if intent.withStatus && live != nil {
		return c.patchIncludingStatus(ctx, live, have, intent)
	}
	if intent.withStatus && live == nil && !hasDesiredValue(intent.fields) {
		return CreateOrPatchResult{}, fmt.Errorf("cannot create an object from status alone")
	}
	return c.persistNamed(ctx, resource, name, live, have, intent.fields, mode == namedUpdate)
}

func (c *OperatorClient) persistNamed(ctx context.Context, resource Resource, name string,
	live *Object, have, want map[string]any, replace bool) (CreateOrPatchResult, error) {
	var err error
	var reply []byte
	op := operation{version: resource.Version, kind: resource.Kind, namespace: resource.Namespace, name: name}
	outcome := PatchUpdated
	if live == nil {
		createIdentity(want, resource, name)
		post := op
		post.verb, post.name = "create", ""
		reply, err = c.Execute(ctx, post, want)
		outcome = PatchCreated
	} else {
		if childMatches(want, have, false) {
			return CreateOrPatchResult{PatchUnchanged, live}, nil
		}
		if replace {
			overlayFields(have, want)
			op.verb = "update"
			reply, err = c.Execute(ctx, op, have)
		} else {
			reply, err = c.patchObservedFields(ctx, live, want)
		}
	}
	if err != nil {
		return CreateOrPatchResult{}, err
	}
	updated, err := appliedObject(op, live, reply)
	if err != nil {
		return CreateOrPatchResult{}, err
	}
	return CreateOrPatchResult{outcome, updated}, nil
}
