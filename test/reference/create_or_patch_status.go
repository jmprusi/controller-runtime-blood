package main

import (
	"context"
	"encoding/json"
	"fmt"
)

// CreateOrPatchWith derives desired fields once from a private observation
// or a named creation scaffold. The optional status member follows
// CreateOrPatchWithStatus. A terminating object skips the callback.
func (c *OperatorClient) CreateOrPatchWith(ctx context.Context, resource Resource, name string,
	mutate func(*Object) (json.RawMessage, error)) (CreateOrPatchResult, error) {
	if mutate == nil {
		return CreateOrPatchResult{}, fmt.Errorf("expected a mutation callback")
	}
	return c.writeNamed(ctx, resource, name, nil, namedPatchStatus, mutate)
}

// CreateOrPatchWithStatus accepts the same subset as CreateOrPatch plus an
// optional status object. Within status, null removes the named field. An
// explicit status:null removes the entire status. Creation omits status and
// requires non-status fields. A failed second write never replays the first.
func (c *OperatorClient) CreateOrPatchWithStatus(ctx context.Context, resource Resource, name string,
	desired any) (CreateOrPatchResult, error) {
	return c.writeNamed(ctx, resource, name, desired, namedPatchStatus, nil)
}

type namedIntent struct {
	fields     map[string]any
	status     any
	withStatus bool
}

func (mode namedWrite) intent(desired any) (namedIntent, error) {
	if mode != namedPatchStatus {
		fields, err := namedFields(desired)
		return namedIntent{fields: fields}, err
	}
	raw, err := json.Marshal(desired)
	if err != nil {
		return namedIntent{}, err
	}
	doc, err := childJSON(raw)
	if err != nil {
		return namedIntent{}, err
	}
	status, present := doc["status"]
	delete(doc, "status")
	fields, err := desiredFields(doc)
	if err != nil {
		return namedIntent{}, err
	}
	if status != nil {
		values, ok := status.(map[string]any)
		if !ok {
			return namedIntent{}, fmt.Errorf("expected status object or null")
		}
		present = hasDesiredValue(values)
	}
	if !present && !hasDesiredValue(fields) {
		return namedIntent{}, fmt.Errorf("expected non-empty desired fields")
	}
	return namedIntent{fields, status, present}, nil
}

// Status fields are a subset, with whole arrays and exact numeric tokens.
// Omit absent removals, including entire missing branches containing only
// removals. Otherwise a merge patch would synthesize empty parent objects.
func statusChanges(want, current map[string]any) map[string]any {
	delta := make(map[string]any)
	for key, next := range want {
		old, found := current[key]
		switch value := next.(type) {
		case nil:
			if found {
				delta[key] = nil
			}
		case map[string]any:
			prior, _ := old.(map[string]any)
			if child := statusChanges(value, prior); len(child) > 0 {
				delta[key] = child
			}
		default:
			if !found || !childMatches(next, old, true) {
				delta[key] = next
			}
		}
	}
	return delta
}

func statusDelta(want, current any) (any, bool, error) {
	have, ok := current.(map[string]any)
	if !ok && current != nil {
		return nil, false, fmt.Errorf("expected observed status object or null")
	}
	if want == nil {
		return nil, current != nil, nil
	}
	delta := statusChanges(want.(map[string]any), have)
	return delta, len(delta) != 0, nil
}

func (c *OperatorClient) patchIncludingStatus(ctx context.Context, live *Object, have map[string]any,
	intent namedIntent) (CreateOrPatchResult, error) {
	delta, pending, err := statusDelta(intent.status, have["status"])
	if err != nil {
		return CreateOrPatchResult{}, err
	}
	op := operationFor(live, "patch")
	op.status = true
	outcome := PatchUnchanged
	if hasDesiredValue(intent.fields) && !childMatches(intent.fields, have, false) {
		// Avoid a predictable partial write on a resource with no status endpoint.
		if pending {
			if _, err := c.api.resolve(ctx, op); err != nil {
				return CreateOrPatchResult{}, err
			}
		}
		reply, err := c.patchObservedFields(ctx, live, intent.fields)
		if err != nil {
			return CreateOrPatchResult{}, err
		}
		live, err = appliedObject(op, live, reply)
		if err != nil {
			return CreateOrPatchResult{}, err
		}
		have, err = mergeDocument(live, live.Raw)
		if err != nil {
			return CreateOrPatchResult{}, err
		}
		if live.DeletionTimestamp != nil || have["metadata"].(map[string]any)["deletionTimestamp"] != nil {
			return CreateOrPatchResult{PatchTerminating, live}, nil
		}
		// Admission may change the representation. Always recompute the
		// status delta against the confirmed write at its returned revision.
		delta, pending, err = statusDelta(intent.status, have["status"])
		if err != nil {
			return CreateOrPatchResult{}, err
		}
		outcome = PatchUpdated
	}
	if !pending {
		return CreateOrPatchResult{outcome, live}, nil
	}
	patch := map[string]any{"metadata": map[string]string{"resourceVersion": live.ResourceVersion}, "status": delta}
	reply, err := c.Execute(ctx, op, patch)
	if err != nil {
		return CreateOrPatchResult{}, err
	}
	saved, err := appliedObject(op, live, reply)
	if err != nil {
		return CreateOrPatchResult{}, err
	}
	if outcome == PatchUpdated {
		outcome = PatchUpdatedStatus
	} else {
		outcome = PatchUpdatedStatusOnly
	}
	return CreateOrPatchResult{outcome, saved}, nil
}
