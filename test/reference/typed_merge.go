package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"
)

// MergeTyped compares two projections of the same observed revision. T can
// omit unmodeled fields. A changed array or removed subtree must have been
// represented completely, since a merge patch replaces those atomically.
// A conflict is returned to the caller without fetching or replaying.
func MergeTyped[T any](ctx context.Context, c *OperatorClient, observed *Object, desired T) (bool, error) {
	return mergeTyped(ctx, c, observed, desired, false)
}

// MergeStatusTyped patches only the changed members of status through the
// status subresource. T represents the whole object. Mixed edits and removing
// status are rejected. Like MergeTyped it never retries a stale observation.
func MergeStatusTyped[T any](ctx context.Context, c *OperatorClient, observed *Object, desired T) (bool, error) {
	return mergeTyped(ctx, c, observed, desired, true)
}

func mergeTyped[T any](ctx context.Context, c *OperatorClient, observed *Object, desired T, statusOnly bool) (bool, error) {
	if observed == nil || !validObjectName(observed.Name) || observed.UID == "" || observed.ResourceVersion == "" ||
		!utf8.ValidString(string(observed.UID)) || !utf8.ValidString(observed.ResourceVersion) ||
		(Resource{observed.APIVersion, observed.Kind, observed.Namespace}).validate() != nil {
		return false, fmt.Errorf("typed merge requires a concrete object identity and revision")
	}
	source, err := mergeDocument(observed, observed.Raw)
	if err != nil {
		return false, err
	}
	// Project the original with the same decoder and encoder as the desired
	// value. Defaults and omitted fields then have identical wire semantics.
	var original T
	dec := json.NewDecoder(bytes.NewReader(observed.Raw))
	dec.UseNumber()
	if err := dec.Decode(&original); err != nil {
		return false, err
	}
	before, err := typedProjection(original)
	if err != nil {
		return false, err
	}
	after, err := typedProjection(desired)
	if err != nil {
		return false, err
	}
	patch, err := mergeDelta(before, after)
	if err != nil || len(patch) == 0 {
		return false, err
	}
	if statusOnly {
		if _, ok := patch["status"].(map[string]any); !ok || len(patch) != 1 {
			return false, fmt.Errorf("typed status merge requires only an object-valued status change")
		}
		// An optional projection may omit null. Both null and absent are
		// valid initial states with no prior status members to protect.
		if source["status"] == nil {
			delete(source, "status")
		} else if _, ok := source["status"].(map[string]any); !ok {
			return false, fmt.Errorf("expected an observed status object")
		}
	} else if err := validateTypedDelta(patch); err != nil {
		return false, err
	}
	if !safeTypedDelta(source, before, patch) {
		return false, fmt.Errorf("typed merge would replace incompletely observed data")
	}
	if statusOnly {
		err = c.PatchStatus(ctx, observed, patch["status"])
	} else {
		_, err = c.patchObservedFields(ctx, observed, patch)
	}
	return err == nil, err
}

func typedProjection(value any) (map[string]any, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	return childJSON(data)
}

func validateTypedDelta(patch map[string]any) error {
	for key, value := range patch {
		switch strings.ToLower(key) {
		case "apiversion", "kind", "status":
			return fmt.Errorf("typed merge cannot change %s", key)
		case "metadata":
			meta, ok := value.(map[string]any)
			if key != "metadata" || !ok {
				return fmt.Errorf("invalid typed metadata change")
			}
			for field, change := range meta {
				if field != "labels" && field != "annotations" {
					return fmt.Errorf("typed merge cannot change metadata.%s", field)
				}
				if change == nil {
					continue
				}
				entries, ok := change.(map[string]any)
				if !ok {
					return fmt.Errorf("expected a metadata.%s object", field)
				}
				for _, v := range entries {
					if _, ok := v.(string); !ok && v != nil {
						return fmt.Errorf("expected strings in metadata.%s", field)
					}
				}
			}
		}
	}
	return nil
}

// An object-to-object merge only writes the nested members in the delta.
// All other operations replace the old value, including any unknown fields.
func safeTypedDelta(source, before, patch map[string]any) bool {
	for key, change := range patch {
		raw, present := source[key]
		if !present {
			continue
		}
		original, known := before[key]
		if fields, ok := change.(map[string]any); ok {
			if actual, isObject := raw.(map[string]any); isObject {
				projected, _ := original.(map[string]any)
				if !safeTypedDelta(actual, projected, fields) {
					return false
				}
				continue
			}
		}
		if !known || !childMatches(original, raw, true) {
			return false
		}
	}
	return true
}
