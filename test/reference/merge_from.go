package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"
)

// MergeFrom compares a complete modified copy of observed.Raw to the original.
// Omitted fields are deletions. Arrays are atomic. Status and metadata other
// than labels and annotations must stay unchanged. Returns true only after a
// successful write and leaves any retry decision to the caller.
func (c *OperatorClient) MergeFrom(ctx context.Context, observed *Object, desired json.RawMessage) (bool, error) {
	if observed == nil || !validObjectName(observed.Name) || observed.UID == "" || observed.ResourceVersion == "" ||
		!utf8.ValidString(string(observed.UID)) || !utf8.ValidString(observed.ResourceVersion) ||
		(Resource{observed.APIVersion, observed.Kind, observed.Namespace}).validate() != nil {
		return false, fmt.Errorf("merge requires a concrete object identity and revision")
	}
	before, err := mergeDocument(observed, observed.Raw)
	if err != nil {
		return false, err
	}
	after, err := mergeDocument(observed, desired)
	if err != nil {
		return false, err
	}
	delta, err := mergeDelta(before, after)
	if err != nil || len(delta) == 0 {
		return false, err
	}
	for key, change := range delta {
		switch strings.ToLower(key) {
		case "status", "apiversion", "kind":
			return false, fmt.Errorf("merge cannot modify %s", key)
		case "metadata":
			if key != "metadata" {
				return false, fmt.Errorf("invalid metadata key")
			}
			for field := range change.(map[string]any) {
				if field != "labels" && field != "annotations" {
					return false, fmt.Errorf("merge cannot modify metadata.%s", field)
				}
			}
		}
	}
	if err := c.PatchObserved(ctx, observed, delta); err != nil {
		return false, err
	}
	return true, nil
}

// Typed LIST rows can omit kind and apiVersion. Their presence must stay
// unchanged and any explicit value must match the discovered resource.
func mergeDocument(obj *Object, raw json.RawMessage) (map[string]any, error) {
	fields, err := childJSON(raw)
	if err != nil {
		return nil, err
	}
	for key, expected := range map[string]string{"apiVersion": obj.APIVersion, "kind": obj.Kind} {
		if value, ok := fields[key]; ok && value != expected {
			return nil, fmt.Errorf("unexpected %s in merge object", key)
		}
	}
	meta, ok := fields["metadata"].(map[string]any)
	ns, present := meta["namespace"]
	if !ok || meta["name"] != obj.Name || meta["uid"] != string(obj.UID) || meta["resourceVersion"] != obj.ResourceVersion ||
		(present || obj.Namespace != "") && ns != obj.Namespace {
		return nil, fmt.Errorf("merge object identity or revision mismatch")
	}
	for _, field := range []string{"labels", "annotations"} {
		if meta[field] == nil {
			continue
		}
		values, ok := meta[field].(map[string]any)
		if !ok {
			return nil, fmt.Errorf("expected a metadata.%s object", field)
		}
		for _, value := range values {
			if _, ok := value.(string); !ok {
				return nil, fmt.Errorf("expected strings in metadata.%s", field)
			}
		}
	}
	return fields, nil
}

// Merge Patch cannot assign JSON null to an object member. A prior null
// can be left alone, or removed by omitting the member from the new object.
func mergeDelta(before, after map[string]any) (map[string]any, error) {
	delta := make(map[string]any)
	for key, value := range after {
		old, found := before[key]
		if next, ok := value.(map[string]any); ok {
			previous, wasObject := old.(map[string]any)
			diff, err := mergeDelta(previous, next)
			if err != nil {
				return nil, err
			}
			if !wasObject || len(diff) > 0 {
				delta[key] = diff
			}
			continue
		}
		if found && childMatches(value, old, true) {
			continue
		}
		if value == nil {
			return nil, fmt.Errorf("merge patch cannot assign null to %q", key)
		}
		delta[key] = value
	}
	for key := range before {
		if _, ok := after[key]; !ok {
			delta[key] = nil
		}
	}
	return delta, nil
}
