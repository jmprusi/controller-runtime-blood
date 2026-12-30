package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"strings"
	"unicode/utf8"
)

// ChildConflict means the live object has a different controlling owner.
// A write conflict remains an API error for the caller's retry policy.
type ChildOutcome string

const (
	ChildCreated     ChildOutcome = "Created"
	ChildUpdated     ChildOutcome = "Updated"
	ChildUnchanged   ChildOutcome = "Unchanged"
	ChildConflict    ChildOutcome = "Conflict"
	ChildTerminating ChildOutcome = "Terminating"
	ChildGone        ChildOutcome = "Gone"
)

// EnsureControlled reconciles fields on one dependent without adopting an
// existing object. Pass desired fields as an object, or as json.RawMessage.
// Maps are merged. Arrays are replaced as a unit. The caller handles races.
func (c *OperatorClient) EnsureControlled(ctx context.Context, root *Object, resource Resource, name string, desired any) (ChildOutcome, error) {
	outcome, _, err := c.ensureControlled(ctx, root, resource, name, desired, false)
	return outcome, err
}

// EnsureControlledObject also returns a checked observation for a successful
// create, update or no-op. It never follows a write with an extra GET.
// The caller should check the returned fields after admission/defaulting.
func (c *OperatorClient) EnsureControlledObject(ctx context.Context, root *Object, resource Resource, name string, desired any) (ChildOutcome, *Object, error) {
	return c.ensureControlled(ctx, root, resource, name, desired, true)
}

func (c *OperatorClient) ensureControlled(ctx context.Context, root *Object, resource Resource, name string, desired any, checked bool) (ChildOutcome, *Object, error) {
	want, err := childFields(root, resource, name, desired)
	if err != nil {
		return "", nil, err
	}
	child, err := c.Get(ctx, resource, name)
	if err != nil {
		return "", nil, err
	}
	var reply []byte
	var outcome ChildOutcome
	if child == nil {
		meta := createIdentity(want, resource, name)
		meta["ownerReferences"] = []any{map[string]any{
			"apiVersion": root.APIVersion, "kind": root.Kind, "name": root.Name, "uid": root.UID, "controller": true,
		}}
		op := operation{verb: "create", version: resource.Version, kind: resource.Kind, namespace: resource.Namespace}
		reply, err = c.Execute(ctx, op, want)
		outcome = ChildCreated
	} else {
		if !c.ControlledBy(child, root) {
			return ChildConflict, nil, nil
		}
		if child.DeletionTimestamp != nil {
			return ChildTerminating, nil, nil
		}
		have, decodeErr := childJSON(child.Raw)
		if decodeErr != nil {
			return "", nil, decodeErr
		}
		if childMatches(want, have, false) {
			return ChildUnchanged, child, nil
		}
		if child.UID == "" || child.ResourceVersion == "" {
			return "", nil, fmt.Errorf("patch requires UID and resourceVersion")
		}
		reply, err = c.patchObservedFields(ctx, child, want)
		if objectNotFound(err) {
			return ChildGone, nil, nil
		}
		outcome = ChildUpdated
	}
	if err != nil {
		return "", nil, err
	}
	if !checked {
		return outcome, nil, nil
	}
	op := operation{version: resource.Version, kind: resource.Kind, name: name, namespace: resource.Namespace}
	saved, err := appliedObject(op, child, reply)
	if err != nil {
		return "", nil, err
	}
	if !c.ControlledBy(saved, root) {
		return ChildConflict, nil, nil
	}
	if saved.DeletionTimestamp != nil {
		return ChildTerminating, nil, nil
	}
	return outcome, saved, nil
}

// Set identity only on the private, validated copy of the desired fields.
func createIdentity(fields map[string]any, resource Resource, name string) map[string]any {
	meta, _ := fields["metadata"].(map[string]any)
	if meta == nil {
		meta = make(map[string]any)
	}
	meta["name"] = name
	if resource.Namespace != "" {
		meta["namespace"] = resource.Namespace
	}
	fields["apiVersion"], fields["kind"], fields["metadata"] = resource.Version, resource.Kind, meta
	return meta
}

func childJSON(raw []byte) (map[string]any, error) {
	if !utf8.Valid(raw) || !json.Valid(raw) {
		return nil, fmt.Errorf("invalid child JSON")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	value, err := patchValue(dec)
	if err != nil {
		return nil, err
	}
	fields, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("expected a child object")
	}
	return fields, nil
}

func childFields(root *Object, resource Resource, name string, desired any) (map[string]any, error) {
	if root == nil || root.DeletionTimestamp != nil || root.UID == "" || root.ResourceVersion == "" ||
		!utf8.ValidString(string(root.UID)) || !utf8.ValidString(root.ResourceVersion) || !validObjectName(root.Name) ||
		(Resource{root.APIVersion, root.Kind, root.Namespace}).validate() != nil {
		return nil, fmt.Errorf("expected a live owner with complete identity and revision")
	}
	if resource.validate() != nil || !validObjectName(name) || root.Namespace != "" && resource.Namespace != root.Namespace {
		return nil, fmt.Errorf("invalid dependent key or scope")
	}
	return desiredFields(desired)
}

func desiredFields(desired any) (map[string]any, error) {
	raw, err := json.Marshal(desired)
	if err != nil {
		return nil, err
	}
	fields, err := childJSON(raw)
	if err != nil {
		return nil, err
	}
	for field, v := range fields {
		switch strings.ToLower(field) {
		case "kind", "apiversion", "status":
			return nil, fmt.Errorf("reserved dependent field %q", field)
		case "metadata":
			meta, ok := v.(map[string]any)
			if !ok || field != "metadata" {
				return nil, fmt.Errorf("expected a metadata object")
			}
			for k, values := range meta {
				entries, ok := values.(map[string]any)
				if !ok || k != "labels" && k != "annotations" {
					return nil, fmt.Errorf("metadata accepts only labels and annotations")
				}
				for _, value := range entries {
					if _, ok := value.(string); !ok {
						return nil, fmt.Errorf("expected string values in metadata.%s", k)
					}
				}
			}
		}
	}
	if childDeletes(fields) {
		return nil, fmt.Errorf("null would delete a dependent field")
	}
	return fields, nil
}

// Merge patch interprets null members as deletions only outside arrays.
func childDeletes(fields map[string]any) bool {
	for _, v := range fields {
		nested, ok := v.(map[string]any)
		if v == nil || ok && childDeletes(nested) {
			return true
		}
	}
	return false
}

func childMatches(want, have any, exact bool) bool {
	switch value := want.(type) {
	case map[string]any:
		fields, ok := have.(map[string]any)
		if !ok || exact && len(fields) != len(value) {
			return false
		}
		for key, w := range value {
			h, found := fields[key]
			if !found || !childMatches(w, h, exact) {
				return false
			}
		}
		return true
	case []any:
		items, ok := have.([]any)
		if !ok || len(items) != len(value) {
			return false
		}
		for i, w := range value {
			if !childMatches(w, items[i], true) {
				return false
			}
		}
		return true
	case json.Number:
		n, ok := have.(json.Number)
		return ok && (n == value || childNumber(n) == childNumber(value))
	default:
		return want == have
	}
}

// Canonicalize the significand and exponent separately. Even an enormous
// exponent costs only its digit count, never a power-of-ten allocation.
func childNumber(n json.Number) string {
	s, negative := strings.CutPrefix(string(n), "-")
	var exponent big.Int
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		exponent.SetString(s[i+1:], 10)
		s = s[:i]
	}
	whole, frac, _ := strings.Cut(s, ".")
	digits := strings.TrimLeft(whole+frac, "0")
	if digits == "" {
		return "0"
	}
	trimmed := strings.TrimRight(digits, "0")
	exponent.Add(&exponent, big.NewInt(int64(len(digits)-len(trimmed)-len(frac))))
	if negative {
		trimmed = "-" + trimmed
	}
	return trimmed + "e" + exponent.String()
}
