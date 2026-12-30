package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/util/validation"
)

// TypedObject carries both the complete observation and the fields modeled by T.
type TypedObject[T any] struct {
	Observed *Object
	Value    T
}

// CreateOptions selects a generated prefix instead of an explicit name.
// The 58-byte limit avoids truncation by Kubernetes' default name generator.
type CreateOptions struct {
	GenerateName    string
	FieldManager    string
	FieldValidation string
	DryRun          bool
}

// CreateTyped creates a single resource and decodes the admission result.
// The projection need only contain the fields to create. An ambiguous
// response or a conflict is returned to the caller without replaying POST.
func CreateTyped[T any](ctx context.Context, c *OperatorClient, resource Resource, name string, desired T, options CreateOptions) (*TypedObject[T], error) {
	op := operation{verb: "create", version: resource.Version, kind: resource.Kind, namespace: resource.Namespace, fieldManager: options.FieldManager, fieldValidation: options.FieldValidation, dryRun: options.DryRun}
	if err := resource.validate(); err != nil {
		return nil, err
	}
	if err := op.validateWriteOptions(); err != nil {
		return nil, err
	}
	if manager := options.FieldManager; manager != "" && (strings.TrimSpace(manager) == "" || len(manager) > 128 || !utf8.ValidString(manager) || strings.IndexFunc(manager, func(r rune) bool { return r < 32 || r == 127 }) >= 0) {
		return nil, fmt.Errorf("invalid create field manager")
	}
	body, err := typedCreateBody(resource, name, options.GenerateName, desired)
	if err != nil {
		return nil, err
	}
	raw, err := c.Execute(ctx, op, body)
	if err != nil {
		return nil, err
	}
	observed, err := typedCreated(resource, name, options, raw)
	if err != nil {
		return nil, err
	}
	var value T
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	return &TypedObject[T]{Observed: observed, Value: value}, nil
}

func typedCreateBody(target Resource, name, prefix string, desired any) (map[string]any, error) {
	if prefix == "" {
		if !validObjectName(name) {
			return nil, fmt.Errorf("create requires a concrete name or generateName")
		}
	} else if name != "" || len(prefix) > 58 || strings.HasSuffix(prefix, ".") || len(validation.IsDNS1123Subdomain(prefix+"x")) != 0 {
		return nil, fmt.Errorf("invalid or conflicting create name prefix")
	}
	fields, err := typedProjection(desired)
	if err != nil {
		return nil, err
	}
	for key, value := range fields {
		switch strings.ToLower(key) {
		case "apiversion", "kind":
			if !(key == "apiVersion" && (value == "" || value == target.Version) || key == "kind" && (value == "" || value == target.Kind)) {
				return nil, fmt.Errorf("unexpected create type")
			}
		case "metadata":
			if key != "metadata" {
				return nil, fmt.Errorf("ambiguous create metadata")
			}
		case "status":
			return nil, fmt.Errorf("cannot create status")
		}
	}
	if raw, exists := fields["metadata"]; exists {
		meta, ok := raw.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("expected create metadata object")
		}
		for key, value := range meta {
			switch key {
			case "name", "generateName", "namespace":
				expected := map[string]string{"name": name, "generateName": prefix, "namespace": target.Namespace}[key]
				if value != "" && value != expected {
					return nil, fmt.Errorf("unexpected metadata.%s", key)
				}
				delete(meta, key)
			case "labels", "annotations":
				values, ok := value.(map[string]any)
				if !ok {
					return nil, fmt.Errorf("expected metadata.%s object", key)
				}
				for _, v := range values {
					if _, ok := v.(string); !ok {
						return nil, fmt.Errorf("expected metadata.%s strings", key)
					}
				}
			case "finalizers":
				items, ok := value.([]any)
				if !ok {
					return nil, fmt.Errorf("expected finalizers array")
				}
				seen := map[string]bool{}
				for _, v := range items {
					item, _ := v.(string)
					if len(validation.IsQualifiedName(item)) != 0 || seen[item] {
						return nil, fmt.Errorf("invalid or duplicate finalizer")
					}
					seen[item] = true
				}
			case "ownerReferences":
				if err := createOwners(value); err != nil {
					return nil, err
				}
			default:
				return nil, fmt.Errorf("cannot create server metadata")
			}
		}
	}
	meta := createIdentity(fields, target, name)
	if prefix != "" {
		delete(meta, "name")
		meta["generateName"] = prefix
	}
	return fields, nil
}

func createOwners(value any) error {
	refs, ok := value.([]any)
	if !ok {
		return fmt.Errorf("expected ownerReferences array")
	}
	names := map[ownerKey]bool{}
	uids := map[string]bool{}
	controller := false
	for _, v := range refs {
		ref, _ := v.(map[string]any)
		for key, item := range ref {
			switch key {
			case "name", "apiVersion", "kind", "uid":
			case "controller", "blockOwnerDeletion":
				if _, ok := item.(bool); !ok {
					return fmt.Errorf("invalid owner flag")
				}
			default:
				return fmt.Errorf("unknown owner reference property")
			}
		}
		name, _ := ref["name"].(string)
		version, _ := ref["apiVersion"].(string)
		kind, _ := ref["kind"].(string)
		uid, _ := ref["uid"].(string)
		if !validObjectName(name) || validateKind(operation{version: version, kind: kind}) != nil || uid == "" {
			return fmt.Errorf("invalid owner identity")
		}
		key := ownerKey{schemeGroup(version), kind, name}
		if names[key] || uids[uid] || controller && ref["controller"] == true {
			return fmt.Errorf("ambiguous owner references")
		}
		names[key], uids[uid] = true, true
		controller = controller || ref["controller"] == true
	}
	return nil
}

func typedCreated(target Resource, name string, options CreateOptions, raw []byte) (*Object, error) {
	doc, err := childJSON(raw)
	if err != nil {
		return nil, err
	}
	meta, _ := doc["metadata"].(map[string]any)
	for _, identity := range []struct {
		fields map[string]any
		keys   []string
	}{
		{doc, []string{"apiVersion", "kind", "metadata"}},
		{meta, []string{"name", "namespace", "generateName", "uid", "resourceVersion"}},
	} {
		for field := range identity.fields {
			for _, key := range identity.keys {
				if field != key && strings.EqualFold(field, key) {
					return nil, fmt.Errorf("ambiguous create response identity")
				}
			}
		}
	}
	actual, _ := meta["name"].(string)
	prefix := options.GenerateName
	if generated, ok := meta["generateName"]; ok && generated != prefix {
		return nil, fmt.Errorf("unexpected generateName")
	}
	if !validObjectName(actual) || (prefix == "" && name != actual) || (prefix != "" && (actual == prefix || !strings.HasPrefix(actual, prefix))) {
		return nil, fmt.Errorf("unexpected created object name")
	}
	uid, _ := meta["uid"].(string)
	rv, hasVersion := meta["resourceVersion"]
	version, _ := rv.(string)
	ns, present := meta["namespace"]
	if doc["apiVersion"] != target.Version || doc["kind"] != target.Kind || (present || target.Namespace != "") && ns != target.Namespace ||
		uid == "" || (version == "" && (!options.DryRun || hasVersion && rv != "")) {
		return nil, fmt.Errorf("invalid created identity or revision")
	}
	b := Binding{resource: target}
	return b.decode(raw, false)
}
