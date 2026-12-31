package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"
)

// ApplyOptions identifies the field owner. Force explicitly takes ownership
// of conflicting fields. DryRun asks the server to preview the operation.
type ApplyOptions struct {
	FieldManager string
	Force        bool
	DryRun       bool
	// Explicit only. Dedicated apply ignores the client's field validation default.
	FieldValidation string // "", "Ignore", "Warn", or "Strict"
}

// ApplyObject submits the complete field set owned by this manager. Pass a
// JSON object with optional metadata.labels and metadata.annotations. Identity
// comes from the resource and name. Conflicts go directly back to the caller.
func (c *OperatorClient) ApplyObject(ctx context.Context, resource Resource, name string, fields any, options ApplyOptions) (*Object, error) {
	op := operation{verb: "apply", version: resource.Version, kind: resource.Kind, namespace: resource.Namespace, name: name}
	return c.apply(ctx, op, nil, fields, options)
}

// ApplyStatus submits only the status value to /status, conditional on the
// observed resourceVersion. Even Force cannot override the revision guard.
func (c *OperatorClient) ApplyStatus(ctx context.Context, observed *Object, status any, options ApplyOptions) (*Object, error) {
	if observed == nil || observed.UID == "" || observed.ResourceVersion == "" ||
		!utf8.ValidString(string(observed.UID)) || !utf8.ValidString(observed.ResourceVersion) {
		return nil, fmt.Errorf("status apply requires UID and resourceVersion")
	}
	op := operationFor(observed, "apply")
	op.status = true
	return c.apply(ctx, op, observed, status, options)
}

func (c *OperatorClient) apply(ctx context.Context, op operation, observed *Object, fields any, options ApplyOptions) (*Object, error) {
	manager := options.FieldManager
	if strings.TrimSpace(manager) == "" || !utf8.ValidString(manager) || len(manager) > 128 ||
		strings.IndexFunc(manager, func(r rune) bool { return r < 32 || r == 127 }) >= 0 {
		return nil, fmt.Errorf("invalid apply field manager")
	}
	op.fieldManager, op.force, op.dryRun, op.fieldValidation = manager, options.Force, options.DryRun, options.FieldValidation
	raw, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	values, err := childJSON(raw)
	if err != nil {
		return nil, err
	}
	meta := map[string]any{"name": op.name}
	if op.namespace != "" {
		meta["namespace"] = op.namespace
	}
	if observed != nil {
		meta["resourceVersion"] = observed.ResourceVersion
		values = map[string]any{"status": values}
	} else if err := applyMetadata(values, meta); err != nil {
		return nil, err
	}
	values["apiVersion"], values["kind"], values["metadata"] = op.version, op.kind, meta
	reply, err := c.execute(ctx, op, values)
	if err != nil {
		return nil, err
	}
	return appliedObject(op, observed, reply)
}

func applyMetadata(fields, meta map[string]any) error {
	for key, value := range fields {
		switch strings.ToLower(key) {
		case "kind", "apiversion", "status":
			return fmt.Errorf("cannot supply %s in apply fields", key)
		case "metadata":
			attrs, ok := value.(map[string]any)
			if !ok || key != "metadata" {
				return fmt.Errorf("expected a metadata object")
			}
			for field, values := range attrs {
				entries, ok := values.(map[string]any)
				if !ok || field != "labels" && field != "annotations" {
					return fmt.Errorf("apply metadata accepts only labels and annotations")
				}
				for _, v := range entries {
					if _, ok := v.(string); !ok {
						return fmt.Errorf("expected strings in metadata.%s", field)
					}
				}
				meta[field] = entries
			}
		}
	}
	return nil
}

func appliedObject(op operation, observed *Object, raw []byte) (*Object, error) {
	doc, err := childJSON(raw)
	if err != nil {
		return nil, err
	}
	meta, _ := doc["metadata"].(map[string]any)
	ns, present := meta["namespace"]
	uid, _ := meta["uid"].(string)
	rv, hasVersion := meta["resourceVersion"]
	version, _ := rv.(string)
	if doc["apiVersion"] != op.version || doc["kind"] != op.kind || meta["name"] != op.name ||
		(present || op.namespace != "") && ns != op.namespace || uid == "" ||
		observed != nil && uid != string(observed.UID) {
		return nil, fmt.Errorf("unexpected apply response identity")
	}
	// A dry-run create has no persisted version. Never invent one.
	if version == "" && (!op.dryRun || op.status || hasVersion && rv != "") {
		return nil, fmt.Errorf("missing apply response revision")
	}
	b := Binding{resource: Resource{op.version, op.kind, op.namespace}}
	obj, err := b.decode(raw, false)
	if err != nil {
		return nil, err
	}
	if obj.Name != op.name || obj.Namespace != op.namespace || string(obj.UID) != uid || obj.ResourceVersion != version {
		return nil, fmt.Errorf("ambiguous apply response identity")
	}
	return obj, nil
}
