package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"unicode/utf8"
)

// PatchObserved sends one merge patch, conditional on the observed revision.
// Pass an object (including json.RawMessage for existing JSON). The caller
// decides whether a conflict warrants a new read and a recomputed patch.
func (c *OperatorClient) PatchObserved(ctx context.Context, obj *Object, changes any) error {
	if obj == nil || obj.UID == "" || obj.ResourceVersion == "" || !utf8.ValidString(string(obj.UID)) || !utf8.ValidString(obj.ResourceVersion) {
		return fmt.Errorf("patch requires UID and resourceVersion")
	}
	data, err := json.Marshal(changes)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	value, err := patchValue(dec)
	if err != nil {
		return err
	}
	patch, ok := value.(map[string]any)
	if !ok {
		return fmt.Errorf("expected a merge patch object")
	}
	_, err = c.patchObservedFields(ctx, obj, patch)
	return err
}

// Use a checked observation and a private copy of the caller's fields.
func (c *OperatorClient) patchObservedFields(ctx context.Context, obj *Object, patch map[string]any) ([]byte, error) {
	for _, key := range []string{"apiVersion", "kind"} {
		if _, ok := patch[key]; ok {
			return nil, fmt.Errorf("observed patch cannot set %s", key)
		}
	}
	meta := map[string]any{}
	if raw, present := patch["metadata"]; present {
		var ok bool
		meta, ok = raw.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("expected a metadata object")
		}
	}
	for _, key := range []string{"name", "namespace", "generateName", "uid", "resourceVersion"} {
		if _, ok := meta[key]; ok {
			return nil, fmt.Errorf("observed patch cannot set metadata.%s", key)
		}
	}
	meta["resourceVersion"] = obj.ResourceVersion
	patch["metadata"] = meta
	return c.Execute(ctx, operationFor(obj, "patch"), patch)
}

// Read the single value emitted by json.Marshal, rejecting duplicate decoded
// keys at every depth. UseNumber keeps large integers and decimals exact.
func patchValue(dec *json.Decoder) (any, error) {
	token, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch token {
	case json.Delim('{'):
		object := make(map[string]any)
		for dec.More() {
			key, err := dec.Token()
			if err != nil {
				return nil, err
			}
			name := key.(string)
			if _, duplicate := object[name]; duplicate {
				return nil, fmt.Errorf("duplicate merge patch field")
			}
			object[name], err = patchValue(dec)
			if err != nil {
				return nil, err
			}
		}
		_, err = dec.Token()
		return object, err
	case json.Delim('['):
		items := []any{}
		for dec.More() {
			value, err := patchValue(dec)
			if err != nil {
				return nil, err
			}
			items = append(items, value)
		}
		_, err = dec.Token()
		return items, err
	default:
		return token, nil
	}
}
