package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func (op operation) validateWriteOptions() error {
	if op.patchType != "" && (op.verb != "patch" || op.patchType != "json" && op.patchType != "merge" && op.patchType != "strategic") {
		return fmt.Errorf("invalid patch type")
	}
	if op.dryRun && !op.hasBody() && !op.deletes() {
		return fmt.Errorf("dry-run requires a write")
	}
	if v := op.fieldValidation; v != "" && (!op.hasBody() || (v != "Ignore" && v != "Warn" && v != "Strict")) {
		return fmt.Errorf("expected field validation Ignore, Warn or Strict on a body write")
	}
	if op.deleteOptions != nil && !op.deletes() {
		return fmt.Errorf("delete options require delete")
	}
	if op.verb == "delete-collection" && (op.resourceVersion != "" || op.limit != "" || op.continuation != "" ||
		op.deleteOptions != nil && op.deleteOptions.Preconditions != nil) {
		return fmt.Errorf("collection deletion does not accept a single identity or pagination")
	}
	return nil
}

// A nil options pointer preserves the original bodyless DELETE. The grace
// period is a pointer so an explicit zero is distinct from an omitted value.
func (op *operation) setDeleteOption(flag, value string) error {
	if op.deleteOptions == nil {
		op.deleteOptions = &metav1.DeleteOptions{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "DeleteOptions"}}
	}
	opts := op.deleteOptions
	switch flag {
	case "--precondition-uid", "--precondition-resource-version":
		if value == "" || !utf8.ValidString(value) || strings.IndexFunc(value, func(r rune) bool { return r < 32 || r == 127 }) >= 0 {
			return fmt.Errorf("invalid %s", flag)
		}
		if opts.Preconditions == nil {
			opts.Preconditions = &metav1.Preconditions{}
		}
		if flag == "--precondition-uid" {
			uid := types.UID(value)
			opts.Preconditions.UID = &uid
		} else {
			opts.Preconditions.ResourceVersion = &value
		}
	case "--propagation-policy":
		policy := metav1.DeletionPropagation(value)
		switch policy {
		case metav1.DeletePropagationOrphan, metav1.DeletePropagationBackground, metav1.DeletePropagationForeground:
			opts.PropagationPolicy = &policy
		default:
			return fmt.Errorf("invalid propagation policy")
		}
	case "--grace-period-seconds":
		n, err := strconv.ParseUint(value, 10, 63)
		if err != nil {
			return fmt.Errorf("invalid grace period")
		}
		seconds := int64(n)
		opts.GracePeriodSeconds = &seconds
	default:
		return fmt.Errorf("unknown delete option %q", flag)
	}
	return nil
}

// Validate operation structure without decoding any value into float64 or
// reserializing the input. The API server applies the original array in order.
func validateJSONPatch(body []byte) error {
	if !utf8.Valid(body) || !json.Valid(body) {
		return fmt.Errorf("invalid JSON patch")
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	if token, err := dec.Token(); err != nil || token != json.Delim('[') {
		return fmt.Errorf("expected a JSON patch array")
	}
	for i := 0; dec.More(); i++ {
		if err := validatePatchOperation(dec); err != nil {
			return fmt.Errorf("JSON patch operation %d: %w", i, err)
		}
	}
	return nil
}

func validatePatchOperation(dec *json.Decoder) error {
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return fmt.Errorf("expected an object")
	}
	fields := make(map[string]json.RawMessage, 4)
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return err
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return err
		}
		switch key {
		case "op", "path", "from", "value":
			name := key.(string)
			if _, ok := fields[name]; ok {
				return fmt.Errorf("duplicate %q", name)
			}
			fields[name] = raw
		}
	}
	if _, err := dec.Token(); err != nil {
		return err
	}
	var op string
	if err := json.Unmarshal(fields["op"], &op); err != nil {
		return fmt.Errorf("missing or invalid op")
	}
	path, ok := jsonPointer(fields["path"])
	if !ok {
		return fmt.Errorf("missing or invalid path")
	}
	switch op {
	case "add", "replace", "test":
		if fields["value"] == nil {
			return fmt.Errorf("%s requires value", op)
		}
	case "move", "copy":
		from, ok := jsonPointer(fields["from"])
		if !ok {
			return fmt.Errorf("%s requires a valid from pointer", op)
		}
		if op == "move" && strings.HasPrefix(path, from+"/") {
			return fmt.Errorf("cannot move into a descendant")
		}
	case "remove":
	default:
		return fmt.Errorf("unsupported op %q", op)
	}
	return nil
}

func jsonPointer(raw json.RawMessage) (string, bool) {
	var path *string
	if json.Unmarshal(raw, &path) != nil || path == nil || *path != "" && !strings.HasPrefix(*path, "/") {
		return "", false
	}
	for i := 0; i < len(*path); i++ {
		if (*path)[i] == '~' {
			i++
			if i == len(*path) || ((*path)[i] != '0' && (*path)[i] != '1') {
				return "", false
			}
		}
	}
	return *path, true
}
