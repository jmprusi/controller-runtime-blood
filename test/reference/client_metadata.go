package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	metadataVersion    = "meta.k8s.io/v1"
	metadataKind       = "PartialObjectMetadata"
	metadataListKind   = metadataKind + "List"
	metadataAccept     = "application/json;as=" + metadataKind + ";g=meta.k8s.io;v=v1,application/json"
	metadataListAccept = "application/json;as=" + metadataListKind + ";g=meta.k8s.io;v=v1,application/json"
)

func (op operation) validateMetadata() error {
	if op.verb != "get" && op.verb != "list" && op.verb != "watch" || op.status || op.subresource != "" {
		return fmt.Errorf("metadata-only requires get, list or watch on a root resource")
	}
	return nil
}

// Status messages, unknown reasons and malformed payload diagnostics can echo
// arbitrary content. Preserve only machine-readable status and retry information.
func metadataError(err error) error {
	if err == nil {
		return nil
	}
	var discovery *discoveryError
	if errors.As(err, &discovery) {
		return &discoveryError{metadataError(discovery.error)}
	}
	var status *APIError
	if errors.As(err, &status) {
		safe := *status
		safe.Message = "metadata request failed"
		safe.Details = nil
		if status.Details != nil && status.Details.RetryAfterSeconds > 0 {
			safe.Details = &metav1.StatusDetails{RetryAfterSeconds: status.Details.RetryAfterSeconds}
		}
		switch safe.Reason {
		case "Unauthorized", "Forbidden", "NotFound", "AlreadyExists", "Conflict", "Gone", "Invalid",
			"ServerTimeout", "StorageReadError", "Timeout", "TooManyRequests", "BadRequest",
			"MethodNotAllowed", "NotAcceptable", "RequestEntityTooLarge", "UnsupportedMediaType",
			"InternalError", "Expired", "ServiceUnavailable":
		default:
			safe.Reason = ""
		}
		return &safe
	}
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded, io.EOF, io.ErrUnexpectedEOF} {
		if errors.Is(err, cause) {
			return cause
		}
	}
	if watchTransportFailure(err) {
		return fmt.Errorf("metadata connection interrupted: %w", io.ErrUnexpectedEOF)
	}
	return fmt.Errorf("invalid metadata response")
}

func metadataListType(scope Resource, listKind, version, kind string) bool {
	if listKind == "" {
		listKind = scope.Kind + "List"
	}
	return version == metadataVersion && kind == metadataListKind || version == scope.Version && kind == listKind
}

// kube-apiserver sends explicit null items for an empty metadata projection.
// Only inspect the raw member on a nil slice so a missing member remains an
// error, and nonempty lists retain their single decoding pass.
func validMetadataItems(version, kind string, items []json.RawMessage, body []byte) bool {
	if items != nil {
		return true
	}
	if version != metadataVersion || kind != metadataListKind {
		return false
	}
	var envelope struct {
		Items json.RawMessage `json:"items"`
	}
	return json.Unmarshal(body, &envelope) == nil && string(envelope.Items) == "null"
}

// Partial and full responses are both valid. Always rebuild the projection,
// even if a server claims the response contains only metadata. Keep the
// original GVK on the internal object for owner references and writes.
func metadataObject(scope Resource, raw json.RawMessage, listItem, bookmark bool) (*Object, error) {
	var item struct {
		APIVersion json.RawMessage `json:"apiVersion"`
		Kind       json.RawMessage `json:"kind"`
		Metadata   json.RawMessage `json:"metadata"`
	}
	if json.Unmarshal(raw, &item) != nil {
		return nil, fmt.Errorf("invalid metadata object")
	}
	optional := listItem || bookmark && item.APIVersion == nil && item.Kind == nil
	matches := func(field json.RawMessage, want string) bool {
		var got string
		return optional && field == nil || json.Unmarshal(field, &got) == nil && got == want
	}
	if !(matches(item.APIVersion, scope.Version) && matches(item.Kind, scope.Kind) ||
		matches(item.APIVersion, metadataVersion) && matches(item.Kind, metadataKind)) {
		return nil, fmt.Errorf("unexpected metadata type")
	}
	var meta metav1.ObjectMeta
	if json.Unmarshal(item.Metadata, &meta) != nil || meta.Generation < 0 || meta.ResourceVersion == "" ||
		(!bookmark && meta.UID == "") || ((!bookmark || meta.Name != "") && !validObjectName(meta.Name)) ||
		((!bookmark || meta.Namespace != "") && !scope.acceptsNamespace(meta.Namespace)) {
		return nil, fmt.Errorf("invalid metadata identity or revision")
	}
	body, err := json.Marshal(struct {
		metav1.TypeMeta
		Metadata json.RawMessage `json:"metadata"`
	}{metav1.TypeMeta{APIVersion: metadataVersion, Kind: metadataKind}, item.Metadata})
	if err != nil {
		return nil, err
	}
	return &Object{
		TypeMeta:   metav1.TypeMeta{APIVersion: scope.Version, Kind: scope.Kind},
		ObjectMeta: meta, Raw: body,
	}, nil
}

func (c *apiClient) getMetadata(ctx context.Context, op operation) (*Object, error) {
	path, err := c.resolve(ctx, op)
	if err != nil {
		return nil, metadataError(err)
	}
	raw, err := c.callWithAccept(ctx, http.MethodGet, path, "", metadataAccept, nil, nil)
	if err != nil {
		return nil, err
	}
	obj, err := metadataObject(Resource{op.version, op.kind, op.namespace}, raw, false, false)
	if err != nil || obj.Name != op.name {
		return nil, fmt.Errorf("unexpected object metadata")
	}
	return obj, nil
}

func (c *apiClient) executeMetadata(ctx context.Context, op operation, out io.Writer) error {
	switch op.verb {
	case "get":
		obj, err := c.getMetadata(ctx, op)
		if err != nil {
			return err
		}
		return writeJSON(out, obj.Raw)
	case "list":
		result, err := c.readList(ctx, op, op.allPages)
		if err != nil {
			return err
		}
		return result.write(out)
	}
	target, discovery, err := c.resolveTarget(ctx, op)
	if err != nil {
		return err
	}
	path := target.path
	scope := collectionScope(discovery, op)
	encoder := json.NewEncoder(out)
	_, err = c.callWithAccept(ctx, http.MethodGet, path+"?"+op.query(), "", metadataAccept, nil, func(in io.Reader) error {
		return watchJSON(in, func(action string, raw, _ json.RawMessage) error {
			obj, err := metadataObject(scope, raw, false, action == "BOOKMARK")
			if err != nil {
				return err
			}
			return encoder.Encode(struct {
				Type   string          `json:"type"`
				Object json.RawMessage `json:"object"`
			}{action, obj.Raw})
		})
	})
	return err
}
