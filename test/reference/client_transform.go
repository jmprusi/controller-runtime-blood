package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"
)

// Interception is downstream of defaults and discovery. Keep transport
// configuration and the URL out of the callback input.
type clientTransformTarget struct {
	parent                             Resource
	verb, name, subresource, patchType string
}
type transformedReply struct {
	wire, code int
	retryAfter time.Duration
	body       json.RawMessage
}
type clientTransforms struct {
	request  func(clientTransformTarget, json.RawMessage) (json.RawMessage, error)
	response func(clientTransformTarget, transformedReply) (json.RawMessage, error)
}

func (op operation) transformTarget() clientTransformTarget {
	sub := op.subresource
	if op.status {
		sub = "status"
	}
	return clientTransformTarget{Resource{op.version, op.kind, op.namespace}, op.verb, op.name, sub, op.patchType}
}

var errTransformation = errors.New("invalid client transformation")

func transformDocument(raw []byte) (any, error) {
	if len(raw) > apiBodyLimit || !utf8.Valid(raw) || !json.Valid(raw) {
		return nil, errTransformation
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	value, err := patchValue(d)
	if err != nil {
		return nil, errTransformation
	}
	return value, nil
}

func unambiguousTransformKeys(doc map[string]any, keys ...string) bool {
	for name := range doc {
		for _, k := range keys {
			if k != name && strings.EqualFold(name, k) {
				return false
			}
		}
	}
	return true
}

func transformObject(raw []byte) (map[string]any, error) {
	value, err := transformDocument(raw)
	doc, ok := value.(map[string]any)
	if err != nil || !ok || !unambiguousTransformKeys(doc, "apiVersion", "kind", "metadata", "status") {
		return nil, errTransformation
	}
	if value, exists := doc["metadata"]; exists {
		meta, ok := value.(map[string]any)
		if !ok || !unambiguousTransformKeys(meta, "name", "namespace", "uid", "resourceVersion", "generateName") {
			return nil, errTransformation
		}
	}
	return doc, nil
}

func unchangedFields(a, b map[string]any, keys ...string) bool {
	for _, k := range keys {
		x, xok := a[k]
		y, yok := b[k]
		if xok != yok || !reflect.DeepEqual(x, y) {
			return false
		}
	}
	return true
}

func (op operation) transformBody(target resourceTarget, raw []byte) ([]byte, error) {
	next, err := op.transforms.request(op.transformTarget(), bytes.Clone(raw))
	if err != nil {
		return nil, err
	}
	bodyOp := op
	bodyOp.version, bodyOp.kind = target.version, target.kind
	if bodyOp.validateBody(next) != nil {
		return nil, errTransformation
	}
	// JSON Patch is an explicit trusted array replacement. Its operations
	// are validated in full but may change the intent of the original patch.
	if op.patchType == "json" {
		if _, err := transformDocument(raw); err != nil {
			return nil, err
		}
		if _, err := transformDocument(next); err != nil {
			return nil, err
		}
		return next, nil
	}
	before, err := transformObject(raw)
	if err != nil {
		return nil, err
	}
	after, err := transformObject(next)
	if err != nil {
		return nil, err
	}
	if op.patchType == "strategic" {
		for _, doc := range []map[string]any{before, after} {
			for name := range doc {
				if strings.HasPrefix(name, "$") {
					return nil, errTransformation
				}
			}
		}
	}
	if op.status || op.subresource == "status" {
		delete(before, "status")
		delete(after, "status")
		if !reflect.DeepEqual(before, after) {
			return nil, errTransformation
		}
	} else if !unchangedFields(before, after, "apiVersion", "kind", "metadata", "status") {
		return nil, errTransformation
	}
	return next, nil
}

func (op operation) transformReply(target resourceTarget, actual transformedReply, failure error) ([]byte, error) {
	prior := actual.body
	actual.body = bytes.Clone(prior)
	next, err := op.transforms.response(op.transformTarget(), actual)
	if err != nil {
		return nil, err
	}
	a, err := transformObject(prior)
	if err != nil {
		return nil, err
	}
	b, err := transformObject(next)
	if err != nil {
		return nil, err
	}
	if failure != nil {
		api, ok := failure.(*APIError)
		status, valid := decodeAPIStatus(next)
		if !ok || !api.structured || !valid || status.APIVersion != "v1" || status.Status != "Failure" || status.Code < 400 || status.Code > 599 {
			return nil, errTransformation
		}
		for _, doc := range []map[string]any{a, b} {
			if v, ok := doc["message"]; ok {
				if _, ok := v.(string); !ok {
					return nil, errTransformation
				}
			}
			delete(doc, "message")
		}
		if !reflect.DeepEqual(a, b) {
			return nil, errTransformation
		}
		// Never mutate an upstream error or manufacture a successful result.
		copy := *api
		copy.Message = status.Message
		return nil, &copy
	}
	meta, ok := a["metadata"].(map[string]any)
	ns, _ := meta["namespace"].(string)
	name, _ := meta["name"].(string)
	if !ok || !validObjectName(name) || ns != op.namespace || (op.name != "" && name != op.name) ||
		a["apiVersion"] != target.version || a["kind"] != target.kind || !unchangedFields(a, b, "apiVersion", "kind", "metadata") {
		return nil, errTransformation
	}
	return next, nil
}
