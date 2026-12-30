package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
)

// The command wires ordinary callbacks to a single stdin document. This
// keeps original and replacement payloads out of command-line arguments.
func (op *operation) readTransforms(body []byte) ([]byte, error) {
	if _, err := transformDocument(body); err != nil {
		return nil, err
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(body, &fields) != nil || fields == nil {
		return nil, errTransformation
	}
	for key, want := range map[string]bool{"request": op.hasBody(), "replacement": op.interceptRequest, "response": op.interceptResponse} {
		if _, ok := fields[key]; ok != want {
			return nil, errTransformation
		}
	}
	t := &clientTransforms{}
	if op.interceptRequest {
		t.request = func(clientTransformTarget, json.RawMessage) (json.RawMessage, error) {
			return fields["replacement"], nil
		}
	}
	if op.interceptResponse {
		t.response = func(clientTransformTarget, transformedReply) (json.RawMessage, error) { return fields["response"], nil }
	}
	for k := range fields {
		if k != "request" && k != "replacement" && k != "response" {
			return nil, errTransformation
		}
	}
	op.transforms = t
	return fields["request"], nil
}

type redactedLogs struct{ out io.Writer }

func (w redactedLogs) Write(p []byte) (int, error) {
	next := bytes.Clone(p)
	for i, c := range next {
		if c != '\n' && c != '\r' {
			next[i] = '*'
		}
	}
	return w.out.Write(next)
}

func redactStreamError(err error) error {
	if err == nil {
		return nil
	}
	var api *APIError
	if !errors.As(err, &api) {
		return errors.New("intercepted stream failed")
	}
	masked := *api
	masked.Message = "[redacted]"
	if !api.structured {
		masked.Reason = ""
	}
	return &masked
}

func redactFrame(scope Resource, action string, object, raw json.RawMessage) (json.RawMessage, error) {
	if action == "BOOKMARK" {
		return raw, nil
	}
	doc, err := transformObject(object)
	if err != nil {
		return nil, err
	}
	meta, ok := doc["metadata"].(map[string]any)
	name, _ := meta["name"].(string)
	ns, _ := meta["namespace"].(string)
	uid, _ := meta["uid"].(string)
	rv, _ := meta["resourceVersion"].(string)
	if !ok || !validObjectName(name) || !scope.acceptsNamespace(ns) || uid == "" || rv == "" || doc["apiVersion"] != scope.Version || doc["kind"] != scope.Kind {
		return nil, errTransformation
	}
	data, present := doc["data"]
	if !present {
		return raw, nil
	}
	fields, ok := data.(map[string]any)
	if !ok {
		return nil, errTransformation
	}
	if _, ok := fields["secret"]; !ok {
		return raw, nil
	}
	fields["secret"] = "[redacted]"
	var frame map[string]json.RawMessage
	if json.Unmarshal(raw, &frame) != nil {
		return nil, errTransformation
	}
	frame["object"], err = json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	return json.Marshal(frame)
}
