package main

import (
	"encoding/json"
	"testing"
	"time"
)

// Callback bodies are detached. Even a callback that writes through its
// argument must not change the baseline for identity and error checks.
func TestClientTransformIsolation(t *testing.T) {
	target := resourceTarget{kind: "Scale", version: "autoscaling/v1"}
	op := operation{verb: "update", version: "apps/v1", kind: "Deployment", namespace: "dev", name: "app", subresource: "scale", transforms: &clientTransforms{}}
	const raw = `{"apiVersion":"autoscaling/v1","kind":"Scale","metadata":{"name":"app","namespace":"dev","resourceVersion":"42"},"spec":{"replicas":1}}`
	original := []byte(raw)
	op.transforms.request = func(actual clientTransformTarget, in json.RawMessage) (json.RawMessage, error) {
		if actual.parent.Kind != "Deployment" || actual.subresource != "scale" || actual.name != "app" {
			t.Fatal(actual)
		}
		in[0] = 'x'
		return []byte(raw), nil
	}
	if _, err := op.transformBody(target, original); err != nil || string(original) != raw {
		t.Fatalf("request changed: %v", err)
	}
	const failure = `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Conflict","code":409,"message":"original"}`
	observed := transformedReply{wire: 409, code: 409, retryAfter: time.Second, body: []byte(failure)}
	prior := &APIError{HTTPCode: 409, Code: 409, Reason: "Conflict", Message: "original", RetryAfter: time.Second, structured: true}
	op.transforms.response = func(_ clientTransformTarget, r transformedReply) (json.RawMessage, error) {
		if r.wire != 409 || r.code != 409 || r.retryAfter != time.Second {
			t.Fatal("missing error information")
		}
		r.body[0] = 'x'
		return []byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","code":409,"reason":"Conflict","message":"masked"}`), nil
	}
	_, err := op.transformReply(target, observed, prior)
	got, ok := err.(*APIError)
	if !ok || got.Message != "masked" || got.HTTPCode != 409 || got.RetryAfter != time.Second || prior.Message != "original" || string(observed.body) != failure {
		t.Fatalf("unexpected error transform: %v", err)
	}
}
