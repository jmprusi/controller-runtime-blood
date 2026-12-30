package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	admission "k8s.io/api/admission/v1"
	extensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestAdmissionWebhookCallback(t *testing.T) {
	const input = `{"apiVersion":"admission.k8s.io/v1","kind":"AdmissionReview","request":{"uid":"opaque/1","operation":"UPDATE","kind":{"version":"v1","kind":"Pod"},"resource":{"version":"v1","resource":"pods"},"dryRun":true,"object":{"apiVersion":"v1","kind":"Pod"},"oldObject":{"apiVersion":"v1","kind":"Pod"}}}`
	const patch = `[{"op":"add","path":"/metadata/labels","value":{"test":"yes"}}]`
	kind := metav1.GroupVersionKind{Version: "v1", Kind: "Pod"}
	code, data := AdmissionWebhook([]byte(input), kind, "pods", func(req *admission.AdmissionRequest) admission.AdmissionResponse {
		if req.DryRun == nil || !*req.DryRun || len(req.OldObject.Raw) == 0 {
			t.Fatal("lost request fields")
		}
		req.UID = "changed"
		return admission.AdmissionResponse{Allowed: true, UID: "overridden", Patch: []byte(patch), Warnings: []string{"test"}}
	})
	var out admission.AdmissionReview
	if code != 200 || json.Unmarshal(data, &out) != nil || out.Response == nil || out.Request != nil {
		t.Fatalf("unexpected envelope: %d %s", code, data)
	}
	answer := out.Response
	if answer.UID != "opaque/1" || !answer.Allowed || answer.PatchType == nil || *answer.PatchType != admission.PatchTypeJSONPatch ||
		string(answer.Patch) != patch || len(answer.Warnings) != 1 || answer.Warnings[0] != "test" {
		t.Fatalf("unexpected response %s", data)
	}
	for _, bad := range []string{
		"", input + "{}", strings.Replace(input, "opaque/1", "", 1), strings.Replace(input, "UPDATE", "WRONG", 1),
		strings.Replace(input, "pods", "deployments", 1), strings.Replace(input, `"oldObject":{"apiVersion":"v1"`, `"oldObject":{"apiVersion":"v2"`, 1),
	} {
		if code, _ := AdmissionWebhook([]byte(bad), kind, "pods", nil); code != 400 {
			t.Errorf("accepted malformed admission: %d", code)
		}
	}
}

func TestConversionWebhookPreservesIdentity(t *testing.T) {
	const input = `{"apiVersion":"apiextensions.k8s.io/v1","kind":"ConversionReview","request":{"uid":"abc","desiredAPIVersion":"lab/v2","objects":[{"apiVersion":"lab/v1","kind":"Widget","metadata":{"name":"first","uid":"a"}},{"apiVersion":"lab/v1","kind":"Widget","metadata":{"name":"second","uid":"b"}}]}}`
	versions := []string{"lab/v1", "lab/v2"}
	count := 0
	code, data := ConversionWebhook([]byte(input), "Widget", versions, func(fields map[string]json.RawMessage, source, target string) error {
		count++
		if count == 2 {
			fields["metadata"] = []byte(`{"name":"other"}`)
		}
		return nil
	})
	var result extensions.ConversionReview
	if code != 200 || json.Unmarshal(data, &result) != nil || result.Response == nil || result.Response.UID != "abc" ||
		len(result.Response.ConvertedObjects) != 0 || result.Response.Result.Status != "Failure" || count != 2 {
		t.Fatalf("expected an atomic failure, got %d %s", code, data)
	}
}

func TestGreetingWebhookReview(t *testing.T) {
	const obj = `{"apiVersion":"lab.example/v1","kind":"Greeting","metadata":{"name":"hello","uid":"x"},"spec":{"message":"🩸","large":12345678901234567890123}}`
	input := `{"apiVersion":"apiextensions.k8s.io/v1","kind":"ConversionReview","request":{"uid":"x","desiredAPIVersion":"lab.example/v1beta1","objects":[` + obj + `]},"response":{"uid":"","convertedObjects":null,"result":{"metadata":{}}}}`
	code, data := reviewWebhook("/convert-greetings", []byte(input))
	if code != 200 || !bytes.Contains(data, []byte(`"text":"🩸"`)) || !bytes.Contains(data, []byte(`"large":12345678901234567890123`)) {
		t.Fatalf("unexpected conversion %d %s", code, data)
	}
	if code, _ := reviewWebhook("/other", nil); code != 404 {
		t.Fatalf("unexpected route status %d", code)
	}
}
