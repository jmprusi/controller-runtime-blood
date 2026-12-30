package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	admission "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestWebhookRequestMetadata(t *testing.T) {
	r := httptest.NewRequest("POST", "/audit-greetings?dryRun=true&dryRun=false", nil)
	r.Host = "admission.example"
	r.Header.Set("authorization", "private bearer")
	r.Header.Set("Cookie", "private")
	r.Header.Set("X-Api-Key", "private")
	r.Header.Add("audit-id", "a")
	r.Header.Add("AUDIT-ID", "b")
	ctx := webhookRequest(r, "/audit-greetings")
	if ctx.Method != "POST" || ctx.Path != "/audit-greetings" || ctx.Host != "admission.example" || ctx.RawQuery != "dryRun=true&dryRun=false" {
		t.Fatal("unexpected context")
	}
	if len(ctx.headers) != 1 || !slices.Equal(ctx.HeaderValues("aUdit-Id"), []string{"a", "b"}) {
		t.Fatal("header allowlist or order ignored")
	}
	ctx.HeaderValues("Audit-ID")[0] = "changed"
	r.Header.Set("Audit-ID", "changed")
	if ctx.Header("audit-id") != "a" {
		t.Fatal("header alias escaped")
	}
	if legacyWebhook(nil) != nil {
		t.Fatal("nil handler unexpectedly accepted")
	}
	wrap := legacyWebhook(func(path string, body []byte) (int, []byte) { return 200, append([]byte(path), body...) })
	if code, body := wrap(context.Background(), ctx, []byte("{}")); code != 200 || string(body) != "/audit-greetings{}" {
		t.Fatal("legacy handler adapter")
	}
}

func TestAdmissionRequestAttributesAndAudit(t *testing.T) {
	const input = `{"apiVersion":"admission.k8s.io/v1","kind":"AdmissionReview","request":{"uid":"opaque/1","operation":"UPDATE","kind":{"group":"lab.example","version":"v1","kind":"Greeting"},"resource":{"group":"lab.example","version":"v1","resource":"greetings"},"name":"private","namespace":"private","dryRun":false,"requestKind":{"group":"lab.example","version":"v1beta1","kind":"Greeting"},"requestResource":{"group":"lab.example","version":"v1beta1","resource":"greetings"},"requestSubResource":"private","subResource":"status","userInfo":{"username":"private","uid":"private","groups":["system:authenticated","system:serviceaccounts"],"extra":{"private":["a","b"]}},"options":{"marker":9007199254740993},"object":{"apiVersion":"lab.example/v1","kind":"Greeting","spec":{"message":"private"}},"oldObject":{"apiVersion":"lab.example/v1","kind":"Greeting"}}}`
	kind := metav1.GroupVersionKind{Group: "lab.example", Version: "v1", Kind: "Greeting"}
	code, raw := AdmissionWebhook([]byte(input), kind, "greetings", func(r *admission.AdmissionRequest) admission.AdmissionResponse {
		if r.DryRun == nil || *r.DryRun || r.UserInfo.Username != "private" || r.UserInfo.UID != "private" || len(r.UserInfo.Extra["private"]) != 2 ||
			r.RequestKind == nil || r.RequestKind.Version != "v1beta1" || r.RequestResource == nil || r.RequestResource.Resource != "greetings" ||
			r.RequestSubResource != "private" || r.SubResource != "status" || string(r.Options.Raw) != `{"marker":9007199254740993}` {
			t.Fatal("missing admission attributes")
		}
		return auditGreeting(r, WebhookRequest{})
	})
	var answer admission.AdmissionReview
	if code != 200 || strings.Contains(string(raw), "private") || json.Unmarshal(raw, &answer) != nil || answer.Response == nil {
		t.Fatal("unexpected admission review")
	}
	tags := answer.Response.AuditAnnotations
	if !answer.Response.Allowed || answer.Response.UID != "opaque/1" || tags["source"] != "converted" || tags["dry-run"] != "false" || tags["subject"] != "service-account" || tags["old-object"] != "present" || tags["options"] != "present" || tags["audit-id"] != "absent" {
		t.Fatal("missing audit categories")
	}
}
