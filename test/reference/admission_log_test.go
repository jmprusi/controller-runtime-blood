package main

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	admission "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestAdmissionLogs(t *testing.T) {
	const uid = "01234567-89AB-CDEF-abcd-000000000001"
	const input = `{"apiVersion":"admission.k8s.io/v1","kind":"AdmissionReview","request":{"uid":"%s","operation":"DELETE","kind":{"version":"v1","kind":"Pod"},"name":"private"}}`
	kind := metav1.GroupVersionKind{Version: "v1", Kind: "Pod"}
	logs := make(chan AdmissionLog, 1)
	handler := (WebhookServer{AdmissionLogs: logs}).withAdmissionLogs(t.Context(),
		func(_ context.Context, req WebhookRequest, body []byte) (int, []byte) {
			return req.AdmissionWebhook(body, kind, "pods", func(req *admission.AdmissionRequest) admission.AdmissionResponse {
				req.Kind.Kind = "changed"
				req.Operation = "changed"
				req.UID = "changed"
				return admission.AdmissionResponse{Warnings: []string{"private"}}
			})
		})
	check := func(id string, want int) {
		t.Helper()
		code, data := handler(t.Context(), WebhookRequest{}, []byte(fmt.Sprintf(input, id)))
		if code != want || code == 200 && !strings.Contains(string(data), id) {
			t.Fatalf("unexpected response %d %q", code, data)
		}
	}
	check("", 400)
	if len(logs) != 0 {
		t.Fatal("logged invalid review")
	}
	check(uid, 200)
	check(uid, 200) // The second event must drop while full, never block.
	if len(logs) != 1 {
		t.Fatal("missing admission log")
	}
	first := <-logs
	if !reflect.DeepEqual(first, AdmissionLog{Event: "admission", AdmissionID: "a-1", UID: uid, Operation: "DELETE", APIVersion: "v1", Kind: "Pod"}) {
		t.Fatalf("unexpected record %#v", first)
	}
	check("private", 200)
	if len(logs) != 1 {
		t.Fatal("missing redacted admission log")
	}
	second := <-logs
	if second.UID != "" || second.AdmissionID == first.AdmissionID {
		t.Fatalf("unexpected redaction %#v", second)
	}
	close(logs)
	check(uid, 200)
}

func TestAdmissionLogsInvalidDecision(t *testing.T) {
	logs := make(chan AdmissionLog, 1)
	req := WebhookRequest{admissions: &admissionLogger{sink: logs}}
	code, _ := req.AdmissionWebhook([]byte(`{"apiVersion":"admission.k8s.io/v1","kind":"AdmissionReview","request":{"uid":"x","operation":"DELETE","kind":{"version":"v1","kind":"Pod"}}}`),
		metav1.GroupVersionKind{Version: "v1", Kind: "Pod"}, "pods", func(*admission.AdmissionRequest) admission.AdmissionResponse {
			return admission.AdmissionResponse{Allowed: true, Patch: []byte("invalid")}
		})
	if code != 500 || len(logs) != 0 {
		t.Fatal("invalid patch must not log a decision")
	}
}
