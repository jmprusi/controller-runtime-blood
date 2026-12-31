package main

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	admission "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var loggedPod = metav1.GroupVersionKind{Version: "v1", Kind: "Pod"}

func loggedDelete(uid string) []byte {
	return []byte(fmt.Sprintf(`{"apiVersion":"admission.k8s.io/v1","kind":"AdmissionReview","request":{"uid":%q,"operation":"DELETE","kind":{"version":"v1","kind":"Pod"},"name":"private","userInfo":{"username":"private"}}}`, uid))
}

func TestAdmissionDecisionLogScope(t *testing.T) {
	sink := make(chan AdmissionLog, 1)
	base := map[string]string{"handler": "pods"}
	var calls int
	server := WebhookServer{AdmissionLogs: sink, AdmissionLogConstructor: func(info AdmissionLogInfo) AdmissionLogPlan {
		calls++
		if info != (AdmissionLogInfo{Operation: "DELETE", APIVersion: "v1", Kind: "Pod"}) {
			t.Fatalf("unexpected input %#v", info)
		}
		return AdmissionLogPlan{Fields: base}
	}}
	var previous *AdmissionDecisionLog
	serve := func(_ context.Context, req WebhookRequest, body []byte) (int, []byte) {
		return req.AdmissionWebhookWithLog(body, loggedPod, "pods", func(r *admission.AdmissionRequest, d *AdmissionDecisionLog) admission.AdmissionResponse {
			if previous != nil && previous.AddFields(map[string]string{"stale": "yes"}) {
				t.Fatal("closed scope modified")
			}
			if d != nil {
				if calls == 0 {
					t.Fatal("constructor ran late")
				}
				base["handler"] = "changed"
				tags := map[string]string{"policy": "deny"}
				if !d.AddFields(tags) {
					t.Fatal("valid fields dropped")
				}
				tags["policy"] = "changed"
				previous = d
			}
			r.Kind.Kind = "private"
			return admission.AdmissionResponse{Warnings: []string{"private"}}
		})
	}
	wrapped := server.withAdmissionLogs(t.Context(), serve)
	if code, _ := wrapped(t.Context(), WebhookRequest{}, loggedDelete("")); code != 400 || calls != 0 {
		t.Fatal("invalid review reached logger")
	}
	if code, _ := wrapped(t.Context(), WebhookRequest{}, loggedDelete("private")); code != 200 || calls != 1 || len(sink) != 1 {
		t.Fatal("missing decision")
	}
	got := <-sink
	if !maps.Equal(got.Fields, map[string]string{"handler": "pods", "policy": "deny"}) || got.Kind != "Pod" || got.Allowed || got.UID != "" {
		t.Fatal(got)
	}
	previous.Disable()
	if code, _ := wrapped(t.Context(), WebhookRequest{}, loggedDelete("private")); code != 200 || calls != 2 || len(sink) != 1 {
		t.Fatal("reused decision")
	}
	second := <-sink
	if second.AdmissionID == got.AdmissionID || second.Fields["handler"] != "changed" {
		t.Fatal(second)
	}
	server.AdmissionLogs = nil
	if code, _ := server.withAdmissionLogs(t.Context(), serve)(t.Context(), WebhookRequest{}, loggedDelete("private")); code != 200 || calls != 2 {
		t.Fatal("no sink")
	}
	legacy, err := json.Marshal(AdmissionLog{Event: "admission", AdmissionID: "a-1"})
	if err != nil || strings.Contains(string(legacy), "fields") {
		t.Fatalf("default record changed %s", legacy)
	}
}

func TestAdmissionDecisionLogIsolation(t *testing.T) {
	const n = 32
	sink := make(chan AdmissionLog, n)
	var calls atomic.Int32
	server := WebhookServer{AdmissionLogs: sink, AdmissionLogConstructor: func(info AdmissionLogInfo) AdmissionLogPlan {
		calls.Add(1)
		return AdmissionLogPlan{Fields: map[string]string{"slot": info.UID[32:]}}
	}}
	handler := server.withAdmissionLogs(t.Context(), func(_ context.Context, req WebhookRequest, body []byte) (int, []byte) {
		return req.AdmissionWebhookWithLog(body, loggedPod, "pods", func(r *admission.AdmissionRequest, d *AdmissionDecisionLog) admission.AdmissionResponse {
			if !d.AddFields(map[string]string{"worker": string(r.UID[32:])}) {
				t.Error("could not enrich decision")
			}
			return admission.AdmissionResponse{Allowed: r.UID[35]%2 == 0}
		})
	})
	var g sync.WaitGroup
	for i := range n {
		g.Go(func() {
			uid := fmt.Sprintf("01234567-89ab-cdef-0123-%012d", i)
			if code, _ := handler(t.Context(), WebhookRequest{}, loggedDelete(uid)); code != 200 {
				t.Errorf("status %d", code)
			}
		})
	}
	g.Wait()
	if calls.Load() != n || len(sink) != n {
		t.Fatal("missing logs")
	}
	seen := map[string]bool{}
	for range n {
		log := <-sink
		if seen[log.AdmissionID] || log.UID[32:] != log.Fields["slot"] || log.Fields["slot"] != log.Fields["worker"] || log.Allowed != (log.UID[35]%2 == 0) {
			t.Fatal(log)
		}
		seen[log.AdmissionID] = true
	}
}

func TestAdmissionDecisionLogSuppression(t *testing.T) {
	full := map[string]string{}
	for i := range 16 {
		full[fmt.Sprintf("tag%d", i)] = "x"
	}
	for _, tt := range []struct {
		name    string
		plan    AdmissionLogPlan
		disable bool
	}{
		{"constructor", AdmissionLogPlan{Disabled: true}, false},
		{"application", AdmissionLogPlan{}, true},
		{"unsafe", AdmissionLogPlan{Fields: map[string]string{"name": "bad\nline"}}, false},
		{"collision", AdmissionLogPlan{Fields: map[string]string{"policy": "a"}}, false},
		{"overflow", AdmissionLogPlan{Fields: full}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			sink := make(chan AdmissionLog, 1)
			req := WebhookRequest{admissions: &admissionLogger{sink: sink, construct: func(AdmissionLogInfo) AdmissionLogPlan { return tt.plan }}}
			code, _ := req.AdmissionWebhookWithLog(loggedDelete("private"), loggedPod, "pods", func(_ *admission.AdmissionRequest, d *AdmissionDecisionLog) admission.AdmissionResponse {
				if tt.disable {
					d.Disable()
				}
				if d.AddFields(map[string]string{"policy": "b"}) {
					t.Fatal("should suppress invalid log")
				}
				return admission.AdmissionResponse{Allowed: true}
			})
			if code != 200 || len(sink) != 0 {
				t.Fatal("log option changed decision or leaked invalid fields")
			}
		})
	}
}
