package conformance

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

const auditPath = "/audit-greetings"

func TestWebhookAdmissionContext(t *testing.T) {
	w, _, _ := startWebhook(t)
	const secret = "private-audit-fixture"
	// Exercise the HTTP header separately from AdmissionRequest. No subject,
	// original payload or audit identifier should escape into the response.
	post := func(t *testing.T, path string, review object, header string, code int) object {
		t.Helper()
		raw := webhookJSON(t, reviewEnvelope(path, review))
		r, err := http.NewRequestWithContext(t.Context(), "POST", "https://"+w.address+path, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Content-Type", "application/json")
		if header != "" {
			r.Header["aUdIt-Id"] = []string{header}
		}
		res, err := w.client.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, err := io.ReadAll(io.LimitReader(res.Body, 4<<20))
		if err != nil || res.StatusCode != code {
			t.Fatalf("%s HTTP %d (%v), want %d", path, res.StatusCode, err, code)
		}
		if bytes.Contains(data, []byte(secret)) || strings.Contains(res.Header.Get("Audit-ID"), secret) {
			t.Fatal("sensitive admission context echoed")
		}
		if code != 200 {
			return nil
		}
		return webhookResponse(t, path, review, data)
	}
	for _, tc := range []struct {
		name, operation string
		change          object
		header          string
		expected        object
		deny            bool
	}{
		{"service-account-update", "UPDATE", object{
			"userInfo":    object{"username": secret, "uid": secret, "groups": []string{"system:authenticated", "system:serviceaccounts"}, "extra": object{"example.org/scope": []string{secret}}},
			"requestKind": object{"group": "lab.example", "version": "v1beta1", "kind": "Greeting"},
			"subResource": "status", "options": object{"apiVersion": "meta.k8s.io/v1", "kind": "UpdateOptions", "fieldManager": secret},
		}, secret, object{"subject": "service-account", "old-object": "present", "source": "converted", "subresource": "status", "options": "present", "audit-id": "present"}, false},
		{"anonymous-missing-name", "CREATE", object{
			"userInfo": object{"username": secret, "groups": []string{"system:authenticated", "system:unauthenticated"}},
			"dryRun":   false, "name": "", "namespace": "", "requestResource": object{"group": "lab.example", "version": "v1alpha1", "resource": "greetings"},
		}, "", object{"subject": "anonymous", "target": "generated", "scope": "cluster", "source": "converted", "dry-run": "false"}, false},
		{"delete-original", "DELETE", object{
			"userInfo":        object{"groups": []string{"system:authenticated"}},
			"requestKind":     object{"group": "lab.example", "version": "v1", "kind": "Greeting"},
			"requestResource": object{"group": "lab.example", "version": "v1", "resource": "greetings"},
			"subResource":     "status", "requestSubResource": "status", "options": object{}, "dryRun": nil,
		}, "", object{"old-object": "present", "options": "present", "subject": "authenticated", "subresource": "status", "dry-run": "unset"}, false},
		{"null-context", "CREATE", object{"userInfo": nil, "oldObject": nil, "options": nil, "requestKind": nil, "requestResource": nil}, "", object{}, false},
		{"opaque-options", "CREATE", object{"options": []string{secret}, "subResource": "custom", "requestSubResource": "original", "userInfo": object{"groups": []string{"system:serviceaccounts:dev"}}}, "", object{"subresource": "other", "source": "converted", "options": "present"}, false},
		{"generated-without-dry-run", "CREATE", nil, "", object{"scope": "cluster", "target": "generated", "dry-run": "unset"}, false},
		{"denial", "CREATE", object{"object": greeting("kai", "1", "\t "), "userInfo": object{"username": secret}}, secret, object{"audit-id": "present"}, true},
		{"length-denial", "CREATE", object{"object": greeting("kai", "1", strings.Repeat("界", 81)), "dryRun": false}, "", object{"dry-run": "false"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := admissionRequest(tc.operation, greeting("kai", "1", secret))
			if tc.operation == "DELETE" {
				delete(req, "object")
			}
			if tc.change == nil {
				delete(req, "dryRun")
				delete(req, "name")
				delete(req, "namespace")
			}
			for k, v := range tc.change {
				req[k] = v
			}
			got := post(t, auditPath, req, tc.header, 200)
			want := object{"operation": tc.operation, "scope": "namespaced", "target": "named", "dry-run": "true", "subject": "unknown", "source": "original", "subresource": "root", "old-object": "absent", "options": "absent", "audit-id": "absent"}
			for k, v := range tc.expected {
				want[k] = v
			}
			if got["allowed"] != !tc.deny || got["patch"] != nil || got["patchType"] != nil || !reflect.DeepEqual(got["auditAnnotations"], want) {
				t.Fatalf("unexpected admission %v, want audit annotations %v", got, want)
			}
			status, _ := got["status"].(object)
			if tc.deny {
				if status["code"] != json.Number("403") || status["reason"] != "Forbidden" || status["message"] != "spec.message must be a nonblank string of at most 80 characters" {
					t.Fatalf("wrong denial status %v", status)
				}
			} else if status["code"] != json.Number("200") {
				t.Fatalf("wrong success status %v", status)
			}
			var warnings any
			if req["dryRun"] == true {
				warnings = []any{"dry-run: no changes will be persisted"}
			}
			if !reflect.DeepEqual(got["warnings"], warnings) {
				t.Fatalf("warnings %v, want %v", got["warnings"], warnings)
			}
		})
	}
	for name, bad := range map[string]object{
		"user":                 {"userInfo": secret},
		"username":             {"userInfo": object{"username": false}},
		"uid":                  {"userInfo": object{"uid": 23}},
		"groups":               {"userInfo": object{"groups": secret}},
		"group-element":        {"userInfo": object{"groups": []any{secret, 3}}},
		"extra":                {"userInfo": object{"extra": []string{secret}}},
		"extra-type":           {"userInfo": object{"extra": object{"scopes": secret}}},
		"extra-element":        {"userInfo": object{"extra": object{"scopes": []any{false}}}},
		"original-kind":        {"requestKind": object{"kind": "Greeting", "version": 4}},
		"original-resource":    {"requestResource": object{"resource": true}},
		"original-subresource": {"requestSubResource": 42},
		"subresource":          {"subResource": []string{"status"}},
		"dry-run":              {"dryRun": "false"},
		"namespace":            {"namespace": object{}},
		"name":                 {"name": false},
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			req := admissionRequest("CREATE", greeting("kai", "1", secret))
			for k, v := range bad {
				req[k] = v
			}
			for _, path := range []string{auditPath, validatePath, mutatePath} {
				post(t, path, req, secret, 400)
			}
		})
	}
}
