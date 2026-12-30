package main

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func applyFixture(t *testing.T, path, body string, status int, reply string) *OperatorClient {
	t.Helper()
	count := 0
	t.Cleanup(func() {
		if count != 1 {
			t.Errorf("expected 1 apply, got %d", count)
		}
	})
	c := subresourceClient(func(req *http.Request) (*http.Response, error) {
		count++
		if req.Method != "PATCH" || req.URL.RequestURI() != path || req.Header.Get("Content-Type") != "application/apply-patch+yaml" {
			t.Fatalf("unexpected apply %s %s %v", req.Method, req.URL, req.Header)
		}
		raw, err := io.ReadAll(req.Body)
		if err != nil || string(raw) != body {
			t.Fatalf("got %s, expected %s (%v)", raw, body, err)
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(reply))}, nil
	})
	c.api.discovered.put(&metav1.APIResourceList{GroupVersion: "apps/v1", APIResources: []metav1.APIResource{
		{Name: "deployments", Kind: "Deployment", Namespaced: true}, {Name: "deployments/status", Kind: "Deployment", Namespaced: true, Verbs: metav1.Verbs{"patch"}},
	}})
	c.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "namespaces", Kind: "Namespace"}}})
	return c
}

const appliedDeployment = `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"app","namespace":"dev","uid":"original","resourceVersion":"14"},"spec":{"unknown":900719925474099312345},"status":{"readyReplicas":1}}`

func TestApplyObject(t *testing.T) {
	const target = "/apis/apps/v1/namespaces/dev/deployments/app"
	resource := Resource{"apps/v1", "Deployment", "dev"}
	fields := json.RawMessage(`{"metadata":{"labels":{"app":"demo"},"annotations":{"owner":"api"}},"spec":{"ratio":1.2300000000000045,"items":[900719925474099312345,null]}}`)
	const want = `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"annotations":{"owner":"api"},"labels":{"app":"demo"},"name":"app","namespace":"dev"},"spec":{"items":[900719925474099312345,null],"ratio":1.2300000000000045}}`
	options := ApplyOptions{FieldManager: "test/app", FieldValidation: "Strict"}
	c := applyFixture(t, target+"?fieldManager=test%2Fapp&fieldValidation=Strict", want, 409, `{"kind":"Status","reason":"Conflict","code":409}`)
	if obj, err := c.ApplyObject(t.Context(), resource, "app", fields, options); obj != nil || !apierrors.IsConflict(err) {
		t.Fatalf("expected unforced conflict, got %v %v", obj, err)
	}
	options.Force = true
	c = applyFixture(t, target+"?fieldManager=test%2Fapp&fieldValidation=Strict&force=true", want, 201, appliedDeployment)
	obj, err := c.ApplyObject(t.Context(), resource, "app", fields, options)
	if err != nil || obj.UID != "original" || obj.ResourceVersion != "14" || strings.TrimSpace(string(obj.Raw)) != appliedDeployment {
		t.Fatalf("apply result %v %v", obj, err)
	}
}

func TestApplyDryRunCluster(t *testing.T) {
	c := applyFixture(t, "/api/v1/namespaces/dev?dryRun=All&fieldManager=preview", `{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"dev"}}`, 200,
		`{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"dev","uid":"temporary"}}`)
	obj, err := c.ApplyObject(t.Context(), Resource{Version: "v1", Kind: "Namespace"}, "dev", map[string]any{}, ApplyOptions{FieldManager: "preview", DryRun: true})
	if err != nil || obj.Namespace != "" || obj.ResourceVersion != "" || obj.UID != "temporary" {
		t.Fatalf("dry run %v %v", obj, err)
	}
	if _, err := c.ApplyStatus(t.Context(), obj, map[string]any{}, ApplyOptions{FieldManager: "preview"}); err == nil {
		t.Fatal("unversioned object authorized status")
	}
}

func TestApplyStatus(t *testing.T) {
	const path = "/apis/apps/v1/namespaces/dev/deployments/app/status?fieldManager=status&fieldValidation=Warn&force=true"
	const body = `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"app","namespace":"dev","resourceVersion":"rv/\"\\3"},"status":{"readyReplicas":1}}`
	options := ApplyOptions{FieldManager: "status", Force: true, FieldValidation: "Warn"}
	for _, tc := range []struct {
		name  string
		code  int
		reply string
	}{
		{"success", 200, appliedDeployment}, {"replacement", 200, strings.Replace(appliedDeployment, "original", "new", 1)},
		{"version-conflict", 409, `{"kind":"Status","code":409,"reason":"Conflict"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := applyFixture(t, path, body, tc.code, tc.reply)
			obj, err := c.ApplyStatus(t.Context(), patchObservation(), map[string]int{"readyReplicas": 1}, options)
			if tc.name == "success" {
				if err != nil || obj.UID != "original" || obj.ResourceVersion != "14" {
					t.Fatalf("status apply %v %v", obj, err)
				}
			} else if obj != nil || err == nil || tc.code == 409 && !apierrors.IsConflict(err) {
				t.Fatalf("unexpected acknowledgement %v %v", obj, err)
			}
		})
	}
}

func TestApplyRejectsMalformedReplies(t *testing.T) {
	const path = "/apis/apps/v1/namespaces/dev/deployments/app?fieldManager=manager"
	const request = `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"app","namespace":"dev"}}`
	for _, bad := range []string{"", "[]", "{}", `{"kind":"Status","status":"Success"}`,
		strings.Replace(appliedDeployment, "dev", "prod", 1), strings.Replace(appliedDeployment, `"app"`, `"other"`, 1),
		strings.Replace(appliedDeployment, "apps/v1", "apps/v2", 1), strings.Replace(appliedDeployment, "Deployment", "Job", 1),
		strings.Replace(appliedDeployment, "original", "", 1), strings.Replace(appliedDeployment, "14", "", 1),
		strings.Replace(appliedDeployment, `"uid"`, `"u\u0069d":"other","uid"`, 1),
	} {
		code := 200
		if bad == "" {
			code = 204
		}
		c := applyFixture(t, path, request, code, bad)
		if obj, err := c.ApplyObject(t.Context(), Resource{"apps/v1", "Deployment", "dev"}, "app", map[string]any{}, ApplyOptions{FieldManager: "manager"}); err == nil || obj != nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestApplyRejectsUnsafeInput(t *testing.T) {
	c := &OperatorClient{}
	resource := Resource{"apps/v1", "Deployment", "dev"}
	options := ApplyOptions{FieldManager: "manager"}
	for _, raw := range []string{"", "null", "[]", "{} {}", `{"status":{}}`, `{"ki\u006ed":"Deployment"}`, `{"apiVersion":"apps/v1"}`,
		`{"metadata":null}`, `{"metadata":{"name":"app"}}`, `{"metadata":{"namespace":"dev"}}`, `{"metadata":{"resourceVersion":"14"}}`,
		`{"metadata":{"u\u0069d":"original"}}`, `{"metadata":{"managedFields":[]}}`, `{"metadata":{"labels":{"a":1}}}`,
		`{"spec":{"id":1,"\u0069d":2}}`, `{"Metadata":{"name":"other"}}`,
	} {
		if _, err := c.ApplyObject(t.Context(), resource, "app", json.RawMessage(raw), options); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
	for _, opts := range []ApplyOptions{{}, {FieldManager: " "}, {FieldManager: "a\nb"}, {FieldManager: strings.Repeat("x", 129)}, {FieldManager: "test", FieldValidation: "strict"}} {
		if _, err := c.ApplyObject(t.Context(), resource, "app", map[string]any{}, opts); err == nil {
			t.Errorf("accepted %+v", opts)
		}
	}
	for _, raw := range []string{"[]", "null", `{"field":1,"field":2}`} {
		if _, err := c.ApplyStatus(t.Context(), patchObservation(), json.RawMessage(raw), options); err == nil {
			t.Error("accepted invalid status")
		}
	}
	missingUID, missingVersion := patchObservation(), patchObservation()
	missingUID.UID, missingVersion.ResourceVersion = "", ""
	for _, obj := range []*Object{nil, {}, missingUID, missingVersion} {
		if _, err := c.ApplyStatus(t.Context(), obj, map[string]any{}, options); err == nil {
			t.Error("accepted incomplete observation")
		}
	}
}
