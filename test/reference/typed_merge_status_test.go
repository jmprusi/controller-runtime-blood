package main

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func statusMergeObject(status string) *Object {
	obj := typedMergeObject()
	obj.Kind = "Pod"
	raw := `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"demo","namespace":"dev","uid":"original","resourceVersion":"18"},"spec":{"nodeName":"worker"}`
	if status != "" {
		raw += `,"status":` + status
	}
	obj.Raw = json.RawMessage(raw + "}")
	return obj
}

func statusMergeClient(t *testing.T, want string, status int) *OperatorClient {
	t.Helper()
	calls := 0
	t.Cleanup(func() {
		if calls != 1 {
			t.Errorf("got %d PATCH attempts, want one", calls)
		}
	})
	c := subresourceClient(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.Method != "PATCH" || req.URL.RequestURI() != "/api/v1/namespaces/dev/pods/demo/status" ||
			req.Header.Get("Content-Type") != "application/merge-patch+json" {
			t.Fatalf("unexpected request %s %s", req.Method, req.URL)
		}
		data, err := io.ReadAll(req.Body)
		if err != nil || string(data) != want {
			t.Fatalf("got %s, expected %s, error %v", data, want, err)
		}
		if status == http.StatusOK {
			updated := statusMergeObject(`{"phase":"Running","message":"keep"}`)
			body := strings.Replace(string(updated.Raw), `"18"`, `"19"`, 1)
			return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
		}
		return &http.Response{StatusCode: status, Body: http.NoBody}, nil
	})
	c.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
		{Name: "pods", Kind: "Pod", Namespaced: true},
		{Name: "pods/status", Kind: "Pod", Namespaced: true, Verbs: metav1.Verbs{"patch"}},
	}})
	return c
}

func TestMergeStatusTypedUpstream(t *testing.T) {
	obj := statusMergeObject(`{"phase":"Pending","message":"keep","unknown":9007199254740993}`)
	var before corev1.Pod
	if err := json.Unmarshal(obj.Raw, &before); err != nil {
		t.Fatal(err)
	}
	upstream := fake.NewClientBuilder().WithStatusSubresource(&corev1.Pod{}).WithObjects(before.DeepCopy()).Build()
	after := before.DeepCopy()
	after.Status.Phase = corev1.PodRunning
	patch := client.MergeFromWithOptions(&before, client.MergeFromWithOptimisticLock{})
	want, err := patch.Data(after)
	if err != nil {
		t.Fatal(err)
	}
	updated := after.DeepCopy()
	if err := upstream.Status().Patch(t.Context(), updated, patch); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != corev1.PodRunning || updated.Status.Message != "keep" || updated.Spec.NodeName != "worker" {
		t.Fatalf("unexpected upstream response: %v", updated)
	}
	c := statusMergeClient(t, string(want), 200)
	if written, err := MergeStatusTyped(t.Context(), c, obj, &before); written || err != nil {
		t.Fatalf("unchanged status %v %v", written, err)
	}
	if written, err := MergeStatusTyped(t.Context(), c, obj, after); !written || err != nil {
		t.Fatalf("status edit %v %v", written, err)
	}
	if err := upstream.Status().Patch(t.Context(), after.DeepCopy(), patch); !apierrors.IsConflict(err) {
		t.Fatalf("upstream stale status patch: %v", err)
	}
	stale := statusMergeClient(t, string(want), 409)
	if written, err := MergeStatusTyped(t.Context(), stale, obj, after); written || !apierrors.IsConflict(err) {
		t.Fatalf("stale status patch %v %v", written, err)
	}
}

type typedStatusEdit struct {
	Status *struct {
		Phase  string           `json:"phase"`
		Detail *typedChildView  `json:"detail,omitempty"`
		Items  []typedChildView `json:"items,omitempty"`
	} `json:"status,omitempty"`
}

func TestMergeStatusTypedFirstWriteAndNestedEdits(t *testing.T) {
	for _, raw := range []string{"", "null", `{"other":false}`} {
		obj := statusMergeObject(raw)
		var desired typedStatusEdit
		if err := json.Unmarshal([]byte(`{"status":{"phase":"Running"}}`), &desired); err != nil {
			t.Fatal(err)
		}
		c := statusMergeClient(t, `{"metadata":{"resourceVersion":"18"},"status":{"phase":"Running"}}`, 204)
		if written, err := MergeStatusTyped(t.Context(), c, obj, desired); !written || err != nil {
			t.Fatalf("initial status %s %v %v", raw, written, err)
		}
	}
	obj := statusMergeObject(`{"phase":"Pending","detail":{"visible":"old","extra":"unseen"},"items":[{"visible":"before","hidden":true}]}`)
	var desired typedStatusEdit
	if err := json.Unmarshal(obj.Raw, &desired); err != nil {
		t.Fatal(err)
	}
	desired.Status.Detail.Visible = "new"
	c := statusMergeClient(t, `{"metadata":{"resourceVersion":"18"},"status":{"detail":{"visible":"new"}}}`, 204)
	if written, err := MergeStatusTyped(t.Context(), c, obj, desired); !written || err != nil {
		t.Fatalf("nested status change %v %v", written, err)
	}
	for i := range 4 {
		if err := json.Unmarshal(obj.Raw, &desired); err != nil {
			t.Fatal(err)
		}
		switch i {
		case 0:
			desired.Status.Items = nil
		case 1:
			desired.Status.Items[0].Visible = "new"
		case 2:
			desired.Status.Detail = nil
		case 3:
			desired.Status = nil
		}
		if written, err := MergeStatusTyped(t.Context(), c, obj, desired); written || err == nil {
			t.Errorf("unsafe edit %d %v %v", i, written, err)
		}
	}
}

func TestMergeStatusTypedValidationAndDiscovery(t *testing.T) {
	obj := statusMergeObject(`{"phase":"Pending"}`)
	changed := strings.Replace(string(obj.Raw), "Pending", "Running", 1)
	c := subresourceClient(func(req *http.Request) (*http.Response, error) {
		t.Fatalf("unexpected request %v", req.URL)
		return nil, nil
	})
	if written, err := MergeStatusTyped(t.Context(), c, obj, obj.Raw); written || err != nil {
		t.Fatalf("unexpected discovery for no-op %v %v", written, err)
	}
	for _, raw := range []string{
		strings.Replace(changed, "worker", "other", 1),
		strings.Replace(changed, "demo", "other", 1),
		strings.Replace(changed, "18", "19", 1),
		strings.Replace(changed, `"spec":`, `"extra":1,"spec":`, 1),
		strings.Replace(changed, `"phase":"Running"`, `"phase":"Running","\u0070hase":"duplicate"`, 1),
		strings.Replace(changed, `"phase":"Running"`, `"phase":null`, 1),
		strings.Replace(changed, `{"phase":"Running"}`, "null", 1),
		strings.Replace(changed, `{"phase":"Running"}`, "[]", 1),
		string(statusMergeObject("").Raw),
	} {
		if written, err := MergeStatusTyped(t.Context(), c, obj, json.RawMessage(raw)); written || err == nil {
			t.Errorf("unsafe edit %s %v %v", raw, written, err)
		}
	}
	for _, hasStatus := range []bool{false, true} {
		resources := []metav1.APIResource{{Name: "pods", Kind: "Pod", Namespaced: true}}
		if hasStatus {
			resources = append(resources, metav1.APIResource{Name: "pods/status", Kind: "Pod", Namespaced: true, Verbs: metav1.Verbs{"get"}})
		}
		c.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: resources})
		if written, err := MergeStatusTyped(t.Context(), c, obj, json.RawMessage(changed)); written || err == nil {
			t.Errorf("unsupported status patch %v %v", written, err)
		}
	}
}
