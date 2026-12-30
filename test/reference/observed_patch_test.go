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

func patchObservation() *Object {
	return &Object{
		TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: "dev", UID: "original", ResourceVersion: "rv/\"\\3"},
	}
}

func TestPatchObserved(t *testing.T) {
	obj := patchObservation()
	const changes = `{"metadata":{"annotations":{"remove":null}},"spec":{"items":[{},[],null,900719925474099312345,1.2300000000000045],"template":{"metadata":{"name":"pod"}}}}`
	const expected = `{"metadata":{"annotations":{"remove":null},"resourceVersion":"rv/\"\\3"},"spec":{"items":[{},[],null,900719925474099312345,1.2300000000000045],"template":{"metadata":{"name":"pod"}}}}`
	want := expected
	calls := 0
	c := subresourceClient(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.Method != "PATCH" || req.URL.RequestURI() != "/apis/apps/v1/namespaces/dev/deployments/app" || req.Header.Get("Content-Type") != "application/merge-patch+json" {
			t.Fatalf("unexpected request %s %s %v", req.Method, req.URL, req.Header)
		}
		raw, err := io.ReadAll(req.Body)
		if err != nil || string(raw) != want {
			t.Fatalf("patch %s, expected %s, error %v", raw, want, err)
		}
		if calls == 1 {
			return &http.Response{StatusCode: 409, Body: io.NopCloser(strings.NewReader(`{"kind":"Status","reason":"Conflict"}`))}, nil
		}
		return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
	})
	c.api.discovered.put(&metav1.APIResourceList{GroupVersion: "apps/v1", APIResources: []metav1.APIResource{{Name: "deployments", Kind: "Deployment", Namespaced: true}}})
	if err := c.PatchObserved(t.Context(), obj, json.RawMessage(changes)); !apierrors.IsConflict(err) || calls != 1 {
		t.Fatalf("expected one conflict, got calls=%d err=%v", calls, err)
	}
	obj.ResourceVersion = "updated"
	want = `{"metadata":{"resourceVersion":"updated"},"spec":{"replicas":3}}`
	input := map[string]any{"spec": map[string]int{"replicas": 3}}
	if err := c.PatchObserved(t.Context(), obj, input); err != nil || calls != 2 || len(input) != 1 {
		t.Fatalf("unexpected retry or input mutation: calls=%d err=%v input=%v", calls, err, input)
	}
}

func TestPatchObservedRejectsUnboundOrAmbiguousChanges(t *testing.T) {
	// No transport is installed. All rejections must precede discovery.
	c := &OperatorClient{}
	for _, raw := range []string{
		`null`, `[]`, `"object"`, `{`, `{} {}`, `{"metadata":null}`, `{"metadata":[]}`,
		`{"apiVersion":"apps/v1"}`, `{"ki\u006ed":"Deployment"}`, `{"metadata":{"name":"app"}}`,
		`{"metadata":{"namespace":"dev"}}`, `{"metadata":{"generateName":null}}`,
		`{"metadata":{"uid":null}}`, `{"met\u0061data":{"resource\u0056ersion":"bypass"}}`,
		`{"metadata":{},"meta\u0064ata":{}}`, `{"metadata":{"labels":{},"la\u0062els":{}}}`,
		`{"spec":{"items":[{"x":0,"\u0078":1}]}}`,
	} {
		if err := c.PatchObserved(t.Context(), patchObservation(), json.RawMessage(raw)); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
	for _, change := range []func(*Object){
		func(obj *Object) { obj.UID = "" },
		func(obj *Object) { obj.ResourceVersion = "" },
		func(obj *Object) { obj.Name = "../other" },
		func(obj *Object) { obj.Namespace = "*" },
		func(obj *Object) { obj.Kind = "" },
		func(obj *Object) { obj.APIVersion = "../v1" },
	} {
		obj := patchObservation()
		change(obj)
		if err := c.PatchObserved(t.Context(), obj, map[string]any{}); err == nil {
			t.Errorf("invalid observation accepted: %#v", obj)
		}
	}
	if err := c.PatchObserved(t.Context(), nil, map[string]any{}); err == nil {
		t.Fatal("accepted nil observation")
	}
}
