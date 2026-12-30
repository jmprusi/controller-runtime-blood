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
)

func TestMergeFromUpstream(t *testing.T) {
	before := &corev1.ConfigMap{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "dev", ResourceVersion: "18", UID: "original",
			Labels: map[string]string{"app": "demo", "retire": "yes"}, Annotations: map[string]string{"remove": "all"}},
		Data: map[string]string{"message": "hi", "retire": "obsolete", "keep": "unchanged"},
	}
	after := before.DeepCopy()
	after.Data["message"] = "hello"
	delete(after.Data, "retire")
	delete(after.Labels, "retire")
	after.Labels["new"] = "ok"
	after.Annotations = nil
	want, err := client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}).Data(after)
	if err != nil {
		t.Fatal(err)
	}
	observed := &Object{TypeMeta: before.TypeMeta, ObjectMeta: before.ObjectMeta}
	observed.Raw, err = json.Marshal(before)
	if err != nil {
		t.Fatal(err)
	}
	desired, err := json.Marshal(after)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	c := subresourceClient(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.Method != "PATCH" || req.URL.RequestURI() != "/api/v1/namespaces/dev/configmaps/demo" || req.Header.Get("Content-Type") != "application/merge-patch+json" {
			t.Fatalf("unexpected request %s %s", req.Method, req.URL)
		}
		body, err := io.ReadAll(req.Body)
		if err != nil || string(body) != string(want) {
			t.Fatalf("patch %s, expected upstream %s, error %v", body, want, err)
		}
		return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
	})
	c.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "configmaps", Kind: "ConfigMap", Namespaced: true}}})
	if written, err := c.MergeFrom(t.Context(), observed, desired); err != nil || !written || calls != 1 {
		t.Fatalf("written=%v err=%v calls=%d", written, err, calls)
	}
}

const mergeInput = `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"app","namespace":"dev","uid":"original","resourceVersion":"rv/\"\\3","finalizers":["keep"],"generation":2},"spec":{"large":900719925474099312345,"unchanged":1.2300000000000045,"remove":true,"items":[{"x":1,"y":null}],"nested":{"keep":null,"edit":3},"unknown":false},"status":{"ready":true}}`

func TestMergeFromDeltaAndConflict(t *testing.T) {
	observed := patchObservation()
	observed.Raw = json.RawMessage(mergeInput)
	equivalent := strings.NewReplacer(`{"x":1,"y":null}`, `{"y":null,"x":1.0}`, `1.2300000000000045`, `12300000000000045e-16`).Replace(mergeInput)
	c := &OperatorClient{}
	if written, err := c.MergeFrom(t.Context(), observed, json.RawMessage(equivalent)); err != nil || written {
		t.Fatalf("no-op written=%v err=%v", written, err)
	}
	desired := strings.NewReplacer(`"remove":true,`, "", `"edit":3`, `"edit":{}`, `900719925474099312345`, `900719925474099312346`, `"x":1`, `"x":1.0000000000000000001`).Replace(mergeInput)
	const want = `{"metadata":{"resourceVersion":"rv/\"\\3"},"spec":{"items":[{"x":1.0000000000000000001,"y":null}],"large":900719925474099312346,"nested":{"edit":{}},"remove":null}}`
	calls := 0
	c = subresourceClient(func(req *http.Request) (*http.Response, error) {
		calls++
		raw, err := io.ReadAll(req.Body)
		if req.Method != "PATCH" || err != nil || string(raw) != want {
			t.Fatalf("request %s: %s (%v)", req.Method, raw, err)
		}
		return &http.Response{StatusCode: 409, Body: io.NopCloser(strings.NewReader(`{"kind":"Status","reason":"Conflict"}`))}, nil
	})
	c.api.discovered.put(&metav1.APIResourceList{GroupVersion: "apps/v1", APIResources: []metav1.APIResource{{Name: "deployments", Kind: "Deployment", Namespaced: true}}})
	if written, err := c.MergeFrom(t.Context(), observed, json.RawMessage(desired)); written || !apierrors.IsConflict(err) || calls != 1 {
		t.Fatalf("expected one conflict: written=%v err=%v calls=%d", written, err, calls)
	}
}

func TestMergeFromRejectsUnsafeInputBeforeIO(t *testing.T) {
	observed := patchObservation()
	observed.Raw = json.RawMessage(mergeInput)
	c := &OperatorClient{}
	for _, pair := range [][2]string{
		{`"name":"app"`, `"name":"other"`}, {`"uid":"original",`, ""}, {`"namespace":"dev",`, ""},
		{`"rv/\"\\3"`, `"new"`}, {`"generation":2`, `"generation":3`}, {`"finalizers":["keep"]`, `"annotations":{"key":1}`},
		{`"kind":"Deployment",`, ""}, {`"apps/v1"`, `"v1"`}, {`"ready":true`, `"ready":false`}, {`,"status":{"ready":true}`, ""},
		{`"edit":3`, `"edit":null`}, {`"edit":3`, `"add":{"n":null}`}, {`"x":1`, `"x":1,"\u0078":1`},
		{`"metadata"`, `"meta\u0064ata":{},"metadata"`}, {`"generation":2`, `"generation":2,"labels":{"a":1}`},
	} {
		raw := strings.Replace(mergeInput, pair[0], pair[1], 1)
		if written, err := c.MergeFrom(t.Context(), observed, json.RawMessage(raw)); written || err == nil {
			t.Errorf("accepted change %v", pair)
		}
	}
	for _, raw := range []string{"", "[]", mergeInput + "{}", strings.Replace(mergeInput, `"edit":3`, `"edit":3,"edit":3`, 1), strings.Replace(mergeInput, "original", "different", 1)} {
		observed.Raw = json.RawMessage(raw)
		if written, err := c.MergeFrom(t.Context(), observed, json.RawMessage(raw)); written || err == nil {
			t.Errorf("accepted malformed observation %s", raw)
		}
	}
	// A cluster-scoped typed LIST row may omit kind, apiVersion and namespace.
	observed.Namespace = ""
	observed.Raw = json.RawMessage(`{"metadata":{"name":"app","uid":"original","resourceVersion":"rv/\"\\3"}}`)
	if written, err := c.MergeFrom(t.Context(), observed, observed.Raw); written || err != nil {
		t.Fatalf("typed row written=%v err=%v", written, err)
	}
}
