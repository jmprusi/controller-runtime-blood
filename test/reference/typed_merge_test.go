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

func typedMergeClient(t *testing.T, want string, status int) *OperatorClient {
	t.Helper()
	calls := 0
	t.Cleanup(func() {
		expected := 1
		if want == "" {
			expected = 0
		}
		if calls != expected {
			t.Errorf("got %d requests, want %d", calls, expected)
		}
	})
	c := subresourceClient(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.Method != "PATCH" || req.URL.RequestURI() != "/api/v1/namespaces/dev/configmaps/demo" ||
			req.Header.Get("Content-Type") != "application/merge-patch+json" {
			t.Fatalf("unexpected request %s %s", req.Method, req.URL)
		}
		data, err := io.ReadAll(req.Body)
		if err != nil || string(data) != want {
			t.Fatalf("got %s, expected %s, error %v", data, want, err)
		}
		return &http.Response{StatusCode: status, Body: http.NoBody}, nil
	})
	c.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
		{Name: "configmaps", Kind: "ConfigMap", Namespaced: true},
	}})
	return c
}

const typedMergeRaw = `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"demo","namespace":"dev","uid":"original","resourceVersion":"18","labels":{"drop":"old","keep":"me"},"generation":1},"data":{"text":"old","remove":"x","keep":"y"},"spec":{"child":{"visible":"before","hidden":9007199254740993},"items":[{"visible":"before","extra":true}],"names":["a","b"]},"status":{"ready":true}}`

func typedMergeObject() *Object {
	return &Object{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "dev", UID: "original", ResourceVersion: "18"},
		Raw:        json.RawMessage(typedMergeRaw)}
}

func TestMergeTypedUpstream(t *testing.T) {
	obj := typedMergeObject()
	var before corev1.ConfigMap
	if err := json.Unmarshal(obj.Raw, &before); err != nil {
		t.Fatal(err)
	}
	after := before.DeepCopy()
	after.Data["text"] = "new"
	delete(after.Data, "remove")
	after.Labels["added"] = "yes"
	delete(after.Labels, "drop")
	after.Annotations = map[string]string{"app.example/key": "written"}
	want, err := client.MergeFromWithOptions(&before, client.MergeFromWithOptimisticLock{}).Data(after)
	if err != nil {
		t.Fatal(err)
	}
	c := typedMergeClient(t, string(want), 204)
	if written, err := MergeTyped(t.Context(), c, obj, &before); written || err != nil {
		t.Fatalf("unchanged %v %v", written, err)
	}
	if written, err := MergeTyped(t.Context(), c, obj, after); !written || err != nil {
		t.Fatalf("updated %v %v", written, err)
	}
	if string(obj.Raw) != typedMergeRaw || before.Data["text"] != "old" || after.ResourceVersion != "18" {
		t.Fatal("mutated caller-owned data")
	}
}

type typedChildView struct {
	Visible string `json:"visible"`
}
type typedView struct {
	Spec struct {
		Child     *typedChildView  `json:"child,omitempty"`
		Items     []typedChildView `json:"items,omitempty"`
		Names     []string         `json:"names,omitempty"`
		Synthetic string           `json:"defaulted"`
	} `json:"spec"`
}

func TestMergeTypedProjection(t *testing.T) {
	obj := typedMergeObject()
	obj.Raw = json.RawMessage(strings.Replace(typedMergeRaw, `"apiVersion":"v1","kind":"ConfigMap",`, "", 1))
	var after typedView
	if err := json.Unmarshal(obj.Raw, &after); err != nil {
		t.Fatal(err)
	}
	after.Spec.Child.Visible = "after"
	after.Spec.Names = []string{"changed"}
	c := typedMergeClient(t, `{"metadata":{"resourceVersion":"18"},"spec":{"child":{"visible":"after"},"names":["changed"]}}`, 409)
	if written, err := MergeTyped(t.Context(), c, obj, after); written || !apierrors.IsConflict(err) {
		t.Fatalf("wanted one conflict, got %v %v", written, err)
	}
}

func TestMergeTypedLossyProjection(t *testing.T) {
	c := typedMergeClient(t, "", 0)
	obj := typedMergeObject()
	for _, edit := range []func(*typedView){
		func(v *typedView) { v.Spec.Child = nil },
		func(v *typedView) { v.Spec.Items = nil },
		func(v *typedView) { v.Spec.Items[0].Visible = "new" },
	} {
		var after typedView
		if err := json.Unmarshal(obj.Raw, &after); err != nil {
			t.Fatal(err)
		}
		edit(&after)
		if written, err := MergeTyped(t.Context(), c, obj, after); written || err == nil {
			t.Fatalf("lossy edit %v %v", written, err)
		}
	}
}

func TestMergeTypedRejectsUnsafeInput(t *testing.T) {
	c := typedMergeClient(t, "", 0)
	for _, pair := range [][2]string{
		{`"ready":true`, `"ready":false`}, {`"text":"old"`, `"text":null`},
		{`"text":"old"`, `"text":"a","\u0074ext":"b"`}, {`"generation":1`, `"generation":2`},
		{`"generation":1`, `"finalizers":[],"generation":1`}, {`"drop":"old"`, `"drop":1`},
		{`"resourceVersion":"18"`, `"resourceVersion":"19"`}, {`"namespace":"dev"`, `"namespace":"qa"`},
		{`"original"`, `"new"`}, {`"demo"`, `"renamed"`}, {`"v1"`, `"v2"`}, {`"ConfigMap"`, `"Pod"`},
		{`"spec":`, `"STATUS":[],"spec":`}, {`"spec":`, `"Metadata":{},"spec":`},
	} {
		desired := json.RawMessage(strings.Replace(typedMergeRaw, pair[0], pair[1], 1))
		if written, err := MergeTyped(t.Context(), c, typedMergeObject(), desired); written || err == nil {
			t.Errorf("accepted %v", pair)
		}
	}
	for _, raw := range []string{"", "null", "[]", typedMergeRaw + "{}", strings.Replace(typedMergeRaw, `"v1"`, `"v2"`, 1),
		strings.Replace(typedMergeRaw, `"extra":true`, `"extra":true,"\u0065xtra":true`, 1),
		strings.Replace(typedMergeRaw, `"original"`, `"mismatched"`, 1)} {
		obj := typedMergeObject()
		obj.Raw = json.RawMessage(raw)
		if written, err := MergeTyped(t.Context(), c, obj, typedView{}); written || err == nil {
			t.Errorf("accepted invalid observation %s", raw)
		}
	}
}
