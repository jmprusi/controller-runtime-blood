package main

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

func TestCreateOrPatchUpstreamOutcomes(t *testing.T) {
	fixture := fake.NewClientBuilder().Build()
	const saved = `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"settings","namespace":"dev","uid":"original","resourceVersion":"17"},"data":{"setting":"one","extra":"kept"}}`
	const changed = `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"settings","namespace":"dev","uid":"original","resourceVersion":"18"},"data":{"setting":"two","extra":"kept"}}`
	replies := []struct {
		method string
		code   int
		value  string
	}{
		{"GET", 404, ""}, {"POST", 201, saved}, {"GET", 200, saved}, {"GET", 200, saved}, {"PATCH", 200, changed},
	}
	api := subresourceClient(func(req *http.Request) (*http.Response, error) {
		if len(replies) == 0 || req.Method != replies[0].method {
			t.Fatalf("unexpected %s", req.Method)
		}
		reply := replies[0]
		replies = replies[1:]
		if req.Method == "PATCH" {
			body, err := io.ReadAll(req.Body)
			if err != nil || string(body) != `{"data":{"setting":"two"},"metadata":{"resourceVersion":"17"}}` {
				t.Fatalf("patch %s, error %v", body, err)
			}
		}
		return discoveryReply(reply.code, reply.value), nil
	})
	api.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "configmaps", Kind: "ConfigMap", Namespaced: true}}})
	for _, value := range []string{"one", "one", "two"} {
		cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "settings", Namespace: "dev"}}
		outcome, err := controllerutil.CreateOrPatch(t.Context(), fixture, cm, func() error {
			if cm.Data == nil {
				cm.Data = map[string]string{}
			}
			cm.Data["setting"] = value
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		desired := map[string]any{"data": map[string]string{"setting": value}}
		result, err := api.CreateOrPatch(t.Context(), Resource{"v1", "ConfigMap", "dev"}, "settings", desired)
		if err != nil || string(result.Operation) != string(outcome) || result.Object == nil {
			t.Fatalf("expected %s, got %+v %v", outcome, result, err)
		}
		if _, ok := desired["metadata"]; ok {
			t.Fatal("modified caller fields")
		}
		var received corev1.ConfigMap
		if err := json.Unmarshal(result.Object.Raw, &received); err != nil || received.Data["setting"] != cm.Data["setting"] || received.Data["extra"] != "kept" {
			t.Fatalf("unexpected ack %s %v", result.Object.Raw, err)
		}
	}
	if len(replies) != 0 {
		t.Fatal("missing writes")
	}
}

func TestCreateOrPatchIntentBeforeDiscovery(t *testing.T) {
	c := &OperatorClient{}
	for _, bad := range []string{"", "{}", "null", "[]", "{\"x\":\"\xff\"}", `{"metadata":{"labels":{}}}`,
		`{"spec":{"nested":{}}}`, `{"metadata":{"managedFields":[]}}`, `{"metadata":{"finalizers":["mine"]}}`, `{"metadata":{"resourceVersion":"rv"}}`,
		`{"metadata":{"uid":"other"}}`, `{"spec":{"items":[{"x":0,"\u0078":1}]}}`, `{"spec":{"value":null}}`, `{"metadata":{"name":"item"}}`} {
		if _, err := c.CreateOrPatch(t.Context(), Resource{"v1", "ConfigMap", "dev"}, "item", json.RawMessage(bad)); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestCreateOrPatchWholeArraysAndReplacement(t *testing.T) {
	const live = `{"apiVersion":"lab.example/v1","kind":"Widget","metadata":{"name":"item","uid":"original","resourceVersion":"17"},"items":[{"a":1,"b":null}]}`
	for _, tc := range []struct {
		items    string
		expected PatchOperation
		replace  bool
	}{
		{`[{"b":null,"a":1.0}]`, PatchUnchanged, false},
		{`[]`, PatchUpdated, false},
		{`[{"a":1}]`, PatchUpdated, false},
		{`[{"a":1}]`, "", true},
	} {
		calls := 0
		api := subresourceClient(func(req *http.Request) (*http.Response, error) {
			calls++
			if req.Method == "GET" && calls == 1 {
				return discoveryReply(200, live), nil
			}
			if req.Method != "PATCH" || calls != 2 {
				t.Fatalf("unexpected %s", req.Method)
			}
			changed := strings.Replace(live, `[{"a":1,"b":null}]`, tc.items, 1)
			if tc.replace {
				changed = strings.Replace(changed, "original", "new", 1)
			}
			return discoveryReply(200, changed), nil
		})
		api.api.discovered.put(&metav1.APIResourceList{GroupVersion: "lab.example/v1", APIResources: []metav1.APIResource{{Name: "widgets", Kind: "Widget"}}})
		got, err := api.CreateOrPatch(t.Context(), Resource{"lab.example/v1", "Widget", ""}, "item", json.RawMessage(`{"items":`+tc.items+`}`))
		if (err != nil) != tc.replace || got.Operation != tc.expected || (calls == 1) != (tc.expected == PatchUnchanged) {
			t.Fatalf("fields %s: got %+v calls %d %v", tc.items, got, calls, err)
		}
	}
}
